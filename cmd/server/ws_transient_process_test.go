package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// The transient participation matrix (#147), process-level rows: what main
// itself decides. An MCP node started with peers attaches to a substrate, or
// falls back through its seeds, or stays on HTTP gossip when none of them
// takes children, and in each case serves a value written on a peer through
// its retrieve tool over stdio. A substrate that receives SIGTERM with
// transient nodes attached says goodbye, exits 0, and the transients move to
// the substrate the goodbye named.
//
// A node process always has an HTTP listener and bootstraps over HTTP, so
// unlike the in-process rows these tests cannot tell whether a value reached
// a transient down its attachment or by HTTP gossip. They assert the
// attachment itself from the nodes' logs and /v1/topology.

// mcpStdioClient speaks newline-delimited JSON-RPC to an MCP node's stdin
// and stdout.
type mcpStdioClient struct {
	requests      io.Writer
	responses     chan []byte
	nextRequestID int
	node          *nodeProcess
}

// startMCPNodeProcess starts the node binary with --mcp and the given
// settings, and completes the MCP initialize exchange.
func startMCPNodeProcess(t *testing.T, binaryPath string, settings ...string) (*nodeProcess, *mcpStdioClient) {
	t.Helper()
	standardOutputReader, standardOutputWriter := io.Pipe()
	node := startNodeProcessWithStdout(t, binaryPath, []string{"--mcp"}, standardOutputWriter, settings...)
	client := &mcpStdioClient{requests: node.stdin, responses: make(chan []byte, 64), node: node}
	go func() {
		defer close(client.responses)
		lines := bufio.NewReader(standardOutputReader)
		for {
			line, err := lines.ReadBytes('\n')
			if len(line) > 0 {
				client.responses <- line
			}
			if err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		standardOutputWriter.Close()
		standardOutputReader.Close()
	})

	client.call(t, "initialize", `{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"matrix-test","version":"0"}}`)
	if _, err := io.WriteString(client.requests, `{"jsonrpc":"2.0","method":"notifications/initialized"}`+"\n"); err != nil {
		t.Fatalf("send notifications/initialized: %v", err)
	}
	return node, client
}

// call sends one request and returns the result of the response that
// carries its ID. A JSON-RPC error fails the test.
func (client *mcpStdioClient) call(t *testing.T, method, params string) json.RawMessage {
	t.Helper()
	client.nextRequestID++
	requestID := client.nextRequestID
	request := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`+"\n", requestID, method, params)
	if _, err := io.WriteString(client.requests, request); err != nil {
		t.Fatalf("MCP %s: write request: %v\nnode output:\n%s", method, err, client.node.output.String())
	}
	timeout := time.After(matrixWait)
	for {
		select {
		case line, open := <-client.responses:
			if !open {
				t.Fatalf("MCP %s: stdout closed before the response\nnode output:\n%s", method, client.node.output.String())
			}
			var response struct {
				ID     json.RawMessage `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  json.RawMessage `json:"error"`
			}
			if err := json.Unmarshal(line, &response); err != nil {
				t.Fatalf("MCP %s: stdout carried a line that is not JSON: %q", method, line)
			}
			if string(response.ID) != strconv.Itoa(requestID) {
				continue
			}
			if len(response.Error) > 0 {
				t.Fatalf("MCP %s: error response %s", method, response.Error)
			}
			return response.Result
		case <-timeout:
			t.Fatalf("MCP %s: no response within %v\nnode output:\n%s", method, matrixWait, client.node.output.String())
		}
	}
}

// retrieve calls the retrieve tool and returns the stored data, or false if
// the node holds nothing under key.
func (client *mcpStdioClient) retrieve(t *testing.T, key string) (string, bool) {
	t.Helper()
	result := client.call(t, "tools/call", fmt.Sprintf(`{"name":"retrieve","arguments":{"key":%q}}`, key))
	var envelope struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(result, &envelope); err != nil || envelope.IsError || len(envelope.Content) != 1 {
		t.Fatalf("retrieve %s: unexpected tool result %s (%v)", key, result, err)
	}
	if envelope.Content[0].Text == "null" {
		return "", false
	}
	var stored struct {
		Data string `json:"data"`
	}
	if err := json.Unmarshal([]byte(envelope.Content[0].Text), &stored); err != nil {
		t.Fatalf("retrieve %s: tool text is not the stored-value object: %q", key, envelope.Content[0].Text)
	}
	return stored.Data, true
}

// waitForRetrievedValue polls the retrieve tool until the node holds key,
// and fails unless the data is want.
func (client *mcpStdioClient) waitForRetrievedValue(t *testing.T, key, want string) {
	t.Helper()
	deadline := time.Now().Add(matrixWait)
	for {
		data, found := client.retrieve(t, key)
		if found {
			if data != want {
				t.Fatalf("retrieve %s returned %q, want %q", key, data, want)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("retrieve %s found nothing within %v\nMCP node output:\n%s", key, matrixWait, client.node.output.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// nodeTopology is the part of /v1/topology these tests read.
type nodeTopology struct {
	Attached bool   `json:"attached"`
	ParentID string `json:"parent_id"`
	Children []struct {
		ID string `json:"id"`
	} `json:"children"`
}

func (topology nodeTopology) childIDs() []string {
	childIDs := make([]string, 0, len(topology.Children))
	for _, child := range topology.Children {
		childIDs = append(childIDs, child.ID)
	}
	slices.Sort(childIDs)
	return childIDs
}

// waitForTopology polls baseURL/v1/topology until accept returns true.
func waitForTopology(t *testing.T, baseURL, what string, accept func(nodeTopology) bool) {
	t.Helper()
	var lastTopology nodeTopology
	deadline := time.Now().Add(matrixWait)
	for {
		response, err := http.Get(baseURL + "/v1/topology")
		if err == nil {
			var topology nodeTopology
			decodeErr := json.NewDecoder(response.Body).Decode(&topology)
			response.Body.Close()
			if decodeErr == nil {
				lastTopology = topology
				if accept(topology) {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s/v1/topology never showed %s; last seen: %+v", baseURL, what, lastTopology)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// startStandaloneNode starts a node process on an ephemeral port and returns
// it with its base URL once it is healthy.
func startStandaloneNode(t *testing.T, binaryPath, nodeID string, settings ...string) (*nodeProcess, string, int) {
	t.Helper()
	settings = append([]string{
		"NODE_NETWORK=private",
		"NODE_ID=" + nodeID,
		"NODE_ADDRESS=127.0.0.1",
		"NODE_HTTP_PORT=0",
	}, settings...)
	node := startNodeProcess(t, binaryPath, nil, settings...)
	boundAddress := node.waitForBoundAddress(t)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", boundAddress.Port)
	waitForHealthy(t, baseURL+"/v1/health", node.exited, node.output)
	return node, baseURL, boundAddress.Port
}

// mcpMatrixValue is text, not arbitrary bytes: the retrieve tool returns the
// value as a JSON string. It still has to survive quoting, a line break and
// multi-byte characters.
const mcpMatrixValue = "stored on a peer: \"quoted\", back\\slash,\nsecond line, ünïcödé ✓"

// TestMCPNodeWithPeersServesPeerWritesOverStdio is the --mcp row. Each case
// starts an MCP node with NODE_PEERS and checks where it ends up, then
// writes a value on a peer over HTTP and reads it back through the MCP
// retrieve tool on stdio.
func TestMCPNodeWithPeersServesPeerWritesOverStdio(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := buildNodeBinary(t)

	t.Run("attaches to its seed substrate", func(t *testing.T) {
		substrate, substrateURL, substratePort := startStandaloneNode(t, binaryPath, "mcp-matrix-substrate", "NODE_INBOUND=true")
		mcpNode, mcpClient := startMCPNodeProcess(t, binaryPath,
			"NODE_ID=mcp-matrix-node",
			"NODE_LOG_LEVEL=info",
			"NODE_PEERS=127.0.0.1:"+strconv.Itoa(substratePort),
		)
		mcpNode.waitForLogLine(t, "Attached to substrate mcp-matrix-substrate", matrixWait)
		waitForTopology(t, substrateURL, "the MCP node as a child", func(topology nodeTopology) bool {
			return slices.Equal(topology.childIDs(), []string{"mcp-matrix-node"})
		})

		putOverHTTP(t, substrateURL, "mcp-matrix-attached", []byte(mcpMatrixValue))
		mcpClient.waitForRetrievedValue(t, "mcp-matrix-attached", mcpMatrixValue)

		if err := mcpNode.stdin.Close(); err != nil {
			t.Fatalf("close MCP stdin: %v", err)
		}
		mcpNode.expectCleanExit(t)
		waitForTopology(t, substrateURL, "no children after the MCP node left", func(topology nodeTopology) bool {
			return len(topology.Children) == 0
		})
		substrate.terminateAndExpectCleanExit(t)
	})

	t.Run("falls back past a dead seed and a seed that takes no children", func(t *testing.T) {
		deadSeedPort := reserveRefusingPort(t)
		plainPeer, _, plainPeerPort := startStandaloneNode(t, binaryPath, "mcp-matrix-plain-peer", "NODE_INBOUND=false")
		substrate, substrateURL, substratePort := startStandaloneNode(t, binaryPath, "mcp-matrix-third-seed", "NODE_INBOUND=true")
		deadSeed := "127.0.0.1:" + strconv.Itoa(deadSeedPort)
		plainSeed := "127.0.0.1:" + strconv.Itoa(plainPeerPort)
		substrateSeed := "127.0.0.1:" + strconv.Itoa(substratePort)

		mcpNode, mcpClient := startMCPNodeProcess(t, binaryPath,
			"NODE_ID=mcp-matrix-node",
			"NODE_LOG_LEVEL=info",
			"NODE_PEERS="+strings.Join([]string{deadSeed, plainSeed, substrateSeed}, ","),
		)
		mcpNode.waitForLogLine(t, "Attached via seed-"+substrateSeed, matrixWait)
		logs := mcpNode.output.String()
		// Each line appears, and in seed order: one pass over the seeds.
		lastPosition := -1
		for _, wantLine := range []string{
			"Attach to seed-" + deadSeed + " failed",
			"Attach to seed-" + plainSeed + " failed",
			"Attached to substrate mcp-matrix-third-seed",
		} {
			position := strings.Index(logs, wantLine)
			if position < 0 || position < lastPosition {
				t.Fatalf("MCP node log lacks %q after the lines before it\nnode output:\n%s", wantLine, logs)
			}
			lastPosition = position
		}
		if strings.Contains(logs, "All attach paths failed") {
			t.Fatalf("the MCP node sat out a backoff although its third seed accepts children\nnode output:\n%s", logs)
		}
		waitForTopology(t, substrateURL, "the MCP node as a child", func(topology nodeTopology) bool {
			return slices.Equal(topology.childIDs(), []string{"mcp-matrix-node"})
		})

		putOverHTTP(t, substrateURL, "mcp-matrix-fallback", []byte(mcpMatrixValue))
		mcpClient.waitForRetrievedValue(t, "mcp-matrix-fallback", mcpMatrixValue)

		if err := mcpNode.stdin.Close(); err != nil {
			t.Fatalf("close MCP stdin: %v", err)
		}
		mcpNode.expectCleanExit(t)
		substrate.terminateAndExpectCleanExit(t)
		plainPeer.terminateAndExpectCleanExit(t)
	})

	t.Run("stays on HTTP gossip when no seed takes children", func(t *testing.T) {
		plainPeer, plainPeerURL, plainPeerPort := startStandaloneNode(t, binaryPath, "mcp-matrix-only-peer", "NODE_INBOUND=false")
		mcpNode, mcpClient := startMCPNodeProcess(t, binaryPath,
			"NODE_ID=mcp-matrix-node",
			"NODE_LOG_LEVEL=info",
			"NODE_PEERS=127.0.0.1:"+strconv.Itoa(plainPeerPort),
		)
		// The attach loop found no substrate and keeps retrying; the node
		// serves meanwhile.
		mcpNode.waitForLogLine(t, "All attach paths failed", matrixWait)
		waitForPeerHTTPPort(t, plainPeerURL+"/v1/topology", "mcp-matrix-node")

		putOverHTTP(t, plainPeerURL, "mcp-matrix-http-only", []byte(mcpMatrixValue))
		mcpClient.waitForRetrievedValue(t, "mcp-matrix-http-only", mcpMatrixValue)
		if strings.Contains(mcpNode.output.String(), "Attached to substrate") {
			t.Fatalf("the MCP node attached although its only seed takes no children\nnode output:\n%s", mcpNode.output.String())
		}

		if err := mcpNode.stdin.Close(); err != nil {
			t.Fatalf("close MCP stdin: %v", err)
		}
		mcpNode.expectCleanExit(t)
		plainPeer.terminateAndExpectCleanExit(t)
	})
}

// TestSubstrateSIGTERMWithTransientNodesAttached is the shutdown row with
// real nodes as children: two transient node processes and one bare
// WebSocket child are attached to a substrate that receives SIGTERM. The
// substrate says goodbye to all three, closes them, logs "Shutdown
// complete." and exits 0. The transients started before the second
// substrate existed and have the first as their only seed, so the goodbye's
// alternatives are the only way they can find the second: both must end up
// attached to it. Under -race the node binary is built with the race
// detector, and a report in any node's output fails the test.
// (TestStandaloneSIGTERMDrainsInFlightRequest covers one bare child and the
// in-flight request drain.)
func TestSubstrateSIGTERMWithTransientNodesAttached(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := buildNodeBinary(t)

	leavingSubstrate, leavingURL, leavingPort := startStandaloneNode(t, binaryPath, "sigterm-substrate-leaving", "NODE_INBOUND=true")
	leavingSeed := "127.0.0.1:" + strconv.Itoa(leavingPort)

	type transientNode struct {
		nodeID  string
		process *nodeProcess
		baseURL string
	}
	var transients []transientNode
	for _, nodeID := range []string{"sigterm-transient-1", "sigterm-transient-2"} {
		process, baseURL, _ := startStandaloneNode(t, binaryPath, nodeID, "NODE_PEERS="+leavingSeed)
		process.waitForLogLine(t, "Attached to substrate sigterm-substrate-leaving", matrixWait)
		transients = append(transients, transientNode{nodeID: nodeID, process: process, baseURL: baseURL})
	}
	bareChild := attachWebSocketChild(t, leavingPort)
	waitForTopology(t, leavingURL, "three children", func(topology nodeTopology) bool {
		return slices.Equal(topology.childIDs(), []string{"shutdown-test-child", "sigterm-transient-1", "sigterm-transient-2"})
	})

	remainingSubstrate, remainingURL, remainingPort := startStandaloneNode(t, binaryPath, "sigterm-substrate-remaining",
		"NODE_INBOUND=true", "NODE_PEERS="+leavingSeed)
	if got := waitForPeerHTTPPort(t, leavingURL+"/v1/topology", "sigterm-substrate-remaining"); got != remainingPort {
		t.Fatalf("the leaving substrate holds port %d for the remaining one, want %d", got, remainingPort)
	}

	leavingSubstrate.terminateAndExpectCleanExit(t)
	leavingLogs := leavingSubstrate.output.String()
	goodbyeLine := strings.Index(leavingLogs, "Sending goodbye to 3 attached transients (1 alternatives)")
	completeLine := strings.Index(leavingLogs, "Shutdown complete.")
	if goodbyeLine < 0 || goodbyeLine > completeLine {
		t.Fatalf("no goodbye to three children with one alternative logged before \"Shutdown complete.\"\nnode output:\n%s", leavingLogs)
	}

	select {
	case outcome := <-bareChild:
		if !outcome.sawGoodbye || outcome.closeCode != websocket.CloseGoingAway {
			t.Fatalf("bare child: goodbye seen %v, close code %d; want a goodbye and then close %d\nnode output:\n%s",
				outcome.sawGoodbye, outcome.closeCode, websocket.CloseGoingAway, leavingLogs)
		}
	case <-time.After(matrixWait):
		t.Fatal("the bare child's socket was still open after the substrate exited")
	}

	for _, transient := range transients {
		transient.process.waitForLogLine(t, "Substrate sent goodbye: shutdown (1 alternatives)", matrixWait)
		transient.process.waitForLogLine(t, "Attached via sigterm-substrate-remaining", matrixWait)
		waitForTopology(t, transient.baseURL, "the remaining substrate as parent", func(topology nodeTopology) bool {
			return topology.Attached && topology.ParentID == "sigterm-substrate-remaining"
		})
	}
	waitForTopology(t, remainingURL, "both transients as children", func(topology nodeTopology) bool {
		return slices.Equal(topology.childIDs(), []string{"sigterm-transient-1", "sigterm-transient-2"})
	})

	// The second substrate shuts down with two real children as well, and
	// then the transients, each with no parent left.
	remainingSubstrate.terminateAndExpectCleanExit(t)
	if !strings.Contains(remainingSubstrate.output.String(), "Sending goodbye to 2 attached transients") {
		t.Fatalf("the remaining substrate logged no goodbye to its two children\nnode output:\n%s", remainingSubstrate.output.String())
	}
	for _, transient := range transients {
		transient.process.terminateAndExpectCleanExit(t)
	}
}
