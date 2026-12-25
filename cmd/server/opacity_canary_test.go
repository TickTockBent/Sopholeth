package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/logging"
	"sopholeth/internal/mcp"
	"sopholeth/internal/transport/ws"
)

// The canary test guards the opacity contract (#183). The sentences it tests
// against, from docs/core-principles.md, "Opaque key-value storage":
//
//	"They do not interpret values, assign schemas or ownership, or index
//	application content. Stored values must not be written to logs or
//	metrics."
//
//	"Opaque does not mean encrypted. A node holding plaintext can read it.
//	Operational metadata, including keys and peer addresses, can be visible
//	in API responses and diagnostic logs."
//
// Every write in the test carries a value built around its own random
// marker. The test drives each write path and each path that produces
// output, captures every log line at debug level, the metrics text and
// every response that is not a deliberate value read, and fails if any
// marker appears in any of them, raw or in a common encoding.
//
// A value may appear in exactly these places, each documented in
// docs/api.md and each checked here to carry the value, so the test cannot
// pass by the value going nowhere:
//
//   - the body of GET /v1/data/{key}: "GET returns `200` with the raw byte
//     value";
//   - the `payload` field of /v1/stream entries: "An entry contains `key`,
//     `payload` (base64, empty string for an empty value) ... The payload
//     preview contains at most 4096 bytes.";
//   - the result of the MCP `retrieve` tool: "Value and local TTL
//     metadata";
//   - replication itself: the gossip message a peer receives and the
//     WebSocket message a child receives.
//
// Keys are not secret. The test never treats a key in a log line or a
// response as a leak, and none of its keys contains a marker.

// canaryValue is one write's value and the marker inside it.
type canaryValue struct {
	writePath string
	marker    string
	value     []byte
}

// newCanaryValue builds a value of valueBytes bytes around a fresh random
// marker. The marker is lower-case letters and digits, so it passes through
// JSON, URLs and log formatting unchanged.
func newCanaryValue(t *testing.T, writePath string, valueBytes int) canaryValue {
	t.Helper()
	randomBytes := make([]byte, 16)
	if _, err := rand.Read(randomBytes); err != nil {
		t.Fatal(err)
	}
	marker := "canary" + hex.EncodeToString(randomBytes) + "yranac"
	value := []byte("value-start|" + marker + "|value-end")
	if padding := valueBytes - len(value); padding > 0 {
		value = append(value, bytes.Repeat([]byte("."), padding)...)
	}
	return canaryValue{writePath: writePath, marker: marker, value: value}
}

// leakForms returns the forms of the marker a careless log line, metric
// label or error message would contain: the bytes themselves, hex, the
// decimal list Go prints for a byte slice with %v, and base64 at each of
// the three alignments the marker can have inside a longer value.
func (canary canaryValue) leakForms() map[string]string {
	markerBytes := []byte(canary.marker)
	forms := map[string]string{
		"raw":            canary.marker,
		"hex":            hex.EncodeToString(markerBytes),
		"upper-case hex": strings.ToUpper(hex.EncodeToString(markerBytes)),
		"decimal bytes":  strings.Trim(fmt.Sprint(markerBytes), "[]"),
	}
	for leadingBytes := 0; leadingBytes < 3; leadingBytes++ {
		encoded := base64.StdEncoding.EncodeToString(append(make([]byte, leadingBytes), markerBytes...))
		// Drop the characters that also encode the bytes before the marker,
		// and the padding and last character, which depend on what follows.
		firstWholeCharacter := (leadingBytes*8 + 5) / 6
		encoded = strings.TrimRight(encoded, "=")
		if (leadingBytes+len(markerBytes))%3 != 0 {
			encoded = encoded[:len(encoded)-1]
		}
		forms[fmt.Sprintf("base64 (alignment %d)", leadingBytes)] = encoded[firstWholeCharacter:]
	}
	return forms
}

// canarySinks collects the text of every place a value must not appear.
type canarySinks struct {
	mutex sync.Mutex
	texts map[string]string
}

func (sinks *canarySinks) record(sinkName, text string) {
	sinks.mutex.Lock()
	defer sinks.mutex.Unlock()
	if sinks.texts == nil {
		sinks.texts = make(map[string]string)
	}
	sinks.texts[sinkName] += text + "\n"
}

// recordResponse records the status line, headers and body of a response
// that is not a deliberate value read.
func (sinks *canarySinks) recordResponse(sinkName string, status int, header http.Header, body string) {
	var headerText bytes.Buffer
	_ = header.Write(&headerText)
	sinks.record(sinkName, fmt.Sprintf("status %d\n%s\n%s", status, headerText.String(), body))
}

// expectNoCanary fails for every marker found in any recorded sink.
func (sinks *canarySinks) expectNoCanary(t *testing.T, canaries []canaryValue) {
	t.Helper()
	sinks.mutex.Lock()
	defer sinks.mutex.Unlock()
	sinkNames := make([]string, 0, len(sinks.texts))
	for sinkName := range sinks.texts {
		sinkNames = append(sinkNames, sinkName)
	}
	sort.Strings(sinkNames)
	for _, sinkName := range sinkNames {
		text := sinks.texts[sinkName]
		for _, canary := range canaries {
			for formName, form := range canary.leakForms() {
				position := strings.Index(text, form)
				if position < 0 {
					continue
				}
				contextStart, contextEnd := max(position-160, 0), min(position+len(form)+40, len(text))
				t.Errorf("the value written through %q appears (%s) in %s; a stored value must not be written to logs, metrics or error text:\n...%s...",
					canary.writePath, formName, sinkName, text[contextStart:contextEnd])
			}
		}
	}
}

// captureDebugLogs sends everything the logging package and the standard
// logger write to a buffer, at debug level, until the test ends. The level
// goes back to info, which is what a test binary runs at: nothing in this
// package's tests calls logging.Init.
func captureDebugLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	captured := &lockedBuffer{}
	previousOutput, previousFlags := log.Writer(), log.Flags()
	t.Setenv("NODE_LOG_LEVEL", "debug")
	logging.Init()
	log.SetOutput(captured)
	t.Cleanup(func() {
		_ = os.Setenv("NODE_LOG_LEVEL", "info")
		logging.Init()
		log.SetOutput(previousOutput)
		log.SetFlags(previousFlags)
	})
	return captured
}

// streamRecorder reads a node's /v1/stream and keeps the JSON of every
// event.
type streamRecorder struct {
	mutex      sync.Mutex
	eventJSON  []string
	cancelRead context.CancelFunc
	finished   chan struct{}
}

func recordStream(t *testing.T, node *routerNode) *streamRecorder {
	t.Helper()
	readContext, cancelRead := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(readContext, http.MethodGet, node.httpServer.URL+"/v1/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("stream status %d, want 200", response.StatusCode)
	}
	recorder := &streamRecorder{cancelRead: cancelRead, finished: make(chan struct{})}
	lines := bufio.NewReaderSize(response.Body, 1024*1024)
	// The snapshot arrives first; reading it here means the subscription
	// exists before the test writes anything.
	for {
		line, err := lines.ReadString('\n')
		if err != nil {
			t.Fatalf("read stream snapshot: %v", err)
		}
		if strings.HasPrefix(line, "data: ") {
			recorder.eventJSON = append(recorder.eventJSON, strings.TrimSpace(strings.TrimPrefix(line, "data: ")))
			break
		}
	}
	go func() {
		defer close(recorder.finished)
		defer response.Body.Close()
		for {
			line, err := lines.ReadString('\n')
			if err != nil {
				return
			}
			if strings.HasPrefix(line, "data: ") {
				recorder.mutex.Lock()
				recorder.eventJSON = append(recorder.eventJSON, strings.TrimSpace(strings.TrimPrefix(line, "data: ")))
				recorder.mutex.Unlock()
			}
		}
	}()
	t.Cleanup(recorder.stop)
	return recorder
}

func (recorder *streamRecorder) stop() {
	recorder.cancelRead()
	<-recorder.finished
}

// events returns the events recorded so far, decoded.
func (recorder *streamRecorder) events(t *testing.T) []map[string]any {
	t.Helper()
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()
	decoded := make([]map[string]any, 0, len(recorder.eventJSON))
	for _, eventJSON := range recorder.eventJSON {
		var event map[string]any
		if err := json.Unmarshal([]byte(eventJSON), &event); err != nil {
			t.Fatalf("stream event is not JSON: %v: %s", err, eventJSON)
		}
		decoded = append(decoded, event)
	}
	return decoded
}

// streamEntries returns every entry in an event: the one of a put event or
// all those of a snapshot.
func streamEntries(event map[string]any) []map[string]any {
	var entries []map[string]any
	if entry, isPut := event["entry"].(map[string]any); isPut {
		entries = append(entries, entry)
	}
	if snapshotEntries, isSnapshot := event["entries"].([]any); isSnapshot {
		for _, snapshotEntry := range snapshotEntries {
			if entry, isEntry := snapshotEntry.(map[string]any); isEntry {
				entries = append(entries, entry)
			}
		}
	}
	return entries
}

// postToNode posts body to path on the node's listener, as a peer does: it
// signs the body when the node has a cluster secret.
func postToNode(t *testing.T, node *routerNode, path string, body []byte) (int, http.Header, string) {
	t.Helper()
	signature := ""
	if clusterSecret := node.clusterNode.ClusterSecret(); clusterSecret != "" {
		signature = gossip.SignBody(clusterSecret, body)
	}
	return postToNodeWithSignature(t, node, path, body, signature)
}

// postToNodeWithSignature posts body with the signature header as given;
// an empty signature sends no header.
func postToNodeWithSignature(t *testing.T, node *routerNode, path string, body []byte, signature string) (int, http.Header, string) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, node.httpServer.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	if signature != "" {
		request.Header.Set(gossip.SignatureHeader, signature)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer response.Body.Close()
	responseBody, _ := io.ReadAll(response.Body)
	return response.StatusCode, response.Header, string(responseBody)
}

// getFromNode reads path from the node's listener with method.
func getFromNode(t *testing.T, node *routerNode, method, path string) (int, http.Header, string) {
	t.Helper()
	request, err := http.NewRequest(method, node.httpServer.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	responseBody, _ := io.ReadAll(response.Body)
	return response.StatusCode, response.Header, string(responseBody)
}

// waitForValue waits until the node serves value under key.
func waitForValue(t *testing.T, node *routerNode, key string, value []byte) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		stored, found := node.clusterNode.Get(key)
		if found && bytes.Equal(stored, value) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %s never held the %d-byte value of %q (found %t, %d bytes)", node.server.nodeID, len(value), key, found, len(stored))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// runMCPSession runs the MCP server over the node with requestLines as its
// whole input and returns the responses by request ID.
func runMCPSession(t *testing.T, clusterNode *cluster.ClusterNode, requestLines []string) map[float64]map[string]any {
	t.Helper()
	var output bytes.Buffer
	limits := clusterNode.WriteLimits()
	server := mcp.NewServer(clusterNode, strings.NewReader(strings.Join(requestLines, "\n")+"\n"), &output, limits.MinTTLSeconds, limits.MaxTTLSeconds)
	if err := server.Run(context.Background()); err != nil {
		t.Fatalf("MCP server: %v", err)
	}
	responses := make(map[float64]map[string]any)
	for _, line := range strings.Split(strings.TrimSpace(output.String()), "\n") {
		var response map[string]any
		if err := json.Unmarshal([]byte(line), &response); err != nil {
			t.Fatalf("MCP response is not JSON: %v: %s", err, line)
		}
		requestID, _ := response["id"].(float64)
		responses[requestID] = response
	}
	return responses
}

// mcpToolCall is one tools/call request line.
func mcpToolCall(t *testing.T, requestID int, toolName string, arguments map[string]any) string {
	t.Helper()
	line, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": requestID, "method": "tools/call",
		"params": map[string]any{"name": toolName, "arguments": arguments},
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(line)
}

// dialSigningChild opens a WebSocket connection to /v1/ws on the node at
// hostPort that signs its frames with frameSecret, or not at all when it is
// empty.
func dialSigningChild(t *testing.T, hostPort, frameSecret string) *ws.Connection {
	t.Helper()
	host, portText, err := net.SplitHostPort(hostPort)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	child, err := ws.ConnectToSubstrate(context.Background(), host, port, frameSecret, 5*time.Second)
	if err != nil {
		t.Fatalf("dial /v1/ws: %v", err)
	}
	t.Cleanup(func() { child.Close(1000, "") })
	return child
}

// attachSigningChild attaches a child to the node at hostPort the way
// attachRawChild does, on a connection that signs with clusterSecret.
func attachSigningChild(t *testing.T, hostPort, clusterSecret, nodeID string) *ws.Connection {
	t.Helper()
	child := dialSigningChild(t, hostPort, clusterSecret)
	welcomed := make(chan struct{}, 1)
	child.AddAttachmentHandler(func(message *ws.AttachmentMessage) {
		if message.Type == ws.AttachmentTypeWelcome {
			select {
			case welcomed <- struct{}{}:
			default:
			}
		}
	})
	if err := child.SendAttachment(ws.AttachmentTypeHello, ws.HelloPayload{
		NodeID: nodeID, Enclave: "default", Capabilities: ws.Capabilities{Inbound: "false"},
	}); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	select {
	case <-welcomed:
	case <-time.After(5 * time.Second):
		t.Fatalf("no welcome for %s", nodeID)
	}
	return child
}

// TestStoredValuesNeverReachLogsMetricsOrErrorText runs the canary twice:
// with open gossip, and with NODE_CLUSTER_SECRET set, where every peer
// request and WebSocket frame is signed and the node also has messages to
// refuse for a missing or wrong signature.
func TestStoredValuesNeverReachLogsMetricsOrErrorText(t *testing.T) {
	t.Run("open gossip", func(t *testing.T) { runOpacityCanary(t, "") })
	t.Run("signed gossip", func(t *testing.T) { runOpacityCanary(t, "canary-cluster-secret") })
}

func runOpacityCanary(t *testing.T, clusterSecret string) {
	capturedLogs := captureDebugLogs(t)
	sinks := &canarySinks{}
	var canaries []canaryValue
	newCanary := func(writePath string, valueBytes int) canaryValue {
		canary := newCanaryValue(t, writePath, valueBytes)
		canaries = append(canaries, canary)
		return canary
	}
	// Runs after every node of this test has stopped, so the shutdown log
	// lines are checked too, and before the log capture is undone.
	t.Cleanup(func() {
		logText := capturedLogs.String()
		if !strings.Contains(logText, "[DEBUG]") {
			t.Errorf("no debug line was captured; the log check would pass whatever the node logged")
		}
		sinks.record("the node log at debug level", logText)
		sinks.expectNoCanary(t, canaries)
	})

	limits := cluster.DefaultWriteLimits()
	limits.MaxValueBytes = 8 * 1024
	const canaryBytes = 300

	writer := newRouterNode(t, "canary-writer", routerNodeOptions{limits: limits, clusterSecret: clusterSecret})
	replica := newRouterNode(t, "canary-replica", routerNodeOptions{limits: limits, clusterSecret: clusterSecret, seeds: []string{writer.hostPort}})
	writer.waitForPeerCount(t, 1)
	replica.waitForPeerCount(t, 1)
	// The WebSocket path: a child attached to the writer hands each PUT it
	// is sent to its own node, as a transient's parent dispatch does. That
	// node has no peers, so the pipe is the only way a value reaches it.
	webSocketReplica := newRouterNode(t, "canary-websocket-replica", routerNodeOptions{limits: limits, clusterSecret: clusterSecret, replicationFactor: 1})
	child := attachSigningChild(t, writer.hostPort, clusterSecret, "canary-child")
	child.OnMessage(func(message *gossip.Message) {
		if message.Type != gossip.MessageTypePut {
			return
		}
		if err := webSocketReplica.clusterNode.HandleGossipMessage(message); err != nil {
			logging.Debug("Parent WS dispatch: %v", err)
		}
	})

	writerStream := recordStream(t, writer)
	replicaStream := recordStream(t, replica)

	// --- HTTP /v1/data: success, overwrite, over the cap ---

	httpPut := newCanary("HTTP PUT /v1/data (201)", canaryBytes)
	status, header, body := writer.putWithResponse(t, "canary-http-put", httpPut.value)
	sinks.recordResponse("the PUT response (201)", status, header, body)
	if status != http.StatusCreated {
		t.Fatalf("PUT: status %d (%s), want 201", status, body)
	}
	waitForValue(t, replica, "canary-http-put", httpPut.value)
	waitForValue(t, webSocketReplica, "canary-http-put", httpPut.value)

	httpOverwrite := newCanary("HTTP PUT /v1/data overwriting a key (201)", canaryBytes)
	status, header, body = writer.putWithResponse(t, "canary-http-put", httpOverwrite.value)
	sinks.recordResponse("the overwriting PUT response (201)", status, header, body)
	if status != http.StatusCreated {
		t.Fatalf("overwriting PUT: status %d (%s), want 201", status, body)
	}
	waitForValue(t, replica, "canary-http-put", httpOverwrite.value)
	waitForValue(t, webSocketReplica, "canary-http-put", httpOverwrite.value)

	httpOverCap := newCanary("HTTP PUT /v1/data over the value cap (413)", limits.MaxValueBytes+1)
	status, header, body = writer.putWithResponse(t, "canary-http-over-cap", httpOverCap.value)
	sinks.recordResponse("the over-cap PUT response (413)", status, header, body)
	if status != http.StatusRequestEntityTooLarge {
		t.Fatalf("over-cap PUT: status %d (%s), want 413", status, body)
	}

	// --- HTTP gossip: success, duplicate, over the cap, malformed ---

	postGossip := func(node *routerNode, sinkName string, message gossip.SimpleMessage, wantStatus int) {
		t.Helper()
		messageBody, err := json.Marshal(message)
		if err != nil {
			t.Fatal(err)
		}
		status, header, body := postToNode(t, node, "/v1/gossip/message", messageBody)
		sinks.recordResponse(sinkName, status, header, body)
		if status != wantStatus {
			t.Fatalf("%s: status %d (%s), want %d", sinkName, status, body, wantStatus)
		}
	}
	gossipPut := newCanary("HTTP gossip PUT (200)", canaryBytes)
	gossipMessage := gossip.SimpleMessage{
		Type: "PUT", From: "canary-stranger", Key: "canary-gossip-put", Data: gossipPut.value, TTL: 600,
		Timestamp: time.Now().Unix(), MessageID: "canary-gossip-put-message",
	}
	postGossip(replica, "the gossip response to an accepted PUT (200)", gossipMessage, http.StatusOK)
	waitForValue(t, replica, "canary-gossip-put", gossipPut.value)
	postGossip(replica, "the gossip response to a duplicate PUT (200)", gossipMessage, http.StatusOK)

	gossipOverCap := newCanary("HTTP gossip PUT over the value cap (413)", limits.MaxValueBytes+1)
	postGossip(replica, "the gossip response to an over-cap PUT (413)", gossip.SimpleMessage{
		Type: "PUT", From: "canary-stranger", Key: "canary-gossip-over-cap", Data: gossipOverCap.value, TTL: 600, MessageID: "canary-gossip-over-cap-message",
	}, http.StatusRequestEntityTooLarge)

	gossipNoMessageID := newCanary("HTTP gossip PUT without a message ID (400)", canaryBytes)
	postGossip(replica, "the gossip response to a PUT without a message ID (400)", gossip.SimpleMessage{
		Type: "PUT", From: "canary-stranger", Key: "canary-gossip-no-message-id", Data: gossipNoMessageID.value, TTL: 600,
	}, http.StatusBadRequest)

	gossipLongMessageID := newCanary("HTTP gossip PUT with an overlong message ID (400)", canaryBytes)
	postGossip(replica, "the gossip response to a PUT with an overlong message ID (400)", gossip.SimpleMessage{
		Type: "PUT", From: "canary-stranger", Key: "canary-gossip-long-message-id", Data: gossipLongMessageID.value, TTL: 600,
		MessageID: strings.Repeat("m", limits.MaxMessageIDBytes()+1),
	}, http.StatusBadRequest)

	gossipUnknownType := newCanary("HTTP gossip message of an unknown type (200, ignored)", canaryBytes)
	postGossip(replica, "the gossip response to an unknown message type (200)", gossip.SimpleMessage{
		Type: "FROBNICATE", From: "canary-stranger", Key: "canary-gossip-unknown-type", Data: gossipUnknownType.value, TTL: 600, MessageID: "canary-gossip-unknown-type-message",
	}, http.StatusOK)

	gossipWrongRecipient := newCanary("HTTP gossip PUT addressed to another node (500)", canaryBytes)
	postGossip(replica, "the gossip response to a PUT addressed to another node (500)", gossip.SimpleMessage{
		Type: "PUT", From: "canary-stranger", To: "canary-somebody-else", Key: "canary-gossip-wrong-recipient", Data: gossipWrongRecipient.value, TTL: 600, MessageID: "canary-gossip-wrong-recipient-message",
	}, http.StatusInternalServerError)

	gossipAckWithValue := newCanary("HTTP gossip ACK that carries a value (200)", canaryBytes)
	postGossip(replica, "the gossip response to an ACK that carries a value (200)", gossip.SimpleMessage{
		Type: "ACK", From: "canary-stranger", Key: "canary-gossip-ack", Data: gossipAckWithValue.value, MessageID: "canary-gossip-ack-message",
	}, http.StatusOK)

	// Bodies that are not a gossip message at all. Each puts the marker
	// where a JSON or base64 error could quote it.
	gossipTruncated := newCanary("HTTP gossip body cut off inside the value (400)", canaryBytes)
	gossipNotBase64 := newCanary("HTTP gossip body whose data is not base64 (400)", canaryBytes)
	gossipWrongType := newCanary("HTTP gossip body whose data is a JSON array (400)", canaryBytes)
	gossipBareText := newCanary("HTTP gossip body that is not JSON (400)", canaryBytes)
	wholeMessageBody, _ := json.Marshal(gossip.SimpleMessage{
		Type: "PUT", From: "canary-stranger", Key: "canary-gossip-truncated", Data: gossipTruncated.value, TTL: 600, MessageID: "canary-gossip-truncated-message",
	})
	for sinkName, malformedBody := range map[string][]byte{
		"the gossip response to a truncated body (400)": wholeMessageBody[:len(wholeMessageBody)-40],
		"the gossip response to data that is not base64 (400)": []byte(`{"type":"PUT","from":"canary-stranger","key":"canary-gossip-not-base64","message_id":"canary-not-base64","ttl":600,"data":"!!` +
			string(gossipNotBase64.value) + `!!"}`),
		"the gossip response to data of the wrong JSON type (400)": []byte(`{"type":"PUT","from":"canary-stranger","key":"canary-gossip-wrong-type","message_id":"canary-wrong-type","ttl":600,"data":["` +
			string(gossipWrongType.value) + `"]}`),
		"the gossip response to a body that is not JSON (400)": gossipBareText.value,
	} {
		status, header, body := postToNode(t, replica, "/v1/gossip/message", malformedBody)
		sinks.recordResponse(sinkName, status, header, body)
		if status != http.StatusBadRequest {
			t.Fatalf("%s: status %d (%s), want 400", sinkName, status, body)
		}
	}

	// --- A full store: client write refused, replicated write not kept ---

	// Room for the 256-byte entry overhead and a short key, not for a
	// 300-byte value.
	fullNode := newRouterNode(t, "canary-full-node", routerNodeOptions{limits: limits, clusterSecret: clusterSecret, replicationFactor: 1, maxStorageBytes: 400})
	storeFullPut := newCanary("HTTP PUT /v1/data on a full store (507)", canaryBytes)
	status, header, body = fullNode.putWithResponse(t, "canary-store-full", storeFullPut.value)
	sinks.recordResponse("the PUT response from a full store (507)", status, header, body)
	if status != http.StatusInsufficientStorage {
		t.Fatalf("PUT on a full store: status %d (%s), want 507", status, body)
	}
	storeFullGossip := newCanary("HTTP gossip PUT on a full store (500)", canaryBytes)
	postGossip(fullNode, "the gossip response from a full store (500)", gossip.SimpleMessage{
		Type: "PUT", From: "canary-stranger", Key: "canary-store-full-gossip", Data: storeFullGossip.value, TTL: 600, MessageID: "canary-store-full-gossip-message",
	}, http.StatusInternalServerError)

	// --- Pending quorum: the only peer never answers ---

	pendingNode := newRouterNode(t, "canary-pending-node", routerNodeOptions{limits: limits, clusterSecret: clusterSecret, writeTimeout: 300 * time.Millisecond})
	unreachablePeer, _ := json.Marshal(gossip.BootstrapRequest{
		NodeID: "canary-unreachable-peer", Address: "127.0.0.1", HTTPPort: freeTCPPort(t), Enclave: "default",
	})
	status, header, body = postToNode(t, pendingNode, "/v1/bootstrap", unreachablePeer)
	sinks.recordResponse("the bootstrap response", status, header, body)
	if status != http.StatusOK {
		t.Fatalf("bootstrap: status %d (%s), want 200", status, body)
	}
	pendingNode.waitForPeerCount(t, 1)
	pendingPut := newCanary("HTTP PUT /v1/data without quorum (202)", canaryBytes)
	status, header, body = pendingNode.putWithResponse(t, "canary-pending", pendingPut.value)
	sinks.recordResponse("the PUT response without quorum (202)", status, header, body)
	if status != http.StatusAccepted {
		t.Fatalf("PUT without quorum: status %d (%s), want 202", status, body)
	}

	// --- WebSocket: frames a child sends up, which the substrate drops ---

	childPut := newCanary("WebSocket PUT frame from a child (dropped)", canaryBytes)
	if err := child.SendGossip(&gossip.Message{
		Type: gossip.MessageTypePut, From: "canary-child", Key: "canary-child-put", Data: childPut.value, TTL: 600,
		Timestamp: time.Now(), MessageID: "canary-child-put-message",
	}); err != nil {
		t.Fatalf("send PUT frame: %v", err)
	}
	childMalformedPut := newCanary("WebSocket PUT frame with data of the wrong JSON type (dropped)", canaryBytes)
	if err := child.SendAttachment(ws.AttachmentTypePut, map[string]any{
		"type": "PUT", "from": "canary-child", "key": "canary-child-malformed", "message_id": "canary-child-malformed-message",
		"data": []string{string(childMalformedPut.value)},
	}); err != nil {
		t.Fatalf("send malformed PUT frame: %v", err)
	}
	childNotBase64 := newCanary("WebSocket PUT frame whose data is not base64 (dropped)", canaryBytes)
	if err := child.SendAttachment(ws.AttachmentTypePut, map[string]any{
		"type": "PUT", "from": "canary-child", "key": "canary-child-not-base64", "message_id": "canary-child-not-base64-message",
		"data": "!!" + string(childNotBase64.value) + "!!",
	}); err != nil {
		t.Fatalf("send non-base64 PUT frame: %v", err)
	}
	// The data decodes and a later field does not, so the node holds the
	// decoded value when it drops the frame and writes its log line.
	childDecodedThenRefused := newCanary("WebSocket PUT frame whose data decodes and whose TTL does not (dropped)", canaryBytes)
	if err := child.SendAttachment(ws.AttachmentTypePut, json.RawMessage(
		`{"type":"PUT","from":"canary-child","key":"canary-child-decoded-then-refused","message_id":"canary-child-decoded-then-refused-message",`+
			`"data":"`+base64.StdEncoding.EncodeToString(childDecodedThenRefused.value)+`","ttl":99999999999999999999}`)); err != nil {
		t.Fatalf("send PUT frame with an undecodable TTL: %v", err)
	}
	childUnknownEnvelope := newCanary("WebSocket frame of an unknown envelope type (dropped)", canaryBytes)
	if err := child.SendAttachment(ws.AttachmentType("canary-envelope"), map[string]any{
		"type": "PUT", "key": "canary-child-unknown-envelope", "data": childUnknownEnvelope.value,
	}); err != nil {
		t.Fatalf("send unknown envelope: %v", err)
	}
	childUnknownMessageType := newCanary("WebSocket PUT envelope around an unknown message type (dropped)", canaryBytes)
	if err := child.SendAttachment(ws.AttachmentTypePut, map[string]any{
		"type": "FROBNICATE", "from": "canary-child", "key": "canary-child-unknown-type", "message_id": "canary-child-unknown-type-message",
		"data": childUnknownMessageType.value,
	}); err != nil {
		t.Fatalf("send unknown message type: %v", err)
	}
	// The substrate handles a child's frames in order, so once it has
	// learned the barrier peer it has handled every frame above.
	sendFrameBarrier(t, child, writer.clusterNode, "canary-barrier-peer")
	for _, refusedKey := range []string{"canary-child-put", "canary-child-malformed", "canary-child-not-base64", "canary-child-decoded-then-refused", "canary-child-unknown-envelope", "canary-child-unknown-type"} {
		if _, found := writer.clusterNode.Get(refusedKey); found {
			t.Errorf("the substrate stored %q from a child's frame; a child sends no writes up the pipe", refusedKey)
		}
	}
	// The three frames whose payload does not decode are each dropped with
	// a warn line (CLO-890). Count the lines, so the check of the log at
	// the end of the test is known to have read them.
	const undecodableFrameLine = "dropped, payload does not decode"
	if dropLines := strings.Count(capturedLogs.String(), undecodableFrameLine); dropLines != 3 {
		t.Errorf("the log has %d %q lines for 3 frames whose payload does not decode; the log check would pass whatever such a line carried",
			dropLines, undecodableFrameLine)
	}

	// --- Signed gossip only: messages that fail authentication ---

	if clusterSecret != "" {
		unsignedPut := newCanary("HTTP gossip PUT without a signature (403)", canaryBytes)
		wronglySignedPut := newCanary("HTTP gossip PUT signed with another secret (403)", canaryBytes)
		for _, unauthenticated := range []struct {
			sinkName   string
			key        string
			canary     canaryValue
			signWith   string
			wantStatus int
		}{
			{"the gossip response to an unsigned PUT (403)", "canary-gossip-unsigned", unsignedPut, "", http.StatusForbidden},
			{"the gossip response to a wrongly signed PUT (403)", "canary-gossip-wrongly-signed", wronglySignedPut, "another-secret", http.StatusForbidden},
		} {
			messageBody, err := json.Marshal(gossip.SimpleMessage{
				Type: "PUT", From: "canary-stranger", Key: unauthenticated.key, Data: unauthenticated.canary.value, TTL: 600, MessageID: unauthenticated.key + "-message",
			})
			if err != nil {
				t.Fatal(err)
			}
			signature := ""
			if unauthenticated.signWith != "" {
				signature = gossip.SignBody(unauthenticated.signWith, messageBody)
			}
			status, header, body := postToNodeWithSignature(t, replica, "/v1/gossip/message", messageBody, signature)
			sinks.recordResponse(unauthenticated.sinkName, status, header, body)
			if status != unauthenticated.wantStatus {
				t.Fatalf("%s: status %d (%s), want %d", unauthenticated.sinkName, status, body, unauthenticated.wantStatus)
			}
		}

		// The same over WebSocket. The substrate drops a frame it cannot
		// verify and says so in its log; the wait below is for that line,
		// so the frame has been handled before the log is checked.
		unsignedFrame := newCanary("WebSocket PUT frame without a signature (dropped)", canaryBytes)
		wronglySignedFrame := newCanary("WebSocket PUT frame signed with another secret (dropped)", canaryBytes)
		for _, unauthenticated := range []struct {
			key         string
			canary      canaryValue
			frameSecret string
			refusalLine string
		}{
			{"canary-frame-unsigned", unsignedFrame, "", "WebSocket message missing signature"},
			{"canary-frame-wrongly-signed", wronglySignedFrame, "another-secret", "WebSocket message signature invalid"},
		} {
			stranger := dialSigningChild(t, writer.hostPort, unauthenticated.frameSecret)
			if err := stranger.SendGossip(&gossip.Message{
				Type: gossip.MessageTypePut, From: "canary-stranger", Key: unauthenticated.key, Data: unauthenticated.canary.value, TTL: 600,
				Timestamp: time.Now(), MessageID: unauthenticated.key + "-message",
			}); err != nil {
				t.Fatalf("send %s: %v", unauthenticated.canary.writePath, err)
			}
			deadline := time.Now().Add(10 * time.Second)
			for !strings.Contains(capturedLogs.String(), unauthenticated.refusalLine) {
				if time.Now().After(deadline) {
					t.Fatalf("the substrate never logged %q for %s", unauthenticated.refusalLine, unauthenticated.canary.writePath)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	}

	// --- MCP: store, refused stores, and the tools that read ---

	mcpStore := newCanary("MCP store (confirmed)", canaryBytes)
	mcpOverCap := newCanary("MCP store over the value cap (tool error)", limits.MaxValueBytes+1)
	mcpDataNotString := newCanary("MCP store with data that is not a string (tool error)", canaryBytes)
	mcpKeyNotString := newCanary("MCP store with a key that is not a string (tool error)", canaryBytes)
	mcpNotJSON := newCanary("MCP line that is not JSON (-32700)", canaryBytes)
	mcpUnknownTool := newCanary("MCP call of an unknown tool (-32602)", canaryBytes)
	const (
		mcpStoreRequest = iota + 1
		mcpOverCapRequest
		mcpDataNotStringRequest
		mcpKeyNotStringRequest
		mcpUnknownToolRequest
		mcpExistsRequest
		mcpListKeysRequest
		mcpRetrieveRequest
	)
	mcpResponses := runMCPSession(t, writer.clusterNode, []string{
		mcpToolCall(t, mcpStoreRequest, "store", map[string]any{"key": "canary-mcp-store", "data": string(mcpStore.value), "ttl_seconds": 600}),
		mcpToolCall(t, mcpOverCapRequest, "store", map[string]any{"key": "canary-mcp-over-cap", "data": string(mcpOverCap.value)}),
		mcpToolCall(t, mcpDataNotStringRequest, "store", map[string]any{"key": "canary-mcp-data-not-string", "data": []string{string(mcpDataNotString.value)}}),
		mcpToolCall(t, mcpKeyNotStringRequest, "store", map[string]any{"key": map[string]any{"nested": true}, "data": string(mcpKeyNotString.value)}),
		mcpToolCall(t, mcpUnknownToolRequest, "delete", map[string]any{"key": "canary-mcp-store", "data": string(mcpUnknownTool.value)}),
		string(mcpNotJSON.value),
	})
	waitForValue(t, replica, "canary-mcp-store", mcpStore.value)
	waitForValue(t, webSocketReplica, "canary-mcp-store", mcpStore.value)
	// A second session, so the reads run after the store whatever order the
	// server worked the first session's lines in.
	for requestID, response := range runMCPSession(t, writer.clusterNode, []string{
		mcpToolCall(t, mcpExistsRequest, "exists", map[string]any{"key": "canary-mcp-store"}),
		mcpToolCall(t, mcpListKeysRequest, "list_keys", map[string]any{"prefix": "canary-"}),
		mcpToolCall(t, mcpRetrieveRequest, "retrieve", map[string]any{"key": "canary-mcp-store"}),
	}) {
		mcpResponses[requestID] = response
	}
	for requestID, response := range mcpResponses {
		responseJSON, _ := json.Marshal(response)
		if requestID == mcpRetrieveRequest {
			// Documented exposure: retrieve returns the value.
			if !strings.Contains(string(responseJSON), mcpStore.marker) {
				t.Errorf("MCP retrieve did not return the stored value: %s", responseJSON)
			}
			continue
		}
		sinks.record(fmt.Sprintf("MCP response %v", requestID), string(responseJSON))
	}
	if result, _ := mcpResponses[mcpStoreRequest]["result"].(map[string]any); result == nil || result["isError"] == true {
		t.Errorf("MCP store failed: %v", mcpResponses[mcpStoreRequest])
	}
	for _, refusedRequest := range []float64{mcpOverCapRequest, mcpDataNotStringRequest, mcpKeyNotStringRequest} {
		if result, _ := mcpResponses[refusedRequest]["result"].(map[string]any); result == nil || result["isError"] != true {
			t.Errorf("MCP request %v was not refused with a tool error: %v", refusedRequest, mcpResponses[refusedRequest])
		}
	}
	if mcpResponses[mcpUnknownToolRequest]["error"] == nil || mcpResponses[0]["error"] == nil {
		t.Errorf("MCP unknown tool and non-JSON line were not answered with errors: %v, %v", mcpResponses[mcpUnknownToolRequest], mcpResponses[0])
	}

	// --- Every other output of every node ---

	everyNode := map[string]*routerNode{
		"the writer": writer, "the replica": replica, "the WebSocket replica": webSocketReplica,
		"the full node": fullNode, "the pending node": pendingNode,
	}
	for nodeName, node := range everyNode {
		for _, path := range []string{"/v1/keys", "/v1/keys?prefix=canary-&limit=3", "/v1/status", "/v1/metrics", "/v1/topology", "/v1/health", "/v1/data/canary-absent-key"} {
			status, header, body := getFromNode(t, node, http.MethodGet, path)
			sinks.recordResponse(fmt.Sprintf("GET %s on %s", path, nodeName), status, header, body)
		}
		for _, key := range []string{"canary-http-put", "canary-gossip-put", "canary-mcp-store", "canary-pending"} {
			// The headers of a read are metadata; only its body is the value.
			status, header, _ := getFromNode(t, node, http.MethodGet, "/v1/data/"+key)
			sinks.recordResponse(fmt.Sprintf("the headers of GET /v1/data/%s on %s", key, nodeName), status, header, "")
			status, header, body := getFromNode(t, node, http.MethodHead, "/v1/data/"+key)
			sinks.recordResponse(fmt.Sprintf("HEAD /v1/data/%s on %s", key, nodeName), status, header, body)
		}
	}
	if _, _, metricsText := getFromNode(t, writer, http.MethodGet, "/v1/metrics"); !strings.Contains(metricsText, "gossip_") || !strings.Contains(metricsText, "http_") {
		t.Errorf("the metrics text has no gossip_ or http_ series; the metrics check would pass whatever the node exported")
	}

	// Refused and dropped writes are stored nowhere, so not even a read
	// returns them.
	for nodeName, node := range everyNode {
		for _, refusedKey := range []string{
			"canary-http-over-cap", "canary-gossip-over-cap", "canary-gossip-no-message-id", "canary-gossip-long-message-id",
			"canary-gossip-unknown-type", "canary-gossip-wrong-recipient", "canary-gossip-ack", "canary-gossip-truncated",
			"canary-gossip-not-base64", "canary-gossip-wrong-type", "canary-store-full", "canary-store-full-gossip", "canary-mcp-over-cap",
			"canary-mcp-data-not-string", "canary-gossip-unsigned", "canary-gossip-wrongly-signed", "canary-frame-unsigned",
			"canary-frame-wrongly-signed",
		} {
			if _, found := node.clusterNode.Get(refusedKey); found {
				t.Errorf("%s stored %q, a write that was refused", nodeName, refusedKey)
			}
		}
	}

	// --- The documented exposures carry the value ---

	// GET returns the raw value, on the node written to and on each replica.
	for nodeName, node := range map[string]*routerNode{"the writer": writer, "the replica": replica, "the WebSocket replica": webSocketReplica} {
		for key, canary := range map[string]canaryValue{"canary-http-put": httpOverwrite, "canary-mcp-store": mcpStore} {
			if status, stored := node.get(t, key); status != http.StatusOK || !bytes.Equal(stored, canary.value) {
				t.Errorf("GET %s on %s: status %d with %d bytes, want the value written", key, nodeName, status, len(stored))
			}
		}
	}
	if status, stored := pendingNode.get(t, "canary-pending"); status != http.StatusOK || !bytes.Equal(stored, pendingPut.value) {
		t.Errorf("GET on the pending node: status %d with %d bytes, want the value it accepted", status, len(stored))
	}

	// The stream carries a preview of the value in `payload` and nowhere
	// else: every other field of every event is checked like any sink.
	for streamName, recorder := range map[string]*streamRecorder{"the writer's stream": writerStream, "the replica's stream": replicaStream} {
		deadline := time.Now().Add(5 * time.Second)
		previewedValues := make(map[string]bool)
		for {
			for _, event := range recorder.events(t) {
				for _, entry := range streamEntries(event) {
					payload, _ := entry["payload"].(string)
					previewed, err := base64.StdEncoding.DecodeString(payload)
					if err != nil {
						t.Fatalf("%s: payload is not base64: %v", streamName, err)
					}
					previewedValues[string(previewed)] = true
				}
			}
			if previewedValues[string(httpPut.value)] && previewedValues[string(httpOverwrite.value)] && previewedValues[string(mcpStore.value)] {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s never carried the previews of the accepted writes (it carried %d distinct payloads)", streamName, len(previewedValues))
			}
			time.Sleep(10 * time.Millisecond)
		}
		for _, event := range recorder.events(t) {
			for _, entry := range streamEntries(event) {
				delete(entry, "payload")
			}
			eventWithoutPayloads, _ := json.Marshal(event)
			sinks.record(streamName+" outside the payload field", string(eventWithoutPayloads))
		}
	}
}
