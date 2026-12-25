package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/node"
	"sopholeth/internal/transport/ws"
	"sopholeth/internal/tree"
)

// largestDefaultKeyValueLimit is the largest NODE_MAX_VALUE_BYTES the
// startup check admits with the default 1 KiB key limit: the 10 MiB message
// ceiling, less the WebSocket envelope (256), the escaped key (6144), the
// escaped message ID (6528) and the rest of the message (8192), in whole
// base64 groups of four bytes that each carry three value bytes.
const largestDefaultKeyValueLimit = 7848480

// routerNodeOptions configures a routerNode. Zero values mean: the default
// write limits, replication factor 3, a 30-second write timeout, unlimited
// storage, no seeds and no cluster secret (open gossip).
type routerNodeOptions struct {
	limits            cluster.WriteLimits
	replicationFactor int
	writeTimeout      time.Duration
	maxStorageBytes   int64
	seeds             []string
	clusterSecret     string
}

// routerNode is one node behind the production HTTP wiring on a real
// listener: the handler newHTTPServer builds (the router with its
// middleware, and /v1/ws beside it), a substrate tree manager, and the
// request body ceiling main.go configures. Nodes built this way reach each
// other over real HTTP gossip and accept WebSocket children.
type routerNode struct {
	server      *HTTPServer
	clusterNode *cluster.ClusterNode
	httpServer  *httptest.Server
	hostPort    string
}

func newRouterNode(t *testing.T, nodeID string, options routerNodeOptions) *routerNode {
	t.Helper()
	if options.limits == (cluster.WriteLimits{}) {
		options.limits = cluster.DefaultWriteLimits()
	}
	if options.replicationFactor == 0 {
		options.replicationFactor = 3
	}
	if options.writeTimeout == 0 {
		options.writeTimeout = 30 * time.Second
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	listenPort := listener.Addr().(*net.TCPAddr).Port

	clusterNode := cluster.NewClusterNode(nodeID, "127.0.0.1", listenPort, listenPort,
		options.replicationFactor, options.maxStorageBytes, options.writeTimeout, options.clusterSecret, "default")
	if err := clusterNode.SetWriteLimits(options.limits); err != nil {
		t.Fatalf("write limits: %v", err)
	}
	clusterNode.SetInbound(true)
	treeManager := tree.NewManager(
		&gossip.Node{ID: gossip.NodeID(nodeID), Address: "127.0.0.1", Port: listenPort, HTTPPort: listenPort, Enclave: "default", Inbound: string(tree.InboundTrue)},
		clusterPeerer{cn: clusterNode},
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren},
	)
	clusterNode.SetChildBroadcaster(treeManager)

	securityMiddleware := node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit:      node.RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 2000, GlobalRate: 100000, GlobalBurst: 200000},
		PeerRate:       100000,
		PeerBurst:      200000,
		MaxRequestSize: maxRequestBodyBytes,
	})
	server := &HTTPServer{
		clusterNode: clusterNode,
		treeManager: treeManager,
		nodeID:      nodeID,
		network:     "private",
		minTTL:      clusterNode.WriteLimits().MinTTLSeconds,
		maxTTL:      clusterNode.WriteLimits().MaxTTLSeconds,
		startTime:   time.Now(),
		securityMW:  securityMiddleware,
		streamDone:  make(chan struct{}),
	}

	// Serve before the node starts, so a seed's answer and the first gossip
	// find the listener.
	httpServer := httptest.NewUnstartedServer(server.newHTTPServer().Handler)
	_ = httpServer.Listener.Close()
	httpServer.Listener = listener
	httpServer.Start()

	nodeContext, cancelNode := context.WithCancel(context.Background())
	if err := clusterNode.Start(nodeContext, options.seeds); err != nil {
		t.Fatalf("start node %s: %v", nodeID, err)
	}
	t.Cleanup(func() {
		close(server.streamDone)
		httpServer.CloseClientConnections()
		httpServer.Close()
		securityMiddleware.Close()
		treeManager.Stop()
		_ = clusterNode.Stop()
		cancelNode()
	})
	return &routerNode{
		server:      server,
		clusterNode: clusterNode,
		httpServer:  httpServer,
		hostPort:    listener.Addr().String(),
	}
}

// waitForPeerCount waits until the node's peer table holds wantPeers peers.
func (routerNode *routerNode) waitForPeerCount(t *testing.T, wantPeers int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(routerNode.clusterNode.Topology()) != wantPeers {
		if time.Now().After(deadline) {
			t.Fatalf("node has %d peers, want %d", len(routerNode.clusterNode.Topology()), wantPeers)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// put writes value under key through the node's listener and returns the
// status and response body. The key is percent-encoded as one path segment.
func (routerNode *routerNode) put(t *testing.T, key string, value []byte) (int, string) {
	t.Helper()
	status, _, responseBody := routerNode.putWithResponse(t, key, value)
	return status, responseBody
}

// putWithResponse is put that also returns the response headers.
func (routerNode *routerNode) putWithResponse(t *testing.T, key string, value []byte) (int, http.Header, string) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPut, routerNode.httpServer.URL+"/v1/data/"+url.PathEscape(key), bytes.NewReader(value))
	if err != nil {
		t.Fatalf("new PUT request: %v", err)
	}
	request.Header.Set("X-TTL", "600")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("PUT: %v", err)
	}
	defer response.Body.Close()
	responseBody, _ := io.ReadAll(response.Body)
	return response.StatusCode, response.Header, string(responseBody)
}

// get reads key through the node's listener.
func (routerNode *routerNode) get(t *testing.T, key string) (int, []byte) {
	t.Helper()
	response, err := http.Get(routerNode.httpServer.URL + "/v1/data/" + url.PathEscape(key))
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read GET body: %v", err)
	}
	return response.StatusCode, responseBody
}

// attachPutCollectingChild attaches a WebSocket child to the node through
// /v1/ws and returns the PUTs the node sends down the pipe. The child's
// connection is a ws.Connection, so it enforces ws.MaxFrameBytes on what it
// receives exactly as a transient node does.
func attachPutCollectingChild(t *testing.T, parent *routerNode, childID string) <-chan *gossip.Message {
	t.Helper()
	child := attachRawChild(t, parent.httpServer, childID, "default")
	t.Cleanup(func() { child.Close(gws.CloseNormalClosure, "") })
	receivedPuts := make(chan *gossip.Message, 16)
	child.OnMessage(func(message *gossip.Message) {
		if message.Type == gossip.MessageTypePut {
			receivedPuts <- message
		}
	})
	return receivedPuts
}

// incompressibleBytes returns length reproducible pseudo-random bytes.
func incompressibleBytes(length int, seed int64) []byte {
	value := make([]byte, length)
	rand.New(rand.NewSource(seed)).Read(value)
	return value
}

// worstCaseKey is a key of keyBytes bytes that takes the most room a key
// can take on the wire: encoding/json writes each '<' as \u003c, six bytes,
// which is the factor MaxGossipBodyBytes allows for.
func worstCaseKey(keyBytes int) string {
	return strings.Repeat("<", keyBytes)
}

// TestWriteLimitsFitTransports covers #214 at the configuration level: the
// startup check admits limits whose largest message fits the 10 MiB ceiling
// on HTTP request bodies and WebSocket messages and refuses the rest, with
// a message that names both settings and the largest value limit that fits.
func TestWriteLimitsFitTransports(t *testing.T) {
	const mebibyte = 1024 * 1024
	for _, testCase := range []struct {
		name          string
		maxValueBytes int
		maxKeyBytes   int
		wantInError   []string // empty: the limits are admitted
	}{
		{name: "defaults", maxValueBytes: 100 * 1024, maxKeyBytes: 1024},
		{name: "1 MiB values", maxValueBytes: mebibyte, maxKeyBytes: 1024},
		{name: "largest value limit that fits", maxValueBytes: largestDefaultKeyValueLimit, maxKeyBytes: 1024},
		{
			name: "one byte over the largest", maxValueBytes: largestDefaultKeyValueLimit + 1, maxKeyBytes: 1024,
			wantInError: []string{"NODE_MAX_VALUE_BYTES=7848481", "NODE_MAX_KEY_BYTES=1024", "largest NODE_MAX_VALUE_BYTES is 7848480"},
		},
		{
			name: "8 MiB values", maxValueBytes: 8 * mebibyte, maxKeyBytes: 1024,
			wantInError: []string{"NODE_MAX_VALUE_BYTES=8388608", "11205676 bytes", "largest NODE_MAX_VALUE_BYTES is 7848480"},
		},
		{
			name: "16 MiB values", maxValueBytes: 16 * mebibyte, maxKeyBytes: 1024,
			wantInError: []string{"NODE_MAX_VALUE_BYTES=16777216", "largest NODE_MAX_VALUE_BYTES is 7848480"},
		},
		{
			// Twelve times the key limit is already over the ceiling.
			name: "keys that leave no room for a value", maxValueBytes: 100 * 1024, maxKeyBytes: mebibyte,
			wantInError: []string{"NODE_MAX_KEY_BYTES=1048576", "lower NODE_MAX_KEY_BYTES"},
		},
		{
			// A larger key limit lowers the largest value limit.
			name: "64 KiB keys with 7 MiB values", maxValueBytes: 7 * mebibyte, maxKeyBytes: 64 * 1024,
			wantInError: []string{"NODE_MAX_KEY_BYTES=65536", "largest NODE_MAX_VALUE_BYTES is 7267872"},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			limits := cluster.DefaultWriteLimits()
			limits.MaxValueBytes, limits.MaxKeyBytes = testCase.maxValueBytes, testCase.maxKeyBytes
			err := checkWriteLimitsFitTransports(limits, maxRequestBodyBytes)
			if len(testCase.wantInError) == 0 {
				if err != nil {
					t.Fatalf("limits refused, want admitted: %v", err)
				}
				// Admitted means the largest message really fits both paths.
				if needed := limits.MaxGossipBodyBytes(); needed > maxRequestBodyBytes || needed+ws.EnvelopeOverheadBytes > ws.MaxFrameBytes {
					t.Fatalf("admitted limits need a %d-byte message, over the %d-byte ceiling", needed, ws.MaxFrameBytes)
				}
				return
			}
			if err == nil {
				t.Fatalf("limits admitted, want refused: a %d-byte message does not fit %d bytes", limits.MaxGossipBodyBytes(), ws.MaxFrameBytes)
			}
			for _, wantText := range testCase.wantInError {
				if !strings.Contains(err.Error(), wantText) {
					t.Errorf("error lacks %q: %v", wantText, err)
				}
			}
		})
	}
}

// TestAtCapValueReplicatesOnEveryPath covers #214 through the production
// router: a value of exactly NODE_MAX_VALUE_BYTES written to /v1/data on one
// node reaches a peer over HTTP gossip and a WebSocket child over /v1/ws,
// byte for byte, at the default cap and at the largest cap the startup
// check admits. The key is at its cap too and escapes to six times its
// length, so the message is as large as these limits can make it.
func TestAtCapValueReplicatesOnEveryPath(t *testing.T) {
	for _, maxValueBytes := range []int{cluster.DefaultWriteLimits().MaxValueBytes, largestDefaultKeyValueLimit} {
		t.Run(fmt.Sprintf("NODE_MAX_VALUE_BYTES=%d", maxValueBytes), func(t *testing.T) {
			if testing.Short() && maxValueBytes > 1024*1024 {
				t.Skip("replicates a value of several MiB")
			}
			limits := cluster.DefaultWriteLimits()
			limits.MaxValueBytes = maxValueBytes
			if err := checkWriteLimitsFitTransports(limits, maxRequestBodyBytes); err != nil {
				t.Fatalf("the startup check refuses these limits: %v", err)
			}

			writer := newRouterNode(t, "at-cap-writer", routerNodeOptions{limits: limits})
			replica := newRouterNode(t, "at-cap-replica", routerNodeOptions{limits: limits, seeds: []string{writer.hostPort}})
			writer.waitForPeerCount(t, 1)
			replica.waitForPeerCount(t, 1)
			childPuts := attachPutCollectingChild(t, writer, "at-cap-child")

			key := worstCaseKey(limits.MaxKeyBytes)
			value := incompressibleBytes(maxValueBytes, 214)

			// Two nodes and replication factor 3 make the quorum 2, so 201
			// means the replica stored the value and its ACK was counted.
			status, responseBody := writer.put(t, key, value)
			if status != http.StatusCreated {
				t.Fatalf("PUT of a %d-byte value: status %d (%s), want 201: the peer did not confirm a copy", len(value), status, responseBody)
			}

			if status, replicated := replica.get(t, key); status != http.StatusOK || !bytes.Equal(replicated, value) {
				t.Fatalf("replica GET: status %d with %d bytes, want 200 with the %d bytes written", status, len(replicated), len(value))
			}

			select {
			case received := <-childPuts:
				if received.Key != key || !bytes.Equal(received.Data, value) {
					t.Fatalf("WebSocket child received key of %d bytes and value of %d bytes, want the %d-byte key and %d-byte value written",
						len(received.Key), len(received.Data), len(key), len(value))
				}
			case <-time.After(time.Minute):
				t.Fatalf("WebSocket child never received the %d-byte value", len(value))
			}

			// One byte more is refused by the client path, so nothing larger
			// than what was just replicated can be accepted.
			status, responseBody = writer.put(t, "one-byte-over", incompressibleBytes(maxValueBytes+1, 215))
			if status != http.StatusRequestEntityTooLarge {
				t.Fatalf("PUT of %d bytes: status %d (%s), want 413", maxValueBytes+1, status, responseBody)
			}
		})
	}
}

// TestValueCapOverTransportCeilingIsAcceptedButNotReplicated shows why the
// startup check exists (#214). These nodes are built without it, with an
// 8 MiB value cap. An 8 MiB value fits the client path, so the writer stores
// it and answers 202, but its gossip message is 11.2 MB: the peer's router
// refuses the body and the WebSocket child drops the connection. If this
// test starts failing because the value did replicate, the transport
// ceiling has moved and checkWriteLimitsFitTransports must move with it.
func TestValueCapOverTransportCeilingIsAcceptedButNotReplicated(t *testing.T) {
	if testing.Short() {
		t.Skip("writes an 8 MiB value")
	}
	limits := cluster.DefaultWriteLimits()
	limits.MaxValueBytes = 8 * 1024 * 1024
	if err := checkWriteLimitsFitTransports(limits, maxRequestBodyBytes); err == nil {
		t.Fatal("the startup check admits an 8 MiB value cap")
	}

	writer := newRouterNode(t, "over-ceiling-writer", routerNodeOptions{limits: limits, writeTimeout: 3 * time.Second})
	replica := newRouterNode(t, "over-ceiling-replica", routerNodeOptions{limits: limits, seeds: []string{writer.hostPort}})
	writer.waitForPeerCount(t, 1)
	replica.waitForPeerCount(t, 1)
	childPuts := attachPutCollectingChild(t, writer, "over-ceiling-child")

	const key = "over-ceiling"
	value := incompressibleBytes(limits.MaxValueBytes, 216)
	status, responseBody := writer.put(t, key, value)
	if status != http.StatusAccepted {
		t.Fatalf("PUT of an 8 MiB value: status %d (%s), want 202 (stored locally, never confirmed)", status, responseBody)
	}
	if status, stored := writer.get(t, key); status != http.StatusOK || !bytes.Equal(stored, value) {
		t.Fatalf("writer GET: status %d with %d bytes, want the value it accepted", status, len(stored))
	}
	if status, _ := replica.get(t, key); status != http.StatusNotFound {
		t.Fatalf("replica GET: status %d, want 404: the gossip body is over the request ceiling", status)
	}
	select {
	case received := <-childPuts:
		t.Fatalf("WebSocket child received a %d-byte value in a message over ws.MaxFrameBytes", len(received.Data))
	case <-time.After(500 * time.Millisecond):
	}
}

// TestNodeBinaryRefusesUnreplicableWriteLimits runs the real node binary:
// a value cap whose messages cannot fit the transports stops the node at
// startup with the reason, before it contacts a peer, and the largest cap
// the message names starts normally (#214).
func TestNodeBinaryRefusesUnreplicableWriteLimits(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := buildNodeBinary(t)

	t.Run("8 MiB value cap is refused", func(t *testing.T) {
		seed := newRecordingSeed(t)
		nodeProcess := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_PEERS="+seed.hostPort(),
			"NODE_MAX_VALUE_BYTES=8388608",
		)
		select {
		case err := <-nodeProcess.exited:
			if err == nil {
				t.Fatalf("node exited 0, want a startup failure\nnode output:\n%s", nodeProcess.output.String())
			}
		case <-time.After(15 * time.Second):
			t.Fatalf("node did not exit\nnode output:\n%s", nodeProcess.output.String())
		}
		for _, wantText := range []string{
			"Invalid write limits: NODE_MAX_VALUE_BYTES=8388608 with NODE_MAX_KEY_BYTES=1024 cannot be replicated",
			fmt.Sprintf("largest NODE_MAX_VALUE_BYTES is %d", largestDefaultKeyValueLimit),
		} {
			if !strings.Contains(nodeProcess.output.String(), wantText) {
				t.Errorf("node output lacks %q:\n%s", wantText, nodeProcess.output.String())
			}
		}
		if requests := seed.bootstrapCount(); requests != 0 {
			t.Errorf("node sent %d bootstrap requests before refusing its write limits", requests)
		}
	})

	t.Run("largest value cap that fits starts", func(t *testing.T) {
		nodeProcess := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			fmt.Sprintf("NODE_MAX_VALUE_BYTES=%d", largestDefaultKeyValueLimit),
		)
		nodeProcess.waitForLogLine(t, "Node online.", 15*time.Second)
		nodeProcess.terminateAndExpectCleanExit(t)
	})
}
