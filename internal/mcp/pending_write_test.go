package mcp

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/storage"
)

// Regression tests for #170: the store tool adds no deadline of its own, so
// a write whose call context ends while quorum is stalled reports
// quorum_status "pending", not an error. A context that ended before the
// store, or a store that failed, is still an error.

// newStalledQuorumClusterNode returns a started node with replication factor
// 3, one enclave peer that accepts gossip and never ACKs, the given write
// timeout, and a store capacity of maxStorageBytes (0 = unlimited). Quorum is
// (min(2 enclave nodes, 3) / 2) + 1 = 2, so the local copy alone never
// confirms a write.
func newStalledQuorumClusterNode(t *testing.T, maxStorageBytes int64, writeTimeout time.Duration) *cluster.ClusterNode {
	t.Helper()
	silentPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(silentPeer.Close)
	silentPeerPort := silentPeer.Listener.Addr().(*net.TCPAddr).Port

	clusterNode := cluster.NewClusterNode("mcp-stalled", "localhost", 0, 8080, 3, maxStorageBytes, writeTimeout, "", "default")
	ctx, cancel := context.WithCancel(context.Background())
	if err := clusterNode.Start(ctx, nil); err != nil {
		t.Fatalf("failed to start cluster node: %v", err)
	}
	t.Cleanup(func() {
		clusterNode.Stop()
		cancel()
	})
	if response := clusterNode.HandleBootstrap(&gossip.BootstrapRequest{
		NodeID: "silent-peer", Address: "127.0.0.1", GossipPort: silentPeerPort, HTTPPort: silentPeerPort, Enclave: "default",
	}); !response.Success {
		t.Fatal("bootstrap registration of the silent peer rejected")
	}
	return clusterNode
}

// newStalledQuorumMCPServer returns an MCP server whose node has one enclave
// peer that never ACKs, a write timeout of an hour, and a store capacity of
// maxStorageBytes (0 = unlimited).
func newStalledQuorumMCPServer(t *testing.T, maxStorageBytes int64) (*Server, *cluster.ClusterNode) {
	t.Helper()
	clusterNode := newStalledQuorumClusterNode(t, maxStorageBytes, time.Hour)
	return NewServer(clusterNode, strings.NewReader(""), io.Discard, 300, 86400), clusterNode
}

// openStalledQuorumStream runs an MCP server over pipes on a node whose
// quorum never confirms and whose write timeout is writeTimeout, so every
// store call waits out the timeout and nothing else.
func openStalledQuorumStream(t *testing.T, writeTimeout time.Duration) *stream {
	t.Helper()
	clusterNode := newStalledQuorumClusterNode(t, 0, writeTimeout)
	requestReader, requestWriter := io.Pipe()
	responseReader, responseWriter := io.Pipe()
	stalledStream := &stream{
		t:    t,
		srv:  NewServer(clusterNode, requestReader, responseWriter, 300, 86400),
		inW:  requestWriter,
		br:   bufio.NewReader(responseReader),
		done: make(chan error, 1),
		cn:   clusterNode,
		outW: responseWriter,
	}
	go func() { stalledStream.done <- stalledStream.srv.Run(context.Background()) }()
	// Registered after the node's cleanup, so the server exits before the
	// node stops.
	t.Cleanup(func() {
		requestWriter.Close()
		select {
		case <-stalledStream.done:
		case <-time.After(5 * time.Second):
			t.Error("server did not exit")
		}
		responseWriter.Close()
	})
	return stalledStream
}

// sortedFieldNames returns the field names of a tool payload in order.
func sortedFieldNames(payload map[string]any) []string {
	fieldNames := make([]string, 0, len(payload))
	for fieldName := range payload {
		fieldNames = append(fieldNames, fieldName)
	}
	sort.Strings(fieldNames)
	return fieldNames
}

// The store tool, called over JSON-RPC, reports quorum_status "pending" when
// NODE_WRITE_TIMEOUT ends a quorum wait no peer answers (#131). The result
// has the same fields as a confirmed one, and the value is stored locally:
// retrieve returns it.
func TestStoreToolCallReportsPendingWhenWriteTimeoutEndsStalledQuorum(t *testing.T) {
	confirmedStream := openStream(t)
	defer confirmedStream.close()
	const storeCall = `{"name":"store","arguments":{"data":"stalled-value","ttl_seconds":600,"key":"stalled-key"}}`
	confirmedResult := toolContent(t, confirmedStream.call("tools/call", storeCall))
	if confirmedResult["quorum_status"] != "confirmed" {
		t.Fatalf("single-node quorum_status = %v, want confirmed", confirmedResult["quorum_status"])
	}

	stalledStream := openStalledQuorumStream(t, 200*time.Millisecond)
	storeStartedAt := time.Now()
	storeResponse := stalledStream.call("tools/call", storeCall)
	if isError, _ := storeResponse["result"].(map[string]any)["isError"].(bool); isError {
		t.Fatalf("store with stalled quorum returned a tool error: %+v", storeResponse)
	}
	pendingResult := toolContent(t, storeResponse)
	if pendingResult["quorum_status"] != "pending" {
		t.Fatalf("quorum_status = %v, want pending", pendingResult["quorum_status"])
	}

	pendingFieldNames, confirmedFieldNames := sortedFieldNames(pendingResult), sortedFieldNames(confirmedResult)
	if !slices.Equal(pendingFieldNames, confirmedFieldNames) {
		t.Errorf("pending result fields %v differ from confirmed result fields %v", pendingFieldNames, confirmedFieldNames)
	}
	for _, requiredField := range []string{"key", "ttl_seconds", "expires_at", "quorum_status"} {
		if _, present := pendingResult[requiredField]; !present {
			t.Errorf("pending result lacks %q: %+v", requiredField, pendingResult)
		}
	}
	if pendingResult["key"] != "stalled-key" {
		t.Errorf("key = %v, want stalled-key", pendingResult["key"])
	}
	if pendingResult["ttl_seconds"] != float64(600) {
		t.Errorf("ttl_seconds = %v, want 600", pendingResult["ttl_seconds"])
	}
	expiresAtText, _ := pendingResult["expires_at"].(string)
	expiresAt, err := time.Parse(time.RFC3339, expiresAtText)
	if err != nil {
		t.Errorf("expires_at = %v, want an RFC 3339 time: %v", pendingResult["expires_at"], err)
	} else if earliestExpiry := storeStartedAt.Add(599 * time.Second); expiresAt.Before(earliestExpiry) {
		t.Errorf("expires_at = %v, want at least %v", expiresAt, earliestExpiry)
	}

	retrieved := toolContent(t, stalledStream.call("tools/call", `{"name":"retrieve","arguments":{"key":"stalled-key"}}`))
	if retrieved["data"] != "stalled-value" {
		t.Errorf("retrieve after a pending store returned %+v, want data stalled-value", retrieved)
	}
}

func TestStorePendingWhenContextEndsStalledQuorum(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		endEarly func() (context.Context, context.CancelFunc)
	}{
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 300*time.Millisecond)
		}},
		{"client cancel", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(200*time.Millisecond, cancel)
			return ctx, cancel
		}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			server, clusterNode := newStalledQuorumMCPServer(t, 0)
			ctx, cancel := testCase.endEarly()
			defer cancel()

			payload, err := server.toolStore(ctx, map[string]any{"key": "stalled-key", "data": "stalled-value", "ttl_seconds": 600})
			if err != nil {
				t.Fatalf("store returned error %v, want quorum_status pending", err)
			}
			if status := payload.(map[string]any)["quorum_status"]; status != "pending" {
				t.Fatalf("quorum_status = %v, want pending", status)
			}
			if stored, exists := clusterNode.Get("stalled-key"); !exists || string(stored) != "stalled-value" {
				t.Fatalf("node holds %q (exists=%v), want the stored value", stored, exists)
			}
		})
	}
}

func TestStoreFailsWhenContextEndedBeforeStore(t *testing.T) {
	server, clusterNode := newStalledQuorumMCPServer(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := server.toolStore(ctx, map[string]any{"key": "gone-key", "data": "never-stored", "ttl_seconds": 600}); err == nil {
		t.Fatal("store succeeded for a call whose context had already ended")
	}
	if _, exists := clusterNode.Get("gone-key"); exists {
		t.Fatal("node stored a write whose call had already ended")
	}
}

func TestStoreFailsWhenStoreFullWithStalledQuorum(t *testing.T) {
	server, _ := newStalledQuorumMCPServer(t, 64)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	_, err := server.toolStore(ctx, map[string]any{"key": "too-big", "data": strings.Repeat("x", 128), "ttl_seconds": 600})
	if err == nil || !strings.Contains(err.Error(), "storage capacity exceeded") {
		t.Fatalf("store returned %v, want storage capacity exceeded", err)
	}
}

// TestStoreExpiryDoesNotIncludeTheQuorumWait covers #177: the store result's
// expires_at was computed after Put returned, so on the pending path it was
// late by the whole write timeout. The entry's lifetime starts when the node
// stores it, before the quorum wait.
func TestStoreExpiryDoesNotIncludeTheQuorumWait(t *testing.T) {
	// Longer than the one-second resolution of expires_at, so a result that
	// includes the wait differs from the stored entry by two seconds.
	const writeTimeout = 2 * time.Second
	stalledStream := openStalledQuorumStream(t, writeTimeout)

	stored := toolContent(t, stalledStream.call("tools/call",
		`{"name":"store","arguments":{"data":"value","ttl_seconds":600,"key":"expiry-key"}}`))
	if stored["quorum_status"] != "pending" {
		t.Fatalf("quorum_status = %v, want pending", stored["quorum_status"])
	}
	retrieved := toolContent(t, stalledStream.call("tools/call", `{"name":"retrieve","arguments":{"key":"expiry-key"}}`))

	reportedExpiryText, _ := stored["expires_at"].(string)
	actualExpiryText, _ := retrieved["expires_at"].(string)
	reportedExpiry, reportedErr := time.Parse(time.RFC3339, reportedExpiryText)
	actualExpiry, actualErr := time.Parse(time.RFC3339, actualExpiryText)
	if reportedErr != nil || actualErr != nil {
		t.Fatalf("expires_at values %q and %q are not RFC 3339 times", reportedExpiryText, actualExpiryText)
	}
	// Both are whole seconds and the store happens just after the estimate
	// is taken, so they may fall either side of one second boundary.
	if difference := reportedExpiry.Sub(actualExpiry).Abs(); difference > time.Second {
		t.Fatalf("store reported expires_at %s, the stored entry expires at %s: %v apart after a %v quorum wait",
			reportedExpiryText, actualExpiryText, difference, writeTimeout)
	}
}

// TestStoreAfterNodeStopIsAToolError pins what store answers when the write
// reaches a node whose store is closed (#177): a tool error that says so,
// not a result, and nothing stored. Over HTTP the same error is a 503.
func TestStoreAfterNodeStopIsAToolError(t *testing.T) {
	clusterNode, server, _, _, _, _ := newTestServer(t)
	if err := clusterNode.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}

	result, err := server.toolStore(context.Background(), map[string]any{"key": "late-write", "data": "value", "ttl_seconds": 600})
	if err == nil || !strings.Contains(err.Error(), storage.ErrStoreClosed.Error()) {
		t.Fatalf("store on a stopped node returned result %v and error %v, want an error naming the closed store", result, err)
	}
	if _, exists := clusterNode.Get("late-write"); exists {
		t.Fatal("a stopped node stored the write")
	}
}
