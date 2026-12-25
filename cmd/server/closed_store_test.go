package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"sopholeth/internal/gossip"
)

// TestWriteToClosedStoreAnswers503 covers #177: ClusterNode.Stop closes the
// store, and a write that still reaches the node afterwards (a request that
// outlived the shutdown drain, or a peer message on a connection not yet
// closed) was answered 500 like an internal fault. The node is going away,
// which is what 503 says; GET /v1/stream already answers a closed store that
// way, with Retry-After: 5.
func TestWriteToClosedStoreAnswers503(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	router := server.Router()
	if err := server.clusterNode.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}

	clientWrite := httptest.NewRequest(http.MethodPut, "/v1/data/late-client-write", strings.NewReader("value"))
	clientWrite.Header.Set("X-TTL", "600")

	peerMessage, err := json.Marshal(gossip.SimpleMessage{
		Type: string(gossip.MessageTypePut), From: "late-peer", Key: "late-peer-write",
		Data: []byte("value"), TTL: 600, MessageID: gossip.NewMessageID(),
	})
	if err != nil {
		t.Fatal(err)
	}
	peerWrite := httptest.NewRequest(http.MethodPost, "/v1/gossip/message", strings.NewReader(string(peerMessage)))

	for requestName, request := range map[string]*http.Request{"client PUT": clientWrite, "peer PUT": peerWrite} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		if response.Code != http.StatusServiceUnavailable {
			t.Errorf("%s to a closed store: status %d (%s), want 503", requestName, response.Code, strings.TrimSpace(response.Body.String()))
		}
		if retryAfter := response.Header().Get("Retry-After"); retryAfter != "5" {
			t.Errorf("%s to a closed store: Retry-After %q, want \"5\"", requestName, retryAfter)
		}
	}
	for _, key := range []string{"late-client-write", "late-peer-write"} {
		if _, exists := server.clusterNode.Get(key); exists {
			t.Errorf("%s was stored by a closed store", key)
		}
	}
}
