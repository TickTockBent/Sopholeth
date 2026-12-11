package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// TestWSStalledChildDoesNotDelayClientWritesOrSiblings attaches two
// same-enclave children to a substrate: one reads normally, the other
// completes its hello and then never reads again (a suspended laptop or a
// half-open TCP flow). Client writes at the substrate fan out to both. Once
// the stalled child's socket buffers fill, the writes must still return
// promptly, the healthy sibling must still receive every write, and the
// stalled child must be disconnected.
func TestWSStalledChildDoesNotDelayClientWritesOrSiblings(t *testing.T) {
	srv, cn, tm, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	healthy := attachRawChild(t, srv, "transient-healthy", "default")
	defer healthy.Close(gws.CloseNormalClosure, "")
	healthyPuts := make(chan string, 16)
	healthy.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypePut {
			healthyPuts <- m.Key
		}
	})

	stalled := attachSilentChild(t, srv, "transient-stalled", "default")
	defer stalled.Close()

	deadline := time.Now().Add(2 * time.Second)
	for tm.ChildCount() != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("ChildCount = %d, want 2 after both hellos", tm.ChildCount())
		}
		time.Sleep(10 * time.Millisecond)
	}

	value := bytes.Repeat([]byte("v"), 64*1024)
	const writeCount = 600
	var slowestPut time.Duration
	stalledDropped := false
	for i := 0; i < writeCount; i++ {
		key := "stall-" + strconv.Itoa(i)
		putStart := time.Now()
		if err := cn.Put(context.Background(), key, value, 10*time.Minute); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
		if elapsed := time.Since(putStart); elapsed > slowestPut {
			slowestPut = elapsed
		}
		if slowestPut > time.Second {
			t.Fatalf("Put(%s) took %v: a stalled child is delaying client writes", key, slowestPut)
		}
		// Pace on the healthy sibling, so only the stalled child falls behind.
		select {
		case got := <-healthyPuts:
			if got != key {
				t.Fatalf("healthy child got %s, want %s", got, key)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("healthy child never received %s: the stalled sibling is holding it up", key)
		}
		if tm.ChildCount() == 1 {
			stalledDropped = true
			break
		}
	}
	if !stalledDropped {
		deadline = time.Now().Add(2 * time.Second)
		for tm.ChildCount() != 1 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if n := tm.ChildCount(); n != 1 {
			t.Fatalf("ChildCount = %d after %d writes, want the stalled child disconnected", n, writeCount)
		}
	}
	if _, ok := tm.Children()["transient-healthy"]; !ok {
		t.Fatal("the healthy child was disconnected; only the stalled one should be")
	}
	t.Logf("slowest client Put: %v", slowestPut)
}

// attachSilentChild dials /v1/ws with a bare gorilla connection, sends a
// hello for nodeID and then never reads, so the substrate's writes back up
// in the socket buffers.
func attachSilentChild(t *testing.T, srv *httptest.Server, nodeID, enclave string) *gws.Conn {
	t.Helper()
	u, _ := url.Parse(srv.URL)
	dialer := &gws.Dialer{HandshakeTimeout: 2 * time.Second}
	raw, resp, err := dialer.Dial("ws://"+u.Host+"/v1/ws", nil)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatalf("dial /v1/ws: %v", err)
	}
	hello, err := json.Marshal(ws.HelloPayload{
		NodeID: nodeID, Enclave: enclave,
		Capabilities: ws.Capabilities{Inbound: "false"},
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	frame, err := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeHello, Payload: hello})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	if err := raw.WriteMessage(gws.TextMessage, frame); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	return raw
}
