package main

import (
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
)

// TestWSChildPutNotEchoedToOriginator pins #175 item 3: a substrate fans a
// PUT out to the children in its enclave, but never to the child named in
// the PUT's from. A transient's own write reaches its substrate over HTTP
// gossip, so the PUT is delivered here the way the gossip endpoint
// delivers it.
func TestWSChildPutNotEchoedToOriginator(t *testing.T) {
	srv, cn, _, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	originChild := attachRawChild(t, srv, "origin-child", "default")
	defer originChild.Close(gws.CloseNormalClosure, "")
	otherChild := attachRawChild(t, srv, "other-child", "default")
	defer otherChild.Close(gws.CloseNormalClosure, "")

	originPuts := make(chan string, 4)
	originChild.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypePut {
			originPuts <- m.MessageID
		}
	})
	otherPuts := make(chan string, 4)
	otherChild.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypePut {
			otherPuts <- m.MessageID
		}
	})

	if err := cn.HandleGossipMessage(&gossip.Message{
		Type: gossip.MessageTypePut, From: "origin-child",
		Key: "echo-key", Data: []byte("v"), TTL: 300,
		Timestamp: time.Now(), MessageID: "echo-put",
	}); err != nil {
		t.Fatalf("HandleGossipMessage: %v", err)
	}

	// The other child receiving it shows the fan-out ran.
	select {
	case messageID := <-otherPuts:
		if messageID != "echo-put" {
			t.Fatalf("other child got PUT %q, want echo-put", messageID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("other same-enclave child never received the PUT")
	}
	select {
	case messageID := <-originPuts:
		t.Errorf("substrate echoed PUT %s back to the child that sent it", messageID)
	case <-time.After(200 * time.Millisecond):
	}
}
