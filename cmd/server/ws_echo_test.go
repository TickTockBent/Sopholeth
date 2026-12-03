package main

import (
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
)

// TestWSChildPutNotEchoedToOriginator pins #175 item 3: a substrate fans a
// child's PUT out to the other children in its enclave, but never back to
// the child that sent it.
func TestWSChildPutNotEchoedToOriginator(t *testing.T) {
	srv, _, _, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	originChild := attachRawChild(t, srv, "origin-child", "default")
	defer originChild.Close(gws.CloseNormalClosure, "")
	otherChild := attachRawChild(t, srv, "other-child", "default")
	defer otherChild.Close(gws.CloseNormalClosure, "")

	originPuts := make(chan string, 4)
	originAcks := make(chan string, 4)
	originChild.OnMessage(func(m *gossip.Message) {
		switch m.Type {
		case gossip.MessageTypePut:
			originPuts <- m.MessageID
		case gossip.MessageTypeAck:
			originAcks <- m.MessageID
		}
	})
	otherPuts := make(chan string, 4)
	otherChild.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypePut {
			otherPuts <- m.MessageID
		}
	})

	if err := originChild.SendGossip(&gossip.Message{
		Type: gossip.MessageTypePut, From: "origin-child",
		Key: "echo-key", Data: []byte("v"), TTL: 300,
		Timestamp: time.Now(), MessageID: "echo-put",
	}); err != nil {
		t.Fatalf("send put: %v", err)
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
	// The originator still gets the substrate's ACK for its write.
	select {
	case messageID := <-originAcks:
		if messageID != "echo-put" {
			t.Fatalf("originator got ACK %q, want echo-put", messageID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("originator never received the substrate's ACK")
	}
	select {
	case messageID := <-originPuts:
		t.Errorf("substrate echoed PUT %s back to the child that sent it", messageID)
	case <-time.After(200 * time.Millisecond):
	}
}
