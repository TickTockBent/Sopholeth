package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"sopholeth/internal/gossip"
)

// postAddressedGossip delivers a gossip message from sender addressed to
// recipient at node's gossip endpoint and returns the HTTP status.
func postAddressedGossip(t *testing.T, node *testNode, messageType gossip.MessageType, sender, recipient gossip.NodeID, key, messageID string) int {
	t.Helper()
	body, err := json.Marshal(gossip.SimpleMessage{
		Type:      string(messageType),
		From:      string(sender),
		To:        string(recipient),
		Key:       key,
		Data:      []byte("value"),
		TTL:       300,
		Timestamp: time.Now().Unix(),
		MessageID: messageID,
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	response, err := http.Post("http://"+node.addr()+"/v1/gossip/message", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST gossip %s: %v", messageType, err)
	}
	io.Copy(io.Discard, response.Body)
	response.Body.Close()
	return response.StatusCode
}

// An ACK addressed to another node is not counted, even when its MessageID
// matches a pending write here (#213). The same ACK addressed here is.
func TestAckAddressedElsewhereIsNotCounted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	origin, peers := startAckOrigin(t, ctx, 3, "peer-a", "peer-b")

	result := startPut(ctx, origin, "addressed")
	messageID := awaitPutMessageID(t, peers, "addressed")
	if status := postAddressedGossip(t, origin, gossip.MessageTypeAck, "peer-a", "someone-else", "addressed", messageID); status == http.StatusOK {
		t.Fatal("ACK addressed to another node was accepted")
	}
	if !isPending(origin, messageID) {
		t.Fatal("ACK addressed to another node completed the write")
	}
	writeOp := pendingWriteOperation(t, origin, messageID)
	origin.node.writesMutex.RLock()
	counted := writeOp.confirmations()
	origin.node.writesMutex.RUnlock()
	if counted != 1 { // the local copy only
		t.Fatalf("ACK addressed elsewhere was counted: %d confirmations, want 1 (local copy)", counted)
	}
	ackFrom(t, origin, "peer-a", "addressed", messageID)
	expectPutResult(t, result, nil, "ACK addressed to the origin")
}

// A PUT addressed to another node is rejected and not stored.
func TestPutAddressedElsewhereIsRejected(t *testing.T) {
	node := newTestNode(t, "receiver", "default", 3)
	err := node.node.HandleGossipMessage(&gossip.Message{
		Type: gossip.MessageTypePut, From: "peer", To: "someone-else",
		Key: "misaddressed", Data: []byte("value"), TTL: 300, MessageID: gossip.NewMessageID(),
	})
	if !errors.Is(err, gossip.ErrWrongRecipient) {
		t.Fatalf("PUT addressed elsewhere: error %v, want ErrWrongRecipient", err)
	}
	if _, found := node.node.Get("misaddressed"); found {
		t.Fatal("PUT addressed elsewhere was stored")
	}
}
