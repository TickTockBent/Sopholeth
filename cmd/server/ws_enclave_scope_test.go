package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// Adversarial custom-frame tests for #173: a WS child whose hello names a
// different enclave is a topology-only attachment. Its data frames must not
// be stored or relayed into the substrate's enclave, must not be ACKed by
// the substrate, and must not count toward the substrate's own quorums.

// attachRawChild dials /v1/ws, sends a hello for nodeID in enclave, and
// waits for the welcome.
func attachRawChild(t *testing.T, srv *httptest.Server, nodeID, enclave string) *ws.Connection {
	t.Helper()
	child := dialWS(t, srv)
	welcomeCh := make(chan struct{}, 1)
	child.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
		if msg.Type == ws.AttachmentTypeWelcome {
			select {
			case welcomeCh <- struct{}{}:
			default:
			}
		}
	})
	if err := child.SendAttachment(ws.AttachmentTypeHello, ws.HelloPayload{
		NodeID: nodeID, Enclave: enclave,
		Capabilities: ws.Capabilities{Inbound: "false"},
	}); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	select {
	case <-welcomeCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("no welcome for %s", nodeID)
	}
	return child
}

// sendFrameBarrier sends a SYNC advertising barrierID over child and waits
// until the substrate has learned that peer. The WS read loop dispatches
// frames in order, so every frame sent before the barrier has been fully
// handled once it returns. The advertised peer sits in its own enclave so
// it never joins the substrate's replication set.
func sendFrameBarrier(t *testing.T, child *ws.Connection, cn *cluster.ClusterNode, barrierID string) {
	t.Helper()
	if err := child.SendGossip(&gossip.Message{
		Type:      gossip.MessageTypeSync,
		From:      gossip.NodeID(barrierID),
		Timestamp: time.Now(),
		MessageID: "barrier-" + barrierID,
		NodeInfo: &gossip.Node{
			ID: gossip.NodeID(barrierID), Address: "127.0.0.1", HTTPPort: 1,
			Enclave: "barrier-enclave",
		},
	}); err != nil {
		t.Fatalf("send barrier: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, peer := range cn.Topology() {
			if string(peer.ID) == barrierID {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("barrier peer %s never registered; frames from child not processed", barrierID)
}

func TestWSCrossEnclaveChildPutNotStoredRelayedOrAcked(t *testing.T) {
	srv, cn, tm, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	child := attachRawChild(t, srv, "cross-child", "other-enclave")
	defer child.Close(gws.CloseNormalClosure, "")

	ackCh := make(chan *gossip.Message, 4)
	child.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypeAck {
			ackCh <- m
		}
	})

	// Plain PUT frame.
	if err := child.SendGossip(&gossip.Message{
		Type: gossip.MessageTypePut, From: "cross-child",
		Key: "cross-key", Data: []byte("cross-value"), TTL: 300,
		Timestamp: time.Now(), MessageID: "cross-put-1",
	}); err != nil {
		t.Fatalf("send put: %v", err)
	}
	// PUT smuggled inside a topology_sync envelope: the cluster handler
	// dispatches on the inner type, so the gate must too.
	if err := child.SendAttachment(ws.AttachmentTypeTopologySync, &gossip.SimpleMessage{
		Type: string(gossip.MessageTypePut), From: "cross-child",
		Key: "smuggled-key", Data: []byte("smuggled-value"), TTL: 300,
		Timestamp: time.Now().Unix(), MessageID: "cross-put-2",
	}); err != nil {
		t.Fatalf("send smuggled put: %v", err)
	}

	sendFrameBarrier(t, child, cn, "barrier-put")

	for _, key := range []string{"cross-key", "smuggled-key"} {
		if data, ok := cn.Get(key); ok {
			t.Errorf("substrate stored cross-enclave child PUT %s=%q", key, data)
		}
	}
	for _, messageID := range []string{"cross-put-1", "cross-put-2"} {
		if tm.LookupAckRoute(messageID) != nil {
			t.Errorf("ACK route recorded for dropped PUT %s", messageID)
		}
	}
	// Forwarding into the enclave happens only after a successful local
	// store in handlePutMessage, so an absent replica also means no relay.
	select {
	case ack := <-ackCh:
		t.Errorf("substrate ACKed cross-enclave child PUT %s (counted as a quorum vote)", ack.MessageID)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestWSCrossEnclaveChildAckNotCountedTowardQuorum(t *testing.T) {
	// The originator-side rule from #164 (count only same-enclave peers in
	// the peer table) already refuses this ACK; the WS gate drops it
	// earlier. This keeps both in place on the WS path.
	//
	// RF 3 with one known enclave peer → quorum 2: the local write alone
	// cannot confirm, so the write stays pending until a second vote.
	srv, cn, _, cleanup := newSubstrateTestServerWith(t, 3, 2*time.Second)
	defer cleanup()

	// A silent enclave peer that records the PUT (to learn its message ID)
	// and never ACKs.
	putIDs := make(chan string, 4)
	enclavePeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var wire gossip.SimpleMessage
		if json.Unmarshal(body, &wire) == nil && wire.Type == string(gossip.MessageTypePut) {
			select {
			case putIDs <- wire.MessageID:
			default:
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer enclavePeer.Close()
	if err := cn.HandleGossipMessage(&gossip.Message{
		Type: gossip.MessageTypeSync, From: "enclave-peer", Timestamp: time.Now(), MessageID: "add-enclave-peer",
		NodeInfo: &gossip.Node{ID: "enclave-peer", HTTPOrigin: enclavePeer.URL, Enclave: "default"},
	}); err != nil {
		t.Fatalf("add enclave peer: %v", err)
	}

	child := attachRawChild(t, srv, "cross-child", "other-enclave")
	defer child.Close(gws.CloseNormalClosure, "")

	putResult := make(chan error, 1)
	go func() {
		putResult <- cn.Put(context.Background(), "quorum-key", []byte("v"), 300*time.Second)
	}()

	var messageID string
	select {
	case messageID = <-putIDs:
	case <-time.After(2 * time.Second):
		t.Fatal("enclave peer never received the PUT")
	}

	if err := child.SendGossip(&gossip.Message{
		Type: gossip.MessageTypeAck, From: "cross-child", To: "substrate-1",
		Key: "quorum-key", MessageID: messageID, Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("send ack: %v", err)
	}
	sendFrameBarrier(t, child, cn, "barrier-ack")

	select {
	case err := <-putResult:
		if err == nil {
			t.Fatal("cross-enclave child ACK confirmed the substrate's write")
		}
		t.Fatalf("write finished before the ACK was checked: %v", err)
	default:
	}

	select {
	case err := <-putResult:
		if !errors.Is(err, cluster.ErrQuorumTimeout) {
			t.Fatalf("Put: got %v, want ErrQuorumTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Put never returned")
	}
}

func TestWSCrossEnclaveChildAckNotRelayedToOtherChild(t *testing.T) {
	// An ACK addressed to another node is never counted, but a substrate
	// relays it to the child whose PUT carried that message ID. Without the
	// gate, a cross-enclave child could feed ACKs into a same-enclave
	// child's write.
	srv, cn, tm, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	sameEnclaveChild := attachRawChild(t, srv, "same-child", "default")
	defer sameEnclaveChild.Close(gws.CloseNormalClosure, "")
	ackSenders := make(chan gossip.NodeID, 4)
	sameEnclaveChild.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypeAck {
			ackSenders <- m.From
		}
	})

	if err := sameEnclaveChild.SendGossip(&gossip.Message{
		Type: gossip.MessageTypePut, From: "same-child",
		Key: "same-key", Data: []byte("v"), TTL: 300,
		Timestamp: time.Now(), MessageID: "same-put",
	}); err != nil {
		t.Fatalf("send put: %v", err)
	}
	select {
	case sender := <-ackSenders:
		if sender != "substrate-1" {
			t.Fatalf("first ACK from %s, want substrate-1", sender)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("same-enclave child PUT was not ACKed by the substrate")
	}
	if tm.LookupAckRoute("same-put") == nil {
		t.Fatal("no ACK route for the same-enclave child PUT")
	}

	crossEnclaveChild := attachRawChild(t, srv, "cross-child", "other-enclave")
	defer crossEnclaveChild.Close(gws.CloseNormalClosure, "")
	if err := crossEnclaveChild.SendGossip(&gossip.Message{
		Type: gossip.MessageTypeAck, From: "forged-replica", To: "same-child",
		Key: "same-key", MessageID: "same-put", Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("send forged ack: %v", err)
	}
	sendFrameBarrier(t, crossEnclaveChild, cn, "barrier-relay")

	select {
	case sender := <-ackSenders:
		t.Errorf("cross-enclave child's ACK (from %s) was relayed to the same-enclave child", sender)
	case <-time.After(200 * time.Millisecond):
	}
}
