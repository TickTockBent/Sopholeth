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

// Adversarial custom-frame tests for what a substrate takes from a WS child:
// topology frames only. A child's PUT and ACK frames must not be stored or
// relayed into the substrate's enclave, must not be ACKed by the substrate,
// and must not count toward the substrate's own quorums. This holds for a
// child in the substrate's enclave, because replication traffic flows down
// the pipe and never up, and for a child whose hello names another enclave
// (#173).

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

// childEnclaves are the enclaves a child declares in these tests: the
// substrate's own, and another one.
var childEnclaves = []struct {
	name    string
	enclave string
}{
	{"same enclave", "default"},
	{"cross enclave", "other-enclave"},
}

func TestWSChildPutNotStoredRelayedOrAcked(t *testing.T) {
	for _, tc := range childEnclaves {
		t.Run(tc.name, func(t *testing.T) {
			srv, cn, _, cleanup := newSubstrateTestServer(t)
			defer cleanup()

			child := attachRawChild(t, srv, "sending-child", tc.enclave)
			defer child.Close(gws.CloseNormalClosure, "")
			ackCh := make(chan *gossip.Message, 4)
			child.OnMessage(func(m *gossip.Message) {
				if m.Type == gossip.MessageTypeAck {
					ackCh <- m
				}
			})

			// A sibling in the substrate's enclave would receive the PUT if
			// the substrate fanned it out.
			sibling := attachRawChild(t, srv, "sibling-child", "default")
			defer sibling.Close(gws.CloseNormalClosure, "")
			siblingPuts := make(chan string, 4)
			sibling.OnMessage(func(m *gossip.Message) {
				if m.Type == gossip.MessageTypePut {
					siblingPuts <- m.MessageID
				}
			})

			// Plain PUT frame.
			if err := child.SendGossip(&gossip.Message{
				Type: gossip.MessageTypePut, From: "sending-child",
				Key: "child-key", Data: []byte("child-value"), TTL: 300,
				Timestamp: time.Now(), MessageID: "child-put-1",
			}); err != nil {
				t.Fatalf("send put: %v", err)
			}
			// PUT smuggled inside a topology_sync envelope: the cluster
			// handler dispatches on the inner type, so the gate must too.
			if err := child.SendAttachment(ws.AttachmentTypeTopologySync, &gossip.SimpleMessage{
				Type: string(gossip.MessageTypePut), From: "sending-child",
				Key: "smuggled-key", Data: []byte("smuggled-value"), TTL: 300,
				Timestamp: time.Now().Unix(), MessageID: "child-put-2",
			}); err != nil {
				t.Fatalf("send smuggled put: %v", err)
			}

			sendFrameBarrier(t, child, cn, "barrier-put")

			for _, key := range []string{"child-key", "smuggled-key"} {
				if data, ok := cn.Get(key); ok {
					t.Errorf("substrate stored child PUT %s=%q", key, data)
				}
			}
			select {
			case ack := <-ackCh:
				t.Errorf("substrate ACKed child PUT %s over the pipe", ack.MessageID)
			case messageID := <-siblingPuts:
				t.Errorf("substrate fanned child PUT %s out to a sibling", messageID)
			case <-time.After(200 * time.Millisecond):
			}

			// The dropped frames never reached the PUT handler, which marks
			// a message ID seen before it stores, forwards or fans out: the
			// same ID arriving by HTTP gossip is still a new write.
			if err := cn.HandleGossipMessage(&gossip.Message{
				Type: gossip.MessageTypePut, From: "sending-child",
				Key: "child-key", Data: []byte("child-value"), TTL: 300,
				Timestamp: time.Now(), MessageID: "child-put-1",
			}); err != nil {
				t.Fatalf("HandleGossipMessage: %v", err)
			}
			if _, ok := cn.Get("child-key"); !ok {
				t.Error("PUT over HTTP gossip was treated as a duplicate of the dropped WS frame")
			}
		})
	}
}

func TestWSChildAckNotCountedTowardQuorum(t *testing.T) {
	// The child attaches under the ID of the substrate's one enclave peer,
	// so its ACK names a replication peer and would be counted if it reached
	// the ACK handler: #164 counts same-enclave peers by the peer table, not
	// by the enclave a child's hello declares. Only the WS gate stops it,
	// for either enclave.
	for _, tc := range childEnclaves {
		t.Run(tc.name, func(t *testing.T) {
			// RF 3 with one known enclave peer → quorum 2: the local write
			// alone cannot confirm, so the write stays pending until a
			// second vote.
			srv, cn, _, cleanup := newSubstrateTestServerWith(t, 3, 2*time.Second)
			defer cleanup()

			// A silent enclave peer that records the PUT (to learn its
			// message ID) and never ACKs.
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

			child := attachRawChild(t, srv, "enclave-peer", tc.enclave)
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
				Type: gossip.MessageTypeAck, From: "enclave-peer", To: "substrate-1",
				Key: "quorum-key", MessageID: messageID, Timestamp: time.Now(),
			}); err != nil {
				t.Fatalf("send ack: %v", err)
			}
			sendFrameBarrier(t, child, cn, "barrier-ack")

			select {
			case err := <-putResult:
				if err == nil {
					t.Fatal("a child's ACK over the pipe confirmed the substrate's write")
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
		})
	}
}
