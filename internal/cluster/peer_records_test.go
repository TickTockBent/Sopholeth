package cluster

import (
	"errors"
	"strings"
	"testing"

	"sopholeth/internal/gossip"
)

// #211: HandleGossipMessage is the one entry for a peer message, from HTTP
// gossip and from both directions of a WebSocket attachment. A malformed
// peer record in a SYNC or SYNC_REQUEST is refused there, before any handler
// acts, with ErrMalformedMessage (so HTTP answers 400) wrapping the same
// gossip.ErrMalformedPeerRecord a bootstrap request's record gets.
func TestInboundMessageWithMalformedPeerRecordIsMalformed(t *testing.T) {
	node := NewClusterNode("local-node", "127.0.0.1", 9090, 8080, 3, 0, 0, "", "default")
	for name, record := range map[string]*gossip.Node{
		"empty id":                {ID: "", Address: "peer.example", HTTPPort: 8080},
		"over-long id":            {ID: gossip.NodeID(strings.Repeat("i", gossip.MaxNodeIDBytes+1)), Address: "peer.example", HTTPPort: 8080},
		"control character in id": {ID: "peer\x07id", Address: "peer.example", HTTPPort: 8080},
		"the local id":            {ID: "local-node", Address: "peer.example", HTTPPort: 8080},
		"HTTP port 0":             {ID: "peer", Address: "peer.example", HTTPPort: 0},
		"HTTP port above 65535":   {ID: "peer", Address: "peer.example", HTTPPort: 70000},
		"origin that is not HTTP": {ID: "peer", HTTPOrigin: "gopher://peer.example"},
		"the local address":       {ID: "peer", Address: "127.0.0.1", HTTPPort: 8080},
		"unknown inbound claim":   {ID: "peer", Address: "peer.example", HTTPPort: 8080, Inbound: "yes"},
	} {
		t.Run(name, func(t *testing.T) {
			bootstrapErr := node.ValidateBootstrapRequest(&gossip.BootstrapRequest{
				NodeID: string(record.ID), Address: record.Address, GossipPort: record.Port, HTTPPort: record.HTTPPort,
				HTTPOrigin: record.HTTPOrigin, Enclave: record.Enclave, Inbound: record.Inbound,
			})
			if !errors.Is(bootstrapErr, ErrMalformedMessage) || !errors.Is(bootstrapErr, gossip.ErrMalformedPeerRecord) {
				t.Fatalf("bootstrap request: err = %v, want ErrMalformedMessage wrapping ErrMalformedPeerRecord", bootstrapErr)
			}
			for _, messageType := range []gossip.MessageType{gossip.MessageTypeSync, gossip.MessageTypeSyncRequest} {
				err := node.HandleGossipMessage(&gossip.Message{Type: messageType, From: "sender", MessageID: gossip.NewMessageID(), NodeInfo: record})
				if !errors.Is(err, ErrMalformedMessage) || !errors.Is(err, gossip.ErrMalformedPeerRecord) {
					t.Fatalf("%s: err = %v, want ErrMalformedMessage wrapping ErrMalformedPeerRecord", messageType, err)
				}
				if err.Error() != bootstrapErr.Error() {
					t.Fatalf("%s: err = %q, bootstrap request: %q; want the same error", messageType, err, bootstrapErr)
				}
			}
			if peers := node.Topology(); len(peers) != 0 {
				t.Fatalf("a refused record was stored: %s", peers[0])
			}
		})
	}

	// A well-formed record is stored, and a PONG's record is not checked
	// here: it is never stored.
	wellFormed := &gossip.Node{ID: "peer", Address: "peer.example", HTTPPort: 8080}
	if err := node.HandleGossipMessage(&gossip.Message{Type: gossip.MessageTypeSync, From: "sender", MessageID: gossip.NewMessageID(), NodeInfo: wellFormed}); err != nil {
		t.Fatalf("well-formed SYNC: %v", err)
	}
	if peers := node.Topology(); len(peers) != 1 {
		t.Fatalf("well-formed record: table holds %d peers, want 1", len(peers))
	}
	unmatchedPong := &gossip.Message{Type: gossip.MessageTypePong, From: "peer", MessageID: gossip.NewMessageID(), NodeInfo: &gossip.Node{ID: "peer"}}
	if err := node.HandleGossipMessage(unmatchedPong); errors.Is(err, ErrMalformedMessage) {
		t.Fatalf("a PONG's record was checked as an advertisement: %v", err)
	}
}
