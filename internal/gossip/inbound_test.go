package gossip

import (
	"encoding/json"
	"testing"
)

func peerByID(p *Protocol, id NodeID) *Node {
	for _, peer := range p.GetPeers() {
		if peer.ID == id {
			return peer
		}
	}
	return nil
}

// TestInboundClaimSurvivesWire: a node's inbound claim (#175) reaches the
// receiver through the SimpleMessage wire form, and an older sender that
// omits it decodes as unknown.
func TestInboundClaimSurvivesWire(t *testing.T) {
	sent := &Message{Type: MessageTypeSync, From: "sub", NodeInfo: &Node{
		ID: "sub", Address: "sub", Port: 9090, HTTPPort: 8080, Enclave: "default", Inbound: "true",
	}}
	encoded, err := json.Marshal(NewSimpleMessage(sent))
	if err != nil {
		t.Fatal(err)
	}
	var wire SimpleMessage
	if err := json.Unmarshal(encoded, &wire); err != nil {
		t.Fatal(err)
	}
	if got := wire.ToMessage().NodeInfo.Inbound; got != "true" {
		t.Errorf("inbound after round trip = %q, want true", got)
	}

	older := []byte(`{"type":"SYNC","from":"old","node_info":{"id":"old","address":"old","port":9090,"http_port":8080,"enclave":"default"}}`)
	var olderWire SimpleMessage
	if err := json.Unmarshal(older, &olderWire); err != nil {
		t.Fatal(err)
	}
	if got := olderWire.ToMessage().NodeInfo.Inbound; got != "" {
		t.Errorf("older sender's inbound = %q, want unknown", got)
	}
}

func TestHandleBootstrapRecordsInboundClaim(t *testing.T) {
	p, _ := newTestProtocol()
	resp := p.HandleBootstrap(&BootstrapRequest{
		NodeID: "joiner", Address: "joiner", GossipPort: 9090, HTTPPort: 8080,
		Enclave: "default", Inbound: "false",
	})
	if !resp.Success {
		t.Fatal("bootstrap rejected")
	}
	if peer := peerByID(p, "joiner"); peer == nil || peer.Inbound != "false" {
		t.Fatalf("joiner record = %+v, want inbound false", peer)
	}
}

// TestAddPeerFillsUnknownInboundOnly: a later advertisement of the same
// route supplies a missing claim but never overwrites a known one, since
// relays may carry stale copies.
func TestAddPeerFillsUnknownInboundOnly(t *testing.T) {
	p, _ := newTestProtocol()
	base := Node{ID: "peer", Address: "peer", Port: 9090, HTTPPort: 8080, Enclave: "default"}

	unknown := base
	p.addPeer(&unknown)
	claimed := base
	claimed.Inbound = "true"
	if !p.addPeer(&claimed) {
		t.Fatal("same-route advertisement rejected")
	}
	if got := peerByID(p, "peer").Inbound; got != "true" {
		t.Fatalf("unknown claim not filled: %q", got)
	}

	stale := base
	stale.Inbound = "false"
	p.addPeer(&stale)
	if got := peerByID(p, "peer").Inbound; got != "true" {
		t.Errorf("known claim overwritten by a later advertisement: %q", got)
	}
}
