package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"sopholeth/internal/gossip"
)

// #211: through the production router, a malformed peer record gets the same
// 400 and the same message whether it arrives in a SYNC, a SYNC_REQUEST or a
// bootstrap request, and a flood of well-formed referrals from one sender is
// answered 200 while the peer table stays within its bound.

// The test node is "test-node" at http://localhost:8080.
var malformedAdvertisements = map[string]gossip.SimpleNodeInfo{
	"empty id":                  {ID: "", Address: "peer.example", HTTPPort: 8080},
	"over-long id":              {ID: strings.Repeat("i", gossip.MaxNodeIDBytes+1), Address: "peer.example", HTTPPort: 8080},
	"control character in id":   {ID: "peer\u0000id", Address: "peer.example", HTTPPort: 8080},
	"the local id":              {ID: "test-node", Address: "peer.example", HTTPPort: 8080},
	"over-long enclave":         {ID: "peer", Address: "peer.example", HTTPPort: 8080, Enclave: strings.Repeat("e", gossip.MaxEnclaveBytes+1)},
	"empty address":             {ID: "peer", HTTPPort: 8080},
	"control character address": {ID: "peer", Address: "peer\n.example", HTTPPort: 8080},
	"HTTP port 0":               {ID: "peer", Address: "peer.example", HTTPPort: 0},
	"HTTP port above 65535":     {ID: "peer", Address: "peer.example", HTTPPort: 65536},
	"negative gossip port":      {ID: "peer", Address: "peer.example", Port: -1, HTTPPort: 8080},
	"origin that is not HTTP":   {ID: "peer", HTTPOrigin: "ftp://peer.example"},
	"origin with a path":        {ID: "peer", HTTPOrigin: "https://peer.example/api"},
	"unknown inbound claim":     {ID: "peer", Address: "peer.example", HTTPPort: 8080, Inbound: "maybe"},
	"the local address":         {ID: "peer", Address: "localhost", HTTPPort: 8080},
}

func TestMalformedPeerRecordIsRefusedWith400OnEveryPeerEndpoint(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	harness := &gossipIngressHarness{server: server, router: server.Router()}

	for name, record := range malformedAdvertisements {
		t.Run(name, func(t *testing.T) {
			answers := make(map[string]string)
			for _, messageType := range []gossip.MessageType{gossip.MessageTypeSync, gossip.MessageTypeSyncRequest} {
				body, err := json.Marshal(gossip.SimpleMessage{
					Type: string(messageType), From: "sender", MessageID: gossip.NewMessageID(), NodeInfo: &record,
				})
				if err != nil {
					t.Fatal(err)
				}
				response := harness.post("/v1/gossip/message", body, false)
				if response.Code != http.StatusBadRequest {
					t.Fatalf("%s: status %d, want 400: %s", messageType, response.Code, response.Body.String())
				}
				answers[string(messageType)] = response.Body.String()
			}
			body, err := json.Marshal(gossip.BootstrapRequest{
				NodeID: record.ID, Address: record.Address, GossipPort: record.Port, HTTPPort: record.HTTPPort,
				HTTPOrigin: record.HTTPOrigin, Enclave: record.Enclave, Inbound: record.Inbound,
			})
			if err != nil {
				t.Fatal(err)
			}
			response := harness.post("/v1/bootstrap", body, false)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("bootstrap request: status %d, want 400: %s", response.Code, response.Body.String())
			}
			answers["bootstrap"] = response.Body.String()

			for path, answer := range answers {
				if !strings.Contains(answer, gossip.ErrMalformedPeerRecord.Error()) || answer != answers["bootstrap"] {
					t.Fatalf("%s answered %q, bootstrap answered %q; want the same malformed-record message", path, answer, answers["bootstrap"])
				}
			}
			if peers := server.clusterNode.Topology(); len(peers) != 0 {
				t.Fatalf("a refused record was stored: %s", peers[0])
			}
		})
	}
}

func TestReferralFloodThroughRouterLeavesPeerTableBounded(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	harness := &gossipIngressHarness{server: server, router: server.Router()}

	for referralIndex := 0; referralIndex < 10*gossip.MaxPeers; referralIndex++ {
		record := gossip.SimpleNodeInfo{ID: fmt.Sprintf("fabricated-%05d", referralIndex), Address: "127.0.0.1", HTTPPort: 1, Enclave: "default"}
		var body []byte
		path := "/v1/gossip/message"
		if referralIndex%2 == 0 {
			body, _ = json.Marshal(gossip.SimpleMessage{Type: string(gossip.MessageTypeSync), From: "flood-sender", MessageID: gossip.NewMessageID(), NodeInfo: &record})
		} else {
			path = "/v1/bootstrap"
			body, _ = json.Marshal(gossip.BootstrapRequest{NodeID: record.ID, Address: record.Address, HTTPPort: record.HTTPPort})
		}
		if response := harness.post(path, body, false); response.Code != http.StatusOK {
			t.Fatalf("referral %d on %s: status %d: %s", referralIndex, path, response.Code, response.Body.String())
		}
	}
	if peers := len(server.clusterNode.Topology()); peers != gossip.MaxUnverifiedPeers {
		t.Fatalf("peer table holds %d peers after %d referrals from one sender, want %d", peers, 10*gossip.MaxPeers, gossip.MaxUnverifiedPeers)
	}
}
