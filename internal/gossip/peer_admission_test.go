package gossip

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

// #211: the peer table is bounded, peers that answered a health check are
// never displaced by referrals, signed roots and bootstrap seeds are stored
// whatever the table holds, and a malformed peer record is refused alike on
// every path into the table.

// referralRecord is a well-formed record for an ID nothing answers as.
func referralRecord(id NodeID) *Node {
	return &Node{ID: id, Address: string(id), Port: 9090, HTTPPort: 8080, Enclave: "default"}
}

// addVerifiedPeers adds count peers and releases their unverified slots, as
// the matched PONG of each one's first health check does. The mock transport
// answers every later PING with a matching PONG unless the peer is marked
// silent or failing.
func addVerifiedPeers(t *testing.T, protocol *Protocol, prefix string, count int) {
	t.Helper()
	for peerIndex := 0; peerIndex < count; peerIndex++ {
		id := NodeID(fmt.Sprintf("%s-%04d", prefix, peerIndex))
		if !protocol.addPeer(referralRecord(id)) {
			t.Fatalf("addPeer(%s) refused", id)
		}
		protocol.peersMutex.Lock()
		delete(protocol.unverifiedReferrals, id)
		protocol.peersMutex.Unlock()
	}
}

// addSilentReferrals offers count referrals for IDs that accept a PING and
// never answer, and returns how many were stored.
func addSilentReferrals(protocol *Protocol, transport *mockTransport, prefix string, count int) int {
	stored := 0
	for referralIndex := 0; referralIndex < count; referralIndex++ {
		id := NodeID(fmt.Sprintf("%s-%05d", prefix, referralIndex))
		transport.setSilent(id, true)
		if admission, _ := protocol.admitPeer(referralRecord(id), peerSourceReferral); admission == peerAdded {
			stored++
		}
	}
	return stored
}

// expectPerPeerStateWithinTable fails when any per-peer structure holds an
// entry for an ID that is not in the peer table.
func expectPerPeerStateWithinTable(t *testing.T, protocol *Protocol, when string) {
	t.Helper()
	protocol.peersMutex.RLock()
	defer protocol.peersMutex.RUnlock()
	protocol.dispatcher.mu.Lock()
	defer protocol.dispatcher.mu.Unlock()
	for name, ids := range map[string][]NodeID{
		"failure counters":     mapKeys(protocol.peerFailures),
		"pending probes":       mapKeys(protocol.pendingProbes),
		"unverified referrals": mapKeys(protocol.unverifiedReferrals),
		"send queues":          mapKeys(protocol.dispatcher.queues),
	} {
		for _, id := range ids {
			if protocol.peers[id] == nil {
				t.Fatalf("%s: %s hold an entry for %s, which is not in the peer table (%d entries, table %d)",
					when, name, id, len(ids), len(protocol.peers))
			}
		}
	}
}

func mapKeys[Value any](entries map[NodeID]Value) []NodeID {
	ids := make([]NodeID, 0, len(entries))
	for id := range entries {
		ids = append(ids, id)
	}
	return ids
}

// At MaxPeers a new referral is not stored, is counted, and leaves no state
// behind. A slot freed by a removal can be taken again.
func TestPeerTableRefusesReferralAtMaxPeers(t *testing.T) {
	protocol, _ := newTestProtocol()
	addVerifiedPeers(t, protocol, "member", MaxPeers)
	if peerCount := len(protocol.GetPeers()); peerCount != MaxPeers {
		t.Fatalf("setup: table holds %d peers, want %d", peerCount, MaxPeers)
	}
	if unverified := protocol.UnverifiedPeerCount(); unverified != 0 {
		t.Fatalf("setup: %d peers still unverified after their health checks", unverified)
	}

	admission, err := protocol.admitPeer(referralRecord("one-too-many"), peerSourceReferral)
	if admission != peerRefusedFull || err != nil {
		t.Fatalf("referral at MaxPeers: admission %d, err %v; want refused for want of room", admission, err)
	}
	if peerCount := len(protocol.GetPeers()); peerCount != MaxPeers {
		t.Fatalf("table holds %d peers after a referral at the limit, want %d", peerCount, MaxPeers)
	}
	if refused := protocol.RefusedPeerReferrals(); refused != 1 {
		t.Fatalf("refused referrals counted: %d, want 1", refused)
	}
	if protocol.QueueToPeer("one-too-many", putMessage("to-refused")) {
		t.Fatal("a message was queued for a referral that was not stored")
	}
	expectPerPeerStateWithinTable(t, protocol, "after a refused referral")

	// A SYNC carrying the same record is answered without an error: the
	// record is acceptable and a retry would change nothing.
	announcement := &Message{Type: MessageTypeSync, From: "member-0000", MessageID: NewMessageID(), NodeInfo: referralRecord("one-too-many")}
	if err := protocol.HandleMessage(announcement); err != nil {
		t.Fatalf("SYNC refused for want of room returned %v, want nil", err)
	}
	if refused := protocol.RefusedPeerReferrals(); refused != 2 {
		t.Fatalf("refused referrals counted: %d, want 2", refused)
	}

	protocol.removePeer("member-0000")
	if !protocol.addPeer(referralRecord("one-too-many")) {
		t.Fatal("a referral was refused although a peer had been removed")
	}
}

// Referrals that have not answered a health check hold at most
// MaxUnverifiedPeers entries. A matched PONG frees the slot of the peer that
// answered; the peers that never answer leave with their evictions.
func TestUnverifiedReferralsAreBoundedAndVerifiedPeersStay(t *testing.T) {
	protocol, transport := newTestProtocol()
	for _, id := range []NodeID{"established-0000", "established-0001", "established-0002"} {
		if !protocol.addPeer(referralRecord(id)) {
			t.Fatalf("setup: %s refused", id)
		}
	}
	protocol.pingPeers(context.Background())
	if unverified := protocol.UnverifiedPeerCount(); unverified != 0 {
		t.Fatalf("setup: %d peers unverified after they answered a health check", unverified)
	}

	if !protocol.addPeer(referralRecord("live-joiner")) {
		t.Fatal("setup: live joiner refused with a free table")
	}
	if stored := addSilentReferrals(protocol, transport, "fabricated", 10*MaxPeers); stored != MaxUnverifiedPeers-1 {
		t.Fatalf("%d fabricated referrals stored, want %d (one unverified slot is the live joiner's)", stored, MaxUnverifiedPeers-1)
	}
	if peerCount := len(protocol.GetPeers()); peerCount != 3+MaxUnverifiedPeers {
		t.Fatalf("table holds %d peers after the flood, want %d", peerCount, 3+MaxUnverifiedPeers)
	}
	if refused := protocol.RefusedPeerReferrals(); refused != int64(10*MaxPeers-(MaxUnverifiedPeers-1)) {
		t.Fatalf("refused referrals counted: %d, want %d", refused, 10*MaxPeers-(MaxUnverifiedPeers-1))
	}
	if protocol.addPeer(referralRecord("late-joiner")) {
		t.Fatal("a referral was stored with every unverified slot taken")
	}

	// One round: the live joiner answers, the fabricated peers do not.
	protocol.pingPeers(context.Background())
	if unverified := protocol.UnverifiedPeerCount(); unverified != MaxUnverifiedPeers-1 {
		t.Fatalf("%d unverified referrals after the live joiner answered, want %d", unverified, MaxUnverifiedPeers-1)
	}
	if !protocol.addPeer(referralRecord("late-joiner")) {
		t.Fatal("late joiner refused although the live joiner's slot was free")
	}

	// The fabricated peers fail MaxPingFailures checks and are evicted. A
	// second flood in between finds no room and displaces nobody.
	for round := 0; round < MaxPingFailures+1; round++ {
		addSilentReferrals(protocol, transport, fmt.Sprintf("second-wave-%d", round), MaxPeers)
		protocol.pingPeers(context.Background())
		for _, id := range []NodeID{"established-0000", "established-0001", "established-0002", "live-joiner", "late-joiner"} {
			if !peerIDs(protocol)[id] {
				t.Fatalf("round %d: %s left the table during the flood", round, id)
			}
			if failures := protocol.PeerFailureCount(id); failures != 0 {
				t.Fatalf("round %d: %s has %d failed checks", round, id, failures)
			}
		}
		if peerCount := len(protocol.GetPeers()); peerCount > 5+MaxUnverifiedPeers {
			t.Fatalf("round %d: table holds %d peers, limit for this test is %d", round, peerCount, 5+MaxUnverifiedPeers)
		}
		expectPerPeerStateWithinTable(t, protocol, fmt.Sprintf("round %d", round))
	}

	// The flood stops; what it left is evicted within MaxPingFailures rounds.
	for round := 0; round < MaxPingFailures+1; round++ {
		protocol.pingPeers(context.Background())
	}
	expectPeers(t, protocol, "after the flood", "established-0000", "established-0001", "established-0002", "live-joiner", "late-joiner")
	if unverified := protocol.UnverifiedPeerCount(); unverified != 0 {
		t.Fatalf("%d unverified referrals left after the flood", unverified)
	}
	expectPerPeerStateWithinTable(t, protocol, "after the flood")
}

// fillTable leaves the table at MaxPeers with every unverified slot taken.
func fillTable(t *testing.T, protocol *Protocol, transport *mockTransport) {
	t.Helper()
	addVerifiedPeers(t, protocol, "member", MaxPeers-MaxUnverifiedPeers)
	addSilentReferrals(protocol, transport, "fabricated", MaxUnverifiedPeers)
	if peerCount, unverified := len(protocol.GetPeers()), protocol.UnverifiedPeerCount(); peerCount != MaxPeers || unverified != MaxUnverifiedPeers {
		t.Fatalf("setup: table holds %d peers, %d unverified; want %d and %d", peerCount, unverified, MaxPeers, MaxUnverifiedPeers)
	}
}

// A signed root advertised at its signed origin and enclave is stored when
// the table and the unverified share are both full, and uses no unverified
// slot. The same ID at another origin, and an unsigned ID, are not stored.
func TestSignedRootIsAdmittedWhenTableIsFull(t *testing.T) {
	protocol, transport := newTestProtocol()
	protocol.SetRootBindings(map[NodeID]PeerBinding{
		"signed-root": {Origin: "https://root.example", Enclave: "default"},
	})
	fillTable(t, protocol, transport)

	if protocol.addPeer(referralRecord("unsigned-referral")) {
		t.Fatal("an unsigned referral was stored in a full table")
	}
	impostor := &Node{ID: "signed-root", HTTPOrigin: "https://elsewhere.example", Enclave: "default"}
	if admission, _ := protocol.admitPeer(impostor, peerSourceReferral); admission != peerRefusedConflict {
		t.Fatalf("signed root ID at another origin: admission %d, want a conflict", admission)
	}

	signedRoot := &Node{ID: "signed-root", HTTPOrigin: "https://root.example", Enclave: "default"}
	if admission, err := protocol.admitPeer(signedRoot, peerSourceReferral); admission != peerAdded {
		t.Fatalf("signed root in a full table: admission %d, err %v; want it stored", admission, err)
	}
	if !peerIDs(protocol)["signed-root"] {
		t.Fatal("signed root is not in the peer table")
	}
	if unverified := protocol.UnverifiedPeerCount(); unverified != MaxUnverifiedPeers {
		t.Fatalf("%d unverified referrals after the root joined, want %d: a signed root uses no slot", unverified, MaxUnverifiedPeers)
	}
	if peerCount := len(protocol.GetPeers()); peerCount != MaxPeers+1 {
		t.Fatalf("table holds %d peers, want %d: the root is stored beside a full table", peerCount, MaxPeers+1)
	}
}

// A stored referral whose ID a later signed list names stops using an
// unverified slot: from then on it is a signed root.
func TestReferralThatBecomesASignedRootReleasesItsUnverifiedSlot(t *testing.T) {
	protocol, _ := newTestProtocol()
	if !protocol.addPeer(&Node{ID: "later-root", HTTPOrigin: "https://root.example", Enclave: "default"}) {
		t.Fatal("setup: referral refused")
	}
	if unverified := protocol.UnverifiedPeerCount(); unverified != 1 {
		t.Fatalf("setup: %d unverified referrals, want 1", unverified)
	}
	protocol.SetRootBindings(map[NodeID]PeerBinding{"later-root": {Origin: "https://root.example", Enclave: "default"}})
	if unverified := protocol.UnverifiedPeerCount(); unverified != 0 {
		t.Fatalf("%d unverified referrals after the ID was signed as a root, want 0", unverified)
	}
}

// bootstrapSeed serves /v1/bootstrap with a fixed peer list and reports the
// record a seed at that address would advertise for itself.
func bootstrapSeed(t *testing.T, seedID NodeID, listed func(seedRecord *Node) []*Node) (seedAddress string, seedRecord *Node) {
	t.Helper()
	var record *Node
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(&BootstrapResponse{Success: true, Peers: listed(record)})
	}))
	t.Cleanup(server.Close)
	seedURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(seedURL.Port())
	if err != nil {
		t.Fatal(err)
	}
	record = &Node{ID: seedID, Address: seedURL.Hostname(), Port: 9090, HTTPPort: port, Enclave: "default"}
	return seedURL.Host, record
}

// The seed a node bootstraps from is stored when the table is full. Only the
// first record at the address the node dialled is the seed: the rest of the
// answer is referrals, also a second ID at that address.
func TestBootstrapSeedIsAdmittedWhenTableIsFull(t *testing.T) {
	protocol, transport := newTestProtocol()
	fillTable(t, protocol, transport)

	seedAddress, _ := bootstrapSeed(t, "chosen-seed", func(seedRecord *Node) []*Node {
		secondIDAtSeedAddress := *seedRecord
		secondIDAtSeedAddress.ID = "second-id-at-seed-address"
		return []*Node{referralRecord("listed-by-seed"), seedRecord, &secondIDAtSeedAddress}
	})
	if err := protocol.Bootstrap(context.Background(), []string{seedAddress}); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	listed := peerIDs(protocol)
	if !listed["chosen-seed"] {
		t.Fatal("the seed this node bootstrapped from was not stored in a full table")
	}
	if listed["listed-by-seed"] || listed["second-id-at-seed-address"] {
		t.Fatalf("referrals in the seed's answer were stored in a full table: %v, %v",
			listed["listed-by-seed"], listed["second-id-at-seed-address"])
	}
	if peerCount := len(protocol.GetPeers()); peerCount != MaxPeers+1 {
		t.Fatalf("table holds %d peers, want %d", peerCount, MaxPeers+1)
	}
	if unverified := protocol.UnverifiedPeerCount(); unverified != MaxUnverifiedPeers {
		t.Fatalf("%d unverified referrals, want %d: a seed uses no slot", unverified, MaxUnverifiedPeers)
	}
}

// One bootstrap answer stores at most MaxUnverifiedPeers referrals beside
// the seed, however many it lists.
func TestBootstrapAnswerAddsAtMostMaxUnverifiedPeers(t *testing.T) {
	protocol, _ := newTestProtocol()
	seedAddress, _ := bootstrapSeed(t, "chosen-seed", func(seedRecord *Node) []*Node {
		listed := []*Node{seedRecord}
		for referralIndex := 0; referralIndex < 10*MaxPeers; referralIndex++ {
			listed = append(listed, referralRecord(NodeID(fmt.Sprintf("listed-%05d", referralIndex))))
		}
		return listed
	})
	if err := protocol.Bootstrap(context.Background(), []string{seedAddress}); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if peerCount := len(protocol.GetPeers()); peerCount != MaxUnverifiedPeers+1 {
		t.Fatalf("one bootstrap answer stored %d peers, want %d", peerCount, MaxUnverifiedPeers+1)
	}
}

// A bootstrap request starts announcements to the existing peers once, when
// the requester is stored. Repeating the request, or sending one that finds
// no room, starts none; both are still answered with the peer list.
func TestBootstrapRequestAnnouncesOnlyANewlyStoredPeer(t *testing.T) {
	protocol, transport := newTestProtocol()
	addVerifiedPeers(t, protocol, "member", 3)
	announcementsAbout := func(id NodeID) int {
		count := 0
		for _, sent := range sentOfType(transport, MessageTypeSync) {
			if sent.Msg.NodeInfo != nil && sent.Msg.NodeInfo.ID == id {
				count++
			}
		}
		return count
	}
	request := func(id string) *BootstrapRequest {
		return &BootstrapRequest{NodeID: id, Address: id, GossipPort: 9090, HTTPPort: 8080}
	}

	if response := protocol.HandleBootstrap(request("joiner")); !response.Success || len(response.Peers) != 5 {
		t.Fatalf("first request: success %v with %d peers, want success with 5", response.Success, len(response.Peers))
	}
	waitUntil(t, defaultGossipTimeout, "announcements about the joiner", func() bool { return announcementsAbout("joiner") == 3 })

	for repeat := 0; repeat < 50; repeat++ {
		if response := protocol.HandleBootstrap(request("joiner")); !response.Success {
			t.Fatal("a repeated request for a stored record was refused")
		}
	}
	protocol.background.Wait()
	if announcements := announcementsAbout("joiner"); announcements != 3 {
		t.Fatalf("%d announcements about the joiner after 50 repeated requests, want the first 3", announcements)
	}

	addSilentReferrals(protocol, transport, "fabricated", MaxUnverifiedPeers)
	response := protocol.HandleBootstrap(request("no-room"))
	if !response.Success || len(response.Peers) != len(protocol.GetPeers())+1 {
		t.Fatalf("request with no room: success %v with %d peers, want success with the whole list", response.Success, len(response.Peers))
	}
	protocol.background.Wait()
	if peerIDs(protocol)["no-room"] || announcementsAbout("no-room") != 0 {
		t.Fatalf("a requester that found no room was stored (%v) or announced (%d times)",
			peerIDs(protocol)["no-room"], announcementsAbout("no-room"))
	}
}

// malformedPeerRecords lists every class of record the node refuses. Each
// starts from a well-formed record. The local node of newTestProtocol is
// "local" at http://localhost:8080.
var malformedPeerRecords = []struct {
	name   string
	mutate func(record *Node)
}{
	// JSON cannot carry this one: a decoder replaces the invalid byte, so
	// it reaches the table only through a caller in this process.
	{"id that is not UTF-8", func(record *Node) { record.ID = "peer\xffid" }},
	{"empty id", func(record *Node) { record.ID = "" }},
	{"over-long id", func(record *Node) { record.ID = NodeID(strings.Repeat("i", MaxNodeIDBytes+1)) }},
	{"NUL in id", func(record *Node) { record.ID = "peer\x00id" }},
	{"newline in id", func(record *Node) { record.ID = "peer\nid" }},
	{"the local id", func(record *Node) { record.ID = "local" }},
	{"over-long enclave", func(record *Node) { record.Enclave = strings.Repeat("e", MaxEnclaveBytes+1) }},
	{"control character in enclave", func(record *Node) { record.Enclave = "default\x1b[2J" }},
	{"empty address", func(record *Node) { record.Address = "" }},
	{"over-long address", func(record *Node) { record.Address = strings.Repeat("a", MaxPeerAddressBytes+1) }},
	{"control character in address", func(record *Node) { record.Address = "host\tname" }},
	{"address with a path", func(record *Node) { record.Address = "host/path" }},
	{"address with a space", func(record *Node) { record.Address = "host name" }},
	{"HTTP port 0", func(record *Node) { record.HTTPPort = 0 }},
	{"negative HTTP port", func(record *Node) { record.HTTPPort = -1 }},
	{"HTTP port above 65535", func(record *Node) { record.HTTPPort = 65536 }},
	{"negative gossip port", func(record *Node) { record.Port = -1 }},
	{"gossip port above 65535", func(record *Node) { record.Port = 65536 }},
	{"origin that is not HTTP or HTTPS", func(record *Node) { record.HTTPOrigin = "ftp://peer.example" }},
	{"origin with a path", func(record *Node) { record.HTTPOrigin = "https://peer.example/api" }},
	{"origin with credentials", func(record *Node) { record.HTTPOrigin = "https://user:secret@peer.example" }},
	{"origin with port 0", func(record *Node) { record.HTTPOrigin = "https://peer.example:0" }},
	{"origin with a port above 65535", func(record *Node) { record.HTTPOrigin = "https://peer.example:65536" }},
	{"over-long origin", func(record *Node) {
		record.HTTPOrigin = "https://" + strings.Repeat("o", MaxHTTPOriginBytes) + ".example"
	}},
	{"control character in origin", func(record *Node) { record.HTTPOrigin = "https://peer.example\r\n" }},
	{"HTTP port above 65535 beside an origin", func(record *Node) {
		record.HTTPOrigin, record.HTTPPort = "https://peer.example", 65536
	}},
	{"unknown inbound claim", func(record *Node) { record.Inbound = "maybe" }},
	{"the local address", func(record *Node) { record.Address, record.HTTPPort = "localhost", 8080 }},
	{"the local address as an origin", func(record *Node) { record.HTTPOrigin = "http://LOCALHOST:8080/" }},
}

func malformedRecord(mutate func(record *Node)) *Node {
	record := &Node{ID: "advertised-peer", Address: "peer.example", Port: 9090, HTTPPort: 8080, Enclave: "default"}
	mutate(record)
	return record
}

// Every class of malformed record is refused with ErrMalformedPeerRecord,
// and adds nothing, on each path a record can reach the peer table by: a
// SYNC, a SYNC_REQUEST, a bootstrap request, and a seed's bootstrap answer.
func TestMalformedPeerRecordIsRefusedOnEveryPath(t *testing.T) {
	for _, malformed := range malformedPeerRecords {
		t.Run(malformed.name, func(t *testing.T) {
			record := malformedRecord(malformed.mutate)
			protocol, transport := newTestProtocol()
			expectNothingStored := func(path string) {
				t.Helper()
				if peers := protocol.GetPeers(); len(peers) != 0 {
					t.Fatalf("%s stored %s", path, peers[0])
				}
				expectPerPeerStateWithinTable(t, protocol, path)
			}

			validationErr := protocol.ValidatePeerRecord(record)
			if !errors.Is(validationErr, ErrMalformedPeerRecord) {
				t.Fatalf("ValidatePeerRecord = %v, want ErrMalformedPeerRecord", validationErr)
			}

			for _, messageType := range []MessageType{MessageTypeSync, MessageTypeSyncRequest} {
				announcement := &Message{Type: messageType, From: record.ID, MessageID: NewMessageID(), NodeInfo: record}
				err := protocol.HandleMessage(announcement)
				if !errors.Is(err, ErrMalformedPeerRecord) || err.Error() != validationErr.Error() {
					t.Fatalf("%s: err = %v, want %v", messageType, err, validationErr)
				}
				expectNothingStored(string(messageType))
			}

			if admission, err := protocol.admitPeer(record, peerSourceSeed); admission != peerRefusedMalformed || err.Error() != validationErr.Error() {
				t.Fatalf("offered as a seed: admission %d, err %v; want %v", admission, err, validationErr)
			}
			expectNothingStored("a seed's own record")

			response := protocol.HandleBootstrap(&BootstrapRequest{
				NodeID: string(record.ID), Address: record.Address, GossipPort: record.Port, HTTPPort: record.HTTPPort,
				HTTPOrigin: record.HTTPOrigin, Enclave: record.Enclave, Inbound: record.Inbound,
			})
			if response.Success || len(response.Peers) != 0 {
				t.Fatalf("bootstrap request: success %v with %d peers, want a refusal", response.Success, len(response.Peers))
			}
			protocol.background.Wait()
			expectNothingStored("bootstrap request")
			if sent := transport.getSentMessages(); len(sent) != 0 {
				t.Fatalf("a refused record caused %d sends", len(sent))
			}

			if !utf8.ValidString(string(record.ID)) {
				return
			}
			seedAddress, _ := bootstrapSeed(t, "chosen-seed", func(seedRecord *Node) []*Node {
				return []*Node{record, seedRecord}
			})
			if err := protocol.Bootstrap(context.Background(), []string{seedAddress}); err != nil {
				t.Fatalf("Bootstrap: %v", err)
			}
			expectPeers(t, protocol, "after a bootstrap answer listing the record", "chosen-seed")
		})
	}
}

// Well-formed records at the edges of the limits are stored.
func TestWellFormedPeerRecordsAreAccepted(t *testing.T) {
	for name, mutate := range map[string]func(record *Node){
		"id at the limit":                     func(record *Node) { record.ID = NodeID(strings.Repeat("i", MaxNodeIDBytes)) },
		"enclave at the limit":                func(record *Node) { record.Enclave = strings.Repeat("e", MaxEnclaveBytes) },
		"no enclave":                          func(record *Node) { record.Enclave = "" },
		"unused gossip port 0":                func(record *Node) { record.Port = 0 },
		"HTTP port 65535":                     func(record *Node) { record.HTTPPort = 65535 },
		"origin with no address or HTTP port": func(record *Node) { record.HTTPOrigin, record.Address, record.HTTPPort = "https://peer.example", "", 0 },
		"inbound true":                        func(record *Node) { record.Inbound = "true" },
		"inbound false":                       func(record *Node) { record.Inbound = "false" },
		"non-ASCII id":                        func(record *Node) { record.ID = "nœud-東京" },
		"IPv6 address":                        func(record *Node) { record.Address = "2001:db8::1" },
		"local host on another port":          func(record *Node) { record.Address, record.HTTPPort = "localhost", 8081 },
	} {
		t.Run(name, func(t *testing.T) {
			protocol, _ := newTestProtocol()
			record := malformedRecord(mutate)
			if admission, err := protocol.admitPeer(record, peerSourceReferral); admission != peerAdded {
				t.Fatalf("admission %d, err %v; want the record stored", admission, err)
			}
		})
	}
}

// A seed lists its whole peer table in one bootstrap answer, and a joiner
// refuses an answer above maxBootstrapResponseBytes. With the per-field
// limits a full table of the largest records the node accepts stays under
// it, so stored records cannot make a seed unusable.
func TestFullTableOfLargestRecordsFitsOneBootstrapAnswer(t *testing.T) {
	protocol, _ := newTestProtocol()
	// '<' is the costliest character the node accepts: JSON writes it as
	// six bytes.
	largestPeers := make([]*Node, 0, MaxPeers+1)
	for peerIndex := 0; peerIndex <= MaxPeers; peerIndex++ {
		suffix := fmt.Sprintf("%06d", peerIndex)
		originHost := strings.Repeat("o", MaxHTTPOriginBytes-len("https://")-len(":65535"))
		record := &Node{
			ID:         NodeID(strings.Repeat("<", MaxNodeIDBytes-len(suffix)) + suffix),
			Address:    strings.Repeat("a", MaxPeerAddressBytes),
			Port:       65535,
			HTTPPort:   65535,
			HTTPOrigin: "https://" + originHost + ":65535",
			Enclave:    strings.Repeat("<", MaxEnclaveBytes),
			Inbound:    "false",
		}
		if err := protocol.ValidatePeerRecord(record); err != nil {
			t.Fatalf("setup: the largest record is refused: %v", err)
		}
		largestPeers = append(largestPeers, record)
	}
	var encoded bytes.Buffer
	if err := json.NewEncoder(&encoded).Encode(&BootstrapResponse{Success: true, Peers: largestPeers}); err != nil {
		t.Fatal(err)
	}
	if encoded.Len() >= maxBootstrapResponseBytes {
		t.Fatalf("a full table of the largest records is a %d-byte bootstrap answer, limit is %d", encoded.Len(), maxBootstrapResponseBytes)
	}
	t.Logf("full table of the largest records: %d bytes of %d", encoded.Len(), maxBootstrapResponseBytes)
}

// unusedLoopbackPort returns a port nothing listens on, so a send to it is
// refused at once.
func unusedLoopbackPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	return port
}

// floodWithReferrals posts count SYNC announcements for fabricated peers to
// the node's gossip endpoint from one client. The fabricated peers are in
// the node's enclave and advertise an address that refuses connections.
func floodWithReferrals(t *testing.T, target *livenessNode, wave string, count, refusingPort int) {
	t.Helper()
	floodClient := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 8}}
	defer floodClient.CloseIdleConnections()
	const floodConnections = 8
	var senders sync.WaitGroup
	failures := make(chan error, floodConnections)
	for connection := 0; connection < floodConnections; connection++ {
		senders.Add(1)
		go func(connection int) {
			defer senders.Done()
			for referralIndex := connection; referralIndex < count; referralIndex += floodConnections {
				body, err := json.Marshal(NewSimpleMessage(&Message{
					Type: MessageTypeSync, From: "flood-sender", MessageID: NewMessageID(),
					NodeInfo: &Node{
						ID:      NodeID(fmt.Sprintf("fabricated-%s-%05d", wave, referralIndex)),
						Address: "127.0.0.1", Port: 9090, HTTPPort: refusingPort, Enclave: "default",
					},
				}))
				if err != nil {
					failures <- err
					return
				}
				response, err := floodClient.Post("http://"+target.address+"/v1/gossip/message", "application/json", bytes.NewReader(body))
				if err != nil {
					failures <- err
					return
				}
				drainAndClose(response.Body)
				if response.StatusCode != http.StatusOK {
					failures <- fmt.Errorf("referral %d answered %d", referralIndex, response.StatusCode)
					return
				}
			}
		}(connection)
	}
	senders.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("flood: %v", err)
	}
}

// One sender announces ten times MaxPeers fabricated peers to a node's
// gossip endpoint, twice, with the node writing meanwhile. The table, every
// per-peer structure and the goroutine count stay bounded. The peer that had
// answered a health check before the flood keeps its entry and its health.
// A node that announces itself while every unverified slot is taken is not
// stored then; it is once the fabricated peers have been evicted, and it
// stays through the second flood.
func TestFloodOfFabricatedReferralsLeavesTableBoundedAndLivePeersIn(t *testing.T) {
	victim := startLivenessNode(t, "victim", "", "")
	established := startLivenessNode(t, "established", "", "")
	joiner := startLivenessNode(t, "joiner", "", "")
	meet(t, victim, established)
	pingRound(t, victim, established)
	pingRound(t, established, victim)
	if unverified := victim.protocol.UnverifiedPeerCount(); unverified != 0 {
		t.Fatalf("setup: %d unverified peers after the established peer answered", unverified)
	}
	refusingPort := unusedLoopbackPort(t)
	writeToEnclave := func(writes int) {
		t.Helper()
		for write := 0; write < writes; write++ {
			if err := victim.protocol.BroadcastToEnclave(putMessage(NewMessageID())); err != nil {
				t.Fatal(err)
			}
		}
		waitUntil(t, 4*defaultGossipTimeout, "sends idle", func() bool { return victim.protocol.dispatcher.pending.Load() == 0 })
	}
	writeToEnclave(1)
	goroutinesBefore := runtime.NumGoroutine()
	// Each peer with a send queue has DefaultMaxSendsPerPeer workers. The
	// allowance on top covers the HTTP connections of three test nodes.
	const otherGoroutines = 100
	goroutineLimit := goroutinesBefore + (MaxUnverifiedPeers+2)*DefaultMaxSendsPerPeer + otherGoroutines

	expectBounded := func(when string, wantRefused int64) {
		t.Helper()
		if peerCount := len(victim.protocol.GetPeers()); peerCount > MaxUnverifiedPeers+2 {
			t.Fatalf("%s: table holds %d peers, want at most %d", when, peerCount, MaxUnverifiedPeers+2)
		}
		if unverified := victim.protocol.UnverifiedPeerCount(); unverified > MaxUnverifiedPeers {
			t.Fatalf("%s: %d unverified referrals, limit is %d", when, unverified, MaxUnverifiedPeers)
		}
		if refused := victim.protocol.RefusedPeerReferrals(); refused != wantRefused {
			t.Fatalf("%s: %d referrals counted as refused, want %d", when, refused, wantRefused)
		}
		expectPerPeerStateWithinTable(t, victim.protocol, when)
		if goroutines := runtime.NumGoroutine(); goroutines > goroutineLimit {
			t.Fatalf("%s: %d goroutines, want at most %d (%d before the flood)", when, goroutines, goroutineLimit, goroutinesBefore)
		}
	}

	const floodSize = 10 * MaxPeers
	floodWithReferrals(t, victim, "first", floodSize, refusingPort)
	// Writes give the fabricated peers send queues: 100 writes to 9 of 65
	// enclave peers reach every one of them.
	writeToEnclave(100)
	refusedSoFar := int64(floodSize - MaxUnverifiedPeers)
	expectBounded("after the first flood", refusedSoFar)
	if !peerIDs(victim.protocol)["established"] {
		t.Fatal("the established peer left the table during the flood")
	}

	// Every unverified slot is taken: a node announcing itself now is not
	// stored, and is told nothing went wrong.
	if response := victim.protocol.HandleBootstrap(&BootstrapRequest{
		NodeID: "joiner", Address: joiner.protocol.localNode.Address, GossipPort: 9090, HTTPPort: joiner.protocol.localNode.HTTPPort,
	}); !response.Success {
		t.Fatal("a bootstrap request that found no room was answered as a failure")
	}
	refusedSoFar++
	if peerIDs(victim.protocol)["joiner"] {
		t.Fatal("setup: the joiner was stored with every unverified slot taken")
	}

	// The fabricated peers refuse every PING and are evicted.
	for round := 0; round < MaxPingFailures; round++ {
		pingRound(t, victim, established)
		pingRound(t, established, victim)
	}
	expectPeers(t, victim.protocol, "after the fabricated peers were evicted", "established")
	expectBounded("after the fabricated peers were evicted", refusedSoFar)

	// The joiner announces itself again, answers its first check, and from
	// then on holds no unverified slot.
	if response := victim.protocol.HandleBootstrap(&BootstrapRequest{
		NodeID: "joiner", Address: joiner.protocol.localNode.Address, GossipPort: 9090, HTTPPort: joiner.protocol.localNode.HTTPPort,
	}); !response.Success {
		t.Fatal("the joiner was refused with room in the table")
	}
	if !joiner.protocol.addPeer(victim.protocol.localNode) {
		t.Fatal("setup: the joiner could not add the victim")
	}
	pingRound(t, victim, established, joiner)
	if unverified := victim.protocol.UnverifiedPeerCount(); unverified != 0 {
		t.Fatalf("%d unverified peers after the joiner answered its check", unverified)
	}

	floodWithReferrals(t, victim, "second", floodSize, refusingPort)
	writeToEnclave(100)
	refusedSoFar += int64(floodSize - MaxUnverifiedPeers)
	expectBounded("after the second flood", refusedSoFar)
	for round := 0; round < MaxPingFailures; round++ {
		pingRound(t, victim, established, joiner)
		pingRound(t, established, victim)
		pingRound(t, joiner, victim)
	}
	expectPeers(t, victim.protocol, "after both floods", "established", "joiner")
	for _, id := range []NodeID{"established", "joiner"} {
		if failures := victim.protocol.PeerFailureCount(id); failures != 0 {
			t.Fatalf("%s has %d failed checks after both floods", id, failures)
		}
	}
	expectBounded("after both floods", refusedSoFar)
	waitUntil(t, defaultGossipTimeout, "send workers of evicted peers to exit", func() bool {
		return runtime.NumGoroutine() <= goroutinesBefore+DefaultMaxSendsPerPeer+otherGoroutines
	})
}

// neighbourTransport stands in for the neighbours that fill a node's table.
// A PING to one is answered with its matched PONG. A SYNC_REQUEST to one is
// answered as a neighbour that reaches the named peer would: with a SYNC
// announcing it. Anything else sent to one is dropped. Sends to other peers
// go to the wrapped transport.
type neighbourTransport struct {
	Transport
	deliver func(*Message) error
	names   *Node
}

func isNeighbour(id NodeID) bool { return strings.HasPrefix(string(id), "neighbour-") }

func (transport *neighbourTransport) Send(ctx context.Context, node *Node, msg *Message) error {
	if !isNeighbour(node.ID) {
		return transport.Transport.Send(ctx, node, msg)
	}
	switch msg.Type {
	case MessageTypePing:
		return transport.deliver(&Message{Type: MessageTypePong, From: node.ID, To: msg.From, MessageID: NewMessageID(), InReplyTo: msg.MessageID})
	case MessageTypeSyncRequest:
		return transport.deliver(&Message{Type: MessageTypeSync, From: node.ID, MessageID: NewMessageID(), NodeInfo: transport.names})
	}
	return nil
}

// #165 with a full table. A's table is full of peers that all answer (the
// table is made small so the test's many rounds stay fast). A loses the live
// peer B to a link fault and is then sent a flood of fabricated referrals.
// Only B's slot was free, so one fabricated peer takes it and the rest are
// refused. Once that peer has failed its checks, a repair request brings B
// back, and B stays.
func TestWronglyEvictedPeerIsRelearnedWithAFullTable(t *testing.T) {
	const tableSize, unverifiedShare = 48, 8
	nodes := startRepairMesh(t, "A", "B", "C", "D", "E")
	nodeA, nodeB := nodes[0], nodes[1]
	nodeA.protocol.maxPeers, nodeA.protocol.maxUnverifiedPeers = tableSize, unverifiedShare
	nodeA.protocol.SetTransport(&neighbourTransport{Transport: nodeA.link, deliver: nodeA.protocol.HandleMessage, names: nodeB.protocol.localNode})
	repairMeshRound(t, nodes)

	neighbourCount := tableSize - (len(nodes) - 1)
	for added := 0; added < neighbourCount; {
		batch := min(neighbourCount-added, unverifiedShare)
		for batchIndex := 0; batchIndex < batch; batchIndex++ {
			if !nodeA.protocol.addPeer(referralRecord(NodeID(fmt.Sprintf("neighbour-%04d", added+batchIndex)))) {
				t.Fatalf("setup: neighbour %d refused", added+batchIndex)
			}
		}
		added += batch
		healthCheckPhase(t, nodes)
	}
	expectFullAndVerified := func(when string) {
		t.Helper()
		if peerCount, unverified := len(nodeA.protocol.GetPeers()), nodeA.protocol.UnverifiedPeerCount(); peerCount != tableSize || unverified != 0 {
			t.Fatalf("%s: A lists %d peers, %d unverified; want %d and 0", when, peerCount, unverified, tableSize)
		}
	}
	expectFullAndVerified("setup")

	nodeA.link.setBlocked(nodeB.id(), true)
	refusingPort := unusedLoopbackPort(t)
	evictedByA, evictedByB, flooded := false, false, false
	for round := 0; round < MaxPingFailures+1; round++ {
		healthCheckPhase(t, nodes)
		evictedByA = evictedByA || !knowsPeer(nodeA, nodeB.id())
		evictedByB = evictedByB || !knowsPeer(nodeB, nodeA.id())
		if evictedByA && !flooded {
			// The flood arrives while B's slot is free.
			flooded = true
			for referralIndex := 0; referralIndex < 10*tableSize; referralIndex++ {
				nodeA.protocol.HandleMessage(&Message{
					Type: MessageTypeSync, From: "flood-sender", MessageID: NewMessageID(),
					NodeInfo: &Node{
						ID:      NodeID(fmt.Sprintf("fabricated-%05d", referralIndex)),
						Address: "127.0.0.1", Port: 9090, HTTPPort: refusingPort, Enclave: "default",
					},
				})
			}
			if refused := nodeA.protocol.RefusedPeerReferrals(); refused != int64(10*tableSize-1) {
				t.Fatalf("the flood had %d referrals refused, want all but one (%d)", refused, 10*tableSize-1)
			}
			if knowsPeer(nodeA, nodeB.id()) || len(nodeA.protocol.GetPeers()) != tableSize {
				t.Fatalf("setup: after the flood A lists B: %v, %d peers; want a full table without B",
					knowsPeer(nodeA, nodeB.id()), len(nodeA.protocol.GetPeers()))
			}
		}
		topologyPhase(t, nodes)
		if peerCount := len(nodeA.protocol.GetPeers()); peerCount > tableSize {
			t.Fatalf("round %d: A lists %d peers, limit is %d", round, peerCount, tableSize)
		}
	}
	if !evictedByA || !evictedByB {
		t.Fatalf("setup: A evicted B: %v, B evicted A: %v", evictedByA, evictedByB)
	}

	nodeA.link.setBlocked(nodeB.id(), false)
	for round := 0; round < roundsAfterHealing; round++ {
		repairMeshRound(t, nodes)
	}
	if !knowsPeer(nodeA, nodeB.id()) || !knowsPeer(nodeB, nodeA.id()) {
		t.Fatalf("%d rounds after the link healed A and B have not re-learned each other (A lists %d peers, %d unverified)",
			roundsAfterHealing, len(nodeA.protocol.GetPeers()), nodeA.protocol.UnverifiedPeerCount())
	}
	for round := 0; round < MaxPingFailures+1; round++ {
		repairMeshRound(t, nodes)
	}
	if !knowsPeer(nodeA, nodeB.id()) || nodeA.protocol.PeerFailureCount(nodeB.id()) != 0 {
		t.Fatalf("B did not stay in A's full table: listed %v, %d failed checks",
			knowsPeer(nodeA, nodeB.id()), nodeA.protocol.PeerFailureCount(nodeB.id()))
	}
	expectFullAndVerified("after the repair")
}
