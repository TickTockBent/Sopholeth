package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/storage"
	"sopholeth/internal/tree"
)

// The transient participation matrix (#147), identity and enclave rows: what
// identity a write carries from the node that accepted it to a transient
// under another substrate, what a transient does with a second copy of one
// message, which nodes a write reaches when the mesh holds two enclaves, and
// how far a transient's own write travels. The harness is in
// ws_matrix_harness_test.go.
//
// The identity of a PUT, as the code has it today (internal/gossip,
// internal/cluster, internal/tree), and as these tests pin it:
//
//   - message_id is chosen once, by the node that accepted the client write
//     (cluster.Put, gossip.NewMessageID). The HTTP gossip send, a relay's
//     forward and a substrate's fan-out to its children all carry it
//     unchanged.
//   - from is the ID of that same node, the original writer, at every hop. It
//     is never rewritten to the last hop: a child reads the writer's ID in a
//     frame its parent sent. A substrate uses it to skip the child that wrote
//     the message, and a receiver addresses its ACK to it.
//   - hops is 0 from the writer and one more on each relay forward, which
//     only happens in an enclave above the fan-out threshold. The fan-out to
//     children is not a forward: a child receives the count its parent
//     received.
//   - There is no other origin field, and no field that names the enclave.
//     to is empty on a PUT. timestamp is the writer's clock in whole seconds
//     and no receiver reads it.
//
// Nothing checks any of these: from is an unverified label, like a node ID.

// messageIDFormat is the form of a message ID this build's writers assign.
var messageIDFormat = regexp.MustCompile(`^[0-9a-f]{32}$`)

// gossipWiretap is a peer that only listens: an HTTP server registered in a
// node's peer table, which records the PUT messages that node sends it by
// HTTP gossip, as they are on the wire. It never answers with an ACK.
type gossipWiretap struct {
	mu       sync.Mutex
	received []gossip.SimpleMessage
}

// startGossipWiretap registers a wiretap as a peer of observed, in the
// enclave "default", and waits until observed lists it.
func startGossipWiretap(t *testing.T, observed *matrixNode, wiretapID string) *gossipWiretap {
	t.Helper()
	wiretap := &gossipWiretap{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		var wireMessage gossip.SimpleMessage
		if json.Unmarshal(body, &wireMessage) == nil && wireMessage.Type == string(gossip.MessageTypePut) {
			wiretap.mu.Lock()
			wiretap.received = append(wiretap.received, wireMessage)
			wiretap.mu.Unlock()
		}
		writer.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	wiretapPort := server.Listener.Addr().(*net.TCPAddr).Port
	response := observed.clusterNode.HandleBootstrap(&gossip.BootstrapRequest{
		NodeID: wiretapID, Address: "127.0.0.1", GossipPort: wiretapPort, HTTPPort: wiretapPort, Enclave: "default",
	})
	if !response.Success {
		t.Fatalf("%s refused the wiretap %s as a peer", observed.nodeID, wiretapID)
	}
	waitUntil(t, observed.nodeID+" to list the wiretap as a peer", func() bool {
		for _, peer := range observed.clusterNode.Topology() {
			if string(peer.ID) == wiretapID {
				return true
			}
		}
		return false
	})
	return wiretap
}

func (wiretap *gossipWiretap) putsFor(key string) []gossip.SimpleMessage {
	wiretap.mu.Lock()
	defer wiretap.mu.Unlock()
	var matching []gossip.SimpleMessage
	for _, wireMessage := range wiretap.received {
		if wireMessage.Key == key {
			matching = append(matching, wireMessage)
		}
	}
	return matching
}

// postGossipMessage delivers wireMessage to target's /v1/gossip/message, the
// way a peer's HTTP gossip send does, and fails unless target answers 200.
// The handler answers after the cluster node has handled the message.
func postGossipMessage(t *testing.T, target *matrixNode, wireMessage *gossip.SimpleMessage) {
	t.Helper()
	body, err := json.Marshal(wireMessage)
	if err != nil {
		t.Fatalf("encode gossip message: %v", err)
	}
	response, err := http.Post(target.baseURL+"/v1/gossip/message", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST gossip message %s to %s: %v", wireMessage.MessageID, target.nodeID, err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST gossip message %s to %s: status %d", wireMessage.MessageID, target.nodeID, response.StatusCode)
	}
}

// storedEntry returns what holder's store says about key: when the copy it
// holds was written (the start of its local lifetime) and its revision, a
// counter the store advances on every write it accepts, for any key.
func storedEntry(t *testing.T, holderID string, holder *cluster.ClusterNode, key string) storage.StreamEntry {
	t.Helper()
	snapshot, subscription, err := holder.Subscribe()
	if err != nil {
		t.Fatalf("%s: read the store's entries: %v", holderID, err)
	}
	subscription.Close()
	for _, entry := range snapshot.Entries {
		if entry.Key == key {
			return entry
		}
	}
	t.Fatalf("%s holds no entry for %s", holderID, key)
	return storage.StreamEntry{}
}

// TestWSWriteKeepsItsIdentityDownToAChildOfAnotherSubstrate is the "original
// sender and message identity" row. A client write is accepted by one
// substrate, sent by HTTP gossip to a second, and fanned out by each to its
// own transient child. The message is observed at three points: as the
// writing substrate's child received it (the fan-out of the write itself),
// as the writing substrate sent it by HTTP gossip (a wiretap peer, which
// gets what the second substrate gets), and as the second substrate's child
// received it (HTTP gossip, then that substrate's fan-out).
//
// At all three the message has the ID the writer assigned, names the writer
// in from, and has a hop count of 0. from is the original writer, not the
// last hop: the second substrate's child reads the first substrate's ID in a
// frame its own parent sent.
//
// The second half delivers a copy that says it was forwarded three times
// and written by a node no one here knows, as a relay in a large enclave
// would send it. The child receives it as it arrived: fan-out neither counts
// as a hop nor replaces from.
func TestWSWriteKeepsItsIdentityDownToAChildOfAnotherSubstrate(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrates := startMatrixSubstrates(t, tree.Options{MaxChildren: tree.DefaultMaxChildren},
		"identity-writing-substrate", "identity-relaying-substrate")
	writingSubstrate, relayingSubstrate := substrates[0], substrates[1]
	wiretap := startGossipWiretap(t, writingSubstrate, "identity-wiretap-peer")

	childOfWriter := startMatrixTransient(t, "identity-child-of-writer", nil, 0)
	childOfWriter.attachTo(t, writingSubstrate)
	childOfRelay := startMatrixTransient(t, "identity-child-of-relay", nil, 0)
	childOfRelay.attachTo(t, relayingSubstrate)

	const key = "identity-client-write"
	value := arbitraryBytes(61, 1024)
	putValue(t, writingSubstrate, key, value)
	waitForStoredValue(t, childOfWriter.nodeID, childOfWriter.clusterNode, key, value)
	waitForStoredValue(t, childOfRelay.nodeID, childOfRelay.clusterNode, key, value)

	atChildOfWriter := waitForPutsFromParent(t, childOfWriter.nodeID, childOfWriter.fromParent, key, 1)[0]
	atChildOfRelay := waitForPutsFromParent(t, childOfRelay.nodeID, childOfRelay.fromParent, key, 1)[0]
	var onTheWire []gossip.SimpleMessage
	waitUntil(t, "the wiretap to receive the write by HTTP gossip", func() bool {
		onTheWire = wiretap.putsFor(key)
		return len(onTheWire) > 0
	})
	if len(onTheWire) != 1 {
		t.Fatalf("the writing substrate sent the write to one peer %d times, want once", len(onTheWire))
	}
	sentByGossip := onTheWire[0]

	assignedID := atChildOfWriter.MessageID
	if !messageIDFormat.MatchString(assignedID) {
		t.Fatalf("the writer assigned message ID %q, want 32 lowercase hex characters", assignedID)
	}
	if sentByGossip.MessageID != assignedID {
		t.Fatalf("the writer's HTTP gossip send has message ID %q, its own child was sent %q: one write must have one ID",
			sentByGossip.MessageID, assignedID)
	}
	if atChildOfRelay.MessageID != assignedID {
		t.Fatalf("the child of the relaying substrate received message ID %q, want the writer's %q: a fan-out must not assign a new ID",
			atChildOfRelay.MessageID, assignedID)
	}

	// from is the original writer at every hop, never the last hop.
	writerID := gossip.NodeID(writingSubstrate.nodeID)
	if atChildOfWriter.From != writerID {
		t.Fatalf("the writer's child received from=%q, want the writer %q", atChildOfWriter.From, writerID)
	}
	if sentByGossip.From != writingSubstrate.nodeID {
		t.Fatalf("the HTTP gossip send has from=%q, want the writer %q", sentByGossip.From, writerID)
	}
	if atChildOfRelay.From != writerID {
		t.Fatalf("the child of %s received from=%q, want the original writer %q (from is not rewritten to the last hop)",
			relayingSubstrate.nodeID, atChildOfRelay.From, writerID)
	}

	// Nothing was forwarded: two substrates are far below the fan-out
	// threshold, and the fan-out to a child is not a forward.
	if atChildOfWriter.Hops != 0 || sentByGossip.Hops != 0 || atChildOfRelay.Hops != 0 {
		t.Fatalf("hop counts: writer's child %d, HTTP gossip send %d, relay's child %d; want 0 at each",
			atChildOfWriter.Hops, sentByGossip.Hops, atChildOfRelay.Hops)
	}
	if atChildOfWriter.To != "" || sentByGossip.To != "" || atChildOfRelay.To != "" {
		t.Fatalf("a PUT is addressed to no one; to: writer's child %q, HTTP gossip send %q, relay's child %q",
			atChildOfWriter.To, sentByGossip.To, atChildOfRelay.To)
	}
	if atChildOfWriter.TTL != 600 || sentByGossip.TTL != 600 || atChildOfRelay.TTL != 600 {
		t.Fatalf("TTL: writer's child %d, HTTP gossip send %d, relay's child %d; want the client's 600 at each",
			atChildOfWriter.TTL, sentByGossip.TTL, atChildOfRelay.TTL)
	}
	if atChildOfRelay.Timestamp.Unix() != sentByGossip.Timestamp || atChildOfWriter.Timestamp.Unix() != sentByGossip.Timestamp {
		t.Fatalf("timestamp: writer's child %d, HTTP gossip send %d, relay's child %d; want the writer's at each",
			atChildOfWriter.Timestamp.Unix(), sentByGossip.Timestamp, atChildOfRelay.Timestamp.Unix())
	}

	// A copy as a relay in a large enclave would send it: forwarded three
	// times, written by a node that is in no peer table here.
	const forwardedKey = "identity-forwarded-copy"
	forwardedValue := arbitraryBytes(62, 512)
	forwardedCopy := &gossip.SimpleMessage{
		Type: string(gossip.MessageTypePut), From: "identity-distant-writer",
		Key: forwardedKey, Data: forwardedValue, TTL: 600,
		Timestamp: time.Now().Unix(), MessageID: gossip.NewMessageID(), Hops: 3,
	}
	postGossipMessage(t, relayingSubstrate, forwardedCopy)
	waitForStoredValue(t, childOfRelay.nodeID, childOfRelay.clusterNode, forwardedKey, forwardedValue)
	forwardedAtChild := waitForPutsFromParent(t, childOfRelay.nodeID, childOfRelay.fromParent, forwardedKey, 1)[0]
	if forwardedAtChild.MessageID != forwardedCopy.MessageID {
		t.Fatalf("the child received message ID %q for a forwarded copy, want %q as it arrived", forwardedAtChild.MessageID, forwardedCopy.MessageID)
	}
	if forwardedAtChild.From != "identity-distant-writer" {
		t.Fatalf("the child received from=%q for a forwarded copy, want the writer it named, not %s", forwardedAtChild.From, relayingSubstrate.nodeID)
	}
	if forwardedAtChild.Hops != 3 {
		t.Fatalf("the child received hops=%d for a copy that arrived with 3: the fan-out to a child is not a forward", forwardedAtChild.Hops)
	}

	// Each child received each write once.
	if got := childOfWriter.fromParent.putCount(); got != 1 {
		t.Fatalf("the writer's child received %d PUT frames, want 1", got)
	}
	if got := childOfRelay.fromParent.putCount(); got != 2 {
		t.Fatalf("the relay's child received %d PUT frames, want 2", got)
	}
	requireNotAGossipPeer(t, childOfWriter.nodeID, substrates...)
	requireNotAGossipPeer(t, childOfRelay.nodeID, substrates...)
}

// requireSecondCopyDropped checks what a node did with a second copy of a
// message it already holds: its entry for key is the one it had, written at
// the same instant and with the same revision, so the copy was not stored
// again and the local lifetime was not restarted.
func requireSecondCopyDropped(t *testing.T, holderID string, holder *cluster.ClusterNode, key string, entryAfterFirstCopy storage.StreamEntry) {
	t.Helper()
	entryAfterSecondCopy := storedEntry(t, holderID, holder, key)
	if entryAfterSecondCopy.Revision != entryAfterFirstCopy.Revision {
		t.Fatalf("%s stored a second copy of one message: revision %d after the first copy, %d after the second",
			holderID, entryAfterFirstCopy.Revision, entryAfterSecondCopy.Revision)
	}
	if !entryAfterSecondCopy.WrittenAt.Equal(entryAfterFirstCopy.WrittenAt) {
		t.Fatalf("%s restarted the local lifetime on a second copy of one message: written at %v, then %v",
			holderID, entryAfterFirstCopy.WrittenAt, entryAfterSecondCopy.WrittenAt)
	}
}

// requireNewWriteStored is the control for requireSecondCopyDropped: the
// same key and value under a new message ID is a new write, so it is stored
// again and its lifetime starts again. It shows the check above can tell a
// stored copy from a dropped one, and that the message ID decides, not the
// key or the value.
func requireNewWriteStored(t *testing.T, holderID string, holder *cluster.ClusterNode, key string, entryBefore storage.StreamEntry) {
	t.Helper()
	entryAfter := storedEntry(t, holderID, holder, key)
	if entryAfter.Revision != entryBefore.Revision+1 {
		t.Fatalf("%s: revision %d before a write with a new message ID, %d after; want one more store",
			holderID, entryBefore.Revision, entryAfter.Revision)
	}
	if !entryAfter.WrittenAt.After(entryBefore.WrittenAt) {
		t.Fatalf("%s: a write with a new message ID did not restart the local lifetime: written at %v, then %v",
			holderID, entryBefore.WrittenAt, entryAfter.WrittenAt)
	}
}

// TestWSTransientStoresOnceWhenACopyArrivesByHTTPGossip is the first of the
// two duplicate rows: a transient that can be reached two ways, down its
// attachment and by HTTP gossip. It has an HTTP listener but is in no peer
// table, so the write reaches it down the attachment only, and the test then
// delivers the second copy itself: the message as the transient received
// it, posted to the transient's own gossip endpoint as a peer would. The
// message ID is the same on both routes, so the transient's duplicate cache
// drops the second copy: it is not stored again and the local lifetime does
// not restart.
func TestWSTransientStoresOnceWhenACopyArrivesByHTTPGossip(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrates := startMatrixSubstrates(t, tree.Options{MaxChildren: tree.DefaultMaxChildren},
		"twice-writing-substrate", "twice-parent-substrate")
	writingSubstrate, parentSubstrate := substrates[0], substrates[1]

	transient := startMatrixNode(t, "twice-transient-with-listener", nil, tree.Options{Inbound: tree.InboundFalse})
	transientConnection, err := (&recordingDialer{}).dial(t.Context(), "127.0.0.1", parentSubstrate.httpPort, "", 10*time.Second)
	if err != nil {
		t.Fatalf("transient dial: %v", err)
	}
	if _, err := transient.treeManager.Attach(t.Context(), transientConnection); err != nil {
		t.Fatalf("transient attach: %v", err)
	}
	waitUntil(t, "the parent to register the transient", func() bool {
		return parentSubstrate.treeManager.HasChild(transient.nodeID)
	})
	requireNotAGossipPeer(t, transient.nodeID, substrates...)

	const key = "twice-by-http-gossip"
	value := arbitraryBytes(71, 1024)
	putValue(t, writingSubstrate, key, value)
	waitForStoredValue(t, transient.nodeID, transient.clusterNode, key, value)
	fromParent := waitForPutsFromParent(t, transient.nodeID, transient.fromParent, key, 1)[0]
	entryAfterFirstCopy := storedEntry(t, transient.nodeID, transient.clusterNode, key)

	// The second route. The handler answers once the message is handled.
	secondCopy := gossip.NewSimpleMessage(&fromParent)
	postGossipMessage(t, transient, secondCopy)
	requireSecondCopyDropped(t, transient.nodeID, transient.clusterNode, key, entryAfterFirstCopy)

	newWrite := *secondCopy
	newWrite.MessageID = gossip.NewMessageID()
	postGossipMessage(t, transient, &newWrite)
	requireNewWriteStored(t, transient.nodeID, transient.clusterNode, key, entryAfterFirstCopy)
	waitForStoredValue(t, transient.nodeID, transient.clusterNode, key, value)
}

// TestWSTransientStoresOnceWhenACopyArrivesFromANewParent is the second
// duplicate row: one message reaches a transient down two attachments, one
// after the other. The transient receives a write under its first parent,
// then moves to a substrate that was never meshed with the others and has
// not seen that write. The same message is then delivered to the new parent
// by HTTP gossip. To the new parent it is a new write: it stores it and
// fans it out. The transient has seen the ID: it receives the frame and
// drops it, without storing again or restarting the lifetime.
//
// A substrate that has seen a message does not send it a second time, so in
// one healthy mesh a transient never gets the same message from two parents.
// The unmeshed substrate stands for a parent on the other side of a
// partition, or one that restarted.
func TestWSTransientStoresOnceWhenACopyArrivesFromANewParent(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrates := startMatrixSubstrates(t, tree.Options{MaxChildren: tree.DefaultMaxChildren},
		"moved-writing-substrate", "moved-first-parent")
	writingSubstrate, firstParent := substrates[0], substrates[1]
	newParent := startMatrixNode(t, "moved-new-parent", nil,
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})

	transient := startMatrixTransient(t, "moved-transient", nil, 0)
	transient.attachTo(t, firstParent)

	const key = "moved-written-once"
	value := arbitraryBytes(72, 1024)
	putValue(t, writingSubstrate, key, value)
	waitForStoredValue(t, transient.nodeID, transient.clusterNode, key, value)
	fromFirstParent := waitForPutsFromParent(t, transient.nodeID, transient.fromParent, key, 1)[0]
	entryAfterFirstCopy := storedEntry(t, transient.nodeID, transient.clusterNode, key)

	// Move to the new parent. Attach makes the new connection the parent,
	// so closing the old one afterwards starts no reattach loop.
	connectionToFirstParent := transient.treeManager.Parent()
	transient.attachTo(t, newParent)
	connectionToFirstParent.Close(gws.CloseNormalClosure, "moved")
	waitUntil(t, firstParent.nodeID+" to drop the transient", func() bool {
		return !firstParent.treeManager.HasChild(transient.nodeID)
	})
	if len(newParent.clusterNode.Topology()) != 0 {
		t.Fatalf("%s lists peers %v: it must not be in the mesh, or it could have seen the write", newParent.nodeID, newParent.clusterNode.Topology())
	}
	requireNotStored(t, newParent.nodeID, newParent.clusterNode, key, "the new parent must not hold the write before the test delivers it")

	postGossipMessage(t, newParent, gossip.NewSimpleMessage(&fromFirstParent))
	waitForStoredValue(t, newParent.nodeID, newParent.clusterNode, key, value)
	bothCopies := waitForPutsFromParent(t, transient.nodeID, transient.fromParent, key, 2)
	if bothCopies[1].MessageID != fromFirstParent.MessageID || bothCopies[1].From != fromFirstParent.From {
		t.Fatalf("the new parent sent message ID %q from %q, want the message as it was delivered to it: ID %q from %q",
			bothCopies[1].MessageID, bothCopies[1].From, fromFirstParent.MessageID, fromFirstParent.From)
	}
	requireSecondCopyDropped(t, transient.nodeID, transient.clusterNode, key, entryAfterFirstCopy)

	newWrite := gossip.NewSimpleMessage(&fromFirstParent)
	newWrite.MessageID = gossip.NewMessageID()
	postGossipMessage(t, newParent, newWrite)
	waitForPutsFromParent(t, transient.nodeID, transient.fromParent, key, 3)
	requireNewWriteStored(t, transient.nodeID, transient.clusterNode, key, entryAfterFirstCopy)

	if got := transient.parentID(); got != newParent.nodeID {
		t.Fatalf("the transient's parent is %q at the end, want %s", got, newParent.nodeID)
	}
	if got := transient.dialer.attemptedPorts(); len(got) != 2 {
		t.Fatalf("the transient dialed %v, want only the two dials the test made: closing the old connection must not start a reattach", got)
	}
	requireNotAGossipPeer(t, transient.nodeID, writingSubstrate, firstParent, newParent)
}

// requirePeerEnclaves fails unless observer lists exactly the given peers,
// each in the given enclave.
func requirePeerEnclaves(t *testing.T, observer *matrixNode, wantEnclaveByPeerID map[string]string) {
	t.Helper()
	peers := observer.clusterNode.Topology()
	if len(peers) != len(wantEnclaveByPeerID) {
		t.Fatalf("%s lists %d peers, want %d", observer.nodeID, len(peers), len(wantEnclaveByPeerID))
	}
	for _, peer := range peers {
		wantEnclave, expected := wantEnclaveByPeerID[string(peer.ID)]
		if !expected || peer.Enclave != wantEnclave {
			t.Fatalf("%s lists peer %s in enclave %q, want one of %v", observer.nodeID, peer.ID, peer.Enclave, wantEnclaveByPeerID)
		}
	}
}

// TestWSWritesStayInTheirEnclaveAcrossSubstrates is the cross-enclave row
// with several substrates: two substrates of one enclave and one of another,
// all in each other's peer tables, with a transient of its substrate's
// enclave attached to each. A write in the first enclave reaches both of its
// substrates and both of their transients, and neither the other enclave's
// substrate nor its transient. A write in the other enclave reaches its
// substrate and transient and nothing in the first.
//
// The single-substrate cases are elsewhere and not repeated: a substrate
// does not fan out to a child of another enclave
// (TestBroadcastToChildrenSkipsOtherEnclave and
// TestEmptyEnclaveNormalizedOnHello in internal/tree,
// TestWSClientPutOnSubstrateFansOutToSameEnclaveChildren here) and takes no
// write or ACK from one (TestWSChildPutNotStoredRelayedOrAcked,
// TestWSChildAckNotCountedTowardQuorum).
//
// The exclusion is the sender's: a node sends a write only to the peers its
// table lists in its own enclave. A PUT carries no enclave, so a receiver
// cannot refuse one from another enclave, and the enclave name is not a
// credential. The absences are checked after later writes have crossed the
// mesh, and once more at the end.
func TestWSWritesStayInTheirEnclaveAcrossSubstrates(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	const firstEnclave, otherEnclave = "matrix-enclave-one", "matrix-enclave-two"
	substrateOptions := tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren}
	firstSubstrate := startMatrixNodeInEnclave(t, "enclaves-one-substrate-1", firstEnclave, nil, substrateOptions)
	secondSubstrate := startMatrixNodeInEnclave(t, "enclaves-one-substrate-2", firstEnclave,
		[]string{firstSubstrate.seedAddress()}, substrateOptions)
	otherSubstrate := startMatrixNodeInEnclave(t, "enclaves-two-substrate", otherEnclave,
		[]string{firstSubstrate.seedAddress(), secondSubstrate.seedAddress()}, substrateOptions)
	substrates := []*matrixNode{firstSubstrate, secondSubstrate, otherSubstrate}
	for _, substrate := range substrates {
		waitUntil(t, substrate.nodeID+" to list both other substrates", func() bool {
			return len(substrate.clusterNode.Topology()) == 2
		})
	}
	// The mesh crosses the enclaves: each substrate knows the other two and
	// which enclave each is in.
	requirePeerEnclaves(t, firstSubstrate, map[string]string{secondSubstrate.nodeID: firstEnclave, otherSubstrate.nodeID: otherEnclave})
	requirePeerEnclaves(t, secondSubstrate, map[string]string{firstSubstrate.nodeID: firstEnclave, otherSubstrate.nodeID: otherEnclave})
	requirePeerEnclaves(t, otherSubstrate, map[string]string{firstSubstrate.nodeID: firstEnclave, secondSubstrate.nodeID: firstEnclave})

	firstTransient := startMatrixTransientInEnclave(t, "enclaves-one-transient-1", firstEnclave, nil, 0)
	firstTransient.attachTo(t, firstSubstrate)
	secondTransient := startMatrixTransientInEnclave(t, "enclaves-one-transient-2", firstEnclave, nil, 0)
	secondTransient.attachTo(t, secondSubstrate)
	otherTransient := startMatrixTransientInEnclave(t, "enclaves-two-transient", otherEnclave, nil, 0)
	otherTransient.attachTo(t, otherSubstrate)

	type holder struct {
		nodeID      string
		clusterNode *cluster.ClusterNode
	}
	firstEnclaveHolders := []holder{
		{firstSubstrate.nodeID, firstSubstrate.clusterNode}, {secondSubstrate.nodeID, secondSubstrate.clusterNode},
		{firstTransient.nodeID, firstTransient.clusterNode}, {secondTransient.nodeID, secondTransient.clusterNode},
	}
	otherEnclaveHolders := []holder{
		{otherSubstrate.nodeID, otherSubstrate.clusterNode}, {otherTransient.nodeID, otherTransient.clusterNode},
	}
	writes := []struct {
		acceptedBy *matrixNode
		key        string
		reaches    []holder
		excluded   []holder
	}{
		{firstSubstrate, "enclaves-written-in-one-on-1", firstEnclaveHolders, otherEnclaveHolders},
		{otherSubstrate, "enclaves-written-in-two", otherEnclaveHolders, firstEnclaveHolders},
		{secondSubstrate, "enclaves-written-in-one-on-2", firstEnclaveHolders, otherEnclaveHolders},
		{otherSubstrate, "enclaves-written-in-two-again", otherEnclaveHolders, firstEnclaveHolders},
	}
	requireExclusions := func(when string, writesSoFar int) {
		t.Helper()
		for _, write := range writes[:writesSoFar] {
			for _, excluded := range write.excluded {
				requireNotStored(t, excluded.nodeID, excluded.clusterNode, write.key,
					"a write accepted by "+write.acceptedBy.nodeID+" crossed into another enclave ("+when+")")
			}
		}
	}
	for writeIndex, write := range writes {
		value := arbitraryBytes(uint64(81+writeIndex), 768)
		putValue(t, write.acceptedBy, write.key, value)
		for _, reached := range write.reaches {
			waitForStoredValue(t, reached.nodeID, reached.clusterNode, write.key, value)
		}
		// Every earlier write has had at least one more full write, across
		// the mesh and down an attachment, to show up where it must not.
		requireExclusions("checked after "+write.key, writeIndex+1)
	}
	requireExclusions("checked at the end", len(writes))

	// Each transient received its own enclave's writes down its attachment
	// and no other frame.
	if got := firstTransient.fromParent.putCount(); got != 2 {
		t.Fatalf("%s received %d PUT frames, want the 2 writes of its enclave", firstTransient.nodeID, got)
	}
	if got := secondTransient.fromParent.putCount(); got != 2 {
		t.Fatalf("%s received %d PUT frames, want the 2 writes of its enclave", secondTransient.nodeID, got)
	}
	if got := otherTransient.fromParent.putCount(); got != 2 {
		t.Fatalf("%s received %d PUT frames, want the 2 writes of its enclave", otherTransient.nodeID, got)
	}
	for _, transient := range []*matrixTransient{firstTransient, secondTransient, otherTransient} {
		requireNotAGossipPeer(t, transient.nodeID, substrates...)
	}
}

// TestWSTransientOfAnotherEnclaveAttachesAndReceivesNoWrites pins what a
// substrate does with a transient whose hello names another enclave: it
// accepts the hello, sends a welcome and keeps the child, and never sends it
// a write. docs/architecture.md says so ("Any transient may attach to a
// substrate and share topology, whatever enclave its hello names ... Writes
// go down only to children whose declared enclave is the substrate's own").
//
// Seen from the transient: it is attached, its heartbeat is healthy, and it
// receives nothing, from its parent's enclave or from its own. Its own
// enclave's writes never reach its parent, so there is nothing to send down.
// The welcome does tell it where it would be served: the substrate of its
// own enclave is first among the alternatives it keeps. It does not act on
// that while its parent stays up.
func TestWSTransientOfAnotherEnclaveAttachesAndReceivesNoWrites(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	const substrateEnclave, transientEnclave = "matrix-enclave-one", "matrix-enclave-two"
	substrateOptions := tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren}
	substrate := startMatrixNodeInEnclave(t, "hello-substrate-of-one", substrateEnclave, nil, substrateOptions)
	substrateOfItsEnclave := startMatrixNodeInEnclave(t, "hello-substrate-of-two", transientEnclave,
		[]string{substrate.seedAddress()}, substrateOptions)
	for _, meshed := range []*matrixNode{substrate, substrateOfItsEnclave} {
		waitUntil(t, meshed.nodeID+" to list the other substrate", func() bool {
			return len(meshed.clusterNode.Topology()) == 1
		})
	}

	misplacedTransient := startMatrixTransientInEnclave(t, "hello-transient-of-two", transientEnclave, nil, 0)
	misplacedTransient.attachTo(t, substrate)
	sibling := startMatrixTransientInEnclave(t, "hello-sibling-of-one", substrateEnclave, nil, 0)
	sibling.attachTo(t, substrate)
	if got := substrate.treeManager.ChildCount(); got != 2 {
		t.Fatalf("the substrate has %d children, want both transients: a hello naming another enclave is accepted", got)
	}
	if got := misplacedTransient.parentID(); got != substrate.nodeID {
		t.Fatalf("the transient of another enclave has parent %q, want %s", got, substrate.nodeID)
	}
	alternatives := misplacedTransient.treeManager.LastKnownAlternatives()
	if len(alternatives) == 0 || alternatives[0].ID != substrateOfItsEnclave.nodeID || alternatives[0].Enclave != transientEnclave {
		t.Fatalf("the transient kept alternatives %+v from its welcome, want the substrate of its own enclave (%s) first",
			alternatives, substrateOfItsEnclave.nodeID)
	}

	// Writes in both enclaves. A write the substrate accepts itself is
	// queued to its children before the PUT is answered, and the sibling
	// shows that the fan-out ran.
	keysWritten := []string{"hello-written-in-one", "hello-written-in-two", "hello-written-in-one-again"}
	firstValue := arbitraryBytes(91, 512)
	putValue(t, substrate, keysWritten[0], firstValue)
	waitForStoredValue(t, sibling.nodeID, sibling.clusterNode, keysWritten[0], firstValue)
	ownEnclaveValue := arbitraryBytes(92, 512)
	putValue(t, substrateOfItsEnclave, keysWritten[1], ownEnclaveValue)
	waitForStoredValue(t, substrateOfItsEnclave.nodeID, substrateOfItsEnclave.clusterNode, keysWritten[1], ownEnclaveValue)
	lastValue := arbitraryBytes(93, 512)
	putValue(t, substrate, keysWritten[2], lastValue)
	waitForStoredValue(t, sibling.nodeID, sibling.clusterNode, keysWritten[2], lastValue)

	for _, key := range keysWritten {
		requireNotStored(t, misplacedTransient.nodeID, misplacedTransient.clusterNode, key,
			"a transient attached to a substrate of another enclave received a write")
	}
	if got := misplacedTransient.fromParent.putCount(); got != 0 {
		t.Fatalf("the transient of another enclave received %d PUT frames from its parent, want none", got)
	}
	requireNotStored(t, substrate.nodeID, substrate.clusterNode, keysWritten[1],
		"the write of the transient's enclave reached the substrate it is attached to")
	if got := sibling.fromParent.putCount(); got != 2 {
		t.Fatalf("the sibling in the substrate's enclave received %d PUT frames, want its enclave's 2", got)
	}
	if !substrate.treeManager.HasChild(misplacedTransient.nodeID) || misplacedTransient.parentID() != substrate.nodeID {
		t.Fatalf("the transient of another enclave is no longer attached (child: %v, parent %q); it must stay attached and receive nothing",
			substrate.treeManager.HasChild(misplacedTransient.nodeID), misplacedTransient.parentID())
	}
	if got := misplacedTransient.dialer.attemptedPorts(); len(got) != 1 {
		t.Fatalf("the transient of another enclave dialed %v, want only its first dial: it does not move to its own enclave's substrate", got)
	}
}

// TestWSTransientWriteReachesEverySameEnclaveNode is the scope's "transient
// A to B and all same-enclave peers" in full.
// TestWSTransientWriteReachesTransientOnAnotherSubstrate has two substrates
// and checks both and the transient under the second. Here the enclave is
// larger: three substrates, a peer that is neither a substrate nor attached
// to one, a transient under each substrate, and a second child under the
// writer's own parent. A client write through the writing transient's own
// API reaches all of them.
//
// The write leaves the writing transient by HTTP gossip to the peers in its
// table, never up its attachment. The receiving transients have no HTTP
// listener, so their copy came down from their parents. The writer's parent
// sends the write to its other child and not back to the writer, because
// the message still names the writer in from.
func TestWSTransientWriteReachesEverySameEnclaveNode(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrates := startMatrixSubstrates(t, tree.Options{MaxChildren: tree.DefaultMaxChildren},
		"reach-substrate-1", "reach-substrate-2", "reach-substrate-3")
	writersParent := substrates[0]
	substrateSeeds := []string{substrates[0].seedAddress(), substrates[1].seedAddress(), substrates[2].seedAddress()}

	writer := startMatrixNode(t, "reach-writing-transient", substrateSeeds, tree.Options{Inbound: tree.InboundFalse})
	plainPeer := startMatrixNode(t, "reach-plain-peer", append([]string{writer.seedAddress()}, substrateSeeds...),
		tree.Options{Inbound: tree.InboundFalse})
	waitUntil(t, "the writing transient to list the three substrates and the plain peer", func() bool {
		return len(writer.clusterNode.Topology()) == 4
	})
	writerConnection, err := (&recordingDialer{}).dial(t.Context(), "127.0.0.1", writersParent.httpPort, "", 10*time.Second)
	if err != nil {
		t.Fatalf("writer dial: %v", err)
	}
	if _, err := writer.treeManager.Attach(t.Context(), writerConnection); err != nil {
		t.Fatalf("writer attach: %v", err)
	}
	waitUntil(t, writersParent.nodeID+" to register the writing transient", func() bool {
		return writersParent.treeManager.HasChild(writer.nodeID)
	})

	var receivingTransients []*matrixTransient
	for _, placement := range []struct {
		nodeID string
		parent *matrixNode
	}{
		{"reach-sibling-of-writer", writersParent},
		{"reach-transient-on-2", substrates[1]},
		{"reach-transient-on-3", substrates[2]},
	} {
		transient := startMatrixTransient(t, placement.nodeID, nil, 0)
		transient.attachTo(t, placement.parent)
		receivingTransients = append(receivingTransients, transient)
	}

	const key = "reach-written-by-transient"
	value := arbitraryBytes(101, 2048)
	putValue(t, writer, key, value)
	for _, substrate := range substrates {
		waitForStoredValue(t, substrate.nodeID, substrate.clusterNode, key, value)
	}
	waitForStoredValue(t, plainPeer.nodeID, plainPeer.clusterNode, key, value)
	for _, transient := range receivingTransients {
		waitForStoredValue(t, transient.nodeID, transient.clusterNode, key, value)
		received := waitForPutsFromParent(t, transient.nodeID, transient.fromParent, key, 1)[0]
		if string(received.From) != writer.nodeID {
			t.Fatalf("%s received from=%q, want the writing transient %s", transient.nodeID, received.From, writer.nodeID)
		}
	}

	// No echo to the writer. Its parent has finished fanning the write out:
	// the sibling holds it. A later write accepted by the parent is queued
	// to the writer's attachment after anything the first write put there,
	// so once it has come down, an echo would have come down before it.
	const barrierKey = "reach-barrier-written-on-parent"
	barrierValue := arbitraryBytes(102, 256)
	putValue(t, writersParent, barrierKey, barrierValue)
	waitForPutsFromParent(t, writer.nodeID, writer.fromParent, barrierKey, 1)
	if echoes := writer.fromParent.putsFor(key); len(echoes) != 0 {
		t.Fatalf("the writer's parent sent the writer's own write back down its attachment %d time(s)", len(echoes))
	}
	if got := writer.fromParent.putCount(); got != 1 {
		t.Fatalf("the writing transient received %d PUT frames from its parent, want only the later write", got)
	}

	nodesWithListeners := append([]*matrixNode{writer, plainPeer}, substrates...)
	for _, transient := range receivingTransients {
		requireNotAGossipPeer(t, transient.nodeID, nodesWithListeners...)
		waitForPutsFromParent(t, transient.nodeID, transient.fromParent, barrierKey, 1)
		if got := transient.fromParent.putCount(); got != 2 {
			t.Fatalf("%s received %d PUT frames, want the writer's write and the later one, once each", transient.nodeID, got)
		}
	}
}
