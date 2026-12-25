package cluster

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"sopholeth/internal/gossip"
)

// These tests pin what one node does with a duplicate, a late and a delayed
// copy of a write (#183), under the policy #152 settled on. The sentences
// they test against are from docs/architecture.md, "Duplicates and late
// copies":
//
//	"A node remembers each message ID for 180 seconds, the longest a copy
//	can stay in the mesh, so any later copy is recognized and dropped: it
//	is not stored again, ACKed or forwarded."
//
//	"The cache holds at most 100,000 IDs ... When it is full it drops the
//	oldest ID first ... A copy that arrives after its ID was dropped is
//	stored again with a fresh local lifetime and may be forwarded, but only
//	until its hop count runs out, so the second wave stays bounded."
//
//	"A node stores and ACKs a copy whatever its count, but forwards only
//	while `hops` is below 8."
//
//	"Two writes to one key have no order: an older write's copy can still
//	reach a node after a newer write."
//
// What other tests already pin, and these do not repeat: how long an ID is
// remembered, on an injected clock (internal/gossip: TestSeenCacheExpiry,
// TestRedeliveryAfterOldWindowIsStillDuplicate, TestSeenWindowCoversEveryHop,
// TestDuplicateWindowEndsExactlyAtItsDocumentedLength); which IDs a full
// cache keeps (the TestSeenCache* tests); the size of a second wave across a
// mesh that remembers nothing (TestHopLimitEndsLineageWithoutDedup); a first
// delivery at the hop limit (TestRelayForwardsWithIncrementedHopsUntilLimit);
// a duplicate at a relay whose store is full
// (TestFullRelayDeduplicatesRedelivery); and that the store ends a lifetime
// exactly one TTL after the accept it is handed
// (internal/storage/local_lifetime_test.go).
//
// The message-ID cache has no clock a test in this package can set, so a
// node is made to forget an ID here the other documented way: by filling
// the cache. Either way the node is left without the ID, and what it does
// with the next copy is the same code.

// documentedDuplicateCacheSize is the number of message IDs the duplicate
// cache holds, from docs/architecture.md.
const documentedDuplicateCacheSize = 100_000

// storePut is one write a node handed its store.
type storePut struct {
	key      string
	value    string
	lifetime time.Duration
}

// putRecordingStore is a node's own store with a record of every Put the
// node makes, so a test can tell "stored once" from "stored twice with the
// same bytes".
type putRecordingStore struct {
	Store
	mutex sync.Mutex
	puts  []storePut
}

func (store *putRecordingStore) Put(key string, data []byte, lifetime time.Duration) error {
	store.mutex.Lock()
	store.puts = append(store.puts, storePut{key: key, value: string(data), lifetime: lifetime})
	store.mutex.Unlock()
	return store.Store.Put(key, data, lifetime)
}

// Close stops the wrapped store's sweeper when the node stops.
func (store *putRecordingStore) Close() {
	if closer, closes := store.Store.(interface{ Close() }); closes {
		closer.Close()
	}
}

// putsFor returns the writes to key, in order.
func (store *putRecordingStore) putsFor(key string) []storePut {
	store.mutex.Lock()
	defer store.mutex.Unlock()
	var matching []storePut
	for _, put := range store.puts {
		if put.key == key {
			matching = append(matching, put)
		}
	}
	return matching
}

// recordStorePuts puts a recording store in front of the node's own. Call it
// before the node handles any message.
func recordStorePuts(node *ClusterNode) *putRecordingStore {
	recorder := &putRecordingStore{Store: node.store}
	node.store = recorder
	return recorder
}

// observedRelay is a relay above the fanout threshold, so it forwards, with
// everything it does with a copy on record: what it hands its store, what it
// sends its peers (forwards and ACKs) and what it hands its attached
// children.
type observedRelay struct {
	relay        *testNode
	store        *putRecordingStore
	children     *childRecorder
	peers        []*recordingPeer
	wantForwards int
}

func startObservedRelay(t *testing.T, ctx context.Context) *observedRelay {
	t.Helper()
	relay := newTestNode(t, "relay", "default", 3)
	store := recordStorePuts(relay.node)
	children := &childRecorder{}
	relay.node.SetChildBroadcaster(children)
	relay.start(t, ctx, nil)
	t.Cleanup(relay.stop)

	replicationPeers := gossip.FanoutThreshold + 2
	peers := make([]*recordingPeer, replicationPeers)
	for peerIndex := range peers {
		peers[peerIndex] = newRecordingPeer(t)
		registerFakePeer(t, relay, fmt.Sprintf("peer-%d", peerIndex), peers[peerIndex].port())
	}
	waitForPeers(t, relay, replicationPeers, time.Second)
	return &observedRelay{relay: relay, store: store, children: children, peers: peers, wantForwards: expectedFanout(replicationPeers)}
}

// forgetEveryMessageID fills the relay's duplicate cache with other IDs, so
// it no longer holds any ID it was given before the call.
func (observed *observedRelay) forgetEveryMessageID(fillerName string) {
	for fillerIndex := 0; fillerIndex < documentedDuplicateCacheSize; fillerIndex++ {
		observed.relay.node.protocol.MarkSeen(fillerName + "-" + strconv.Itoa(fillerIndex))
	}
}

// gossipSendsOutstanding reads how many gossip sends the process has queued
// or in flight, from the gauges Start registers. The recording peers send
// nothing, so in these tests every one of them is the relay's.
func gossipSendsOutstanding(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	outstanding, gaugesFound := 0.0, 0
	for _, family := range families {
		if family.GetName() == "gossip_sends_queued" || family.GetName() == "gossip_sends_in_flight" {
			outstanding += family.GetMetric()[0].GetGauge().GetValue()
			gaugesFound++
		}
	}
	if gaugesFound != 2 {
		t.Fatalf("found %d of the gauges gossip_sends_queued and gossip_sends_in_flight", gaugesFound)
	}
	return outstanding
}

// settle waits until the relay has sent everything an earlier copy could
// have caused, so that a count of what the peers received is final. A node
// queues its ACK and its forwards before it answers the sender, so by the
// time a delivery has returned they are all counted in the send gauges.
// settle delivers one more write from sender, waits for its forwards and
// its ACK, and then for the gauges to read zero several times running: a
// send is briefly in neither gauge between leaving its queue and starting.
func (observed *observedRelay) settle(t *testing.T, sender int, sentinelName string) {
	t.Helper()
	senderID := gossip.NodeID(fmt.Sprintf("peer-%d", sender))
	if status := postGossipPut(t, observed.relay, senderID, sentinelName+"-key", []byte("sentinel"), sentinelName); status != http.StatusOK {
		t.Fatalf("%s: relay answered %d", sentinelName, status)
	}
	waitUntil(t, 5*time.Second, sentinelName+" is forwarded and acknowledged", func() bool {
		return totalReceived(observed.peers, gossip.MessageTypePut, sentinelName) == observed.wantForwards &&
			observed.peers[sender].count(gossip.MessageTypeAck, sentinelName, "relay") == 1
	})
	const idleReadsWanted = 10
	idleReads := 0
	waitUntil(t, 5*time.Second, "the relay has no gossip send queued or in flight", func() bool {
		if gossipSendsOutstanding(t) != 0 {
			idleReads = 0
			return false
		}
		idleReads++
		return idleReads >= idleReadsWanted
	})
}

// TestDuplicateInsideTheWindowIsDroppedWhole: "any later copy is recognized
// and dropped: it is not stored again, ACKed or forwarded." A second copy of
// a write the relay holds arrives by another route while the relay still
// remembers the ID. The relay answers the sender 200 and does nothing else:
// no second store, so the local lifetime still runs from the first accept;
// no ACK to either sender; no second forward; no second hand-off to attached
// children.
func TestDuplicateInsideTheWindowIsDroppedWhole(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed := startObservedRelay(t, ctx)
	const (
		messageID = "written-once"
		key       = "duplicate-key"
		firstFrom = 0
		againFrom = 1
	)

	if status := postGossipPut(t, observed.relay, "peer-0", key, []byte("the value"), messageID); status != http.StatusOK {
		t.Fatalf("first delivery: relay answered %d, want 200", status)
	}
	waitUntil(t, 5*time.Second, "the first delivery is forwarded and acknowledged", func() bool {
		return totalReceived(observed.peers, gossip.MessageTypePut, messageID) == observed.wantForwards &&
			observed.peers[firstFrom].count(gossip.MessageTypeAck, messageID, "relay") == 1
	})
	firstAccept, firstLifetime := localLifetime(t, observed.relay.node, key)

	// The duplicate carries other bytes and a zero hop count, as a copy
	// rewritten on the way would. Only the message ID decides.
	if status := postGossipPutWithHops(t, observed.relay, "peer-1", key, []byte("not the value"), messageID, 0); status != http.StatusOK {
		t.Fatalf("duplicate: relay answered %d, want 200: a duplicate is not an error for its sender", status)
	}
	observed.settle(t, againFrom, "after-duplicate")

	if puts := observed.store.putsFor(key); len(puts) != 1 {
		t.Errorf("the relay handed its store %d writes for one message delivered twice inside the duplicate window, want 1: %+v", len(puts), puts)
	}
	if value, _ := observed.relay.node.Get(key); string(value) != "the value" {
		t.Errorf("the relay holds %q after a duplicate, want the first copy's value", value)
	}
	if acceptAfterDuplicate, lifetimeAfterDuplicate := localLifetime(t, observed.relay.node, key); !acceptAfterDuplicate.Equal(firstAccept) || lifetimeAfterDuplicate != firstLifetime {
		t.Errorf("a duplicate inside the window moved the local lifetime from %v at %v to %v at %v; it must not restart it",
			firstLifetime, firstAccept, lifetimeAfterDuplicate, acceptAfterDuplicate)
	}
	if acknowledgements := totalReceived(observed.peers, gossip.MessageTypeAck, messageID); acknowledgements != 1 {
		t.Errorf("the relay sent %d ACKs for one message delivered twice, want 1 (for the first copy): a duplicate is not ACKed", acknowledgements)
	}
	if acknowledgements := observed.peers[againFrom].count(gossip.MessageTypeAck, messageID, ""); acknowledgements != 0 {
		t.Errorf("the relay sent the duplicate's sender %d ACKs, want 0", acknowledgements)
	}
	if forwards := totalReceived(observed.peers, gossip.MessageTypePut, messageID); forwards != observed.wantForwards {
		t.Errorf("the relay forwarded the message %d times across both deliveries, want %d: a duplicate is not forwarded", forwards, observed.wantForwards)
	}
	if handedToChildren := observed.children.count(messageID); handedToChildren != 1 {
		t.Errorf("the relay handed the message to its attached children %d times, want 1: a duplicate is not fanned out", handedToChildren)
	}
}

// TestCopyAfterItsIDIsForgottenIsANewArrivalWithinItsHopBudget: "A copy that
// arrives after its ID was dropped is stored again with a fresh local
// lifetime and may be forwarded, but only until its hop count runs out, so
// the second wave stays bounded." The relay cannot tell such a copy from a
// first delivery, so it treats it as one: it stores it again, which starts
// a fresh local lifetime of the whole TTL, ACKs it, hands it to its
// children and forwards it. What bounds the second wave is that the forward
// carries the hop count the late copy arrived with plus one, never a count
// started again, and that a copy at the limit is stored and ACKed but goes
// no further.
func TestCopyAfterItsIDIsForgottenIsANewArrivalWithinItsHopBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed := startObservedRelay(t, ctx)
	const (
		messageID = "late-copy"
		key       = "late-key"
		sender    = 0
		// One forward short of the limit: the relay may forward this copy,
		// and the nodes it reaches may not.
		arrivalHops = gossip.MaxForwardHops - 1
	)
	deliver := func(delivery string, hops int) {
		t.Helper()
		if status := postGossipPutWithHops(t, observed.relay, "peer-0", key, []byte("the value"), messageID, hops); status != http.StatusOK {
			t.Fatalf("%s: relay answered %d, want 200", delivery, status)
		}
	}
	expectCounts := func(moment string, wantStores, wantAcknowledgements, wantForwards, wantChildHandoffs int) {
		t.Helper()
		puts := observed.store.putsFor(key)
		if len(puts) != wantStores {
			t.Errorf("%s: the relay handed its store %d writes, want %d", moment, len(puts), wantStores)
		}
		for _, put := range puts {
			if put.lifetime != 300*time.Second {
				t.Errorf("%s: the relay stored a copy for %v, want the whole 300s TTL each time: a lifetime starts afresh at each accept", moment, put.lifetime)
			}
		}
		if acknowledgements := observed.peers[sender].count(gossip.MessageTypeAck, messageID, "relay"); acknowledgements != wantAcknowledgements {
			t.Errorf("%s: the relay sent %d ACKs, want %d", moment, acknowledgements, wantAcknowledgements)
		}
		forwardedHops := hopsReceived(observed.peers, messageID)
		if len(forwardedHops) != wantForwards {
			t.Errorf("%s: the relay forwarded the message %d times in all, want %d", moment, len(forwardedHops), wantForwards)
		}
		for _, hops := range forwardedHops {
			if hops != arrivalHops+1 {
				t.Errorf("%s: a forward carried hops %d, want %d (the count the copy arrived with, plus one): a late copy must not restart the count", moment, hops, arrivalHops+1)
				break
			}
		}
		if handedToChildren := observed.children.count(messageID); handedToChildren != wantChildHandoffs {
			t.Errorf("%s: the relay handed the message to its attached children %d times, want %d", moment, handedToChildren, wantChildHandoffs)
		}
	}

	deliver("first delivery", arrivalHops)
	observed.settle(t, sender, "after-first-delivery")
	expectCounts("after the first delivery", 1, 1, observed.wantForwards, 1)
	firstAccept, _ := localLifetime(t, observed.relay.node, key)

	// The same copy again, once the relay no longer holds its ID.
	observed.forgetEveryMessageID("forget-first-delivery")
	deliver("late copy", arrivalHops)
	observed.settle(t, sender, "after-late-copy")
	expectCounts("after a copy that arrived once its ID was forgotten", 2, 2, 2*observed.wantForwards, 2)
	lateAccept, lateLifetime := localLifetime(t, observed.relay.node, key)
	if !lateAccept.After(firstAccept) || lateLifetime != 300*time.Second {
		t.Errorf("the late copy left the local lifetime at %v from %v; want the whole TTL from its own accept, later than the first accept at %v",
			lateLifetime, lateAccept, firstAccept)
	}

	// The copy the relay's own forward delivers downstream arrives at the
	// hop limit. A node that has also forgotten the ID stores and ACKs it,
	// and the wave ends there.
	observed.forgetEveryMessageID("forget-late-copy")
	deliver("copy at the hop limit", gossip.MaxForwardHops)
	observed.settle(t, sender, "after-limit-copy")
	puts := observed.store.putsFor(key)
	if len(puts) != 3 {
		t.Errorf("the relay handed its store %d writes after a forgotten copy at the hop limit, want 3: a copy is stored whatever its count", len(puts))
	}
	if acknowledgements := observed.peers[sender].count(gossip.MessageTypeAck, messageID, "relay"); acknowledgements != 3 {
		t.Errorf("the relay sent %d ACKs after a forgotten copy at the hop limit, want 3: a copy is ACKed whatever its count", acknowledgements)
	}
	if forwards := totalReceived(observed.peers, gossip.MessageTypePut, messageID); forwards != 2*observed.wantForwards {
		t.Errorf("the relay forwarded the message %d times in all, want %d: a forgotten copy at the hop limit must not be forwarded, or a second wave has no end",
			forwards, 2*observed.wantForwards)
	}
}

// TestDelayedOriginalReplacesANewerWrite: "Two writes to one key have no
// order: an older write's copy can still reach a node after a newer write."
// The node keeps whichever write it accepted last. This is the documented
// behaviour, not a defect: nodes share no clock and writes have no version,
// so nothing can say which of two writes is the newer one, and the
// `timestamp` a message carries is never read. No global ordering follows:
// two nodes that receive the same two writes in opposite orders hold
// different values, each for a lifetime that starts at its own last accept,
// and nothing reconciles them.
func TestDelayedOriginalReplacesANewerWrite(t *testing.T) {
	const (
		originalLifetime  = 10 * time.Minute
		overwriteLifetime = 20 * time.Minute
	)
	inOrderNode := NewClusterNode("in-order-node", "127.0.0.1", 0, 0, 1, 0, time.Second, "", "default")
	delayedNode := NewClusterNode("delayed-node", "127.0.0.1", 0, 0, 1, 0, time.Second, "", "default")
	defer inOrderNode.Stop()
	defer delayedNode.Stop()
	delayedNodeStore := recordStorePuts(delayedNode)

	deliver := func(node *ClusterNode, message *gossip.Message) {
		t.Helper()
		copied := *message
		if err := node.HandleGossipMessage(&copied); err != nil {
			t.Fatalf("deliver %s to %s: %v", message.MessageID, node.localNode.ID, err)
		}
	}

	// The writers' stamps say the original is an hour older than the
	// overwrite. A node that ordered writes by them would keep the
	// overwrite whatever order the copies arrived in.
	writtenAt := time.Now()
	original := handDeliveredPut("original-write", "contested-key", "original", originalLifetime, writtenAt.Add(-time.Hour))
	overwrite := handDeliveredPut("overwrite", "contested-key", "overwrite", overwriteLifetime, writtenAt)

	deliver(inOrderNode, original)
	deliver(inOrderNode, overwrite)

	deliver(delayedNode, overwrite)
	overwriteAccept, _ := localLifetime(t, delayedNode, "contested-key")
	deliver(delayedNode, original)

	if value, _ := inOrderNode.Get("contested-key"); string(value) != "overwrite" {
		t.Fatalf("the node that received the writes in order holds %q, want the one delivered last, %q", value, "overwrite")
	}
	if value, _ := delayedNode.Get("contested-key"); string(value) != "original" {
		t.Fatalf("the node that received the original after the overwrite holds %q, want the one delivered last, %q: "+
			"a node keeps the last write it accepted and does not order writes by their timestamp", value, "original")
	}
	if puts := delayedNodeStore.putsFor("contested-key"); len(puts) != 2 {
		t.Fatalf("the node handed its store %d writes for two different messages, want 2: the delayed original is a write of its own, not a copy to drop", len(puts))
	}
	delayedAccept, delayedLifetime := localLifetime(t, delayedNode, "contested-key")
	if delayedLifetime != originalLifetime {
		t.Errorf("the delayed original is held for %v, want its own whole TTL %v, not the %v of the write it replaced", delayedLifetime, originalLifetime, overwriteLifetime)
	}
	if delayedAccept.Before(overwriteAccept) {
		t.Errorf("the delayed original's lifetime starts at %v, before the accept of the write it replaced at %v; it starts when the node accepts it", delayedAccept, overwriteAccept)
	}

	// Another copy of the overwrite, still inside the duplicate window, does
	// not bring the overwrite back: it is a duplicate, and dropped.
	deliver(delayedNode, overwrite)
	if value, _ := delayedNode.Get("contested-key"); string(value) != "original" {
		t.Errorf("a duplicate copy of the overwrite replaced the last accepted write: the node holds %q, want %q", value, "original")
	}
	if acceptAfterDuplicate, _ := localLifetime(t, delayedNode, "contested-key"); !acceptAfterDuplicate.Equal(delayedAccept) {
		t.Errorf("a duplicate copy of the overwrite moved the lifetime from %v to %v", delayedAccept, acceptAfterDuplicate)
	}

	// The two nodes now disagree, and the contract lets them.
	inOrderValue, _ := inOrderNode.Get("contested-key")
	delayedValue, _ := delayedNode.Get("contested-key")
	if string(inOrderValue) == string(delayedValue) {
		t.Errorf("both nodes hold %q after receiving the two writes in opposite orders; this test no longer shows that delivery order decides", inOrderValue)
	}
}
