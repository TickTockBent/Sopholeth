package cluster

import (
	"context"
	"fmt"
	"testing"
	"time"

	"sopholeth/internal/gossip"
)

// These tests pin the node's half of the local-lifetime contract (#183).
// The sentences they test against are quoted from docs/core-principles.md
// ("Mandatory local lifetimes", "Bounded history, explicit limits") and
// docs/api.md ("TTL"). internal/storage/local_lifetime_test.go pins, on an
// injected store clock, that a stored entry expires exactly one TTL after
// the store accepted it; the tests here show what each node hands its
// store: the whole TTL, at its own accept time, whatever the writer's clock
// said and whenever the copy arrived.

// localLifetime reads the lifetime node holds for key: when it accepted
// the value and for how long.
func localLifetime(t *testing.T, node *ClusterNode, key string) (acceptedAt time.Time, lifetime time.Duration) {
	t.Helper()
	_, acceptedAt, lifetime, found := node.GetWithMetadata(key)
	if !found {
		t.Fatalf("node %s does not hold %q", node.localNode.ID, key)
	}
	return acceptedAt, lifetime
}

// waitForKey waits until node holds key.
func waitForKey(t *testing.T, node *ClusterNode, key string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, found := node.Get(key); found {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %s never received %q", node.localNode.ID, key)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestReplicaLifetimeStartsAtItsOwnAccept: "Replicas start their lifetimes
// when they accept a value, so expiration is not a shared global deadline."
// (core-principles) and "Each replica starts its own TTL when storing the
// value." (api). The writer's clock is injected an hour slow and an hour
// fast, further than the whole TTL. A replica that measured the lifetime
// from the writer's timestamp would hold the value for no time at all, or
// for an hour too long; it holds it for exactly the TTL from its own clock
// reading at accept.
func TestReplicaLifetimeStartsAtItsOwnAccept(t *testing.T) {
	const lifetime = 10 * time.Minute
	for _, writerClockOffset := range []time.Duration{-time.Hour, time.Hour} {
		t.Run(fmt.Sprintf("writer clock %v off", writerClockOffset), func(t *testing.T) {
			nodeContext, cancel := context.WithCancel(context.Background())
			defer cancel()
			writer := newTestNode(t, "lifetime-writer", "default", 3)
			replica := newTestNode(t, "lifetime-replica", "default", 3)
			defer writer.stop()
			defer replica.stop()
			writer.node.clock = func() time.Time { return time.Now().Add(writerClockOffset) }
			writer.start(t, nodeContext, nil)
			replica.start(t, nodeContext, []string{writer.addr()})
			waitForPeers(t, writer, 1, 3*time.Second)
			waitForPeers(t, replica, 1, 3*time.Second)

			earliestAccept := time.Now()
			// Quorum is 2 of 2, so a nil error means the replica stored the
			// value and acknowledged it.
			if err := writer.node.Put(nodeContext, "skewed", []byte("value"), lifetime); err != nil {
				t.Fatalf("Put: %v", err)
			}
			latestAccept := time.Now()

			replicaAcceptedAt, replicaLifetime := localLifetime(t, replica.node, "skewed")
			if replicaLifetime != lifetime {
				t.Errorf("replica holds the value for %v, want the whole TTL %v: its lifetime does not start at the writer's timestamp", replicaLifetime, lifetime)
			}
			if replicaAcceptedAt.Before(earliestAccept) || replicaAcceptedAt.After(latestAccept) {
				t.Errorf("replica's lifetime starts at %v, want its own accept time between %v and %v (the writer stamped the message %v)",
					replicaAcceptedAt, earliestAccept, latestAccept, earliestAccept.Add(writerClockOffset))
			}
		})
	}
}

// handDeliveredPut is a PUT as a peer would send it, for tests that decide
// themselves which node receives which copy and when.
func handDeliveredPut(messageID, key, value string, lifetime time.Duration, stampedAt time.Time) *gossip.Message {
	return &gossip.Message{
		Type:      gossip.MessageTypePut,
		From:      "hand-delivering-peer",
		Key:       key,
		Data:      []byte(value),
		TTL:       int(lifetime / time.Second),
		Timestamp: stampedAt,
		MessageID: messageID,
	}
}

// TestLifetimesAndOverwritesAreLocalToEachNode: "Replicas start their
// lifetimes when they accept a value, so expiration is not a shared global
// deadline." and "An overwrite is a new write with a fresh local lifetime."
// Two nodes receive the same writes at different moments. Each one's
// lifetime runs from its own accept, so the two deadlines differ, and an
// overwrite that reaches one node moves that node's deadline and leaves the
// other's alone until the copy reaches it too.
func TestLifetimesAndOverwritesAreLocalToEachNode(t *testing.T) {
	const lifetime = 10 * time.Minute
	// Far enough apart that the two accepts cannot share a clock reading.
	const betweenDeliveries = 5 * time.Millisecond
	earlyNode := NewClusterNode("early-node", "127.0.0.1", 0, 0, 1, 0, time.Second, "", "default")
	lateNode := NewClusterNode("late-node", "127.0.0.1", 0, 0, 1, 0, time.Second, "", "default")
	defer earlyNode.Stop()
	defer lateNode.Stop()

	deliver := func(node *ClusterNode, message *gossip.Message) {
		t.Helper()
		// Each node gets its own copy, as each would off the wire.
		copied := *message
		if err := node.HandleGossipMessage(&copied); err != nil {
			t.Fatalf("deliver %s to %s: %v", message.MessageID, node.localNode.ID, err)
		}
	}

	stampedAt := time.Now()
	firstWrite := handDeliveredPut("first-write", "shared-key", "first", lifetime, stampedAt)
	deliver(earlyNode, firstWrite)
	time.Sleep(betweenDeliveries)
	deliver(lateNode, firstWrite)

	earlyFirstAccept, earlyFirstLifetime := localLifetime(t, earlyNode, "shared-key")
	lateFirstAccept, lateFirstLifetime := localLifetime(t, lateNode, "shared-key")
	if earlyFirstLifetime != lifetime || lateFirstLifetime != lifetime {
		t.Fatalf("lifetimes are %v and %v, want the whole TTL %v on each node", earlyFirstLifetime, lateFirstLifetime, lifetime)
	}
	if deliveryGap := lateFirstAccept.Sub(earlyFirstAccept); deliveryGap < betweenDeliveries {
		t.Fatalf("the node that received the copy %v later starts its lifetime %v after the other; each node's deadline must follow its own accept",
			betweenDeliveries, deliveryGap)
	}

	// The overwrite reaches the early node only.
	time.Sleep(betweenDeliveries)
	overwrite := handDeliveredPut("overwrite", "shared-key", "second", lifetime, stampedAt)
	deliver(earlyNode, overwrite)

	earlyOverwriteAccept, _ := localLifetime(t, earlyNode, "shared-key")
	if !earlyOverwriteAccept.After(earlyFirstAccept) {
		t.Fatalf("overwrite left the receiving node's lifetime starting at %v; want a fresh one, later than %v", earlyOverwriteAccept, earlyFirstAccept)
	}
	if lateAcceptAfterOverwrite, _ := localLifetime(t, lateNode, "shared-key"); !lateAcceptAfterOverwrite.Equal(lateFirstAccept) {
		t.Fatalf("an overwrite the late node never received moved its lifetime from %v to %v", lateFirstAccept, lateAcceptAfterOverwrite)
	}
	if value, _ := lateNode.Get("shared-key"); string(value) != "first" {
		t.Fatalf("late node holds %q before the overwrite reaches it, want %q", value, "first")
	}

	// When the overwrite does reach the late node, that node starts its own
	// fresh lifetime then.
	time.Sleep(betweenDeliveries)
	deliver(lateNode, overwrite)
	lateOverwriteAccept, lateOverwriteLifetime := localLifetime(t, lateNode, "shared-key")
	if lateOverwriteLifetime != lifetime || lateOverwriteAccept.Sub(earlyOverwriteAccept) < betweenDeliveries {
		t.Fatalf("late node's overwrite lifetime is %v from %v; want %v starting at its own accept, at least %v after the early node's %v",
			lateOverwriteLifetime, lateOverwriteAccept, lifetime, betweenDeliveries, earlyOverwriteAccept)
	}

	// A second copy of a write a node already handled is not a new write and
	// does not restart the lifetime.
	deliver(lateNode, overwrite)
	if acceptAfterDuplicate, _ := localLifetime(t, lateNode, "shared-key"); !acceptAfterDuplicate.Equal(lateOverwriteAccept) {
		t.Fatalf("a duplicate copy moved the lifetime from %v to %v", lateOverwriteAccept, acceptAfterDuplicate)
	}
}

// TestLateJoinerReceivesNewWritesOnly: "Nodes do not retain payload history
// to reconcile every missed write. Partitions can leave different live
// values at different nodes, and healing connectivity does not backfill
// missed payloads." A node that joins after a write is not sent it, by
// bootstrap, by the topology sync that follows, or by a later write; it
// does receive writes made after it joined.
func TestLateJoinerReceivesNewWritesOnly(t *testing.T) {
	nodeContext, cancel := context.WithCancel(context.Background())
	defer cancel()
	writer := newTestNode(t, "backfill-writer", "default", 3)
	earlyPeer := newTestNode(t, "backfill-early-peer", "default", 3)
	lateJoiner := newTestNode(t, "backfill-late-joiner", "default", 3)
	defer writer.stop()
	defer earlyPeer.stop()
	defer lateJoiner.stop()

	writer.start(t, nodeContext, nil)
	earlyPeer.start(t, nodeContext, []string{writer.addr()})
	waitForPeers(t, writer, 1, 3*time.Second)
	waitForPeers(t, earlyPeer, 1, 3*time.Second)

	if err := writer.node.Put(nodeContext, "written-before-join", []byte("earlier"), 10*time.Minute); err != nil {
		t.Fatalf("Put before the join: %v", err)
	}
	waitForKey(t, earlyPeer.node, "written-before-join")

	lateJoiner.start(t, nodeContext, []string{writer.addr()})
	waitForPeers(t, writer, 2, 3*time.Second)
	waitForPeers(t, earlyPeer, 2, 3*time.Second)
	waitForPeers(t, lateJoiner, 2, 3*time.Second)

	// A write after the join reaches the joiner. Waiting for it also gives
	// any backfill of the earlier write time to arrive: the joiner has by
	// now exchanged bootstrap, sync and replication traffic with both peers.
	if err := writer.node.Put(nodeContext, "written-after-join", []byte("later"), 10*time.Minute); err != nil {
		t.Fatalf("Put after the join: %v", err)
	}
	waitForKey(t, lateJoiner.node, "written-after-join")
	waitForKey(t, earlyPeer.node, "written-after-join")
	time.Sleep(300 * time.Millisecond)

	if value, found := lateJoiner.node.Get("written-before-join"); found {
		t.Fatalf("the late joiner holds %q, a value written before it joined: something backfilled it", value)
	}
	if listed := lateJoiner.node.ScanPage("", "", 0); len(listed) != 1 || listed[0] != "written-after-join" {
		t.Fatalf("the late joiner lists %v, want only the write made after it joined", listed)
	}
	// The earlier value is still live where it was accepted, so its absence
	// on the joiner is not expiry.
	if _, found := writer.node.Get("written-before-join"); !found {
		t.Fatal("the writer lost the earlier value")
	}
	if _, found := earlyPeer.node.Get("written-before-join"); !found {
		t.Fatal("the early peer lost the earlier value")
	}
}
