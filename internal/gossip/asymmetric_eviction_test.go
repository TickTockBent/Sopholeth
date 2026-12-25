package gossip

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

// #165: a node that evicts a live peer after a transient link fault must
// learn it again, also when it still has RF-1 or more other peers. These
// tests run real Protocol instances over loopback HTTP with the production
// transport, as the #213 liveness tests do. Each node's transport is wrapped
// so that one direction of one link can be failed and sends can be counted.
// Rounds are driven by calling pingPeers and performTopologySync directly,
// which is what the two 30-second tickers do; nothing sleeps for a tick.

// faultyLinkTransport wraps a node's transport. Sends to a blocked peer fail
// at once, like a refused connection, and every attempted send is counted by
// message type.
type faultyLinkTransport struct {
	inner Transport

	mutex      sync.Mutex
	blocked    map[NodeID]bool
	sentByType map[MessageType]int
}

func (transport *faultyLinkTransport) Start(ctx context.Context) error { return nil }
func (transport *faultyLinkTransport) Stop() error                     { return nil }
func (transport *faultyLinkTransport) SetMessageHandler(handler func(*Message) error) {
	transport.inner.SetMessageHandler(handler)
}

func (transport *faultyLinkTransport) Send(ctx context.Context, node *Node, msg *Message) error {
	transport.mutex.Lock()
	transport.sentByType[msg.Type]++
	linkDown := transport.blocked[node.ID]
	transport.mutex.Unlock()
	if linkDown {
		return fmt.Errorf("link to %s is down", node.ID)
	}
	return transport.inner.Send(ctx, node, msg)
}

func (transport *faultyLinkTransport) setBlocked(id NodeID, linkDown bool) {
	transport.mutex.Lock()
	defer transport.mutex.Unlock()
	transport.blocked[id] = linkDown
}

func (transport *faultyLinkTransport) sent(messageType MessageType) int {
	transport.mutex.Lock()
	defer transport.mutex.Unlock()
	return transport.sentByType[messageType]
}

// repairNode is a liveness node whose outbound link can be failed per peer.
type repairNode struct {
	*livenessNode
	link *faultyLinkTransport
}

func (node *repairNode) id() NodeID { return node.protocol.localNode.ID }

// startRepairMesh starts one node per ID (replication factor 3, as in
// startLivenessNode) and adds every node to every other node's peer table,
// as bootstrap does.
func startRepairMesh(t *testing.T, ids ...NodeID) []*repairNode {
	t.Helper()
	nodes := make([]*repairNode, 0, len(ids))
	for _, id := range ids {
		liveness := startLivenessNode(t, id, "", "")
		link := &faultyLinkTransport{
			inner:      liveness.transport,
			blocked:    make(map[NodeID]bool),
			sentByType: make(map[MessageType]int),
		}
		liveness.protocol.SetTransport(link)
		nodes = append(nodes, &repairNode{livenessNode: liveness, link: link})
	}
	for firstIndex, first := range nodes {
		for _, second := range nodes[firstIndex+1:] {
			meet(t, first.livenessNode, second.livenessNode)
		}
	}
	return nodes
}

// settleRepairMesh waits until no node has a queued send. A delivered message can
// queue an answer on the receiver (a PONG, or the SYNC announcements that
// answer a SYNC_REQUEST), so every node is checked twice.
func settleRepairMesh(t *testing.T, nodes []*repairNode) {
	t.Helper()
	for pass := 0; pass < 2; pass++ {
		for _, node := range nodes {
			waitForSendsIdle(t, node.protocol)
		}
	}
}

// repairMeshRound is one 30-second tick on every given node: a health-check
// round, then a topology tick.
func repairMeshRound(t *testing.T, nodes []*repairNode) {
	t.Helper()
	healthCheckPhase(t, nodes)
	topologyPhase(t, nodes)
}

func healthCheckPhase(t *testing.T, nodes []*repairNode) {
	t.Helper()
	for _, node := range nodes {
		node.protocol.pingPeers(context.Background())
	}
	settleRepairMesh(t, nodes)
}

func topologyPhase(t *testing.T, nodes []*repairNode) {
	t.Helper()
	for _, node := range nodes {
		node.protocol.performTopologySync(context.Background())
	}
	settleRepairMesh(t, nodes)
}

func knowsPeer(node *repairNode, id NodeID) bool {
	return peerIDs(node.protocol)[id]
}

// roundsAfterHealing is how long the reproducing test gives the mesh to
// repair itself once the link is back: 30 rounds is 15 minutes of ticks,
// three times the interval between a node's periodic repair requests.
const roundsAfterHealing = 30

// Five nodes with replication factor 3, so every node keeps at least RF-1
// peers after losing one. The link from A to B fails for long enough that A
// and B evict each other, then heals. C, D and E reach both throughout.
//
// The fault is in one direction only, but the eviction is mutual: A's PINGs
// to B fail, and so do A's PONGs to B, so B's health checks of A go
// unanswered. Once both have evicted, neither sends the other anything, so
// no message from the lost peer can serve as a cue to re-learn it.
func TestEvictionAfterTransientLinkFaultHealsInClusterLargerThanRF(t *testing.T) {
	nodes := startRepairMesh(t, "A", "B", "C", "D", "E")
	nodeA, nodeB := nodes[0], nodes[1]

	repairMeshRound(t, nodes)
	for _, node := range nodes {
		if peerCount := len(node.protocol.GetPeers()); peerCount != len(nodes)-1 {
			t.Fatalf("before the fault %s has %d peers, want %d", node.id(), peerCount, len(nodes)-1)
		}
	}

	// While the link stays down a neighbour may name the lost peer again;
	// the next health checks then evict it once more. What the setup needs
	// is that each side did evict the other.
	nodeA.link.setBlocked(nodeB.id(), true)
	evictedByA, evictedByB := false, false
	for round := 0; round < MaxPingFailures+1; round++ {
		healthCheckPhase(t, nodes)
		evictedByA = evictedByA || !knowsPeer(nodeA, nodeB.id())
		evictedByB = evictedByB || !knowsPeer(nodeB, nodeA.id())
		topologyPhase(t, nodes)
	}
	if !evictedByA || !evictedByB {
		t.Fatalf("setup: after %d rounds of a failed link, A evicted B: %v, B evicted A: %v",
			MaxPingFailures+1, evictedByA, evictedByB)
	}
	for _, bystander := range nodes[2:] {
		if !knowsPeer(bystander, nodeA.id()) || !knowsPeer(bystander, nodeB.id()) {
			t.Fatalf("setup: bystander %s lost A or B: %v", bystander.id(), peerIDs(bystander.protocol))
		}
	}

	nodeA.link.setBlocked(nodeB.id(), false)
	for round := 0; round < roundsAfterHealing; round++ {
		repairMeshRound(t, nodes)
	}
	if !knowsPeer(nodeA, nodeB.id()) || !knowsPeer(nodeB, nodeA.id()) {
		t.Fatalf("%d rounds after the link healed A and B have not re-learned each other: A lists %v, B lists %v",
			roundsAfterHealing, peerIDs(nodeA.protocol), peerIDs(nodeB.protocol))
	}
	// The re-learned records must be healthy, not about to be evicted again.
	for round := 0; round < MaxPingFailures+1; round++ {
		repairMeshRound(t, nodes)
	}
	for _, node := range nodes {
		if peerCount := len(node.protocol.GetPeers()); peerCount != len(nodes)-1 {
			t.Fatalf("after the repair %s lists %v, want all %d other nodes", node.id(), peerIDs(node.protocol), len(nodes)-1)
		}
	}
}
