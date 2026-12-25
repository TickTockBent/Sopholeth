package gossip

import (
	"context"
	"testing"
)

// #165: tests of the periodic topology repair request, its cost, and what
// it does with peers that are really gone. The mesh helpers are in
// asymmetric_eviction_test.go.

// setTicksUntilRepair sets how many topology ticks pass before the node's
// next repair request; 1 means the next tick.
func setTicksUntilRepair(protocol *Protocol, ticks int) {
	protocol.peersMutex.Lock()
	defer protocol.peersMutex.Unlock()
	protocol.ticksUntilTopologyRepair = ticks
}

func sentOfType(transport *mockTransport, messageType MessageType) []*sentMessage {
	var matching []*sentMessage
	for _, sent := range transport.getSentMessages() {
		if sent.Msg.Type == messageType {
			matching = append(matching, sent)
		}
	}
	return matching
}

func addTestPeers(protocol *Protocol, ids ...NodeID) {
	for _, id := range ids {
		protocol.addPeer(&Node{ID: id, Address: string(id), Port: 9090, HTTPPort: 8080, Enclave: "default"})
	}
}

// A node with enough peers sends one SYNC_REQUEST to one peer per interval,
// whatever its first delay was, and nothing on the other ticks.
func TestFullyPeeredNodeRequestsOnePeerListPerInterval(t *testing.T) {
	for run := 0; run < 20; run++ {
		protocol, transport := newTestProtocol()
		addTestPeers(protocol, "peer-a", "peer-b", "peer-c", "peer-d")

		for interval := 1; interval <= 3; interval++ {
			for tick := 0; tick < topologyRepairIntervalTicks; tick++ {
				protocol.performTopologySync(context.Background())
			}
			if requests := len(sentOfType(transport, MessageTypeSyncRequest)); requests != interval {
				t.Fatalf("run %d: %d SYNC_REQUESTs after %d intervals, want %d", run, requests, interval, interval)
			}
		}
		if total := len(transport.getSentMessages()); total != 3 {
			t.Fatalf("run %d: node sent %d messages in three intervals, want only the 3 requests", run, total)
		}
		for _, request := range sentOfType(transport, MessageTypeSyncRequest) {
			if request.Msg.NodeInfo == nil || request.Msg.NodeInfo.ID != "local" || request.Msg.From != "local" {
				t.Fatalf("run %d: request does not introduce the local node: %+v", run, request.Msg)
			}
		}
	}
}

// A repair request that cannot be sent is tried again on the next tick
// rather than a whole interval later.
func TestFailedRepairRequestIsRetriedNextTick(t *testing.T) {
	protocol, transport := newTestProtocol()
	addTestPeers(protocol, "peer-a", "peer-b")
	transport.setFail("peer-a", true)
	transport.setFail("peer-b", true)
	setTicksUntilRepair(protocol, 1)

	protocol.performTopologySync(context.Background())
	protocol.performTopologySync(context.Background())
	if requests := len(sentOfType(transport, MessageTypeSyncRequest)); requests != 2 {
		t.Fatalf("%d SYNC_REQUESTs in two ticks with every send failing, want 2", requests)
	}

	transport.setFail("peer-a", false)
	transport.setFail("peer-b", false)
	protocol.performTopologySync(context.Background())
	protocol.performTopologySync(context.Background())
	if requests := len(sentOfType(transport, MessageTypeSyncRequest)); requests != 3 {
		t.Fatalf("%d SYNC_REQUESTs after a delivered request, want 3: the tick after a delivered request sends none", requests)
	}
}

// A PING from a sender this node does not list makes the next tick ask for a
// peer list. It adds no peer, gets no PONG, and any number of such PINGs
// causes one request.
func TestPingFromUnlistedSenderRequestsPeerListOnNextTick(t *testing.T) {
	protocol, transport := newTestProtocol()
	addTestPeers(protocol, "peer-a", "peer-b")
	setTicksUntilRepair(protocol, topologyRepairIntervalTicks)

	for _, sender := range []NodeID{"stranger-1", "stranger-2", "stranger-1", "stranger-3"} {
		ping := &Message{Type: MessageTypePing, From: sender, To: "local", MessageID: NewMessageID()}
		if err := protocol.HandleMessage(ping); err != nil {
			t.Fatalf("PING from %s: %v", sender, err)
		}
	}
	waitForSendsIdle(t, protocol)
	if sent := transport.getSentMessages(); len(sent) != 0 {
		t.Fatalf("PINGs from unlisted senders caused %d sends before the tick, first %+v", len(sent), sent[0].Msg)
	}
	expectPeers(t, protocol, "after PINGs from unlisted senders", "peer-a", "peer-b")

	protocol.performTopologySync(context.Background())
	protocol.performTopologySync(context.Background())
	requests := sentOfType(transport, MessageTypeSyncRequest)
	if len(requests) != 1 {
		t.Fatalf("%d SYNC_REQUESTs in the two ticks after four PINGs from unlisted senders, want 1", len(requests))
	}
	if requests[0].To != "peer-a" && requests[0].To != "peer-b" {
		t.Fatalf("request went to %s, want a listed peer", requests[0].To)
	}

	// A PING from a listed peer is answered and causes no request.
	setTicksUntilRepair(protocol, topologyRepairIntervalTicks)
	if err := protocol.HandleMessage(&Message{Type: MessageTypePing, From: "peer-a", To: "local", MessageID: NewMessageID()}); err != nil {
		t.Fatal(err)
	}
	waitForSendsIdle(t, protocol)
	protocol.performTopologySync(context.Background())
	if requests := len(sentOfType(transport, MessageTypeSyncRequest)); requests != 1 {
		t.Fatalf("a PING from a listed peer caused a request: %d SYNC_REQUESTs, want 1", requests)
	}
}

// The answer to a SYNC_REQUEST leaves out a peer whose last health check
// failed, and names it again once a health check passes.
func TestPeerListAnswerOmitsPeerWithFailedHealthCheck(t *testing.T) {
	protocol, transport := newTestProtocol()
	addTestPeers(protocol, "requester", "healthy", "failing")
	transport.setFail("failing", true)
	protocol.pingPeers(context.Background())
	if failures := protocol.PeerFailureCount("failing"); failures != 1 {
		t.Fatalf("setup: failing peer has %d failures, want 1", failures)
	}

	announcedTo := func() map[NodeID]int {
		t.Helper()
		before := len(sentOfType(transport, MessageTypeSync))
		protocol.respondWithPeerList("requester")
		waitForSendsIdle(t, protocol)
		announced := make(map[NodeID]int)
		for _, sent := range sentOfType(transport, MessageTypeSync)[before:] {
			announced[sent.Msg.NodeInfo.ID]++
		}
		return announced
	}

	announced := announcedTo()
	if len(announced) != 2 || announced["healthy"] != 1 || announced["local"] != 1 {
		t.Fatalf("answer named %v, want healthy and local once each and not the failing peer", announced)
	}

	transport.setFail("failing", false)
	protocol.pingPeers(context.Background())
	announced = announcedTo()
	if len(announced) != 3 || announced["failing"] != 1 {
		t.Fatalf("answer after a passed health check named %v, want the recovered peer as well", announced)
	}
}

// Two live nodes that evicted each other are on different phases of the
// repair interval: A asks on the next tick, B half an interval later. A
// re-learns B first and pings it. B does not list A, so that PING gets no
// PONG; without the request it triggers on B, A would evict B again before
// B's own timer came round, and B would then re-learn A and lose it the
// same way. With it both list each other after two rounds and stay.
func TestRelearnedPeerIsNotLostWhenRepairTimersAreOutOfPhase(t *testing.T) {
	nodes := startRepairMesh(t, "A", "B", "C", "D", "E")
	nodeA, nodeB := nodes[0], nodes[1]
	repairMeshRound(t, nodes)
	nodeA.protocol.removePeer(nodeB.id())
	nodeB.protocol.removePeer(nodeA.id())
	for _, node := range nodes {
		setTicksUntilRepair(node.protocol, topologyRepairIntervalTicks)
	}
	setTicksUntilRepair(nodeA.protocol, 1)
	setTicksUntilRepair(nodeB.protocol, topologyRepairIntervalTicks/2+1)

	repairMeshRound(t, nodes) // A asks and re-learns B
	repairMeshRound(t, nodes) // A pings B; B asks and re-learns A
	if !knowsPeer(nodeA, nodeB.id()) || !knowsPeer(nodeB, nodeA.id()) {
		t.Fatalf("two rounds after A's repair request: A lists %v, B lists %v, want each to list the other",
			peerIDs(nodeA.protocol), peerIDs(nodeB.protocol))
	}
	for round := 0; round < 2*topologyRepairIntervalTicks; round++ {
		repairMeshRound(t, nodes)
		if !knowsPeer(nodeA, nodeB.id()) || !knowsPeer(nodeB, nodeA.id()) {
			t.Fatalf("round %d after the repair: A lists %v, B lists %v, want each to keep the other",
				round+1, peerIDs(nodeA.protocol), peerIDs(nodeB.protocol))
		}
	}
}

// ghostWatch counts how often an ID enters a live node's peer table.
type ghostWatch struct {
	ghostID NodeID
	listed  map[NodeID]bool
	readds  int
}

func newGhostWatch(ghostID NodeID, nodes []*repairNode) *ghostWatch {
	watch := &ghostWatch{ghostID: ghostID, listed: make(map[NodeID]bool)}
	for _, node := range nodes {
		watch.listed[node.id()] = knowsPeer(node, ghostID)
	}
	return watch
}

func (watch *ghostWatch) observe(nodes []*repairNode) {
	for _, node := range nodes {
		listedNow := knowsPeer(node, watch.ghostID)
		if listedNow && !watch.listed[node.id()] {
			watch.readds++
		}
		watch.listed[node.id()] = listedNow
	}
}

func (watch *ghostWatch) holders() int {
	count := 0
	for _, listed := range watch.listed {
		if listed {
			count++
		}
	}
	return count
}

// staggeredRound runs one tick on each node in turn, health check then
// topology tick, so that later nodes still hold what earlier nodes have just
// evicted. Every node asks for a peer list on every tick, which is ten times
// the production rate and the worst case for bringing a dead peer back.
func staggeredRound(t *testing.T, nodes []*repairNode, watch *ghostWatch) {
	t.Helper()
	for _, node := range nodes {
		node.protocol.pingPeers(context.Background())
		settleRepairMesh(t, nodes)
		watch.observe(nodes)
		setTicksUntilRepair(node.protocol, 1)
		node.protocol.performTopologySync(context.Background())
		settleRepairMesh(t, nodes)
		watch.observe(nodes)
	}
}

// A peer that is really gone is evicted by every node after MaxPingFailures
// rounds and is not learned again, even with every node asking a neighbour
// for its peer list on every tick. A neighbour that has not evicted the dead
// peer yet has already counted a failed health check for it, so it does not
// name it.
func TestDeadPeerIsNotRelearnedThroughRepairRequests(t *testing.T) {
	nodes := startRepairMesh(t, "A", "B", "C", "D", "gone")
	live, gone := nodes[:4], nodes[4]
	repairMeshRound(t, nodes)

	gone.stop()
	for _, node := range live {
		node.dropIdleConnections()
	}
	watch := newGhostWatch(gone.id(), live)

	for round := 0; round < MaxPingFailures; round++ {
		staggeredRound(t, live, watch)
	}
	if holders := watch.holders(); holders != 0 {
		t.Fatalf("%d of %d nodes still list the dead peer after %d rounds", holders, len(live), MaxPingFailures)
	}
	const laterRounds = 3 * topologyRepairIntervalTicks
	for round := 0; round < laterRounds; round++ {
		staggeredRound(t, live, watch)
	}
	if watch.readds != 0 || watch.holders() != 0 {
		t.Fatalf("the dead peer was re-learned %d times and %d nodes list it %d rounds after its eviction, want 0 and 0",
			watch.readds, watch.holders(), laterRounds)
	}
	for _, node := range live {
		if peerCount := len(node.protocol.GetPeers()); peerCount != len(live)-1 {
			t.Fatalf("%s lists %v, want the %d other live nodes", node.id(), peerIDs(node.protocol), len(live)-1)
		}
	}
}

// Twelve nodes, all healthy, over one repair interval. Each node sends one
// SYNC_REQUEST and gets one SYNC per other node back; health checks are
// unchanged, and no answer causes a further request.
func TestRepairRequestsDoNotMultiplyMessages(t *testing.T) {
	const nodeCount = 12
	ids := make([]NodeID, nodeCount)
	for index := range ids {
		ids[index] = NodeID("node-" + string(rune('a'+index)))
	}
	nodes := startRepairMesh(t, ids...)

	total := func(messageType MessageType) int {
		sum := 0
		for _, node := range nodes {
			sum += node.link.sent(messageType)
		}
		return sum
	}

	busiestTickRepairMessages := 0
	for tick := 0; tick < topologyRepairIntervalTicks; tick++ {
		repairBefore := total(MessageTypeSyncRequest) + total(MessageTypeSync)
		repairMeshRound(t, nodes)
		repairInTick := total(MessageTypeSyncRequest) + total(MessageTypeSync) - repairBefore
		if repairInTick > busiestTickRepairMessages {
			busiestTickRepairMessages = repairInTick
		}
	}

	pings, pongs := total(MessageTypePing), total(MessageTypePong)
	requests, announcements := total(MessageTypeSyncRequest), total(MessageTypeSync)
	healthPerTick := (pings + pongs) / topologyRepairIntervalTicks
	t.Logf("%d nodes, %d ticks: %d PING + %d PONG (%d per tick), %d SYNC_REQUEST + %d SYNC (%.1f per tick on average, %d in the busiest tick)",
		nodeCount, topologyRepairIntervalTicks, pings, pongs, healthPerTick, requests, announcements,
		float64(requests+announcements)/topologyRepairIntervalTicks, busiestTickRepairMessages)

	wantPerType := nodeCount * (nodeCount - 1) * topologyRepairIntervalTicks
	if pings != wantPerType || pongs != wantPerType {
		t.Fatalf("health checks sent %d PINGs and %d PONGs, want %d each", pings, pongs, wantPerType)
	}
	for _, node := range nodes {
		if sent := node.link.sent(MessageTypeSyncRequest); sent != 1 {
			t.Fatalf("%s sent %d SYNC_REQUESTs in one interval, want 1", node.id(), sent)
		}
	}
	if want := nodeCount * (nodeCount - 1); announcements != want {
		t.Fatalf("%d SYNC announcements answered %d requests, want %d", announcements, requests, want)
	}
	for _, node := range nodes {
		if peerCount := len(node.protocol.GetPeers()); peerCount != nodeCount-1 {
			t.Fatalf("%s lists %d peers, want %d", node.id(), peerCount, nodeCount-1)
		}
	}
}
