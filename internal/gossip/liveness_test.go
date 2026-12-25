package gossip

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
)

// #213: liveness proves which ID answers at an address. These tests run
// nodes over real loopback HTTP with the production transport and wire
// format, so a PING reaches whatever process is listening at the peer's
// address, as in a deployment.

// livenessNode is one gossip node listening on a loopback port.
type livenessNode struct {
	protocol  *Protocol
	transport *HTTPTransport
	server    *http.Server
	listener  net.Listener
	address   string // host:port the server listens on
}

// startLivenessNode starts a node with the given ID on listenAddr ("" picks
// a free port). advertised is the host:port it tells peers; "" advertises the
// listen address.
func startLivenessNode(t *testing.T, id NodeID, listenAddr, advertised string) *livenessNode {
	t.Helper()
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		t.Fatalf("listen %s: %v", listenAddr, err)
	}
	address := listener.Addr().String()
	if advertised == "" {
		advertised = address
	}
	protocol := NewProtocol(nodeAt(t, id, advertised), 3, "")
	transport := NewHTTPTransport(protocol.localNode, "")
	protocol.SetTransport(transport)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/gossip/message", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var wire SimpleMessage
		if err := json.Unmarshal(body, &wire); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := protocol.HandleMessage(wire.ToMessage()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	server := &http.Server{Handler: mux}
	go server.Serve(listener)
	node := &livenessNode{protocol: protocol, transport: transport, server: server, listener: listener, address: address}
	t.Cleanup(node.stop)
	return node
}

// stop frees the port at once. Server.Close alone leaves the listener open
// when Serve has not started yet.
func (node *livenessNode) stop() {
	node.server.Close()
	node.listener.Close()
}

// dropIdleConnections closes the keep-alive connections the node's transport
// holds to its peers. Call it after stopping a peer the node has already
// exchanged messages with. The node's HTTP client learns that a pooled
// connection died only when a background reader gets to run; until then the
// next POST to that address can be written to the dead connection, and a POST
// is not retried, so that send fails (CLO-778). A PING lost that way is an
// ordinary ping failure, which is not what these tests are about.
func (node *livenessNode) dropIdleConnections() {
	node.transport.client.CloseIdleConnections()
}

// nodeAt builds a Node record for id advertising hostPort.
func nodeAt(t *testing.T, id NodeID, hostPort string) *Node {
	t.Helper()
	host, portText, err := net.SplitHostPort(hostPort)
	if err != nil {
		t.Fatalf("split %s: %v", hostPort, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("port %s: %v", portText, err)
	}
	return &Node{ID: id, Address: host, Port: port, HTTPPort: port, Enclave: "default"}
}

// pingRound runs one health-check round on pinger, then waits until every
// given node has finished its queued sends. PONGs are queued on the
// answering node's dispatcher (CLO-718), so a round is only settled once
// they have been delivered.
func pingRound(t *testing.T, pinger *livenessNode, others ...*livenessNode) {
	t.Helper()
	pinger.protocol.pingPeers(context.Background())
	for _, node := range append([]*livenessNode{pinger}, others...) {
		waitForSendsIdle(t, node.protocol)
	}
}

// meet adds each node to the other's peer table, as bootstrap does.
func meet(t *testing.T, first, second *livenessNode) {
	t.Helper()
	if !first.protocol.addPeer(second.protocol.localNode) || !second.protocol.addPeer(first.protocol.localNode) {
		t.Fatalf("%s and %s could not add each other", first.protocol.localNode.ID, second.protocol.localNode.ID)
	}
}

func peerIDs(p *Protocol) map[NodeID]bool {
	ids := make(map[NodeID]bool)
	for _, peer := range p.GetPeers() {
		ids[peer.ID] = true
	}
	return ids
}

func expectPeers(t *testing.T, p *Protocol, when string, want ...NodeID) {
	t.Helper()
	got := peerIDs(p)
	if len(got) != len(want) {
		t.Fatalf("%s: %s has peers %v, want %v", when, p.localNode.ID, got, want)
	}
	for _, id := range want {
		if !got[id] {
			t.Fatalf("%s: %s has peers %v, want %v", when, p.localNode.ID, got, want)
		}
	}
}

// The reproduced ghost: A and C-1 joined, then C restarted on the same port
// as C-2 and joined again. Before #213 A kept both and every ping to C-1
// succeeded, because C-2 answered it. Now C-2 rejects the PING addressed to
// C-1, and its own matched PONG retires C-1 in the same round.
func TestRestartUnderNewIDRetiresGhost(t *testing.T) {
	nodeA := startLivenessNode(t, "A", "", "")
	firstC := startLivenessNode(t, "C-1", "", "")
	meet(t, nodeA, firstC)
	pingRound(t, nodeA, firstC)
	if failures := nodeA.protocol.PeerFailureCount("C-1"); failures != 0 {
		t.Fatalf("live C-1 has %d failures", failures)
	}

	firstC.stop()
	// A still pools the connection its first PING to C-1 used. Without this,
	// A's PING to C-2 may be written to it and fail, and the round would not
	// be the clean round the assertions below are about.
	nodeA.dropIdleConnections()
	secondC := startLivenessNode(t, "C-2", firstC.address, "")
	meet(t, nodeA, secondC)
	expectPeers(t, nodeA.protocol, "after C rejoined", "C-1", "C-2")

	pingRound(t, nodeA, secondC)
	expectPeers(t, nodeA.protocol, "one round after C rejoined", "C-2")
	if failures := nodeA.protocol.PeerFailureCount("C-2"); failures != 0 {
		t.Fatalf("C-2 has %d failures", failures)
	}

	// Further rounds keep C-2 healthy.
	for round := 0; round < MaxPingFailures+1; round++ {
		pingRound(t, nodeA, secondC)
	}
	expectPeers(t, nodeA.protocol, "after more rounds", "C-2")
}

// A ghost is also cleared without retirement: if the new process is not
// known to A at all, C-1's PINGs are rejected at its old address, so C-1 is
// evicted after MaxPingFailures rounds instead of looking alive forever.
func TestGhostIsEvictedWhenNewIDIsUnknown(t *testing.T) {
	nodeA := startLivenessNode(t, "A", "", "")
	firstC := startLivenessNode(t, "C-1", "", "")
	meet(t, nodeA, firstC)

	// A has sent C-1 nothing yet, so it holds no connection to drop.
	firstC.stop()
	startLivenessNode(t, "C-2", firstC.address, "")

	for round := 1; round < MaxPingFailures; round++ {
		pingRound(t, nodeA)
		if failures := nodeA.protocol.PeerFailureCount("C-1"); failures != round {
			t.Fatalf("round %d: C-1 has %d failures, want %d", round, failures, round)
		}
	}
	pingRound(t, nodeA)
	expectPeers(t, nodeA.protocol, "after MaxPingFailures rounds")
}

// A node that advertises the wrong address. Pointing at the pinger itself
// (the localhost default on a shared host), the PING lands on A, which
// rejects a PING addressed to M, so M is evicted. Before #213 A answered
// itself with 200 and M looked alive while never receiving replicas.
//
// A record that spells A's own advertised origin is not stored at all (#211).
// One that reaches A under another spelling of its address is stored and
// evicted as before.
func TestWrongAdvertisedAddressPointingAtPinger(t *testing.T) {
	nodeA := startLivenessNode(t, "A", "", "")
	nodeM := startLivenessNode(t, "M", "", "") // listens elsewhere
	if _, err := nodeA.protocol.admitPeer(nodeAt(t, "M", nodeA.address), peerSourceReferral); !errors.Is(err, ErrMalformedPeerRecord) {
		t.Fatalf("record at A's own advertised origin: err = %v, want ErrMalformedPeerRecord", err)
	}
	expectPeers(t, nodeA.protocol, "after a record at A's own origin")

	_, listenPort, err := net.SplitHostPort(nodeA.address)
	if err != nil {
		t.Fatalf("split %s: %v", nodeA.address, err)
	}
	misadvertised := nodeAt(t, "M", net.JoinHostPort("localhost", listenPort))
	if !nodeA.protocol.addPeer(misadvertised) || !nodeM.protocol.addPeer(nodeA.protocol.localNode) {
		t.Fatal("setup: could not add peers")
	}

	for round := 0; round < MaxPingFailures; round++ {
		pingRound(t, nodeA, nodeM)
	}
	expectPeers(t, nodeA.protocol, "after MaxPingFailures rounds")
}

// Pointing at another live peer B, M's record is retired as soon as B
// answers its own matched PONG at that address.
func TestWrongAdvertisedAddressPointingAtAnotherPeer(t *testing.T) {
	nodeA := startLivenessNode(t, "A", "", "")
	nodeB := startLivenessNode(t, "B", "", "")
	meet(t, nodeA, nodeB)
	if !nodeA.protocol.addPeer(nodeAt(t, "M", nodeB.address)) {
		t.Fatal("setup: could not add M")
	}

	pingRound(t, nodeA, nodeB)
	expectPeers(t, nodeA.protocol, "one round", "B")
}

// Two IDs claim one address and neither is the process there. Both are
// rejected at that address, neither proves itself, and both are evicted. A
// live peer elsewhere is untouched.
func TestTwoIDsClaimingOneAddressNeitherAnswering(t *testing.T) {
	nodeA := startLivenessNode(t, "A", "", "")
	nodeB := startLivenessNode(t, "B", "", "")
	occupant := startLivenessNode(t, "occupant", "", "")
	meet(t, nodeA, nodeB)
	for _, id := range []NodeID{"X", "Y"} {
		if !nodeA.protocol.addPeer(nodeAt(t, id, occupant.address)) {
			t.Fatalf("setup: could not add %s", id)
		}
	}

	for round := 0; round < MaxPingFailures; round++ {
		pingRound(t, nodeA, nodeB, occupant)
	}
	expectPeers(t, nodeA.protocol, "after MaxPingFailures rounds", "B")
}

// Retirement needs a matched PONG. A forged PONG that names a probe it never
// received, or one sent while no probe is outstanding, cannot retire the
// other ID at the address, and does not clear failures.
func TestRetirementRequiresMatchedPong(t *testing.T) {
	p, mt := newTestProtocol()
	p.addPeer(&Node{ID: "old", Address: "shared", Port: 9090, HTTPPort: 8080, Enclave: "default"})
	p.addPeer(&Node{ID: "new", Address: "shared", Port: 9090, HTTPPort: 8080, Enclave: "default"})
	p.addPeer(&Node{ID: "elsewhere", Address: "other", Port: 9090, HTTPPort: 8080, Enclave: "default"})

	forged := &Message{Type: MessageTypePong, From: "new", To: "local", InReplyTo: "guess"}
	if err := p.HandleMessage(forged); !errors.Is(err, ErrUnmatchedPong) {
		t.Fatalf("PONG with no outstanding probe: error %v, want ErrUnmatchedPong", err)
	}

	mt.setSilent("new", true)
	mt.setSilent("old", true)
	p.pingPeers(context.Background())
	if err := p.HandleMessage(forged); !errors.Is(err, ErrUnmatchedPong) {
		t.Fatalf("PONG naming the wrong probe: error %v, want ErrUnmatchedPong", err)
	}
	expectPeers(t, p, "after forged PONGs", "old", "new", "elsewhere")

	matched := &Message{Type: MessageTypePong, From: "new", To: "local", InReplyTo: lastPingTo(t, mt, "new").MessageID}
	if err := p.HandleMessage(matched); err != nil {
		t.Fatalf("matched PONG: %v", err)
	}
	expectPeers(t, p, "after matched PONG", "new", "elsewhere")
}

// A message whose To names another node is rejected, whatever its type.
func TestMessageAddressedElsewhereIsRejected(t *testing.T) {
	p, mt := newTestProtocol()
	p.addPeer(&Node{ID: "peer", Address: "peer", Port: 9090, HTTPPort: 8080, Enclave: "default"})
	var delivered []MessageType
	p.SetMessageHandler(func(msg *Message) error {
		delivered = append(delivered, msg.Type)
		return nil
	})

	for _, messageType := range []MessageType{MessageTypePing, MessageTypePong, MessageTypeSync, MessageTypeSyncRequest, MessageTypePut, MessageTypeAck} {
		msg := &Message{Type: messageType, From: "peer", To: "someone-else", MessageID: NewMessageID(),
			NodeInfo: &Node{ID: "peer", Address: "peer", Port: 9090, HTTPPort: 8080, Enclave: "default"}}
		if err := p.HandleMessage(msg); !errors.Is(err, ErrWrongRecipient) {
			t.Errorf("%s addressed elsewhere: error %v, want ErrWrongRecipient", messageType, err)
		}
	}
	waitForSendsIdle(t, p)
	if sent := mt.getSentMessages(); len(sent) != 0 {
		t.Fatalf("a misaddressed message caused a send: %+v", sent[0].Msg)
	}
	if len(delivered) != 0 {
		t.Fatalf("misaddressed messages reached the application handler: %v", delivered)
	}

	// A PING addressed to this node, or to no one, is answered.
	for _, to := range []NodeID{"local", ""} {
		if err := p.HandleMessage(&Message{Type: MessageTypePing, From: "peer", To: to, MessageID: "probe"}); err != nil {
			t.Fatalf("PING To=%q: %v", to, err)
		}
	}
	waitForSendsIdle(t, p)
	if sent := mt.getSentMessages(); len(sent) != 2 {
		t.Fatalf("answered %d PINGs, want 2", len(sent))
	}
	for _, sent := range mt.getSentMessages() {
		if sent.Msg.Type != MessageTypePong || sent.Msg.InReplyTo != "probe" || sent.Msg.To != "peer" {
			t.Fatalf("PING answer %+v, want a PONG to peer in reply to probe", sent.Msg)
		}
	}
}

// A PONG that arrives after the next round started answers an older probe,
// so it does not count. A PONG for the current probe arriving between rounds
// (asynchronously, after Send returned) does.
func TestAsynchronousPongIsCountedOnlyForCurrentProbe(t *testing.T) {
	p, mt := newTestProtocol()
	p.addPeer(&Node{ID: "slow", Address: "slow", Port: 9090, HTTPPort: 8080, Enclave: "default"})
	mt.setSilent("slow", true)

	p.pingPeers(context.Background())
	firstProbe := lastPingTo(t, mt, "slow").MessageID
	p.pingPeers(context.Background())
	if failures := p.PeerFailureCount("slow"); failures != 1 {
		t.Fatalf("failures = %d, want 1", failures)
	}
	late := &Message{Type: MessageTypePong, From: "slow", To: "local", InReplyTo: firstProbe}
	if err := p.HandleMessage(late); !errors.Is(err, ErrUnmatchedPong) {
		t.Fatalf("late PONG: error %v, want ErrUnmatchedPong", err)
	}

	current := &Message{Type: MessageTypePong, From: "slow", To: "local", InReplyTo: lastPingTo(t, mt, "slow").MessageID}
	if err := p.HandleMessage(current); err != nil {
		t.Fatalf("PONG for current probe: %v", err)
	}
	p.pingPeers(context.Background())
	if failures := p.PeerFailureCount("slow"); failures != 0 {
		t.Fatalf("failures after answered probe = %d, want 0", failures)
	}
}
