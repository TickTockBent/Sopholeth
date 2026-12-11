package gossip

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// CLO-718: PONG and SYNC replies are queued instead of sent inside the
// inbound handler, and a health-check round pings peers concurrently.

// stallingTransport records every send. Each send waits for sendDelay, or
// until released or its context ends, and then fails. It tracks how many
// sends were in flight at once.
type stallingTransport struct {
	sendDelay time.Duration // zero: wait until released or cancelled
	released  chan struct{}

	mu            sync.Mutex
	sent          []*sentMessage
	inFlight      int
	maxInFlight   int
	releaseOnce   sync.Once
	sendsStarted  chan struct{}
	messageHandle func(*Message) error
}

func newStallingTransport(sendDelay time.Duration) *stallingTransport {
	return &stallingTransport{
		sendDelay:    sendDelay,
		released:     make(chan struct{}),
		sendsStarted: make(chan struct{}, 1024),
	}
}

func (s *stallingTransport) Start(ctx context.Context) error { return nil }
func (s *stallingTransport) Stop() error                     { return nil }
func (s *stallingTransport) SetMessageHandler(handler func(*Message) error) {
	s.messageHandle = handler
}

func (s *stallingTransport) release() { s.releaseOnce.Do(func() { close(s.released) }) }

func (s *stallingTransport) Send(ctx context.Context, node *Node, msg *Message) error {
	s.mu.Lock()
	s.sent = append(s.sent, &sentMessage{To: node.ID, Msg: msg})
	s.inFlight++
	if s.inFlight > s.maxInFlight {
		s.maxInFlight = s.inFlight
	}
	s.mu.Unlock()
	s.sendsStarted <- struct{}{}
	defer func() {
		s.mu.Lock()
		s.inFlight--
		s.mu.Unlock()
	}()

	var delayElapsed <-chan time.Time
	if s.sendDelay > 0 {
		timer := time.NewTimer(s.sendDelay)
		defer timer.Stop()
		delayElapsed = timer.C
	}
	select {
	case <-delayElapsed:
		return errors.New("peer did not answer")
	case <-s.released:
		return errors.New("peer did not answer")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *stallingTransport) sentTo(id NodeID, messageType MessageType) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, sent := range s.sent {
		if sent.To == id && sent.Msg.Type == messageType {
			count++
		}
	}
	return count
}

func (s *stallingTransport) peakInFlight() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxInFlight
}

// newStallingProtocol returns a protocol over a stallingTransport with
// peerCount peers, and a stop function that is safe to call more than once
// (Protocol.Stop itself is not; #177).
func newStallingProtocol(t *testing.T, sendDelay time.Duration, peerCount int) (*Protocol, *stallingTransport, func()) {
	t.Helper()
	protocol := NewProtocol(&Node{ID: "local", Address: "localhost", Port: 9090, HTTPPort: 8080, Enclave: "default"}, 3, "")
	transport := newStallingTransport(sendDelay)
	protocol.SetTransport(transport)
	for index := 0; index < peerCount; index++ {
		addTestPeer(t, protocol, NodeID(fmt.Sprintf("peer-%02d", index)))
	}
	var stopOnce sync.Once
	stop := func() { stopOnce.Do(func() { protocol.Stop() }) }
	t.Cleanup(func() {
		transport.release()
		stop()
	})
	return protocol, transport, stop
}

// handleWithin runs HandleMessage and fails the test if it has not returned
// within limit.
func handleWithin(t *testing.T, protocol *Protocol, msg *Message, limit time.Duration) {
	t.Helper()
	handled := make(chan error, 1)
	go func() { handled <- protocol.HandleMessage(msg) }()
	select {
	case err := <-handled:
		if err != nil {
			t.Fatalf("%s: %v", msg.Type, err)
		}
	case <-time.After(limit):
		t.Fatalf("%s handler still waiting on the peer after %v", msg.Type, limit)
	}
}

// A SYNC_REQUEST from a peer that never answers returns at once. Before
// CLO-718 the handler POSTed one SYNC per known peer to the requester, in
// turn, and waited on each.
func TestSyncRequestDoesNotWaitOnRequester(t *testing.T) {
	const knownPeers = 5
	protocol, transport, _ := newStallingProtocol(t, 0, knownPeers)
	requester := &Node{ID: "requester", Address: "requester", Port: 9090, HTTPPort: 8080, Enclave: "default"}

	handleWithin(t, protocol, &Message{
		Type: MessageTypeSyncRequest, From: requester.ID, MessageID: NewMessageID(), NodeInfo: requester,
	}, time.Second)

	// One announcement per known peer plus the local node, all queued for
	// the requester.
	transport.release()
	waitForSendsIdle(t, protocol)
	if got := transport.sentTo(requester.ID, MessageTypeSync); got != knownPeers+1 {
		t.Fatalf("requester got %d SYNC announcements, want %d", got, knownPeers+1)
	}
}

// A PING from a peer that never reads its PONG is answered without holding
// the inbound handler.
func TestPingAnsweredWithoutWaitingOnPinger(t *testing.T) {
	protocol, transport, _ := newStallingProtocol(t, 0, 1)

	handleWithin(t, protocol, &Message{
		Type: MessageTypePing, From: "peer-00", To: "local", MessageID: "probe",
	}, time.Second)

	transport.release()
	waitForSendsIdle(t, protocol)
	if got := transport.sentTo("peer-00", MessageTypePong); got != 1 {
		t.Fatalf("pinger got %d PONGs, want 1", got)
	}
}

// Unanswering peers no longer stretch a round linearly. With PINGs sent one
// at a time this round takes 32 x 300ms = 9.6s; with maxConcurrentPings in
// flight it takes about two send delays.
func TestPingRoundPingsPeersConcurrently(t *testing.T) {
	const deadPeers = 2 * maxConcurrentPings
	const sendDelay = 300 * time.Millisecond
	protocol, transport, _ := newStallingProtocol(t, sendDelay, deadPeers)

	startedAt := time.Now()
	protocol.pingPeers(context.Background())
	elapsed := time.Since(startedAt)

	if serial := deadPeers * sendDelay; elapsed >= serial/2 {
		t.Fatalf("round took %v with %d unanswering peers; one at a time would take %v", elapsed, deadPeers, serial)
	}
	if peak := transport.peakInFlight(); peak != maxConcurrentPings {
		t.Fatalf("peak PINGs in flight = %d, want %d", peak, maxConcurrentPings)
	}
	for _, peer := range protocol.GetPeers() {
		if failures := protocol.PeerFailureCount(peer.ID); failures != 1 {
			t.Fatalf("%s has %d failures after one failed round, want 1", peer.ID, failures)
		}
	}
}

// Stop ends a round whose PINGs are stuck on unanswering peers, and the
// cancelled PINGs count as no failure: the peers did not fail, this node
// stopped.
func TestStopCancelsPingRound(t *testing.T) {
	const peerCount = 4
	protocol, transport, stop := newStallingProtocol(t, 0, peerCount)

	roundDone := make(chan struct{})
	go func() {
		protocol.pingPeers(context.Background())
		close(roundDone)
	}()
	for started := 0; started < peerCount; started++ {
		select {
		case <-transport.sendsStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d PINGs started", started, peerCount)
		}
	}

	stop()
	select {
	case <-roundDone:
	case <-time.After(time.Second):
		t.Fatal("ping round still running a second after Stop")
	}
	for _, peer := range protocol.GetPeers() {
		if failures := protocol.PeerFailureCount(peer.ID); failures != 0 {
			t.Fatalf("%s has %d failures from a round cancelled by Stop", peer.ID, failures)
		}
	}
	if len(protocol.GetPeers()) != peerCount {
		t.Fatalf("peers after cancelled round = %d, want %d", len(protocol.GetPeers()), peerCount)
	}
}
