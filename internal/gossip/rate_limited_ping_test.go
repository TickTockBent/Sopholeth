package gossip

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"sopholeth/internal/node"
)

// CLO-874: a PING refused with 429 is not a failed health check. A node
// answers /v1/gossip/message with 429 when one sender exceeds the per-sender
// peer rate limit, so before this change a busy peer could be evicted for
// being busy. These tests run the production transport against real HTTP
// servers, so the pinger sees the status a deployed peer would send.

// peerAnswer is how a switchablePeer answers the gossip endpoint.
type peerAnswer int32

const (
	// answerWithPong hands the message to the peer's protocol, which queues
	// a PONG for a PING, as a healthy node does.
	answerWithPong peerAnswer = iota
	// answerRateLimited refuses as the peer rate limiter does: 429 and
	// Retry-After: 1, without reading the message.
	answerRateLimited
	// answerServerError refuses with 500.
	answerServerError
	// answerSilently accepts the message with 200 and never sends a PONG.
	answerSilently
)

// switchablePeer is a gossip node on a loopback port whose answer to the
// gossip endpoint a test can change between ping rounds.
type switchablePeer struct {
	protocol *Protocol
	record   *Node
	answer   atomic.Int32

	mutex        sync.Mutex
	pingStatuses []int // status given to each PING, in order of arrival
}

func (peer *switchablePeer) setAnswer(answer peerAnswer) { peer.answer.Store(int32(answer)) }

func (peer *switchablePeer) pingStatusCount(status int) int {
	peer.mutex.Lock()
	defer peer.mutex.Unlock()
	matching := 0
	for _, recorded := range peer.pingStatuses {
		if recorded == status {
			matching++
		}
	}
	return matching
}

func startSwitchablePeer(t *testing.T, id NodeID) *switchablePeer {
	t.Helper()
	peer := &switchablePeer{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		status := http.StatusOK
		switch peerAnswer(peer.answer.Load()) {
		case answerRateLimited:
			status = http.StatusTooManyRequests
			w.Header().Set("Retry-After", "1")
		case answerServerError:
			status = http.StatusInternalServerError
		case answerWithPong:
			if err := peer.protocol.HandleMessage(wire.ToMessage()); err != nil {
				status = http.StatusInternalServerError
			}
		}
		if wire.Type == string(MessageTypePing) {
			peer.mutex.Lock()
			peer.pingStatuses = append(peer.pingStatuses, status)
			peer.mutex.Unlock()
		}
		if status != http.StatusOK {
			http.Error(w, http.StatusText(status), status)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	peer.record = nodeAt(t, id, strings.TrimPrefix(server.URL, "http://"))
	peer.protocol = NewProtocol(peer.record, 3, "")
	peer.protocol.SetTransport(NewHTTPTransport(peer.record, ""))
	return peer
}

// rateLimitPinger starts the node whose health checks are under test and
// introduces it and peer to each other.
func rateLimitPinger(t *testing.T, peer *switchablePeer) *livenessNode {
	t.Helper()
	pinger := startLivenessNode(t, "pinger", "", "")
	if !pinger.protocol.addPeer(peer.record) || !peer.protocol.addPeer(pinger.protocol.localNode) {
		t.Fatal("pinger and peer could not add each other")
	}
	return pinger
}

// switchedRound sets the peer's answer, runs one health-check round on the
// pinger and waits until both nodes have delivered what they queued.
func switchedRound(t *testing.T, pinger *livenessNode, peer *switchablePeer, answer peerAnswer) {
	t.Helper()
	peer.setAnswer(answer)
	pinger.protocol.pingPeers(context.Background())
	waitForSendsIdle(t, pinger.protocol)
	waitForSendsIdle(t, peer.protocol)
}

func expectFailureCount(t *testing.T, pinger *livenessNode, peer *switchablePeer, when string, want int) {
	t.Helper()
	if !peerIDs(pinger.protocol)[peer.record.ID] {
		t.Fatalf("%s: peer %s was evicted, want it kept with %d failures", when, peer.record.ID, want)
	}
	if failures := pinger.protocol.PeerFailureCount(peer.record.ID); failures != want {
		t.Fatalf("%s: peer %s has %d failures, want %d", when, peer.record.ID, failures, want)
	}
}

// syncAnswerNames reports which node IDs the pinger names when a new
// requester sends it a SYNC_REQUEST.
func syncAnswerNames(t *testing.T, pinger *livenessNode) map[NodeID]int {
	t.Helper()
	var (
		namedMutex sync.Mutex
		named      = make(map[NodeID]int)
	)
	requesterServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var wire SimpleMessage
		if json.NewDecoder(r.Body).Decode(&wire) == nil && wire.Type == string(MessageTypeSync) && wire.NodeInfo != nil {
			namedMutex.Lock()
			named[NodeID(wire.NodeInfo.ID)]++
			namedMutex.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(requesterServer.Close)
	requester := nodeAt(t, "requester", strings.TrimPrefix(requesterServer.URL, "http://"))

	request := &Message{Type: MessageTypeSyncRequest, From: requester.ID, MessageID: NewMessageID(), NodeInfo: requester}
	if err := pinger.protocol.HandleMessage(request); err != nil {
		t.Fatalf("SYNC_REQUEST: %v", err)
	}
	waitForSendsIdle(t, pinger.protocol)
	pinger.protocol.removePeer(requester.ID)

	namedMutex.Lock()
	defer namedMutex.Unlock()
	namedCopy := make(map[NodeID]int, len(named))
	for id, count := range named {
		namedCopy[id] = count
	}
	return namedCopy
}

// A peer that answers every PING with 429 stays in the peer table with no
// failure recorded, after three rounds (where a failing peer is evicted) and
// after ten, and is still named to a node that asks for the peer list.
func TestRateLimitedPingIsNotAFailedHealthCheck(t *testing.T) {
	peer := startSwitchablePeer(t, "busy")
	pinger := rateLimitPinger(t, peer)

	const totalRounds = 10
	for round := 1; round <= totalRounds; round++ {
		switchedRound(t, pinger, peer, answerRateLimited)
		if round == MaxPingFailures || round == totalRounds {
			expectFailureCount(t, pinger, peer, "after rate-limited rounds", 0)
			if refused := peer.pingStatusCount(http.StatusTooManyRequests); refused != round {
				t.Fatalf("after %d rounds the peer refused %d PINGs with 429, want %d", round, refused, round)
			}
			if named := syncAnswerNames(t, pinger); named["busy"] != 1 {
				t.Fatalf("after %d rate-limited rounds the SYNC_REQUEST answer named %v, want the rate-limited peer once", round, named)
			}
		}
	}

	// The withdrawn probes left nothing behind: the next delivered PING is
	// answered and the check passes.
	switchedRound(t, pinger, peer, answerWithPong)
	expectFailureCount(t, pinger, peer, "after a PONG", 0)
}

// A 429 does not reset the failure counter either: only a matched PONG
// does (#213). Two real failures stay two through any number of rate-limited
// rounds; the next real failure evicts, and the next real PONG resets.
func TestRateLimitedPingLeavesEarlierFailuresCounted(t *testing.T) {
	twoFailuresThenRateLimited := func(t *testing.T) (*livenessNode, *switchablePeer) {
		t.Helper()
		peer := startSwitchablePeer(t, "busy")
		pinger := rateLimitPinger(t, peer)
		for round := 1; round < MaxPingFailures; round++ {
			switchedRound(t, pinger, peer, answerServerError)
			expectFailureCount(t, pinger, peer, "after a refused PING", round)
		}
		for round := 1; round <= 10; round++ {
			switchedRound(t, pinger, peer, answerRateLimited)
			expectFailureCount(t, pinger, peer, "after a rate-limited round following two failures", MaxPingFailures-1)
		}
		if named := syncAnswerNames(t, pinger); named["busy"] != 0 {
			t.Fatalf("SYNC_REQUEST answer named %v, want the peer with failed checks left out", named)
		}
		return pinger, peer
	}

	t.Run("next failure evicts", func(t *testing.T) {
		pinger, peer := twoFailuresThenRateLimited(t)
		switchedRound(t, pinger, peer, answerServerError)
		if peerIDs(pinger.protocol)[peer.record.ID] {
			t.Fatalf("peer kept with %d failures after a third real failure, want it evicted",
				pinger.protocol.PeerFailureCount(peer.record.ID))
		}
	})

	t.Run("next PONG resets", func(t *testing.T) {
		pinger, peer := twoFailuresThenRateLimited(t)
		switchedRound(t, pinger, peer, answerWithPong)
		expectFailureCount(t, pinger, peer, "after a matched PONG", 0)
	})
}

// A PING that was delivered and never answered is a failure even when the
// round that finds it missing is itself rate limited, and it is counted once.
func TestUnansweredPingIsStillCountedInARateLimitedRound(t *testing.T) {
	peer := startSwitchablePeer(t, "busy")
	pinger := rateLimitPinger(t, peer)

	switchedRound(t, pinger, peer, answerSilently)
	expectFailureCount(t, pinger, peer, "after a delivered PING, before it is judged", 0)
	for round := 1; round <= 5; round++ {
		switchedRound(t, pinger, peer, answerRateLimited)
		expectFailureCount(t, pinger, peer, "after rate-limited rounds following an unanswered PING", 1)
	}
}

// Refusals other than 429 are failures as before: a 500, and a connection
// nothing accepts. Three rounds evict.
func TestOtherRefusedPingsStillCountAsFailures(t *testing.T) {
	t.Run("status 500", func(t *testing.T) {
		peer := startSwitchablePeer(t, "broken")
		pinger := rateLimitPinger(t, peer)
		for round := 1; round < MaxPingFailures; round++ {
			switchedRound(t, pinger, peer, answerServerError)
			expectFailureCount(t, pinger, peer, "after a PING answered 500", round)
		}
		switchedRound(t, pinger, peer, answerServerError)
		if peerIDs(pinger.protocol)[peer.record.ID] {
			t.Fatal("peer answering 500 kept after three rounds, want it evicted")
		}
	})

	t.Run("connection refused", func(t *testing.T) {
		closedListener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		closedAddress := closedListener.Addr().String()
		closedListener.Close()

		pinger := startLivenessNode(t, "pinger", "", "")
		if !pinger.protocol.addPeer(nodeAt(t, "gone", closedAddress)) {
			t.Fatal("could not add peer")
		}
		for round := 1; round < MaxPingFailures; round++ {
			pingRound(t, pinger)
			if failures := pinger.protocol.PeerFailureCount("gone"); failures != round {
				t.Fatalf("round %d: unreachable peer has %d failures, want %d", round, failures, round)
			}
		}
		pingRound(t, pinger)
		expectPeers(t, pinger.protocol, "after three refused connections")
	})
}

// Send marks a 429, and only a 429, with ErrPeerRateLimited, and keeps the
// peer and status in the message.
func TestSendMarksRateLimitedResponse(t *testing.T) {
	for _, answer := range []struct {
		name            string
		status          int
		wantRateLimited bool
	}{
		{"429", http.StatusTooManyRequests, true},
		{"500", http.StatusInternalServerError, false},
		{"503", http.StatusServiceUnavailable, false},
	} {
		t.Run(answer.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "1")
				http.Error(w, "refused", answer.status)
			}))
			t.Cleanup(server.Close)
			receiver := nodeAt(t, "receiver", strings.TrimPrefix(server.URL, "http://"))
			transport := NewHTTPTransport(nodeAt(t, "sender", "127.0.0.1:8080"), "")

			err := transport.Send(context.Background(), receiver, &Message{
				Type: MessageTypePing, From: "sender", To: "receiver", MessageID: NewMessageID(),
			})
			if err == nil {
				t.Fatalf("status %d: Send returned no error", answer.status)
			}
			if rateLimited := errors.Is(err, ErrPeerRateLimited); rateLimited != answer.wantRateLimited {
				t.Fatalf("status %d: errors.Is(err, ErrPeerRateLimited) = %t, want %t (err: %v)",
					answer.status, rateLimited, answer.wantRateLimited, err)
			}
			wantText := "message rejected by receiver with status: " + answer.name
			if !strings.Contains(err.Error(), wantText) {
				t.Fatalf("status %d: error %q does not name the peer and the status", answer.status, err)
			}
		})
	}
}

// End to end through the production security middleware: a peer whose
// per-sender peer limit is 1 request per second refuses the pinger's PINGs
// for real, and three such rounds in a row neither evict the peer nor count
// against it.
func TestPingRefusedByPeerRateLimiterIsNotAFailure(t *testing.T) {
	peer := startSwitchablePeer(t, "busy")
	peer.setAnswer(answerWithPong)

	securityMiddleware := node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit:      node.RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 2000, GlobalRate: 100000, GlobalBurst: 200000},
		PeerRate:       1,
		PeerBurst:      1,
		MaxRequestSize: 10 * 1024 * 1024,
	})
	t.Cleanup(securityMiddleware.Close)

	var pingStatusesMutex sync.Mutex
	var pingStatuses []int
	gossipHandler := securityMiddleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var wire SimpleMessage
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := peer.protocol.HandleMessage(wire.ToMessage()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	limitedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		isPing := r.Header.Get("X-Test-Filler") == ""
		gossipHandler.ServeHTTP(recorder, r)
		if isPing {
			pingStatusesMutex.Lock()
			pingStatuses = append(pingStatuses, recorder.status)
			pingStatusesMutex.Unlock()
		}
	}))
	t.Cleanup(limitedServer.Close)
	gossipURL := limitedServer.URL + "/v1/gossip/message"

	limitedRecord := nodeAt(t, "busy", strings.TrimPrefix(limitedServer.URL, "http://"))
	pinger := startLivenessNode(t, "pinger", "", "")
	if !pinger.protocol.addPeer(limitedRecord) || !peer.protocol.addPeer(pinger.protocol.localNode) {
		t.Fatal("pinger and peer could not add each other")
	}

	// useUpPeerAllowance sends from the pinger's address until the peer's
	// limiter refuses, so the PING that follows within the second is refused.
	useUpPeerAllowance := func() {
		t.Helper()
		for attempt := 0; attempt < 10; attempt++ {
			request, err := http.NewRequest(http.MethodPost, gossipURL, strings.NewReader("not a gossip message"))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("X-Test-Filler", "1")
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			drainAndClose(response.Body)
			if response.StatusCode == http.StatusTooManyRequests {
				if response.Header.Get("Retry-After") != "1" {
					t.Fatalf("peer limiter answered 429 with Retry-After %q, want 1", response.Header.Get("Retry-After"))
				}
				return
			}
		}
		t.Fatal("peer limiter never refused")
	}

	// A round whose PING slips through after a stall of over a second is
	// answered with a PONG and starts the count of consecutive refusals over.
	consecutiveRefusedRounds := 0
	for attempt := 0; attempt < 30 && consecutiveRefusedRounds < MaxPingFailures; attempt++ {
		useUpPeerAllowance()
		pinger.protocol.pingPeers(context.Background())
		waitForSendsIdle(t, pinger.protocol)
		waitForSendsIdle(t, peer.protocol)

		pingStatusesMutex.Lock()
		lastPingStatus := pingStatuses[len(pingStatuses)-1]
		pingStatusesMutex.Unlock()
		if lastPingStatus == http.StatusTooManyRequests {
			consecutiveRefusedRounds++
		} else {
			consecutiveRefusedRounds = 0
		}
		if !peerIDs(pinger.protocol)["busy"] {
			t.Fatalf("peer evicted after %d consecutive PINGs refused by its rate limiter (last status %d)",
				consecutiveRefusedRounds, lastPingStatus)
		}
		if failures := pinger.protocol.PeerFailureCount("busy"); failures != 0 {
			t.Fatalf("peer has %d failures after %d consecutive PINGs refused by its rate limiter (last status %d), want 0",
				failures, consecutiveRefusedRounds, lastPingStatus)
		}
	}
	if consecutiveRefusedRounds < MaxPingFailures {
		t.Fatalf("got %d consecutive rate-limited rounds in 30 attempts, want %d", consecutiveRefusedRounds, MaxPingFailures)
	}
}

// statusRecorder remembers the status a handler wrote.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (recorder *statusRecorder) WriteHeader(status int) {
	recorder.status = status
	recorder.ResponseWriter.WriteHeader(status)
}
