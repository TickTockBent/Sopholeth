package ws

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestSilentPeerTimeoutArithmetic pins the documented teardown bound: four
// intervals of 30s, not the 90s older comments claimed (#140).
func TestSilentPeerTimeoutArithmetic(t *testing.T) {
	if want := time.Duration(MaxMissedPongs+1) * HeartbeatInterval; SilentPeerTimeout != want {
		t.Fatalf("SilentPeerTimeout = %v, want (MaxMissedPongs+1) x HeartbeatInterval = %v", SilentPeerTimeout, want)
	}
	if SilentPeerTimeout != 120*time.Second {
		t.Fatalf("SilentPeerTimeout = %v, want the documented 120s", SilentPeerTimeout)
	}
}

// TestHeartbeatDropsSilentPeerOnFourthTick checks the loop against that
// arithmetic with a short interval: a peer that never answers receives
// exactly MaxMissedPongs pings and is dropped no sooner than
// (MaxMissedPongs+1) intervals after the heartbeat starts. Both are true
// however slowly the machine runs, so neither assertion depends on timing;
// only the generous upper limit does. Wait then returns, so the heartbeat
// goroutine does not outlive the connection.
func TestHeartbeatDropsSilentPeerOnFourthTick(t *testing.T) {
	const interval = 25 * time.Millisecond
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	var pingsReceived atomic.Int32
	server.ws.SetPingHandler(func(string) error {
		pingsReceived.Add(1)
		return nil // no pong
	})

	started := time.Now()
	client.StartHeartbeatEvery(interval)
	select {
	case <-client.Done():
	case <-time.After(15 * time.Second):
		t.Fatal("heartbeat never terminated a peer that answers no pings")
	}
	if elapsed, earliest := time.Since(started), time.Duration(MaxMissedPongs+1)*interval; elapsed < earliest {
		t.Fatalf("terminated after %v, before the %v bound: a tick was miscounted", elapsed, earliest)
	}
	if !waitReturns(client, 5*time.Second) {
		t.Fatal("Wait did not return after the heartbeat terminated the connection")
	}
	// The server's read loop has handled every ping once it has seen the
	// socket end.
	if !waitReturns(server, 5*time.Second) {
		t.Fatal("peer never saw the terminated socket end")
	}
	if got := pingsReceived.Load(); got != MaxMissedPongs {
		t.Fatalf("silent peer received %d pings before termination, want exactly %d", got, MaxMissedPongs)
	}
}

// TestHeartbeatCountsFromLastAnsweredPing checks the other half of the
// bound: a pong resets the count, so a peer that answers for a while and
// then goes silent still gets MaxMissedPongs further pings before it is
// dropped.
func TestHeartbeatCountsFromLastAnsweredPing(t *testing.T) {
	const interval = 25 * time.Millisecond
	const pingsAnswered = 2
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	var pingsReceived atomic.Int32
	server.ws.SetPingHandler(func(appData string) error {
		if pingsReceived.Add(1) <= pingsAnswered {
			_ = server.ws.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(time.Second))
		}
		return nil
	})

	client.StartHeartbeatEvery(interval)
	select {
	case <-client.Done():
	case <-time.After(15 * time.Second):
		t.Fatal("heartbeat never terminated a peer that stopped answering")
	}
	if !waitReturns(server, 5*time.Second) {
		t.Fatal("peer never saw the terminated socket end")
	}
	// At least: a pong that is handled late resets the count late, which
	// can only add pings.
	if got, want := pingsReceived.Load(), int32(pingsAnswered+MaxMissedPongs); got < want {
		t.Fatalf("peer received %d pings, want at least %d (%d answered, then %d unanswered)",
			got, want, pingsAnswered, MaxMissedPongs)
	}
}

// TestHeartbeatKeepsPeerThatOnlyAnswersPings is the healthy idle case: a
// peer that sends no frames of its own but answers every ping is still
// connected after many times MaxMissedPongs pings.
func TestHeartbeatKeepsPeerThatOnlyAnswersPings(t *testing.T) {
	const interval = 100 * time.Millisecond
	const pingsToAnswer = 3 * (MaxMissedPongs + 1)
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	hook := installPingHook(t, server)
	client.StartHeartbeatEvery(interval)

	deadline := time.Now().Add(30 * time.Second)
	for hook.count.Load() < pingsToAnswer {
		if client.IsClosed() {
			t.Fatalf("connection dropped after %d answered pings", hook.count.Load())
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d pings arrived in 30s", hook.count.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if client.IsClosed() || server.IsClosed() {
		t.Fatal("a peer that answered every ping was dropped")
	}
}

// TestHeartbeatStopsOnClose checks that closing a connection ends its
// heartbeat at once, from either side, rather than at the next tick: the
// interval here is an hour, and Wait still returns.
func TestHeartbeatStopsOnClose(t *testing.T) {
	for _, closedBy := range []string{"local Close", "local Terminate", "peer"} {
		t.Run(closedBy, func(t *testing.T) {
			server, client, cleanup := newPair(t, "")
			defer cleanup()
			client.StartHeartbeatEvery(time.Hour)
			if waitReturns(client, 50*time.Millisecond) {
				t.Fatal("Wait returned on an open connection")
			}
			switch closedBy {
			case "local Close":
				client.Close(websocket.CloseNormalClosure, "")
			case "local Terminate":
				client.Terminate()
			case "peer":
				server.Terminate()
			}
			if !waitReturns(client, 5*time.Second) {
				t.Fatal("heartbeat goroutine still running after the connection ended")
			}
		})
	}
}

// TestHeartbeatStopSurvivesConcurrentClose ends one connection from every
// direction at the same moment: local Close, local Terminate, StopHeartbeat,
// and the peer terminating so the read loop tears down too. Each of them
// closes the heartbeat stop channel; it must be closed exactly once, without
// a panic or a data race, and the heartbeat goroutine must end.
func TestHeartbeatStopSurvivesConcurrentClose(t *testing.T) {
	for round := 0; round < 20; round++ {
		server, client, cleanup := newPair(t, "")
		client.StartHeartbeatEvery(time.Hour)

		closers := []func(){
			func() { client.Close(websocket.CloseNormalClosure, "") },
			client.Terminate,
			client.StopHeartbeat,
			client.closeHeartbeat,
			server.Terminate,
		}
		startTogether := make(chan struct{})
		var closersFinished sync.WaitGroup
		for _, closer := range closers {
			closersFinished.Add(1)
			go func() {
				defer closersFinished.Done()
				<-startTogether
				closer()
			}()
		}
		close(startTogether)
		closersFinished.Wait()

		if !waitReturns(client, 5*time.Second) {
			cleanup()
			t.Fatalf("round %d: heartbeat goroutine still running after the connection ended", round)
		}
		select {
		case <-client.heartbeatStop:
		default:
			cleanup()
			t.Fatalf("round %d: heartbeat stop channel still open", round)
		}
		cleanup()
	}
}
