package tree

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// shortenBackoff makes the reattach loop cycle in milliseconds.
func shortenBackoff(m *Manager) {
	m.backoffInitial = 5 * time.Millisecond
	m.backoffMax = 20 * time.Millisecond
	m.firstAttemptSpread = 0
}

// TestStartAttachRetriesUntilASeedAccepts pins #175 item 2: a transient
// whose first attach finds no substrate keeps retrying and attaches once
// one is reachable, instead of giving up after one pass over the seeds.
func TestStartAttachRetriesUntilASeedAccepts(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer substrate.Stop()
	substrateServer := httptest.NewServer(ws.Handler("", nil, func(conn *ws.Connection) {
		wireHelloHandler(conn, substrate)
	}))
	defer substrateServer.Close()
	serverURL, _ := url.Parse(substrateServer.URL)
	seed := serverURL.Host

	// The substrate refuses the first two dials, as if it were still
	// starting up.
	const refusedDials = 2
	var dialCount atomic.Int32
	dialer := Dialer(func(ctx context.Context, address string, port int, secret string, timeout time.Duration) (*ws.Connection, error) {
		if dialCount.Add(1) <= refusedDials {
			return nil, errors.New("connection refused")
		}
		return ws.ConnectToSubstrate(ctx, address, port, secret, timeout)
	})

	transient := NewManager(
		makeNode("transient-1", func(n *gossip.Node) { n.Address = "10.0.0.1" }),
		&fakePeerer{},
		Options{Inbound: InboundFalse, Dialer: dialer},
	)
	defer transient.Stop()
	shortenBackoff(transient)
	transient.SetSeedProvider(func() []string { return []string{seed} })

	transient.StartAttach()

	deadline := time.Now().Add(3 * time.Second)
	for transient.Parent() == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if transient.Parent() == nil {
		t.Fatalf("transient never attached (dials=%d)", dialCount.Load())
	}
	if got := dialCount.Load(); got != refusedDials+1 {
		t.Errorf("dials = %d, want %d (two refused, then attached)", got, refusedDials+1)
	}
	if !substrate.HasChild("transient-1") {
		t.Error("substrate did not register the transient as a child")
	}
}

// TestStopEndsStartAttachRetries: the retry loop has no attempt limit, so
// Stop must end it promptly and no dial may follow.
func TestStopEndsStartAttachRetries(t *testing.T) {
	var dialCount atomic.Int32
	dialer := Dialer(func(ctx context.Context, address string, port int, secret string, timeout time.Duration) (*ws.Connection, error) {
		dialCount.Add(1)
		return nil, errors.New("connection refused")
	})
	transient := NewManager(
		makeNode("transient-1", func(n *gossip.Node) { n.Address = "10.0.0.1" }),
		&fakePeerer{},
		Options{Inbound: InboundFalse, Dialer: dialer},
	)
	shortenBackoff(transient)
	transient.SetSeedProvider(func() []string { return []string{"127.0.0.1:1"} })

	transient.StartAttach()
	deadline := time.Now().Add(2 * time.Second)
	for dialCount.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if dialCount.Load() < 3 {
		t.Fatalf("loop did not keep retrying (dials=%d)", dialCount.Load())
	}

	stopped := make(chan struct{})
	go func() {
		transient.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not end the attach loop within 1s")
	}
	dialsAtStop := dialCount.Load()
	time.Sleep(50 * time.Millisecond)
	if got := dialCount.Load(); got != dialsAtStop {
		t.Errorf("dialed %d more times after Stop", got-dialsAtStop)
	}
}

func TestEqualJitterStaysWithinHalfToFull(t *testing.T) {
	for _, backoff := range []time.Duration{0, 1, 2, 3, time.Second, ReattachBackoffMax} {
		for range 200 {
			wait := equalJitter(backoff)
			if wait < backoff/2 || wait > backoff {
				t.Fatalf("equalJitter(%v) = %v, want within [%v, %v]", backoff, wait, backoff/2, backoff)
			}
		}
	}
	// It must actually vary, or transients still retry in lockstep.
	seen := map[time.Duration]bool{}
	for range 50 {
		seen[equalJitter(time.Second)] = true
	}
	if len(seen) < 2 {
		t.Error("equalJitter(1s) returned the same value 50 times")
	}
}
