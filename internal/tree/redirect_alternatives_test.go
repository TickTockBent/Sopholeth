package tree

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// helloServer serves /v1/ws for manager, running HandleHello on each hello.
func helloServer(t *testing.T, manager *Manager) (address string, port int) {
	t.Helper()
	server := httptest.NewServer(ws.Handler("", nil, func(connection *ws.Connection) {
		wireHelloHandler(connection, manager)
	}))
	t.Cleanup(server.Close)
	serverURL, _ := url.Parse(server.URL)
	port, _ = strconv.Atoi(serverURL.Port())
	return serverURL.Hostname(), port
}

// TestRedirectedTransientFollowsGoodbyeAlternatives describes what a
// substrate's redirect is for: a transient whose only seed is at its child
// limit is told about another substrate in the goodbye, and attaches there.
//
// It did not hold before CLO-886. A goodbye that answers a hello, with no
// welcome before it, fails the handshake in attach, and its alternatives
// were dropped with it: the attach loop backed off and dialed the same full
// seed again, for as long as that seed stayed full. attach now keeps them
// where it keeps the alternatives of a goodbye that follows a welcome, so
// the loop dials them in its next cycle, one backoff after being turned
// away.
func TestRedirectedTransientFollowsGoodbyeAlternatives(t *testing.T) {
	otherSubstrate := NewManager(makeNode("other-substrate"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer otherSubstrate.Stop()
	otherAddress, otherPort := helloServer(t, otherSubstrate)

	// The full substrate knows the other one as a peer that accepts
	// children, so its redirect names it.
	fullSubstratePeers := &fakePeerer{}
	fullSubstratePeers.Add(makeNode("other-substrate", func(peer *gossip.Node) {
		peer.Address = otherAddress
		peer.HTTPPort = otherPort
		peer.Inbound = "true"
	}))
	fullSubstrate := NewManager(makeNode("full-substrate"), fullSubstratePeers, Options{Inbound: InboundTrue, MaxChildren: 1})
	defer fullSubstrate.Stop()
	fullAddress, fullPort := helloServer(t, fullSubstrate)

	occupant := NewManager(
		makeNode("occupant", func(local *gossip.Node) { local.Address = "10.0.0.1" }),
		&fakePeerer{}, Options{Inbound: InboundFalse})
	defer occupant.Stop()
	occupantConnection, err := ws.ConnectToSubstrate(context.Background(), fullAddress, fullPort, "", 5*time.Second)
	if err != nil {
		t.Fatalf("occupant dial: %v", err)
	}
	if _, err := occupant.Attach(context.Background(), occupantConnection); err != nil {
		t.Fatalf("occupant attach: %v", err)
	}

	var dialRecord sync.Mutex
	var dialedPorts []int
	recordingDialer := Dialer(func(ctx context.Context, address string, port int, secret string, timeout time.Duration) (*ws.Connection, error) {
		dialRecord.Lock()
		dialedPorts = append(dialedPorts, port)
		dialRecord.Unlock()
		return ws.ConnectToSubstrate(ctx, address, port, secret, timeout)
	})
	redirected := NewManager(
		makeNode("redirected", func(local *gossip.Node) { local.Address = "10.0.0.2" }),
		&fakePeerer{}, Options{Inbound: InboundFalse, Dialer: recordingDialer})
	defer redirected.Stop()
	shortenBackoff(redirected)
	redirected.SetSeedProvider(func() []string { return []string{fullAddress + ":" + strconv.Itoa(fullPort)} })
	redirected.StartAttach()

	deadline := time.Now().Add(3 * time.Second)
	for redirected.Parent() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	dialRecord.Lock()
	defer dialRecord.Unlock()
	if redirected.Parent() == nil {
		t.Fatalf("the redirected transient never attached; full seed is on port %d, the alternative it was given on port %d, dialed ports: %v",
			fullPort, otherPort, dialedPorts)
	}
	if !otherSubstrate.HasChild("redirected") {
		t.Fatalf("the redirected transient is not a child of the alternative; dialed ports: %v", dialedPorts)
	}
	if len(dialedPorts) != 2 || dialedPorts[0] != fullPort || dialedPorts[1] != otherPort {
		t.Fatalf("dialed ports %v, want the full seed (%d) once and then the alternative it named (%d)",
			dialedPorts, fullPort, otherPort)
	}
}

// TestAlternativesOfGoodbyeAfterWelcomeAreDialedOnTheNextCycle follows the
// alternatives that attach keeps when a substrate welcomes a transient and
// says goodbye before the handshake is over (#178) to the point where they
// are used. The attach loop that made the attempt does not dial them in
// the pass it is in: its only seed has just failed, so it backs off once,
// and the next cycle reads them from the cache and attaches. So through
// StartAttach, which is how main attaches, those alternatives are used, one
// backoff later. A caller of Attach itself gets only the error.
func TestAlternativesOfGoodbyeAfterWelcomeAreDialedOnTheNextCycle(t *testing.T) {
	alternativeSubstrate := NewManager(makeNode("alternative-substrate"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer alternativeSubstrate.Stop()
	alternativeAddress, alternativePort := helloServer(t, alternativeSubstrate)

	// The departing substrate advertises the address it really listens on,
	// so nothing in its welcome topology points at a port this test does
	// not own.
	var departingSubstrate *Manager
	departingAccepted := make(chan *ws.Connection, 1)
	departingServer := httptest.NewServer(ws.Handler("", nil, func(connection *ws.Connection) {
		wireHelloHandler(connection, departingSubstrate)
		departingAccepted <- connection
	}))
	defer departingServer.Close()
	departingURL, _ := url.Parse(departingServer.URL)
	departingPort, _ := strconv.Atoi(departingURL.Port())
	departingSubstrate = NewManager(
		makeNode("departing-substrate", func(local *gossip.Node) { local.HTTPPort = departingPort }),
		&fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer departingSubstrate.Stop()

	var dialRecord sync.Mutex
	var dialedPorts []int
	recordingDialer := Dialer(func(ctx context.Context, address string, port int, secret string, timeout time.Duration) (*ws.Connection, error) {
		dialRecord.Lock()
		dialedPorts = append(dialedPorts, port)
		dialRecord.Unlock()
		return ws.ConnectToSubstrate(ctx, address, port, secret, timeout)
	})
	transient := NewManager(
		makeNode("transient-1", func(local *gossip.Node) { local.Address = "10.0.0.2" }),
		&fakePeerer{}, Options{Inbound: InboundFalse, Dialer: recordingDialer})
	defer transient.Stop()
	shortenBackoff(transient)
	transient.SetSeedProvider(func() []string { return []string{departingURL.Host} })

	goodbyeAlternative := ws.AlternativeParent{ID: "alternative-substrate", Address: alternativeAddress, HTTPPort: alternativePort, Enclave: "default"}
	var welcomesSeen int
	transient.afterWelcome = func(transientSide *ws.Connection) {
		welcomesSeen++
		if welcomesSeen > 1 {
			return
		}
		// The first welcome is the departing substrate's. It says goodbye
		// and closes before the transient has made it the parent.
		substrateSide := <-departingAccepted
		goodbye := ws.GoodbyePayload{Reason: "shutdown", AlternativeParents: []ws.AlternativeParent{goodbyeAlternative}}
		if err := substrateSide.SendAttachment(ws.AttachmentTypeGoodbye, goodbye); err != nil {
			t.Errorf("send goodbye: %v", err)
		}
		substrateSide.Close(1001, "shutting down")
		// Frames are handled in order, so once the read loop has ended the
		// goodbye has been handled too.
		transientSide.Wait()
		departingServer.CloseClientConnections()
		departingServer.Listener.Close()
	}
	transient.StartAttach()

	eventually(t, "the transient to attach to the goodbye's alternative", func() bool {
		return alternativeSubstrate.HasChild("transient-1")
	})
	dialRecord.Lock()
	defer dialRecord.Unlock()
	if len(dialedPorts) != 2 || dialedPorts[0] != departingPort || dialedPorts[1] != alternativePort {
		t.Fatalf("dialed ports %v, want the seed (%d) and then, a cycle later, the goodbye's alternative (%d)",
			dialedPorts, departingPort, alternativePort)
	}
}

// backoffEntry is what the attach loop looked like when it entered a backoff.
type backoffEntry struct {
	wait             time.Duration
	dialsSoFar       int
	cachedCandidates int
}

// backoffRecorder replaces a manager's jitter, which the attach loop calls
// once each time it has run out of candidates and is about to wait. It
// records every such entry and returns the wait unjittered, so a test can
// count dials per cycle and read the backoff the loop asked for.
type backoffRecorder struct {
	mu          sync.Mutex
	entries     []backoffEntry
	dialedPorts []int
}

func (recorder *backoffRecorder) install(manager *Manager) {
	manager.jitter = func(wait time.Duration) time.Duration {
		cachedCandidates := len(manager.LastKnownAlternatives())
		recorder.mu.Lock()
		recorder.entries = append(recorder.entries, backoffEntry{
			wait: wait, dialsSoFar: len(recorder.dialedPorts), cachedCandidates: cachedCandidates,
		})
		recorder.mu.Unlock()
		return wait
	}
}

// dialer records the port of every dial. Ports in reachablePorts are dialed
// for real; any other port fails without touching the network.
func (recorder *backoffRecorder) dialer(reachablePorts ...int) Dialer {
	return func(ctx context.Context, address string, port int, secret string, timeout time.Duration) (*ws.Connection, error) {
		recorder.mu.Lock()
		recorder.dialedPorts = append(recorder.dialedPorts, port)
		recorder.mu.Unlock()
		for _, reachablePort := range reachablePorts {
			if port == reachablePort {
				return ws.ConnectToSubstrate(ctx, address, port, secret, timeout)
			}
		}
		return nil, errors.New("nothing listens on this port in this test")
	}
}

func (recorder *backoffRecorder) entryCount() int {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	return len(recorder.entries)
}

// firstEntries returns the first count backoff entries and the ports dialed
// before the last of them.
func (recorder *backoffRecorder) firstEntries(count int) ([]backoffEntry, []int) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	entries := append([]backoffEntry(nil), recorder.entries[:count]...)
	return entries, append([]int(nil), recorder.dialedPorts[:entries[count-1].dialsSoFar]...)
}

// fillSubstrate attaches one child to a substrate whose child limit is 1.
func fillSubstrate(t *testing.T, occupantID, address string, port int) {
	t.Helper()
	occupant := NewManager(
		makeNode(occupantID, func(local *gossip.Node) { local.Address = "10.0.0.1" }),
		&fakePeerer{}, Options{Inbound: InboundFalse})
	t.Cleanup(occupant.Stop)
	occupantConnection, err := ws.ConnectToSubstrate(context.Background(), address, port, "", 5*time.Second)
	if err != nil {
		t.Fatalf("%s dial: %v", occupantID, err)
	}
	if _, err := occupant.Attach(context.Background(), occupantConnection); err != nil {
		t.Fatalf("%s attach: %v", occupantID, err)
	}
}

// TestFullSubstratesNamingEachOtherDoNotMakeTheTransientSpin is the loop a
// redirect could become: two substrates, both at their child limit, each
// naming the other in its goodbye. Being turned away is a failed attempt
// like a refused dial, so the transient dials each candidate once per
// cycle, plus its seed, and waits out the doubling backoff between cycles.
// It never follows a goodbye to the next substrate within a cycle.
func TestFullSubstratesNamingEachOtherDoNotMakeTheTransientSpin(t *testing.T) {
	firstPeers, secondPeers := &fakePeerer{}, &fakePeerer{}
	firstSubstrate := NewManager(makeNode("first-full-substrate"), firstPeers, Options{Inbound: InboundTrue, MaxChildren: 1})
	defer firstSubstrate.Stop()
	secondSubstrate := NewManager(makeNode("second-full-substrate"), secondPeers, Options{Inbound: InboundTrue, MaxChildren: 1})
	defer secondSubstrate.Stop()
	firstAddress, firstPort := helloServer(t, firstSubstrate)
	secondAddress, secondPort := helloServer(t, secondSubstrate)
	firstPeers.Add(makeNode("second-full-substrate", func(peer *gossip.Node) {
		peer.Address = secondAddress
		peer.HTTPPort = secondPort
		peer.Inbound = "true"
	}))
	secondPeers.Add(makeNode("first-full-substrate", func(peer *gossip.Node) {
		peer.Address = firstAddress
		peer.HTTPPort = firstPort
		peer.Inbound = "true"
	}))
	fillSubstrate(t, "first-occupant", firstAddress, firstPort)
	fillSubstrate(t, "second-occupant", secondAddress, secondPort)

	recorder := &backoffRecorder{}
	turnedAway := NewManager(
		makeNode("turned-away", func(local *gossip.Node) { local.Address = "10.0.0.2" }),
		&fakePeerer{}, Options{Inbound: InboundFalse, Dialer: recorder.dialer(firstPort, secondPort)})
	defer turnedAway.Stop()
	shortenBackoff(turnedAway)
	recorder.install(turnedAway)
	turnedAway.SetSeedProvider(func() []string { return []string{firstAddress + ":" + strconv.Itoa(firstPort)} })
	turnedAway.StartAttach()

	const cycles = 5
	eventually(t, "five attach cycles to end in a backoff", func() bool { return recorder.entryCount() >= cycles })
	turnedAway.Stop()
	entries, dialedPorts := recorder.firstEntries(cycles)

	// Cycle 1 knows only the seed. Cycle 2 dials the substrate the seed
	// named, then the seed. From cycle 3 on the cache holds both substrates
	// and the seed is dialed after them: three dials a cycle, for good.
	wantDialsSoFar := []int{1, 3, 6, 9, 12}
	wantWaits := []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 20 * time.Millisecond, 20 * time.Millisecond}
	wantCachedCandidates := []int{1, 2, 2, 2, 2}
	for cycle, entry := range entries {
		if entry.dialsSoFar != wantDialsSoFar[cycle] || entry.wait != wantWaits[cycle] || entry.cachedCandidates != wantCachedCandidates[cycle] {
			t.Errorf("cycle %d ended with %d dials so far, %d cached candidates and a backoff of %v; want %d dials, %d candidates, %v",
				cycle+1, entry.dialsSoFar, entry.cachedCandidates, entry.wait,
				wantDialsSoFar[cycle], wantCachedCandidates[cycle], wantWaits[cycle])
		}
	}
	wantPorts := []int{
		firstPort,
		secondPort, firstPort,
		secondPort, firstPort, firstPort,
		secondPort, firstPort, firstPort,
		secondPort, firstPort, firstPort,
	}
	if fmt.Sprint(dialedPorts) != fmt.Sprint(wantPorts) {
		t.Errorf("dialed ports over %d cycles: %v\nwant %v (first substrate on %d, second on %d)",
			cycles, dialedPorts, wantPorts, firstPort, secondPort)
	}
	if turnedAway.Parent() != nil {
		t.Errorf("the transient has a parent, but both substrates were full")
	}
}

// goodbyeServer serves /v1/ws and answers every hello with the goodbye
// payload nextGoodbye returns, and no welcome, as a substrate at its child
// limit does. The payload is whatever the test wants on the wire.
func goodbyeServer(t *testing.T, nextGoodbye func() any) (address string, port int) {
	t.Helper()
	server := httptest.NewServer(ws.Handler("", nil, func(connection *ws.Connection) {
		connection.AddAttachmentHandler(func(message *ws.AttachmentMessage) {
			if message.Type != ws.AttachmentTypeHello {
				return
			}
			if err := connection.SendAttachment(ws.AttachmentTypeGoodbye, nextGoodbye()); err != nil {
				t.Errorf("send goodbye: %v", err)
			}
		})
	}))
	t.Cleanup(server.Close)
	serverURL, _ := url.Parse(server.URL)
	port, _ = strconv.Atoi(serverURL.Port())
	return serverURL.Hostname(), port
}

// namedAlternatives returns count alternatives no test listens on, with IDs
// and ports that say which goodbye they came from.
func namedAlternatives(goodbyeNumber, count int) []ws.AlternativeParent {
	alternatives := make([]ws.AlternativeParent, 0, count)
	for position := 0; position < count; position++ {
		alternatives = append(alternatives, ws.AlternativeParent{
			ID:       fmt.Sprintf("goodbye-%d-alternative-%d", goodbyeNumber, position),
			Address:  "127.0.0.1",
			HTTPPort: 1000*goodbyeNumber + position + 1,
			Enclave:  "default",
		})
	}
	return alternatives
}

// TestAlternativesFromRedirectsStayBounded: a substrate that turns the
// transient away with 40 new alternatives every time cannot make its
// candidate list, or the dials of one cycle, grow past
// MaxGoodbyeAlternatives. The newest goodbye's first names win.
func TestAlternativesFromRedirectsStayBounded(t *testing.T) {
	const alternativesPerGoodbye = 40
	var goodbyeLock sync.Mutex
	goodbyesSent := 0
	seedAddress, seedPort := goodbyeServer(t, func() any {
		goodbyeLock.Lock()
		defer goodbyeLock.Unlock()
		goodbyesSent++
		return ws.GoodbyePayload{Reason: "at capacity", AlternativeParents: namedAlternatives(goodbyesSent, alternativesPerGoodbye)}
	})

	recorder := &backoffRecorder{}
	turnedAway := NewManager(
		makeNode("turned-away", func(local *gossip.Node) { local.Address = "10.0.0.2" }),
		&fakePeerer{}, Options{Inbound: InboundFalse, Dialer: recorder.dialer(seedPort)})
	defer turnedAway.Stop()
	shortenBackoff(turnedAway)
	recorder.install(turnedAway)
	turnedAway.SetSeedProvider(func() []string { return []string{seedAddress + ":" + strconv.Itoa(seedPort)} })
	turnedAway.StartAttach()

	const cycles = 3
	eventually(t, "three attach cycles to end in a backoff", func() bool { return recorder.entryCount() >= cycles })
	turnedAway.Stop()
	entries, dialedPorts := recorder.firstEntries(cycles)

	// Each cycle dials the cached candidates and then the seed.
	wantDialsSoFar := []int{1, 1 + MaxGoodbyeAlternatives + 1, 1 + 2*(MaxGoodbyeAlternatives+1)}
	for cycle, entry := range entries {
		if entry.cachedCandidates != MaxGoodbyeAlternatives || entry.dialsSoFar != wantDialsSoFar[cycle] {
			t.Errorf("cycle %d ended with %d cached candidates and %d dials so far; want %d candidates and %d dials (each goodbye named %d)",
				cycle+1, entry.cachedCandidates, entry.dialsSoFar, MaxGoodbyeAlternatives, wantDialsSoFar[cycle], alternativesPerGoodbye)
		}
	}
	// Cycle 3 dialed the first names of the second goodbye, in order.
	if len(dialedPorts) != wantDialsSoFar[2] {
		t.Fatalf("%d dials over %d cycles, want %d: %v", len(dialedPorts), cycles, wantDialsSoFar[2], dialedPorts)
	}
	thirdCycleDials := dialedPorts[wantDialsSoFar[1]:]
	for position, alternative := range namedAlternatives(2, MaxGoodbyeAlternatives) {
		if position >= len(thirdCycleDials) || thirdCycleDials[position] != alternative.HTTPPort {
			t.Fatalf("cycle 3 dialed ports %v, want the first %d alternatives of the second goodbye (ports 2001 up) and then the seed (%d)",
				thirdCycleDials, MaxGoodbyeAlternatives, seedPort)
		}
	}
}

// TestGoodbyeAlternativesAreBoundedWhereverTheGoodbyeArrives checks the
// same bound on the two paths that already kept a goodbye's alternatives:
// a goodbye right after the welcome, and a goodbye from the parent.
func TestGoodbyeAlternativesAreBoundedWhereverTheGoodbyeArrives(t *testing.T) {
	const alternativesPerGoodbye = 40
	oversizedGoodbye := ws.GoodbyePayload{Reason: "shutdown", AlternativeParents: namedAlternatives(1, alternativesPerGoodbye)}
	countNamed := func(alternatives []ws.AlternativeParent) int {
		named := 0
		for _, alternative := range alternatives {
			if alternative.HTTPPort >= 1001 && alternative.HTTPPort <= 1000+alternativesPerGoodbye {
				named++
			}
		}
		return named
	}

	t.Run("goodbye right after the welcome", func(t *testing.T) {
		substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
		defer substrate.Stop()
		substrateAccepted := make(chan *ws.Connection, 1)
		substrateServer := httptest.NewServer(ws.Handler("", nil, func(connection *ws.Connection) {
			wireHelloHandler(connection, substrate)
			substrateAccepted <- connection
		}))
		defer substrateServer.Close()
		substrateURL, _ := url.Parse(substrateServer.URL)
		substratePort, _ := strconv.Atoi(substrateURL.Port())

		transient := NewManager(
			makeNode("transient-1", func(local *gossip.Node) { local.Address = "10.0.0.2" }),
			&fakePeerer{}, Options{Inbound: InboundFalse})
		defer transient.Stop()
		transient.afterWelcome = func(transientSide *ws.Connection) {
			substrateSide := <-substrateAccepted
			if err := substrateSide.SendAttachment(ws.AttachmentTypeGoodbye, oversizedGoodbye); err != nil {
				t.Errorf("send goodbye: %v", err)
			}
			substrateSide.Close(1001, "shutting down")
			transientSide.Wait()
		}
		transientConnection, err := ws.ConnectToSubstrate(context.Background(), substrateURL.Hostname(), substratePort, "", 5*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		if _, err := transient.Attach(context.Background(), transientConnection); err == nil {
			t.Fatalf("attach succeeded, but the substrate said goodbye right after its welcome")
		}
		if named := countNamed(transient.LastKnownAlternatives()); named != MaxGoodbyeAlternatives {
			t.Fatalf("the transient kept %d of the goodbye's %d alternatives, want %d",
				named, alternativesPerGoodbye, MaxGoodbyeAlternatives)
		}
	})

	t.Run("goodbye from the parent", func(t *testing.T) {
		substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
		defer substrate.Stop()
		substrateAccepted := make(chan *ws.Connection, 1)
		substrateServer := httptest.NewServer(ws.Handler("", nil, func(connection *ws.Connection) {
			wireHelloHandler(connection, substrate)
			substrateAccepted <- connection
		}))
		defer substrateServer.Close()
		substrateURL, _ := url.Parse(substrateServer.URL)
		substratePort, _ := strconv.Atoi(substrateURL.Port())

		recorder := &backoffRecorder{}
		transient := NewManager(
			makeNode("transient-1", func(local *gossip.Node) { local.Address = "10.0.0.2" }),
			&fakePeerer{}, Options{Inbound: InboundFalse, Dialer: recorder.dialer()})
		defer transient.Stop()
		shortenBackoff(transient)
		recorder.install(transient)
		transientConnection, err := ws.ConnectToSubstrate(context.Background(), substrateURL.Hostname(), substratePort, "", 5*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		if _, err := transient.Attach(context.Background(), transientConnection); err != nil {
			t.Fatalf("attach: %v", err)
		}
		substrateSide := <-substrateAccepted
		if err := substrateSide.SendAttachment(ws.AttachmentTypeGoodbye, oversizedGoodbye); err != nil {
			t.Fatalf("send goodbye: %v", err)
		}
		eventually(t, "the attach loop to run out of candidates", func() bool { return recorder.entryCount() >= 1 })
		transient.Stop()
		entries, dialedPorts := recorder.firstEntries(1)
		// The welcome topology named only the substrate itself, on a port
		// outside the goodbye's range, and there are no seeds.
		named := 0
		for _, port := range dialedPorts {
			if port >= 1001 && port <= 1000+alternativesPerGoodbye {
				named++
			}
		}
		if named != MaxGoodbyeAlternatives {
			t.Fatalf("the transient dialed %d of the goodbye's %d alternatives before its first backoff (%d dials: %v), want %d",
				named, alternativesPerGoodbye, entries[0].dialsSoFar, dialedPorts, MaxGoodbyeAlternatives)
		}
	})
}

// TestUsableGoodbyeAlternatives pins what a transient checks about the
// alternatives in a goodbye: that each can be dialed at all, and how many.
func TestUsableGoodbyeAlternatives(t *testing.T) {
	offered := []ws.AlternativeParent{
		{ID: "no-address", Address: "", HTTPPort: 8080},
		{ID: "no-port", Address: "10.0.0.5"},
		{ID: "negative-port", Address: "10.0.0.5", HTTPPort: -1},
		{ID: "port-too-large", Address: "10.0.0.5", HTTPPort: 65536},
	}
	offered = append(offered, namedAlternatives(1, MaxGoodbyeAlternatives+5)...)
	usable := usableGoodbyeAlternatives(offered)
	if len(usable) != MaxGoodbyeAlternatives {
		t.Fatalf("%d usable alternatives, want %d", len(usable), MaxGoodbyeAlternatives)
	}
	for position, alternative := range usable {
		if want := fmt.Sprintf("goodbye-1-alternative-%d", position); alternative.ID != want {
			t.Fatalf("usable alternative %d is %q, want %q: unusable entries are dropped and the order kept", position, alternative.ID, want)
		}
	}
	if kept := usableGoodbyeAlternatives(offered[:4]); len(kept) != 0 {
		t.Fatalf("kept %+v from alternatives that cannot be dialed", kept)
	}
	if kept := usableGoodbyeAlternatives(nil); len(kept) != 0 {
		t.Fatalf("kept %+v from no alternatives", kept)
	}
}

// TestGoodbyeWithNothingToFollowFailsTheHandshakeAsBefore: a goodbye with
// no welcome that names nobody, names nobody dialable, or does not decode
// leaves the transient where it was before CLO-886. The handshake fails,
// nothing is cached, and the loop backs off and dials its seed again.
func TestGoodbyeWithNothingToFollowFailsTheHandshakeAsBefore(t *testing.T) {
	goodbyes := map[string]any{
		"no alternatives": ws.GoodbyePayload{Reason: "at capacity"},
		"alternatives that cannot be dialed": ws.GoodbyePayload{Reason: "at capacity", AlternativeParents: []ws.AlternativeParent{
			{ID: "no-address", HTTPPort: 8080},
			{ID: "no-port", Address: "10.0.0.5"},
			{ID: "port-too-large", Address: "10.0.0.5", HTTPPort: 70000},
		}},
		"alternatives that are not a list": map[string]any{"reason": "at capacity", "alternative_parents": "10.0.0.5:8080"},
	}
	for name, goodbye := range goodbyes {
		t.Run(name, func(t *testing.T) {
			seedAddress, seedPort := goodbyeServer(t, func() any { return goodbye })
			recorder := &backoffRecorder{}
			turnedAway := NewManager(
				makeNode("turned-away", func(local *gossip.Node) { local.Address = "10.0.0.2" }),
				&fakePeerer{}, Options{Inbound: InboundFalse, Dialer: recorder.dialer(seedPort)})
			defer turnedAway.Stop()
			shortenBackoff(turnedAway)
			recorder.install(turnedAway)
			turnedAway.SetSeedProvider(func() []string { return []string{seedAddress + ":" + strconv.Itoa(seedPort)} })
			turnedAway.StartAttach()

			const cycles = 3
			eventually(t, "three attach cycles to end in a backoff", func() bool { return recorder.entryCount() >= cycles })
			turnedAway.Stop()
			entries, dialedPorts := recorder.firstEntries(cycles)
			for cycle, entry := range entries {
				if entry.dialsSoFar != cycle+1 || entry.cachedCandidates != 0 {
					t.Errorf("cycle %d ended with %d dials so far and %d cached candidates, want %d dials and nothing cached",
						cycle+1, entry.dialsSoFar, entry.cachedCandidates, cycle+1)
				}
			}
			for _, port := range dialedPorts {
				if port != seedPort {
					t.Fatalf("dialed ports %v, want only the seed (%d)", dialedPorts, seedPort)
				}
			}
		})
	}
}
