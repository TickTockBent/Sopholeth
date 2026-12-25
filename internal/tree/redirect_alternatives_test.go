package tree

import (
	"context"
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
// It does not hold today (#147). A goodbye that answers a hello, with no
// welcome before it, fails the handshake in attach and its alternatives are
// dropped: the attach loop goes on to its next candidate, and with none left
// it backs off and dials the same full seed again, for as long as that seed
// stays full. A transient gets to another substrate only if that substrate
// is in its own seed list or in the topology of an earlier welcome. The
// alternatives of a goodbye are used in two cases only: from a parent the
// transient was already attached to, and (#178) when a welcome arrived just
// before the goodbye.
func TestRedirectedTransientFollowsGoodbyeAlternatives(t *testing.T) {
	t.Skip("known gap (#147): a transient redirected at its seed's child limit drops the goodbye's alternatives " +
		"and never dials them; with this skip removed the test fails with the dial record showing only the full seed")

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
