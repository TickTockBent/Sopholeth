package tree

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// These tests pin the transient half of #178. attach used to swap a
// temporary close/goodbye handler pair for a long-lived pair once the
// welcome arrived, and a close or goodbye that landed between the two ran no
// handler: the dead connection became the parent and stayed the parent, with
// no reattach, and a goodbye's alternatives were lost. The afterWelcome hook
// puts the event at exactly that point.

func newHandshakeTransient(t *testing.T) *Manager {
	t.Helper()
	transient := NewManager(
		makeNode("transient-1", func(n *gossip.Node) { n.Address = "10.0.0.1" }),
		&fakePeerer{},
		Options{Inbound: InboundFalse},
	)
	t.Cleanup(transient.Stop)
	return transient
}

func dialSubstrate(t *testing.T, srv *httptest.Server) *ws.Connection {
	t.Helper()
	serverURL, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(serverURL.Port())
	conn, err := ws.ConnectToSubstrate(context.Background(), serverURL.Hostname(), port, "", 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close(websocket.CloseNormalClosure, "") })
	return conn
}

func reattachRunning(m *Manager) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reattachInFlight
}

// TestAttachRefusesParentThatClosedAfterWelcome closes the connection
// between the welcome and the point where it would become the parent, three
// ways. Attach must fail, and the manager must be left with no parent: a
// failed Attach is the caller's to retry, so no reattach loop is started
// behind its back either.
func TestAttachRefusesParentThatClosedAfterWelcome(t *testing.T) {
	cases := map[string]func(substrateSide, transientSide *ws.Connection){
		// The close handler has run by the time attach carries on.
		"substrate closes, close handler has run": func(substrateSide, transientSide *ws.Connection) {
			substrateSide.Close(websocket.CloseGoingAway, "shutting down")
			transientSide.Wait()
		},
		"substrate drops the socket, close handler has run": func(substrateSide, transientSide *ws.Connection) {
			substrateSide.Terminate()
			transientSide.Wait()
		},
		// Closed, but the close handler may not have run yet.
		"closed locally, close handler still to run": func(_, transientSide *ws.Connection) {
			transientSide.Terminate()
		},
	}
	for name, closeAfterWelcome := range cases {
		t.Run(name, func(t *testing.T) {
			substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
			defer substrate.Stop()
			srv, accepted := adoptingSubstrate(t, substrate)

			transient := newHandshakeTransient(t)
			conn := dialSubstrate(t, srv)
			substrateSide := receiveAccepted(t, accepted)
			transient.afterWelcome = func(transientSide *ws.Connection) {
				closeAfterWelcome(substrateSide, transientSide)
			}

			welcome, err := transient.Attach(context.Background(), conn)
			if err == nil {
				t.Errorf("Attach succeeded (welcome %+v) on a connection that closed before it could become the parent", welcome)
			}
			conn.Wait()
			if parent := transient.Parent(); parent != nil {
				t.Fatalf("parent is set to a connection that is closed (IsClosed: %v)", parent.IsClosed())
			}
			if reattachRunning(transient) {
				t.Fatal("a failed Attach started the reattach loop")
			}
		})
	}
}

// TestAttachKeepsAlternativesFromGoodbyeRightAfterWelcome: the substrate
// welcomes the transient and then, before the transient has made it the
// parent, says goodbye with alternatives and closes. Attach fails, no parent
// is set, and the goodbye's alternatives are kept at the front of the cache
// the reattach loop reads, ahead of what the welcome's topology offered.
func TestAttachKeepsAlternativesFromGoodbyeRightAfterWelcome(t *testing.T) {
	substratePeers := &fakePeerer{}
	substratePeers.Add(makeNode("known-peer", func(n *gossip.Node) { n.Address = "10.0.0.7"; n.Inbound = "true" }))
	substrate := NewManager(makeNode("substrate-1"), substratePeers, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer substrate.Stop()
	srv, accepted := adoptingSubstrate(t, substrate)

	transient := newHandshakeTransient(t)
	conn := dialSubstrate(t, srv)
	substrateSide := receiveAccepted(t, accepted)
	goodbyeAlternative := ws.AlternativeParent{ID: "goodbye-alternative", Address: "10.0.0.9", HTTPPort: 8080, Enclave: "default"}
	transient.afterWelcome = func(transientSide *ws.Connection) {
		goodbye := ws.GoodbyePayload{Reason: "shutdown", AlternativeParents: []ws.AlternativeParent{goodbyeAlternative}}
		if err := substrateSide.SendAttachment(ws.AttachmentTypeGoodbye, goodbye); err != nil {
			t.Errorf("send goodbye: %v", err)
		}
		substrateSide.Close(websocket.CloseGoingAway, "shutting down")
		// Frames are handled in order, so once the read loop has ended the
		// goodbye has been handled too.
		transientSide.Wait()
	}

	if _, err := transient.Attach(context.Background(), conn); err == nil {
		t.Error("Attach succeeded although the substrate said goodbye and closed")
	}
	if transient.Parent() != nil {
		t.Fatal("parent is set to a substrate that said goodbye and closed")
	}
	cached := transient.LastKnownAlternatives()
	if len(cached) == 0 || cached[0] != goodbyeAlternative {
		t.Fatalf("cached alternatives %+v, want the goodbye's alternative first", cached)
	}
	cachedIDs := make(map[string]bool, len(cached))
	for _, alternative := range cached {
		cachedIDs[alternative.ID] = true
	}
	if !cachedIDs["known-peer"] {
		t.Fatalf("cached alternatives %+v lost the welcome's topology", cached)
	}
}

// TestMergeAlternativesKeepsFirstAndDropsRepeats covers the helper that
// builds that cache.
func TestMergeAlternativesKeepsFirstAndDropsRepeats(t *testing.T) {
	fromGoodbye := []ws.AlternativeParent{
		{ID: "a", Address: "10.0.0.1", HTTPPort: 8080},
		{ID: "b", Address: "10.0.0.2", HTTPPort: 8080},
	}
	fromTopology := []ws.AlternativeParent{
		{ID: "b-under-another-name", Address: "10.0.0.2", HTTPPort: 8080},
		{ID: "c", Address: "10.0.0.2", HTTPPort: 8081},
	}
	merged := mergeAlternatives(fromGoodbye, fromTopology)
	wantIDs := []string{"a", "b", "c"}
	if len(merged) != len(wantIDs) {
		t.Fatalf("merged %+v, want IDs %v", merged, wantIDs)
	}
	for position, wantID := range wantIDs {
		if merged[position].ID != wantID {
			t.Fatalf("merged %+v, want IDs %v", merged, wantIDs)
		}
	}
}

// TestParentClosingRightAfterWelcomeNeverStaysParent has no hook: a raw
// substrate sends the welcome and closes the socket straight away, so the
// close races the rest of attach wherever the scheduler puts it. Whichever
// side of activation it lands on, the transient must not be left holding a
// closed parent: either Attach fails with no parent set, or it succeeds and
// the close handler then clears the parent.
func TestParentClosingRightAfterWelcomeNeverStaysParent(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer raw.Close()
		if _, _, err := raw.ReadMessage(); err != nil { // the hello
			return
		}
		welcomePayload, _ := json.Marshal(ws.WelcomePayload{YourPosition: ws.WirePosition{Depth: 1, ParentID: "raw-substrate"}})
		welcomeFrame, _ := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeWelcome, Payload: welcomePayload})
		_ = raw.WriteMessage(websocket.TextMessage, welcomeFrame)
	}))
	defer srv.Close()

	const attempts = 40
	for attempt := 0; attempt < attempts; attempt++ {
		transient := NewManager(
			makeNode("transient-1", func(n *gossip.Node) { n.Address = "10.0.0.1" }),
			&fakePeerer{},
			Options{Inbound: InboundFalse},
		)
		conn := dialSubstrate(t, srv)
		_, err := transient.Attach(context.Background(), conn)
		if err != nil {
			if transient.Parent() != nil {
				t.Fatalf("attempt %d: Attach failed (%v) but left a parent set", attempt, err)
			}
		} else {
			eventually(t, "the closed parent to be cleared", func() bool { return transient.Parent() == nil })
		}
		transient.Stop()
		conn.Close(websocket.CloseNormalClosure, "")
		waitJoined(t, conn, "parent connection")
	}
}
