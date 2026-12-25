package tree

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/websocket"

	"sopholeth/internal/transport/ws"
)

// These tests pin the substrate half of #178: which hellos HandleHello
// refuses, ignores or lets replace an older connection, and that none of
// them leaves a socket or goroutine behind. The child is always a bare
// gorilla socket sending hand-built frames.

func countFrames(frames []ws.AttachmentType, wanted ws.AttachmentType) int {
	count := 0
	for _, frameType := range frames {
		if frameType == wanted {
			count++
		}
	}
	return count
}

// TestHandleHelloRefusesEmptyNodeID: a hello with no node ID used to be
// registered as children[""]. It is closed with 1003 like a hello that does
// not decode, gets no welcome, and never enters the children map.
func TestHandleHelloRefusesEmptyNodeID(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer substrate.Stop()
	srv, accepted := adoptingSubstrate(t, substrate)

	raw := dialRaw(t, srv)
	serverSide := receiveAccepted(t, accepted)
	peer := startRawPeer(raw, true)
	sendHello(t, raw, "")

	peer.waitEnded(t, "hello with an empty node ID")
	if peer.closeCode != websocket.CloseUnsupportedData {
		t.Fatalf("close code %d, want %d", peer.closeCode, websocket.CloseUnsupportedData)
	}
	if peer.sawFrame(ws.AttachmentTypeWelcome) {
		t.Fatal("a hello with an empty node ID was welcomed")
	}
	waitJoined(t, serverSide, "refused connection")
	if substrate.ChildCount() != 0 || substrate.HasChild("") {
		t.Fatalf("children after an empty-ID hello: %d (has \"\": %v), want none", substrate.ChildCount(), substrate.HasChild(""))
	}
}

// TestDuplicateNodeIDReplacesOlderConnection: a second connection that says
// hello with a node ID already attached takes the place of the first, and
// the first is closed with 1000 "replaced" and joined. It used to stay open,
// unmapped and unowned. The substrate is at capacity (MaxChildren 1), which
// must not stop a replacement, and the displaced connection's close handler
// must not remove the new entry.
func TestDuplicateNodeIDReplacesOlderConnection(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: 1})
	defer substrate.Stop()
	srv, accepted := adoptingSubstrate(t, substrate)

	firstRaw := dialRaw(t, srv)
	firstServerSide := receiveAccepted(t, accepted)
	firstPeer := startRawPeer(firstRaw, true)
	type closeReport struct {
		code   int
		reason string
	}
	firstClosedWith := make(chan closeReport, 1)
	firstServerSide.AddCloseHandler(func(code int, reason string) { firstClosedWith <- closeReport{code, reason} })
	sendHello(t, firstRaw, "same-id")
	eventually(t, "first connection attached", func() bool { return substrate.Children()["same-id"] == firstServerSide })

	secondRaw := dialRaw(t, srv)
	secondServerSide := receiveAccepted(t, accepted)
	secondPeer := startRawPeer(secondRaw, true)
	sendHello(t, secondRaw, "same-id")

	firstPeer.waitEnded(t, "displaced connection")
	if firstPeer.closeCode != websocket.CloseNormalClosure {
		t.Fatalf("displaced connection close code %d, want %d", firstPeer.closeCode, websocket.CloseNormalClosure)
	}
	if firstPeer.sawFrame(ws.AttachmentTypeGoodbye) {
		t.Fatal("displaced connection was sent a goodbye; it should just be closed")
	}
	waitJoined(t, firstServerSide, "displaced connection")
	select {
	case got := <-firstClosedWith:
		if want := (closeReport{websocket.CloseNormalClosure, "replaced"}); got != want {
			t.Fatalf("displaced connection's close handlers got %+v, want %+v", got, want)
		}
	default:
		t.Fatal("displaced connection is joined but its close handler never ran")
	}

	// The displaced connection's close handlers have all run (it is joined).
	// The newcomer must still be the child.
	if got := substrate.Children(); len(got) != 1 || got["same-id"] != secondServerSide {
		t.Fatalf("children after replacement: %d entries, newcomer registered: %v", len(got), got["same-id"] == secondServerSide)
	}
	if secondServerSide.IsClosed() {
		t.Fatal("the replacing connection was closed")
	}

	// The count is still 1 of 1: a different node is turned away.
	thirdRaw := dialRaw(t, srv)
	receiveAccepted(t, accepted)
	thirdPeer := startRawPeer(thirdRaw, true)
	sendHello(t, thirdRaw, "another-id")
	thirdPeer.waitEnded(t, "connection over capacity")
	if !thirdPeer.sawFrame(ws.AttachmentTypeGoodbye) || thirdPeer.sawFrame(ws.AttachmentTypeWelcome) {
		t.Fatalf("a third node at capacity got frames %v, want a goodbye and no welcome", thirdPeer.frames)
	}

	_ = secondRaw.Close()
	secondPeer.waitEnded(t, "replacing connection")
	if got := countFrames(secondPeer.frames, ws.AttachmentTypeWelcome); got != 1 {
		t.Fatalf("replacing connection got %d welcomes, want 1", got)
	}
	eventually(t, "replacing connection detached", func() bool { return substrate.ChildCount() == 0 })
	waitJoined(t, secondServerSide, "replacing connection")
}

// unguardedSubstrate serves /v1/ws and passes every hello frame straight to
// HandleHello, with no first-hello-only guard and no AdoptInbound, so the
// manager's own handling is what the test sees. A goodbye frame from the
// client is not a hello: the server reports it on markers, which tells the
// test that every frame sent before it has been handled.
func unguardedSubstrate(t *testing.T, mgr *Manager) (srv *httptest.Server, accepted <-chan *ws.Connection, markers <-chan struct{}) {
	t.Helper()
	acceptedConnections := make(chan *ws.Connection, 8)
	markerSeen := make(chan struct{}, 8)
	srv = httptest.NewServer(ws.Handler("", nil, func(conn *ws.Connection) {
		wireHelloHandler(conn, mgr)
		conn.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
			if msg.Type == ws.AttachmentTypeGoodbye {
				markerSeen <- struct{}{}
			}
		})
		acceptedConnections <- conn
	}))
	t.Cleanup(srv.Close)
	return srv, acceptedConnections, markerSeen
}

func sendMarker(t *testing.T, raw *websocket.Conn) {
	t.Helper()
	frame, _ := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeGoodbye, Payload: json.RawMessage(`{}`)})
	if err := raw.WriteMessage(websocket.TextMessage, frame); err != nil {
		t.Fatalf("send marker: %v", err)
	}
}

func waitMarker(t *testing.T, markers <-chan struct{}) {
	t.Helper()
	eventually(t, "the substrate to handle every frame sent so far", func() bool {
		select {
		case <-markers:
			return true
		default:
			return false
		}
	})
}

// TestRepeatedHelloOnAttachedConnectionIsIgnored: more hellos on a
// connection that is already a child, under a new node ID and under the old
// one, change nothing. They used to run HandleHello again: a new ID
// registered the one connection as a second child (and it then received
// every write twice), and each repeat sent another welcome and stacked
// another close handler.
func TestRepeatedHelloOnAttachedConnectionIsIgnored(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer substrate.Stop()
	srv, accepted, markers := unguardedSubstrate(t, substrate)

	raw := dialRaw(t, srv)
	serverSide := receiveAccepted(t, accepted)
	peer := startRawPeer(raw, true)

	sendHello(t, raw, "child-a")
	sendHello(t, raw, "child-b")
	sendHello(t, raw, "child-a")
	sendHello(t, raw, "")
	sendMarker(t, raw)
	waitMarker(t, markers)

	if got := substrate.Children(); len(got) != 1 || got["child-a"] != serverSide {
		t.Fatalf("children after repeated hellos: %d entries (child-a registered: %v, child-b registered: %v), want child-a only",
			len(got), got["child-a"] == serverSide, got["child-b"] != nil)
	}
	if got := serverSide.RemoteNodeID(); got != "child-a" {
		t.Fatalf("connection renamed to %q by a repeated hello", got)
	}
	if serverSide.IsClosed() {
		t.Fatal("a repeated hello closed the connection")
	}

	_ = raw.Close()
	peer.waitEnded(t, "child")
	if got := countFrames(peer.frames, ws.AttachmentTypeWelcome); got != 1 {
		t.Fatalf("child got %d welcomes, want 1", got)
	}
	eventually(t, "child detached", func() bool { return substrate.ChildCount() == 0 })
	waitJoined(t, serverSide, "child connection")
}

// TestStopJoinsDisplacedConnection: a connection that was replaced is no
// longer in the children map, and here it has no AdoptInbound supervisor
// either. Stop must still not return before it is closed and its goroutines
// have exited.
func TestStopJoinsDisplacedConnection(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer substrate.Stop()
	srv, accepted, markers := unguardedSubstrate(t, substrate)

	firstRaw := dialRaw(t, srv)
	firstServerSide := receiveAccepted(t, accepted)
	sendHello(t, firstRaw, "same-id")
	sendMarker(t, firstRaw)
	waitMarker(t, markers)

	secondRaw := dialRaw(t, srv)
	secondServerSide := receiveAccepted(t, accepted)
	sendHello(t, secondRaw, "same-id")
	sendMarker(t, secondRaw)
	waitMarker(t, markers)

	substrate.Stop()
	assertJoined(t, firstServerSide, "displaced connection")
	assertJoined(t, secondServerSide, "replacing connection")
}
