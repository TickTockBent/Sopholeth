package tree

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// Heartbeat intervals for these tests. A silent peer's teardown is counted
// in ticks, so a short interval is safe on a loaded machine. A healthy
// peer's survival depends on pongs being handled within MaxMissedPongs
// intervals, so those tests use a longer one.
const (
	silentPeerTestInterval  = 25 * time.Millisecond
	healthyPeerTestInterval = 100 * time.Millisecond
	healthyPeerPingsToCount = 3 * (ws.MaxMissedPongs + 1)
)

// rawPeer is the far end of an attachment played by a bare gorilla socket.
// It reads until the socket ends, counting the pings it is sent and, if
// told to, answering them.
type rawPeer struct {
	pingsReceived atomic.Int32
	// ended is closed when the socket ends; frames and closeCode are set
	// before that.
	ended  chan struct{}
	frames []ws.AttachmentType
	// closeCode is the close frame's code; gorilla reports 1006 when the
	// socket ended without one, and 0 means some other read error.
	closeCode int
}

func startRawPeer(raw *websocket.Conn, answerPings bool) *rawPeer {
	peer := &rawPeer{ended: make(chan struct{})}
	raw.SetPingHandler(func(appData string) error {
		peer.pingsReceived.Add(1)
		if answerPings {
			_ = raw.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(time.Second))
		}
		return nil
	})
	go func() {
		defer close(peer.ended)
		for {
			_, data, err := raw.ReadMessage()
			if err != nil {
				var closeErr *websocket.CloseError
				if errors.As(err, &closeErr) {
					peer.closeCode = closeErr.Code
				}
				return
			}
			var envelope ws.AttachmentMessage
			if json.Unmarshal(data, &envelope) == nil {
				peer.frames = append(peer.frames, envelope.Type)
			}
		}
	}()
	return peer
}

func (p *rawPeer) waitEnded(t *testing.T, what string) {
	t.Helper()
	select {
	case <-p.ended:
	case <-time.After(15 * time.Second):
		t.Fatalf("%s: socket still open after 15s", what)
	}
}

func (p *rawPeer) sawFrame(frameType ws.AttachmentType) bool {
	for _, seen := range p.frames {
		if seen == frameType {
			return true
		}
	}
	return false
}

// eventually polls condition for up to 10s.
func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitJoined fails unless conn is closed and all its goroutines exit.
func waitJoined(t *testing.T, conn *ws.Connection, what string) {
	t.Helper()
	joined := make(chan struct{})
	go func() {
		conn.Wait()
		close(joined)
	}()
	select {
	case <-joined:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: connection goroutines still running", what)
	}
	if !conn.IsClosed() {
		t.Fatalf("%s: connection not closed", what)
	}
}

// TestSubstrateEvictsChildThatStopsAnsweringPings pins #140: the substrate
// runs the heartbeat on an attached child, so a child that completes the
// handshake and then answers no pings (a half-open socket looks the same) is
// removed from the children map and its socket closed once MaxMissedPongs
// pings have gone unanswered. Before this the substrate never pinged a child
// and held it until the OS gave up on the TCP flow.
func TestSubstrateEvictsChildThatStopsAnsweringPings(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{
		Inbound: InboundTrue, MaxChildren: DefaultMaxChildren, HeartbeatInterval: silentPeerTestInterval,
	})
	defer substrate.Stop()
	srv, accepted := adoptingSubstrate(t, substrate)

	childRaw := dialRaw(t, srv)
	childServerSide := receiveAccepted(t, accepted)
	child := startRawPeer(childRaw, false)

	heartbeatStartsAfter := time.Now()
	sendHello(t, childRaw, "transient-1")
	child.waitEnded(t, "silent child")

	earliest := time.Duration(ws.MaxMissedPongs+1) * silentPeerTestInterval
	if elapsed := time.Since(heartbeatStartsAfter); elapsed < earliest {
		t.Fatalf("child dropped after %v, before the %v bound", elapsed, earliest)
	}
	if !child.sawFrame(ws.AttachmentTypeWelcome) {
		t.Fatalf("child frames %v: it was never welcomed, so this did not test an attached child", child.frames)
	}
	if got := child.pingsReceived.Load(); got != ws.MaxMissedPongs {
		t.Fatalf("silent child received %d pings, want exactly %d", got, ws.MaxMissedPongs)
	}
	if child.closeCode != websocket.CloseAbnormalClosure {
		t.Fatalf("close code %d, want %d: a silent peer is terminated without a close frame",
			child.closeCode, websocket.CloseAbnormalClosure)
	}
	eventually(t, "child removed from the children map", func() bool { return !substrate.HasChild("transient-1") })
	waitJoined(t, childServerSide, "evicted child")
}

// TestSubstrateKeepsIdleChildThatAnswersPings is the healthy case: a child
// that sends nothing after hello but answers pings stays attached.
func TestSubstrateKeepsIdleChildThatAnswersPings(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{
		Inbound: InboundTrue, MaxChildren: DefaultMaxChildren, HeartbeatInterval: healthyPeerTestInterval,
	})
	defer substrate.Stop()
	srv, accepted := adoptingSubstrate(t, substrate)

	childRaw := dialRaw(t, srv)
	childServerSide := receiveAccepted(t, accepted)
	child := startRawPeer(childRaw, true)
	sendHello(t, childRaw, "transient-1")

	deadline := time.Now().Add(30 * time.Second)
	for child.pingsReceived.Load() < healthyPeerPingsToCount {
		select {
		case <-child.ended:
			t.Fatalf("idle child dropped after answering %d pings", child.pingsReceived.Load())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d pings arrived in 30s", child.pingsReceived.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !substrate.HasChild("transient-1") || childServerSide.IsClosed() {
		t.Fatal("a child that answered every ping was evicted")
	}
}

// rawSubstrate serves /v1/ws with a bare gorilla socket that answers a hello
// with a welcome and then plays rawPeer. Each accepted peer is sent on the
// returned channel.
func rawSubstrate(t *testing.T, answerPings bool) (*httptest.Server, <-chan *rawPeer) {
	t.Helper()
	peers := make(chan *rawPeer, 4)
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		t.Cleanup(func() { _ = raw.Close() })
		if _, _, err := raw.ReadMessage(); err != nil { // the hello
			return
		}
		welcomePayload, _ := json.Marshal(ws.WelcomePayload{
			YourPosition: ws.WirePosition{Depth: 1, ParentID: "raw-substrate"},
		})
		welcomeFrame, _ := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeWelcome, Payload: welcomePayload})
		if err := raw.WriteMessage(websocket.TextMessage, welcomeFrame); err != nil {
			return
		}
		peers <- startRawPeer(raw, answerPings)
	}))
	t.Cleanup(srv.Close)
	return srv, peers
}

func attachTransient(t *testing.T, srv *httptest.Server, heartbeatInterval time.Duration) (*Manager, *ws.Connection) {
	t.Helper()
	serverURL, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(serverURL.Port())
	transient := NewManager(
		makeNode("transient-1", func(n *gossip.Node) { n.Address = "10.0.0.1" }),
		&fakePeerer{},
		Options{Inbound: InboundFalse, HeartbeatInterval: heartbeatInterval},
	)
	t.Cleanup(transient.Stop)
	conn, err := ws.ConnectToSubstrate(context.Background(), serverURL.Hostname(), port, "", 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := transient.Attach(context.Background(), conn); err != nil {
		t.Fatalf("attach: %v", err)
	}
	return transient, conn
}

// TestTransientDropsParentThatStopsAnsweringPings is the transient's half:
// Attach itself starts the heartbeat (it used to be started only by the
// reattach loop), and a parent that answers no pings is dropped on the same
// bound, clearing Parent so the reattach loop can look elsewhere.
func TestTransientDropsParentThatStopsAnsweringPings(t *testing.T) {
	srv, parents := rawSubstrate(t, false)
	heartbeatStartsAfter := time.Now()
	transient, conn := attachTransient(t, srv, silentPeerTestInterval)
	parent := <-parents

	parent.waitEnded(t, "silent parent")
	earliest := time.Duration(ws.MaxMissedPongs+1) * silentPeerTestInterval
	if elapsed := time.Since(heartbeatStartsAfter); elapsed < earliest {
		t.Fatalf("parent dropped after %v, before the %v bound", elapsed, earliest)
	}
	if got := parent.pingsReceived.Load(); got != ws.MaxMissedPongs {
		t.Fatalf("silent parent received %d pings, want exactly %d", got, ws.MaxMissedPongs)
	}
	eventually(t, "Parent cleared", func() bool { return transient.Parent() == nil })
	waitJoined(t, conn, "dropped parent")
}

// TestTransientKeepsIdleParentThatAnswersPings: a parent that sends nothing
// after welcome but answers pings stays the parent.
func TestTransientKeepsIdleParentThatAnswersPings(t *testing.T) {
	srv, parents := rawSubstrate(t, true)
	transient, conn := attachTransient(t, srv, healthyPeerTestInterval)
	parent := <-parents

	deadline := time.Now().Add(30 * time.Second)
	for parent.pingsReceived.Load() < healthyPeerPingsToCount {
		if conn.IsClosed() {
			t.Fatalf("idle parent dropped after answering %d pings", parent.pingsReceived.Load())
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d pings arrived in 30s", parent.pingsReceived.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if transient.Parent() != conn || conn.IsClosed() {
		t.Fatal("a parent that answered every ping was dropped")
	}
}

// TestNoHeartbeatBeforeAcceptedHello checks which connections get a
// heartbeat: only an accepted child. A redirected hello and a connection
// that never says hello are closed by their own timers and are never pinged,
// even with a heartbeat interval far shorter than those timers.
func TestNoHeartbeatBeforeAcceptedHello(t *testing.T) {
	t.Run("redirected hello", func(t *testing.T) {
		substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{
			Inbound: InboundTrue, MaxChildren: 0, HeartbeatInterval: 5 * time.Millisecond,
		})
		defer substrate.Stop()
		srv, accepted := adoptingSubstrate(t, substrate)
		rejectedRaw := dialRaw(t, srv)
		rejectedServerSide := receiveAccepted(t, accepted)
		rejected := startRawPeer(rejectedRaw, false)
		sendHello(t, rejectedRaw, "transient-1")

		rejected.waitEnded(t, "redirected connection")
		if !rejected.sawFrame(ws.AttachmentTypeGoodbye) || rejected.closeCode != websocket.CloseNormalClosure {
			t.Fatalf("frames %v, close code %d; want a goodbye and then close %d",
				rejected.frames, rejected.closeCode, websocket.CloseNormalClosure)
		}
		if got := rejected.pingsReceived.Load(); got != 0 {
			t.Fatalf("a redirected connection was pinged %d times", got)
		}
		waitJoined(t, rejectedServerSide, "redirected connection")
	})
	t.Run("no hello", func(t *testing.T) {
		substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{
			Inbound: InboundTrue, MaxChildren: DefaultMaxChildren,
			HelloTimeout: 200 * time.Millisecond, HeartbeatInterval: 5 * time.Millisecond,
		})
		defer substrate.Stop()
		srv, accepted := adoptingSubstrate(t, substrate)
		silentRaw := dialRaw(t, srv)
		silentServerSide := receiveAccepted(t, accepted)
		silent := startRawPeer(silentRaw, false)

		silent.waitEnded(t, "connection that never said hello")
		if silent.closeCode != websocket.CloseProtocolError {
			t.Fatalf("close code %d, want %d (no hello)", silent.closeCode, websocket.CloseProtocolError)
		}
		if got := silent.pingsReceived.Load(); got != 0 {
			t.Fatalf("a connection that never said hello was pinged %d times", got)
		}
		waitJoined(t, silentServerSide, "connection that never said hello")
	})
}
