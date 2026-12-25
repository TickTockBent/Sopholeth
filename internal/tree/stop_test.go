package tree

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// adoptingSubstrate serves /v1/ws the way cmd/server does: every accepted
// connection is handed to the manager with AdoptInbound, and the first hello
// goes to HandleHello. Accepted server-side connections are sent on accepted.
func adoptingSubstrate(t *testing.T, mgr *Manager) (*httptest.Server, <-chan *ws.Connection) {
	t.Helper()
	accepted := make(chan *ws.Connection, 8)
	srv := httptest.NewServer(ws.Handler("", nil, func(conn *ws.Connection) {
		helloReceived := make(chan struct{})
		helloSeen := false
		conn.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
			if msg.Type != ws.AttachmentTypeHello || helloSeen {
				return
			}
			var hello ws.HelloPayload
			if err := json.Unmarshal(msg.Payload, &hello); err != nil {
				return
			}
			helloSeen = true
			close(helloReceived)
			mgr.HandleHello(conn, &hello)
		})
		mgr.AdoptInbound(conn, helloReceived)
		accepted <- conn
	}))
	t.Cleanup(srv.Close)
	return srv, accepted
}

func dialRaw(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws"
	dialer := &websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	raw, resp, err := dialer.Dial(wsURL, nil)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	return raw
}

func receiveAccepted(t *testing.T, accepted <-chan *ws.Connection) *ws.Connection {
	t.Helper()
	select {
	case conn := <-accepted:
		return conn
	case <-time.After(2 * time.Second):
		t.Fatal("substrate never accepted the connection")
		return nil
	}
}

// readFrames reads raw frames until the socket closes and returns the
// attachment types seen plus the close code. gorilla reports 1006 when the
// socket ended without a close frame; 0 means some other read error, such as
// the read deadline passing.
func readFrames(raw *websocket.Conn, timeout time.Duration) (types []ws.AttachmentType, closeCode int) {
	_ = raw.SetReadDeadline(time.Now().Add(timeout))
	for {
		_, data, err := raw.ReadMessage()
		if err != nil {
			if closeErr, ok := err.(*websocket.CloseError); ok {
				return types, closeErr.Code
			}
			return types, 0
		}
		var env ws.AttachmentMessage
		if json.Unmarshal(data, &env) == nil {
			types = append(types, env.Type)
		}
	}
}

func sendHello(t *testing.T, raw *websocket.Conn, nodeID string) {
	t.Helper()
	payload, _ := json.Marshal(ws.HelloPayload{NodeID: nodeID, Enclave: "default"})
	frame, _ := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeHello, Payload: payload})
	if err := raw.WriteMessage(websocket.TextMessage, frame); err != nil {
		t.Fatalf("send hello: %v", err)
	}
}

func assertJoined(t *testing.T, conn *ws.Connection, what string) {
	t.Helper()
	if !conn.IsClosed() {
		t.Fatalf("%s still open after Stop returned", what)
	}
	joined := make(chan struct{})
	go func() {
		conn.Wait()
		close(joined)
	}()
	select {
	case <-joined:
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("%s still has running goroutines after Stop returned", what)
	}
}

// TestStopClosesAndJoinsAdoptedConnections pins #142: Stop sends goodbye to
// a child and then closes it, closes an accepted connection that never sent
// hello, and returns only after both connections' goroutines have exited.
// HTTP Server.Shutdown does not own hijacked sockets, so nothing else would.
func TestStopClosesAndJoinsAdoptedConnections(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	srv, accepted := adoptingSubstrate(t, substrate)

	childRaw := dialRaw(t, srv)
	childServerSide := receiveAccepted(t, accepted)
	sendHello(t, childRaw, "transient-1")
	deadline := time.Now().Add(2 * time.Second)
	for substrate.ChildCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if substrate.ChildCount() != 1 {
		t.Fatalf("child never registered")
	}

	silentRaw := dialRaw(t, srv)
	silentServerSide := receiveAccepted(t, accepted)

	childFrames := make(chan []ws.AttachmentType, 1)
	childClose := make(chan int, 1)
	go func() {
		types, code := readFrames(childRaw, 5*time.Second)
		childFrames <- types
		childClose <- code
	}()
	silentClose := make(chan int, 1)
	go func() {
		_, code := readFrames(silentRaw, 5*time.Second)
		silentClose <- code
	}()

	substrate.Stop()

	assertJoined(t, childServerSide, "child connection")
	assertJoined(t, silentServerSide, "silent connection")
	if n := substrate.ChildCount(); n != 0 {
		t.Fatalf("ChildCount after Stop = %d, want 0", n)
	}

	types := <-childFrames
	if len(types) == 0 || types[len(types)-1] != ws.AttachmentTypeGoodbye {
		t.Fatalf("child frames %v, want goodbye last before the close", types)
	}
	if code := <-childClose; code != websocket.CloseGoingAway {
		t.Fatalf("child close code %d, want %d", code, websocket.CloseGoingAway)
	}
	if code := <-silentClose; code != websocket.CloseGoingAway {
		t.Fatalf("silent connection close code %d, want %d", code, websocket.CloseGoingAway)
	}
}

// TestAdoptInboundClosesSilentConnection checks the no-hello watchdog, now
// owned by the manager: an accepted connection that sends nothing is closed
// with 1002 once the hello timeout passes, and one that sends hello is not.
func TestAdoptInboundClosesSilentConnection(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{
		Inbound: InboundTrue, MaxChildren: DefaultMaxChildren, HelloTimeout: 150 * time.Millisecond,
	})
	defer substrate.Stop()
	srv, accepted := adoptingSubstrate(t, substrate)

	silentRaw := dialRaw(t, srv)
	silentServerSide := receiveAccepted(t, accepted)
	childRaw := dialRaw(t, srv)
	childServerSide := receiveAccepted(t, accepted)
	sendHello(t, childRaw, "transient-1")

	if _, code := readFrames(silentRaw, 2*time.Second); code != websocket.CloseProtocolError {
		t.Fatalf("silent connection close code %d, want %d (no hello)", code, websocket.CloseProtocolError)
	}
	select {
	case <-silentServerSide.Done():
	case <-time.After(time.Second):
		t.Fatal("silent connection still open on the server side")
	}

	time.Sleep(300 * time.Millisecond) // well past the hello timeout
	if childServerSide.IsClosed() {
		t.Fatal("a connection that sent hello was closed by the hello watchdog")
	}
}

// TestStopIsRepeatableAndConcurrent calls Stop from several goroutines and
// again afterwards. Every call returns, none panics, and a connection
// adopted after Stop is closed at once rather than left running.
func TestStopIsRepeatableAndConcurrent(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	srv, accepted := adoptingSubstrate(t, substrate)
	childRaw := dialRaw(t, srv)
	receiveAccepted(t, accepted)
	sendHello(t, childRaw, "transient-1")

	var callers sync.WaitGroup
	for range 4 {
		callers.Add(1)
		go func() {
			defer callers.Done()
			substrate.Stop()
		}()
	}
	callers.Wait()
	substrate.Stop()

	lateRaw := dialRaw(t, srv)
	lateServerSide := receiveAccepted(t, accepted)
	if _, code := readFrames(lateRaw, 2*time.Second); code != websocket.CloseGoingAway {
		t.Fatalf("connection adopted after Stop: close code %d, want %d", code, websocket.CloseGoingAway)
	}
	select {
	case <-lateServerSide.Done():
	case <-time.After(time.Second):
		t.Fatal("connection adopted after Stop was left open")
	}
}

// TestTransientStopClosesAndJoinsParent checks the transient side: Stop
// closes the parent connection and returns only after its goroutines
// (including the heartbeat Attach starts) have exited.
func TestTransientStopClosesAndJoinsParent(t *testing.T) {
	substrate := NewManager(makeNode("substrate-1"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer substrate.Stop()
	srv, _ := adoptingSubstrate(t, substrate)
	serverURL, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(serverURL.Port())

	transient := NewManager(
		makeNode("transient-1", func(n *gossip.Node) { n.Address = "10.0.0.1" }),
		&fakePeerer{},
		Options{Inbound: InboundFalse},
	)
	conn, err := ws.ConnectToSubstrate(context.Background(), serverURL.Hostname(), port, "", 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := transient.Attach(context.Background(), conn); err != nil {
		t.Fatalf("attach: %v", err)
	}

	transient.Stop()
	assertJoined(t, conn, "parent connection")
	if transient.Parent() != nil {
		t.Fatal("parent still set after Stop")
	}
}
