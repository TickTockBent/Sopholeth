package ws

import (
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// waitReturns reports whether conn.Wait returns within timeout.
func waitReturns(conn *Connection, timeout time.Duration) bool {
	returned := make(chan struct{})
	go func() {
		conn.Wait()
		close(returned)
	}()
	select {
	case <-returned:
		return true
	case <-time.After(timeout):
		return false
	}
}

// TestWaitJoinsReadLoopHandlers pins #142: Wait does not return while the
// read loop is still running a handler, even after the socket is closed. A
// caller that has waited can therefore rely on no handler running later.
func TestWaitJoinsReadLoopHandlers(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	handlerEntered := make(chan struct{})
	releaseHandler := make(chan struct{})
	server.AddAttachmentHandler(func(*AttachmentMessage) {
		close(handlerEntered)
		<-releaseHandler
	})
	if err := client.SendGossip(sampleMessage(nil)); err != nil {
		t.Fatalf("send: %v", err)
	}
	select {
	case <-handlerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("server handler never ran")
	}

	server.Close(websocket.CloseGoingAway, "test")
	if waitReturns(server, 200*time.Millisecond) {
		t.Fatal("Wait returned while the read loop was still inside a handler")
	}
	close(releaseHandler)
	if !waitReturns(server, 2*time.Second) {
		t.Fatal("Wait did not return after the handler finished")
	}
}

// TestWaitJoinsHeartbeatAndWriter starts every goroutine a Connection can
// own (read loop, heartbeat, gossip writer), closes it, and checks that Wait
// returns. Starting either loop after the close must not leave a goroutine
// behind that Wait misses.
func TestWaitJoinsHeartbeatAndWriter(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	server.heartbeatPeriod = 10 * time.Millisecond
	server.StartHeartbeat()
	if !server.QueueGossip(sampleMessage(nil)) {
		t.Fatal("QueueGossip refused on an open connection")
	}
	if waitReturns(server, 100*time.Millisecond) {
		t.Fatal("Wait returned on an open connection")
	}

	client.Close(websocket.CloseNormalClosure, "")
	if !waitReturns(server, 2*time.Second) {
		t.Fatal("Wait did not return after the peer closed")
	}

	// After teardown nothing new starts.
	late := newUnstartedConnection(server.ws, "")
	late.Terminate()
	late.StartHeartbeat()
	late.QueueGossip(sampleMessage(nil))
	late.startReading()
	if !waitReturns(late, time.Second) {
		t.Fatal("goroutines started after teardown kept Wait blocked")
	}
}
