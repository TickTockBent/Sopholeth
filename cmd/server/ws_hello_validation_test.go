package main

import (
	"encoding/json"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/transport/ws"
	"sopholeth/internal/tree"
)

// These tests send adversarial hellos to /v1/ws through the node's own
// handler (#178): a node ID that is already attached, hellos repeated on one
// connection, and hellos racing the no-hello watchdog. The empty node ID and
// the malformed hello are cases of TestWSUnattachedConnectionLeavesNothingBehind.
// In each, the children map must stay right and no goroutine or socket may
// outlive its connection.

// drainFrameCount counts the frames of one type the peer has received. Call
// it after the socket has ended.
func (p *rawWSPeer) drainFrameCount(wanted ws.AttachmentType) int {
	count := 0
	for {
		select {
		case got := <-p.frames:
			if got == wanted {
				count++
			}
		default:
			return count
		}
	}
}

// helloFrame builds a hello frame without a *testing.T, for writes that are
// allowed to fail.
func helloFrame(nodeID string) ([]byte, bool) {
	payload, err := json.Marshal(ws.HelloPayload{NodeID: nodeID, Enclave: "default", Capabilities: ws.Capabilities{Inbound: "false"}})
	if err != nil {
		return nil, false
	}
	frame, err := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeHello, Payload: payload})
	return frame, err == nil
}

func waitAttachmentGoroutineCount(t *testing.T, wanted int, when string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		running := attachmentGoroutines()
		if len(running) == wanted {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d WebSocket/tree goroutines running, want %d", when, len(running), wanted)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestWSDuplicateNodeIDReplacesOlderConnection: a second connection that says
// hello under an attached child's node ID becomes the child, and the older
// connection is closed with 1000 and its goroutines exit. It used to stay
// open with its read loop, heartbeat and supervisor running, outside the
// children map, for as long as its peer kept answering pings.
func TestWSDuplicateNodeIDReplacesOlderConnection(t *testing.T) {
	waitNoAttachmentGoroutines(t, "before the test")
	srv, _, treeManager, cleanup := newSubstrateTestServerWithTree(t, 1, 5*time.Second,
		substrateTreeOptions(func(o *tree.Options) { o.HelloTimeout = longHelloTimeout }))
	defer cleanup()

	// A connection that answers pings: nothing but the replacement will
	// close it.
	older := dialRawWSPeer(t, wsURLOf(srv))
	older.read(true)
	older.sendHello(t, "same-id")
	older.waitFrame(t, ws.AttachmentTypeWelcome)
	waitChildCount(t, treeManager, 1)
	// One attached child: its supervisor, read loop and heartbeat. Whatever
	// the number is, one child must cost the same after the replacement.
	waitAttachmentGoroutinesAtLeast(t, 3)
	goroutinesForOneChild := len(attachmentGoroutines())

	newer := dialRawWSPeer(t, wsURLOf(srv))
	newer.read(true)
	newer.sendHello(t, "same-id")
	newer.waitFrame(t, ws.AttachmentTypeWelcome)

	older.waitEnded(t, "displaced connection")
	if older.closeCode != gws.CloseNormalClosure {
		t.Fatalf("displaced connection close code %d, want %d", older.closeCode, gws.CloseNormalClosure)
	}
	waitAttachmentGoroutineCount(t, goroutinesForOneChild, "after the replacement")
	if got := treeManager.ChildCount(); got != 1 || !treeManager.HasChild("same-id") {
		t.Fatalf("after the replacement: ChildCount %d, has same-id %v; want the one child", got, treeManager.HasChild("same-id"))
	}
	select {
	case <-newer.ended:
		t.Fatalf("the replacing connection was closed (code %d)", newer.closeCode)
	default:
	}

	_ = newer.socket.Close()
	waitChildCount(t, treeManager, 0)
	waitNoAttachmentGoroutines(t, "after the replacing connection closed")
}

// TestWSRepeatedHelloIsIgnored: after its first hello a connection sends
// more, under another node ID, its own and none. The node handles the first
// only: one welcome, one child, and the connection stays up. Sending a hello
// under a second ID used to be a way to try for a second children entry on
// one socket.
func TestWSRepeatedHelloIsIgnored(t *testing.T) {
	waitNoAttachmentGoroutines(t, "before the test")
	srv, _, treeManager, cleanup := newSubstrateTestServerWithTree(t, 1, 5*time.Second,
		substrateTreeOptions(func(o *tree.Options) { o.HelloTimeout = longHelloTimeout }))
	defer cleanup()

	child := dialRawWSPeer(t, wsURLOf(srv))
	child.read(true)
	// Back to back, before the first can have been answered.
	child.sendHello(t, "child-a")
	child.sendHello(t, "child-b")
	child.sendHello(t, "child-a")
	child.sendHello(t, "")
	child.waitFrame(t, ws.AttachmentTypeWelcome)

	// A normal close from the client is read after the hellos, so once the
	// socket has ended every one of them has been handled.
	closeFrame := gws.FormatCloseMessage(gws.CloseNormalClosure, "")
	if err := child.socket.WriteControl(gws.CloseMessage, closeFrame, time.Now().Add(time.Second)); err != nil {
		t.Fatalf("send close: %v", err)
	}
	child.waitEnded(t, "child")
	if child.closeCode != gws.CloseNormalClosure {
		t.Fatalf("close code %d, want the echo of the client's own %d: a repeated hello must not close the connection",
			child.closeCode, gws.CloseNormalClosure)
	}
	if got := child.drainFrameCount(ws.AttachmentTypeWelcome); got != 0 {
		t.Fatalf("child got %d welcomes after the first, want none", got)
	}
	if treeManager.HasChild("child-b") || treeManager.HasChild("") {
		t.Fatal("a repeated hello registered the connection under a second node ID")
	}
	waitChildCount(t, treeManager, 0)
	waitNoAttachmentGoroutines(t, "after the child closed")
}

// TestWSHelloRacingTheWatchdog sends hellos just as the no-hello watchdog
// fires. Either may win: the connection is closed for silence (1002), or it
// attaches. What must hold both ways is that the client's own close leaves
// no child and no goroutine behind, and that nothing panics on the way (the
// hello-received signal is closed exactly once).
func TestWSHelloRacingTheWatchdog(t *testing.T) {
	const helloTimeout = 20 * time.Millisecond
	waitNoAttachmentGoroutines(t, "before the test")
	srv, _, treeManager, cleanup := newSubstrateTestServerWithTree(t, 1, 5*time.Second,
		substrateTreeOptions(func(o *tree.Options) { o.HelloTimeout = helloTimeout }))
	defer cleanup()

	const attempts = 25
	otherOutcomes, closedForSilence := 0, 0
	for attempt := 0; attempt < attempts; attempt++ {
		peer := dialRawWSPeer(t, wsURLOf(srv))
		peer.read(true)
		// Spread the hello across the moment the watchdog fires.
		time.Sleep(helloTimeout - 2*time.Millisecond + time.Duration(attempt%5)*time.Millisecond)
		// The socket may already be closed; a failed write is one outcome.
		for _, nodeID := range []string{"racing-child", "racing-child", "another-id"} {
			if frame, ok := helloFrame(nodeID); ok {
				_ = peer.socket.WriteMessage(gws.TextMessage, frame)
			}
		}
		select {
		case <-peer.ended:
		case <-time.After(100 * time.Millisecond):
		}
		_ = peer.socket.Close()
		peer.waitEnded(t, "racing connection")
		switch peer.closeCode {
		case gws.CloseProtocolError:
			closedForSilence++
		default:
			otherOutcomes++
		}
		waitChildCount(t, treeManager, 0)
	}
	waitNoAttachmentGoroutines(t, "after the racing connections")
	t.Logf("%d attempts: %d closed for silence, %d otherwise", attempts, closedForSilence, otherOutcomes)
}
