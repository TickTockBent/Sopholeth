package tree

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// TestAttachClosesTheParentItReplaces attaches a transient that already has
// a parent to a second substrate. The second connection becomes the parent,
// and the first is closed: left open, the first substrate kept the transient
// as a child and kept sending it every write, and the transient kept a
// connection nothing referred to until the manager stopped. Replacing the
// parent is not losing it, so no reattach loop starts.
func TestAttachClosesTheParentItReplaces(t *testing.T) {
	firstSubstrate := NewManager(makeNode("substrate-a"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer firstSubstrate.Stop()
	firstServer, firstAccepted := adoptingSubstrate(t, firstSubstrate)

	secondSubstrate := NewManager(makeNode("substrate-b"), &fakePeerer{}, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer secondSubstrate.Stop()
	secondServer, secondAccepted := adoptingSubstrate(t, secondSubstrate)

	transient := newHandshakeTransient(t)
	var seedListReads atomic.Int32
	transient.SetSeedProvider(func() []string {
		seedListReads.Add(1)
		return nil
	})

	firstConnection := dialSubstrate(t, firstServer)
	receiveAccepted(t, firstAccepted)
	if _, err := transient.Attach(context.Background(), firstConnection); err != nil {
		t.Fatalf("first attach: %v", err)
	}
	eventually(t, "the first substrate to list the transient", func() bool { return firstSubstrate.HasChild("transient-1") })

	secondConnection := dialSubstrate(t, secondServer)
	receiveAccepted(t, secondAccepted)
	if _, err := transient.Attach(context.Background(), secondConnection); err != nil {
		t.Fatalf("second attach: %v", err)
	}
	if transient.Parent() != secondConnection {
		t.Fatal("the second connection is not the parent after the second attach")
	}

	closeDeadline := time.Now().Add(3 * time.Second)
	for !firstConnection.IsClosed() {
		if time.Now().After(closeDeadline) {
			t.Fatal("the replaced parent connection is still open 3s after the second attach")
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitJoined(t, firstConnection, "replaced parent connection")
	eventually(t, "the first substrate to drop the transient", func() bool { return !firstSubstrate.HasChild("transient-1") })

	// The replaced connection's close must not clear the new parent or
	// start a reattach.
	time.Sleep(100 * time.Millisecond)
	if transient.Parent() != secondConnection {
		t.Fatalf("parent is %v after the replaced connection closed, want the second connection", transient.Parent())
	}
	if secondConnection.IsClosed() {
		t.Fatal("the new parent connection was closed")
	}
	if reattachRunning(transient) || seedListReads.Load() != 0 {
		t.Fatalf("replacing the parent started a reattach (loop running: %t, seed list read %d times)",
			reattachRunning(transient), seedListReads.Load())
	}
	if !secondSubstrate.HasChild("transient-1") {
		t.Fatal("the second substrate does not list the transient")
	}
}
