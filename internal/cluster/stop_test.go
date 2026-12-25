package cluster_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/storage"
)

// TestStopClosesStore: Stop must close the node's store, ending its cleanup
// worker and any stream subscriptions, not only stop gossip.
func TestStopClosesStore(t *testing.T) {
	node := cluster.NewClusterNode("stop-test", "127.0.0.1", 0, 0, 1, 0, time.Second, "", "default")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := node.Start(ctx, nil); err != nil {
		t.Fatalf("start: %v", err)
	}
	_, subscription, err := node.Subscribe()
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	if err := node.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	select {
	case <-subscription.Done():
	case <-time.After(time.Second):
		t.Fatal("stream subscription still open after Stop: the store was not closed")
	}
}

// TestPutAfterStopIsRefused: a write that reaches the node after Stop is
// answered with an error and stores nothing (#177).
func TestPutAfterStopIsRefused(t *testing.T) {
	node := cluster.NewClusterNode("stop-put-test", "127.0.0.1", 0, 0, 1, 0, time.Second, "", "default")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := node.Start(ctx, nil); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := node.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}

	if err := node.Put(ctx, "late-client-write", []byte("value"), 10*time.Minute); !errors.Is(err, storage.ErrStoreClosed) {
		t.Fatalf("client write after Stop = %v, want storage.ErrStoreClosed", err)
	}
	peerWrite := &gossip.Message{
		Type: gossip.MessageTypePut, From: "stranger", Key: "late-peer-write", Data: []byte("value"),
		TTL: 600, MessageID: gossip.NewMessageID(),
	}
	if err := node.HandleGossipMessage(peerWrite); !errors.Is(err, storage.ErrStoreClosed) {
		t.Fatalf("peer write after Stop = %v, want storage.ErrStoreClosed", err)
	}
	for _, key := range []string{"late-client-write", "late-peer-write"} {
		if _, exists := node.Get(key); exists {
			t.Fatalf("%s was stored after Stop", key)
		}
	}
}
