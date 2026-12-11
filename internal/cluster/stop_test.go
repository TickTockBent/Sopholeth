package cluster_test

import (
	"context"
	"testing"
	"time"

	"sopholeth/internal/cluster"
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
