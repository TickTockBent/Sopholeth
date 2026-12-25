package main

import (
	"fmt"
	"testing"
	"time"
)

// TestStartupLogTellsSeedsFromPeers covers #177: the startup line said
// "Peers: N" with the number of configured seeds, so a node that reached
// none of its seeds still reported peers.
func TestStartupLogTellsSeedsFromPeers(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := buildNodeBinary(t)

	t.Run("unreachable seed", func(t *testing.T) {
		// Nothing listens on this port: it was bound and released.
		unreachableSeed := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_PEERS="+unreachableSeed,
		)
		node.waitForLogLine(t, "Node online. Seeds: 1, peers: 0. Network: private", 15*time.Second)
		node.terminateAndExpectCleanExit(t)
	})

	t.Run("reachable seed", func(t *testing.T) {
		seed := newRecordingSeed(t)
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_PEERS="+seed.hostPort(),
		)
		node.waitForLogLine(t, "Node online. Seeds: 1, peers: 1. Network: private", 15*time.Second)
		node.terminateAndExpectCleanExit(t)
	})
}
