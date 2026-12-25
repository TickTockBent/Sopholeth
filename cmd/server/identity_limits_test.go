package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"sopholeth/internal/gossip"
)

// TestIdentityLongerThanPeersAcceptIsRefused checks the startup rule on the
// lengths at and one past each limit. The limits are the ones peers apply to
// a peer record.
func TestIdentityLongerThanPeersAcceptIsRefused(t *testing.T) {
	cases := []struct {
		name        string
		nodeID      string
		enclave     string
		wantSetting string // empty: accepted
		wantLimit   int
	}{
		{name: "ID and enclave at their limits", nodeID: strings.Repeat("i", gossip.MaxNodeIDBytes), enclave: strings.Repeat("e", gossip.MaxEnclaveBytes)},
		{name: "empty enclave, which means default", nodeID: "node-a", enclave: ""},
		{name: "ID one byte over", nodeID: strings.Repeat("i", gossip.MaxNodeIDBytes+1), enclave: "default",
			wantSetting: "NODE_ID", wantLimit: gossip.MaxNodeIDBytes},
		{name: "enclave one byte over", nodeID: "node-a", enclave: strings.Repeat("e", gossip.MaxEnclaveBytes+1),
			wantSetting: "NODE_ENCLAVE", wantLimit: gossip.MaxEnclaveBytes},
		// Bytes, not characters: 43 three-byte characters are 129 bytes.
		{name: "ID over in bytes and under in characters", nodeID: strings.Repeat("\u20ac", 43), enclave: "default",
			wantSetting: "NODE_ID", wantLimit: gossip.MaxNodeIDBytes},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			err := checkIdentityFitsPeerRecord(testCase.nodeID, testCase.enclave)
			if testCase.wantSetting == "" {
				if err != nil {
					t.Fatalf("refused an identity peers accept: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("accepted an identity peers refuse (%s over %d bytes)", testCase.wantSetting, testCase.wantLimit)
			}
			message := err.Error()
			wantLimitText := fmt.Sprintf("the limit is %d bytes", testCase.wantLimit)
			if !strings.HasPrefix(message, testCase.wantSetting+" is ") || !strings.Contains(message, wantLimitText) {
				t.Errorf("message %q does not name %s and %q", message, testCase.wantSetting, wantLimitText)
			}
			if strings.Contains(message, testCase.nodeID) || (testCase.enclave != "default" && strings.Contains(message, testCase.enclave)) {
				t.Errorf("message %q repeats the setting's value", message)
			}
		})
	}
}

// TestIdentityCheckAgreesWithPeerRecordRule offers the same identities to a
// peer's own record check, so the startup rule cannot drift from what peers
// do: whatever startup refuses a peer refuses, and the lengths startup
// accepts a peer accepts.
func TestIdentityCheckAgreesWithPeerRecordRule(t *testing.T) {
	peer := gossip.NewProtocol(&gossip.Node{ID: "some-peer", Address: "10.0.0.4", HTTPPort: 8080, Enclave: "default"}, 3, "")
	for _, identity := range []struct{ nodeID, enclave string }{
		{strings.Repeat("i", gossip.MaxNodeIDBytes), strings.Repeat("e", gossip.MaxEnclaveBytes)},
		{strings.Repeat("i", gossip.MaxNodeIDBytes+1), "default"},
		{"node-a", strings.Repeat("e", gossip.MaxEnclaveBytes+1)},
	} {
		startupErr := checkIdentityFitsPeerRecord(identity.nodeID, identity.enclave)
		peerErr := peer.ValidatePeerRecord(&gossip.Node{
			ID: gossip.NodeID(identity.nodeID), Enclave: identity.enclave, Address: "10.0.0.5", HTTPPort: 8080,
		})
		if (startupErr == nil) != (peerErr == nil) {
			t.Errorf("ID of %d bytes, enclave of %d bytes: startup says %v, a peer says %v",
				len(identity.nodeID), len(identity.enclave), startupErr, peerErr)
		}
	}
}

// TestOverLongIdentityStopsTheNodeAtStartup runs the real node binary, as a
// standalone node and as an embedded MCP node, with a NODE_ID or
// NODE_ENCLAVE one byte over what peers accept. The node must exit non-zero
// with a line that names the setting and the limit, and must not have
// contacted its seed. Before, it started and every peer refused it.
func TestOverLongIdentityStopsTheNodeAtStartup(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := buildNodeBinary(t)

	overLongSettings := []struct {
		name      string
		setting   string
		wantInLog string
	}{
		{"NODE_ID", "NODE_ID=" + strings.Repeat("i", gossip.MaxNodeIDBytes+1),
			fmt.Sprintf("NODE_ID is %d bytes; the limit is %d bytes", gossip.MaxNodeIDBytes+1, gossip.MaxNodeIDBytes)},
		{"NODE_ENCLAVE", "NODE_ENCLAVE=" + strings.Repeat("e", gossip.MaxEnclaveBytes+1),
			fmt.Sprintf("NODE_ENCLAVE is %d bytes; the limit is %d bytes", gossip.MaxEnclaveBytes+1, gossip.MaxEnclaveBytes)},
	}
	modes := []struct {
		name      string
		arguments []string
	}{
		{"standalone", nil},
		{"embedded MCP", []string{"--mcp"}},
	}
	for _, mode := range modes {
		for _, overLong := range overLongSettings {
			t.Run(mode.name+" with an over-long "+overLong.name, func(t *testing.T) {
				seed := newRecordingSeed(t)
				node := startNodeProcess(t, binaryPath, mode.arguments,
					"NODE_NETWORK=private",
					"NODE_ADDRESS=127.0.0.1",
					"NODE_HTTP_PORT=0",
					"NODE_PEERS="+seed.hostPort(),
					overLong.setting,
				)
				select {
				case exitErr := <-node.exited:
					if exitErr == nil {
						t.Fatalf("node exited 0, want a startup failure\nnode output:\n%s", node.output.String())
					}
				case <-time.After(15 * time.Second):
					t.Fatalf("node is still running with a %s peers refuse\nnode output:\n%s", overLong.name, node.output.String())
				}
				if !strings.Contains(node.output.String(), overLong.wantInLog) {
					t.Fatalf("node output lacks %q:\n%s", overLong.wantInLog, node.output.String())
				}
				if requests := seed.bootstrapCount(); requests != 0 {
					t.Fatalf("node sent %d bootstrap requests before refusing its own %s", requests, overLong.name)
				}
			})
		}
	}

	t.Run("a NODE_ID and NODE_ENCLAVE at the limit start", func(t *testing.T) {
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_ID="+strings.Repeat("i", gossip.MaxNodeIDBytes),
			"NODE_ENCLAVE="+strings.Repeat("e", gossip.MaxEnclaveBytes),
		)
		node.waitForLogLine(t, "Node online.", 15*time.Second)
		node.terminateAndExpectCleanExit(t)
	})
}
