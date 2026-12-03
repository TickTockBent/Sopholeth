package tree

import (
	"testing"

	"sopholeth/internal/gossip"
)

// TestAcceptFromChild pins the #173 gate: topology frames from any child,
// replication frames only from a child in the substrate's enclave, and
// unknown types treated as replication.
func TestAcceptFromChild(t *testing.T) {
	manager := NewManager(&gossip.Node{ID: "substrate", Enclave: "default"}, nil, Options{Inbound: InboundTrue})
	defer manager.Stop()

	samePair := newPair(t)
	defer samePair.cleanupFn()
	sameEnclaveConn := samePair.serverConn(t)
	sameEnclaveConn.SetRemote("same", "default")
	crossPair := newPair(t)
	defer crossPair.cleanupFn()
	crossEnclaveConn := crossPair.serverConn(t)
	crossEnclaveConn.SetRemote("cross", "other")

	cases := []struct {
		msgType   gossip.MessageType
		sameWant  bool
		crossWant bool
	}{
		{gossip.MessageTypePing, true, true},
		{gossip.MessageTypePong, true, true},
		{gossip.MessageTypeSync, true, true},
		{gossip.MessageTypeSyncRequest, true, true},
		{gossip.MessageTypePut, true, false},
		{gossip.MessageTypeAck, true, false},
		{gossip.MessageType("FUTURE"), true, false},
	}
	for _, tc := range cases {
		if got := manager.AcceptFromChild(sameEnclaveConn, tc.msgType); got != tc.sameWant {
			t.Errorf("same-enclave %s: got %v, want %v", tc.msgType, got, tc.sameWant)
		}
		if got := manager.AcceptFromChild(crossEnclaveConn, tc.msgType); got != tc.crossWant {
			t.Errorf("cross-enclave %s: got %v, want %v", tc.msgType, got, tc.crossWant)
		}
	}
}
