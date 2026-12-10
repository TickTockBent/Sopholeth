package tree

import (
	"testing"

	"sopholeth/internal/gossip"
)

// TestAcceptFromChild pins what a substrate takes from a child: topology
// frames only. PUT, ACK and unknown types are replication traffic, which
// flows down the pipe and never up, so they are refused from every child.
// That also keeps the #173 rule: nothing a cross-enclave child sends can
// enter the substrate's replication.
func TestAcceptFromChild(t *testing.T) {
	cases := []struct {
		msgType gossip.MessageType
		want    bool
	}{
		{gossip.MessageTypePing, true},
		{gossip.MessageTypePong, true},
		{gossip.MessageTypeSync, true},
		{gossip.MessageTypeSyncRequest, true},
		{gossip.MessageTypePut, false},
		{gossip.MessageTypeAck, false},
		{gossip.MessageType("FUTURE"), false},
	}
	for _, tc := range cases {
		if got := AcceptFromChild(tc.msgType); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.msgType, got, tc.want)
		}
	}
}
