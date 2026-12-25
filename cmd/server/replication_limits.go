package main

import (
	"fmt"

	"sopholeth/internal/cluster"
	"sopholeth/internal/transport/ws"
)

// maxRequestBodyBytes is the node's ceiling on one HTTP request body. One
// bound for both planes: an HTTP request body and a WebSocket message are
// capped at the same size (#154).
const maxRequestBodyBytes = ws.MaxFrameBytes

// checkWriteLimitsFitTransports refuses write limits under which the node
// could accept a client write it can never replicate (#214).
//
// A client value travels raw in the PUT body, so the client path admits any
// value up to NODE_MAX_VALUE_BYTES. Every replication path carries it as
// base64 inside a JSON gossip message, a third larger plus the key, the
// message ID and the rest of the message:
//
//   - HTTP gossip: the receiving node's router refuses a request body over
//     maxRequestBodyBytes before the gossip handler sees it;
//   - WebSocket fan-out to children: the same JSON inside an attachment
//     envelope, and the receiving side disconnects on a message over
//     ws.MaxFrameBytes.
//
// So the largest message the limits admit (WriteLimits.MaxGossipBodyBytes)
// must fit both. The check is on the limits, not on each write: a node
// whose limits contradict each other does not start, and nothing is
// clamped silently.
func checkWriteLimitsFitTransports(limits cluster.WriteLimits, maxRequestBodyBytes int64) error {
	// The WebSocket envelope wraps the gossip message, so the room for a
	// gossip message is the tighter of the two transports.
	maxMessageBytes := min(maxRequestBodyBytes, ws.MaxFrameBytes-ws.EnvelopeOverheadBytes)
	neededMessageBytes := limits.MaxGossipBodyBytes()
	if neededMessageBytes <= maxMessageBytes {
		return nil
	}

	// What the same key limit leaves for a value: whole base64 groups of
	// four bytes, each carrying three value bytes.
	valueLimits := limits
	valueLimits.MaxValueBytes = 0
	roomForBase64 := maxMessageBytes - valueLimits.MaxGossipBodyBytes()
	advice := "lower NODE_MAX_KEY_BYTES"
	if largestValueBytes := 3 * (roomForBase64 / 4); roomForBase64 >= 4 {
		advice = fmt.Sprintf("with this key limit the largest NODE_MAX_VALUE_BYTES is %d", largestValueBytes)
	}
	return fmt.Errorf("NODE_MAX_VALUE_BYTES=%d with NODE_MAX_KEY_BYTES=%d cannot be replicated: "+
		"a write at these limits needs a peer message of up to %d bytes (values travel as base64), "+
		"and a peer message is limited to %d bytes by the fixed %d-byte ceiling on HTTP request bodies and WebSocket messages; %s",
		limits.MaxValueBytes, limits.MaxKeyBytes, neededMessageBytes, maxMessageBytes, ws.MaxFrameBytes, advice)
}
