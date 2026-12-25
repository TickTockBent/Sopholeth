package cluster

import (
	"errors"
	"fmt"
	"math"
	"time"

	"sopholeth/internal/gossip"
)

const MinTTLSeconds = 300
const DefaultMaxTTLSeconds = 86400

var ErrValueTooLarge = errors.New("value too large")
var ErrKeyTooLong = errors.New("key too long")

// ErrMalformedMessage is returned for a peer message that lacks a field its
// type needs, or whose identifiers or peer record are longer than this node's
// limits allow. It says nothing about who sent the message.
var ErrMalformedMessage = errors.New("malformed gossip message")

// WriteLimits is a node's admission policy, not a protocol size limit. Peers
// with different policies may reject each other's writes. Configure before Start.
type WriteLimits struct {
	MaxValueBytes int
	MaxKeyBytes   int
	MinTTLSeconds int
	MaxTTLSeconds int
}

// GossipEnvelopeBytes is the room a gossip message body gets for everything
// that is not its key, value or message IDs: the node IDs, the advertised
// peer record, the numeric fields and the JSON around them.
const GossipEnvelopeBytes = 8 * 1024

// legacyMessageIDSuffixBytes is the room a message ID gets beyond the key
// limit. Nodes before #166 built a PUT's ID from the key, a hyphen and a
// nanosecond clock (at most 20 more bytes), and those IDs are still accepted.
const legacyMessageIDSuffixBytes = 64

// MaxMessageIDBytes is the longest message ID this node accepts.
func (limits WriteLimits) MaxMessageIDBytes() int {
	return limits.MaxKeyBytes + legacyMessageIDSuffixBytes
}

// MaxGossipBodyBytes is the largest /v1/gossip/message request body that can
// hold a message these limits admit, so anything longer is refused unread.
// The value travels as base64 (4 bytes for every 3). The key and the message
// ID are JSON strings, where one byte can take six (\u00XX).
func (limits WriteLimits) MaxGossipBodyBytes() int64 {
	base64ValueBytes := 4 * ((int64(limits.MaxValueBytes) + 2) / 3)
	escapedKeyBytes := 6 * int64(limits.MaxKeyBytes)
	escapedMessageIDBytes := 6 * int64(limits.MaxMessageIDBytes())
	return base64ValueBytes + escapedKeyBytes + escapedMessageIDBytes + GossipEnvelopeBytes
}

func DefaultWriteLimits() WriteLimits {
	return WriteLimits{MaxValueBytes: 100 * 1024, MaxKeyBytes: 1024, MinTTLSeconds: MinTTLSeconds, MaxTTLSeconds: DefaultMaxTTLSeconds}
}

func (cn *ClusterNode) SetWriteLimits(limits WriteLimits) error {
	if limits.MaxValueBytes <= 0 || limits.MaxKeyBytes <= 0 {
		return errors.New("NODE_MAX_VALUE_BYTES and NODE_MAX_KEY_BYTES must be positive")
	}
	// Normalize the minimum to the protocol floor. The maximum must fit the
	// signed 32-bit seconds field in the gossip wire format.
	limits.MinTTLSeconds = max(limits.MinTTLSeconds, MinTTLSeconds)
	if limits.MaxTTLSeconds < limits.MinTTLSeconds || int64(limits.MaxTTLSeconds) > math.MaxInt32 {
		return fmt.Errorf("TTL bounds require %d <= NODE_MIN_TTL <= NODE_MAX_TTL <= %d seconds", MinTTLSeconds, math.MaxInt32)
	}
	cn.writeLimits = limits
	return nil
}

func (cn *ClusterNode) WriteLimits() WriteLimits { return cn.writeLimits }

// ValidateKey is also used before reading a client request's body.
func (cn *ClusterNode) ValidateKey(key string) error {
	if len(key) > cn.writeLimits.MaxKeyBytes {
		return fmt.Errorf("%w: limit is %d bytes", ErrKeyTooLong, cn.writeLimits.MaxKeyBytes)
	}
	return nil
}

func (cn *ClusterNode) validateWrite(key string, data []byte) error {
	if err := cn.ValidateKey(key); err != nil {
		return err
	}
	if len(data) > cn.writeLimits.MaxValueBytes {
		return fmt.Errorf("%w: limit is %d bytes", ErrValueTooLarge, cn.writeLimits.MaxValueBytes)
	}
	return nil
}

// Clamp integer seconds before multiplying into a Duration, including peer
// values that would overflow if converted first. All accepted TTLs are seconds.
func (cn *ClusterNode) clampTTL(seconds int64) time.Duration {
	seconds = min(max(seconds, int64(cn.writeLimits.MinTTLSeconds)), int64(cn.writeLimits.MaxTTLSeconds))
	return time.Duration(seconds) * time.Second
}

// validateInboundMessage refuses a peer message that is malformed or out of
// bounds before any handler acts on it, on every path a peer message arrives
// by (#177). It checks shape and size only: any sender may send, and values
// are not read.
//
//   - message_id and in_reply_to are at most MaxMessageIDBytes. The dedup
//     cache keeps the IDs of up to 100,000 PUTs, so an unbounded ID would be
//     unbounded memory.
//   - The node IDs and the advertised peer record together fit
//     GossipEnvelopeBytes, the room the gossip body limit leaves for them. A
//     WebSocket frame may be far larger than an HTTP gossip body, and a peer
//     record is kept for as long as the peer is.
//   - A PUT has a message ID and a key. PUTs are deduplicated by ID, so PUTs
//     without one would be dropped as copies of each other, and the client
//     API can neither write nor read an empty key.
//
// An empty from is not refused: such a message is handled like one from an
// ID this node has no peer record for, which any sender can also claim.
func (cn *ClusterNode) validateInboundMessage(msg *gossip.Message) error {
	maxMessageIDBytes := cn.writeLimits.MaxMessageIDBytes()
	switch {
	case len(msg.MessageID) > maxMessageIDBytes:
		return fmt.Errorf("%w: message_id is %d bytes, limit is %d", ErrMalformedMessage, len(msg.MessageID), maxMessageIDBytes)
	case len(msg.InReplyTo) > maxMessageIDBytes:
		return fmt.Errorf("%w: in_reply_to is %d bytes, limit is %d", ErrMalformedMessage, len(msg.InReplyTo), maxMessageIDBytes)
	case msg.Type == gossip.MessageTypePut && msg.MessageID == "":
		return fmt.Errorf("%w: a PUT must have a message_id", ErrMalformedMessage)
	case msg.Type == gossip.MessageTypePut && msg.Key == "":
		return fmt.Errorf("%w: a PUT must have a key", ErrMalformedMessage)
	}
	envelopeBytes := len(msg.From) + len(msg.To)
	if peerRecord := msg.NodeInfo; peerRecord != nil {
		envelopeBytes += len(peerRecord.ID) + len(peerRecord.Address) + len(peerRecord.HTTPOrigin) +
			len(peerRecord.Enclave) + len(peerRecord.Inbound)
	}
	if envelopeBytes > GossipEnvelopeBytes {
		return fmt.Errorf("%w: node IDs and peer record are %d bytes, limit is %d", ErrMalformedMessage, envelopeBytes, GossipEnvelopeBytes)
	}
	return nil
}
