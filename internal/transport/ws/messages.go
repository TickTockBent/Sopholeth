// Package ws implements the WebSocket transport for substrate-transient
// attachments described in docs/architecture.md.
//
// Substrate nodes (NODE_INBOUND=true) accept inbound WS connections at
// /v1/ws. Transient nodes (NODE_INBOUND=false, the default) dial a
// substrate's /v1/ws after HTTP bootstrap and stay attached. Gossip
// frames sent over WS carry the same JSON wire format as HTTP gossip; a
// transient processes a PUT its substrate sends down the pipe the way it
// processes one that arrives over HTTP. Which frames a substrate accepts
// from a child is decided above this package (tree.AcceptFromChild).
//
// The AttachmentMessage envelope adds three lifecycle types (hello,
// welcome, goodbye) that HTTP gossip does not need.
package ws

import (
	"encoding/json"

	"sopholeth/internal/gossip"
)

// AttachmentType identifies the kind of message carried on a substrate-
// transient WebSocket attachment. The gossip-shaped types (put/ack/ping/
// pong/topology_sync) wrap the same payload as the HTTP gossip endpoint.
type AttachmentType string

const (
	AttachmentTypePut          AttachmentType = "put"
	AttachmentTypeAck          AttachmentType = "ack"
	AttachmentTypePing         AttachmentType = "ping"
	AttachmentTypePong         AttachmentType = "pong"
	AttachmentTypeTopologySync AttachmentType = "topology_sync"
	AttachmentTypeHello        AttachmentType = "hello"
	AttachmentTypeWelcome      AttachmentType = "welcome"
	AttachmentTypeGoodbye      AttachmentType = "goodbye"
)

// EnvelopeOverheadBytes bounds what the AttachmentMessage envelope adds to
// its payload in one WebSocket message: the JSON around it, the type name
// and the hex HMAC signature (about 110 bytes with the longest type name).
// A payload of at most MaxFrameBytes - EnvelopeOverheadBytes always fits a
// frame; the node checks its write limits against that at startup (#214).
const EnvelopeOverheadBytes = 256

// AttachmentMessage is the on-wire envelope. Payload is preserved as raw
// JSON bytes so the receiver verifies the HMAC against the exact bytes the
// sender signed — re-marshaling on either side risks key-ordering drift.
type AttachmentMessage struct {
	Type      AttachmentType  `json:"type"`
	Signature string          `json:"signature,omitempty"`
	Payload   json.RawMessage `json:"payload"`
}

// Capabilities declares whether the announcing node accepts inbound WS
// attachments. Maps directly to the NODE_INBOUND env var.
type Capabilities struct {
	Inbound string `json:"inbound"` // "true" | "false"
}

// HelloPayload announces a transient attaching to a substrate.
type HelloPayload struct {
	NodeID       string       `json:"node_id"`
	Enclave      string       `json:"enclave"`
	Address      string       `json:"address"`
	HTTPPort     int          `json:"http_port"`
	HTTPOrigin   string       `json:"http_origin,omitempty"`
	Capabilities Capabilities `json:"capabilities"`
}

// WirePosition describes the transient's location in the substrate tree.
type WirePosition struct {
	Depth    int    `json:"depth"`
	ParentID string `json:"parent_id"`
}

// WelcomePayload is the substrate's reply to hello. Topology entries are
// SimpleMessage-shaped SYNC announcements so the transient can seed its
// peer map without a separate format.
type WelcomePayload struct {
	Topology     []gossip.SimpleMessage `json:"topology"`
	YourPosition WirePosition           `json:"your_position"`
}

// AlternativeParent is a fallback substrate the transient can attach to
// when its current parent goes away.
type AlternativeParent struct {
	ID         string `json:"id"`
	Address    string `json:"address"`
	HTTPPort   int    `json:"http_port"`
	HTTPOrigin string `json:"http_origin,omitempty"`
	Enclave    string `json:"enclave,omitempty"`
}

// GoodbyePayload is sent by a substrate before shutting down to keep
// transient reattachment latency in the 3-5s range instead of waiting
// the full heartbeat timeout.
type GoodbyePayload struct {
	Reason             string              `json:"reason"`
	AlternativeParents []AlternativeParent `json:"alternative_parents"`
}

// gossipTypeFor maps an internal MessageType to its on-wire AttachmentType
// and reports whether there is one. A type with no mapping is never sent
// under another type's envelope: the sender refuses it and the receiver
// drops a frame that carries it (#178).
func gossipTypeFor(t gossip.MessageType) (AttachmentType, bool) {
	switch t {
	case gossip.MessageTypePut:
		return AttachmentTypePut, true
	case gossip.MessageTypeAck:
		return AttachmentTypeAck, true
	case gossip.MessageTypePing:
		return AttachmentTypePing, true
	case gossip.MessageTypePong:
		return AttachmentTypePong, true
	case gossip.MessageTypeSync, gossip.MessageTypeSyncRequest:
		return AttachmentTypeTopologySync, true
	default:
		return "", false
	}
}

// isLifecycleType reports whether the AttachmentType is one of the
// attachment handshake types, which carry their own payloads.
func isLifecycleType(t AttachmentType) bool {
	switch t {
	case AttachmentTypeHello, AttachmentTypeWelcome, AttachmentTypeGoodbye:
		return true
	}
	return false
}

// isGossipType reports whether the AttachmentType carries a gossip Message
// payload (versus a lifecycle hello/welcome/goodbye).
func isGossipType(t AttachmentType) bool {
	switch t {
	case AttachmentTypePut, AttachmentTypeAck,
		AttachmentTypePing, AttachmentTypePong,
		AttachmentTypeTopologySync:
		return true
	}
	return false
}

// messageToWire converts a gossip Message to its SimpleMessage wire form.
// encoding/json base64-encodes []byte automatically — matches the TS
// reference's explicit base64 encoding of the data field.
func messageToWire(msg *gossip.Message) *gossip.SimpleMessage {
	return gossip.NewSimpleMessage(msg)
}

// wireToMessage is the inverse of messageToWire.
func wireToMessage(wire *gossip.SimpleMessage) *gossip.Message {
	return wire.ToMessage()
}
