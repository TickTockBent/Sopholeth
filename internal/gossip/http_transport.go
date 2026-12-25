package gossip

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"sopholeth/internal/endpoint"
	"sopholeth/internal/logging"
)

// SimpleMessage is the HTTP wire format for gossip messages.
type SimpleMessage struct {
	Type      string `json:"type"`
	From      string `json:"from"`
	To        string `json:"to,omitempty"`
	Key       string `json:"key,omitempty"`
	Data      []byte `json:"data,omitempty"`
	TTL       int32  `json:"ttl,omitempty"`
	Timestamp int64  `json:"timestamp"`
	MessageID string `json:"message_id"`
	// Hops is the number of times a PUT has been forwarded (#152). Omitted
	// when 0, so a message from the originator looks as it did before.
	Hops int `json:"hops,omitempty"`
	// InReplyTo is the PING MessageID a PONG answers (#213). Omitted
	// otherwise.
	InReplyTo string          `json:"in_reply_to,omitempty"`
	NodeInfo  *SimpleNodeInfo `json:"node_info,omitempty"`
}

// SimpleNodeInfo is the wire format for node information in gossip messages.
type SimpleNodeInfo struct {
	ID         string `json:"id"`
	Address    string `json:"address"`
	Port       int    `json:"port"`
	HTTPPort   int    `json:"http_port"`
	HTTPOrigin string `json:"http_origin,omitempty"`
	Enclave    string `json:"enclave,omitempty"` // Empty treated as "default" for backwards compat
	Inbound    string `json:"inbound,omitempty"` // "true" | "false" | "" (unknown)
}

// NewSimpleMessage converts msg to its wire form. Every transport and handler
// uses this pair, so a new Message field cannot reach one path and not
// another (#152 added Hops).
func NewSimpleMessage(msg *Message) *SimpleMessage {
	wire := &SimpleMessage{
		Type:      string(msg.Type),
		From:      string(msg.From),
		To:        string(msg.To),
		Key:       msg.Key,
		Data:      msg.Data,
		TTL:       int32(msg.TTL),
		Timestamp: msg.Timestamp.Unix(),
		MessageID: msg.MessageID,
		Hops:      msg.Hops,
		InReplyTo: msg.InReplyTo,
	}
	if msg.NodeInfo != nil {
		wire.NodeInfo = &SimpleNodeInfo{
			ID:         string(msg.NodeInfo.ID),
			Address:    msg.NodeInfo.Address,
			Port:       msg.NodeInfo.Port,
			HTTPPort:   msg.NodeInfo.HTTPPort,
			HTTPOrigin: msg.NodeInfo.HTTPOrigin,
			Enclave:    msg.NodeInfo.Enclave,
			Inbound:    msg.NodeInfo.Inbound,
		}
	}
	return wire
}

// ToMessage is the inverse of NewSimpleMessage. A NodeInfo without an enclave
// gets "default".
func (wire *SimpleMessage) ToMessage() *Message {
	msg := &Message{
		Type:      MessageType(wire.Type),
		From:      NodeID(wire.From),
		To:        NodeID(wire.To),
		Key:       wire.Key,
		Data:      wire.Data,
		TTL:       int(wire.TTL),
		Timestamp: time.Unix(wire.Timestamp, 0),
		MessageID: wire.MessageID,
		Hops:      wire.Hops,
		InReplyTo: wire.InReplyTo,
	}
	if wire.NodeInfo != nil {
		enclave := wire.NodeInfo.Enclave
		if enclave == "" {
			enclave = "default"
		}
		msg.NodeInfo = &Node{
			ID:         NodeID(wire.NodeInfo.ID),
			Address:    wire.NodeInfo.Address,
			Port:       wire.NodeInfo.Port,
			HTTPPort:   wire.NodeInfo.HTTPPort,
			HTTPOrigin: wire.NodeInfo.HTTPOrigin,
			Enclave:    enclave,
			Inbound:    wire.NodeInfo.Inbound,
		}
	}
	return msg
}

// defaultGossipTimeout bounds one gossip send when the caller sets none.
const defaultGossipTimeout = 5 * time.Second

// HTTP/2 connection health check for the default gossip client (CLO-869).
// net/http resends a POST on a dead pooled connection only over HTTP/1.1
// (CLO-864). Over HTTP/2, which a node speaks to a peer behind a TLS proxy or
// CDN, a connection that stops answering without a GOAWAY or a TCP close
// stays pooled: every send on it runs into the send timeout, until as many
// sends have failed as the peer allows concurrent streams (250 against a Go
// server). With the health check, net/http pings a connection that has
// delivered no frame for gossipHTTP2SendPingTimeout and closes it when the
// ping is not answered within gossipHTTP2PingTimeout. A healthy idle
// connection therefore carries one HTTP/2 PING frame every
// gossipHTTP2SendPingTimeout. That rate is kept low on purpose: the frames
// cross proxies and CDNs whose limits on HTTP/2 PINGs are not known.
//
// A dead connection is closed at most 15 seconds after its last frame. That
// is under peerPingInterval, so a connection that dies while idle between
// two rounds of gossip PINGs is replaced before the next round, and no send
// fails. It is longer than defaultGossipTimeout: a send that is in flight on
// a connection when it dies, or is written to it in those 15 seconds, times
// out, and so can the sends after it until the connection is closed. The
// first send after that dials.
const (
	gossipHTTP2SendPingTimeout = 10 * time.Second
	gossipHTTP2PingTimeout     = 5 * time.Second
)

// maxDrainedResponseBytes is how much of a peer's response body a sender
// reads and discards before closing it. A node's own answers to gossip and
// bootstrap requests are a few dozen bytes.
const maxDrainedResponseBytes = 4 * 1024

// drainAndClose discards what is left of a peer's response body, up to
// maxDrainedResponseBytes, and closes it. net/http puts an HTTP/1.1
// connection back in its pool only when the response body was read to its
// end. For a body closed unread it tries to read the rest itself, but gives
// up after 50ms, and then closes the connection, so the next send to that
// peer dials, and over TLS handshakes, again. Reading here makes reuse
// independent of that race (#177); the read is bounded by the send's own
// timeout. The byte bound keeps the peer from deciding how much the sender
// reads: a longer body is closed unread and may cost the connection.
func drainAndClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainedResponseBytes))
	_ = body.Close()
}

// replayableRequestHeader is the header key net/http's Transport checks
// before resending a POST that failed on a reused connection.
const replayableRequestHeader = "Idempotency-Key"

// ErrPeerRateLimited is wrapped by Send when the peer's address answers the
// gossip endpoint with 429. A node answers that way when one sender exceeds
// its per-sender peer rate limit, before it reads the message, so the message
// was not delivered. The answer still shows that something is serving HTTP at
// the peer's address, which a failed dial or a timeout does not. It does not
// show which node ID answers there: only a matched PONG does (#213).
var ErrPeerRateLimited = errors.New("peer rate limited the message")

// HTTPTransport implements gossip communication over HTTP
type HTTPTransport struct {
	localNode *Node
	// client is verified by endpoint.Client once, when the transport is built
	// or reconfigured, and reused by every Send. Re-verifying per send would
	// inspect the transport while concurrent sends initialize it (#285).
	client        *http.Client
	clusterSecret string
}

// NewHTTPTransport creates a new HTTP-based transport.
// If clusterSecret is non-empty, all outgoing messages are HMAC-signed.
// It sends through a private clone of http.DefaultTransport, with the HTTP/2
// connection health check enabled.
func NewHTTPTransport(localNode *Node, clusterSecret string) *HTTPTransport {
	verifiedClient, err := endpoint.Client(&http.Client{Timeout: defaultGossipTimeout})
	if err != nil {
		// A client without a transport gets a fresh default transport,
		// which always passes verification.
		panic(fmt.Sprintf("gossip: default HTTP client failed verification: %v", err))
	}
	// The transport is this client's private clone and has sent nothing
	// yet, so configuring it here races with no request (#285).
	if privateTransport, ok := verifiedClient.Transport.(*http.Transport); ok {
		enableHTTP2HealthCheck(privateTransport)
	}
	return &HTTPTransport{
		localNode:     localNode,
		clusterSecret: clusterSecret,
		client:        verifiedClient,
	}
}

// enableHTTP2HealthCheck turns on net/http's HTTP/2 connection health check
// with the gossip timings, keeping any other HTTP/2 setting the transport
// already has. Call it only before the transport's first request.
func enableHTTP2HealthCheck(transport *http.Transport) {
	if transport.HTTP2 == nil {
		transport.HTTP2 = &http.HTTP2Config{}
	}
	transport.HTTP2.SendPingTimeout = gossipHTTP2SendPingTimeout
	transport.HTTP2.PingTimeout = gossipHTTP2PingTimeout
}

// SetHTTPClient configures CA roots for an HTTPS deployment. Call it before
// Start, never while sends are in flight. The client is verified here, once:
// a client that disables certificate or hostname verification, or uses a
// custom TLS dialer, is rejected with an error and the transport keeps its
// previous client. The stored copy refuses redirects, has no cookie jar, and
// keeps the caller's Timeout (5s when unset). nil keeps the current client.
//
// The caller's transport is used as given: the HTTP/2 connection health check
// that NewHTTPTransport enables on its own transport is not added here,
// because the caller may already be sending on this transport. A caller that
// gossips over HTTP/2 sets Transport.HTTP2 itself.
func (t *HTTPTransport) SetHTTPClient(client *http.Client) error {
	if client == nil {
		return nil
	}
	verifiedClient, err := endpoint.Client(client)
	if err != nil {
		return err
	}
	if verifiedClient.Timeout <= 0 {
		verifiedClient.Timeout = defaultGossipTimeout
	}
	t.client = verifiedClient
	return nil
}

// Start initializes the transport (no-op for HTTP as we use the main HTTP server)
func (t *HTTPTransport) Start(ctx context.Context) error {
	logging.Info("[HTTPTransport] Started for node %s (HTTP port: %d)", t.localNode.ID, t.localNode.HTTPPort)
	return nil
}

// Stop shuts down the transport
func (t *HTTPTransport) Stop() error {
	return nil
}

// Send sends a message to a specific node via HTTP. Any status but 200 is an
// error; a 429 wraps ErrPeerRateLimited. Send never retries a refused message.
func (t *HTTPTransport) Send(ctx context.Context, node *Node, msg *Message) error {
	simpleMsg := NewSimpleMessage(msg)

	// Send to the HTTP gossip endpoint
	origin, err := node.Origin()
	if err != nil {
		return err
	}
	url := origin + "/v1/gossip/message"

	jsonData, err := json.Marshal(simpleMsg)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(jsonData))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	// Let net/http resend this POST when it was written to a pooled
	// connection the peer had already closed (CLO-864). A node's HTTP server,
	// nginx and Cloudflare all close idle connections, and a send can pick
	// one up before the close is seen; net/http resends on a new connection
	// only for a request it considers replayable, which a POST is not by
	// default, so the message was lost. A key with no values marks the
	// request replayable and puts no header on the wire. NewRequest already
	// set GetBody for the bytes.Buffer body. net/http resends only after a
	// failure on a reused connection, never on a new one, and never after a
	// timeout or a failed dial, so a peer that is down still costs one
	// failed send. The peer may get the message twice if it read the first
	// copy before closing; a second PUT is dropped by message ID and a
	// sender's ACK counts once per write.
	req.Header[replayableRequestHeader] = []string{}
	if t.clusterSecret != "" {
		req.Header.Set(SignatureHeader, SignBody(t.clusterSecret, jsonData))
	}

	resp, err := t.client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send message to %s: %w", url, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusTooManyRequests {
		return fmt.Errorf("message rejected by %s with status: %d: %w", node.ID, resp.StatusCode, ErrPeerRateLimited)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("message rejected by %s with status: %d", node.ID, resp.StatusCode)
	}

	logging.Debug("[HTTPTransport] Sent %s message to %s at %s", msg.Type, node.ID, url)
	return nil
}

// SetMessageHandler does nothing. Inbound gossip reaches the node through its
// HTTP server (/v1/gossip/message), not through this transport, which only
// sends. The method remains because Transport requires it.
func (t *HTTPTransport) SetMessageHandler(func(*Message) error) {}
