package ws

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
)

// These tests pin the transport half of #178: envelope and payload types
// that must agree, the close code a local close reports, and the shared
// upgrader.

// gossipFrame hand-builds a gossip frame whose envelope type and payload
// message type are chosen separately, which SendGossip will not do.
func gossipFrame(t *testing.T, envelopeType AttachmentType, payloadType string, messageID string) []byte {
	t.Helper()
	payload, err := json.Marshal(gossip.SimpleMessage{
		Type:      payloadType,
		From:      "node-a",
		Key:       "test-key",
		Data:      []byte("value"),
		TTL:       300,
		Timestamp: 1735689600,
		MessageID: messageID,
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	frame, err := json.Marshal(AttachmentMessage{Type: envelopeType, Payload: payload})
	if err != nil {
		t.Fatalf("marshal frame: %v", err)
	}
	return frame
}

// TestSendGossipRefusesUnknownMessageType: a message type with no envelope
// type used to go out labelled "put". Now SendGossip returns
// ErrUnknownMessageType and writes nothing, and the connection stays usable.
// GET is a real gossip.MessageType that has no WebSocket envelope.
func TestSendGossipRefusesUnknownMessageType(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	receivedIDs := make(chan string, 8)
	client.OnMessage(func(m *gossip.Message) { receivedIDs <- m.MessageID })
	envelopeTypes := make(chan AttachmentType, 8)
	client.AddAttachmentHandler(func(m *AttachmentMessage) { envelopeTypes <- m.Type })

	for _, unknownType := range []gossip.MessageType{gossip.MessageTypeGet, "FUTURE_TYPE", ""} {
		unknown := sampleMessage(func(m *gossip.Message) { m.Type = unknownType; m.MessageID = "unknown" })
		if err := server.SendGossip(unknown); !errors.Is(err, ErrUnknownMessageType) {
			t.Fatalf("SendGossip(%q): %v, want ErrUnknownMessageType", unknownType, err)
		}
	}
	if err := server.SendGossip(sampleMessage(func(m *gossip.Message) { m.MessageID = "known" })); err != nil {
		t.Fatalf("SendGossip of a PUT after the refusals: %v", err)
	}

	// Frames arrive in order, so the first one the client sees is the PUT:
	// nothing was written for the refused messages.
	if got := waitOnMessage(t, receivedIDs, 2*time.Second); got != "known" {
		t.Fatalf("first message received is %q, want the PUT sent after the refused ones", got)
	}
	if got := waitOnMessage(t, envelopeTypes, 2*time.Second); got != AttachmentTypePut {
		t.Fatalf("first frame received is %q, want put", got)
	}
}

// TestQueueGossipDropsUnknownTypeAndKeepsConnection: the queued path drops a
// message SendGossip refuses and carries on. It must not treat the refusal
// as a broken socket and disconnect the child.
func TestQueueGossipDropsUnknownTypeAndKeepsConnection(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	receivedIDs := make(chan string, 8)
	client.OnMessage(func(m *gossip.Message) { receivedIDs <- m.MessageID })

	server.QueueGossip(sampleMessage(func(m *gossip.Message) { m.Type = gossip.MessageTypeGet; m.MessageID = "unknown" }))
	if !server.QueueGossip(sampleMessage(func(m *gossip.Message) { m.MessageID = "known" })) {
		t.Fatal("QueueGossip of a PUT returned false")
	}
	if got := waitOnMessage(t, receivedIDs, 2*time.Second); got != "known" {
		t.Fatalf("first message received is %q, want the PUT queued after the refused one", got)
	}
	if server.IsClosed() {
		t.Fatal("connection closed after a queued message of unknown type")
	}
}

// TestDropsFramesWithUnknownOrMismatchedTypes sends hand-built frames: an
// envelope type nobody defines, gossip envelopes whose payload names a
// different type, and payloads of unknown type. None may reach a message or
// attachment handler, and none may cost the connection: the well-formed frame
// sent last is the first thing either handler sees.
func TestDropsFramesWithUnknownOrMismatchedTypes(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	type receivedMessage struct {
		messageType gossip.MessageType
		messageID   string
	}
	messages := make(chan receivedMessage, 16)
	server.OnMessage(func(m *gossip.Message) { messages <- receivedMessage{m.Type, m.MessageID} })
	envelopeTypes := make(chan AttachmentType, 16)
	server.AddAttachmentHandler(func(m *AttachmentMessage) { envelopeTypes <- m.Type })

	badFrames := map[string][]byte{
		"unknown envelope type":               gossipFrame(t, "bogus", "PUT", "bad-1"),
		"PUT inside a ping envelope":          gossipFrame(t, AttachmentTypePing, "PUT", "bad-2"),
		"PUT inside a topology_sync envelope": gossipFrame(t, AttachmentTypeTopologySync, "PUT", "bad-3"),
		"ACK inside a put envelope":           gossipFrame(t, AttachmentTypePut, "ACK", "bad-4"),
		"PING inside a put envelope":          gossipFrame(t, AttachmentTypePut, "PING", "bad-5"),
		"GET inside a put envelope":           gossipFrame(t, AttachmentTypePut, "GET", "bad-6"),
		"unknown type inside a put envelope":  gossipFrame(t, AttachmentTypePut, "FUTURE_TYPE", "bad-7"),
		"empty type inside a put envelope":    gossipFrame(t, AttachmentTypePut, "", "bad-8"),
		"lower-case type inside a put":        gossipFrame(t, AttachmentTypePut, "put", "bad-9"),
	}
	for _, frame := range badFrames {
		client.writeRaw(t, frame)
	}
	// Both sync types share the topology_sync envelope, so these agree.
	client.writeRaw(t, gossipFrame(t, AttachmentTypeTopologySync, "SYNC_REQUEST", "good-sync-request"))
	client.writeRaw(t, gossipFrame(t, AttachmentTypePut, "PUT", "good-put"))

	wantMessages := []receivedMessage{
		{gossip.MessageTypeSyncRequest, "good-sync-request"},
		{gossip.MessageTypePut, "good-put"},
	}
	wantEnvelopes := []AttachmentType{AttachmentTypeTopologySync, AttachmentTypePut}
	for i := range wantMessages {
		if got := waitOnMessage(t, messages, 2*time.Second); got != wantMessages[i] {
			t.Fatalf("message %d reaching the handler is %+v, want %+v", i, got, wantMessages[i])
		}
		if got := waitOnMessage(t, envelopeTypes, 2*time.Second); got != wantEnvelopes[i] {
			t.Fatalf("envelope %d reaching the attachment handlers is %q, want %q", i, got, wantEnvelopes[i])
		}
	}
	if server.IsClosed() {
		t.Fatal("a dropped frame closed the connection")
	}
}

type closeReport struct {
	code   int
	reason string
}

// TestCloseHandlersReceiveLocalCloseCodeAndReason: the side that closes
// reports the code and reason it closed with to its own close handlers. It
// used to report 1006 and "" for every local close. Terminate still reports
// 1006, and the peer's close frame is reported as before.
func TestCloseHandlersReceiveLocalCloseCodeAndReason(t *testing.T) {
	cases := []struct {
		name       string
		closeLocal func(*Connection)
		wantLocal  closeReport
		wantPeer   closeReport
	}{
		{
			name:       "normal close with a reason",
			closeLocal: func(c *Connection) { c.Close(websocket.CloseNormalClosure, "replaced") },
			wantLocal:  closeReport{websocket.CloseNormalClosure, "replaced"},
			wantPeer:   closeReport{websocket.CloseNormalClosure, "replaced"},
		},
		{
			name:       "going away on shutdown",
			closeLocal: func(c *Connection) { c.Close(websocket.CloseGoingAway, "shutting down") },
			wantLocal:  closeReport{websocket.CloseGoingAway, "shutting down"},
			wantPeer:   closeReport{websocket.CloseGoingAway, "shutting down"},
		},
		{
			name:       "terminate",
			closeLocal: func(c *Connection) { c.Terminate() },
			wantLocal:  closeReport{websocket.CloseAbnormalClosure, ""},
			// No close frame is sent; gorilla reports the dropped socket
			// to the peer as 1006 with its own text.
			wantPeer: closeReport{websocket.CloseAbnormalClosure, "unexpected EOF"},
		},
	}
	for _, closeCase := range cases {
		t.Run(closeCase.name, func(t *testing.T) {
			server, client, cleanup := newPair(t, "")
			defer cleanup()

			localReports := make(chan closeReport, 1)
			client.AddCloseHandler(func(code int, reason string) { localReports <- closeReport{code, reason} })
			peerReports := make(chan closeReport, 1)
			server.AddCloseHandler(func(code int, reason string) { peerReports <- closeReport{code, reason} })

			closeCase.closeLocal(client)

			if got := waitOnMessage(t, localReports, 2*time.Second); got != closeCase.wantLocal {
				t.Errorf("closing side's handler got %+v, want %+v", got, closeCase.wantLocal)
			}
			if got := waitOnMessage(t, peerReports, 2*time.Second); got != closeCase.wantPeer {
				t.Errorf("peer's handler got %+v, want %+v", got, closeCase.wantPeer)
			}
		})
	}
}

// TestPeerCloseFrameWinsOverLaterLocalClose: when the peer's close frame is
// what ended the read, a local Close that comes afterwards does not rewrite
// what the handlers are told.
func TestPeerCloseFrameWinsOverLaterLocalClose(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()

	localReports := make(chan closeReport, 1)
	client.AddCloseHandler(func(code int, reason string) { localReports <- closeReport{code, reason} })

	server.Close(websocket.CloseGoingAway, "shutting down")
	got := waitOnMessage(t, localReports, 2*time.Second)
	client.Close(websocket.CloseNormalClosure, "late")
	if want := (closeReport{websocket.CloseGoingAway, "shutting down"}); got != want {
		t.Fatalf("handler got %+v, want the peer's %+v", got, want)
	}
}

// TestHandlersShareOneUpgrader: every handler built without an origin check
// uses the same upgrader, so the node's per-request ws.Handler call no longer
// allocates one. Its settings are the ones each per-request upgrader had:
// any origin accepted, default buffer sizes, no subprotocols, no compression.
func TestHandlersShareOneUpgrader(t *testing.T) {
	if upgraderFor(nil) != upgraderFor(nil) {
		t.Fatal("two handlers without an origin check got different upgraders")
	}
	shared := upgraderFor(nil)
	if !shared.CheckOrigin(&http.Request{Header: http.Header{"Origin": {"https://elsewhere.example"}}}) {
		t.Error("shared upgrader refuses a cross-origin request")
	}
	if shared.ReadBufferSize != 0 || shared.WriteBufferSize != 0 || shared.HandshakeTimeout != 0 ||
		shared.WriteBufferPool != nil || shared.Subprotocols != nil || shared.Error != nil || shared.EnableCompression {
		t.Errorf("shared upgrader has non-default settings: %+v", shared)
	}

	refuseAll := func(*http.Request) bool { return false }
	restricted := upgraderFor(refuseAll)
	if restricted == shared {
		t.Fatal("a handler with an origin check got the any-origin upgrader")
	}
	if restricted.CheckOrigin(&http.Request{}) {
		t.Error("the origin check passed to the handler is not applied")
	}
}
