package ws

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
)

// Tests for the inbound frame cap (#154). The adversarial cases write only a
// frame header that announces a frame far over MaxFrameBytes and then send
// no payload. A connection that buffered frames before checking their size
// would sit waiting for the payload; one that enforces the cap closes at
// once, which is what these tests require.

// announcedOversizeBytes is the payload length the adversarial headers
// claim: 1 GiB, far over the cap and far more than a test could allocate.
const announcedOversizeBytes = uint64(1 << 30)

// oversizeFrameHeader returns a WebSocket text-frame header (RFC 6455 §5.2)
// announcing a payload of payloadLength bytes. Clients must mask their
// frames, so masked adds the masking bit and a four-byte masking key.
func oversizeFrameHeader(payloadLength uint64, masked bool) []byte {
	header := []byte{0x81}  // FIN + text opcode
	lengthByte := byte(127) // 64-bit extended payload length follows
	if masked {
		lengthByte |= 0x80
	}
	header = append(header, lengthByte)
	header = binary.BigEndian.AppendUint64(header, payloadLength)
	if masked {
		header = append(header, 0x12, 0x34, 0x56, 0x78)
	}
	return header
}

// awaitCloseCode waits for a close handler registered with AddCloseHandler
// to report a code.
func awaitCloseCode(t *testing.T, closeCodes <-chan int) int {
	t.Helper()
	select {
	case code := <-closeCodes:
		return code
	case <-time.After(3 * time.Second):
		t.Fatal("connection did not close after an oversize frame header")
		return 0
	}
}

// awaitPeerCloseCode reads from a raw gorilla connection until it fails and
// returns the close code the other side sent.
func awaitPeerCloseCode(t *testing.T, rawPeer *websocket.Conn) int {
	t.Helper()
	_ = rawPeer.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, err := rawPeer.ReadMessage()
		if err == nil {
			continue
		}
		var closeErr *websocket.CloseError
		if errors.As(err, &closeErr) {
			return closeErr.Code
		}
		t.Fatalf("peer read failed without a close frame: %v", err)
		return 0
	}
}

// Substrate side: a client attached to /v1/ws announces a 1 GiB frame.
func TestSubstrateRejectsOversizeFrameBeforeBuffering(t *testing.T) {
	accepted := make(chan *Connection, 1)
	closeCodes := make(chan int, 1)
	srv := httptest.NewServer(Handler("", nil, func(substrateConn *Connection) {
		substrateConn.AddCloseHandler(func(code int, _ string) { closeCodes <- code })
		accepted <- substrateConn
	}))
	defer srv.Close()

	dialer := &websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	attacker, resp, err := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/ws", nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if resp != nil {
		_ = resp.Body.Close()
	}
	defer attacker.Close()

	var substrateConn *Connection
	select {
	case substrateConn = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("server side never accepted")
	}

	if _, err := attacker.NetConn().Write(oversizeFrameHeader(announcedOversizeBytes, true)); err != nil {
		t.Fatalf("write oversize header: %v", err)
	}

	if code := awaitCloseCode(t, closeCodes); code != websocket.CloseMessageTooBig {
		t.Errorf("substrate close code = %d, want %d (message too big)", code, websocket.CloseMessageTooBig)
	}
	if code := awaitPeerCloseCode(t, attacker); code != websocket.CloseMessageTooBig {
		t.Errorf("attacker received close code %d, want %d", code, websocket.CloseMessageTooBig)
	}
	if !substrateConn.IsClosed() {
		t.Error("substrate connection is not closed")
	}
	waitDone := make(chan struct{})
	go func() { substrateConn.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Error("substrate connection goroutines did not exit")
	}
}

// Transient side: the substrate a transient dialed announces a 1 GiB frame.
func TestTransientRejectsOversizeFrameBeforeBuffering(t *testing.T) {
	substrateConns := make(chan *websocket.Conn, 1)
	upgrader := &websocket.Upgrader{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ws", func(w http.ResponseWriter, r *http.Request) {
		rawSubstrate, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		substrateConns <- rawSubstrate
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	host, port := splitHostPort(t, strings.TrimPrefix(srv.URL, "http://"))
	transientConn, err := ConnectToSubstrate(context.Background(), host, port, "", 2*time.Second)
	if err != nil {
		t.Fatalf("ConnectToSubstrate: %v", err)
	}
	defer transientConn.Terminate()
	closeCodes := make(chan int, 1)
	transientConn.AddCloseHandler(func(code int, _ string) { closeCodes <- code })

	var maliciousSubstrate *websocket.Conn
	select {
	case maliciousSubstrate = <-substrateConns:
	case <-time.After(2 * time.Second):
		t.Fatal("substrate never accepted")
	}
	defer maliciousSubstrate.Close()

	// Server frames are not masked.
	if _, err := maliciousSubstrate.NetConn().Write(oversizeFrameHeader(announcedOversizeBytes, false)); err != nil {
		t.Fatalf("write oversize header: %v", err)
	}

	if code := awaitCloseCode(t, closeCodes); code != websocket.CloseMessageTooBig {
		t.Errorf("transient close code = %d, want %d (message too big)", code, websocket.CloseMessageTooBig)
	}
	if code := awaitPeerCloseCode(t, maliciousSubstrate); code != websocket.CloseMessageTooBig {
		t.Errorf("substrate received close code %d, want %d", code, websocket.CloseMessageTooBig)
	}
	if !transientConn.IsClosed() {
		t.Error("transient connection is not closed")
	}
}

// The cap counts every fragment of a message, so a peer cannot get past it
// by splitting one large message into small frames.
func TestRejectsOversizeMessageSentAsFragments(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()
	closeCodes := make(chan int, 1)
	server.AddCloseHandler(func(code int, _ string) { closeCodes <- code })

	client.writeMu.Lock()
	writer, err := client.ws.NextWriter(websocket.TextMessage)
	if err != nil {
		client.writeMu.Unlock()
		t.Fatalf("NextWriter: %v", err)
	}
	fragment := bytes.Repeat([]byte("x"), 1024*1024)
	for written := int64(0); written <= MaxFrameBytes; written += int64(len(fragment)) {
		if _, err := writer.Write(fragment); err != nil {
			break // the server closed the connection mid-message
		}
	}
	_ = writer.Close()
	client.writeMu.Unlock()

	if code := awaitCloseCode(t, closeCodes); code != websocket.CloseMessageTooBig {
		t.Errorf("close code = %d, want %d (message too big)", code, websocket.CloseMessageTooBig)
	}
}

// A message of exactly MaxFrameBytes is within the cap: the connection stays
// up and later frames are still delivered.
func TestAcceptsMessageAtFrameLimit(t *testing.T) {
	server, client, cleanup := newPair(t, "")
	defer cleanup()
	received := make(chan *gossip.Message, 1)
	server.OnMessage(func(msg *gossip.Message) { received <- msg })

	// Not valid JSON, so the read loop ignores it after reading it whole.
	client.writeRaw(t, bytes.Repeat([]byte("x"), int(MaxFrameBytes)))

	if err := client.SendGossip(sampleMessage(nil)); err != nil {
		t.Fatalf("SendGossip after a full-size frame: %v", err)
	}
	got := waitOnMessage(t, received, 3*time.Second)
	if got.MessageID != "test-msg-1" {
		t.Errorf("received message %q, want test-msg-1", got.MessageID)
	}
	if server.IsClosed() {
		t.Error("connection closed after a frame at the limit")
	}
}
