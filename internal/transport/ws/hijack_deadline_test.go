package ws

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// The HTTP server in front of /v1/ws has read and write timeouts (#219). An
// attachment must still be alive, in both directions, well after both have
// passed. The upgrade request announces a body it never sends, so the
// server's whole-request read deadline is still pending at the upgrade.
func TestUpgradedConnectionOutlivesHTTPServerDeadlines(t *testing.T) {
	const httpTimeout = 300 * time.Millisecond

	accepted := make(chan *Connection, 1)
	helloTypes := make(chan AttachmentType, 1)
	server := httptest.NewUnstartedServer(Handler("", nil, func(substrateConn *Connection) {
		substrateConn.AddAttachmentHandler(func(message *AttachmentMessage) { helloTypes <- message.Type })
		accepted <- substrateConn
	}))
	server.Config.ReadTimeout = httpTimeout
	server.Config.WriteTimeout = httpTimeout
	server.Start()
	defer server.Close()

	rawClient, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer rawClient.Close()
	rawClient.SetDeadline(time.Now().Add(30 * time.Second))
	fmt.Fprintf(rawClient, "GET /v1/ws HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nContent-Length: 4\r\n\r\n")
	clientReader := bufio.NewReader(rawClient)
	response, err := http.ReadResponse(clientReader, nil)
	if err != nil {
		t.Fatalf("upgrade response: %v", err)
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade answered %d, want 101", response.StatusCode)
	}

	var substrateConn *Connection
	select {
	case substrateConn = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("server never accepted the upgrade")
	}
	defer substrateConn.Terminate()

	select {
	case <-substrateConn.Done():
		t.Fatal("attachment closed when the HTTP server's deadlines passed")
	case <-time.After(4 * httpTimeout):
	}

	// Client to server: a hello, as one masked text frame (RFC 6455 §5.2)
	// with an all-zero masking key, which leaves the payload unchanged.
	helloFrame, err := json.Marshal(AttachmentMessage{Type: AttachmentTypeHello, Payload: json.RawMessage(`{"node_id":"late-child"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if len(helloFrame) > 125 {
		t.Fatalf("hello frame is %d bytes; this test writes a short frame header", len(helloFrame))
	}
	maskedFrame := append([]byte{0x81, 0x80 | byte(len(helloFrame)), 0, 0, 0, 0}, helloFrame...)
	if _, err := rawClient.Write(maskedFrame); err != nil {
		t.Fatal(err)
	}
	select {
	case attachmentType := <-helloTypes:
		if attachmentType != AttachmentTypeHello {
			t.Fatalf("server received %q, want hello", attachmentType)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server stopped reading the attachment after the HTTP read timeout")
	}

	// Server to client.
	if err := substrateConn.SendAttachment(AttachmentTypeWelcome, WelcomePayload{}); err != nil {
		t.Fatalf("server could not write after the HTTP write timeout: %v", err)
	}
	frameHeader := make([]byte, 2)
	if _, err := clientReader.Read(frameHeader); err != nil || frameHeader[0] != 0x81 {
		t.Fatalf("client received no text frame from the server: %v (first byte %#x)", err, frameHeader[0])
	}
}
