package ws

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestHandlerDeliversFrameSentBeforeOnAcceptRegisters pins the #175
// hello-drop fix: a frame the peer sends right after the upgrade reaches
// the handlers onAccept registers, even when it arrives before they are
// registered. onAccept here waits until the client has sent its hello and
// gives it time to land; a read loop already running would have dispatched
// it to an empty handler list.
func TestHandlerDeliversFrameSentBeforeOnAcceptRegisters(t *testing.T) {
	helloSent := make(chan struct{})
	helloReceived := make(chan AttachmentType, 1)
	accepted := make(chan *Connection, 1)

	srv := httptest.NewServer(Handler("", nil, func(conn *Connection) {
		select {
		case <-helloSent:
		case <-time.After(2 * time.Second):
		}
		time.Sleep(50 * time.Millisecond)
		conn.AddAttachmentHandler(func(msg *AttachmentMessage) {
			select {
			case helloReceived <- msg.Type:
			default:
			}
		})
		accepted <- conn
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws"
	dialer := &websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	clientWS, resp, err := dialer.Dial(wsURL, nil)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatalf("dial: %v", err)
	}
	client := NewConnection(clientWS, "")
	defer client.Close(websocket.CloseNormalClosure, "")

	if err := client.SendAttachment(AttachmentTypeHello, HelloPayload{NodeID: "early", Enclave: "default"}); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	close(helloSent)

	select {
	case serverConn := <-accepted:
		defer serverConn.Close(websocket.CloseNormalClosure, "")
	case <-time.After(3 * time.Second):
		t.Fatal("onAccept never returned")
	}
	select {
	case got := <-helloReceived:
		if got != AttachmentTypeHello {
			t.Fatalf("first frame type %q, want hello", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("hello sent before onAccept registered its handler was lost")
	}
}
