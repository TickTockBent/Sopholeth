package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/transport/ws"
)

// TestStandaloneSIGTERMDrainsInFlightRequest runs the real node binary as a
// substrate with an attached WebSocket child and a live SSE subscriber,
// starts a PUT whose body arrives slowly, sends SIGTERM while the body is
// still in flight, and then finishes the body. The process must answer the
// PUT, end the stream, send the child goodbye and then a close frame, log
// "Shutdown complete." only after that, and exit 0 (#151, #142). Before
// #151 main returned as soon as Serve did, so the process exited mid-drain
// and the PUT got no response; before #142 the child's hijacked socket was
// never closed by the node.
func TestStandaloneSIGTERMDrainsInFlightRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}

	binaryPath := filepath.Join(t.TempDir(), "server")
	build := exec.Command("go", "build", "-o", binaryPath, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, output)
	}

	port := freeTCPPort(t)
	node := exec.Command(binaryPath)
	node.Env = append(os.Environ(),
		"NODE_NETWORK=private",
		"NODE_ADDRESS=127.0.0.1",
		"NODE_HTTP_PORT="+strconv.Itoa(port),
		"NODE_LOG_LEVEL=info",
		"NODE_MAX_STORAGE_MB=16",
		"NODE_INBOUND=true",
	)
	var output lockedBuffer
	node.Stdout = &output
	node.Stderr = &output
	if err := node.Start(); err != nil {
		t.Fatalf("start node: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- node.Wait() }()
	defer func() {
		if node.ProcessState == nil {
			_ = node.Process.Kill()
			<-exited
		}
	}()

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	waitForHealthy(t, baseURL+"/v1/health", exited, &output)

	child := attachWebSocketChild(t, port)
	streamEnded := openStream(t, baseURL+"/v1/stream")

	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	body := "slow-body!"
	header := "PUT /v1/data/shutdown-drain HTTP/1.1\r\n" +
		"Host: 127.0.0.1\r\n" +
		"Content-Length: " + strconv.Itoa(len(body)) + "\r\n" +
		"X-TTL: 600\r\n" +
		"Connection: close\r\n\r\n"
	if _, err := conn.Write([]byte(header + body[:5])); err != nil {
		t.Fatalf("write first half: %v", err)
	}
	time.Sleep(300 * time.Millisecond) // the handler is now reading the body

	if err := node.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	time.Sleep(500 * time.Millisecond) // Shutdown has closed the listener

	if _, err := conn.Write([]byte(body[5:])); err != nil {
		t.Fatalf("write second half after SIGTERM: %v\nnode output:\n%s", err, output.String())
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	statusLine, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatalf("no response to the in-flight PUT: %v\nnode output:\n%s", err, output.String())
	}
	if !strings.Contains(statusLine, " 201 ") {
		t.Fatalf("in-flight PUT got %q, want 201\nnode output:\n%s", strings.TrimSpace(statusLine), output.String())
	}

	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("node exited with %v, want 0\nnode output:\n%s", err, output.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("node did not exit within 15s of SIGTERM\nnode output:\n%s", output.String())
	}
	logs := output.String()
	if !strings.Contains(logs, "Shutdown complete.") {
		t.Fatalf("no \"Shutdown complete.\" in node output:\n%s", logs)
	}

	select {
	case <-streamEnded:
	case <-time.After(time.Second):
		t.Fatalf("SSE stream still open after the node exited\nnode output:\n%s", logs)
	}
	childResult := <-child
	if !childResult.sawGoodbye {
		t.Fatalf("WebSocket child got no goodbye before the socket ended\nnode output:\n%s", logs)
	}
	if childResult.closeCode != websocket.CloseGoingAway {
		t.Fatalf("WebSocket child close code %d, want %d (the node closes the hijacked socket)\nnode output:\n%s",
			childResult.closeCode, websocket.CloseGoingAway, logs)
	}
	goodbyeLine := strings.Index(logs, "Sending goodbye to 1 attached transients")
	completeLine := strings.Index(logs, "Shutdown complete.")
	if goodbyeLine < 0 || goodbyeLine > completeLine {
		t.Fatalf("goodbye to the child not logged before \"Shutdown complete.\"\nnode output:\n%s", logs)
	}
}

type childOutcome struct {
	sawGoodbye bool
	// closeCode is the close frame's code. gorilla reports 1006 when the
	// socket ended without one; 0 means some other read error, such as the
	// read deadline passing.
	closeCode int
}

// attachWebSocketChild dials /v1/ws as a transient, completes the hello and
// welcome handshake, and then reads in the background until the socket ends.
func attachWebSocketChild(t *testing.T, port int) <-chan childOutcome {
	t.Helper()
	dialer := &websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	raw, resp, err := dialer.Dial(fmt.Sprintf("ws://127.0.0.1:%d/v1/ws", port), nil)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatalf("dial /v1/ws: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	payload, _ := json.Marshal(ws.HelloPayload{NodeID: "shutdown-test-child", Enclave: "default"})
	frame, _ := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeHello, Payload: payload})
	if err := raw.WriteMessage(websocket.TextMessage, frame); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(5 * time.Second))
	var welcome ws.AttachmentMessage
	if _, data, err := raw.ReadMessage(); err != nil || json.Unmarshal(data, &welcome) != nil || welcome.Type != ws.AttachmentTypeWelcome {
		t.Fatalf("expected welcome, got %q (err %v)", welcome.Type, err)
	}

	outcome := make(chan childOutcome, 1)
	go func() {
		var result childOutcome
		_ = raw.SetReadDeadline(time.Now().Add(30 * time.Second))
		for {
			_, data, err := raw.ReadMessage()
			if err != nil {
				var closeErr *websocket.CloseError
				if errors.As(err, &closeErr) {
					result.closeCode = closeErr.Code
				}
				outcome <- result
				return
			}
			var env ws.AttachmentMessage
			if json.Unmarshal(data, &env) == nil && env.Type == ws.AttachmentTypeGoodbye {
				result.sawGoodbye = true
			}
		}
	}()
	return outcome
}

// openStream subscribes to the SSE stream and returns a channel that is
// closed when the stream's body ends.
func openStream(t *testing.T, streamURL string) <-chan struct{} {
	t.Helper()
	resp, err := http.Get(streamURL)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		t.Fatalf("open stream: status %d", resp.StatusCode)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		defer resp.Body.Close()
		buffer := make([]byte, 4096)
		for {
			if _, err := resp.Body.Read(buffer); err != nil {
				return
			}
		}
	}()
	return ended
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find free port: %v", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func waitForHealthy(t *testing.T, healthURL string, exited <-chan error, output *lockedBuffer) {
	t.Helper()
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-exited:
			t.Fatalf("node exited during startup: %v\nnode output:\n%s", err, output.String())
		default:
		}
		resp, err := client.Get(healthURL)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("node never became healthy\nnode output:\n%s", output.String())
}

// lockedBuffer collects process output written from the exec package's
// copying goroutines while the test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
