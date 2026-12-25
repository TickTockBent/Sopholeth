package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/node"
)

// Tests for #219: the node's HTTP server bounds header, body, response and
// idle time and caps connections, without cutting off the three kinds of
// request that are meant to last longer (stream, PUT waiting for quorum,
// WebSocket attachment). Each runs the server main runs (newHTTPServer
// behind a ConnectionLimiter) on a real listener.
//
// Timing: a test shortens the bound it is about and sets the bounds that
// could mask it to an hour. Assertions wait for an outcome up to
// limitsTestPatience and never require one to arrive quickly, so a loaded
// machine slows these tests down without failing them.

const (
	limitsTestPatience = 20 * time.Second
	notInThisTest      = time.Hour
)

var roomyConnectionCaps = node.ConnectionLimiterConfig{MaxConnections: 1000, MaxConnectionsPerClient: 1000}

// serveNodeHTTP serves server the way main does.
func serveNodeHTTP(t *testing.T, server *HTTPServer, caps node.ConnectionLimiterConfig) (*httptest.Server, *node.ConnectionLimiter) {
	t.Helper()
	limiter := node.NewConnectionLimiter(caps)
	listening := httptest.NewUnstartedServer(nil)
	listening.Config = server.newHTTPServer()
	listening.Listener = limiter.Listener(listening.Listener)
	listening.Start()
	t.Cleanup(func() {
		listening.CloseClientConnections()
		listening.Close()
	})
	return listening, limiter
}

func dialNode(t *testing.T, listening *httptest.Server) net.Conn {
	t.Helper()
	connection, err := net.Dial("tcp", listening.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { connection.Close() })
	connection.SetDeadline(time.Now().Add(limitsTestPatience))
	return connection
}

// expectClosedByServer reads until the connection ends and fails if the
// test's own deadline ended it: the server was supposed to.
func expectClosedByServer(t *testing.T, connection net.Conn, what string) {
	t.Helper()
	_, err := io.Copy(io.Discard, connection)
	if netErr, isNetErr := err.(net.Error); isNetErr && netErr.Timeout() {
		t.Fatalf("server did not cut off %s", what)
	}
}

func waitForOpenConnections(t *testing.T, limiter *node.ConnectionLimiter, want int, what string) {
	t.Helper()
	deadline := time.Now().Add(limitsTestPatience)
	for limiter.OpenConnections() != want {
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d connections open, want %d", what, limiter.OpenConnections(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// keepAliveRequest sends one GET on connection and reads the response,
// leaving the connection open.
func keepAliveRequest(t *testing.T, connection net.Conn, path string) *http.Response {
	t.Helper()
	fmt.Fprintf(connection, "GET %s HTTP/1.1\r\nHost: test\r\n\r\n", path)
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	io.Copy(io.Discard, response.Body)
	response.Body.Close()
	return response
}

func TestSlowHeadersAreCutOff(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	server.readHeaderTimeout = 300 * time.Millisecond
	server.requestReadTimeout = notInThisTest
	server.idleTimeout = notInThisTest
	listening, limiter := serveNodeHTTP(t, server, roomyConnectionCaps)

	// One client trickles header lines and never finishes; one connects
	// and sends nothing at all.
	trickling := dialNode(t, listening)
	silent := dialNode(t, listening)
	fmt.Fprintf(trickling, "GET /v1/health HTTP/1.1\r\nHost: test\r\n")
	stopTrickle := make(chan struct{})
	defer close(stopTrickle)
	go func() {
		for {
			select {
			case <-stopTrickle:
				return
			case <-time.After(50 * time.Millisecond):
			}
			if _, err := io.WriteString(trickling, "X-Slow: 1\r\n"); err != nil {
				return
			}
		}
	}()

	expectClosedByServer(t, trickling, "a client trickling headers")
	expectClosedByServer(t, silent, "a client that never sent a request")
	waitForOpenConnections(t, limiter, 0, "after the header timeout")
}

func TestSlowBodyIsCutOffOnEveryBodyRoute(t *testing.T) {
	for _, route := range []string{"POST /v1/gossip/message", "POST /v1/bootstrap", "PUT /v1/data/slow-key", "POST /v1/no-such-route"} {
		t.Run(route, func(t *testing.T) {
			server, cleanup := newTestServer(t)
			defer cleanup()
			server.requestReadTimeout = 300 * time.Millisecond
			server.putBodyReadTimeout = 300 * time.Millisecond
			server.readHeaderTimeout = notInThisTest
			server.idleTimeout = notInThisTest
			listening, limiter := serveNodeHTTP(t, server, roomyConnectionCaps)

			connection := dialNode(t, listening)
			// Promise 100 bytes, send 5, then stall.
			fmt.Fprintf(connection, "%s HTTP/1.1\r\nHost: test\r\nContent-Length: 100\r\n\r\nhello", route)
			expectClosedByServer(t, connection, "a stalled request body")
			waitForOpenConnections(t, limiter, 0, "after the body timeout")
			if _, exists := server.clusterNode.Get("slow-key"); exists {
				t.Fatal("a value from an incomplete upload was stored")
			}
		})
	}
}

func TestUnreadResponseIsCutOff(t *testing.T) {
	// Larger than the kernel will buffer for a client that reads nothing.
	const unreadValueBytes = 32 * 1024 * 1024
	limits := cluster.DefaultWriteLimits()
	limits.MaxValueBytes = unreadValueBytes
	server, cleanup := newTestServerWithLimits(t, "", limits)
	defer cleanup()
	if err := server.clusterNode.Put(context.Background(), "large", make([]byte, unreadValueBytes), 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	// The write deadline covers the handler (requestTimeout) and then the
	// write; the handler only copies the value, so it gets a few seconds.
	server.requestTimeout = 3 * time.Second
	server.responseWriteTimeout = 300 * time.Millisecond
	server.requestReadTimeout = notInThisTest
	server.readHeaderTimeout = notInThisTest
	server.idleTimeout = notInThisTest
	listening, limiter := serveNodeHTTP(t, server, roomyConnectionCaps)

	connection := dialNode(t, listening)
	fmt.Fprintf(connection, "GET /v1/data/large HTTP/1.1\r\nHost: test\r\n\r\n")
	waitForOpenConnections(t, limiter, 1, "while the response is being written")
	waitForOpenConnections(t, limiter, 0, "after the response write timeout, with a client that reads nothing")
}

func TestIdleKeepAliveConnectionsAreReaped(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	server.idleTimeout = 300 * time.Millisecond
	server.requestReadTimeout = notInThisTest
	server.readHeaderTimeout = notInThisTest
	listening, limiter := serveNodeHTTP(t, server, roomyConnectionCaps)

	const idleConnections = 40
	var connections []net.Conn
	for range idleConnections {
		connection := dialNode(t, listening)
		if response := keepAliveRequest(t, connection, "/v1/health"); response.StatusCode != http.StatusOK {
			t.Fatalf("health answered %d", response.StatusCode)
		}
		connections = append(connections, connection)
	}
	waitForOpenConnections(t, limiter, 0, "after the idle timeout")
	for _, connection := range connections {
		expectClosedByServer(t, connection, "an idle keep-alive connection")
	}
}

func TestConnectionsOverTheCapsAreRefused(t *testing.T) {
	expectRefusal := func(t *testing.T, listening *httptest.Server, wantStatus int) {
		t.Helper()
		connection := dialNode(t, listening)
		response, err := http.ReadResponse(bufio.NewReader(connection), nil)
		if err != nil {
			t.Fatalf("connection over the cap got no refusal: %v", err)
		}
		response.Body.Close()
		if response.StatusCode != wantStatus || response.Header.Get("Retry-After") == "" {
			t.Fatalf("connection over the cap answered %d (Retry-After %q), want %d", response.StatusCode, response.Header.Get("Retry-After"), wantStatus)
		}
	}
	holdIdleConnections := func(t *testing.T, listening *httptest.Server, count int) []net.Conn {
		t.Helper()
		var held []net.Conn
		for range count {
			connection := dialNode(t, listening)
			if response := keepAliveRequest(t, connection, "/v1/health"); response.StatusCode != http.StatusOK {
				t.Fatalf("connection within the cap answered %d", response.StatusCode)
			}
			held = append(held, connection)
		}
		return held
	}
	newIdleTolerantServer := func(t *testing.T) *HTTPServer {
		t.Helper()
		server, cleanup := newTestServer(t)
		t.Cleanup(cleanup)
		server.idleTimeout = notInThisTest
		server.requestReadTimeout = notInThisTest
		server.readHeaderTimeout = notInThisTest
		return server
	}

	t.Run("node-wide", func(t *testing.T) {
		const maxConnections = 8
		listening, limiter := serveNodeHTTP(t, newIdleTolerantServer(t), node.ConnectionLimiterConfig{
			MaxConnections: maxConnections, MaxConnectionsPerClient: 1000,
		})
		held := holdIdleConnections(t, listening, maxConnections)
		for range 4 {
			expectRefusal(t, listening, http.StatusServiceUnavailable)
		}
		if open := limiter.OpenConnections(); open != maxConnections {
			t.Fatalf("%d connections open, want the cap %d", open, maxConnections)
		}
		held[0].Close()
		waitForOpenConnections(t, limiter, maxConnections-1, "after one client left")
		holdIdleConnections(t, listening, 1)
	})

	t.Run("per client", func(t *testing.T) {
		const maxConnectionsPerClient = 3
		listening, limiter := serveNodeHTTP(t, newIdleTolerantServer(t), node.ConnectionLimiterConfig{
			MaxConnections: 1000, MaxConnectionsPerClient: maxConnectionsPerClient,
		})
		holdIdleConnections(t, listening, maxConnectionsPerClient)
		expectRefusal(t, listening, http.StatusTooManyRequests)
		if open := limiter.OpenConnections(); open != maxConnectionsPerClient {
			t.Fatalf("%d connections open, want the per-client cap %d", open, maxConnectionsPerClient)
		}
	})
}

func TestHeaderBoundFollowsTheKeyLimit(t *testing.T) {
	if got := maxHeaderBytesFor(1024); got != 14*1024 {
		t.Fatalf("maxHeaderBytesFor(1024) = %d, want 14 KiB", got)
	}

	putEncodedKey := func(t *testing.T, listening *httptest.Server, keyBytes int) int {
		t.Helper()
		// Every key byte percent-encoded: the longest request line a key
		// of this size can produce.
		request, err := http.NewRequest("PUT", listening.URL+"/v1/data/"+strings.Repeat("%61", keyBytes), strings.NewReader("value"))
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("PUT with a %d-byte key: %v", keyBytes, err)
		}
		response.Body.Close()
		return response.StatusCode
	}

	t.Run("default key limit", func(t *testing.T) {
		server, cleanup := newTestServer(t)
		defer cleanup()
		listening, _ := serveNodeHTTP(t, server, roomyConnectionCaps)

		if status := putEncodedKey(t, listening, 1024); status != http.StatusCreated {
			t.Fatalf("PUT with a maximum-size, fully encoded key answered %d, want 201", status)
		}
		request, _ := http.NewRequest("GET", listening.URL+"/v1/health", nil)
		request.Header.Set("X-Padding", strings.Repeat("p", 64*1024))
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("GET with 64 KiB of headers: %v", err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
			t.Fatalf("GET with 64 KiB of headers answered %d, want 431", response.StatusCode)
		}
	})

	t.Run("raised key limit", func(t *testing.T) {
		limits := cluster.DefaultWriteLimits()
		limits.MaxKeyBytes = 16 * 1024
		server, cleanup := newTestServerWithLimits(t, "", limits)
		defer cleanup()
		listening, _ := serveNodeHTTP(t, server, roomyConnectionCaps)

		if status := putEncodedKey(t, listening, limits.MaxKeyBytes); status != http.StatusCreated {
			t.Fatalf("PUT with a maximum-size, fully encoded key answered %d, want 201", status)
		}
	})
}

func TestStreamOutlivesEveryTimeout(t *testing.T) {
	const shortTimeout = 200 * time.Millisecond
	server, cleanup := newTestServer(t)
	defer cleanup()
	server.streamDone = make(chan struct{})
	server.readHeaderTimeout = shortTimeout
	server.requestReadTimeout = shortTimeout
	server.responseWriteTimeout = shortTimeout
	server.idleTimeout = shortTimeout
	server.requestTimeout = shortTimeout
	listening, _ := serveNodeHTTP(t, server, roomyConnectionCaps)

	ctx, cancel := context.WithTimeout(context.Background(), 2*limitsTestPatience)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, "GET", listening.URL+"/v1/stream", nil)
	response, err := listening.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	reader := bufio.NewReader(response.Body)
	if kind, _ := readEvent(t, reader); kind != "snapshot" {
		t.Fatalf("first event is %q, want snapshot", kind)
	}

	// Well past every timeout, three times over, events still arrive.
	for round := range 3 {
		time.Sleep(4 * shortTimeout)
		key := fmt.Sprintf("late-%d", round)
		if err := server.clusterNode.Put(ctx, key, []byte("value"), 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		for {
			kind, data := readEvent(t, reader)
			if kind == "put" && strings.Contains(string(data["entry"]), key) {
				break
			}
		}
	}
}

// A PUT that waits for quorum longer than the server-wide write timeout is
// still answered 202 (#170): the response starts its own write deadline.
func TestPutWaitingForQuorumOutlivesTheWriteTimeout(t *testing.T) {
	const quorumWait = 3 * time.Second
	server := newStalledQuorumServerWithWriteTimeout(t, 0, quorumWait)
	// Server-wide write timeout: 50ms + 1s, well under the quorum wait.
	server.requestTimeout = 50 * time.Millisecond
	server.responseWriteTimeout = time.Second
	listening, _ := serveNodeHTTP(t, server, roomyConnectionCaps)

	request, err := http.NewRequest("PUT", listening.URL+"/v1/data/patient-key", strings.NewReader("patient-value"))
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Now()
	response, err := listening.Client().Do(request)
	if err != nil {
		t.Fatalf("PUT that waited %v for quorum got no response: %v", time.Since(startedAt), err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", response.StatusCode, body)
	}
	if waited := time.Since(startedAt); waited < quorumWait {
		t.Fatalf("PUT answered after %v, before the %v quorum wait this test depends on", waited, quorumWait)
	}
	expectNodeHolds(t, server, "patient-key", "patient-value")
}

func TestWebSocketAttachmentOutlivesEveryTimeout(t *testing.T) {
	const shortTimeout = 200 * time.Millisecond
	server, clusterNode, treeManager, stopNode := newSubstrateHTTPServer(t, 1, 5*time.Second)
	defer stopNode()
	server.readHeaderTimeout = shortTimeout
	server.requestReadTimeout = shortTimeout
	server.responseWriteTimeout = shortTimeout
	server.idleTimeout = shortTimeout
	server.requestTimeout = shortTimeout
	listening, limiter := serveNodeHTTP(t, server, roomyConnectionCaps)

	child := attachRawChild(t, listening, "patient-child", "default")
	defer child.Close(gws.CloseNormalClosure, "")
	receivedPuts := make(chan string, 4)
	child.OnMessage(func(message *gossip.Message) {
		if message.Type == gossip.MessageTypePut {
			receivedPuts <- message.MessageID
		}
	})

	time.Sleep(5 * shortTimeout)
	if _, attached := treeManager.Children()["patient-child"]; !attached {
		t.Fatal("child was dropped when the HTTP timeouts passed")
	}
	if open := limiter.OpenConnections(); open != 1 {
		t.Fatalf("%d connections counted, want the attachment's 1", open)
	}

	// Substrate to child.
	if err := clusterNode.HandleGossipMessage(&gossip.Message{
		Type: gossip.MessageTypePut, From: "some-other-peer",
		Key: "late-key", Data: []byte("late-value"), TTL: 300,
		Timestamp: time.Now(), MessageID: "late-put",
	}); err != nil {
		t.Fatalf("HandleGossipMessage: %v", err)
	}
	select {
	case messageID := <-receivedPuts:
		if messageID != "late-put" {
			t.Fatalf("child got PUT %q, want late-put", messageID)
		}
	case <-time.After(limitsTestPatience):
		t.Fatal("child received nothing after the HTTP write timeout passed")
	}
	// Child to substrate.
	sendFrameBarrier(t, child, clusterNode, "after-timeouts")

	// A closed attachment gives its place under the connection cap back.
	child.Close(gws.CloseNormalClosure, "")
	waitForOpenConnections(t, limiter, 0, "after the attachment closed")
}

// The node binary applies NODE_MAX_CONNECTIONS to its listener: this covers
// the wiring in main, which the tests above reach only through
// newHTTPServer and a limiter of their own.
func TestNodeBinaryRefusesConnectionsOverTheCap(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := filepath.Join(t.TempDir(), "server")
	if buildOutput, err := exec.Command("go", "build", "-o", binaryPath, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, buildOutput)
	}

	const maxConnections = 4
	port := freeTCPPort(t)
	nodeProcess := exec.Command(binaryPath)
	nodeProcess.Env = append(os.Environ(),
		"NODE_NETWORK=private",
		"NODE_ADDRESS=127.0.0.1",
		"NODE_HTTP_PORT="+strconv.Itoa(port),
		"NODE_MAX_CONNECTIONS="+strconv.Itoa(maxConnections),
	)
	var output lockedBuffer
	nodeProcess.Stdout = &output
	nodeProcess.Stderr = &output
	if err := nodeProcess.Start(); err != nil {
		t.Fatalf("start node: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- nodeProcess.Wait() }()
	defer func() {
		_ = nodeProcess.Process.Kill()
		<-exited
	}()
	waitForHealthy(t, fmt.Sprintf("http://127.0.0.1:%d/v1/health", port), exited, &output)

	// Hold the cap's worth of silent connections. The health probe may
	// still hold one of its own, so some of these may already be refused;
	// either way the node is at its cap afterwards and the next connection
	// must be refused.
	for range maxConnections {
		heldConnection, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer heldConnection.Close()
	}
	overCapConnection, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer overCapConnection.Close()
	overCapConnection.SetDeadline(time.Now().Add(limitsTestPatience))
	response, err := http.ReadResponse(bufio.NewReader(overCapConnection), nil)
	if err != nil {
		t.Fatalf("connection over NODE_MAX_CONNECTIONS got no refusal: %v\nnode output:\n%s", err, output.String())
	}
	response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("connection over NODE_MAX_CONNECTIONS answered %d, want 503", response.StatusCode)
	}
}
