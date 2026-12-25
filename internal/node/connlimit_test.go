package node

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const connectionTestDeadline = 10 * time.Second

// counterValue reads a registered counter by name, as a scrape would.
func counterValue(t *testing.T, metricName string) float64 {
	t.Helper()
	metricFamilies, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, metricFamily := range metricFamilies {
		if metricFamily.GetName() == metricName {
			return metricFamily.GetMetric()[0].GetCounter().GetValue()
		}
	}
	t.Fatalf("metric %s is not registered", metricName)
	return 0
}

// startLimitedServer serves a trivial handler behind a ConnectionLimiter on
// a loopback listener.
func startLimitedServer(t *testing.T, config ConnectionLimiterConfig) (string, *ConnectionLimiter) {
	t.Helper()
	innerListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	limiter := NewConnectionLimiter(config)
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "served")
	})}
	go httpServer.Serve(limiter.Listener(innerListener))
	t.Cleanup(func() { httpServer.Close() })
	return innerListener.Addr().String(), limiter
}

// openServedConnection dials address, makes one keep-alive request and
// returns the connection still open.
func openServedConnection(t *testing.T, address string) net.Conn {
	t.Helper()
	connection, response := dialAndRequest(t, address)
	if response == nil || response.StatusCode != http.StatusOK {
		t.Fatalf("connection within the cap was not served: %v", response)
	}
	t.Cleanup(func() { connection.Close() })
	return connection
}

// dialAndRequest dials address, sends one request and returns the response,
// or nil if the connection was closed without one.
func dialAndRequest(t *testing.T, address string) (net.Conn, *http.Response) {
	t.Helper()
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	connection.SetDeadline(time.Now().Add(connectionTestDeadline))
	io.WriteString(connection, "GET / HTTP/1.1\r\nHost: test\r\n\r\n")
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		return connection, nil
	}
	io.Copy(io.Discard, response.Body)
	response.Body.Close()
	return connection, response
}

// expectRefused dials address without sending anything and expects the
// refusal the limiter writes before closing.
func expectRefused(t *testing.T, address string, wantStatus int) {
	t.Helper()
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	connection.SetDeadline(time.Now().Add(connectionTestDeadline))
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		t.Fatalf("connection over the cap got no refusal: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != wantStatus {
		t.Fatalf("connection over the cap answered %d, want %d", response.StatusCode, wantStatus)
	}
	if response.Header.Get("Retry-After") == "" || !response.Close {
		t.Fatalf("refusal lacks Retry-After or Connection: close: %v", response.Header)
	}
	if _, err := io.ReadAll(response.Body); err != nil {
		t.Fatalf("refusal body: %v", err)
	}
}

func waitForOpenConnections(t *testing.T, limiter *ConnectionLimiter, want int) {
	t.Helper()
	deadline := time.Now().Add(connectionTestDeadline)
	for limiter.OpenConnections() != want {
		if time.Now().After(deadline) {
			t.Fatalf("open connections = %d, want %d", limiter.OpenConnections(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConnectionLimiterRefusesOverGlobalCap(t *testing.T) {
	const maxConnections = 5
	address, limiter := startLimitedServer(t, ConnectionLimiterConfig{
		MaxConnections: maxConnections, MaxConnectionsPerClient: 100,
	})
	refusedBefore := counterValue(t, "http_global_refused_connections_total")

	var heldConnections []net.Conn
	for range maxConnections {
		heldConnections = append(heldConnections, openServedConnection(t, address))
	}
	for range 3 {
		expectRefused(t, address, http.StatusServiceUnavailable)
	}
	if open := limiter.OpenConnections(); open != maxConnections {
		t.Fatalf("open connections = %d, want the cap %d", open, maxConnections)
	}
	if refused := counterValue(t, "http_global_refused_connections_total") - refusedBefore; refused != 3 {
		t.Fatalf("http_global_refused_connections_total rose by %v, want 3", refused)
	}

	// A closed connection gives its place back.
	heldConnections[0].Close()
	waitForOpenConnections(t, limiter, maxConnections-1)
	openServedConnection(t, address)
}

func TestConnectionLimiterRefusesOverPerClientCap(t *testing.T) {
	const maxConnectionsPerClient = 3
	address, limiter := startLimitedServer(t, ConnectionLimiterConfig{
		MaxConnections: 100, MaxConnectionsPerClient: maxConnectionsPerClient,
	})
	refusedBefore := counterValue(t, "http_client_refused_connections_total")

	var heldConnections []net.Conn
	for range maxConnectionsPerClient {
		heldConnections = append(heldConnections, openServedConnection(t, address))
	}
	expectRefused(t, address, http.StatusTooManyRequests)
	expectRefused(t, address, http.StatusTooManyRequests)
	if refused := counterValue(t, "http_client_refused_connections_total") - refusedBefore; refused != 2 {
		t.Fatalf("http_client_refused_connections_total rose by %v, want 2", refused)
	}

	heldConnections[0].Close()
	waitForOpenConnections(t, limiter, maxConnectionsPerClient-1)
	heldConnections = append(heldConnections, openServedConnection(t, address))

	// Nothing is kept about a client with no open connection.
	for _, heldConnection := range heldConnections {
		heldConnection.Close()
	}
	waitForOpenConnections(t, limiter, 0)
	limiter.mutex.Lock()
	trackedClients := len(limiter.openPerClient)
	limiter.mutex.Unlock()
	if trackedClients != 0 {
		t.Fatalf("limiter still tracks %d clients with no open connection", trackedClients)
	}
}

// A trusted proxy carries every client behind it, so only the node-wide cap
// applies to its connections.
func TestConnectionLimiterExemptsTrustedProxyFromPerClientCap(t *testing.T) {
	trustedProxies, err := ParseTrustedProxies("127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	const maxConnections = 6
	address, limiter := startLimitedServer(t, ConnectionLimiterConfig{
		MaxConnections: maxConnections, MaxConnectionsPerClient: 2, TrustedProxies: trustedProxies,
	})
	for range maxConnections {
		openServedConnection(t, address)
	}
	expectRefused(t, address, http.StatusServiceUnavailable)
	if open := limiter.OpenConnections(); open != maxConnections {
		t.Fatalf("open connections = %d, want %d", open, maxConnections)
	}
}

// IPv6 clients share a per-client count by /64, like the rate limiter.
func TestConnectionLimiterKeysClientsLikeTheRateLimiter(t *testing.T) {
	limiter := NewConnectionLimiter(ConnectionLimiterConfig{MaxConnections: 10, MaxConnectionsPerClient: 1})
	firstKey, firstCounted := limiter.clientKeyFor(&net.TCPAddr{IP: net.ParseIP("2001:db8:1:2::1"), Port: 1000})
	secondKey, secondCounted := limiter.clientKeyFor(&net.TCPAddr{IP: net.ParseIP("2001:db8:1:2:ffff::9"), Port: 2000})
	otherKey, _ := limiter.clientKeyFor(&net.TCPAddr{IP: net.ParseIP("2001:db8:1:3::1"), Port: 3000})
	if !firstCounted || !secondCounted || firstKey != secondKey || firstKey == otherKey {
		t.Fatalf("keys: %v %v %v", firstKey, secondKey, otherKey)
	}
	if limiter.admit(firstKey, true) != LimitAllowed {
		t.Fatal("first connection refused")
	}
	if limiter.admit(secondKey, true) != LimitClient {
		t.Fatal("second address in the same /64 was not counted with the first")
	}
	if limiter.admit(otherKey, true) != LimitAllowed {
		t.Fatal("a different /64 was refused")
	}
}
