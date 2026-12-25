package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// operatorOnlyPaths are the two routes that move to the operator listener
// when NODE_OPERATOR_ADDR is set (#222).
var operatorOnlyPaths = []string{"/v1/metrics", "/v1/status"}

func serveRecorded(handler http.Handler, method, path string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, nil)
	// A browser-style Origin, so a handler that applies CORS would show it.
	request.Header.Set("Origin", "https://example.test")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// TestMainRouterServesMetricsAndStatusWithoutOperatorListener pins the
// default: with NODE_OPERATOR_ADDR unset nothing moves.
func TestMainRouterServesMetricsAndStatusWithoutOperatorListener(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	mainRouter := server.Router()

	for _, path := range append([]string{"/v1/health"}, operatorOnlyPaths...) {
		if response := serveRecorded(mainRouter, http.MethodGet, path); response.Code != http.StatusOK {
			t.Errorf("GET %s on the main router with the operator listener off: status %d, want 200", path, response.Code)
		}
	}
	metricsBody := serveRecorded(mainRouter, http.MethodGet, "/v1/metrics").Body.String()
	if !strings.Contains(metricsBody, "go_goroutines") {
		t.Errorf("GET /v1/metrics on the main router did not return the Prometheus registry:\n%.300s", metricsBody)
	}
}

// TestMainRouterHidesMetricsAndStatusWithOperatorListener checks that the
// two routes are gone from the main router, and that what a caller sees is
// exactly what any unknown path gets, for GET and for OPTIONS.
func TestMainRouterHidesMetricsAndStatusWithOperatorListener(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	server.operatorListenerEnabled = true
	mainRouter := server.Router()

	for _, method := range []string{http.MethodGet, http.MethodOptions} {
		unknownPathResponse := serveRecorded(mainRouter, method, "/v1/no-such-route")
		if unknownPathResponse.Code != http.StatusNotFound {
			t.Fatalf("%s on an unknown path: status %d, want 404", method, unknownPathResponse.Code)
		}
		for _, path := range operatorOnlyPaths {
			response := serveRecorded(mainRouter, method, path)
			if response.Code != http.StatusNotFound {
				t.Errorf("%s %s on the main router with the operator listener on: status %d, want 404", method, path, response.Code)
			}
			if response.Body.String() != unknownPathResponse.Body.String() {
				t.Errorf("%s %s body %q differs from an unknown path's %q", method, path, response.Body.String(), unknownPathResponse.Body.String())
			}
			if fmt.Sprint(response.Header()) != fmt.Sprint(unknownPathResponse.Header()) {
				t.Errorf("%s %s headers %v differ from an unknown path's %v", method, path, response.Header(), unknownPathResponse.Header())
			}
		}
	}

	if response := serveRecorded(mainRouter, http.MethodGet, "/v1/health"); response.Code != http.StatusOK {
		t.Errorf("GET /v1/health on the main router with the operator listener on: status %d, want 200", response.Code)
	}
	// The rest of the main router is untouched.
	for _, path := range []string{"/v1/keys", "/v1/topology"} {
		if response := serveRecorded(mainRouter, http.MethodGet, path); response.Code != http.StatusOK {
			t.Errorf("GET %s on the main router with the operator listener on: status %d, want 200", path, response.Code)
		}
	}
}

// TestOperatorHandlerServesOnlyDiagnostics checks the operator listener's
// whole surface: metrics, status and health by GET, nothing else.
func TestOperatorHandlerServesOnlyDiagnostics(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	server.operatorListenerEnabled = true
	operatorHandler := server.operatorHandler()

	for _, path := range []string{"/v1/metrics", "/v1/status", "/v1/health"} {
		response := serveRecorded(operatorHandler, http.MethodGet, path)
		if response.Code != http.StatusOK {
			t.Errorf("GET %s on the operator handler: status %d, want 200", path, response.Code)
		}
		for headerName := range response.Header() {
			if strings.HasPrefix(headerName, "Access-Control-") {
				t.Errorf("GET %s on the operator handler set CORS header %s", path, headerName)
			}
		}
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodOptions, http.MethodHead} {
			if refused := serveRecorded(operatorHandler, method, path); refused.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s %s on the operator handler: status %d, want 405", method, path, refused.Code)
			}
		}
	}
	if metricsBody := serveRecorded(operatorHandler, http.MethodGet, "/v1/metrics").Body.String(); !strings.Contains(metricsBody, "go_goroutines") {
		t.Errorf("GET /v1/metrics on the operator handler did not return the Prometheus registry:\n%.300s", metricsBody)
	}
	if statusBody := serveRecorded(operatorHandler, http.MethodGet, "/v1/status").Body.String(); !strings.Contains(statusBody, `"goroutines"`) {
		t.Errorf("GET /v1/status on the operator handler did not return runtime statistics: %s", statusBody)
	}

	routesNotOnTheOperatorListener := []struct{ method, path string }{
		{http.MethodGet, "/v1/data/some-key"},
		{http.MethodHead, "/v1/data/some-key"},
		{http.MethodPut, "/v1/data/some-key"},
		{http.MethodGet, "/v1/keys"},
		{http.MethodGet, "/v1/topology"},
		{http.MethodGet, "/v1/stream"},
		{http.MethodPost, "/v1/gossip/message"},
		{http.MethodPost, "/v1/bootstrap"},
		{http.MethodGet, "/v1/ws"},
		{http.MethodGet, "/debug/pprof/"},
		{http.MethodGet, "/"},
	}
	for _, route := range routesNotOnTheOperatorListener {
		if response := serveRecorded(operatorHandler, route.method, route.path); response.Code != http.StatusNotFound {
			t.Errorf("%s %s on the operator handler: status %d, want 404", route.method, route.path, response.Code)
		}
	}
}

func TestBindOperatorListenerUnsetOpensNothing(t *testing.T) {
	listener, err := bindOperatorListener("", 8080, true, "127.0.0.1:6060")
	if err != nil || listener != nil {
		t.Fatalf("bindOperatorListener(\"\") = %v, %v; want no listener and no error", listener, err)
	}
}

func TestBindOperatorListenerRefusesBadAddresses(t *testing.T) {
	occupying, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy a port: %v", err)
	}
	defer occupying.Close()
	occupiedAddress := occupying.Addr().String()

	cases := []struct {
		name              string
		configuredAddress string
		mainHTTPPort      int
		pprofEnabled      bool
		pprofAddress      string
		wantInError       string
	}{
		{"no port", "127.0.0.1", 8080, false, "127.0.0.1:6060", "not a host:port address"},
		{"port only without colon", "9100", 8080, false, "127.0.0.1:6060", "not a host:port address"},
		{"port not a number", "127.0.0.1:metrics", 8080, false, "127.0.0.1:6060", "is not a number from 0 to 65535"},
		{"port out of range", "127.0.0.1:70000", 8080, false, "127.0.0.1:6060", "is not a number from 0 to 65535"},
		{"same port as the main listener", "127.0.0.1:8080", 8080, false, "127.0.0.1:6060", "main HTTP port"},
		{"same port as the main listener on every interface", ":8080", 8080, false, "127.0.0.1:6060", "main HTTP port"},
		{"same port as enabled pprof", "127.0.0.1:6060", 8080, true, "127.0.0.1:6060", "pprof listener's port"},
		{"address in use", occupiedAddress, 8080, false, "127.0.0.1:6060", "address already in use"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			listener, err := bindOperatorListener(testCase.configuredAddress, testCase.mainHTTPPort, testCase.pprofEnabled, testCase.pprofAddress)
			if err == nil {
				listener.Close()
				t.Fatalf("bindOperatorListener(%q) bound %s, want an error", testCase.configuredAddress, listener.Addr())
			}
			if !strings.Contains(err.Error(), testCase.wantInError) || !strings.Contains(err.Error(), operatorAddressSetting) {
				t.Fatalf("bindOperatorListener(%q) error %q, want it to name %s and contain %q",
					testCase.configuredAddress, err, operatorAddressSetting, testCase.wantInError)
			}
		})
	}
}

// TestBindOperatorListenerIgnoresDisabledPprofPort: the pprof address only
// matters when pprof is going to listen on it.
func TestBindOperatorListenerIgnoresDisabledPprofPort(t *testing.T) {
	freePort := freeTCPPort(t)
	operatorAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort))
	listener, err := bindOperatorListener(operatorAddress, 8080, false, operatorAddress)
	if err != nil {
		t.Fatalf("bindOperatorListener(%q) with pprof disabled: %v", operatorAddress, err)
	}
	listener.Close()
}

func startTestOperatorServer(t *testing.T, server *HTTPServer) (*operatorServer, string) {
	t.Helper()
	listener, err := bindOperatorListener("127.0.0.1:0", 8080, false, "127.0.0.1:6060")
	if err != nil {
		t.Fatalf("bind operator listener: %v", err)
	}
	server.operatorListenerEnabled = true
	operator := server.startOperatorServer(listener)
	if operator == nil {
		listener.Close()
		t.Fatal("startOperatorServer returned nil for a bound listener")
	}
	return operator, listener.Addr().String()
}

// TestOperatorServerServesAndShutsDown runs the operator server on a real
// listener: it answers a scrape, and after shutdown the serving goroutine
// has returned and the port no longer accepts connections.
func TestOperatorServerServesAndShutsDown(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	operator, operatorAddress := startTestOperatorServer(t, server)

	scrapeClient := &http.Client{Timeout: 5 * time.Second}
	defer scrapeClient.CloseIdleConnections()
	response, err := scrapeClient.Get("http://" + operatorAddress + "/v1/metrics")
	if err != nil {
		operator.shutdown()
		t.Fatalf("scrape the operator listener: %v", err)
	}
	metricsBody, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || !strings.Contains(string(metricsBody), "go_goroutines") {
		operator.shutdown()
		t.Fatalf("scrape: status %d, body:\n%.300s", response.StatusCode, metricsBody)
	}

	operator.shutdown()
	select {
	case <-operator.serveDone:
	default:
		t.Fatal("shutdown returned before the operator serving goroutine did")
	}
	if connection, err := net.DialTimeout("tcp", operatorAddress, time.Second); err == nil {
		connection.Close()
		t.Fatalf("operator listener %s still accepts connections after shutdown", operatorAddress)
	}
}

// TestOperatorShutdownDoesNotWaitForStalledRequest holds a request open on
// the operator listener (its headers never finish) and checks that shutdown
// returns at its own short deadline, not when the request would time out.
func TestOperatorShutdownDoesNotWaitForStalledRequest(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	operator, operatorAddress := startTestOperatorServer(t, server)
	operator.shutdownTimeout = 200 * time.Millisecond

	stalledConnection, err := net.Dial("tcp", operatorAddress)
	if err != nil {
		operator.shutdown()
		t.Fatalf("dial the operator listener: %v", err)
	}
	defer stalledConnection.Close()
	if _, err := stalledConnection.Write([]byte("GET /v1/metrics HTTP/1.1\r\nHost: operator\r\n")); err != nil {
		operator.shutdown()
		t.Fatalf("write a partial request: %v", err)
	}
	time.Sleep(200 * time.Millisecond) // the server has read the first bytes: the connection is active

	shutdownStarted := time.Now()
	shutdownReturned := make(chan struct{})
	go func() {
		operator.shutdown()
		close(shutdownReturned)
	}()
	select {
	case <-shutdownReturned:
	case <-time.After(5 * time.Second):
		t.Fatal("operator shutdown still waiting after 5s for a request that never completes (the header timeout is 10s)")
	}
	if waited := time.Since(shutdownStarted); waited < operator.shutdownTimeout {
		t.Fatalf("shutdown returned after %s, before its %s deadline: the stalled request was not in flight", waited, operator.shutdownTimeout)
	}
	_ = stalledConnection.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := stalledConnection.Read(make([]byte, 1)); err == nil {
		t.Fatal("the stalled connection is still open after operator shutdown")
	} else if networkError, ok := err.(net.Error); ok && networkError.Timeout() {
		t.Fatal("the stalled connection was not closed by operator shutdown")
	}
}

func TestOperatorServerOffIsNil(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	operator := server.startOperatorServer(nil)
	if operator != nil {
		t.Fatal("startOperatorServer(nil) started a server")
	}
	operator.shutdown() // must not panic
}

func TestOperatorStartupLine(t *testing.T) {
	offLine := operatorStartupLine(nil)
	if !strings.Contains(offLine, "served on the main listener") || !strings.Contains(offLine, operatorAddressSetting) {
		t.Errorf("startup line with the listener off: %q", offLine)
	}
	boundAddress := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9100}
	onLine := operatorStartupLine(boundAddress)
	if !strings.Contains(onLine, "Operator listener bound to 127.0.0.1:9100 ") || !strings.Contains(onLine, "404") {
		t.Errorf("startup line with the listener on: %q", onLine)
	}
}
