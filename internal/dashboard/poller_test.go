package dashboard

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeNode is a tiny in-memory node: serves /v1/topology, /v1/status,
// and /v1/metrics with operator-supplied payloads. Used by poller tests to
// stand up small clusters without touching the network.
type fakeNode struct {
	srv      *httptest.Server
	id       string
	enclave  string
	peers    []peerEntry
	uptime   string
	memAlloc int64
	gor      int
	metrics  map[string]uint64
	httpPort int
	host     string
}

func startFakeNode(t *testing.T, id, enclave string) *fakeNode {
	t.Helper()
	fn := &fakeNode{id: id, enclave: enclave, uptime: "1h"}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/topology", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"node_id":%q,"enclave":%q,"peers":[`, fn.id, fn.enclave)
		for i, p := range fn.peers {
			if i > 0 {
				w.Write([]byte(","))
			}
			fmt.Fprintf(w, `{"id":%q,"address":%q,"http_port":%d,"enclave":%q}`, p.ID, p.Address, p.HTTPPort, p.Enclave)
		}
		w.Write([]byte(`]}`))
	})
	mux.HandleFunc("/v1/status", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"node_id":%q,"enclave":%q,"uptime":%q,"memory":{"alloc":%d},"goroutines":%d}`,
			fn.id, fn.enclave, fn.uptime, fn.memAlloc, fn.gor)
	})
	mux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, _ *http.Request) {
		for k, v := range fn.metrics {
			fmt.Fprintf(w, "%s %d\n", k, v)
		}
	})
	fn.srv = httptest.NewServer(mux)
	t.Cleanup(fn.srv.Close)

	u, _ := url.Parse(fn.srv.URL)
	host, portStr, _ := strings.Cut(u.Host, ":")
	port, _ := strconv.Atoi(portStr)
	fn.host = host
	fn.httpPort = port
	return fn
}

func TestPollerWalksFullCluster(t *testing.T) {
	a := startFakeNode(t, "node-a", "default")
	b := startFakeNode(t, "node-b", "default")
	c := startFakeNode(t, "node-c", "default")
	// Wire peer awareness — a knows b and c; b knows a and c; c knows a and b.
	a.peers = []peerEntry{
		{ID: "node-b", Address: b.host, HTTPPort: b.httpPort, Enclave: "default"},
		{ID: "node-c", Address: c.host, HTTPPort: c.httpPort, Enclave: "default"},
	}
	b.peers = []peerEntry{
		{ID: "node-a", Address: a.host, HTTPPort: a.httpPort, Enclave: "default"},
		{ID: "node-c", Address: c.host, HTTPPort: c.httpPort, Enclave: "default"},
	}
	c.peers = []peerEntry{
		{ID: "node-a", Address: a.host, HTTPPort: a.httpPort, Enclave: "default"},
		{ID: "node-b", Address: b.host, HTTPPort: b.httpPort, Enclave: "default"},
	}
	a.metrics = map[string]uint64{
		"gossip_peer_joins_total":     5,
		"gossip_peer_evictions_total": 1,
		"gossip_ping_failures_total":  2,
	}

	p := NewPoller(4, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := p.Walk(ctx, []string{fmt.Sprintf("%s:%d", a.host, a.httpPort)})

	if len(results) != 3 {
		t.Fatalf("expected 3 nodes discovered, got %d (%+v)", len(results), results)
	}
	for _, id := range []string{"node-a", "node-b", "node-c"} {
		r, ok := results[id]
		if !ok {
			t.Errorf("missing %s in walk results", id)
			continue
		}
		if r.unreachable {
			t.Errorf("%s should not be unreachable", id)
		}
	}
	if results["node-a"].metrics.PeerJoinsTotal != 5 {
		t.Errorf("metrics not propagated: %+v", results["node-a"].metrics)
	}
}

func TestPollerMarksUnreachableOnTopologyFailure(t *testing.T) {
	// Use a server that refuses connections — close immediately.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)

	p := NewPoller(2, 1*time.Second)
	results := p.Walk(context.Background(), []string{u.Host})
	if len(results) != 1 {
		t.Fatalf("expected 1 result for unreachable seed, got %d", len(results))
	}
	for _, r := range results {
		if !r.unreachable {
			t.Errorf("expected unreachable=true for 500 response")
		}
	}
}

func TestParseMetricsExtractsCounters(t *testing.T) {
	text := `# HELP gossip_peer_joins_total foo
# TYPE gossip_peer_joins_total counter
gossip_peer_joins_total 12
gossip_peer_evictions_total 3
gossip_ping_failures_total 1
unrelated_metric 999
go_gc_duration_seconds{quantile="0"} 0.001
`
	m := parseMetrics(text)
	if m.PeerJoinsTotal != 12 || m.PeerEvictionsTotal != 3 || m.PingFailuresTotal != 1 {
		t.Errorf("unexpected metrics: %+v", m)
	}
}

func TestNormalizeAddrsDropsGarbage(t *testing.T) {
	out := normalizeAddrs([]string{
		"10.0.0.1:18080",
		"  10.0.0.2:18080  ",
		"bad-line",
		"",
		"10.0.0.3:notaport",
	})
	if len(out) != 2 {
		t.Fatalf("expected 2 valid entries, got %d: %+v", len(out), out)
	}
	if !out["10.0.0.1:18080"] || !out["10.0.0.2:18080"] {
		t.Errorf("missing expected entries: %+v", out)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResponse(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// TestPollerWalkDoesNotDeadlockOnHostileLargeTopology verifies CLO-172 (#176):
// a node advertising more peers than the old 256-slot channel buffer (and even
// more than MaxVisitedNodes) must not wedge worker goroutines until timeout.
func TestPollerWalkDoesNotDeadlockOnHostileLargeTopology(t *testing.T) {
	// Build a seed advertising 1200 fabricated peers (exceeding both the old
	// 256 queue cap and MaxVisitedNodes=1024).
	seedPeers := make([]peerEntry, 0, 1200)
	for i := range 1200 {
		seedPeers = append(seedPeers, peerEntry{
			ID:       fmt.Sprintf("fab-%d", i),
			Address:  fmt.Sprintf("10.0.%d.%d", i/250, (i%250)+1),
			HTTPPort: 8080,
			Enclave:  "default",
		})
	}
	seedTopoBytes, err := json.Marshal(topologyResponse{
		NodeID:  "hostile-seed",
		Enclave: "default",
		Peers:   seedPeers,
	})
	if err != nil {
		t.Fatal(err)
	}
	seedTopo := string(seedTopoBytes)

	// Use 1 worker to maximize backpressure: with a bounded queue smaller than
	// MaxVisitedNodes, the single worker deadlocks immediately while enqueuing
	// the seed's peers.
	p := NewPoller(1, 1*time.Second)
	p.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/v1/topology":
			if req.URL.Host == "10.99.0.1:8080" {
				return jsonResponse(seedTopo), nil
			}
			return jsonResponse(fmt.Sprintf(`{"node_id":%q,"enclave":"default","peers":[]}`, req.URL.Host)), nil
		case "/v1/status":
			return jsonResponse(`{"node_id":"","enclave":"default","uptime":"1m","memory":{"alloc":0},"goroutines":1}`), nil
		case "/v1/metrics":
			return jsonResponse(""), nil
		default:
			return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	results := p.Walk(ctx, []string{"10.99.0.1:8080"})
	if ctx.Err() != nil {
		t.Fatalf("Walk timed out instead of completing cleanly: %v", ctx.Err())
	}
	if len(results) != MaxVisitedNodes {
		t.Fatalf("expected exactly MaxVisitedNodes (%d) results, got %d", MaxVisitedNodes, len(results))
	}
}

// TestPollerWalkHandlesAllInvalidSeedsWithoutHanging verifies that when seeds
// are non-empty but none parses as host:port, Walk returns immediately rather
// than blocking workers forever on an unclosed queue.
func TestPollerWalkHandlesAllInvalidSeedsWithoutHanging(t *testing.T) {
	p := NewPoller(4, 1*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan map[string]pollResult, 1)
	go func() {
		done <- p.Walk(ctx, []string{"not-a-hostport", "https://example.com"})
	}()

	select {
	case results := <-done:
		if len(results) != 0 {
			t.Fatalf("expected 0 results for invalid seeds, got %d", len(results))
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Walk hung on invalid seeds")
	}
}

// TestPollerWalkCancelsCleanlyDuringEnqueue verifies that cancelling ctx while
// workers are discovering and enqueuing peers exits promptly without leaking
// goroutines or panicking on queue close.
func TestPollerWalkCancelsCleanlyDuringEnqueue(t *testing.T) {
	peers := make([]peerEntry, 0, 400)
	for i := range 400 {
		peers = append(peers, peerEntry{
			ID:       fmt.Sprintf("peer-%d", i),
			Address:  fmt.Sprintf("10.1.%d.%d", i/250, (i%250)+1),
			HTTPPort: 8080,
			Enclave:  "default",
		})
	}
	topoBytes, err := json.Marshal(topologyResponse{NodeID: "seed", Enclave: "default", Peers: peers})
	if err != nil {
		t.Fatal(err)
	}
	topo := string(topoBytes)

	ctx, cancel := context.WithCancel(context.Background())
	var seen atomic.Int32

	p := NewPoller(8, 2*time.Second)
	p.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if seen.Add(1) >= 5 {
			cancel()
		}
		if err := req.Context().Err(); err != nil {
			return nil, err
		}
		switch req.URL.Path {
		case "/v1/topology":
			return jsonResponse(topo), nil
		case "/v1/status":
			return jsonResponse(`{"node_id":"","enclave":"default","uptime":"1m","memory":{"alloc":0},"goroutines":1}`), nil
		default:
			return jsonResponse(""), nil
		}
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = p.Walk(ctx, []string{"10.99.0.1:8080"})
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Walk did not exit promptly after context cancellation")
	}
}

// TestPollerKeepsNodeWhoseStatusAndMetricsAnswer404 covers a node that runs
// an operator listener (NODE_OPERATOR_ADDR): its main listener, the address
// topology advertises, answers 404 for /v1/status and /v1/metrics. The node
// must stay in the walk as reachable, with its identity from topology and
// its peers followed; only its status and metrics figures are missing.
func TestPollerKeepsNodeWhoseStatusAndMetricsAnswer404(t *testing.T) {
	ordinaryNode := startFakeNode(t, "node-ordinary", "default")
	ordinaryNode.uptime = "2h"

	var statusRequests, metricsRequests atomic.Int64
	operatorListenerNodeMux := http.NewServeMux()
	operatorListenerNodeMux.HandleFunc("/v1/topology", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"node_id":"node-operator-listener","enclave":"default","peers":[{"id":"node-ordinary","address":%q,"http_port":%d,"enclave":"default"}]}`,
			ordinaryNode.host, ordinaryNode.httpPort)
	})
	operatorListenerNodeMux.HandleFunc("/v1/status", func(w http.ResponseWriter, r *http.Request) {
		statusRequests.Add(1)
		http.NotFound(w, r)
	})
	operatorListenerNodeMux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		metricsRequests.Add(1)
		http.NotFound(w, r)
	})
	operatorListenerNode := httptest.NewServer(operatorListenerNodeMux)
	t.Cleanup(operatorListenerNode.Close)

	poller := NewPoller(2, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := poller.Walk(ctx, []string{strings.TrimPrefix(operatorListenerNode.URL, "http://")})

	if len(results) != 2 {
		t.Fatalf("expected both nodes in the walk, got %d (%+v)", len(results), results)
	}
	hidden, found := results["node-operator-listener"]
	if !found {
		t.Fatalf("node answering 404 for status and metrics was dropped from the walk: %+v", results)
	}
	if statusRequests.Load() == 0 || metricsRequests.Load() == 0 {
		t.Fatalf("poller made %d status and %d metrics requests; the test did not exercise the 404s", statusRequests.Load(), metricsRequests.Load())
	}
	if hidden.unreachable {
		t.Error("node answering 404 for status and metrics is marked unreachable; topology answered")
	}
	if hidden.addr.Enclave != "default" || len(hidden.peers) != 1 {
		t.Errorf("identity and peers must come from topology: %+v", hidden)
	}
	if hidden.status.Uptime != "" || hidden.status.Goroutines != 0 || hidden.metrics != (NodeMetrics{}) {
		t.Errorf("status and metrics should be empty after a 404: status %+v metrics %+v", hidden.status, hidden.metrics)
	}
	if ordinary, found := results["node-ordinary"]; !found || ordinary.unreachable || ordinary.status.Uptime != "2h" {
		t.Errorf("the peer of the 404 node was not polled normally: %+v", ordinary)
	}
}
