package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/node"
	"sopholeth/internal/transport/ws"
	"sopholeth/internal/tree"
)

// newSubstrateTestServer spins up an HTTPServer running as a substrate
// (inbound=true) with a single-node cluster behind it. Returns the test
// httptest.Server, the cluster node (for direct store inspection), the
// tree manager (for state assertions), and a cleanup func.
func newSubstrateTestServer(t *testing.T) (*httptest.Server, *cluster.ClusterNode, *tree.Manager, func()) {
	t.Helper()
	return newSubstrateTestServerWith(t, 1, 5*time.Second)
}

// newSubstrateTestServerWith is newSubstrateTestServer with a chosen
// replication factor and write timeout, for tests that need a quorum the
// local write alone cannot meet.
func newSubstrateTestServerWith(t *testing.T, replicationFactor int, writeTimeout time.Duration) (*httptest.Server, *cluster.ClusterNode, *tree.Manager, func()) {
	t.Helper()
	return newSubstrateTestServerWithTree(t, replicationFactor, writeTimeout,
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})
}

// newSubstrateTestServerWithTree is newSubstrateTestServerWith with chosen
// tree manager options, for tests that shorten the hello timeout or the
// heartbeat interval or change the child cap.
func newSubstrateTestServerWithTree(t *testing.T, replicationFactor int, writeTimeout time.Duration, treeOptions tree.Options) (*httptest.Server, *cluster.ClusterNode, *tree.Manager, func()) {
	t.Helper()
	server, cn, tm, stopNode := newSubstrateHTTPServerWithTree(t, replicationFactor, writeTimeout, treeOptions)

	outerMux := http.NewServeMux()
	outerMux.HandleFunc("/v1/ws", server.wsHandler)
	outerMux.Handle("/", server.Router())
	srv := httptest.NewServer(outerMux)

	cleanup := func() {
		srv.Close()
		stopNode()
	}
	return srv, cn, tm, cleanup
}

// newSubstrateHTTPServer builds the substrate HTTPServer without a listener,
// for tests that serve it their own way.
func newSubstrateHTTPServer(t *testing.T, replicationFactor int, writeTimeout time.Duration) (*HTTPServer, *cluster.ClusterNode, *tree.Manager, func()) {
	t.Helper()
	return newSubstrateHTTPServerWithTree(t, replicationFactor, writeTimeout,
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})
}

func newSubstrateHTTPServerWithTree(t *testing.T, replicationFactor int, writeTimeout time.Duration, treeOptions tree.Options) (*HTTPServer, *cluster.ClusterNode, *tree.Manager, func()) {
	t.Helper()
	cn := cluster.NewClusterNode(
		"substrate-1", "127.0.0.1", 0, 0,
		replicationFactor, 0, writeTimeout, "", "default",
	)
	ctx, cancel := context.WithCancel(context.Background())
	if err := cn.Start(ctx, nil); err != nil {
		t.Fatalf("cluster start: %v", err)
	}
	tm := tree.NewManager(
		&gossip.Node{ID: "substrate-1", Address: "127.0.0.1", Port: 0, HTTPPort: 0, Enclave: "default"},
		clusterPeerer{cn: cn},
		treeOptions,
	)
	cn.SetChildBroadcaster(tm)

	securityMW := node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit:      node.RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 2000, GlobalRate: 100000, GlobalBurst: 200000},
		PeerRate:       100000,
		PeerBurst:      200000,
		MaxRequestSize: 10 * 1024 * 1024,
	})
	server := &HTTPServer{
		clusterNode: cn,
		treeManager: tm,
		nodeID:      "substrate-1",
		network:     "private",
		minTTL:      300,
		maxTTL:      86400,
		startTime:   time.Now(),
		securityMW:  securityMW,
	}

	stopNode := func() {
		securityMW.Close()
		tm.Stop()
		cn.Stop()
		cancel()
	}
	return server, cn, tm, stopNode
}

// dialWS opens a raw WS to the given httptest server's /v1/ws.
func dialWS(t *testing.T, srv *httptest.Server) *ws.Connection {
	t.Helper()
	u, _ := url.Parse(srv.URL)
	wsURL := "ws://" + u.Host + "/v1/ws"
	d := &gws.Dialer{HandshakeTimeout: 2 * time.Second}
	raw, resp, err := d.Dial(wsURL, nil)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatalf("dial /v1/ws: %v", err)
	}
	return ws.NewConnection(raw, "")
}

// TestWSAttachHandshake exercises the hello/welcome handshake against the
// real HTTPServer wiring — verifies that /v1/ws is routed, the tree
// manager handles hello, and welcome reaches the client.
func TestWSAttachHandshake(t *testing.T) {
	srv, _, tm, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	client := dialWS(t, srv)
	defer client.Close(gws.CloseNormalClosure, "")

	welcomeCh := make(chan *ws.WelcomePayload, 1)
	client.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
		if msg.Type != ws.AttachmentTypeWelcome {
			return
		}
		var w ws.WelcomePayload
		if err := json.Unmarshal(msg.Payload, &w); err == nil {
			welcomeCh <- &w
		}
	})

	hello := ws.HelloPayload{
		NodeID: "transient-A", Enclave: "default",
		Address: "10.0.0.1", HTTPPort: 0,
		Capabilities: ws.Capabilities{Inbound: "false"},
	}
	if err := client.SendAttachment(ws.AttachmentTypeHello, hello); err != nil {
		t.Fatalf("send hello: %v", err)
	}

	select {
	case w := <-welcomeCh:
		if w.YourPosition.ParentID != "substrate-1" {
			t.Errorf("parent_id: %q", w.YourPosition.ParentID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no welcome received")
	}

	// Wait briefly for child registration (HandleHello may complete after
	// the welcome was sent — both happen in the same goroutine; in practice
	// child is registered before SendAttachment returns, but be defensive).
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if tm.HasChild("transient-A") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !tm.HasChild("transient-A") {
		t.Errorf("tm.HasChild(transient-A) = false; child not registered")
	}
}

// TestWSReceivePathFanout exercises phase 5: when the substrate stores a
// PUT (e.g., received via HTTP gossip from an enclave peer), it fans the
// replica out over WS to attached transients. Here we drive
// HandleGossipMessage directly (simulating an HTTP arrival) and verify
// the attached WS client receives the PUT.
func TestWSReceivePathFanout(t *testing.T) {
	srv, cn, _, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	client := dialWS(t, srv)
	defer client.Close(gws.CloseNormalClosure, "")

	gotPut := make(chan *gossip.Message, 1)
	client.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypePut {
			gotPut <- m
		}
	})

	welcomeCh := make(chan struct{}, 1)
	client.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
		if msg.Type == ws.AttachmentTypeWelcome {
			select {
			case welcomeCh <- struct{}{}:
			default:
			}
		}
	})
	if err := client.SendAttachment(ws.AttachmentTypeHello, ws.HelloPayload{
		NodeID: "transient-B", Enclave: "default",
		Capabilities: ws.Capabilities{Inbound: "false"},
	}); err != nil {
		t.Fatalf("hello: %v", err)
	}
	select {
	case <-welcomeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("no welcome for transient-B")
	}

	// Simulate a PUT arriving from another enclave peer via HTTP gossip.
	msg := &gossip.Message{
		Type:      gossip.MessageTypePut,
		From:      "some-other-peer",
		Key:       "other-agents-key",
		Data:      []byte("other-agents-value"),
		TTL:       300,
		Timestamp: time.Now(),
		MessageID: "http-put-1",
	}
	if err := cn.HandleGossipMessage(msg); err != nil {
		t.Fatalf("HandleGossipMessage: %v", err)
	}

	select {
	case r := <-gotPut:
		if r.MessageID != "http-put-1" {
			t.Errorf("MessageID: %q", r.MessageID)
		}
		if r.Key != "other-agents-key" {
			t.Errorf("Key: %q", r.Key)
		}
		if string(r.Data) != "other-agents-value" {
			t.Errorf("Data: %q", r.Data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("attached transient never received fan-out")
	}
}

// TestWSClientPutOnSubstrateFansOutToSameEnclaveChildren verifies that a write
// a client submits directly to a substrate (HTTP PUT → ClusterNode.Put) reaches
// attached children in the substrate's enclave, does not reach cross-enclave
// children, and is stored once if a child receives the same write both down the
// WS attachment and over HTTP gossip.
func TestWSClientPutOnSubstrateFansOutToSameEnclaveChildren(t *testing.T) {
	srv, _, _, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	sameEnclave := attachRawChild(t, srv, "transient-same", "default")
	defer sameEnclave.Close(gws.CloseNormalClosure, "")
	samePuts := make(chan *gossip.Message, 2)
	sameEnclave.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypePut {
			samePuts <- m
		}
	})

	crossEnclave := attachRawChild(t, srv, "transient-cross", "other-enclave")
	defer crossEnclave.Close(gws.CloseNormalClosure, "")
	crossPuts := make(chan *gossip.Message, 2)
	crossEnclave.OnMessage(func(m *gossip.Message) {
		if m.Type == gossip.MessageTypePut {
			crossPuts <- m
		}
	})

	req, err := http.NewRequest(http.MethodPut, srv.URL+"/v1/data/substrate-client-key", strings.NewReader("from-client"))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("X-TTL", "600")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP PUT: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("HTTP PUT status = %d, want 201", resp.StatusCode)
	}

	var received *gossip.Message
	select {
	case received = <-samePuts:
	case <-time.After(2 * time.Second):
		t.Fatal("same-enclave child never received substrate client PUT")
	}
	if received.From != "substrate-1" {
		t.Errorf("From = %q, want substrate-1", received.From)
	}
	if received.Key != "substrate-client-key" {
		t.Errorf("Key = %q, want substrate-client-key", received.Key)
	}
	if string(received.Data) != "from-client" {
		t.Errorf("Data = %q, want from-client", received.Data)
	}
	if received.TTL != 600 {
		t.Errorf("TTL = %d, want 600", received.TTL)
	}
	if received.MessageID == "" {
		t.Error("MessageID is empty")
	}

	select {
	case leaked := <-crossPuts:
		t.Fatalf("cross-enclave child received substrate client PUT: %+v", leaked)
	case <-time.After(200 * time.Millisecond):
	}

	// A child that receives the same write down its WS pipe and again via HTTP
	// gossip must store it only once (deduped by MessageID).
	childNode := cluster.NewClusterNode("transient-same", "127.0.0.1", 0, 0, 1, 0, 2*time.Second, "", "default")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := childNode.Start(ctx, nil); err != nil {
		t.Fatalf("start child node: %v", err)
	}
	defer childNode.Stop()

	_, sub, err := childNode.Subscribe()
	if err != nil {
		t.Fatalf("subscribe child store: %v", err)
	}
	defer sub.Close()

	if err := childNode.HandleGossipMessage(received); err != nil {
		t.Fatalf("first arrival (WS): %v", err)
	}
	// Simulate second arrival over HTTP gossip with the same MessageID.
	duplicate := *received
	if err := childNode.HandleGossipMessage(&duplicate); err != nil {
		t.Fatalf("second arrival (HTTP gossip): %v", err)
	}

	select {
	case ev := <-sub.Events():
		if ev.Kind != "put" || ev.Entry.Key != "substrate-client-key" {
			t.Fatalf("unexpected first store event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("child store did not record the write")
	}
	select {
	case extra := <-sub.Events():
		t.Fatalf("duplicate arrival caused a second store write: %+v", extra)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestWSRejectIfTransient verifies that nodes with inbound=false return
// 404 on /v1/ws — transients shouldn't expose the endpoint at all.
func TestWSRejectIfTransient(t *testing.T) {
	cn := cluster.NewClusterNode("transient-1", "127.0.0.1", 0, 0, 1, 0, 5*time.Second, "", "default")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := cn.Start(ctx, nil); err != nil {
		t.Fatalf("cluster: %v", err)
	}
	defer cn.Stop()

	tm := tree.NewManager(
		&gossip.Node{ID: "transient-1", Address: "127.0.0.1", Enclave: "default"},
		clusterPeerer{cn: cn},
		tree.Options{Inbound: tree.InboundFalse, MaxChildren: 0},
	)
	defer tm.Stop()

	securityMW := node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit:      node.RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 2000, GlobalRate: 100000, GlobalBurst: 200000},
		PeerRate:       100000,
		PeerBurst:      200000,
		MaxRequestSize: 10 * 1024 * 1024,
	})
	defer securityMW.Close()

	server := &HTTPServer{
		clusterNode: cn,
		treeManager: tm,
		nodeID:      "transient-1",
		network:     "private",
		minTTL:      300,
		maxTTL:      86400,
		startTime:   time.Now(),
		securityMW:  securityMW,
	}

	outerMux := http.NewServeMux()
	outerMux.HandleFunc("/v1/ws", server.wsHandler)
	outerMux.Handle("/", server.Router())
	srv := httptest.NewServer(outerMux)
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	wsURL := "ws://" + u.Host + "/v1/ws"
	_, resp, err := (&gws.Dialer{HandshakeTimeout: 2 * time.Second}).Dial(wsURL, nil)
	if err == nil {
		t.Fatal("expected dial to fail on transient /v1/ws")
	}
	if resp != nil {
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("status: %d want 404", resp.StatusCode)
		}
	} else if !strings.Contains(err.Error(), "404") {
		t.Errorf("err: %v want 404-ish", err)
	}
}
