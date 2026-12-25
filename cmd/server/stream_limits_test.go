package main

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"sopholeth/internal/node"
)

// Tests for #218: the node-wide stream limit is a setting, and one client
// may hold only its share of the slots.
//
// The streams are real HTTP requests against the router. Each test names
// its clients by address: the server trusts the loopback proxy the test
// client is, so X-Forwarded-For decides which client a stream belongs to,
// as it does behind the public roots' nginx.

const streamLimitTestDeadline = 10 * time.Second

const (
	nodeFullRefusal   = "stream connection limit reached\n"
	clientFullRefusal = "stream connection limit reached for this client\n"
)

// streamLimitServer is a node with the given subscriber limit behind a
// trusted loopback proxy.
type streamLimitServer struct {
	node       *HTTPServer
	httpServer *httptest.Server
}

func newStreamLimitServer(t *testing.T, subscriberLimit int) *streamLimitServer {
	t.Helper()
	server, cleanup := newTestServer(t)
	trustedProxies, err := node.ParseTrustedProxies("true")
	if err != nil {
		t.Fatal(err)
	}
	server.securityMW.Close()
	server.securityMW = node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit:      node.RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 2000, GlobalRate: 100000, GlobalBurst: 200000},
		PeerRate:       100000,
		PeerBurst:      200000,
		MaxRequestSize: 10 * 1024 * 1024,
		TrustedProxies: trustedProxies,
	})
	server.streamDone = make(chan struct{})
	if err := server.clusterNode.SetStreamSubscriberLimit(subscriberLimit); err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Router())
	t.Cleanup(func() {
		httpServer.CloseClientConnections()
		httpServer.Close()
		server.securityMW.Close()
		cleanup()
	})
	return &streamLimitServer{node: server, httpServer: httpServer}
}

// openStream requests /v1/stream as clientAddress. On 200 it reads the
// snapshot event, so the stream is known to hold its slot, and returns a
// function that disconnects it. On any other status it returns the status,
// the body and the Retry-After header.
func (server *streamLimitServer) openStream(t *testing.T, clientAddress string) (disconnect func(), status int, refusal, retryAfter string) {
	t.Helper()
	requestContext, cancelRequest := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(requestContext, "GET", server.httpServer.URL+"/v1/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Forwarded-For", clientAddress)
	response, err := server.httpServer.Client().Do(request)
	if err != nil {
		cancelRequest()
		t.Fatalf("stream request as %s: %v", clientAddress, err)
	}
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		cancelRequest()
		return nil, response.StatusCode, string(body), response.Header.Get("Retry-After")
	}
	if kind, _ := readEvent(t, bufio.NewReader(response.Body)); kind != "snapshot" {
		t.Fatalf("first stream event for %s is %q, want snapshot", clientAddress, kind)
	}
	return func() {
		cancelRequest()
		response.Body.Close()
	}, http.StatusOK, "", ""
}

func (server *streamLimitServer) mustOpenStream(t *testing.T, clientAddress string) (disconnect func()) {
	t.Helper()
	disconnect, status, refusal, _ := server.openStream(t, clientAddress)
	if status != http.StatusOK {
		t.Fatalf("stream as %s refused with %d %q, want it accepted", clientAddress, status, strings.TrimSpace(refusal))
	}
	return disconnect
}

func (server *streamLimitServer) requireRefused(t *testing.T, clientAddress, wantRefusal string) {
	t.Helper()
	disconnect, status, refusal, retryAfter := server.openStream(t, clientAddress)
	if status == http.StatusOK {
		disconnect()
		t.Fatalf("stream as %s accepted, want 503 %q", clientAddress, strings.TrimSpace(wantRefusal))
	}
	if status != http.StatusServiceUnavailable || refusal != wantRefusal || retryAfter != "5" {
		t.Fatalf("stream as %s answered %d %q Retry-After %q, want 503 %q Retry-After 5",
			clientAddress, status, refusal, retryAfter, wantRefusal)
	}
}

// slotCounts reads the handler's own bookkeeping.
func (server *streamLimitServer) slotCounts() (active, clientsTracked int) {
	slots := &server.node.streamSlots
	slots.mutex.Lock()
	defer slots.mutex.Unlock()
	return slots.active, len(slots.activeByClient)
}

// waitForSlotCounts waits for the handlers of disconnected streams to
// return; a disconnect reaches the handler through its request context.
func (server *streamLimitServer) waitForSlotCounts(t *testing.T, wantActive, wantClientsTracked int) {
	t.Helper()
	deadline := time.Now().Add(streamLimitTestDeadline)
	for {
		active, clientsTracked := server.slotCounts()
		if active == wantActive && clientsTracked == wantClientsTracked {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d streams counted for %d clients, want %d for %d", active, clientsTracked, wantActive, wantClientsTracked)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStreamSlotsPerClientIsAQuarterAndNeverFewerThanTwo(t *testing.T) {
	for nodeLimit, wantPerClient := range map[int]int{1: 2, 2: 2, 8: 2, 11: 2, 12: 3, 32: 8, 64: 16, 1024: 256} {
		if perClient := streamSlotsPerClient(nodeLimit); perClient != wantPerClient {
			t.Errorf("streamSlotsPerClient(%d) = %d, want %d", nodeLimit, perClient, wantPerClient)
		}
	}
}

// The node-wide limit is the configured one: with every slot taken by
// clients inside their own share, one more stream is refused as "node full",
// and the slot a disconnect frees is taken by the next request.
func TestStreamNodeLimitRefusesOneMoreAndReusesAFreedSlot(t *testing.T) {
	for _, subscriberLimit := range []int{3, 6} {
		server := newStreamLimitServer(t, subscriberLimit)
		// One stream per client, so no client is near its share of two.
		disconnects := make([]func(), subscriberLimit)
		for index := range disconnects {
			disconnects[index] = server.mustOpenStream(t, netip.AddrFrom4([4]byte{198, 51, 100, byte(index + 1)}).String())
		}
		server.waitForSlotCounts(t, subscriberLimit, subscriberLimit)

		const oneMoreClient = "203.0.113.7"
		server.requireRefused(t, oneMoreClient, nodeFullRefusal)
		server.waitForSlotCounts(t, subscriberLimit, subscriberLimit) // the refusal left nothing behind

		disconnects[0]()
		server.waitForSlotCounts(t, subscriberLimit-1, subscriberLimit-1)
		disconnectReused := server.mustOpenStream(t, oneMoreClient)
		server.requireRefused(t, "203.0.113.8", nodeFullRefusal)

		disconnectReused()
		for _, disconnect := range disconnects[1:] {
			disconnect()
		}
		server.waitForSlotCounts(t, 0, 0)
	}
}

// One client holds at most its share. Its next stream is refused and told
// so, while another client still gets one, and a slot the first client
// frees is its own to take again.
func TestStreamClientCannotExceedItsShareWhileOthersStillSubscribe(t *testing.T) {
	const subscriberLimit = 12 // share: 3
	const greedyClient, otherClient = "198.51.100.1", "198.51.100.2"
	server := newStreamLimitServer(t, subscriberLimit)
	share := streamSlotsPerClient(subscriberLimit)

	greedyDisconnects := make([]func(), share)
	for index := range greedyDisconnects {
		greedyDisconnects[index] = server.mustOpenStream(t, greedyClient)
	}
	server.requireRefused(t, greedyClient, clientFullRefusal)
	server.waitForSlotCounts(t, share, 1)

	disconnectOther := server.mustOpenStream(t, otherClient)
	server.waitForSlotCounts(t, share+1, 2)

	greedyDisconnects[0]()
	server.waitForSlotCounts(t, share, 2)
	greedyDisconnects[0] = server.mustOpenStream(t, greedyClient)
	server.requireRefused(t, greedyClient, clientFullRefusal)

	for _, disconnect := range greedyDisconnects {
		disconnect()
	}
	server.waitForSlotCounts(t, 1, 1) // the greedy client's entry is gone, not left at zero
	disconnectOther()
	server.waitForSlotCounts(t, 0, 0)
}

// A client is what the rate limiter calls one: addresses inside one IPv6
// /64 share a share, and another /64 has its own.
func TestStreamShareIsPerIPv6Prefix(t *testing.T) {
	server := newStreamLimitServer(t, 8) // share: 2
	disconnectFirst := server.mustOpenStream(t, "2001:db8:0:1::1")
	disconnectSecond := server.mustOpenStream(t, "2001:db8:0:1::2")
	server.requireRefused(t, "2001:db8:0:1::3", clientFullRefusal)
	disconnectNeighbour := server.mustOpenStream(t, "2001:db8:0:2::1")
	server.waitForSlotCounts(t, 3, 2)
	disconnectFirst()
	disconnectSecond()
	disconnectNeighbour()
	server.waitForSlotCounts(t, 0, 0)
}

// The slot comes back on the handler's other ways out: a refusal by the
// store, and a panic while the stream is being written.
func TestStreamSlotReleasedWhenTheHandlerLeavesEarly(t *testing.T) {
	t.Run("store refuses the subscription", func(t *testing.T) {
		const subscriberLimit = 2
		server := newStreamLimitServer(t, subscriberLimit)
		// Subscribers the handler does not count fill the store.
		for index := 0; index < subscriberLimit; index++ {
			_, subscription, err := server.node.clusterNode.Subscribe()
			if err != nil {
				t.Fatal(err)
			}
			defer subscription.Close()
		}
		server.requireRefused(t, "198.51.100.1", nodeFullRefusal)
		if active, clientsTracked := server.slotCounts(); active != 0 || clientsTracked != 0 {
			t.Fatalf("%d streams counted for %d clients after the store refused, want none", active, clientsTracked)
		}
	})
	t.Run("handler panics", func(t *testing.T) {
		server := newStreamLimitServer(t, 4)
		request := httptest.NewRequest("GET", "/v1/stream", nil)
		func() {
			defer func() {
				if recovered := recover(); recovered == nil {
					t.Fatal("the handler did not panic; the test no longer reaches the path it is for")
				}
			}()
			server.node.streamHandler(panickingResponseWriter{}, request)
		}()
		if active, clientsTracked := server.slotCounts(); active != 0 || clientsTracked != 0 {
			t.Fatalf("%d streams counted for %d clients after the handler panicked, want none", active, clientsTracked)
		}
		// The subscription was closed too: the store has all its slots.
		for index := 0; index < 4; index++ {
			if _, subscription, err := server.node.clusterNode.Subscribe(); err != nil {
				t.Fatalf("subscription %d after the panic: %v", index, err)
			} else {
				defer subscription.Close()
			}
		}
	})
}

// panickingResponseWriter panics on the first thing the stream handler does
// with it after it holds a slot and a subscription.
type panickingResponseWriter struct{}

func (panickingResponseWriter) Header() http.Header       { panic("response writer failed") }
func (panickingResponseWriter) Write([]byte) (int, error) { panic("response writer failed") }
func (panickingResponseWriter) WriteHeader(int)           { panic("response writer failed") }

// The handler's count and the store's subscriber count are limited by the
// same number: a store-level subscriber the handler does not know about
// uses a slot of the same limit.
func TestStreamHandlerAndStoreShareOneLimit(t *testing.T) {
	const subscriberLimit = 3
	server := newStreamLimitServer(t, subscriberLimit)
	if limit := server.node.clusterNode.StreamSubscriberLimit(); limit != subscriberLimit {
		t.Fatalf("node reports a limit of %d, want %d", limit, subscriberLimit)
	}
	_, directSubscription, err := server.node.clusterNode.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	disconnectFirst := server.mustOpenStream(t, "198.51.100.1")
	disconnectSecond := server.mustOpenStream(t, "198.51.100.2")
	// The handler counts two of three; the store counts three of three.
	server.requireRefused(t, "198.51.100.3", nodeFullRefusal)
	server.waitForSlotCounts(t, 2, 2)
	directSubscription.Close()
	disconnectThird := server.mustOpenStream(t, "198.51.100.3")
	disconnectFirst()
	disconnectSecond()
	disconnectThird()
	server.waitForSlotCounts(t, 0, 0)
}

// The handler refuses at its own count of open streams, before it asks the
// store. The two counts differ when the store has dropped a slow subscriber
// whose handler is still inside a network write: the store has a free slot,
// and the node is still serving its limit of streams. Slots are taken here
// without subscriptions, which is that state.
func TestStreamHandlerRefusesAtItsOwnCountOfStreams(t *testing.T) {
	const subscriberLimit = 3
	server := newStreamLimitServer(t, subscriberLimit)
	heldClients := make([]netip.Prefix, subscriberLimit)
	for index := range heldClients {
		heldClients[index] = netip.PrefixFrom(netip.AddrFrom4([4]byte{198, 51, 100, byte(index + 1)}), 32)
		if err := server.node.streamSlots.acquire(heldClients[index], subscriberLimit); err != nil {
			t.Fatalf("slot %d: %v", index+1, err)
		}
	}
	server.requireRefused(t, "203.0.113.7", nodeFullRefusal)
	if active, clientsTracked := server.slotCounts(); active != subscriberLimit || clientsTracked != subscriberLimit {
		t.Fatalf("%d streams counted for %d clients after a refusal, want %d for %d", active, clientsTracked, subscriberLimit, subscriberLimit)
	}
	server.node.streamSlots.release(heldClients[0])
	disconnect := server.mustOpenStream(t, "203.0.113.7")
	disconnect()
	for _, heldClient := range heldClients[1:] {
		server.node.streamSlots.release(heldClient)
	}
	server.waitForSlotCounts(t, 0, 0)
}
