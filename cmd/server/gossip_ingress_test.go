package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
)

// gossipIngressHarness is a node behind its production router with enough
// replication peers to forward (more than gossip.FanoutThreshold), all of
// them one recording HTTP server, and a recording child broadcaster. A test
// posts to /v1/gossip/message and then checks every place an accepted PUT
// leaves a trace: the store, the ACK to the sender, the forwards to other
// peers and the fan-out to WebSocket children.
type gossipIngressHarness struct {
	server *HTTPServer
	router http.Handler

	mutex              sync.Mutex
	messagesToPeers    []gossip.SimpleMessage
	messagesToChildren []*gossip.Message
}

const (
	ingressPeerCount   = gossip.FanoutThreshold + 1
	ingressSenderID    = "ingress-peer-00"
	ingressWaitTimeout = 10 * time.Second
)

func (harness *gossipIngressHarness) BroadcastToChildren(message *gossip.Message) {
	harness.mutex.Lock()
	defer harness.mutex.Unlock()
	harness.messagesToChildren = append(harness.messagesToChildren, message)
}

func newGossipIngressHarness(t *testing.T, limits cluster.WriteLimits) *gossipIngressHarness {
	t.Helper()
	server, cleanup := newTestServerWithLimits(t, "", limits)
	t.Cleanup(cleanup)
	harness := &gossipIngressHarness{server: server, router: server.Router()}
	server.clusterNode.SetChildBroadcaster(harness)

	peerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var received gossip.SimpleMessage
		if json.Unmarshal(body, &received) == nil {
			harness.mutex.Lock()
			harness.messagesToPeers = append(harness.messagesToPeers, received)
			harness.mutex.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	t.Cleanup(peerServer.Close)
	peerHost, peerPortText, err := net.SplitHostPort(strings.TrimPrefix(peerServer.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	peerPort, err := strconv.Atoi(peerPortText)
	if err != nil {
		t.Fatal(err)
	}
	for peerIndex := 0; peerIndex < ingressPeerCount; peerIndex++ {
		request, _ := json.Marshal(gossip.BootstrapRequest{
			NodeID: fmt.Sprintf("ingress-peer-%02d", peerIndex), Address: peerHost, HTTPPort: peerPort, Enclave: "default",
		})
		response := harness.post("/v1/bootstrap", request, false)
		if response.Code != http.StatusOK {
			t.Fatalf("bootstrap peer %d: status %d: %s", peerIndex, response.Code, response.Body.String())
		}
	}
	if peers := len(server.clusterNode.Topology()); peers != ingressPeerCount {
		t.Fatalf("harness has %d peers, want %d", peers, ingressPeerCount)
	}
	return harness
}

func (harness *gossipIngressHarness) post(path string, body []byte, chunked bool) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	if chunked {
		request.ContentLength = -1
		request.TransferEncoding = []string{"chunked"}
	}
	response := httptest.NewRecorder()
	harness.router.ServeHTTP(response, request)
	return response
}

func (harness *gossipIngressHarness) postMessage(t *testing.T, message gossip.SimpleMessage) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	return harness.post("/v1/gossip/message", body, false)
}

// traces counts what the node sent on for a message ID: ACKs to peers, PUTs
// forwarded to peers, and fan-outs to children.
func (harness *gossipIngressHarness) traces(messageID string) (acks, forwards, childFanouts int) {
	harness.mutex.Lock()
	defer harness.mutex.Unlock()
	for _, sent := range harness.messagesToPeers {
		if sent.MessageID != messageID {
			continue
		}
		switch gossip.MessageType(sent.Type) {
		case gossip.MessageTypeAck:
			acks++
		case gossip.MessageTypePut:
			forwards++
		}
	}
	for _, sent := range harness.messagesToChildren {
		if sent.MessageID == messageID {
			childFanouts++
		}
	}
	return acks, forwards, childFanouts
}

// expectFullyHandled waits until a PUT that was answered 200 has been stored,
// ACKed, forwarded and fanned out.
func (harness *gossipIngressHarness) expectFullyHandled(t *testing.T, key, messageID string) {
	t.Helper()
	deadline := time.Now().Add(ingressWaitTimeout)
	for {
		acks, forwards, childFanouts := harness.traces(messageID)
		_, stored := harness.server.clusterNode.Get(key)
		if stored && acks == 1 && forwards > 0 && childFanouts == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("accepted PUT %q: stored=%t acks=%d forwards=%d child fan-outs=%d, want stored, 1 ACK, at least 1 forward, 1 fan-out",
				messageID, stored, acks, forwards, childFanouts)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// expectNoTrace checks that a refused message was not stored, ACKed,
// forwarded or fanned out. Sends are asynchronous, so it first pushes a valid
// PUT through the same sender's queue and waits for that one to be handled
// in full.
func (harness *gossipIngressHarness) expectNoTrace(t *testing.T, refusedKey, refusedMessageID string) {
	t.Helper()
	sentinelID := gossip.NewMessageID()
	sentinelKey := "sentinel-" + sentinelID
	response := harness.postMessage(t, gossip.SimpleMessage{
		Type: "PUT", From: ingressSenderID, Key: sentinelKey, Data: []byte("sentinel"), TTL: 300, MessageID: sentinelID,
	})
	if response.Code != http.StatusOK {
		t.Fatalf("sentinel PUT: status %d: %s", response.Code, response.Body.String())
	}
	harness.expectFullyHandled(t, sentinelKey, sentinelID)
	time.Sleep(100 * time.Millisecond)

	if _, stored := harness.server.clusterNode.Get(refusedKey); stored {
		t.Errorf("refused message was stored under %q", truncateForLog(refusedKey))
	}
	if acks, forwards, childFanouts := harness.traces(refusedMessageID); acks+forwards+childFanouts != 0 {
		t.Errorf("refused message left traces: acks=%d forwards=%d child fan-outs=%d", acks, forwards, childFanouts)
	}
	harness.mutex.Lock()
	defer harness.mutex.Unlock()
	for _, sent := range harness.messagesToPeers {
		if sent.Key == refusedKey && sent.MessageID != sentinelID && refusedKey != "" {
			t.Errorf("a %s for the refused key reached a peer", sent.Type)
		}
	}
}

func truncateForLog(text string) string {
	if len(text) > 40 {
		return text[:40] + "..."
	}
	return text
}

func oversizedRequestCount(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "http_oversized_requests_total" {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}
	t.Fatal("http_oversized_requests_total is not registered")
	return 0
}

// TestGossipPutIsHandledInFull is the positive control for the refusal tests
// below: the harness does observe a store, an ACK, a forward and a fan-out.
func TestGossipPutIsHandledInFull(t *testing.T) {
	harness := newGossipIngressHarness(t, cluster.DefaultWriteLimits())
	messageID := gossip.NewMessageID()
	response := harness.postMessage(t, gossip.SimpleMessage{
		Type: "PUT", From: ingressSenderID, Key: "handled", Data: []byte("value"), TTL: 300, MessageID: messageID,
	})
	if response.Code != http.StatusOK {
		t.Fatalf("status %d: %s", response.Code, response.Body.String())
	}
	harness.expectFullyHandled(t, "handled", messageID)
}

// TestGossipBodyLimitFollowsWriteLimits covers #177: the /v1/gossip/message
// body limit was the node's 10 MiB request ceiling whatever the value limit.
// It is now the size of the largest message the node's limits admit.
func TestGossipBodyLimitFollowsWriteLimits(t *testing.T) {
	limits := cluster.DefaultWriteLimits()
	harness := newGossipIngressHarness(t, limits)
	bodyLimit := limits.MaxGossipBodyBytes()

	t.Run("largest admissible message fits", func(t *testing.T) {
		// Every byte of the key and the message ID takes six in JSON.
		key := strings.Repeat("<", limits.MaxKeyBytes)
		messageID := strings.Repeat(">", limits.MaxMessageIDBytes())
		value := bytes.Repeat([]byte{0xff}, limits.MaxValueBytes)
		body, err := json.Marshal(gossip.SimpleMessage{
			Type: "PUT", From: ingressSenderID, Key: key, Data: value, TTL: 300, MessageID: messageID, Hops: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(body)) > bodyLimit {
			t.Fatalf("largest admissible message is %d bytes, over the %d-byte body limit", len(body), bodyLimit)
		}
		for _, chunked := range []bool{false, true} {
			response := harness.post("/v1/gossip/message", body, chunked)
			if response.Code != http.StatusOK {
				t.Fatalf("chunked=%t: status %d, want 200: %s", chunked, response.Code, response.Body.String())
			}
		}
		if stored, exists := harness.server.clusterNode.Get(key); !exists || !bytes.Equal(stored, value) {
			t.Fatal("largest admissible message was not stored")
		}
	})

	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("one byte over is refused unparsed/chunked=%t", chunked), func(t *testing.T) {
			messageID := gossip.NewMessageID()
			key := "over-body-limit-" + messageID
			message := gossip.SimpleMessage{Type: "PUT", From: ingressSenderID, Key: key, Data: []byte("small"), TTL: 300, MessageID: messageID}
			unpadded, _ := json.Marshal(message)
			// The padding is a field the decoder would ignore, so only the
			// body limit can refuse this message.
			padding := strings.Repeat("p", int(bodyLimit)+1-len(unpadded)-len(`,"padding":""`))
			body := append(unpadded[:len(unpadded)-1:len(unpadded)-1], []byte(`,"padding":"`+padding+`"}`)...)
			if int64(len(body)) != bodyLimit+1 {
				t.Fatalf("test body is %d bytes, want %d", len(body), bodyLimit+1)
			}
			countedBefore := oversizedRequestCount(t)
			response := harness.post("/v1/gossip/message", body, chunked)
			if response.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("status %d, want 413: %s", response.Code, response.Body.String())
			}
			if counted := oversizedRequestCount(t) - countedBefore; counted != 1 {
				t.Errorf("http_oversized_requests_total rose by %v, want 1", counted)
			}
			harness.expectNoTrace(t, key, messageID)
		})
	}

	t.Run("bootstrap body over the envelope allowance is refused", func(t *testing.T) {
		request, _ := json.Marshal(gossip.BootstrapRequest{
			NodeID: "oversized-joiner", Address: strings.Repeat("a", cluster.GossipEnvelopeBytes), HTTPPort: 8080,
		})
		for _, chunked := range []bool{false, true} {
			response := harness.post("/v1/bootstrap", request, chunked)
			if response.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("chunked=%t: status %d, want 413: %s", chunked, response.Code, truncateForLog(response.Body.String()))
			}
		}
		if peers := len(harness.server.clusterNode.Topology()); peers != ingressPeerCount {
			t.Fatalf("refused bootstrap changed the peer table: %d peers, want %d", peers, ingressPeerCount)
		}
	})
}

// TestGossipBodyLimitFollowsConfiguredValueLimit: the limit is derived from
// the node's own settings, in both directions.
func TestGossipBodyLimitFollowsConfiguredValueLimit(t *testing.T) {
	for _, maxValueBytes := range []int{8, 1024 * 1024} {
		t.Run(fmt.Sprintf("max value %d bytes", maxValueBytes), func(t *testing.T) {
			limits := cluster.DefaultWriteLimits()
			limits.MaxValueBytes = maxValueBytes
			server, cleanup := newTestServerWithLimits(t, "", limits)
			defer cleanup()
			router := server.Router()
			for _, testCase := range []struct {
				valueBytes int
				wantStatus int
			}{
				{maxValueBytes, http.StatusOK},
				{maxValueBytes + 1, http.StatusRequestEntityTooLarge},
				{maxValueBytes + 64*1024, http.StatusRequestEntityTooLarge},
			} {
				key := fmt.Sprintf("configured-%d", testCase.valueBytes)
				body, _ := json.Marshal(gossip.SimpleMessage{
					Type: "PUT", From: "stranger", Key: key, Data: make([]byte, testCase.valueBytes), TTL: 300, MessageID: key,
				})
				response := httptest.NewRecorder()
				router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/gossip/message", bytes.NewReader(body)))
				_, stored := server.clusterNode.Get(key)
				if response.Code != testCase.wantStatus || stored != (testCase.wantStatus == http.StatusOK) {
					t.Fatalf("value of %d bytes: status %d, stored %t; want status %d: %s",
						testCase.valueBytes, response.Code, stored, testCase.wantStatus, response.Body.String())
				}
			}
		})
	}
}
