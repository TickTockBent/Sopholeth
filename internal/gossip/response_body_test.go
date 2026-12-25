package gossip

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// connectionCountingServer serves handler and counts the TCP connections
// opened to it.
func connectionCountingServer(t *testing.T, handler http.HandlerFunc) (*Node, *atomic.Int64) {
	t.Helper()
	openedConnections := &atomic.Int64{}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ConnState = func(connection net.Conn, state http.ConnState) {
		if state == http.StateNew {
			openedConnections.Add(1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	host, portText, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	return &Node{ID: "receiver", Address: host, HTTPPort: port, Enclave: "default"}, openedConnections
}

// TestSendsReuseOneConnection covers #177: Send closed the peer's response
// body without reading it. net/http pools a connection only when its body
// was read to the end; for a body closed unread it reads the rest itself for
// at most 50ms, so whether a gossip send could reuse a connection depended
// on how soon the body followed the headers. The delayed cases make that
// certain: the body arrives 150ms after the headers.
func TestSendsReuseOneConnection(t *testing.T) {
	for _, answer := range []struct {
		name       string
		status     int
		body       string
		bodyDelay  time.Duration
		wantErrors bool
	}{
		{"accepted", http.StatusOK, `{"success":true}` + "\n", 0, false},
		{"refused", http.StatusRequestEntityTooLarge, "value too large: limit is 102400 bytes\n", 0, true},
		{"rate limited", http.StatusTooManyRequests, "Peer rate limit exceeded\n", 0, true},
		{"accepted, body after headers", http.StatusOK, `{"success":true}` + "\n", 150 * time.Millisecond, false},
		{"refused, body after headers", http.StatusInternalServerError, "Gossip error\n", 150 * time.Millisecond, true},
	} {
		t.Run(answer.name, func(t *testing.T) {
			receiver, openedConnections := connectionCountingServer(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Length", strconv.Itoa(len(answer.body)))
				w.WriteHeader(answer.status)
				if answer.bodyDelay > 0 {
					_ = http.NewResponseController(w).Flush()
					time.Sleep(answer.bodyDelay)
				}
				_, _ = io.WriteString(w, answer.body)
			})
			transport := NewHTTPTransport(&Node{ID: "sender", Address: "127.0.0.1", HTTPPort: 8080, Enclave: "default"}, "")

			const sends = 5
			for send := 0; send < sends; send++ {
				err := transport.Send(context.Background(), receiver, &Message{
					Type: MessageTypePut, From: "sender", Key: "reuse", Data: []byte("value"), TTL: 300,
					Timestamp: time.Now(), MessageID: NewMessageID(),
				})
				if (err != nil) != answer.wantErrors {
					t.Fatalf("send %d: error = %v, want error = %t", send, err, answer.wantErrors)
				}
			}
			if opened := openedConnections.Load(); opened != 1 {
				t.Fatalf("%d sends opened %d connections, want 1", sends, opened)
			}
		})
	}
}

// TestSendDoesNotReadAnEndlessResponse: the drain that keeps connections
// reusable is bounded, so a peer that never ends its response body does not
// hold the sender until the send timeout.
func TestSendDoesNotReadAnEndlessResponse(t *testing.T) {
	receiver, _ := connectionCountingServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
		filler := make([]byte, 32*1024)
		for {
			if _, err := w.Write(filler); err != nil {
				return
			}
		}
	})
	transport := NewHTTPTransport(&Node{ID: "sender", Address: "127.0.0.1", HTTPPort: 8080, Enclave: "default"}, "")

	sendStartedAt := time.Now()
	err := transport.Send(context.Background(), receiver, &Message{
		Type: MessageTypePing, From: "sender", Timestamp: time.Now(), MessageID: NewMessageID(),
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if elapsed := time.Since(sendStartedAt); elapsed > defaultGossipTimeout/2 {
		t.Fatalf("Send took %v against a peer with an endless response body; the drain is not bounded", elapsed)
	}
}

// TestBootstrapResponseIsBounded covers #177: a joining node decoded a
// seed's response however long it was.
func TestBootstrapResponseIsBounded(t *testing.T) {
	seed, _ := connectionCountingServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"success":true,"peers":[`)
		peerRecord := []byte(`{"id":"listed-peer","address":"192.0.2.1","port":9090,"http_port":8080,"enclave":"default"},`)
		peerRecords := make([]byte, 0, 64*1024)
		for len(peerRecords)+len(peerRecord) <= cap(peerRecords) {
			peerRecords = append(peerRecords, peerRecord...)
		}
		// Twice the limit, then stop: the joiner must give up at the limit.
		for written := 0; written < 2*maxBootstrapResponseBytes; written += len(peerRecords) {
			if _, err := w.Write(peerRecords); err != nil {
				return
			}
		}
	})
	protocol := NewProtocol(&Node{ID: "joiner", Address: "127.0.0.1", HTTPPort: 8081, Enclave: "default"}, 3, "")
	// This test is about the size bound, not the bootstrap timeout. Reading
	// 10 MiB under the race detector on a busy machine can take longer than
	// the production timeout, which would end the read before the bound.
	protocol.bootstrapClient.Timeout = 2 * time.Minute

	_, err := protocol.sendBootstrapRequest(context.Background(), fmt.Sprintf("%s:%d", seed.Address, seed.HTTPPort), &BootstrapRequest{
		NodeID: "joiner", Address: "127.0.0.1", HTTPPort: 8081, Enclave: "default",
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("bootstrap against an oversized response returned %v, want an error naming the limit", err)
	}
	if peers := len(protocol.GetPeers()); peers != 0 {
		t.Fatalf("an oversized bootstrap response added %d peers", peers)
	}
}
