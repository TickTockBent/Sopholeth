package gossip

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A gossip POST written to a pooled connection the peer has already closed
// must not be lost (CLO-864). These tests pin the losing order of the race
// between the peer's close and the next send: the client side of every
// connection goes through heldCloseConn, which keeps the close from the
// client until the next request has been written to that connection.

// heldCloseConn is the client end of a connection. Once armed, a read error
// (the peer's close) is not returned until a later Write on the same
// connection, which is what happens when the peer closes an idle keep-alive
// connection just as the client reuses it.
type heldCloseConn struct {
	net.Conn
	gateMutex     sync.Mutex
	nextWrite     chan struct{} // nil until armed; closed by the next Write
	nextWriteDone bool
	closed        chan struct{}
	closeOnce     sync.Once
}

func (conn *heldCloseConn) holdCloseUntilNextWrite() {
	conn.gateMutex.Lock()
	defer conn.gateMutex.Unlock()
	conn.nextWrite = make(chan struct{})
	conn.nextWriteDone = false
}

func (conn *heldCloseConn) Read(buffer []byte) (int, error) {
	bytesRead, readErr := conn.Conn.Read(buffer)
	if readErr != nil {
		conn.gateMutex.Lock()
		nextWrite := conn.nextWrite
		conn.gateMutex.Unlock()
		if nextWrite != nil {
			select {
			case <-nextWrite:
			case <-conn.closed:
			}
		}
	}
	return bytesRead, readErr
}

func (conn *heldCloseConn) Write(buffer []byte) (int, error) {
	bytesWritten, writeErr := conn.Conn.Write(buffer)
	conn.gateMutex.Lock()
	if conn.nextWrite != nil && !conn.nextWriteDone {
		close(conn.nextWrite)
		conn.nextWriteDone = true
	}
	conn.gateMutex.Unlock()
	return bytesWritten, writeErr
}

func (conn *heldCloseConn) Close() error {
	conn.closeOnce.Do(func() { close(conn.closed) })
	return conn.Conn.Close()
}

// heldCloseDialer dials real TCP connections wrapped in heldCloseConn and
// counts the dials.
type heldCloseDialer struct {
	dialCount   atomic.Int64
	connsMutex  sync.Mutex
	dialedConns []*heldCloseConn
}

func (dialer *heldCloseDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	dialer.dialCount.Add(1)
	rawConn, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	wrappedConn := &heldCloseConn{Conn: rawConn, closed: make(chan struct{})}
	dialer.connsMutex.Lock()
	dialer.dialedConns = append(dialer.dialedConns, wrappedConn)
	dialer.connsMutex.Unlock()
	return wrappedConn, nil
}

// holdClosesUntilNextWrite arms every connection dialed so far.
func (dialer *heldCloseDialer) holdClosesUntilNextWrite() {
	dialer.connsMutex.Lock()
	defer dialer.connsMutex.Unlock()
	for _, dialedConn := range dialer.dialedConns {
		dialedConn.holdCloseUntilNextWrite()
	}
}

// deliveryCounter is a gossip endpoint that counts handler deliveries per
// message ID.
type deliveryCounter struct {
	countsMutex      sync.Mutex
	deliveriesByID   map[string]int
	blockDeliveryFor string        // message ID whose handler never answers
	releaseBlocked   chan struct{} // closed at cleanup
}

func newDeliveryCounter() *deliveryCounter {
	return &deliveryCounter{deliveriesByID: map[string]int{}, releaseBlocked: make(chan struct{})}
}

func (counter *deliveryCounter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read", http.StatusBadRequest)
		return
	}
	var wireMessage SimpleMessage
	if err := json.Unmarshal(body, &wireMessage); err != nil {
		http.Error(w, "json", http.StatusBadRequest)
		return
	}
	if signature := r.Header.Get(SignatureHeader); signature != "" && !VerifyBody("cluster-secret", body, signature) {
		http.Error(w, "signature", http.StatusForbidden)
		return
	}
	counter.countsMutex.Lock()
	counter.deliveriesByID[wireMessage.MessageID]++
	counter.countsMutex.Unlock()
	if wireMessage.MessageID == counter.blockDeliveryFor {
		select {
		case <-counter.releaseBlocked:
		case <-r.Context().Done():
		}
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (counter *deliveryCounter) deliveries(messageID string) int {
	counter.countsMutex.Lock()
	defer counter.countsMutex.Unlock()
	return counter.deliveriesByID[messageID]
}

func peerForTestServer(t *testing.T, serverURL string) *Node {
	t.Helper()
	parsedURL, err := url.Parse(serverURL)
	if err != nil {
		t.Fatal(err)
	}
	serverPort, err := strconv.Atoi(parsedURL.Port())
	if err != nil {
		t.Fatal(err)
	}
	return &Node{ID: "peer", Address: parsedURL.Hostname(), HTTPPort: serverPort}
}

func pingWithID(messageID string) *Message {
	return &Message{Type: MessageTypePing, From: "local", Timestamp: time.Now(), MessageID: messageID}
}

// transportsUnderTest builds the two client configurations a node can run
// with, each dialing through its own heldCloseDialer: the default client from
// NewHTTPTransport, and a caller's client installed with SetHTTPClient.
func transportsUnderTest(t *testing.T, clusterSecret string, clientTimeout time.Duration) map[string]func() (*HTTPTransport, *heldCloseDialer) {
	t.Helper()
	return map[string]func() (*HTTPTransport, *heldCloseDialer){
		"default client": func() (*HTTPTransport, *heldCloseDialer) {
			dialer := &heldCloseDialer{}
			transport := NewHTTPTransport(&Node{ID: "local"}, clusterSecret)
			// No request has used the private transport yet, so setting its
			// dialer here does not race with a send.
			transport.client.Transport.(*http.Transport).DialContext = dialer.DialContext
			transport.client.Timeout = clientTimeout
			t.Cleanup(transport.client.CloseIdleConnections)
			return transport, dialer
		},
		"SetHTTPClient client": func() (*HTTPTransport, *heldCloseDialer) {
			dialer := &heldCloseDialer{}
			transport := NewHTTPTransport(&Node{ID: "local"}, clusterSecret)
			callerClient := &http.Client{
				Timeout:   clientTimeout,
				Transport: &http.Transport{DialContext: dialer.DialContext},
			}
			if err := transport.SetHTTPClient(callerClient); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(transport.client.CloseIdleConnections)
			return transport, dialer
		},
	}
}

// The peer closes the pooled connection and the next send is written to it
// before the client learns of the close. The send must succeed, and the
// peer's handler must see the message exactly once: the peer closed the
// connection without reading the first copy, so nothing is left to
// deduplicate.
func TestSendSurvivesPeerClosingPooledConnection(t *testing.T) {
	for _, clusterSecret := range []string{"", "cluster-secret"} {
		for clientName, buildTransport := range transportsUnderTest(t, clusterSecret, defaultGossipTimeout) {
			authMode := "open"
			if clusterSecret != "" {
				authMode = "signed"
			}
			t.Run(clientName+"/"+authMode, func(t *testing.T) {
				counter := newDeliveryCounter()
				server := httptest.NewServer(counter)
				defer server.Close()
				peer := peerForTestServer(t, server.URL)
				transport, dialer := buildTransport()

				if err := transport.Send(context.Background(), peer, pingWithID("warm-up")); err != nil {
					t.Fatalf("warm-up send: %v", err)
				}
				const deadConnectionSends = 50
				for sendIndex := 0; sendIndex < deadConnectionSends; sendIndex++ {
					dialer.holdClosesUntilNextWrite()
					server.CloseClientConnections()

					messageID := "after-close-" + strconv.Itoa(sendIndex)
					if err := transport.Send(context.Background(), peer, pingWithID(messageID)); err != nil {
						t.Fatalf("send %d on a pooled connection the peer closed: %v", sendIndex, err)
					}
					if deliveries := counter.deliveries(messageID); deliveries != 1 {
						t.Fatalf("send %d reached the handler %d times, want exactly 1", sendIndex, deliveries)
					}
				}
				// Every iteration must have hit a dead pooled connection and
				// redialed once: the warm-up dial plus one per iteration.
				if dials := dialer.dialCount.Load(); dials != deadConnectionSends+1 {
					t.Fatalf("dials = %d, want %d (one redial per dead pooled connection)", dials, deadConnectionSends+1)
				}
			})
		}
	}
}

// A peer that is really down still fails the send, as one error, without a
// retry storm.
func TestSendToDownPeerFailsWithoutRetryStorm(t *testing.T) {
	t.Run("connection refused", func(t *testing.T) {
		for clientName, buildTransport := range transportsUnderTest(t, "", defaultGossipTimeout) {
			t.Run(clientName, func(t *testing.T) {
				server := httptest.NewServer(newDeliveryCounter())
				peer := peerForTestServer(t, server.URL)
				server.Close() // nothing listens on the peer's port now
				transport, dialer := buildTransport()

				if err := transport.Send(context.Background(), peer, pingWithID("refused")); err == nil {
					t.Fatal("send to a closed port succeeded")
				}
				if dials := dialer.dialCount.Load(); dials != 1 {
					t.Fatalf("dials = %d, want 1", dials)
				}
			})
		}
	})

	// The peer stops while a connection to it is pooled. The send is written
	// to the dead connection, retried on a new one, and the dial is refused:
	// one error, one redial.
	t.Run("peer stopped with a pooled connection", func(t *testing.T) {
		for clientName, buildTransport := range transportsUnderTest(t, "", defaultGossipTimeout) {
			t.Run(clientName, func(t *testing.T) {
				counter := newDeliveryCounter()
				server := httptest.NewServer(counter)
				peer := peerForTestServer(t, server.URL)
				transport, dialer := buildTransport()

				if err := transport.Send(context.Background(), peer, pingWithID("warm-up")); err != nil {
					t.Fatalf("warm-up send: %v", err)
				}
				dialer.holdClosesUntilNextWrite()
				server.CloseClientConnections()
				server.Close()

				if err := transport.Send(context.Background(), peer, pingWithID("after-stop")); err == nil {
					t.Fatal("send to a stopped peer succeeded")
				}
				if dials := dialer.dialCount.Load(); dials != 2 {
					t.Fatalf("dials = %d, want 2 (the warm-up and one redial)", dials)
				}
				if deliveries := counter.deliveries("after-stop"); deliveries != 0 {
					t.Fatalf("a stopped peer handled the message %d times", deliveries)
				}
			})
		}
	})

	// A peer that hangs up on a new connection is not retried: only a reused
	// connection can have gone stale.
	t.Run("peer hangs up on a new connection", func(t *testing.T) {
		for clientName, buildTransport := range transportsUnderTest(t, "", defaultGossipTimeout) {
			t.Run(clientName, func(t *testing.T) {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				var acceptedConnections atomic.Int64
				go func() {
					for {
						acceptedConn, acceptErr := listener.Accept()
						if acceptErr != nil {
							return
						}
						acceptedConnections.Add(1)
						acceptedConn.Close()
					}
				}()
				peer := peerForTestServer(t, "http://"+listener.Addr().String())
				transport, dialer := buildTransport()

				if err := transport.Send(context.Background(), peer, pingWithID("hang-up")); err == nil {
					t.Fatal("send to a peer that hangs up succeeded")
				}
				if dials := dialer.dialCount.Load(); dials != 1 {
					t.Fatalf("dials = %d, want 1", dials)
				}
				if accepted := acceptedConnections.Load(); accepted != 1 {
					t.Fatalf("peer accepted %d connections, want 1", accepted)
				}
			})
		}
	})

	// A peer that accepts the request on a reused connection and never
	// answers is a timeout, not a dead connection: no second attempt.
	t.Run("timeout on a reused connection", func(t *testing.T) {
		for clientName, buildTransport := range transportsUnderTest(t, "", 300*time.Millisecond) {
			t.Run(clientName, func(t *testing.T) {
				counter := newDeliveryCounter()
				counter.blockDeliveryFor = "never-answered"
				server := httptest.NewServer(counter)
				defer server.Close()
				defer close(counter.releaseBlocked)
				peer := peerForTestServer(t, server.URL)
				transport, dialer := buildTransport()

				if err := transport.Send(context.Background(), peer, pingWithID("warm-up")); err != nil {
					t.Fatalf("warm-up send: %v", err)
				}
				sendErr := transport.Send(context.Background(), peer, pingWithID("never-answered"))
				var timeoutErr net.Error
				if !errors.As(sendErr, &timeoutErr) || !timeoutErr.Timeout() {
					t.Fatalf("send error = %v, want a timeout", sendErr)
				}
				if dials := dialer.dialCount.Load(); dials != 1 {
					t.Fatalf("dials = %d, want 1 (the timed-out send reused the warm-up connection)", dials)
				}
				if deliveries := counter.deliveries("never-answered"); deliveries != 1 {
					t.Fatalf("timed-out send reached the handler %d times, want 1", deliveries)
				}
			})
		}
	})
}

// The marker that lets net/http resend a gossip POST must not reach the peer:
// no new header on the wire.
func TestSendPutsNoIdempotencyHeaderOnTheWire(t *testing.T) {
	receivedHeaders := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders <- r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	transport := NewHTTPTransport(&Node{ID: "local"}, "cluster-secret")
	defer transport.client.CloseIdleConnections()

	if err := transport.Send(context.Background(), peerForTestServer(t, server.URL), pingWithID("header-check")); err != nil {
		t.Fatal(err)
	}
	headers := <-receivedHeaders
	for _, headerName := range []string{"Idempotency-Key", "X-Idempotency-Key"} {
		if _, present := headers[headerName]; present {
			t.Fatalf("peer received a %s header: %q", headerName, headers[headerName])
		}
	}
	if headers.Get(SignatureHeader) == "" {
		t.Fatal("signed send arrived without its signature header")
	}
}
