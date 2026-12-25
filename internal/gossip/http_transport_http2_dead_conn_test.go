package gossip

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// What happens to a gossip send when the pooled HTTP/2 connection to the peer
// is dead (CLO-869). HTTP/2 is what a node speaks to a peer behind a TLS
// proxy or CDN. net/http's rule for resending a POST on a dead pooled
// connection (CLO-864) applies to HTTP/1.1 only, so these tests pin what
// HTTP/2 does instead:
//
//   - the peer closed the connection and the client saw it: the next send
//     dials;
//   - the peer announced the close with GOAWAY, as servers do for an idle
//     connection, and the send was written before the GOAWAY was read:
//     net/http resends on a new connection;
//   - the peer closed without GOAWAY and the send was written before the
//     close was read: that one send fails at once, and the next one dials;
//   - the connection stops answering and nothing closes it: without the
//     health check NewHTTPTransport enables, every send times out on the same
//     connection; with it, sends time out only until the health check closes
//     the connection, and the next one dials.

// stallableConn is the peer's end of a connection, under TLS. Once stalled it
// discards what the peer writes and delivers nothing the client sends, and
// the connection stays open: a path that silently drops packets.
type stallableConn struct {
	net.Conn
	stalled   atomic.Bool
	closed    chan struct{}
	closeOnce sync.Once

	lateWriteMutex sync.Mutex
	lateWriteAfter time.Time     // zero until notifyWriteAfter
	lateWrite      chan struct{} // closed by the first Write after lateWriteAfter
	lateWriteDone  bool
}

// notifyWriteAfter returns a channel that is closed when the peer first
// writes to the connection after earliest.
func (conn *stallableConn) notifyWriteAfter(earliest time.Time) <-chan struct{} {
	conn.lateWriteMutex.Lock()
	defer conn.lateWriteMutex.Unlock()
	conn.lateWriteAfter = earliest
	conn.lateWrite = make(chan struct{})
	conn.lateWriteDone = false
	return conn.lateWrite
}

func (conn *stallableConn) Read(buffer []byte) (int, error) {
	bytesRead, readErr := conn.Conn.Read(buffer)
	if conn.stalled.Load() {
		<-conn.closed
		return 0, net.ErrClosed
	}
	return bytesRead, readErr
}

func (conn *stallableConn) Write(buffer []byte) (int, error) {
	if conn.stalled.Load() {
		return len(buffer), nil
	}
	bytesWritten, writeErr := conn.Conn.Write(buffer)
	conn.lateWriteMutex.Lock()
	if conn.lateWrite != nil && !conn.lateWriteDone && time.Now().After(conn.lateWriteAfter) {
		close(conn.lateWrite)
		conn.lateWriteDone = true
	}
	conn.lateWriteMutex.Unlock()
	return bytesWritten, writeErr
}

func (conn *stallableConn) Close() error {
	conn.closeOnce.Do(func() { close(conn.closed) })
	return conn.Conn.Close()
}

// stallableListener wraps every accepted connection in stallableConn.
type stallableListener struct {
	net.Listener
	connsMutex    sync.Mutex
	acceptedConns []*stallableConn
}

func (listener *stallableListener) Accept() (net.Conn, error) {
	rawConn, err := listener.Listener.Accept()
	if err != nil {
		return nil, err
	}
	wrappedConn := &stallableConn{Conn: rawConn, closed: make(chan struct{})}
	listener.connsMutex.Lock()
	listener.acceptedConns = append(listener.acceptedConns, wrappedConn)
	listener.connsMutex.Unlock()
	return wrappedConn, nil
}

// stallAcceptedConns stalls every connection accepted so far. Connections
// accepted later work normally.
func (listener *stallableListener) stallAcceptedConns() {
	listener.connsMutex.Lock()
	defer listener.connsMutex.Unlock()
	for _, acceptedConn := range listener.acceptedConns {
		acceptedConn.stalled.Store(true)
	}
}

func (listener *stallableListener) acceptedConn(index int) *stallableConn {
	listener.connsMutex.Lock()
	defer listener.connsMutex.Unlock()
	return listener.acceptedConns[index]
}

// heldReadConn is the client's end of a connection, under TLS. Once armed, it
// holds back everything the peer sent, data and close alike, until the client
// next writes to the connection. heldCloseConn holds back only the close,
// which is not enough under TLS: the peer's close arrives first as a
// close_notify record, which is data.
type heldReadConn struct {
	net.Conn
	gateMutex     sync.Mutex
	nextWrite     chan struct{} // nil until armed; closed by the next Write
	nextWriteDone bool
	closed        chan struct{}
	closeOnce     sync.Once
}

func (conn *heldReadConn) holdReadsUntilNextWrite() {
	conn.gateMutex.Lock()
	defer conn.gateMutex.Unlock()
	conn.nextWrite = make(chan struct{})
	conn.nextWriteDone = false
}

// writtenWhileHeld reports whether the client wrote to the connection after
// holdReadsUntilNextWrite.
func (conn *heldReadConn) writtenWhileHeld() bool {
	conn.gateMutex.Lock()
	defer conn.gateMutex.Unlock()
	return conn.nextWriteDone
}

func (conn *heldReadConn) Read(buffer []byte) (int, error) {
	bytesRead, readErr := conn.Conn.Read(buffer)
	conn.gateMutex.Lock()
	nextWrite := conn.nextWrite
	conn.gateMutex.Unlock()
	if nextWrite != nil {
		select {
		case <-nextWrite:
		case <-conn.closed:
		}
	}
	return bytesRead, readErr
}

func (conn *heldReadConn) Write(buffer []byte) (int, error) {
	bytesWritten, writeErr := conn.Conn.Write(buffer)
	conn.gateMutex.Lock()
	if conn.nextWrite != nil && !conn.nextWriteDone {
		close(conn.nextWrite)
		conn.nextWriteDone = true
	}
	conn.gateMutex.Unlock()
	return bytesWritten, writeErr
}

func (conn *heldReadConn) Close() error {
	conn.closeOnce.Do(func() { close(conn.closed) })
	return conn.Conn.Close()
}

// heldReadDialer dials real TCP connections wrapped in heldReadConn and
// counts the dials.
type heldReadDialer struct {
	dialCount   atomic.Int64
	connsMutex  sync.Mutex
	dialedConns []*heldReadConn
}

func (dialer *heldReadDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	dialer.dialCount.Add(1)
	rawConn, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	wrappedConn := &heldReadConn{Conn: rawConn, closed: make(chan struct{})}
	dialer.connsMutex.Lock()
	dialer.dialedConns = append(dialer.dialedConns, wrappedConn)
	dialer.connsMutex.Unlock()
	return wrappedConn, nil
}

func (dialer *heldReadDialer) dialedConn(index int) *heldReadConn {
	dialer.connsMutex.Lock()
	defer dialer.connsMutex.Unlock()
	return dialer.dialedConns[index]
}

// http2Peer is a gossip endpoint served over TLS with HTTP/2.
type http2Peer struct {
	server          *httptest.Server
	listener        *stallableListener
	node            *Node
	counter         *deliveryCounter
	nonHTTP2Request atomic.Int64
}

// startHTTP2Peer starts the peer. serverIdleTimeout, when positive, makes the
// peer close idle connections the way servers do: GOAWAY first.
func startHTTP2Peer(t *testing.T, serverIdleTimeout time.Duration) *http2Peer {
	t.Helper()
	peer := &http2Peer{counter: newDeliveryCounter()}
	peer.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			peer.nonHTTP2Request.Add(1)
		}
		peer.counter.ServeHTTP(w, r)
	}))
	peer.listener = &stallableListener{Listener: peer.server.Listener}
	peer.server.Listener = peer.listener
	peer.server.EnableHTTP2 = true
	peer.server.Config.IdleTimeout = serverIdleTimeout
	peer.server.StartTLS()
	t.Cleanup(func() {
		// A stalled connection never looks idle to the server, so close
		// connections first or Close waits for it.
		peer.server.CloseClientConnections()
		peer.server.Close()
	})
	peer.node = peerForTestServer(t, peer.server.URL)
	peer.node.HTTPOrigin = peer.server.URL
	return peer
}

func (peer *http2Peer) requireOnlyHTTP2(t *testing.T) {
	t.Helper()
	if nonHTTP2Requests := peer.nonHTTP2Request.Load(); nonHTTP2Requests != 0 {
		t.Fatalf("%d requests did not use HTTP/2; the test exercised the wrong protocol", nonHTTP2Requests)
	}
}

// healthCheckTimeScale shrinks the health check timings NewHTTPTransport
// configured, so a test waits a fraction of a second instead of seconds. The
// timings keep their proportion.
const healthCheckTimeScale = 20

// scaledSendTimeout is the production send timeout on the same scale, so a
// send into a stalled connection times out before the health check closes
// the connection, as in production.
const scaledSendTimeout = defaultGossipTimeout / healthCheckTimeScale

type healthCheckMode int

const (
	// healthCheckAsBuilt keeps what NewHTTPTransport configured, sped up by
	// healthCheckTimeScale. If NewHTTPTransport configured none, the
	// transport runs without one.
	healthCheckAsBuilt healthCheckMode = iota
	// healthCheckOff is for tests of net/http's own retry rules: a health
	// check PING is a write, which would release heldReadConn early.
	healthCheckOff
)

// newHTTP2GossipTransport returns the transport NewHTTPTransport builds,
// trusting the peer's test certificate and dialing through a heldReadDialer.
func newHTTP2GossipTransport(t *testing.T, peer *http2Peer, clientTimeout time.Duration, mode healthCheckMode) (*HTTPTransport, *heldReadDialer) {
	t.Helper()
	trustedRoots := x509.NewCertPool()
	trustedRoots.AddCert(peer.server.Certificate())
	dialer := &heldReadDialer{}
	transport := NewHTTPTransport(&Node{ID: "local"}, "")
	// No request has used the private transport yet, so changing it here
	// does not race with a send.
	privateTransport := transport.client.Transport.(*http.Transport)
	privateTransport.DialContext = dialer.DialContext
	privateTransport.TLSClientConfig = &tls.Config{RootCAs: trustedRoots}
	if privateTransport.HTTP2 != nil {
		switch mode {
		case healthCheckAsBuilt:
			privateTransport.HTTP2.SendPingTimeout /= healthCheckTimeScale
			privateTransport.HTTP2.PingTimeout /= healthCheckTimeScale
		case healthCheckOff:
			privateTransport.HTTP2.SendPingTimeout = 0
		}
	}
	transport.client.Timeout = clientTimeout
	t.Cleanup(transport.client.CloseIdleConnections)
	return transport, dialer
}

// waitForClose fails the test when closed is not closed in time. The limit is
// far above any timing under test; it is reached only on failure.
func waitForClose(t *testing.T, closed <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

// requireRedialed checks that a send after the warm-up connection died went
// out on a new connection. It does not require exactly one redial: net/http
// closes a failed HTTP/2 connection before it takes it out of the pool, and a
// send in that gap is moved to a new connection with, rarely, a spare dial.
func requireRedialed(t *testing.T, dialer *heldReadDialer) {
	t.Helper()
	if dials := dialer.dialCount.Load(); dials < 2 {
		t.Fatalf("dials = %d, want at least 2 (the warm-up and a redial)", dials)
	}
}

func isTimeout(err error) bool {
	var timeoutErr net.Error
	return errors.As(err, &timeoutErr) && timeoutErr.Timeout()
}

// The peer closes the idle connection and the client sees the close before
// the next send: that send dials a new connection and succeeds.
func TestHTTP2SendAfterPeerClosedIdleConnection(t *testing.T) {
	peer := startHTTP2Peer(t, 0)
	transport, dialer := newHTTP2GossipTransport(t, peer, defaultGossipTimeout, healthCheckOff)

	if err := transport.Send(context.Background(), peer.node, pingWithID("warm-up")); err != nil {
		t.Fatalf("warm-up send: %v", err)
	}
	peer.server.CloseClientConnections()
	waitForClose(t, dialer.dialedConn(0).closed, "the client to drop the connection the peer closed")

	if err := transport.Send(context.Background(), peer.node, pingWithID("after-close")); err != nil {
		t.Fatalf("send after the peer closed the idle connection: %v", err)
	}
	if deliveries := peer.counter.deliveries("after-close"); deliveries != 1 {
		t.Fatalf("send reached the handler %d times, want exactly 1", deliveries)
	}
	if dials := dialer.dialCount.Load(); dials != 2 {
		t.Fatalf("dials = %d, want 2 (the warm-up and one redial)", dials)
	}
	peer.requireOnlyHTTP2(t)
}

// The peer closes the idle connection the way servers do, with GOAWAY, and
// the send is written to the connection before the client has read the
// GOAWAY. net/http's HTTP/2 client resends such a request on a new
// connection, so the send succeeds and the handler sees it once. This is the
// HTTP/2 counterpart of the HTTP/1.1 case fixed in CLO-864.
func TestHTTP2SendResentAfterUnseenGoAway(t *testing.T) {
	const serverIdleTimeout = 250 * time.Millisecond
	peer := startHTTP2Peer(t, serverIdleTimeout)
	transport, dialer := newHTTP2GossipTransport(t, peer, defaultGossipTimeout, healthCheckOff)

	if err := transport.Send(context.Background(), peer.node, pingWithID("warm-up")); err != nil {
		t.Fatalf("warm-up send: %v", err)
	}
	warmUpConn := dialer.dialedConn(0)
	warmUpConn.holdReadsUntilNextWrite()
	// The server sends GOAWAY when the idle timeout passes and keeps the
	// connection open for one more second, which is when the send must be
	// written. The server answered the warm-up before this point, so its
	// first write more than half an idle timeout from now is the GOAWAY.
	goAwayWritten := peer.listener.acceptedConn(0).notifyWriteAfter(time.Now().Add(serverIdleTimeout / 2))
	waitForClose(t, goAwayWritten, "the peer to send GOAWAY on its idle connection")

	if err := transport.Send(context.Background(), peer.node, pingWithID("after-goaway")); err != nil {
		t.Fatalf("send written to a connection whose GOAWAY was unread: %v", err)
	}
	if !warmUpConn.writtenWhileHeld() {
		t.Fatal("the send was not written to the closed connection; the test did not exercise the resend")
	}
	if deliveries := peer.counter.deliveries("after-goaway"); deliveries != 1 {
		t.Fatalf("send reached the handler %d times, want exactly 1", deliveries)
	}
	requireRedialed(t, dialer)
	peer.requireOnlyHTTP2(t)
}

// The peer closes the connection without GOAWAY (a killed process, a
// middlebox reset) and the send is written before the client has read the
// close. Nothing resends an HTTP/2 request here: that one send fails, at
// once and not by timeout, and the next send dials a new connection. This
// test documents the cost, one send per such close; it is not a guarantee
// worth keeping if net/http learns to resend.
func TestHTTP2SendLostWhenAbruptCloseIsUnseen(t *testing.T) {
	peer := startHTTP2Peer(t, 0)
	transport, dialer := newHTTP2GossipTransport(t, peer, defaultGossipTimeout, healthCheckOff)

	if err := transport.Send(context.Background(), peer.node, pingWithID("warm-up")); err != nil {
		t.Fatalf("warm-up send: %v", err)
	}
	warmUpConn := dialer.dialedConn(0)
	warmUpConn.holdReadsUntilNextWrite()
	peer.server.CloseClientConnections()

	sendErr := transport.Send(context.Background(), peer.node, pingWithID("unseen-close"))
	if sendErr == nil {
		t.Fatal("send written to an abruptly closed HTTP/2 connection succeeded; net/http now resends it, so update this test and the CLO-869 notes")
	}
	if isTimeout(sendErr) {
		t.Fatalf("send error = %v, want an immediate connection error, not a timeout", sendErr)
	}
	if deliveries := peer.counter.deliveries("unseen-close"); deliveries != 0 {
		t.Fatalf("a closed connection delivered the message %d times", deliveries)
	}
	if dials := dialer.dialCount.Load(); dials != 1 {
		t.Fatalf("dials = %d, want 1 (the failed send is not retried)", dials)
	}

	waitForClose(t, warmUpConn.closed, "the client to drop the closed connection")
	if err := transport.Send(context.Background(), peer.node, pingWithID("next")); err != nil {
		t.Fatalf("send after the failed one: %v", err)
	}
	requireRedialed(t, dialer)
	peer.requireOnlyHTTP2(t)
}

// The pooled connection stops answering while idle and nothing closes it.
// The health check finds it and closes it, so a send that comes after that,
// as the next round of gossip PINGs does, dials a new connection: no send
// fails. Without the health check the connection stays
// pooled, and every send on it times out.
func TestHTTP2StalledIdleConnectionIsReplacedBeforeNextSend(t *testing.T) {
	peer := startHTTP2Peer(t, 0)
	transport, dialer := newHTTP2GossipTransport(t, peer, defaultGossipTimeout, healthCheckAsBuilt)

	if err := transport.Send(context.Background(), peer.node, pingWithID("warm-up")); err != nil {
		t.Fatalf("warm-up send: %v", err)
	}
	peer.listener.stallAcceptedConns()
	waitForClose(t, dialer.dialedConn(0).closed, "the client to close the pooled connection that stopped answering")

	if err := transport.Send(context.Background(), peer.node, pingWithID("after-stall")); err != nil {
		t.Fatalf("send after the pooled connection stopped answering: %v", err)
	}
	if deliveries := peer.counter.deliveries("after-stall"); deliveries != 1 {
		t.Fatalf("send reached the handler %d times, want exactly 1", deliveries)
	}
	requireRedialed(t, dialer)
	peer.requireOnlyHTTP2(t)
}

// Sends are written to a connection that has just stopped answering. As in
// production, the send timeout is shorter than the time the health check
// takes to close the connection, so the first send times out, and sends that
// follow it may too. The health check bounds that: the connection is closed,
// and a send soon dials a new one and succeeds. Without the health check,
// sends kept timing out on the same connection, 250 in a row against this
// server.
func TestHTTP2SendsOnStalledConnectionFailOnlyUntilHealthCheckClosesIt(t *testing.T) {
	// The health check closes the connection after three scaled send
	// timeouts (15s against 5s in production), so about three sends fail.
	// The limit leaves room for late timers and for a redial that itself
	// runs into the short timeout on a loaded machine.
	const mostFailedSends = 8
	peer := startHTTP2Peer(t, 0)
	transport, dialer := newHTTP2GossipTransport(t, peer, defaultGossipTimeout, healthCheckAsBuilt)

	if err := transport.Send(context.Background(), peer.node, pingWithID("warm-up")); err != nil {
		t.Fatalf("warm-up send: %v", err)
	}
	peer.listener.stallAcceptedConns()
	// No send is in flight, so changing the timeout does not race.
	transport.client.Timeout = scaledSendTimeout

	failedSends := 0
	deliveredMessageID := ""
	for sendIndex := 0; sendIndex <= mostFailedSends; sendIndex++ {
		messageID := "into-stall-" + strconv.Itoa(sendIndex)
		sendErr := transport.Send(context.Background(), peer.node, pingWithID(messageID))
		if sendErr == nil {
			deliveredMessageID = messageID
			break
		}
		if sendIndex == 0 && !isTimeout(sendErr) {
			t.Fatalf("first send error = %v, want a timeout", sendErr)
		}
		failedSends++
	}
	if deliveredMessageID == "" {
		t.Fatalf("%d sends in a row failed after the connection stopped answering; nothing replaced it", failedSends)
	}
	if failedSends == 0 {
		t.Fatal("a send on a connection that stopped answering succeeded")
	}
	if deliveries := peer.counter.deliveries("into-stall-0"); deliveries != 0 {
		t.Fatalf("a stalled connection delivered the message %d times", deliveries)
	}
	if deliveries := peer.counter.deliveries(deliveredMessageID); deliveries != 1 {
		t.Fatalf("the send that succeeded reached the handler %d times, want exactly 1", deliveries)
	}
	requireRedialed(t, dialer)
	peer.requireOnlyHTTP2(t)
}

// The default gossip client has the health check, timed to close a dead
// connection within one gossip ping interval. It is set on the client's
// private transport only: not on http.DefaultTransport, and not on a
// caller's transport installed with SetHTTPClient.
func TestHTTP2HealthCheckIsOnTheDefaultGossipClientOnly(t *testing.T) {
	transport := NewHTTPTransport(&Node{ID: "local"}, "")
	privateTransport := transport.client.Transport.(*http.Transport)
	if privateTransport.HTTP2 == nil {
		t.Fatal("default gossip client has no HTTP/2 configuration")
	}
	if privateTransport.HTTP2.SendPingTimeout != gossipHTTP2SendPingTimeout || privateTransport.HTTP2.PingTimeout != gossipHTTP2PingTimeout {
		t.Fatalf("health check = send ping after %v, ping timeout %v; want %v and %v",
			privateTransport.HTTP2.SendPingTimeout, privateTransport.HTTP2.PingTimeout, gossipHTTP2SendPingTimeout, gossipHTTP2PingTimeout)
	}
	if detectionTime := gossipHTTP2SendPingTimeout + gossipHTTP2PingTimeout; detectionTime >= peerPingInterval {
		t.Fatalf("a dead connection is closed after %v, not within the %v gossip ping interval", detectionTime, peerPingInterval)
	}
	if !privateTransport.ForceAttemptHTTP2 {
		t.Fatal("default gossip client no longer attempts HTTP/2; the health check and these tests need a second look")
	}
	// net/http gives a transport an empty HTTP2 configuration of its own, so
	// compare the setting, not the pointer.
	if sharedTransport, ok := http.DefaultTransport.(*http.Transport); ok && sharedTransport.HTTP2 != nil && sharedTransport.HTTP2.SendPingTimeout != 0 {
		t.Fatalf("http.DefaultTransport gained a health check: %+v", *sharedTransport.HTTP2)
	}

	callerTransport := &http.Transport{}
	if err := transport.SetHTTPClient(&http.Client{Transport: callerTransport}); err != nil {
		t.Fatal(err)
	}
	if callerTransport.HTTP2 != nil && callerTransport.HTTP2.SendPingTimeout != 0 {
		t.Fatalf("SetHTTPClient changed the caller's transport: %+v", *callerTransport.HTTP2)
	}
}
