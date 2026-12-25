package node

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Connection limits (#219).
//
// Timeouts bound how long one connection may stall; these caps bound how
// many connections may stall at once. They count accepted TCP connections,
// which is the only thing a held-open connection can be counted by: a
// client that trickles headers has not sent a request yet, so nothing
// per-request (the rate limiter, an in-flight count) ever sees it.
//
// The per-client cap is keyed like the rate limiter (rateLimitKey: one IPv4
// address or one IPv6 /64), but on the TCP peer, because no header has been
// read when a connection is admitted. A trusted proxy's connections carry
// every client behind it, so they are exempt from the per-client cap and
// count toward the node-wide cap only; limiting connections per client is
// then the proxy's job, since only it sees them. Peers are not exempt: at
// accept time a gossiping peer is indistinguishable from any other source,
// and exempting self-declared peers would exempt anyone. The default leaves
// room for peer gossip and for several clients behind one address.
//
// Nothing is remembered about a client once its connections are closed.

const (
	// DefaultMaxConnections and DefaultMaxConnectionsPerClient are the
	// caps a node runs with when NODE_MAX_CONNECTIONS and
	// NODE_MAX_CONNECTIONS_PER_CLIENT are unset.
	DefaultMaxConnections          = 1024
	DefaultMaxConnectionsPerClient = 256

	// connectionRefusalWriteTimeout bounds the one small write that tells a
	// refused connection why it is being closed. The send buffer of a fresh
	// connection is empty, so the write does not block in practice.
	connectionRefusalWriteTimeout = time.Second
)

// ConnectionLimiterConfig configures a ConnectionLimiter. Both caps must be
// positive.
type ConnectionLimiterConfig struct {
	MaxConnections          int
	MaxConnectionsPerClient int
	TrustedProxies          TrustedProxies
}

// ConnectionLimiter caps open connections in total and per client.
type ConnectionLimiter struct {
	maxConnections          int
	maxConnectionsPerClient int
	trustedProxies          TrustedProxies
	metrics                 *connectionMetrics

	mutex         sync.Mutex
	openTotal     int
	openPerClient map[netip.Prefix]int // only clients with an open connection
}

type connectionMetrics struct {
	openConnections          prometheus.Gauge
	clientRefusedConnections prometheus.Counter
	globalRefusedConnections prometheus.Counter
}

var (
	sharedConnectionMetrics     *connectionMetrics
	sharedConnectionMetricsOnce sync.Once
)

func newConnectionMetrics() *connectionMetrics {
	sharedConnectionMetricsOnce.Do(func() {
		sharedConnectionMetrics = &connectionMetrics{
			openConnections: prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "http_open_connections",
				Help: "Connections currently open on the node HTTP listener, including streams and WebSocket attachments",
			}),
			clientRefusedConnections: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_client_refused_connections_total",
				Help: "Total number of connections refused by the per-client connection cap",
			}),
			globalRefusedConnections: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_global_refused_connections_total",
				Help: "Total number of connections refused by the node-wide connection cap",
			}),
		}
		prometheus.MustRegister(
			sharedConnectionMetrics.openConnections,
			sharedConnectionMetrics.clientRefusedConnections,
			sharedConnectionMetrics.globalRefusedConnections,
		)
	})
	return sharedConnectionMetrics
}

func NewConnectionLimiter(config ConnectionLimiterConfig) *ConnectionLimiter {
	if config.MaxConnections <= 0 || config.MaxConnectionsPerClient <= 0 {
		panic("node: connection caps must be positive")
	}
	return &ConnectionLimiter{
		maxConnections:          config.MaxConnections,
		maxConnectionsPerClient: config.MaxConnectionsPerClient,
		trustedProxies:          config.TrustedProxies,
		metrics:                 newConnectionMetrics(),
		openPerClient:           make(map[netip.Prefix]int),
	}
}

// OpenConnections returns the number of connections currently admitted.
func (limiter *ConnectionLimiter) OpenConnections() int {
	limiter.mutex.Lock()
	defer limiter.mutex.Unlock()
	return limiter.openTotal
}

// clientKeyFor returns the per-client key a connection counts against. The
// second result is false for connections the per-client cap does not apply
// to: those from a trusted proxy, and those whose peer address does not
// parse (not produced by TCP listeners).
func (limiter *ConnectionLimiter) clientKeyFor(remoteAddr net.Addr) (netip.Prefix, bool) {
	peerAddr, parsed := parseHostAddr(remoteAddr.String())
	if !parsed || limiter.trustedProxies.contains(peerAddr) {
		return netip.Prefix{}, false
	}
	return rateLimitKey(peerAddr), true
}

// admit counts one connection in, or reports which cap refused it. The
// client's own cap is checked first, as in the rate limiter.
func (limiter *ConnectionLimiter) admit(clientKey netip.Prefix, perClientCapApplies bool) LimitResult {
	limiter.mutex.Lock()
	defer limiter.mutex.Unlock()
	if perClientCapApplies && limiter.openPerClient[clientKey] >= limiter.maxConnectionsPerClient {
		return LimitClient
	}
	if limiter.openTotal >= limiter.maxConnections {
		return LimitGlobal
	}
	limiter.openTotal++
	if perClientCapApplies {
		limiter.openPerClient[clientKey]++
	}
	limiter.metrics.openConnections.Inc()
	return LimitAllowed
}

func (limiter *ConnectionLimiter) release(clientKey netip.Prefix, perClientCapApplies bool) {
	limiter.mutex.Lock()
	defer limiter.mutex.Unlock()
	limiter.openTotal--
	if perClientCapApplies {
		if limiter.openPerClient[clientKey] <= 1 {
			delete(limiter.openPerClient, clientKey)
		} else {
			limiter.openPerClient[clientKey]--
		}
	}
	limiter.metrics.openConnections.Dec()
}

// Listener wraps inner so that Accept only returns connections within the
// caps. A connection over a cap is sent a short HTTP refusal and closed:
// 429 for the per-client cap, 503 for the node-wide cap, each with
// Retry-After. The refusal is best effort; a client that had already sent
// its request may see a reset instead.
func (limiter *ConnectionLimiter) Listener(inner net.Listener) net.Listener {
	return &limitedListener{Listener: inner, limiter: limiter}
}

type limitedListener struct {
	net.Listener
	limiter *ConnectionLimiter
}

func (listener *limitedListener) Accept() (net.Conn, error) {
	for {
		connection, err := listener.Listener.Accept()
		if err != nil {
			return nil, err
		}
		clientKey, perClientCapApplies := listener.limiter.clientKeyFor(connection.RemoteAddr())
		switch listener.limiter.admit(clientKey, perClientCapApplies) {
		case LimitClient:
			listener.limiter.metrics.clientRefusedConnections.Inc()
			refuseConnection(connection, http.StatusTooManyRequests, "Too many connections from this client")
		case LimitGlobal:
			listener.limiter.metrics.globalRefusedConnections.Inc()
			refuseConnection(connection, http.StatusServiceUnavailable, "Node is at its connection limit")
		default:
			return &limitedConn{
				Conn:                connection,
				limiter:             listener.limiter,
				clientKey:           clientKey,
				perClientCapApplies: perClientCapApplies,
			}, nil
		}
	}
}

func refuseConnection(connection net.Conn, status int, message string) {
	_ = connection.SetWriteDeadline(time.Now().Add(connectionRefusalWriteTimeout))
	fmt.Fprintf(connection,
		"HTTP/1.1 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\nRetry-After: 1\r\nConnection: close\r\nContent-Length: %d\r\n\r\n%s\n",
		status, http.StatusText(status), len(message)+1, message)
	_ = connection.Close()
}

// limitedConn gives its place back when it is closed. net/http closes every
// connection it accepted, and whoever hijacks one (the WebSocket upgrade)
// closes it in its place, so a long-lived attachment holds its place for as
// long as it is open.
type limitedConn struct {
	net.Conn
	limiter             *ConnectionLimiter
	clientKey           netip.Prefix
	perClientCapApplies bool
	releaseOnce         sync.Once
}

func (connection *limitedConn) Close() error {
	err := connection.Conn.Close()
	connection.releaseOnce.Do(func() {
		connection.limiter.release(connection.clientKey, connection.perClientCapApplies)
	})
	return err
}

// CloseWrite keeps net/http's graceful close working through the wrapper:
// after an error response (431, 400) the server half-closes and waits
// briefly so the client reads the response instead of a reset.
func (connection *limitedConn) CloseWrite() error {
	if halfCloser, ok := connection.Conn.(interface{ CloseWrite() error }); ok {
		return halfCloser.CloseWrite()
	}
	return nil
}
