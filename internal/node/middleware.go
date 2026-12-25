package node

import (
	"errors"
	"io"
	"net/http"
	"net/netip"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// SecurityMiddleware provides various security features
type SecurityMiddleware struct {
	rateLimiter *RateLimiter
	// peerRateLimiter limits each sender on the peer endpoints. It is
	// separate state from rateLimiter and has no node-wide ceiling.
	peerRateLimiter *RateLimiter
	maxRequestSize  int64
	trustedProxies  TrustedProxies
	metrics         *SecurityMetrics
}

type SecurityMetrics struct {
	rateLimitedRequests       prometheus.Counter
	globalRateLimitedRequests prometheus.Counter
	peerRateLimitedRequests   prometheus.Counter
	oversizedRequests         prometheus.Counter
}

var (
	sharedSecurityMetrics     *SecurityMetrics
	sharedSecurityMetricsOnce sync.Once
)

func newSecurityMetrics() *SecurityMetrics {
	sharedSecurityMetricsOnce.Do(func() {
		sharedSecurityMetrics = &SecurityMetrics{
			rateLimitedRequests: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_rate_limited_requests_total",
				Help: "Total number of requests refused by the per-client rate limit",
			}),
			globalRateLimitedRequests: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_global_rate_limited_requests_total",
				Help: "Total number of requests refused by the node-wide rate ceiling",
			}),
			peerRateLimitedRequests: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_peer_rate_limited_requests_total",
				Help: "Total number of peer gossip and bootstrap requests refused by the per-sender peer rate limit",
			}),
			oversizedRequests: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_oversized_requests_total",
				Help: "Total number of oversized requests rejected",
			}),
		}
		prometheus.MustRegister(
			sharedSecurityMetrics.rateLimitedRequests,
			sharedSecurityMetrics.globalRateLimitedRequests,
			sharedSecurityMetrics.peerRateLimitedRequests,
			sharedSecurityMetrics.oversizedRequests,
		)
	})
	return sharedSecurityMetrics
}

// SecurityConfig configures NewSecurityMiddleware.
type SecurityConfig struct {
	RateLimit RateLimiterConfig
	// PeerRate and PeerBurst limit each sender on the peer endpoints
	// (requests per second). Both must be positive.
	PeerRate       int
	PeerBurst      int
	MaxRequestSize int64
	TrustedProxies TrustedProxies
}

func NewSecurityMiddleware(config SecurityConfig) *SecurityMiddleware {
	return &SecurityMiddleware{
		rateLimiter: NewRateLimiter(config.RateLimit),
		peerRateLimiter: NewRateLimiter(RateLimiterConfig{
			PerClientRate:  config.PeerRate,
			PerClientBurst: config.PeerBurst,
			NoGlobalLimit:  true,
		}),
		maxRequestSize: config.MaxRequestSize,
		trustedProxies: config.TrustedProxies,
		metrics:        newSecurityMetrics(),
	}
}

// peerEndpoints are the paths nodes use to talk to each other. They are
// limited per sender by peerRateLimiter and not by the client limiter.
//
// Peer traffic needs a limit of its own, on both sides:
//   - The client limit is too low for it. One peer legitimately sends far
//     more than one client: applying the client limit here refused
//     peer-to-peer gossip and broke replication at modest volumes (#86).
//   - No limit is too high. A peer endpoint is reachable by whoever can reach
//     the node, and without NODE_CLUSTER_SECRET any sender's gossip is
//     accepted, so an unlimited path lets one sender write past both the
//     per-client limit and the node-wide ceiling (CLO-833).
//
// The two limiters share no state: gossip uses none of a sender's client
// allowance or of the node-wide ceiling, and client requests use none of its
// peer allowance. Senders are keyed like clients (rateLimitKey), so peers
// that arrive from one address share one bucket. The other security checks
// (size, headers) apply to peer endpoints as to any other.
var peerEndpoints = map[string]bool{
	"/v1/gossip/message": true,
	"/v1/bootstrap":      true,
}

func (sm *SecurityMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Apply security headers
		sm.applySecurityHeaders(w)

		// Check rate limiting: peer endpoints against the per-sender peer
		// limit, everything else against the client limit and the node-wide
		// ceiling (see the peerEndpoints comment).
		clientAddr, _ := sm.trustedProxies.clientAddr(r)
		if peerEndpoints[r.URL.Path] {
			if sm.peerRateLimiter.Allow(clientAddr) != LimitAllowed {
				sm.metrics.peerRateLimitedRequests.Inc()
				w.Header().Set("Retry-After", "1")
				http.Error(w, "Peer rate limit exceeded", http.StatusTooManyRequests)
				return
			}
		} else {
			switch sm.rateLimiter.Allow(clientAddr) {
			case LimitClient:
				sm.metrics.rateLimitedRequests.Inc()
				w.Header().Set("Retry-After", "1")
				http.Error(w, "Rate limit exceeded", http.StatusTooManyRequests)
				return
			case LimitGlobal:
				sm.metrics.globalRateLimitedRequests.Inc()
				w.Header().Set("Retry-After", "1")
				http.Error(w, "Node is busy", http.StatusTooManyRequests)
				return
			}
		}

		// Check request size
		if r.ContentLength > sm.maxRequestSize {
			sm.metrics.oversizedRequests.Inc()
			http.Error(w, "Request too large", http.StatusRequestEntityTooLarge)
			return
		}
		// A body sent without a Content-Length passes the check above
		// whatever its size, so the same limit is applied as it is read and
		// a body that runs past it is counted like a declared one (#177).
		if r.Body != nil && r.Body != http.NoBody {
			r.Body = &oversizeCountingBody{
				ReadCloser: http.MaxBytesReader(w, r.Body, sm.maxRequestSize),
				onOversize: func() { sm.metrics.oversizedRequests.Inc() },
			}
		}

		next.ServeHTTP(w, r)
	})
}

func (sm *SecurityMiddleware) applySecurityHeaders(w http.ResponseWriter) {
	// Basic security headers
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
	w.Header().Set("Content-Security-Policy", "default-src 'self'")

}

// getClientIP returns the address a request is attributed to, as a string.
func (sm *SecurityMiddleware) getClientIP(r *http.Request) string {
	if clientAddr, ok := sm.trustedProxies.clientAddr(r); ok {
		return clientAddr.String()
	}
	return r.RemoteAddr
}

// ClientKey returns the client a request counts against: the address the
// request is attributed to (see TrustedProxies), as the rate limiter groups
// it, one IPv4 address or one IPv6 /64. Limits kept outside this package use
// it so that "one client" means the same thing for all of them. A request
// whose address cannot be parsed gets the zero prefix, which all such
// requests share.
func (sm *SecurityMiddleware) ClientKey(r *http.Request) netip.Prefix {
	clientAddr, _ := sm.trustedProxies.clientAddr(r)
	return rateLimitKey(clientAddr)
}

// oversizeCountingBody reports, once, a body that ran past the limit of the
// http.MaxBytesReader it wraps.
type oversizeCountingBody struct {
	io.ReadCloser
	onOversize func()
	counted    bool
}

func (body *oversizeCountingBody) Read(buffer []byte) (int, error) {
	bytesRead, err := body.ReadCloser.Read(buffer)
	var tooLarge *http.MaxBytesError
	if err != nil && !body.counted && errors.As(err, &tooLarge) {
		body.counted = true
		body.onOversize()
	}
	return bytesRead, err
}

// RecordOversizedRequest counts a request that a handler refused because its
// body exceeded a limit tighter than MaxRequestSize, such as the gossip
// message limit.
func (sm *SecurityMiddleware) RecordOversizedRequest() {
	sm.metrics.oversizedRequests.Inc()
}

// MaxRequestSize returns the configured maximum request body size in bytes.
func (sm *SecurityMiddleware) MaxRequestSize() int64 {
	return sm.maxRequestSize
}

func (sm *SecurityMiddleware) Close() {
	if sm.rateLimiter != nil {
		sm.rateLimiter.Close()
	}
	if sm.peerRateLimiter != nil {
		sm.peerRateLimiter.Close()
	}
}

// Request size limiting middleware
func MaxRequestSizeMiddleware(maxSize int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ContentLength > maxSize {
				http.Error(w, "Request too large", http.StatusRequestEntityTooLarge)
				return
			}

			// Also set a limit on the request body reader
			r.Body = http.MaxBytesReader(w, r.Body, maxSize)
			next.ServeHTTP(w, r)
		})
	}
}

// Timeout middleware to prevent slow loris attacks
func TimeoutMiddleware(timeout time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.TimeoutHandler(next, timeout, "Request timeout")
	}
}
