package node

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// contextKey is an unexported type for context value keys, preventing collisions
// with keys defined in other packages.
type contextKey string

const clientIPKey contextKey = "client_ip"

// SecurityMiddleware provides various security features
type SecurityMiddleware struct {
	rateLimiter    *RateLimiter
	maxRequestSize int64
	trustedProxies TrustedProxies
	metrics        *SecurityMetrics
}

type SecurityMetrics struct {
	rateLimitedRequests       prometheus.Counter
	globalRateLimitedRequests prometheus.Counter
	oversizedRequests         prometheus.Counter
	suspiciousRequests        prometheus.Counter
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
			oversizedRequests: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_oversized_requests_total",
				Help: "Total number of oversized requests rejected",
			}),
			suspiciousRequests: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "http_suspicious_requests_total",
				Help: "Total number of suspicious requests detected",
			}),
		}
		prometheus.MustRegister(
			sharedSecurityMetrics.rateLimitedRequests,
			sharedSecurityMetrics.globalRateLimitedRequests,
			sharedSecurityMetrics.oversizedRequests,
			sharedSecurityMetrics.suspiciousRequests,
		)
	})
	return sharedSecurityMetrics
}

// SecurityConfig configures NewSecurityMiddleware.
type SecurityConfig struct {
	RateLimit      RateLimiterConfig
	MaxRequestSize int64
	TrustedProxies TrustedProxies
}

func NewSecurityMiddleware(config SecurityConfig) *SecurityMiddleware {
	return &SecurityMiddleware{
		rateLimiter:    NewRateLimiter(config.RateLimit),
		maxRequestSize: config.MaxRequestSize,
		trustedProxies: config.TrustedProxies,
		metrics:        newSecurityMetrics(),
	}
}

// peerEndpoints are inter-cluster paths that the per-IP rate limiter must
// not apply to. Two reasons:
//  1. When NODE_CLUSTER_SECRET is set, these endpoints are HMAC-gated
//     already (verifyGossipSignature). Authenticated peer traffic at
//     cluster volumes legitimately exceeds the client-tier per-IP rate.
//  2. In open mode, the operator has explicitly accepted no-auth on the
//     cluster plane — applying a client-tier rate limit there is
//     inconsistent with that trust model.
//
// Either way, applying the client rate limit here was the F6 burn-in
// symptom: peer-to-peer gossip got 429'd and the cluster broke at modest
// volumes (#86). Other security checks (size, scanner, headers) still
// apply to peer endpoints.
var peerEndpoints = map[string]bool{
	"/v1/gossip/message": true,
	"/v1/bootstrap":      true,
}

func (sm *SecurityMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Apply security headers
		sm.applySecurityHeaders(w)

		// Check rate limiting (peer endpoints exempt — see peerEndpoints comment)
		clientAddr, clientAddrKnown := sm.trustedProxies.clientAddr(r)
		clientIP := r.RemoteAddr
		if clientAddrKnown {
			clientIP = clientAddr.String()
		}
		if !peerEndpoints[r.URL.Path] {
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

		// Check for suspicious patterns
		if sm.isSuspiciousRequest(r) {
			sm.metrics.suspiciousRequests.Inc()
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}

		// Add security context
		ctx := r.Context()
		ctx = context.WithValue(ctx, clientIPKey, clientIP)
		r = r.WithContext(ctx)

		next.ServeHTTP(w, r)
	})
}

func (sm *SecurityMiddleware) applySecurityHeaders(w http.ResponseWriter) {
	// Basic security headers
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("X-XSS-Protection", "1; mode=block")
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

func (sm *SecurityMiddleware) isSuspiciousRequest(r *http.Request) bool {
	userAgent := r.Header.Get("User-Agent")

	// Block known vulnerability scanners by user-agent.
	// Only scanner-specific tools — not general-purpose HTTP libraries.
	// The API is permissionless; python-requests, curl, etc. are legitimate clients.
	scannerUAs := []string{
		"sqlmap",
		"nikto",
		"nmap",
		"masscan",
		"gobuster",
		"dirbuster",
	}

	userAgentLower := strings.ToLower(userAgent)
	for _, scanner := range scannerUAs {
		if strings.Contains(userAgentLower, scanner) {
			return true
		}
	}

	// No URL pattern matching. The store treats keys and
	// values as opaque bytes — there is no SQL layer, no HTML rendering, and no
	// filesystem access. Substring checks on URLs would false-positive on legitimate
	// keys like "user_selection", "drop_zone", or "script_output".

	return false
}

// MaxRequestSize returns the configured maximum request body size in bytes.
func (sm *SecurityMiddleware) MaxRequestSize() int64 {
	return sm.maxRequestSize
}

func (sm *SecurityMiddleware) Close() {
	if sm.rateLimiter != nil {
		sm.rateLimiter.Close()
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
