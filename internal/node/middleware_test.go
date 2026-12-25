package node

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// newTestMiddleware creates a SecurityMiddleware for testing.
// Uses a unique prometheus registry per test to avoid duplicate metric registration.
func newTestMiddleware() *SecurityMiddleware {
	return &SecurityMiddleware{
		rateLimiter:    NewRateLimiter(testLimiterConfig(1000, 1000)),
		maxRequestSize: 1024 * 1024,
		metrics:        nil, // skip metrics in tests
	}
}

// testLimiterConfig gives a per-client limit and a global ceiling high
// enough not to interfere.
func testLimiterConfig(rate, burst int) RateLimiterConfig {
	return RateLimiterConfig{PerClientRate: rate, PerClientBurst: burst, GlobalRate: 1_000_000, GlobalBurst: 1_000_000}
}

func newLimitedMiddleware(rate, burst int, maxRequestSize int64) *SecurityMiddleware {
	return NewSecurityMiddleware(SecurityConfig{RateLimit: testLimiterConfig(rate, burst), MaxRequestSize: maxRequestSize})
}

// TestUserAgentDoesNotDecideAccess checks that no request is refused for its
// User-Agent. The node used to answer 403 to a short list of scanner names;
// a client chooses its own User-Agent, so the list stopped nothing.
func TestUserAgentDoesNotDecideAccess(t *testing.T) {
	sm := newTestMiddleware()
	defer sm.Close()

	wrapped := sm.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	for _, userAgent := range []string{"sqlmap/1.5", "Nikto/2.1.6", "Nmap Scripting Engine", "masscan/1.3", "gobuster/3.1", "DirBuster-1.0-RC1", "curl/7.88.1", ""} {
		for _, path := range []string{"/v1/data/select_all", "/v1/gossip/message", "/v1/bootstrap"} {
			request := httptest.NewRequest(http.MethodGet, path, nil)
			if userAgent != "" {
				request.Header.Set("User-Agent", userAgent)
			}
			recorder := httptest.NewRecorder()
			wrapped.ServeHTTP(recorder, request)
			if recorder.Code != http.StatusOK {
				t.Errorf("User-Agent %q on %s: status %d, want 200", userAgent, path, recorder.Code)
			}
		}
	}
}

func TestSecurityHeaders(t *testing.T) {
	sm := newTestMiddleware()
	defer sm.Close()

	rec := httptest.NewRecorder()
	sm.applySecurityHeaders(rec)

	expected := map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
	}
	// X-XSS-Protection is no longer sent: browsers have removed the filter
	// it controlled, and the Content-Security-Policy header does that job.
	if value := rec.Header().Get("X-XSS-Protection"); value != "" {
		t.Errorf("X-XSS-Protection = %q, want it absent", value)
	}

	for header, want := range expected {
		got := rec.Header().Get(header)
		if got != want {
			t.Errorf("%s = %q, want %q", header, got, want)
		}
	}
}

func TestMaxRequestSizeMiddleware(t *testing.T) {
	handler := MaxRequestSizeMiddleware(100)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Request within limit
	req := httptest.NewRequest("POST", "/", nil)
	req.ContentLength = 50
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("request within limit returned %d, want 200", rec.Code)
	}

	// Request over limit
	req = httptest.NewRequest("POST", "/", nil)
	req.ContentLength = 200
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized request returned %d, want 413", rec.Code)
	}
}

// TestPeerEndpointsBypassRateLimit locks in #86 (F6): /v1/gossip/message
// and /v1/bootstrap must not be subject to the per-IP rate limiter,
// otherwise authenticated peer traffic at cluster volumes triggers 429s
// and the cluster breaks. HMAC verification (or open mode by operator
// choice) handles authentication; the rate limit was the wrong layer.
func TestPeerEndpointsBypassRateLimit(t *testing.T) {
	// Tiny bucket so any rate-limit application is instantly visible.
	sm := newLimitedMiddleware(1, 1, 1024*1024)
	defer sm.Close()

	noopHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	wrapped := sm.Middleware(noopHandler)

	for _, path := range []string{"/v1/gossip/message", "/v1/bootstrap"} {
		// Hammer the endpoint past the burst — none should 429.
		for i := 0; i < 50; i++ {
			req := httptest.NewRequest("POST", path, nil)
			req.RemoteAddr = "10.0.0.1:1234"
			w := httptest.NewRecorder()
			wrapped.ServeHTTP(w, req)
			if w.Code == http.StatusTooManyRequests {
				t.Fatalf("%s should bypass rate limit; got 429 on request %d", path, i)
			}
		}
	}
}

// TestPeerEndpointsSizeCheckStillApplies guards against a refactor that
// accidentally widens the bypass to other security checks. The fix
// should exempt peer endpoints from rate-limiting only — the body-size check
// and the security headers must continue to fire (#86).
func TestPeerEndpointsSizeCheckStillApplies(t *testing.T) {
	sm := newLimitedMiddleware(1000, 1000, 1024 /* 1 KiB */)
	defer sm.Close()

	noopHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	wrapped := sm.Middleware(noopHandler)

	for _, path := range []string{"/v1/gossip/message", "/v1/bootstrap"} {
		req := httptest.NewRequest("POST", path, nil)
		req.RemoteAddr = "10.0.0.1:1234"
		req.ContentLength = 4096 // 4 KiB > 1 KiB max
		w := httptest.NewRecorder()
		wrapped.ServeHTTP(w, req)
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("%s: expected 413 for oversized body, got %d", path, w.Code)
		}
	}
}

// TestClientEndpointsStillRateLimited verifies the bypass is scoped
// strictly to peer endpoints — client traffic still hits the limiter.
func TestClientEndpointsStillRateLimited(t *testing.T) {
	sm := newLimitedMiddleware(1, 1, 1024*1024)
	defer sm.Close()

	noopHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	wrapped := sm.Middleware(noopHandler)

	// First request: allowed (consumes the burst).
	req1 := httptest.NewRequest("PUT", "/v1/data/foo", nil)
	req1.RemoteAddr = "10.0.0.1:1234"
	w1 := httptest.NewRecorder()
	wrapped.ServeHTTP(w1, req1)
	if w1.Code == http.StatusTooManyRequests {
		t.Fatalf("first request should be allowed under burst=1, got 429")
	}

	// Second from same IP: rate limited.
	req2 := httptest.NewRequest("PUT", "/v1/data/bar", nil)
	req2.RemoteAddr = "10.0.0.1:1234"
	w2 := httptest.NewRecorder()
	wrapped.ServeHTTP(w2, req2)
	if w2.Code != http.StatusTooManyRequests {
		t.Fatalf("client endpoint should be rate-limited; got %d", w2.Code)
	}
}
