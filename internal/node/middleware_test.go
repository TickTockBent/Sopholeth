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

// isSuspicious is a test helper that creates a request with the given user-agent and URL
// and checks if isSuspiciousRequest flags it.
func isSuspicious(t *testing.T, sm *SecurityMiddleware, userAgent string, url string) bool {
	t.Helper()
	req := httptest.NewRequest("GET", url, nil)
	if userAgent != "" {
		req.Header.Set("User-Agent", userAgent)
	}
	return sm.isSuspiciousRequest(req)
}

func TestBlocksKnownScanners(t *testing.T) {
	sm := newTestMiddleware()
	defer sm.Close()

	scanners := []string{
		"sqlmap/1.5",
		"Nikto/2.1.6",
		"Nmap Scripting Engine",
		"masscan/1.3",
		"gobuster/3.1",
		"DirBuster-1.0-RC1",
	}

	for _, ua := range scanners {
		if !isSuspicious(t, sm, ua, "/v1/data/test") {
			t.Errorf("scanner UA %q should be blocked", ua)
		}
	}
}

func TestAllowsLegitimateClients(t *testing.T) {
	sm := newTestMiddleware()
	defer sm.Close()

	legitimateUAs := []string{
		"python-requests/2.28.0",
		"curl/7.88.1",
		"Go-http-client/1.1",
		"node-fetch/1.0",
		"",                // empty UA
		"MyCustomAgent/1", // arbitrary
	}

	for _, ua := range legitimateUAs {
		if isSuspicious(t, sm, ua, "/v1/data/test") {
			t.Errorf("legitimate UA %q should not be blocked", ua)
		}
	}
}

func TestAllowsKeysWithSQLWords(t *testing.T) {
	sm := newTestMiddleware()
	defer sm.Close()

	// These keys contain words that the old URL pattern matcher would have blocked
	legitimateURLs := []string{
		"/v1/data/user_selection",
		"/v1/data/drop_zone",
		"/v1/data/script_output",
		"/v1/data/alert_config",
		"/v1/data/exec_result",
		"/v1/data/delete_queue",
		"/v1/data/union_type",
		"/v1/data/insert_point",
		"/v1/data/select_all",
		"/v1/data/my../path",
		"/v1/data/etc/passwd",
	}

	for _, url := range legitimateURLs {
		if isSuspicious(t, sm, "curl/7.88.1", url) {
			t.Errorf("URL %q should not be blocked — keys are opaque", url)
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
		"X-XSS-Protection":       "1; mode=block",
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
// should exempt peer endpoints from rate-limiting only — body-size,
// scanner detection, and security headers must continue to fire (#86).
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

// TestPeerEndpointsScannerCheckStillApplies — same shape as the size
// check guard. Scanner detection on peer endpoints catches a malicious
// peer (or compromised secret) using a known scanner UA.
func TestPeerEndpointsScannerCheckStillApplies(t *testing.T) {
	sm := newLimitedMiddleware(1000, 1000, 1024*1024)
	defer sm.Close()

	noopHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	wrapped := sm.Middleware(noopHandler)

	for _, path := range []string{"/v1/gossip/message", "/v1/bootstrap"} {
		req := httptest.NewRequest("POST", path, nil)
		req.RemoteAddr = "10.0.0.1:1234"
		req.Header.Set("User-Agent", "sqlmap/1.5")
		w := httptest.NewRecorder()
		wrapped.ServeHTTP(w, req)
		if w.Code != http.StatusForbidden {
			t.Fatalf("%s: expected 403 for scanner UA, got %d", path, w.Code)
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
