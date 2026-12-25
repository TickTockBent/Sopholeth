package node

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// newTestMiddleware creates a SecurityMiddleware for testing.
// Uses a unique prometheus registry per test to avoid duplicate metric registration.
func newTestMiddleware() *SecurityMiddleware {
	return &SecurityMiddleware{
		rateLimiter:     NewRateLimiter(testLimiterConfig(1000, 1000)),
		peerRateLimiter: NewRateLimiter(RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 1000, NoGlobalLimit: true}),
		maxRequestSize:  1024 * 1024,
		metrics:         nil, // skip metrics in tests
	}
}

// testLimiterConfig gives a per-client limit and a global ceiling high
// enough not to interfere.
func testLimiterConfig(rate, burst int) RateLimiterConfig {
	return RateLimiterConfig{PerClientRate: rate, PerClientBurst: burst, GlobalRate: 1_000_000, GlobalBurst: 1_000_000}
}

// newLimitedMiddleware limits clients to rate and burst. Its peer limit is
// high enough not to interfere.
func newLimitedMiddleware(rate, burst int, maxRequestSize int64) *SecurityMiddleware {
	return NewSecurityMiddleware(SecurityConfig{
		RateLimit:      testLimiterConfig(rate, burst),
		PeerRate:       1000,
		PeerBurst:      1000,
		MaxRequestSize: maxRequestSize,
	})
}

// newClockedMiddleware builds the middleware over two limiters that read one
// manually advanced clock, so a test controls refill without sleeping.
// peerMaxBuckets of 0 means the default table size.
func newClockedMiddleware(t *testing.T, clientConfig RateLimiterConfig, peerRate, peerBurst, peerMaxBuckets int, trustedProxies TrustedProxies) (*SecurityMiddleware, *fakeClock) {
	t.Helper()
	clock := &fakeClock{}
	clock.nanos.Store(int64(time.Hour)) // any non-zero start
	securityMiddleware := &SecurityMiddleware{
		rateLimiter: newRateLimiter(clientConfig, clock.now),
		peerRateLimiter: newRateLimiter(RateLimiterConfig{
			PerClientRate:  peerRate,
			PerClientBurst: peerBurst,
			NoGlobalLimit:  true,
			MaxBuckets:     peerMaxBuckets,
		}, clock.now),
		maxRequestSize: 1024 * 1024,
		trustedProxies: trustedProxies,
		metrics:        newSecurityMetrics(),
	}
	t.Cleanup(securityMiddleware.Close)
	return securityMiddleware, clock
}

// noContentHandler stands in for the node's handlers: a request that passes
// the middleware answers 204.
func noContentHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
}

// serveFrom sends one request for path through handler as if it came from
// remoteAddr, and returns the response.
func serveFrom(handler http.Handler, method, path, remoteAddr string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, nil)
	request.RemoteAddr = remoteAddr
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// countAdmitted sends attempts requests and returns how many passed the
// middleware. It fails the test on any answer other than 204 or 429.
func countAdmitted(t *testing.T, handler http.Handler, method, path, remoteAddr string, attempts int) int {
	t.Helper()
	admitted := 0
	for attempt := 0; attempt < attempts; attempt++ {
		switch code := serveFrom(handler, method, path, remoteAddr).Code; code {
		case http.StatusNoContent:
			admitted++
		case http.StatusTooManyRequests:
		default:
			t.Fatalf("%s %s from %s: unexpected status %d", method, path, remoteAddr, code)
		}
	}
	return admitted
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

// TestPeerEndpointsAreLimitedPerSender covers CLO-833: /v1/gossip/message and
// /v1/bootstrap used to pass no rate limit at all. One sender now gets its
// burst at one instant and its rate after that, and no more, on either path.
func TestPeerEndpointsAreLimitedPerSender(t *testing.T) {
	const (
		peerRate      = 10
		peerBurst     = 20
		windowSeconds = 3
		stepsPerSec   = 100
		sendsPerStep  = 5 // 500 requests per second, 50 times the rate
	)
	for _, path := range []string{"/v1/gossip/message", "/v1/bootstrap"} {
		t.Run(path, func(t *testing.T) {
			securityMiddleware, clock := newClockedMiddleware(t, testLimiterConfig(1, 1), peerRate, peerBurst, 0, TrustedProxies{})
			wrapped := securityMiddleware.Middleware(noContentHandler())
			const sender = "198.51.100.7:40000"

			if admitted := countAdmitted(t, wrapped, http.MethodPost, path, sender, 200); admitted != peerBurst {
				t.Fatalf("admitted %d of 200 at one instant, want exactly the burst of %d", admitted, peerBurst)
			}

			refusedBefore := counterValue(t, "http_peer_rate_limited_requests_total")
			clientRefusedBefore := counterValue(t, "http_rate_limited_requests_total")
			refused := serveFrom(wrapped, http.MethodPost, path, sender)
			if refused.Code != http.StatusTooManyRequests {
				t.Fatalf("drained sender got %d, want 429", refused.Code)
			}
			if retryAfter := refused.Header().Get("Retry-After"); retryAfter != "1" {
				t.Fatalf("Retry-After = %q, want \"1\"", retryAfter)
			}
			if added := counterValue(t, "http_peer_rate_limited_requests_total") - refusedBefore; added != 1 {
				t.Fatalf("http_peer_rate_limited_requests_total rose by %v, want 1", added)
			}
			if added := counterValue(t, "http_rate_limited_requests_total") - clientRefusedBefore; added != 0 {
				t.Fatalf("http_rate_limited_requests_total rose by %v for a peer refusal, want 0", added)
			}

			// The burst is spent. Over the following window the sender keeps
			// sending far above its rate and gets the rate.
			admittedInWindow := 0
			for step := 0; step < windowSeconds*stepsPerSec; step++ {
				clock.advance(time.Second / stepsPerSec)
				admittedInWindow += countAdmitted(t, wrapped, http.MethodPost, path, sender, sendsPerStep)
			}
			if want := peerRate * windowSeconds; admittedInWindow != want {
				t.Fatalf("admitted %d in %d seconds after the burst, want %d (rate %d/s)", admittedInWindow, windowSeconds, want, peerRate)
			}
		})
	}
}

// TestPeerEndpointsAdmitSteadyTrafficAtTheLimit is the other side of the
// limit, and the #86 regression: a sender at its configured rate is never
// refused, so replication at legitimate volume is not broken by the limiter.
func TestPeerEndpointsAdmitSteadyTrafficAtTheLimit(t *testing.T) {
	const peerRate = 1000
	securityMiddleware, clock := newClockedMiddleware(t, testLimiterConfig(1, 1), peerRate, peerRate*2, 0, TrustedProxies{})
	wrapped := securityMiddleware.Middleware(noContentHandler())

	for requestIndex := 0; requestIndex < peerRate*10; requestIndex++ {
		clock.advance(time.Second / peerRate)
		if code := serveFrom(wrapped, http.MethodPost, "/v1/gossip/message", "198.51.100.7:40000").Code; code != http.StatusNoContent {
			t.Fatalf("request %d at exactly the peer rate got %d, want 204", requestIndex, code)
		}
	}
}

// TestPeerEndpointsShareOneSenderBucket: gossip and bootstrap draw on the
// same per-sender allowance, so the two paths together admit one burst.
func TestPeerEndpointsShareOneSenderBucket(t *testing.T) {
	securityMiddleware, _ := newClockedMiddleware(t, testLimiterConfig(1, 1), 10, 10, 0, TrustedProxies{})
	wrapped := securityMiddleware.Middleware(noContentHandler())
	const sender = "198.51.100.7:40000"

	admitted := 0
	for attempt := 0; attempt < 50; attempt++ {
		admitted += countAdmitted(t, wrapped, http.MethodPost, "/v1/gossip/message", sender, 1)
		admitted += countAdmitted(t, wrapped, http.MethodPost, "/v1/bootstrap", sender, 1)
	}
	if admitted != 10 {
		t.Fatalf("gossip and bootstrap together admitted %d, want the one burst of 10", admitted)
	}
}

// TestPeerLimitSendersAreIndependent: one sender over its limit costs
// another sender nothing. The second case is the public-root layout, where
// every peer arrives through one trusted ingress and is told apart by the
// forwarded address.
func TestPeerLimitSendersAreIndependent(t *testing.T) {
	const peerBurst = 10

	t.Run("direct senders", func(t *testing.T) {
		securityMiddleware, _ := newClockedMiddleware(t, testLimiterConfig(1, 1), peerBurst, peerBurst, 0, TrustedProxies{})
		wrapped := securityMiddleware.Middleware(noContentHandler())

		countAdmitted(t, wrapped, http.MethodPost, "/v1/gossip/message", "198.51.100.7:40000", 500)
		if code := serveFrom(wrapped, http.MethodPost, "/v1/gossip/message", "198.51.100.7:40000").Code; code != http.StatusTooManyRequests {
			t.Fatalf("first sender should be throttled, got %d", code)
		}
		if admitted := countAdmitted(t, wrapped, http.MethodPost, "/v1/gossip/message", "198.51.100.8:40000", 500); admitted != peerBurst {
			t.Fatalf("second sender admitted %d while the first was throttled, want its full burst of %d", admitted, peerBurst)
		}
	})

	t.Run("senders behind one trusted ingress", func(t *testing.T) {
		trustedProxies, err := ParseTrustedProxies("true")
		if err != nil {
			t.Fatal(err)
		}
		securityMiddleware, _ := newClockedMiddleware(t, testLimiterConfig(1, 1), peerBurst, peerBurst, 0, trustedProxies)
		wrapped := securityMiddleware.Middleware(noContentHandler())
		admittedFrom := func(forwardedAddr string, attempts int) int {
			admitted := 0
			for attempt := 0; attempt < attempts; attempt++ {
				request := httptest.NewRequest(http.MethodPost, "/v1/gossip/message", nil)
				request.RemoteAddr = "172.18.0.3:41000" // the ingress container
				request.Header.Set("X-Forwarded-For", forwardedAddr)
				recorder := httptest.NewRecorder()
				wrapped.ServeHTTP(recorder, request)
				if recorder.Code == http.StatusNoContent {
					admitted++
				}
			}
			return admitted
		}

		if admitted := admittedFrom("203.0.113.10", 500); admitted != peerBurst {
			t.Fatalf("first forwarded sender admitted %d, want %d", admitted, peerBurst)
		}
		if admitted := admittedFrom("203.0.113.11", 500); admitted != peerBurst {
			t.Fatalf("second forwarded sender admitted %d while the first was throttled, want %d", admitted, peerBurst)
		}
		if count := securityMiddleware.peerRateLimiter.BucketCount(); count != 2 {
			t.Fatalf("two forwarded senders hold %d peer buckets, want 2", count)
		}
	})
}

// TestPeerAndClientLimitsShareNoState: gossip uses none of a sender's client
// allowance or of the node-wide ceiling, and client traffic refused by
// either of those limits does not stop the same address delivering gossip.
func TestPeerAndClientLimitsShareNoState(t *testing.T) {
	const (
		gossipPath = "/v1/gossip/message"
		dataPath   = "/v1/data/some-key"
		peerBurst  = 3
	)

	t.Run("a sender throttled on gossip keeps its client allowance and the node-wide ceiling", func(t *testing.T) {
		clientConfig := RateLimiterConfig{PerClientRate: 5, PerClientBurst: 5, GlobalRate: 8, GlobalBurst: 8}
		securityMiddleware, _ := newClockedMiddleware(t, clientConfig, peerBurst, peerBurst, 0, TrustedProxies{})
		wrapped := securityMiddleware.Middleware(noContentHandler())
		const firstSender, secondSender = "198.51.100.7:40000", "198.51.100.8:40000"

		if admitted := countAdmitted(t, wrapped, http.MethodPost, gossipPath, firstSender, 100); admitted != peerBurst {
			t.Fatalf("gossip admitted %d, want %d", admitted, peerBurst)
		}
		if admitted := countAdmitted(t, wrapped, http.MethodPut, dataPath, firstSender, 100); admitted != 5 {
			t.Fatalf("after being throttled on gossip the sender got %d client requests, want its full burst of 5", admitted)
		}
		// 100 gossip requests and 5 client requests so far. The ceiling of 8
		// has 3 left only if gossip took none of it.
		if admitted := countAdmitted(t, wrapped, http.MethodPut, dataPath, secondSender, 100); admitted != 3 {
			t.Fatalf("a second client got %d requests under the node-wide ceiling, want the 3 that gossip must not have used", admitted)
		}
	})

	t.Run("a client over its own limit can still deliver gossip", func(t *testing.T) {
		securityMiddleware, _ := newClockedMiddleware(t, testLimiterConfig(2, 2), peerBurst, peerBurst, 0, TrustedProxies{})
		wrapped := securityMiddleware.Middleware(noContentHandler())
		const sender = "198.51.100.7:40000"

		countAdmitted(t, wrapped, http.MethodPut, dataPath, sender, 100)
		refused := serveFrom(wrapped, http.MethodPut, dataPath, sender)
		if refused.Code != http.StatusTooManyRequests || refused.Body.String() != "Rate limit exceeded\n" {
			t.Fatalf("client request got %d %q, want 429 from the per-client limit", refused.Code, refused.Body.String())
		}
		if admitted := countAdmitted(t, wrapped, http.MethodPost, gossipPath, sender, 100); admitted != peerBurst {
			t.Fatalf("a client over its own limit delivered %d gossip requests, want its full peer burst of %d", admitted, peerBurst)
		}
	})

	t.Run("gossip is delivered while the node-wide ceiling refuses clients", func(t *testing.T) {
		clientConfig := RateLimiterConfig{PerClientRate: 100, PerClientBurst: 100, GlobalRate: 4, GlobalBurst: 4}
		securityMiddleware, _ := newClockedMiddleware(t, clientConfig, peerBurst, peerBurst, 0, TrustedProxies{})
		wrapped := securityMiddleware.Middleware(noContentHandler())
		const sender = "198.51.100.7:40000"

		// 10 requests spend the ceiling of 4 and stay inside the client's
		// own burst of 100, so the next refusal is the ceiling's.
		if admitted := countAdmitted(t, wrapped, http.MethodPut, dataPath, sender, 10); admitted != 4 {
			t.Fatalf("client got %d requests under the node-wide ceiling, want 4", admitted)
		}
		refused := serveFrom(wrapped, http.MethodPut, dataPath, sender)
		if refused.Code != http.StatusTooManyRequests || refused.Body.String() != "Node is busy\n" {
			t.Fatalf("client request got %d %q, want 429 from the node-wide ceiling", refused.Code, refused.Body.String())
		}
		if admitted := countAdmitted(t, wrapped, http.MethodPost, gossipPath, sender, 100); admitted != peerBurst {
			t.Fatalf("with the node-wide ceiling spent the sender delivered %d gossip requests, want its full peer burst of %d", admitted, peerBurst)
		}
		if code := serveFrom(wrapped, http.MethodPut, dataPath, "198.51.100.9:40000").Code; code != http.StatusTooManyRequests {
			t.Fatalf("the node-wide ceiling should still refuse clients, got %d", code)
		}
	})
}

// TestPeerSenderTableIsBounded: rotating sender addresses on a peer endpoint
// cannot grow the peer table past its cap, and creates nothing in the client
// table.
func TestPeerSenderTableIsBounded(t *testing.T) {
	const peerMaxBuckets = 1024
	securityMiddleware, _ := newClockedMiddleware(t, testLimiterConfig(10, 10), 10, 10, peerMaxBuckets, TrustedProxies{})
	wrapped := securityMiddleware.Middleware(noContentHandler())

	for senderIndex := 0; senderIndex < 20_000; senderIndex++ {
		rotatedSender := fmt.Sprintf("10.%d.%d.%d:40000", senderIndex>>16, (senderIndex>>8)&0xff, senderIndex&0xff)
		serveFrom(wrapped, http.MethodPost, "/v1/gossip/message", rotatedSender)
		if senderIndex%1024 == 0 {
			if count := securityMiddleware.peerRateLimiter.BucketCount(); count > peerMaxBuckets {
				t.Fatalf("after %d senders the peer table holds %d buckets, cap %d", senderIndex+1, count, peerMaxBuckets)
			}
		}
	}
	if count := securityMiddleware.peerRateLimiter.BucketCount(); count > peerMaxBuckets || count == 0 {
		t.Fatalf("peer table holds %d buckets after rotation, want between 1 and %d", count, peerMaxBuckets)
	}
	if count := securityMiddleware.rateLimiter.BucketCount(); count != 0 {
		t.Fatalf("peer requests created %d client buckets, want 0", count)
	}
}

// TestPeerSenderTableDefaultsToTheClientTableSize: the middleware the server
// builds caps the peer table like the client one.
func TestPeerSenderTableDefaultsToTheClientTableSize(t *testing.T) {
	securityMiddleware := newLimitedMiddleware(10, 10, 1024)
	defer securityMiddleware.Close()

	peerCapacity := securityMiddleware.peerRateLimiter.shards[0].capacity * rateLimitShardCount
	clientCapacity := securityMiddleware.rateLimiter.shards[0].capacity * rateLimitShardCount
	if peerCapacity != DefaultRateLimitBuckets || peerCapacity != clientCapacity {
		t.Fatalf("peer table capacity %d, client table capacity %d, want both %d", peerCapacity, clientCapacity, DefaultRateLimitBuckets)
	}
}

// TestPeerEndpointsSizeCheckStillApplies guards against a refactor that
// takes peer endpoints out of the other security checks. They have their own
// rate limit; the body-size check and the security headers apply to them as
// to any other path (#86).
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

// TestClientEndpointsStillRateLimited verifies the peer limit is scoped
// strictly to peer endpoints — client traffic still hits the client limiter.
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

// TestChunkedOversizedBodyIsLimitedAndCounted covers #177: a body sent
// without a Content-Length passed the middleware's size check, and
// http_oversized_requests_total never counted it. The limit now applies as
// the body is read, and a body that runs past it is counted once.
func TestChunkedOversizedBodyIsLimitedAndCounted(t *testing.T) {
	const maxRequestSize = 1024
	securityMiddleware := newLimitedMiddleware(1000, 1000, maxRequestSize)
	defer securityMiddleware.Close()

	var bytesRead int
	var readErr error
	wrapped := securityMiddleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body []byte
		body, readErr = io.ReadAll(r.Body)
		bytesRead = len(body)
		// A handler may read again after the first error.
		_, _ = r.Body.Read(make([]byte, 1))
	}))

	for _, testCase := range []struct {
		name          string
		bodyBytes     int
		wantOversized bool
	}{
		{"at the limit", maxRequestSize, false},
		{"over the limit", 4 * maxRequestSize, true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/v1/gossip/message", strings.NewReader(strings.Repeat("x", testCase.bodyBytes)))
			request.RemoteAddr = "10.0.0.1:1234"
			request.ContentLength = -1
			request.TransferEncoding = []string{"chunked"}
			var before, after dto.Metric
			if err := securityMiddleware.metrics.oversizedRequests.Write(&before); err != nil {
				t.Fatal(err)
			}
			wrapped.ServeHTTP(httptest.NewRecorder(), request)
			if err := securityMiddleware.metrics.oversizedRequests.Write(&after); err != nil {
				t.Fatal(err)
			}
			var tooLarge *http.MaxBytesError
			if gotOversized := errors.As(readErr, &tooLarge); gotOversized != testCase.wantOversized {
				t.Fatalf("read error = %v, want oversized = %t", readErr, testCase.wantOversized)
			}
			if bytesRead > maxRequestSize {
				t.Fatalf("handler read %d bytes past a %d-byte limit", bytesRead, maxRequestSize)
			}
			wantCounted := 0.0
			if testCase.wantOversized {
				wantCounted = 1
			}
			if counted := after.GetCounter().GetValue() - before.GetCounter().GetValue(); counted != wantCounted {
				t.Fatalf("http_oversized_requests_total rose by %v, want %v", counted, wantCounted)
			}
		})
	}
}
