package node

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func mustTrust(t *testing.T, value string) TrustedProxies {
	t.Helper()
	trusted, err := ParseTrustedProxies(value)
	if err != nil {
		t.Fatalf("ParseTrustedProxies(%q): %v", value, err)
	}
	return trusted
}

func TestParseTrustedProxies(t *testing.T) {
	for _, disabled := range []string{"", "false", "FALSE", "  "} {
		if mustTrust(t, disabled).Enabled() {
			t.Errorf("%q should trust no proxy", disabled)
		}
	}

	privateRanges := mustTrust(t, "true")
	for _, inside := range []string{"127.0.0.1", "172.18.0.3", "10.1.2.3", "192.168.1.1", "::1", "fd00::5", "::ffff:172.18.0.3"} {
		if !privateRanges.contains(addr(t, inside).Unmap()) {
			t.Errorf("NODE_TRUST_PROXY=true should trust %s", inside)
		}
	}
	for _, outside := range []string{"8.8.8.8", "203.0.113.5", "2001:db8::1", "172.32.0.1"} {
		if privateRanges.contains(addr(t, outside)) {
			t.Errorf("NODE_TRUST_PROXY=true should not trust %s", outside)
		}
	}

	explicit := mustTrust(t, " 203.0.113.5 , 2001:db8::/32,::ffff:198.51.100.0/120 ")
	for _, inside := range []string{"203.0.113.5", "2001:db8:ffff::1", "198.51.100.77"} {
		if !explicit.contains(addr(t, inside)) {
			t.Errorf("explicit list should trust %s", inside)
		}
	}
	for _, outside := range []string{"203.0.113.6", "2001:db9::1", "10.0.0.1"} {
		if explicit.contains(addr(t, outside)) {
			t.Errorf("explicit list should not trust %s", outside)
		}
	}

	for _, invalid := range []string{"yes", "10.0.0.0/33", "10.0.0.1/8/2", "proxy.local", ",", "10.0.0.1, bogus"} {
		if _, err := ParseTrustedProxies(invalid); err == nil {
			t.Errorf("ParseTrustedProxies(%q) should fail", invalid)
		}
	}
}

func requestFrom(remoteAddr string, headers map[string][]string) *http.Request {
	request := httptest.NewRequest("GET", "/v1/data/key", nil)
	request.RemoteAddr = remoteAddr
	for name, values := range headers {
		for _, value := range values {
			request.Header.Add(name, value)
		}
	}
	return request
}

func TestClientAddrAttribution(t *testing.T) {
	const nginxPeer = "172.18.0.3:41000" // the root ingress container
	cases := []struct {
		name       string
		trust      string
		remoteAddr string
		headers    map[string][]string
		want       string
	}{
		{"trust off ignores headers", "", "192.0.2.1:1234",
			map[string][]string{"X-Forwarded-For": {"10.0.0.1"}, "X-Real-IP": {"10.0.0.5"}}, "192.0.2.1"},
		{"direct-to-node bypass: untrusted peer's headers ignored", "true", "198.51.100.1:1234",
			map[string][]string{"X-Forwarded-For": {"203.0.113.9"}, "X-Real-IP": {"203.0.113.9"}}, "198.51.100.1"},
		{"root ingress: single entry from CF-Connecting-IP", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"203.0.113.7"}, "X-Real-IP": {"203.0.113.7"}}, "203.0.113.7"},
		{"spoofed chain: client-written entries left of the real one are ignored", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"1.1.1.1, 6.6.6.6, 203.0.113.7"}}, "203.0.113.7"},
		{"trusted intermediate hops are skipped", "10.0.0.0/8", "10.0.0.9:80",
			map[string][]string{"X-Forwarded-For": {"6.6.6.6, 198.51.100.7, 10.0.0.5"}}, "198.51.100.7"},
		{"untrusted hop stops the walk even if a trusted one is further left", "10.0.0.0/8", "10.0.0.9:80",
			map[string][]string{"X-Forwarded-For": {"10.0.0.4, 198.51.100.7, 10.0.0.5"}}, "198.51.100.7"},
		{"all hops trusted: leftmost", "10.0.0.0/8", "10.0.0.9:80",
			map[string][]string{"X-Forwarded-For": {"10.0.0.1, 10.0.0.2"}}, "10.0.0.1"},
		{"malformed rightmost entry: attribute to the peer", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"203.0.113.7, not-an-ip"}}, "172.18.0.3"},
		{"malformed middle entry: attribute to the last trusted hop", "10.0.0.0/8", "10.0.0.9:80",
			map[string][]string{"X-Forwarded-For": {"203.0.113.7, junk, 10.0.0.3"}}, "10.0.0.3"},
		{"empty entry is malformed", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"203.0.113.7,"}}, "172.18.0.3"},
		{"repeated header lines are one list, in order", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"6.6.6.6", "203.0.113.7"}}, "203.0.113.7"},
		{"entries with ports", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"198.51.100.7:5555"}}, "198.51.100.7"},
		{"bracketed IPv6 with port", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"[2001:db8::1]:443"}}, "2001:db8::1"},
		{"IPv4-mapped entry is unmapped", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"::ffff:203.0.113.7"}}, "203.0.113.7"},
		{"X-Real-IP used without X-Forwarded-For", "true", nginxPeer,
			map[string][]string{"X-Real-IP": {"203.0.113.8"}}, "203.0.113.8"},
		{"X-Real-IP that does not parse is ignored", "true", nginxPeer,
			map[string][]string{"X-Real-IP": {"203.0.113.8; drop"}}, "172.18.0.3"},
		{"X-Forwarded-For wins over X-Real-IP", "true", nginxPeer,
			map[string][]string{"X-Forwarded-For": {"203.0.113.7"}, "X-Real-IP": {"6.6.6.6"}}, "203.0.113.7"},
		{"no headers from trusted peer: the peer", "true", nginxPeer, nil, "172.18.0.3"},
		{"IPv4-mapped peer matches IPv4 trust", "172.16.0.0/12", "[::ffff:172.18.0.3]:41000",
			map[string][]string{"X-Forwarded-For": {"203.0.113.7"}}, "203.0.113.7"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, ok := mustTrust(t, testCase.trust).clientAddr(requestFrom(testCase.remoteAddr, testCase.headers))
			if !ok || got.String() != testCase.want {
				t.Fatalf("clientAddr = %v (ok=%v), want %s", got, ok, testCase.want)
			}
		})
	}
}

func TestGetClientIPFallsBackToRemoteAddr(t *testing.T) {
	sm := newTestMiddleware()
	defer sm.Close()

	request := httptest.NewRequest("GET", "/", nil) // RemoteAddr "192.0.2.1:1234"
	if ip := sm.getClientIP(request); ip != "192.0.2.1" {
		t.Fatalf("getClientIP = %q, want 192.0.2.1", ip)
	}
	request.RemoteAddr = "pipe"
	if ip := sm.getClientIP(request); ip != "pipe" {
		t.Fatalf("getClientIP for an unparsable peer = %q, want the raw RemoteAddr", ip)
	}
}

// TestSpoofedForwardingHeadersDoNotEarnBuckets is #159 end to end: a
// client rotating forged forwarding headers stays in one bucket, whether
// it connects to the node directly or through the trusted ingress.
func TestSpoofedForwardingHeadersDoNotEarnBuckets(t *testing.T) {
	scenarios := []struct {
		name       string
		remoteAddr string
		forwarded  func(requestIndex int) string
	}{
		{"direct to node", "198.51.100.1:1234",
			func(requestIndex int) string { return fmt.Sprintf("203.0.%d.%d", requestIndex/256, requestIndex%256) }},
		{"through trusted ingress", "172.18.0.3:41000",
			func(requestIndex int) string {
				return fmt.Sprintf("203.0.%d.%d, 198.51.100.1", requestIndex/256, requestIndex%256)
			}},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			sm := NewSecurityMiddleware(SecurityConfig{
				RateLimit:      testLimiterConfig(1, 5),
				PeerRate:       1000,
				PeerBurst:      1000,
				MaxRequestSize: 1024,
				TrustedProxies: mustTrust(t, "true"),
			})
			defer sm.Close()
			wrapped := sm.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}))

			admitted := 0
			for requestIndex := 0; requestIndex < 1000; requestIndex++ {
				recorder := httptest.NewRecorder()
				wrapped.ServeHTTP(recorder, requestFrom(scenario.remoteAddr, map[string][]string{
					"X-Forwarded-For": {scenario.forwarded(requestIndex)},
					"X-Real-IP":       {scenario.forwarded(requestIndex)},
				}))
				switch recorder.Code {
				case http.StatusNoContent:
					admitted++
				case http.StatusTooManyRequests:
					if recorder.Header().Get("Retry-After") == "" {
						t.Fatal("429 without Retry-After")
					}
				default:
					t.Fatalf("unexpected status %d", recorder.Code)
				}
			}
			if admitted != 5 {
				t.Fatalf("1000 requests with rotating forged headers admitted %d times, want the one burst of 5", admitted)
			}
			if count := sm.rateLimiter.BucketCount(); count != 1 {
				t.Fatalf("forged headers created %d buckets, want 1", count)
			}
		})
	}
}

func TestMiddlewareReportsGlobalCeiling(t *testing.T) {
	sm := NewSecurityMiddleware(SecurityConfig{
		RateLimit:      RateLimiterConfig{PerClientRate: 100, PerClientBurst: 100, GlobalRate: 1, GlobalBurst: 2},
		PeerRate:       1000,
		PeerBurst:      1000,
		MaxRequestSize: 1024,
	})
	defer sm.Close()
	wrapped := sm.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	var codes []int
	var lastBody string
	for clientIndex := 1; clientIndex <= 3; clientIndex++ {
		recorder := httptest.NewRecorder()
		wrapped.ServeHTTP(recorder, requestFrom(fmt.Sprintf("192.0.2.%d:1000", clientIndex), nil))
		codes = append(codes, recorder.Code)
		lastBody = recorder.Body.String()
	}
	if codes[0] != http.StatusNoContent || codes[1] != http.StatusNoContent || codes[2] != http.StatusTooManyRequests {
		t.Fatalf("codes = %v, want two admitted then 429 from the global ceiling", codes)
	}
	if !strings.Contains(lastBody, "busy") {
		t.Fatalf("global-ceiling 429 body = %q, want it to say the node is busy", lastBody)
	}
}
