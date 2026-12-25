package node

import (
	"fmt"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a manually advanced monotonic clock for the limiter.
type fakeClock struct{ nanos atomic.Int64 }

func (clock *fakeClock) now() int64                     { return clock.nanos.Load() }
func (clock *fakeClock) advance(duration time.Duration) { clock.nanos.Add(int64(duration)) }

func newClockedLimiter(t *testing.T, config RateLimiterConfig) (*RateLimiter, *fakeClock) {
	t.Helper()
	clock := &fakeClock{}
	clock.nanos.Store(int64(time.Hour)) // any non-zero start
	limiter := newRateLimiter(config, clock.now)
	t.Cleanup(limiter.Close)
	return limiter, clock
}

func addr(t testing.TB, value string) netip.Addr {
	t.Helper()
	parsed, err := netip.ParseAddr(value)
	if err != nil {
		t.Fatalf("parse %q: %v", value, err)
	}
	return parsed
}

func countAllowed(limiter *RateLimiter, clientAddr netip.Addr, attempts int) int {
	allowed := 0
	for attempt := 0; attempt < attempts; attempt++ {
		if limiter.Allow(clientAddr) == LimitAllowed {
			allowed++
		}
	}
	return allowed
}

func TestRateLimiterAdmitsBurstThenRefuses(t *testing.T) {
	limiter, _ := newClockedLimiter(t, testLimiterConfig(10, 10))
	client := addr(t, "192.0.2.1")
	if allowed := countAllowed(limiter, client, 50); allowed != 10 {
		t.Fatalf("admitted %d of 50 at one instant, want exactly the burst of 10", allowed)
	}
	if result := limiter.Allow(client); result != LimitClient {
		t.Fatalf("drained client got %v, want LimitClient", result)
	}
}

func TestRateLimiterRefillsAtConfiguredRate(t *testing.T) {
	limiter, clock := newClockedLimiter(t, testLimiterConfig(10, 10))
	client := addr(t, "192.0.2.1")
	countAllowed(limiter, client, 10)

	clock.advance(99 * time.Millisecond)
	if limiter.Allow(client) == LimitAllowed {
		t.Fatal("admitted before one emission interval (100ms) elapsed")
	}
	clock.advance(time.Millisecond)
	if limiter.Allow(client) != LimitAllowed {
		t.Fatal("refused after one emission interval elapsed")
	}
}

// TestRateLimiterSteadyRateIsNotTruncated is the refill-truncation defect
// from the 2026-12-10 review: the old limiter added int(elapsed*rate)
// tokens and reset its clock, losing the fraction each time, so a drained
// client sending every 9ms at R=100 got about 56/s instead of 100/s.
func TestRateLimiterSteadyRateIsNotTruncated(t *testing.T) {
	limiter, clock := newClockedLimiter(t, testLimiterConfig(100, 200))
	client := addr(t, "192.0.2.1")
	countAllowed(limiter, client, 200) // drain the burst

	admitted := 0
	const spacing = 9 * time.Millisecond
	const window = 10 * time.Second
	for elapsed := time.Duration(0); elapsed < window; elapsed += spacing {
		clock.advance(spacing)
		if limiter.Allow(client) == LimitAllowed {
			admitted++
		}
	}
	// 10s at 100/s is 1000 requests; allow one either side for the
	// boundary of the window.
	if admitted < 999 || admitted > 1001 {
		t.Fatalf("admitted %d requests in %v at 100/s, want about 1000", admitted, window)
	}
}

func TestRateLimiterClientsAreIndependent(t *testing.T) {
	limiter, _ := newClockedLimiter(t, testLimiterConfig(10, 1))
	limiter.Allow(addr(t, "192.0.2.1"))
	if limiter.Allow(addr(t, "192.0.2.1")) != LimitClient {
		t.Fatal("second request from the same address should be refused (burst=1)")
	}
	if limiter.Allow(addr(t, "192.0.2.2")) != LimitAllowed {
		t.Fatal("a different IPv4 address should have its own bucket")
	}
}

// TestRateLimiterAggregatesIPv6Slash64 covers #221: rotating source
// addresses inside one /64 must not earn fresh buckets.
func TestRateLimiterAggregatesIPv6Slash64(t *testing.T) {
	limiter, _ := newClockedLimiter(t, testLimiterConfig(10, 10))

	admitted := 0
	for hostIndex := 0; hostIndex < 5000; hostIndex++ {
		rotated := addr(t, fmt.Sprintf("2001:db8:1:2:%x:%x::1", hostIndex>>8, hostIndex&0xff))
		if limiter.Allow(rotated) == LimitAllowed {
			admitted++
		}
	}
	if admitted != 10 {
		t.Fatalf("5000 addresses in one /64 were admitted %d times, want the single burst of 10", admitted)
	}
	if count := limiter.BucketCount(); count != 1 {
		t.Fatalf("one /64 occupies %d buckets, want 1", count)
	}

	if limiter.Allow(addr(t, "2001:db8:1:3::1")) != LimitAllowed {
		t.Fatal("a different /64 should have its own bucket")
	}
	// Zones do not create separate buckets either.
	if limiter.Allow(addr(t, "2001:db8:1:2::99%eth0")) != LimitClient {
		t.Fatal("a zoned address in the drained /64 should share its bucket")
	}
}

func TestRateLimiterTreatsIPv4MappedAsIPv4(t *testing.T) {
	limiter, _ := newClockedLimiter(t, testLimiterConfig(10, 1))
	if limiter.Allow(addr(t, "::ffff:192.0.2.7")) != LimitAllowed {
		t.Fatal("first request should be admitted")
	}
	if limiter.Allow(addr(t, "192.0.2.7")) != LimitClient {
		t.Fatal("IPv4 and its IPv4-mapped IPv6 form must share one bucket")
	}
	// And a mapped address is not lumped into a /64 with its neighbours.
	if limiter.Allow(addr(t, "::ffff:192.0.2.8")) != LimitAllowed {
		t.Fatal("a neighbouring IPv4-mapped address should have its own bucket")
	}
}

// TestRateLimiterBucketTableIsBounded covers #221's unbounded map: address
// rotation must not grow the table past its capacity.
func TestRateLimiterBucketTableIsBounded(t *testing.T) {
	config := testLimiterConfig(10, 10)
	config.MaxBuckets = 1024
	limiter, _ := newClockedLimiter(t, config)

	for clientIndex := 0; clientIndex < 100_000; clientIndex++ {
		rotated := netip.AddrFrom4([4]byte{10, byte(clientIndex >> 16), byte(clientIndex >> 8), byte(clientIndex)})
		limiter.Allow(rotated)
		if clientIndex%4096 == 0 {
			if count := limiter.BucketCount(); count > config.MaxBuckets {
				t.Fatalf("after %d addresses the table holds %d buckets, cap %d", clientIndex+1, count, config.MaxBuckets)
			}
		}
	}
	if count := limiter.BucketCount(); count > config.MaxBuckets {
		t.Fatalf("table holds %d buckets after rotation, cap %d", count, config.MaxBuckets)
	}
}

// TestRateLimiterRotationDoesNotResetActiveClient checks that eviction is
// least-recently-used: a client that keeps sending is not pushed out (and
// so handed a fresh burst) by someone rotating through addresses.
func TestRateLimiterRotationDoesNotResetActiveClient(t *testing.T) {
	config := testLimiterConfig(10, 10)
	config.MaxBuckets = 4096
	limiter, _ := newClockedLimiter(t, config)

	active := addr(t, "198.51.100.1")
	countAllowed(limiter, active, 10)
	for clientIndex := 0; clientIndex < 100_000; clientIndex++ {
		limiter.Allow(netip.AddrFrom4([4]byte{10, byte(clientIndex >> 16), byte(clientIndex >> 8), byte(clientIndex)}))
		if clientIndex%100 == 0 && limiter.Allow(active) == LimitAllowed {
			t.Fatalf("drained active client was admitted after %d rotated addresses (clock frozen)", clientIndex)
		}
	}
}

// TestRateLimiterGlobalCeiling covers #221's global ceiling: many distinct
// clients together cannot exceed the node-wide rate.
func TestRateLimiterGlobalCeiling(t *testing.T) {
	limiter, clock := newClockedLimiter(t, RateLimiterConfig{PerClientRate: 100, PerClientBurst: 100, GlobalRate: 20, GlobalBurst: 20})

	results := map[LimitResult]int{}
	for clientIndex := 0; clientIndex < 100; clientIndex++ {
		results[limiter.Allow(netip.AddrFrom4([4]byte{10, 0, 0, byte(clientIndex)}))]++
	}
	if results[LimitAllowed] != 20 || results[LimitGlobal] != 80 {
		t.Fatalf("100 fresh clients at one instant: %v, want 20 allowed and 80 refused by the global ceiling", results)
	}

	clock.advance(time.Second / 20)
	if limiter.Allow(addr(t, "10.0.1.1")) != LimitAllowed {
		t.Fatal("global ceiling should refill at its rate")
	}
}

// TestRateLimiterWithoutGlobalLimit: a limiter built with NoGlobalLimit
// limits each client and nothing else, and needs no global rate.
func TestRateLimiterWithoutGlobalLimit(t *testing.T) {
	limiter, _ := newClockedLimiter(t, RateLimiterConfig{PerClientRate: 2, PerClientBurst: 2, NoGlobalLimit: true})
	for clientIndex := 0; clientIndex < 1000; clientIndex++ {
		client := netip.AddrFrom4([4]byte{10, 0, byte(clientIndex >> 8), byte(clientIndex)})
		if allowed := countAllowed(limiter, client, 10); allowed != 2 {
			t.Fatalf("client %d admitted %d of 10, want its burst of 2", clientIndex, allowed)
		}
		if result := limiter.Allow(client); result != LimitClient {
			t.Fatalf("drained client %d got %v, want LimitClient", clientIndex, result)
		}
	}
}

// TestRateLimiterClientOverLimitDoesNotDrainGlobal: a client refused by its
// own limit must not use up the shared ceiling, or one client could lock
// everyone out.
func TestRateLimiterClientOverLimitDoesNotDrainGlobal(t *testing.T) {
	limiter, _ := newClockedLimiter(t, RateLimiterConfig{PerClientRate: 1, PerClientBurst: 1, GlobalRate: 5, GlobalBurst: 5})

	noisy := addr(t, "203.0.113.9")
	if allowed := countAllowed(limiter, noisy, 1000); allowed != 1 {
		t.Fatalf("noisy client admitted %d times, want 1", allowed)
	}
	for clientIndex := 1; clientIndex <= 4; clientIndex++ {
		if result := limiter.Allow(netip.AddrFrom4([4]byte{198, 51, 100, byte(clientIndex)})); result != LimitAllowed {
			t.Fatalf("client %d got %v; the noisy client's refused requests drained the global ceiling", clientIndex, result)
		}
	}
}

func TestRateLimiterSweepDropsOnlyRefilledBuckets(t *testing.T) {
	limiter, clock := newClockedLimiter(t, testLimiterConfig(10, 10))
	for clientIndex := 0; clientIndex < 50; clientIndex++ {
		limiter.Allow(netip.AddrFrom4([4]byte{10, 0, 0, byte(clientIndex)}))
	}
	drained := addr(t, "192.0.2.50")
	countAllowed(limiter, drained, 10)

	// One request costs 100ms; after 200ms the light clients are full
	// again and the drained client (1s of debt) is not.
	clock.advance(200 * time.Millisecond)
	limiter.sweep()
	if count := limiter.BucketCount(); count != 1 {
		t.Fatalf("after sweep %d buckets remain, want only the drained client's", count)
	}
	// 200ms refilled two tokens; a reset bucket would admit ten.
	if allowed := countAllowed(limiter, drained, 10); allowed != 2 {
		t.Fatalf("drained client admitted %d after sweep, want the 2 it refilled (sweep must not reset it)", allowed)
	}
}

// TestRateLimiterConcurrentExactness runs many goroutines against one
// client and against the global ceiling (with -race in CI) and checks that
// no admission is lost or doubled.
func TestRateLimiterConcurrentExactness(t *testing.T) {
	const workers = 64
	const attemptsPerWorker = 1000

	t.Run("one client", func(t *testing.T) {
		limiter, _ := newClockedLimiter(t, testLimiterConfig(1000, 500))
		client := addr(t, "192.0.2.1")
		var admitted atomic.Int64
		var waitGroup sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			waitGroup.Add(1)
			go func() {
				defer waitGroup.Done()
				admitted.Add(int64(countAllowed(limiter, client, attemptsPerWorker)))
			}()
		}
		waitGroup.Wait()
		if admitted.Load() != 500 {
			t.Fatalf("admitted %d concurrent requests, want exactly the burst of 500", admitted.Load())
		}
	})

	t.Run("global ceiling", func(t *testing.T) {
		limiter, _ := newClockedLimiter(t, RateLimiterConfig{PerClientRate: 1_000_000, PerClientBurst: 1_000_000, GlobalRate: 1000, GlobalBurst: 1000})
		var admitted atomic.Int64
		var waitGroup sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			waitGroup.Add(1)
			go func(worker int) {
				defer waitGroup.Done()
				admitted.Add(int64(countAllowed(limiter, netip.AddrFrom4([4]byte{10, 1, 0, byte(worker)}), attemptsPerWorker)))
			}(worker)
		}
		waitGroup.Wait()
		if admitted.Load() != 1000 {
			t.Fatalf("admitted %d concurrent requests, want exactly the global burst of 1000", admitted.Load())
		}
	})
}

func TestNewRateLimiterRejectsNonPositiveRates(t *testing.T) {
	for _, config := range []RateLimiterConfig{
		{PerClientRate: 0, PerClientBurst: 1, GlobalRate: 1, GlobalBurst: 1},
		{PerClientRate: 1, PerClientBurst: 1, GlobalRate: -1, GlobalBurst: 1},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("NewRateLimiter(%+v) did not panic", config)
				}
			}()
			NewRateLimiter(config).Close()
		}()
	}
}

// BenchmarkRateLimiterParallel measures throughput with many clients in
// parallel. Before #221 every request took one limiter-wide write lock.
func BenchmarkRateLimiterParallel(b *testing.B) {
	limiter := NewRateLimiter(RateLimiterConfig{PerClientRate: 1_000_000, PerClientBurst: 1_000_000, GlobalRate: 1_000_000_000, GlobalBurst: 1_000_000_000})
	defer limiter.Close()
	var nextWorker atomic.Uint32
	b.RunParallel(func(pb *testing.PB) {
		worker := nextWorker.Add(1)
		clientIndex := uint32(0)
		for pb.Next() {
			clientIndex++
			limiter.Allow(netip.AddrFrom4([4]byte{10, byte(worker), byte(clientIndex >> 8 & 0x3), byte(clientIndex)}))
		}
	})
}
