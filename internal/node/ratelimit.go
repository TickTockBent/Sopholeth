package node

import (
	"container/list"
	"hash/maphash"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

// Rate limiting uses the generic cell rate algorithm (GCRA), an exact token
// bucket stored as one number: the theoretical arrival time (TAT) at which
// the bucket would be full again. Each admitted request moves TAT forward by
// one emission interval (1s / rate). A request is admitted while TAT stays
// within burst intervals of now. Nothing is rounded per request, so a client
// sending steadily at the configured rate gets exactly that rate.

const (
	// DefaultRateLimitBuckets bounds the per-client bucket table. Each entry
	// costs roughly 150 bytes, so the table stays under about 10 MiB.
	DefaultRateLimitBuckets = 65536

	rateLimitShardCount   = 64
	rateLimitSweepEvery   = time.Minute
	gcraNanosPerSecond    = int64(time.Second)
	minimumEmissionNanos  = int64(1)
	unknownClientShardKey = 0
)

// gcra holds the fixed parameters of one rate.
type gcra struct {
	emissionNanos int64 // time one request "costs"
	burstNanos    int64 // how far ahead of now TAT may run
}

func newGCRA(ratePerSecond, burst int) gcra {
	emissionNanos := gcraNanosPerSecond / int64(ratePerSecond)
	if emissionNanos < minimumEmissionNanos {
		emissionNanos = minimumEmissionNanos
	}
	return gcra{emissionNanos: emissionNanos, burstNanos: emissionNanos * int64(burst)}
}

// next returns the TAT after admitting one request at nowNanos, and whether
// the request is admitted. A denied request leaves the state unchanged.
func (parameters gcra) next(tatNanos, nowNanos int64) (int64, bool) {
	startNanos := tatNanos
	if startNanos < nowNanos {
		startNanos = nowNanos
	}
	newTATNanos := startNanos + parameters.emissionNanos
	if newTATNanos-nowNanos > parameters.burstNanos {
		return tatNanos, false
	}
	return newTATNanos, true
}

// RateLimiter limits requests per client (see rateLimitKey) and in total.
//
// The per-client table is split into shards, each with its own lock, so no
// lock is shared by all requests. Each shard holds at most a fixed number of
// buckets and evicts the least recently used when full. An evicted client
// returns to a full bucket, which costs it nothing it was owed: eviction can
// only loosen a limit, never deny a request. The global ceiling bounds what
// any number of fresh buckets can admit together, and it is a single atomic
// value, not a lock.
//
// A limiter built with NoGlobalLimit has no ceiling: it only limits each
// client. The peer endpoints use one, kept apart from the client limiter.
type RateLimiter struct {
	perClient     gcra
	global        gcra
	noGlobalLimit bool

	globalTATNanos atomic.Int64

	shards    [rateLimitShardCount]rateLimitShard
	hashSeed  maphash.Seed
	nowNanos  func() int64
	stopSweep chan struct{}
	closeOnce sync.Once
}

type rateLimitShard struct {
	mutex    sync.Mutex
	entries  map[netip.Prefix]*list.Element
	lru      list.List // front = most recently used; values are *clientBucket
	capacity int
}

type clientBucket struct {
	key      netip.Prefix
	tatNanos int64
}

// RateLimiterConfig configures a RateLimiter. Rates and bursts must be
// positive, except that GlobalRate and GlobalBurst are ignored when
// NoGlobalLimit is set.
type RateLimiterConfig struct {
	PerClientRate  int // requests per second per client
	PerClientBurst int
	GlobalRate     int // requests per second across all clients
	GlobalBurst    int
	NoGlobalLimit  bool // limit each client only; Allow never returns LimitGlobal
	MaxBuckets     int  // 0 means DefaultRateLimitBuckets
}

func NewRateLimiter(config RateLimiterConfig) *RateLimiter {
	epoch := time.Now()
	return newRateLimiter(config, func() int64 { return int64(time.Since(epoch)) })
}

// newRateLimiter takes the clock (monotonic nanoseconds) so tests can
// control time.
func newRateLimiter(config RateLimiterConfig, nowNanos func() int64) *RateLimiter {
	if config.PerClientRate <= 0 || config.PerClientBurst <= 0 {
		panic("node: rate limiter rates and bursts must be positive")
	}
	if !config.NoGlobalLimit && (config.GlobalRate <= 0 || config.GlobalBurst <= 0) {
		panic("node: rate limiter rates and bursts must be positive")
	}
	maxBuckets := config.MaxBuckets
	if maxBuckets <= 0 {
		maxBuckets = DefaultRateLimitBuckets
	}
	shardCapacity := (maxBuckets + rateLimitShardCount - 1) / rateLimitShardCount

	limiter := &RateLimiter{
		perClient:     newGCRA(config.PerClientRate, config.PerClientBurst),
		noGlobalLimit: config.NoGlobalLimit,
		hashSeed:      maphash.MakeSeed(),
		nowNanos:      nowNanos,
		stopSweep:     make(chan struct{}),
	}
	if !config.NoGlobalLimit {
		limiter.global = newGCRA(config.GlobalRate, config.GlobalBurst)
	}
	for shardIndex := range limiter.shards {
		limiter.shards[shardIndex].entries = make(map[netip.Prefix]*list.Element)
		limiter.shards[shardIndex].capacity = shardCapacity
	}

	go limiter.sweepLoop()
	return limiter
}

// LimitResult says whether a request was admitted and, if not, which
// limit refused it.
type LimitResult int

const (
	LimitAllowed LimitResult = iota
	LimitClient
	LimitGlobal
)

// Allow reports whether a request from clientAddr may proceed. The client's
// own limit is checked first, so a client that is over its limit does not
// use up the global ceiling.
func (limiter *RateLimiter) Allow(clientAddr netip.Addr) LimitResult {
	nowNanos := limiter.nowNanos()
	if !limiter.allowClient(rateLimitKey(clientAddr), nowNanos) {
		return LimitClient
	}
	if !limiter.noGlobalLimit && !limiter.allowGlobal(nowNanos) {
		return LimitGlobal
	}
	return LimitAllowed
}

func (limiter *RateLimiter) shardFor(key netip.Prefix) *rateLimitShard {
	var shardIndex uint64 = unknownClientShardKey
	if key.IsValid() {
		shardIndex = maphash.Comparable(limiter.hashSeed, key) % rateLimitShardCount
	}
	return &limiter.shards[shardIndex]
}

func (limiter *RateLimiter) allowClient(key netip.Prefix, nowNanos int64) bool {
	shard := limiter.shardFor(key)
	shard.mutex.Lock()
	defer shard.mutex.Unlock()

	element, exists := shard.entries[key]
	if !exists {
		if shard.lru.Len() >= shard.capacity {
			oldest := shard.lru.Back()
			delete(shard.entries, oldest.Value.(*clientBucket).key)
			shard.lru.Remove(oldest)
		}
		element = shard.lru.PushFront(&clientBucket{key: key, tatNanos: nowNanos})
		shard.entries[key] = element
	} else {
		shard.lru.MoveToFront(element)
	}

	bucket := element.Value.(*clientBucket)
	newTATNanos, allowed := limiter.perClient.next(bucket.tatNanos, nowNanos)
	bucket.tatNanos = newTATNanos
	return allowed
}

func (limiter *RateLimiter) allowGlobal(nowNanos int64) bool {
	for {
		currentTATNanos := limiter.globalTATNanos.Load()
		newTATNanos, allowed := limiter.global.next(currentTATNanos, nowNanos)
		if !allowed {
			return false
		}
		if limiter.globalTATNanos.CompareAndSwap(currentTATNanos, newTATNanos) {
			return true
		}
	}
}

// BucketCount returns the number of per-client buckets currently held.
func (limiter *RateLimiter) BucketCount() int {
	total := 0
	for shardIndex := range limiter.shards {
		shard := &limiter.shards[shardIndex]
		shard.mutex.Lock()
		total += shard.lru.Len()
		shard.mutex.Unlock()
	}
	return total
}

// sweep drops buckets that have refilled completely. A full bucket admits
// exactly what a new one would, so dropping it changes no decision; it only
// returns memory sooner than eviction would.
func (limiter *RateLimiter) sweep() {
	nowNanos := limiter.nowNanos()
	for shardIndex := range limiter.shards {
		shard := &limiter.shards[shardIndex]
		shard.mutex.Lock()
		for element := shard.lru.Back(); element != nil; {
			previous := element.Prev()
			bucket := element.Value.(*clientBucket)
			if bucket.tatNanos <= nowNanos {
				delete(shard.entries, bucket.key)
				shard.lru.Remove(element)
			}
			element = previous
		}
		shard.mutex.Unlock()
	}
}

func (limiter *RateLimiter) sweepLoop() {
	ticker := time.NewTicker(rateLimitSweepEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			limiter.sweep()
		case <-limiter.stopSweep:
			return
		}
	}
}

func (limiter *RateLimiter) Close() {
	limiter.closeOnce.Do(func() { close(limiter.stopSweep) })
}
