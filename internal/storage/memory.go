package storage

import (
	"container/heap"
	"errors"
	"strings"
	"sync"
	"time"
)

// ErrStoreFull is returned when a write would exceed the configured capacity.
var ErrStoreFull = errors.New("store capacity exceeded")

// ErrInvalidTTL is returned by Put for a TTL that is zero or negative.
var ErrInvalidTTL = errors.New("TTL must be positive")

const (
	// DefaultSweepInterval is the wait between background sweeper wakeups.
	// The sweeper removes only entries that are already expired, in small
	// batches, so no single wakeup holds the write lock for O(n) work.
	DefaultSweepInterval = 30 * time.Second

	// DefaultSweepBatch caps how many expired entries one sweeper wakeup
	// removes before yielding. Small batches keep each lock hold bounded
	// regardless of how many entries expired at once (#220).
	DefaultSweepBatch = 256

	// EntryOverheadBytes is the fixed charge every live entry adds to the
	// capacity count on top of its key and value bytes, so that empty values
	// and short keys cannot grow the store without limit (#217).
	//
	// It approximates what one entry costs in the store's own structures on a
	// 64-bit platform, excluding the key and value bytes themselves:
	//
	//	Entry struct                     128 bytes
	//	treapNode (40, in a 48 class)     48 bytes
	//	data map slot (16-byte string
	//	  header, 8-byte pointer, control
	//	  byte, at up to 7/8 load)        28-57 bytes
	//	expiryHeap slot (8-byte pointer,
	//	  plus append growth slack)        8-16 bytes
	//
	// That sums to roughly 212-249 bytes. TestEntryOverheadMatchesMeasuredHeap
	// measures 200-241 bytes per empty-value entry between 1,000 and 1,000,000
	// entries on go1.27 linux/amd64. 256 covers the measured worst case and
	// leaves a little for allocator size-class rounding of keys and values.
	// It is an estimate for admission, not an exact memory figure: stream
	// subscribers, connections and the Go runtime are not counted.
	EntryOverheadBytes = 256

	// MaxScanPageLimit caps the page size honored by HTTP keysHandler and
	// is the page size of the MCP list_keys walk; defined here as a
	// storage-level reference constant.
	MaxScanPageLimit = 1000

	// MaxScanPageVisits caps how many index keys ScanPage visits per hold of
	// the read lock, counting expired keys it skips as well as keys it
	// returns (CLO-871). It bounds the hold whatever the limit and whatever
	// the backlog of expired, unswept keys; the keys returned do not, because
	// mass expiry is this store's normal load and a page can sit behind any
	// number of expired keys.
	//
	// Two pages: a full page of live keys, and the limit+1 read that
	// GET /v1/keys makes, still take one hold when nothing expired is in
	// the way, as they did before, and no hold visits more than twice the
	// keys such a page always had to. A visit is one index step and one map
	// lookup. On a store of a million entries a hold of this size measured
	// about 0.3 ms, against about 0.1 ms for one sweep batch
	// (DefaultSweepBatch removals), the store's other bounded hold;
	// BenchmarkScanPageLockHoldOverExpiredBacklog measures it.
	MaxScanPageVisits = 2 * MaxScanPageLimit
)

type expiryHeap []*Entry

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].ExpiresAt.Before(h[j].ExpiresAt) }
func (h expiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}
func (h *expiryHeap) Push(x any) {
	entry := x.(*Entry)
	entry.heapIndex = len(*h)
	*h = append(*h, entry)
}
func (h *expiryHeap) Pop() any {
	old := *h
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil // Avoid memory retention
	entry.heapIndex = -1
	*h = old[:n-1]
	return entry
}

type Entry struct {
	Data      []byte        `json:"data"`
	CreatedAt time.Time     `json:"created_at"`
	TTL       time.Duration `json:"ttl"`
	ExpiresAt time.Time     `json:"expires_at"`
	revision  uint64
	// Recency list, newest write first, so a stream snapshot can take the
	// newest entries without scanning the store (#218).
	key          string
	newer, older *Entry
	heapIndex    int
}

type MemoryStore struct {
	data    map[string]*Entry
	mutex   sync.RWMutex
	cleanup chan bool
	// sweepWake asks the cleanup worker to sweep now instead of at its next
	// tick (#290). It holds at most one pending request, so any number of
	// refused writes ask for at most one further sweep. It is never closed.
	sweepWake    chan struct{}
	maxBytes     int64 // 0 = unlimited
	currentBytes int64 // sum of entryCharge over every entry in data
	now          func() time.Time
	sequence     uint64
	subscribers  map[*Subscription]struct{}
	// streamSubscriberLimit caps len(subscribers); see
	// SetStreamSubscriberLimit.
	streamSubscriberLimit int
	closed                bool
	newest                *Entry

	// keyIndex orders live keys lexicographically so paged and prefix scans
	// cost about the page size instead of a full keyspace sort per request (#220).
	keyIndex *treapNode

	// expiryHeap is a min-heap of live keys ordered by ExpiresAt so expiry sweeping
	// proceeds incrementally (#220, #162).
	expiryHeap expiryHeap
}

// entryCharge is what one entry counts against capacity: its key bytes, its
// value bytes, and the fixed EntryOverheadBytes. Every add to and subtract
// from currentBytes goes through it, so the two cannot disagree.
func entryCharge(key string, valueLength int) int64 {
	return int64(len(key)) + int64(valueLength) + EntryOverheadBytes
}

// NewMemoryStore creates a new store. maxBytes sets the capacity limit in bytes;
// 0 means unlimited. Capacity counts each entry's key bytes, value bytes, and
// EntryOverheadBytes. When the limit is reached, writes are rejected with
// ErrStoreFull.
func NewMemoryStore(maxBytes int64) *MemoryStore {
	store := newMemoryStoreWithoutWorker(maxBytes)
	go store.startCleanupWorker()
	return store
}

// newMemoryStoreWithoutWorker builds the store but does not start the cleanup
// worker, so tests can see a pending sweep request before anything takes it.
func newMemoryStoreWithoutWorker(maxBytes int64) *MemoryStore {
	return &MemoryStore{
		data:        make(map[string]*Entry),
		cleanup:     make(chan bool),
		sweepWake:   make(chan struct{}, 1),
		maxBytes:    maxBytes,
		now:         time.Now,
		subscribers: make(map[*Subscription]struct{}),

		streamSubscriberLimit: DefaultStreamSubscribers,
	}
}

// Put stores a copy of data under key for ttl, replacing any entry the key
// had. It returns ErrStoreFull when the capacity limit prevents the write and
// ErrStoreClosed after Close: a closed store has no sweeper to remove the
// entry when it expires and no subscribers to tell, so it takes no writes.
//
// A ttl of zero or less returns ErrInvalidTTL and changes nothing (#177).
// Such an entry would be expired on arrival: no read would return it, yet it
// would count against capacity until swept, be announced to stream
// subscribers, and hide a live entry it overwrote. The node clamps every TTL
// to its configured bounds before it calls Put, so this is the store's own
// floor, not a second policy.
func (m *MemoryStore) Put(key string, data []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	if m.closed {
		return ErrStoreClosed
	}

	newCharge := entryCharge(key, len(data))

	// Account for overwrites: credit back the old entry's full charge if the
	// key exists. The entry is updated in place, so nothing else stays behind.
	var oldCharge int64
	existing, exists := m.data[key]
	if exists {
		oldCharge = entryCharge(existing.key, len(existing.Data))
	}

	// Issue #162: If capacity would be exceeded, reclaim expired entries from the top
	// of the min-heap until the write fits, capped at DefaultSweepBatch to keep the
	// request path bounded (#220, #162).
	if m.maxBytes > 0 && (m.currentBytes-oldCharge+newCharge) > m.maxBytes {
		now := m.now()
		reclaimed := 0
		for len(m.expiryHeap) > 0 && reclaimed < DefaultSweepBatch && (m.currentBytes-oldCharge+newCharge) > m.maxBytes {
			top := m.expiryHeap[0]
			if now.Before(top.ExpiresAt) {
				break
			}
			poppedKey := top.key
			m.popExpiredEntryLocked()
			reclaimed++

			if poppedKey == key {
				exists = false
				existing = nil
				oldCharge = 0
			}
		}

		if (m.currentBytes - oldCharge + newCharge) > m.maxBytes {
			// #290: the write is refused either way. If the reclaim stopped
			// at its cap with more expired entries still at the head of the
			// heap, the sweeper can free them now instead of at its next
			// tick. When the head is live there is nothing to reclaim, so a
			// full store of live entries never wakes the sweeper.
			if reclaimed >= DefaultSweepBatch && len(m.expiryHeap) > 0 && !now.Before(m.expiryHeap[0].ExpiresAt) {
				m.wakeSweeper()
			}
			return ErrStoreFull
		}
	}

	stored := make([]byte, len(data))
	copy(stored, data)

	now := m.now()
	m.sequence++
	expiresAt := now.Add(ttl)

	if exists {
		// Overwrite: update entry in-place and fix heap position in O(log n)
		m.unlinkLocked(existing)
		existing.Data = stored
		existing.CreatedAt = now
		existing.TTL = ttl
		existing.ExpiresAt = expiresAt
		existing.revision = m.sequence
		m.linkNewestLocked(existing)
		heap.Fix(&m.expiryHeap, existing.heapIndex)
	} else {
		entry := &Entry{
			Data:      stored,
			CreatedAt: now,
			TTL:       ttl,
			ExpiresAt: expiresAt,
			revision:  m.sequence,
			key:       key,
		}
		m.data[key] = entry
		m.linkNewestLocked(entry)
		m.keyIndex = treapInsert(m.keyIndex, key, randomTreapPriority())
		heap.Push(&m.expiryHeap, entry)
	}

	m.currentBytes = m.currentBytes - oldCharge + newCharge
	if len(m.subscribers) > 0 {
		m.publishLocked(Event{Kind: "put", Entry: preview(key, m.data[key])})
	}
	return nil
}

func (m *MemoryStore) Get(key string) ([]byte, bool) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	entry, exists := m.data[key]
	if !exists {
		return nil, false
	}

	if !m.now().Before(entry.ExpiresAt) {
		return nil, false
	}

	result := make([]byte, len(entry.Data))
	copy(result, entry.Data)
	return result, true
}

func (m *MemoryStore) GetWithMetadata(key string) ([]byte, time.Time, time.Duration, bool) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	entry, exists := m.data[key]
	if !exists {
		return nil, time.Time{}, 0, false
	}

	if !m.now().Before(entry.ExpiresAt) {
		return nil, time.Time{}, 0, false
	}

	result := make([]byte, len(entry.Data))
	copy(result, entry.Data)
	return result, entry.CreatedAt, entry.TTL, true
}

func (m *MemoryStore) startCleanupWorker() {
	ticker := time.NewTicker(DefaultSweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.sweepBatch()
		case <-m.sweepWake:
			m.sweepBatch()
		case <-m.cleanup:
			return
		}
	}
}

// wakeSweeper asks the cleanup worker to sweep now. It never blocks: when a
// request is already pending the new one is dropped, because the pending one
// leads to a sweep that starts after this call and sees the same backlog.
func (m *MemoryStore) wakeSweeper() {
	select {
	case m.sweepWake <- struct{}{}:
	default:
	}
}

// sweepBatch releases the write lock between batches so background sweeping
// does not stall concurrent readers and writers (#220).
func (m *MemoryStore) sweepBatch() {
	for {
		m.mutex.Lock()
		if m.closed {
			m.mutex.Unlock()
			return
		}
		removed := m.sweepExpiredLocked(DefaultSweepBatch)
		m.mutex.Unlock()

		if removed < DefaultSweepBatch {
			break
		}
	}
}

// cleanupExpired removes every entry whose TTL has elapsed (full pass).
func (m *MemoryStore) cleanupExpired() {
	m.sweepBatch()
}

// sweepExpired removes up to max expired entries (or all if max <= 0). Exported for tests/benchmarks.
func (m *MemoryStore) sweepExpired(max int) int {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return m.sweepExpiredLocked(max)
}

func (m *MemoryStore) popExpiredEntryLocked() *Entry {
	if len(m.expiryHeap) == 0 {
		return nil
	}
	entry := heap.Pop(&m.expiryHeap).(*Entry)
	key := entry.key
	if _, ok := m.data[key]; ok {
		m.currentBytes -= entryCharge(entry.key, len(entry.Data))
		m.unlinkLocked(entry)
		delete(m.data, key)
		m.keyIndex = treapDelete(m.keyIndex, key)
		m.publishLocked(Event{Kind: "expire", Entry: StreamEntry{Key: key, Revision: entry.revision}})
	}
	return entry
}

func (m *MemoryStore) sweepExpiredLocked(max int) int {
	if m.closed {
		return 0
	}

	now := m.now()
	removed := 0
	for len(m.expiryHeap) > 0 {
		if max > 0 && removed >= max {
			break
		}
		top := m.expiryHeap[0]
		if now.Before(top.ExpiresAt) {
			break // Next earliest expiry is in the future
		}

		m.popExpiredEntryLocked()
		removed++
	}
	return removed
}

// Close stops the cleanup worker and ends every stream subscription. It is
// safe to call more than once. After Close, Put returns ErrStoreClosed;
// reads still answer from the entries the store held, without returning
// expired ones.
func (m *MemoryStore) Close() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if !m.closed {
		m.closed = true
		close(m.cleanup)
		for sub := range m.subscribers {
			m.dropLocked(sub)
		}
	}
}

// ScanPage returns at most limit non-expired keys in lexicographic order,
// starting strictly after cursor (or from the beginning when cursor is empty)
// and restricted to keys sharing prefix. If limit <= 0, all matching keys are
// returned (#220). A result shorter than a positive limit means the range has
// no further key.
//
// The walk visits at most MaxScanPageVisits index keys per hold of the read
// lock, then frees the lock and goes on after the last key it visited
// (CLO-871). Expired keys that are not swept yet are visited and skipped, so
// without that bound one call held the lock for a whole backlog of them.
// A call is therefore not one moment of the store, the same as a listing
// over several pages is not: a key written, overwritten or expired during
// the call may or may not be returned, and expiry is judged against the
// clock at each hold. Three things hold whatever happens between holds: the
// keys come back in strictly increasing order, no key comes back twice, and
// a key that is in range and live for the whole call is returned.
func (m *MemoryStore) ScanPage(prefix, cursor string, limit int) []string {
	walk := newScanPageWalk(prefix, cursor, limit)
	for !walk.finished {
		m.scanPageHold(walk)
	}
	return walk.keys
}

// scanPageWalk is one ScanPage call's position between holds of the read
// lock.
type scanPageWalk struct {
	prefix string
	// rangeEnd is the first key past the prefix range; empty means the
	// range runs to the end of the index.
	rangeEnd string
	limit    int
	// The next hold starts at resumeKey when resumeInclusive is set, and
	// strictly after it otherwise.
	resumeKey       string
	resumeInclusive bool
	keys            []string
	finished        bool
}

func newScanPageWalk(prefix, cursor string, limit int) *scanPageWalk {
	walk := &scanPageWalk{prefix: prefix, rangeEnd: prefixUpperBound(prefix), limit: limit}
	if cursor == "" || cursor < prefix {
		// Every key with the prefix sorts at or after the prefix itself.
		walk.resumeKey, walk.resumeInclusive = prefix, true
	} else {
		walk.resumeKey, walk.resumeInclusive = cursor, false
	}
	if limit > 0 {
		walk.keys = make([]string, 0, limit)
	}
	return walk
}

// scanPageHold advances walk under one hold of the read lock, visiting at
// most MaxScanPageVisits index keys. It leaves walk.finished set when the
// walk has its limit of keys or has reached the end of its range.
//
// The resume point is a key, not a position in the index. walkFrom seeks by
// comparing keys and does not need its start key to be present, so the next
// hold finds the right place even if the last key visited was swept in
// between, and "strictly after" keeps that key from being returned twice.
func (m *MemoryStore) scanPageHold(walk *scanPageWalk) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	now := m.now()
	visited := 0
	stoppedAtVisitBound := false
	m.keyIndex.walkFrom(walk.resumeKey, walk.resumeInclusive, func(key string) bool {
		if walk.rangeEnd != "" && key >= walk.rangeEnd {
			walk.finished = true // past the prefix range
			return false
		}
		if visited >= MaxScanPageVisits {
			stoppedAtVisitBound = true
			return false
		}
		visited++
		walk.resumeKey, walk.resumeInclusive = key, false

		if !strings.HasPrefix(key, walk.prefix) {
			return true
		}
		entry, exists := m.data[key]
		if !exists || !now.Before(entry.ExpiresAt) {
			return true
		}
		walk.keys = append(walk.keys, key)
		if walk.limit > 0 && len(walk.keys) >= walk.limit {
			walk.finished = true
			return false
		}
		return true
	})
	if !stoppedAtVisitBound {
		walk.finished = true // limit reached, range ended, or index ended
	}
}

func prefixUpperBound(prefix string) string {
	if prefix == "" {
		return ""
	}
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

func (m *MemoryStore) linkNewestLocked(entry *Entry) {
	entry.older = m.newest
	if m.newest != nil {
		m.newest.newer = entry
	}
	m.newest = entry
}

func (m *MemoryStore) unlinkLocked(entry *Entry) {
	if entry.newer != nil {
		entry.newer.older = entry.older
	} else {
		m.newest = entry.older
	}
	if entry.older != nil {
		entry.older.newer = entry.newer
	}
	entry.newer, entry.older = nil, nil
}
