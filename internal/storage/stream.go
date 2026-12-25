package storage

import (
	"errors"
	"fmt"
	"time"
)

// Streaming is a bounded observation of the current store, with no replay log.
const (
	StreamPreviewBytes = 4096
	// DefaultStreamSubscribers is how many subscriptions a store allows at
	// once unless SetStreamSubscriberLimit says otherwise
	// (NODE_STREAM_SUBSCRIBERS, #218). It was 8, fixed.
	//
	// Every subscriber adds to two costs, both measured on go1.27
	// linux/amd64 (a 4-core Xeon E-2224 that was busy with other work, so
	// read the times as upper estimates):
	//
	// Write path. Each accepted write and each swept expiry sends one event
	// to every subscriber under the store's write lock. With subscribers
	// parked in a receive, as idle viewers are, BenchmarkStreamFanOut
	// measured about 1.4 us per event at 8 subscribers, 6.5 us at 32, 11 us
	// at 64, 75 us at 256 and 410 us at 1024; a Put of a 4 KiB value with
	// no subscriber took about 15 us on the same machine. A sweep batch
	// sends DefaultSweepBatch expiries in one hold, so that hold is up to
	// about 1.7 ms at 32 and 2.9 ms at 64, against 0.1 ms with nobody
	// subscribed.
	//
	// Memory. An idle stream holds about 46 KiB (its 64-event queue is 9.5
	// KiB; the rest is the connection and two goroutines): 1.5 MiB at 32.
	// The cost that matters is a new stream whose client does not read: the
	// handler holds the encoded snapshot, up to 3.8 MiB, until its
	// five-second write deadline. All slots stalled at once is 121 MiB at
	// 32 and 242 MiB at 64, and building each snapshot allocates 16-32 MiB
	// of short-lived garbage on top.
	//
	// 32 keeps the stalled-snapshot worst case and a 64 MiB store well
	// inside the public roots' 384 MiB GOMEMLIMIT and 512 MiB container,
	// and keeps the fan-out under half the cost of the write it rides on.
	// 64 fits the write path nearly as well but leaves the memory case with
	// little room there; a node with more memory can raise the setting.
	DefaultStreamSubscribers = 32
	StreamQueueSize          = 64
	StreamSnapshotBytes      = 4 << 20
	StreamSnapshotEntries    = 4096
	streamEventBytes         = 16 << 10

	// StreamSnapshotVisits caps how many stored entries one Subscribe call
	// visits under the write lock, counting the expired and oversized
	// entries it skips as well as the ones it returns (CLO-873). The
	// entries returned do not bound the hold: mass expiry is this store's
	// normal load, and the newest live entries can sit behind any number of
	// expired ones the sweeper has not reached yet.
	//
	// Twice the entry limit, like MaxScanPageVisits: a full snapshot of
	// live entries takes the visits it always did, and no call visits more
	// than twice that. A skipped entry costs a pointer step and a time
	// comparison, so the extra visits are small next to the previews a full
	// snapshot copies.
	StreamSnapshotVisits = 2 * StreamSnapshotEntries
)

var (
	ErrStreamLimit = errors.New("stream connection limit reached")
	ErrStoreClosed = errors.New("store is closed")
)

// StreamEntry owns a preview copy, never the stored payload. Treat previews
// received from a subscription as immutable: subscribers share these copies.
type StreamEntry struct {
	Key        string    `json:"key"`
	Payload    []byte    `json:"payload"`
	Truncated  bool      `json:"truncated"`
	Size       int       `json:"size"`
	TTLSeconds float64   `json:"ttl_seconds"`
	WrittenAt  time.Time `json:"written_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Revision   uint64    `json:"revision,string"`
}

// Snapshot holds the newest live entries that fit the stream bounds, among
// the StreamSnapshotVisits most recently written entries the store holds.
//
// Omitted counts the stored entries that are neither in Entries nor seen to
// be expired by the walk, so a growing store degrades the view instead of
// refusing it (#218). It is an upper bound on the live entries left out,
// not an exact count: the walk stops at the first bound it reaches, and
// every entry it did not visit is counted whether or not it has expired.
// Behind a run of expired, unswept entries longer than the visit bound the
// snapshot can therefore be short or empty while Omitted counts entries that
// are live and entries that are not (CLO-873).
type Snapshot struct {
	Now     time.Time     `json:"now"`
	Entries []StreamEntry `json:"entries"`
	Omitted int           `json:"omitted"`
}

type Event struct {
	Kind  string
	Entry StreamEntry
}

type Subscription struct {
	store  *MemoryStore
	events chan Event
	done   chan struct{}
}

func (s *Subscription) Events() <-chan Event  { return s.events }
func (s *Subscription) Done() <-chan struct{} { return s.done }
func (s *Subscription) Close() {
	s.store.mutex.Lock()
	defer s.store.mutex.Unlock()
	if _, ok := s.store.subscribers[s]; ok {
		s.store.dropLocked(s)
	}
}

// SetStreamSubscriberLimit sets how many subscriptions the store allows at
// once. It must be positive. Subscriptions already open stay open when the
// limit is lowered below their number; new ones are refused until enough
// have closed.
func (m *MemoryStore) SetStreamSubscriberLimit(limit int) error {
	if limit <= 0 {
		return fmt.Errorf("stream subscriber limit must be positive, got %d", limit)
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.streamSubscriberLimit = limit
	return nil
}

// StreamSubscriberLimit is how many subscriptions the store allows at once.
func (m *MemoryStore) StreamSubscriberLimit() int {
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	return m.streamSubscriberLimit
}

// Subscribe captures the snapshot and registers for subsequent mutations in
// one critical section, so the subscriber receives every event published
// after its snapshot exactly once. Encoding and network I/O happen after the
// lock is released.
//
// The snapshot walks the recency list from the newest write and visits at
// most StreamSnapshotVisits entries, so the hold is bounded whatever the
// store size and whatever the backlog of expired, unswept entries
// (CLO-873). Everything the walk did not reach is counted as omitted; an
// entry too large for one event is always omitted. Subscribe never fails
// because of store contents.
//
// One bounded hold was chosen over registering first and walking in several
// holds: the recency list is relinked by every overwrite and sweep, so a
// walk that released the lock would need a resume position that survives
// both, and a buffer of the events published meanwhile to reconcile with the
// entries it had already copied. A snapshot is already a bounded,
// approximate view that the next connection replaces, and the sweeper
// shortens an expired backlog every DefaultSweepInterval.
func (m *MemoryStore) Subscribe() (Snapshot, *Subscription, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.closed {
		return Snapshot{}, nil, ErrStoreClosed
	}
	if len(m.subscribers) >= m.streamSubscriberLimit {
		return Snapshot{}, nil, ErrStreamLimit
	}
	snapshot := Snapshot{Now: m.now(), Entries: make([]StreamEntry, 0)}
	visited, expiredSeen, budget := 0, 0, 0
	for entry := m.newest; entry != nil && len(snapshot.Entries) < StreamSnapshotEntries && visited < StreamSnapshotVisits; entry = entry.older {
		visited++
		if !snapshot.Now.Before(entry.ExpiresAt) {
			expiredSeen++
			continue
		}
		size := previewCost(entry.key, len(entry.Data))
		if size > streamEventBytes {
			continue
		}
		if budget+size > StreamSnapshotBytes {
			break
		}
		budget += size
		snapshot.Entries = append(snapshot.Entries, preview(entry.key, entry))
	}
	snapshot.Omitted = len(m.data) - expiredSeen - len(snapshot.Entries)
	sub := &Subscription{store: m, events: make(chan Event, StreamQueueSize), done: make(chan struct{})}
	m.subscribers[sub] = struct{}{}
	return snapshot, sub, nil
}

// Conservative JSON size estimate: keys can expand sixfold when escaped.
func previewCost(key string, size int) int {
	if size > StreamPreviewBytes {
		size = StreamPreviewBytes
	}
	return len(key)*6 + (size+2)/3*4 + 512
}

func preview(key string, entry *Entry) StreamEntry {
	n := len(entry.Data)
	if n > StreamPreviewBytes {
		n = StreamPreviewBytes
	}
	data := make([]byte, n)
	copy(data, entry.Data[:n])
	return StreamEntry{Key: key, Payload: data, Truncated: n < len(entry.Data), Size: len(entry.Data),
		TTLSeconds: entry.TTL.Seconds(), WrittenAt: entry.CreatedAt, ExpiresAt: entry.ExpiresAt, Revision: entry.revision}
}

func (m *MemoryStore) publishLocked(event Event) {
	// An event too large to send is skipped for everyone; it must not
	// disconnect viewers (#218).
	if previewCost(event.Entry.Key, len(event.Entry.Payload)) > streamEventBytes {
		return
	}
	for sub := range m.subscribers {
		select {
		case sub.events <- event:
		default:
			m.dropLocked(sub)
		}
	}
}

func (m *MemoryStore) dropLocked(sub *Subscription) {
	delete(m.subscribers, sub)
	close(sub.done)
}
