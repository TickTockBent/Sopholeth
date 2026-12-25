package storage

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Tests for #290: a write that a full store refuses after its own bounded
// reclaim asks the sweeper to run now, but only when expired entries remain.

const sweepWakeTestDeadline = 10 * time.Second // well under DefaultSweepInterval

// countingClock is a fake clock that can be read from the cleanup worker and
// counts how often it was read. The store reads it once per refused Put and
// once per sweep batch, so the count tells how many batches a sweep took.
type countingClock struct {
	nanoseconds atomic.Int64
	reads       atomic.Int64
}

func (clock *countingClock) install(store *MemoryStore) {
	clock.nanoseconds.Store(time.Unix(1000000000, 0).UnixNano())
	store.now = func() time.Time {
		clock.reads.Add(1)
		return time.Unix(0, clock.nanoseconds.Load())
	}
}

func (clock *countingClock) advance(duration time.Duration) {
	clock.nanoseconds.Add(int64(duration))
}

func backlogKey(index int) string { return fmt.Sprintf("backlog-%06d", index) }

// fillWithSmallEntries puts entryCount empty-value entries, each charged
// smallEntryCharge, under keys numbered from firstIndex.
func fillWithSmallEntries(t *testing.T, store *MemoryStore, firstIndex, entryCount int, timeToLive time.Duration) {
	t.Helper()
	for index := firstIndex; index < firstIndex+entryCount; index++ {
		if err := store.Put(backlogKey(index), nil, timeToLive); err != nil {
			t.Fatalf("filling the store, entry %d: %v", index, err)
		}
	}
}

func smallEntryCharge() int64 { return entryCharge(backlogKey(0), 0) }

// entryCount is the number of entries the store holds, expired ones that have
// not been swept yet included.
func entryCount(store *MemoryStore) int {
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	return len(store.data)
}

func waitForEntryCount(t *testing.T, store *MemoryStore, wantCount int) {
	t.Helper()
	deadline := time.Now().Add(sweepWakeTestDeadline)
	for entryCount(store) != wantCount {
		if time.Now().After(deadline) {
			t.Fatalf("store still holds %d entries after %v, want %d; the sweeper was not woken",
				entryCount(store), sweepWakeTestDeadline, wantCount)
		}
		time.Sleep(time.Millisecond)
	}
}

// runWorker starts the cleanup worker of a store built without one and
// returns a channel that is closed when the worker goroutine has returned.
func runWorker(store *MemoryStore) <-chan struct{} {
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		store.startCleanupWorker()
	}()
	return workerDone
}

func waitForWorkerExit(t *testing.T, workerDone <-chan struct{}) {
	t.Helper()
	select {
	case <-workerDone:
	case <-time.After(sweepWakeTestDeadline):
		t.Fatal("cleanup worker goroutine did not exit after Close")
	}
}

// The issue's case, scaled down: the store is full of expired small entries,
// a large write is refused because its own reclaim is capped, and the retry
// succeeds once the woken sweeper has caught up. Nothing advances real time
// toward the 30s tick; the test fails at its 10s deadline without the wake.
func TestLargeWriteSucceedsAfterWokenSweep(t *testing.T) {
	const backlogEntries = 5000
	store := NewMemoryStore(backlogEntries * smallEntryCharge())
	defer store.Close()
	clock := &countingClock{}
	clock.install(store)

	fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
	clock.advance(2 * time.Second)

	largeValue := make([]byte, 1000*smallEntryCharge()) // needs about 1000 entries' space
	readsBeforeRefusal := clock.reads.Load()
	if err := store.Put("large", largeValue, time.Minute); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("large Put against a backlog of expired entries returned %v, want ErrStoreFull", err)
	}

	// No further write happens here, so only the sweeper can empty the store.
	waitForEntryCount(t, store, 0)

	// The refused Put read the clock once. The sweeper reads it once per
	// batch, and each batch is one lock hold of at most DefaultSweepBatch
	// removals, so the backlog must have taken this many separate holds.
	remainingAfterInlineReclaim := backlogEntries - DefaultSweepBatch
	wantSweepBatches := int64(remainingAfterInlineReclaim/DefaultSweepBatch + 1)
	if sweepBatches := clock.reads.Load() - readsBeforeRefusal - 1; sweepBatches < wantSweepBatches {
		t.Fatalf("woken sweep removed %d entries in %d lock holds, want at least %d holds of at most %d entries",
			remainingAfterInlineReclaim, sweepBatches, wantSweepBatches, DefaultSweepBatch)
	}

	if err := store.Put("large", largeValue, time.Minute); err != nil {
		t.Fatalf("retried large Put after the woken sweep: %v", err)
	}
	if counted, recomputed := countedBytes(store), entryCharge("large", len(largeValue)); counted != recomputed {
		t.Fatalf("counted %d bytes after the retry, want %d", counted, recomputed)
	}
}

func TestRefusedWriteWakesSweeperOnlyWhenExpiredEntriesRemain(t *testing.T) {
	const storeEntries = 2000
	oversizedValue := make([]byte, 2*storeEntries*smallEntryCharge()) // can never fit

	testCases := []struct {
		name           string
		expiredEntries int // the rest of the store is live
		refusedWrites  int
		wantPending    int
	}{
		{name: "every entry live", expiredEntries: 0, refusedWrites: 1000, wantPending: 0},
		{name: "fewer expired than the reclaim cap", expiredEntries: DefaultSweepBatch - 1, refusedWrites: 1000, wantPending: 0},
		{name: "exactly the reclaim cap expired", expiredEntries: DefaultSweepBatch, refusedWrites: 1000, wantPending: 0},
		{name: "one more expired than the reclaim cap", expiredEntries: DefaultSweepBatch + 1, refusedWrites: 1, wantPending: 1},
		{name: "every entry expired", expiredEntries: storeEntries, refusedWrites: 1, wantPending: 1},
		{name: "every entry expired, all reclaimed inline", expiredEntries: storeEntries, refusedWrites: 1000, wantPending: 1},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			// No worker runs, so a pending wake stays visible in the channel.
			store := newMemoryStoreWithoutWorker(storeEntries * smallEntryCharge())
			clock := &countingClock{}
			clock.install(store)

			fillWithSmallEntries(t, store, 0, testCase.expiredEntries, time.Second)
			fillWithSmallEntries(t, store, testCase.expiredEntries, storeEntries-testCase.expiredEntries, time.Hour)
			clock.advance(2 * time.Second)

			for attempt := 0; attempt < testCase.refusedWrites; attempt++ {
				if err := store.Put("oversized", oversizedValue, time.Minute); !errors.Is(err, ErrStoreFull) {
					t.Fatalf("oversized Put %d returned %v, want ErrStoreFull", attempt, err)
				}
			}
			if pending := len(store.sweepWake); pending != testCase.wantPending {
				t.Fatalf("%d pending sweeper wakes after %d refused writes with %d of %d entries expired, want %d",
					pending, testCase.refusedWrites, testCase.expiredEntries, storeEntries, testCase.wantPending)
			}
			if liveEntries := storeEntries - testCase.expiredEntries; entryCount(store) < liveEntries {
				t.Fatalf("store holds %d entries, fewer than its %d live ones", entryCount(store), liveEntries)
			}
		})
	}
}

// A full store of live entries under sustained write pressure, with the real
// worker running: the worker never sweeps. Every clock read is one refused
// Put; a sweep would add reads of its own.
func TestLiveFullStoreUnderWritePressureNeverRunsSweeper(t *testing.T) {
	const storeEntries = 500
	const writers = 8
	const writesPerWriter = 500
	store := NewMemoryStore(storeEntries * smallEntryCharge())
	defer store.Close()
	clock := &countingClock{}
	clock.install(store)
	fillWithSmallEntries(t, store, 0, storeEntries, time.Hour)
	clock.advance(time.Minute)
	readsBeforePressure := clock.reads.Load()

	var writerGroup sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		writerGroup.Add(1)
		go func() {
			defer writerGroup.Done()
			for attempt := 0; attempt < writesPerWriter; attempt++ {
				if err := store.Put(fmt.Sprintf("refused-%d-%d", writer, attempt), nil, time.Minute); !errors.Is(err, ErrStoreFull) {
					t.Errorf("Put to a full live store returned %v, want ErrStoreFull", err)
					return
				}
			}
		}()
	}
	writerGroup.Wait()

	if pending := len(store.sweepWake); pending != 0 {
		t.Fatalf("%d pending sweeper wakes on a store with nothing expired, want 0", pending)
	}
	// Each refused Put read the clock exactly once. A sweep reads it too, so
	// any sweep that ran during the pressure shows up as extra reads.
	if clockReads := clock.reads.Load() - readsBeforePressure; clockReads != writers*writesPerWriter {
		t.Fatalf("clock read %d times for %d refused writes; the sweeper ran with nothing to reclaim",
			clockReads, writers*writesPerWriter)
	}
	if entryCount(store) != storeEntries {
		t.Fatalf("store holds %d entries, want the %d live ones", entryCount(store), storeEntries)
	}
}

// Many writers refused at once ask for one sweep between them: the channel
// holds a single pending wake, and the worker then clears the whole backlog
// in one pass of bounded batches.
func TestConcurrentRefusedWritesCoalesceIntoOneSweep(t *testing.T) {
	const backlogEntries = 20000
	const writers = 32
	store := newMemoryStoreWithoutWorker(backlogEntries * smallEntryCharge())
	clock := &countingClock{}
	clock.install(store)
	fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
	clock.advance(2 * time.Second)

	oversizedValue := make([]byte, 2*backlogEntries*smallEntryCharge()) // can never fit
	var writerGroup sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		writerGroup.Add(1)
		go func() {
			defer writerGroup.Done()
			if err := store.Put(fmt.Sprintf("oversized-%d", writer), oversizedValue, time.Minute); !errors.Is(err, ErrStoreFull) {
				t.Errorf("oversized Put returned %v, want ErrStoreFull", err)
			}
		}()
	}
	writerGroup.Wait()

	remainingEntries := backlogEntries - writers*DefaultSweepBatch
	if entryCount(store) != remainingEntries {
		t.Fatalf("store holds %d entries after %d capped reclaims, want %d", entryCount(store), writers, remainingEntries)
	}
	if pending := len(store.sweepWake); pending != 1 {
		t.Fatalf("%d pending sweeper wakes after %d concurrent refused writes, want 1", pending, writers)
	}

	readsBeforeSweep := clock.reads.Load()
	workerDone := runWorker(store)
	waitForEntryCount(t, store, 0)
	store.Close()
	waitForWorkerExit(t, workerDone)

	// One pass: full batches, then the short batch that ends it.
	wantSweepBatches := int64(remainingEntries/DefaultSweepBatch + 1)
	if sweepBatches := clock.reads.Load() - readsBeforeSweep; sweepBatches != wantSweepBatches {
		t.Fatalf("worker took %d sweep batches for %d refused writes, want the %d of a single pass",
			sweepBatches, writers, wantSweepBatches)
	}
}

// Readers and writers get the lock between the batches of a woken sweep: Get
// and Put complete while expired entries are still waiting to be swept. How
// many complete depends on scheduling, so the test only requires that the
// ones attempted during the sweep succeed.
func TestReadsAndWritesProceedDuringWokenSweep(t *testing.T) {
	const backlogEntries = 30000
	// Room for the backlog plus the live entry and the mid-sweep writes.
	store := NewMemoryStore((backlogEntries + 1000) * smallEntryCharge())
	defer store.Close()
	clock := &countingClock{}
	clock.install(store)

	fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
	clock.advance(2 * time.Second)
	if err := store.Put("live", []byte("still here"), time.Hour); err != nil {
		t.Fatal(err)
	}

	oversizedValue := make([]byte, 2*backlogEntries*smallEntryCharge())
	if err := store.Put("oversized", oversizedValue, time.Minute); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("oversized Put returned %v, want ErrStoreFull", err)
	}

	operationsDuringSweep := 0
	deadline := time.Now().Add(sweepWakeTestDeadline)
	for entryCount(store) > 1+operationsDuringSweep {
		if time.Now().After(deadline) {
			t.Fatalf("store still holds %d entries; the sweeper was not woken", entryCount(store))
		}
		if _, found := store.Get("live"); !found {
			t.Fatal("live entry unreadable during the sweep")
		}
		if operationsDuringSweep < 900 {
			if err := store.Put(fmt.Sprintf("during-sweep-%d", operationsDuringSweep), nil, time.Hour); err != nil {
				t.Fatalf("small Put during the sweep: %v", err)
			}
			operationsDuringSweep++
		}
	}
	if operationsDuringSweep == 0 {
		t.Skip("the sweep finished before the first read; nothing was observed during it")
	}
	if _, found := store.Get("live"); !found {
		t.Fatal("the sweep removed a live entry")
	}
	t.Logf("%d reads and writes completed while the woken sweep was running", operationsDuringSweep)
}

func TestCloseAfterWakeStopsWorkerAndLaterWakesAreHarmless(t *testing.T) {
	const backlogEntries = 3000
	store := newMemoryStoreWithoutWorker(backlogEntries * smallEntryCharge())
	clock := &countingClock{}
	clock.install(store)
	fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
	clock.advance(2 * time.Second)
	oversizedValue := make([]byte, 2*backlogEntries*smallEntryCharge())

	// A wake is still pending when the store closes. The worker then sees
	// both the wake and the close; whichever it takes first, it must exit
	// without sweeping a closed store.
	if err := store.Put("oversized", oversizedValue, time.Minute); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("oversized Put returned %v, want ErrStoreFull", err)
	}
	if pending := len(store.sweepWake); pending != 1 {
		t.Fatalf("%d pending sweeper wakes before Close, want 1", pending)
	}
	store.Close()
	workerDone := runWorker(store)
	waitForWorkerExit(t, workerDone)
	store.Close() // a second Close stays safe
	if entryCount(store) != backlogEntries-DefaultSweepBatch {
		t.Fatalf("store holds %d entries after Close, want %d; the worker swept a closed store",
			entryCount(store), backlogEntries-DefaultSweepBatch)
	}

	// Refused writes after Close still try to wake a worker that is gone.
	// They must not panic or block, and nothing sweeps on their behalf.
	entriesAfterClose := entryCount(store)
	for attempt := 0; attempt < 3; attempt++ {
		if entryCount(store) <= DefaultSweepBatch {
			t.Fatalf("only %d entries left; the test needs a backlog past the reclaim cap", entryCount(store))
		}
		if err := store.Put("oversized", oversizedValue, time.Minute); !errors.Is(err, ErrStoreFull) {
			t.Fatalf("oversized Put after Close returned %v, want ErrStoreFull", err)
		}
	}
	if pending := len(store.sweepWake); pending > 1 {
		t.Fatalf("%d pending sweeper wakes after Close, want at most 1", pending)
	}
	if swept := entriesAfterClose - entryCount(store); swept > 3*DefaultSweepBatch {
		t.Fatalf("%d entries removed after Close, more than the three writes' own reclaims", swept)
	}
}

// Close racing refused writes that are waking the sweeper, with the real
// worker mid-sweep. Run under -race; the worker must exit every time.
func TestCloseDuringWokenSweepUnderConcurrentRefusedWrites(t *testing.T) {
	const backlogEntries = 10000
	const writers = 8
	for round := 0; round < 8; round++ {
		store := newMemoryStoreWithoutWorker(backlogEntries * smallEntryCharge())
		clock := &countingClock{}
		clock.install(store)
		fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
		clock.advance(2 * time.Second)
		oversizedValue := make([]byte, 2*backlogEntries*smallEntryCharge())
		workerDone := runWorker(store)

		var writerGroup sync.WaitGroup
		for writer := 0; writer < writers; writer++ {
			writerGroup.Add(1)
			go func() {
				defer writerGroup.Done()
				for attempt := 0; attempt < 4; attempt++ {
					if err := store.Put("oversized", oversizedValue, time.Minute); !errors.Is(err, ErrStoreFull) {
						t.Errorf("oversized Put returned %v, want ErrStoreFull", err)
					}
				}
			}()
		}
		store.Close()
		store.Close()
		writerGroup.Wait()
		waitForWorkerExit(t, workerDone)
	}
}
