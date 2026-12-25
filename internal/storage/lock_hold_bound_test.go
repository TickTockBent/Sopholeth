package storage

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Tests for #280: a sweep and a reclaim on a full store each do at most
// DefaultSweepBatch removals per hold of the store lock, however many entries
// have expired. Two earlier versions held the lock for the whole backlog and
// passed every test, because no test looked at what one lock hold did.
//
// Nothing here measures time. The store reads its injected clock once at the
// start of every sweep batch and once in a Put's reclaim, both with the write
// lock held, so the clock is a place to observe the store from inside each
// lock hold. Every bound is stated in DefaultSweepBatch and holds for any
// backlog size.

// sweepLockHold is what the injected clock saw when one sweep batch began.
// The batch holds the write lock at that point.
type sweepLockHold struct {
	entriesAtStart     int   // entries in the store, expired and live
	readsInsideAtStart int64 // Gets by the concurrent reader that had reached the lock
}

// clockReader returns the name of the store method that is reading the
// injected clock, so one clock can do different things for the sweeper and
// for a reader. Call it from the clock function itself.
func clockReader() string {
	var programCounters [1]uintptr
	// Skip runtime.Callers, clockReader and the clock function.
	if runtime.Callers(3, programCounters[:]) == 0 {
		return ""
	}
	frame, _ := runtime.CallersFrames(programCounters[:]).Next()
	return frame.Function
}

const (
	sweepClockReader = "sopholeth/internal/storage.(*MemoryStore).sweepExpiredLocked"
	getClockReader   = "sopholeth/internal/storage.(*MemoryStore).Get"
)

// A backlog of entries that expire together is swept in separate lock holds
// of at most DefaultSweepBatch removals, and a Get that is waiting when one
// hold ends runs before the next hold begins.
//
// The sweeper and one reader take turns, and both report through the clock,
// which each of them reads while holding the lock. Each sweep batch, inside
// its hold of the write lock, announces itself and waits until the reader has
// started a Get. The reader starts exactly one Get per announced batch, and
// that Get is counted when it reads the clock inside the read lock. A Get
// started during a write-lock hold cannot reach the clock until that hold
// ends, so the count can only grow from one batch to the next if the lock was
// released between them. A build that keeps the lock across batches shows no
// growth at all; this build shows it at every batch boundary.
//
// One thing is left to scheduling: the few instructions between the reader
// marking its Get as started and that Get queueing on the lock. If the
// reader's thread loses the processor exactly there for longer than a whole
// batch takes, the sweeper goes on without it. That can only lower the count
// on a correct build, never raise it on a wrong one, so the test asks for
// half of the boundaries rather than all of them.
func TestSweepReleasesLockEveryBatchAndLetsReadersIn(t *testing.T) {
	for _, fullBatches := range []int{20, 80} {
		// Not a multiple of the batch, so the last batch is a short one.
		backlogEntries := fullBatches*DefaultSweepBatch + DefaultSweepBatch/2
		t.Run(fmt.Sprintf("backlog=%d", backlogEntries), func(t *testing.T) {
			store := newMemoryStoreWithoutWorker(0)
			fakeNow := time.Unix(1000000000, 0)
			var readerIsRunning atomic.Bool
			var lockHoldsStarted, readsStarted, readsInsideLock atomic.Int64
			var lockHolds []sweepLockHold // appended by the sweeper only
			var unexpectedClockReaders atomic.Int64

			store.now = func() time.Time {
				if !readerIsRunning.Load() {
					return fakeNow // setup and final checks
				}
				switch clockReader() {
				case sweepClockReader: // write lock held
					lockHoldsStarted.Add(1)
					for readsStarted.Load() == readsInsideLock.Load() {
						runtime.Gosched()
					}
					lockHolds = append(lockHolds, sweepLockHold{
						entriesAtStart:     len(store.data),
						readsInsideAtStart: readsInsideLock.Load(),
					})
				case getClockReader: // read lock held
					readsInsideLock.Add(1)
				default:
					unexpectedClockReaders.Add(1)
				}
				return fakeNow
			}

			fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
			if err := store.Put("live", []byte("still here"), time.Hour); err != nil {
				t.Fatal(err)
			}
			fakeNow = fakeNow.Add(2 * time.Second) // the whole backlog expires together

			stopReader := make(chan struct{})
			var readerGroup sync.WaitGroup
			readerGroup.Add(1)
			readerIsRunning.Store(true)
			go func() {
				defer readerGroup.Done()
				var lockHoldsAnswered int64
				for {
					// Wait for the next sweep batch to take the lock, so
					// the Get below starts while the lock is held.
					for lockHoldsStarted.Load() == lockHoldsAnswered {
						select {
						case <-stopReader:
							return
						default:
							runtime.Gosched()
						}
					}
					lockHoldsAnswered = lockHoldsStarted.Load()
					readsStarted.Add(1)
					if value, found := store.Get("live"); !found || string(value) != "still here" {
						// Keep answering: the sweeper waits for this reader.
						t.Errorf("Get of the live entry during the sweep = %q, found %v", value, found)
					}
				}
			}()

			// One wakeup of the cleanup worker is one call to sweepBatch.
			store.sweepBatch()
			close(stopReader)
			readerGroup.Wait()
			readerIsRunning.Store(false)

			if unexpected := unexpectedClockReaders.Load(); unexpected != 0 {
				t.Fatalf("%d clock reads came from neither %s nor %s; the test no longer knows who holds the lock",
					unexpected, sweepClockReader, getClockReader)
			}
			wantLockHolds := backlogEntries/DefaultSweepBatch + 1
			if len(lockHolds) != wantLockHolds {
				t.Fatalf("sweeper removed %d expired entries in %d lock holds, want %d holds of at most %d entries",
					backlogEntries, len(lockHolds), wantLockHolds, DefaultSweepBatch)
			}
			readerGotInBetweenHolds := 0
			for holdIndex, hold := range lockHolds {
				entriesAfterHold := 1 // only the live entry is left after the last hold
				if holdIndex+1 < len(lockHolds) {
					nextHold := lockHolds[holdIndex+1]
					entriesAfterHold = nextHold.entriesAtStart
					if nextHold.readsInsideAtStart > hold.readsInsideAtStart {
						readerGotInBetweenHolds++
					}
				}
				if removed := hold.entriesAtStart - entriesAfterHold; removed > DefaultSweepBatch {
					t.Fatalf("lock hold %d of %d removed %d entries, want at most %d",
						holdIndex+1, len(lockHolds), removed, DefaultSweepBatch)
				}
			}
			holdBoundaries := len(lockHolds) - 1
			if wantAtLeast := holdBoundaries / 2; readerGotInBetweenHolds < wantAtLeast {
				t.Fatalf("a waiting Get ran between sweep lock holds at %d of %d boundaries, want at least %d; "+
					"a sweep that keeps the lock across batches shows 0",
					readerGotInBetweenHolds, holdBoundaries, wantAtLeast)
			}
			t.Logf("a waiting Get ran at %d of %d boundaries between sweep lock holds", readerGotInBetweenHolds, holdBoundaries)
		})
	}
}

// A Put to a store that is full of expired, unswept entries removes only as
// many as it needs, never more than DefaultSweepBatch, whatever the backlog.
// A Put is one lock hold, so the entries it removes are the work every other
// reader and writer waits for. No worker runs, so every removal counted here
// was done by the Put itself.
func TestPutOnFullStoreReclaimsOnlyWhatItNeedsUpToOneBatch(t *testing.T) {
	testCases := []struct {
		name               string
		entriesWorthNeeded int // the new value takes the room of this many small entries
		wantRemoved        int
		wantStoreFull      bool
	}{
		{name: "small value", entriesWorthNeeded: 1, wantRemoved: 1},
		{name: "value needing a part of one batch", entriesWorthNeeded: 100, wantRemoved: 100},
		{name: "value needing exactly one batch", entriesWorthNeeded: DefaultSweepBatch, wantRemoved: DefaultSweepBatch},
		{name: "value needing one entry more than a batch", entriesWorthNeeded: DefaultSweepBatch + 1, wantRemoved: DefaultSweepBatch, wantStoreFull: true},
		{name: "value needing the whole backlog", entriesWorthNeeded: -1, wantRemoved: DefaultSweepBatch, wantStoreFull: true},
	}
	for _, backlogBatches := range []int{4, 64} {
		backlogEntries := backlogBatches * DefaultSweepBatch
		for _, testCase := range testCases {
			t.Run(fmt.Sprintf("backlog=%d/%s", backlogEntries, testCase.name), func(t *testing.T) {
				store := newMemoryStoreWithoutWorker(int64(backlogEntries) * smallEntryCharge())
				clock := &countingClock{}
				clock.install(store)
				fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
				clock.advance(2 * time.Second)

				entriesWorthNeeded := testCase.entriesWorthNeeded
				if entriesWorthNeeded < 0 {
					entriesWorthNeeded = backlogEntries
				}
				// The value is sized so the new entry's whole charge equals
				// the charge of entriesWorthNeeded small entries.
				const newKey = "new"
				newValue := make([]byte, int64(entriesWorthNeeded)*smallEntryCharge()-entryCharge(newKey, 0))

				clockReadsBeforePut := clock.reads.Load()
				err := store.Put(newKey, newValue, time.Hour)
				if testCase.wantStoreFull && !errors.Is(err, ErrStoreFull) {
					t.Fatalf("Put needing %d entries' room returned %v, want ErrStoreFull", entriesWorthNeeded, err)
				}
				if !testCase.wantStoreFull && err != nil {
					t.Fatalf("Put needing %d entries' room: %v", entriesWorthNeeded, err)
				}

				entriesStoredByPut := 1
				if testCase.wantStoreFull {
					entriesStoredByPut = 0
				}
				removed := backlogEntries + entriesStoredByPut - entryCount(store)
				if removed != testCase.wantRemoved {
					t.Fatalf("Put needing %d entries' room removed %d of %d expired entries, want %d (the cap is %d)",
						entriesWorthNeeded, removed, backlogEntries, testCase.wantRemoved, DefaultSweepBatch)
				}
				// One clock read for the reclaim and, when the write is
				// stored, one for its timestamps: the Put was a single pass,
				// not a loop of reclaims.
				if clockReads := clock.reads.Load() - clockReadsBeforePut; clockReads != int64(1+entriesStoredByPut) {
					t.Fatalf("Put read the clock %d times, want %d", clockReads, 1+entriesStoredByPut)
				}
				if _, found := store.Get(newKey); found == testCase.wantStoreFull {
					t.Fatalf("new key found = %v after a Put that returned %v", found, err)
				}
			})
		}
	}
}

// Small writes to a store full of expired entries each pay for one removal,
// so other readers and writers get the lock after every one of them: the
// backlog shrinks by exactly one entry per write, and a read between two
// writes still sees the rest of it waiting.
func TestSmallWritesOnFullStoreEachPayForOneRemoval(t *testing.T) {
	const backlogEntries = 8 * DefaultSweepBatch
	const smallWrites = 2 * DefaultSweepBatch
	store := newMemoryStoreWithoutWorker(backlogEntries * smallEntryCharge())
	clock := &countingClock{}
	clock.install(store)
	fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
	clock.advance(2 * time.Second)

	for write := 0; write < smallWrites; write++ {
		// Same key length as the backlog keys, so one removal makes room.
		if err := store.Put(backlogKey(backlogEntries+write), nil, time.Hour); err != nil {
			t.Fatalf("small Put %d on a store full of expired entries: %v", write, err)
		}
		if _, found := store.Get(backlogKey(backlogEntries + write)); !found {
			t.Fatalf("small Put %d is not readable", write)
		}
		if entries := entryCount(store); entries != backlogEntries {
			t.Fatalf("store holds %d entries after %d small writes, want %d: each write removes one expired entry and adds one",
				entries, write+1, backlogEntries)
		}
	}
	if pending := len(store.sweepWake); pending != 0 {
		t.Fatalf("%d pending sweeper wakes after writes that all fitted, want 0", pending)
	}
}
