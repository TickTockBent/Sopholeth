package storage

import (
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Tests for CLO-871: ScanPage visits at most MaxScanPageVisits index keys
// per hold of the read lock, however many expired, unswept keys lie between
// its cursor and the live keys it is asked for. Before, one call held the
// lock until it had collected its limit of live keys, so a page of one key
// behind a million expired ones was one hold over a million keys.
//
// Nothing here measures time. ScanPage reads the injected clock once at the
// start of every hold, with the read lock held, so clock reads count holds
// and the clock is a place to observe the store from inside each of them
// (the technique of lock_hold_bound_test.go). No cleanup worker runs, so
// nothing is swept unless a test sweeps it.

const (
	scanClockReader = "sopholeth/internal/storage.(*MemoryStore).scanPageHold"
	putClockReader  = "sopholeth/internal/storage.(*MemoryStore).Put"
)

func liveKey(index int) string { return fmt.Sprintf("live-%06d", index) } // sorts after every backlogKey

func numberedLiveKeys(firstIndex, count int) []string {
	keys := make([]string, count)
	for offset := range keys {
		keys[offset] = liveKey(firstIndex + offset)
	}
	return keys
}

func putLiveKeys(t *testing.T, store *MemoryStore, keys []string) {
	t.Helper()
	for _, key := range keys {
		if err := store.Put(key, nil, time.Hour); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
}

// lockHoldsFor is how many holds a walk over visitedKeys index keys takes.
func lockHoldsFor(visitedKeys int) int {
	return max(1, (visitedKeys+MaxScanPageVisits-1)/MaxScanPageVisits)
}

func requireSameKeys(t *testing.T, what string, gotKeys, wantKeys []string) {
	t.Helper()
	for index := 1; index < len(gotKeys); index++ {
		if gotKeys[index-1] >= gotKeys[index] {
			t.Fatalf("%s: key %d %q does not sort after key %d %q; keys must be strictly increasing with no duplicate",
				what, index, gotKeys[index], index-1, gotKeys[index-1])
		}
	}
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("%s: got %d keys, want %d", what, len(gotKeys), len(wantKeys))
	}
	for index := range wantKeys {
		if gotKeys[index] != wantKeys[index] {
			t.Fatalf("%s: key %d = %q, want %q", what, index, gotKeys[index], wantKeys[index])
		}
	}
}

// One hold of the read lock visits exactly MaxScanPageVisits keys of an
// expired backlog and then stops, wherever the live keys are. The backlog
// keys are numbered, so the key a hold stopped on tells how many it visited.
func TestScanPageHoldVisitsAtMostTheBound(t *testing.T) {
	const fullHolds = 5
	const backlogEntries = fullHolds*MaxScanPageVisits + MaxScanPageVisits/2
	store := newMemoryStoreWithoutWorker(0)
	clock := &countingClock{}
	clock.install(store)
	fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
	putLiveKeys(t, store, numberedLiveKeys(0, 3))
	clock.advance(2 * time.Second) // the whole backlog expires together

	walk := newScanPageWalk("", "", 1)
	for hold := 1; hold <= fullHolds; hold++ {
		store.scanPageHold(walk)
		if walk.finished || len(walk.keys) != 0 {
			t.Fatalf("hold %d finished=%v with keys %v, want the walk still inside the expired backlog", hold, walk.finished, walk.keys)
		}
		wantLastVisited := backlogKey(hold*MaxScanPageVisits - 1)
		if walk.resumeKey != wantLastVisited || walk.resumeInclusive {
			t.Fatalf("after hold %d the walk resumes from %q (inclusive=%v), want strictly after %q: each hold visits exactly %d keys",
				hold, walk.resumeKey, walk.resumeInclusive, wantLastVisited, MaxScanPageVisits)
		}
	}
	store.scanPageHold(walk)
	if !walk.finished {
		t.Fatalf("hold %d did not finish the walk; it had %d expired keys left and one live key to find", fullHolds+1, MaxScanPageVisits/2)
	}
	requireSameKeys(t, "page of one key behind the backlog", walk.keys, numberedLiveKeys(0, 1))
}

// scanLockHold is what the injected clock saw when one ScanPage hold began.
type scanLockHold struct {
	writesInsideAtStart int64 // Puts by the concurrent writer that had reached the lock
}

// A page read behind a long run of expired, unswept keys takes one lock hold
// per MaxScanPageVisits keys, returns exactly the live keys asked for, and a
// Put that is waiting when one hold ends runs before the next hold begins.
//
// The scan and one writer take turns, and both report through the clock,
// which each of them reads while holding the lock. Each scan hold, inside
// the read lock, announces itself and waits until the writer has started a
// Put. The writer starts exactly one Put per announced hold, and that Put is
// counted when it reads the clock inside the write lock. A Put started
// during a read-lock hold cannot reach the clock until that hold ends, so
// the count can only grow from one hold to the next if the lock was released
// between them. A build that keeps the lock for the whole walk makes one
// clock read and shows no boundary at all.
//
// As in TestSweepReleasesLockEveryBatchAndLetsReadersIn, one thing is left
// to scheduling: the instructions between the writer marking its Put as
// started and that Put queueing on the lock. Losing the processor there can
// only lower the count on a correct build, so the test asks for half of the
// boundaries.
func TestScanPageReleasesLockEveryVisitBoundAndLetsWritersIn(t *testing.T) {
	const wantedKeys = 10
	for _, backlogEntries := range []int{20000, 82000} {
		t.Run(fmt.Sprintf("backlog=%d", backlogEntries), func(t *testing.T) {
			store := newMemoryStoreWithoutWorker(0)
			fakeNow := time.Unix(1000000000, 0)
			var writerIsRunning atomic.Bool
			var lockHoldsStarted, writesStarted, writesInsideLock atomic.Int64
			var lockHolds []scanLockHold // appended by the scan only
			var unexpectedClockReaders atomic.Int64

			store.now = func() time.Time {
				if !writerIsRunning.Load() {
					return fakeNow // setup and final checks
				}
				switch clockReader() {
				case scanClockReader: // read lock held
					lockHoldsStarted.Add(1)
					for writesStarted.Load() == writesInsideLock.Load() {
						runtime.Gosched()
					}
					lockHolds = append(lockHolds, scanLockHold{writesInsideAtStart: writesInsideLock.Load()})
				case putClockReader: // write lock held
					writesInsideLock.Add(1)
				default:
					unexpectedClockReaders.Add(1)
				}
				return fakeNow
			}

			fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
			putLiveKeys(t, store, numberedLiveKeys(0, 3*wantedKeys))
			fakeNow = fakeNow.Add(2 * time.Second) // the whole backlog expires together

			stopWriter := make(chan struct{})
			var writerGroup sync.WaitGroup
			writerGroup.Add(1)
			writerIsRunning.Store(true)
			go func() {
				defer writerGroup.Done()
				var lockHoldsAnswered int64
				for {
					// Wait for the next scan hold to take the lock, so the
					// Put below starts while the lock is held.
					for lockHoldsStarted.Load() == lockHoldsAnswered {
						select {
						case <-stopWriter:
							return
						default:
							runtime.Gosched()
						}
					}
					lockHoldsAnswered = lockHoldsStarted.Load()
					writesStarted.Add(1)
					// Sorts ahead of the backlog, so it is behind the walk.
					if err := store.Put("a-written-during-the-scan", nil, time.Hour); err != nil {
						// Keep answering: the scan waits for this writer.
						t.Errorf("Put during the scan: %v", err)
					}
				}
			}()

			page := store.ScanPage("", "", wantedKeys)
			close(stopWriter)
			writerGroup.Wait()
			writerIsRunning.Store(false)

			if unexpected := unexpectedClockReaders.Load(); unexpected != 0 {
				t.Fatalf("%d clock reads came from neither %s nor %s; the test no longer knows who holds the lock",
					unexpected, scanClockReader, putClockReader)
			}
			// The first hold starts before any write, so the page begins in
			// the backlog; it never sees the writer's key.
			requireSameKeys(t, "page behind the expired backlog", page, numberedLiveKeys(0, wantedKeys))
			if entries := entryCount(store); entries != backlogEntries+3*wantedKeys+1 {
				t.Fatalf("store holds %d entries after the scan, want the %d expired ones still unswept", entries, backlogEntries)
			}
			wantLockHolds := lockHoldsFor(backlogEntries + wantedKeys)
			if len(lockHolds) != wantLockHolds {
				t.Fatalf("ScanPage walked %d expired keys and %d live ones in %d lock holds, want %d holds of at most %d keys",
					backlogEntries, wantedKeys, len(lockHolds), wantLockHolds, MaxScanPageVisits)
			}
			writerGotInBetweenHolds := 0
			for holdIndex := 1; holdIndex < len(lockHolds); holdIndex++ {
				if lockHolds[holdIndex].writesInsideAtStart > lockHolds[holdIndex-1].writesInsideAtStart {
					writerGotInBetweenHolds++
				}
			}
			holdBoundaries := len(lockHolds) - 1
			if wantAtLeast := holdBoundaries / 2; writerGotInBetweenHolds < wantAtLeast {
				t.Fatalf("a waiting Put ran between scan lock holds at %d of %d boundaries, want at least %d; "+
					"a scan that keeps the lock for the whole walk shows 0",
					writerGotInBetweenHolds, holdBoundaries, wantAtLeast)
			}
			t.Logf("a waiting Put ran at %d of %d boundaries between scan lock holds", writerGotInBetweenHolds, holdBoundaries)
		})
	}
}

// Walks that take several lock holds return every live key once and in
// order, with prefix, cursor and limit applied as in a single hold. Every
// third key has expired, and hold boundaries fall on live keys as well as
// expired ones, so a walk that resumed at its last key instead of after it
// would return some keys twice.
func TestScanPageOverSeveralLockHoldsReturnsEachLiveKeyOnce(t *testing.T) {
	const storedKeys = 3*MaxScanPageVisits + 7
	store := newMemoryStoreWithoutWorker(0)
	clock := &countingClock{}
	clock.install(store)

	mixedKey := func(index int) string { return fmt.Sprintf("mixed-%06d", index) }
	var liveKeys []string
	for index := 0; index < storedKeys; index++ {
		timeToLive := time.Hour
		if index%3 == 2 {
			timeToLive = time.Second
		} else {
			liveKeys = append(liveKeys, mixedKey(index))
		}
		if err := store.Put(mixedKey(index), nil, timeToLive); err != nil {
			t.Fatal(err)
		}
	}
	// Keys outside the prefix on both sides of it.
	putLiveKeys(t, store, []string{"a-before", "mixed", "mixee", "z-after"})
	clock.advance(2 * time.Second)

	keysAfter := func(cursor string) []string {
		return liveKeys[sort.SearchStrings(liveKeys, cursor+"\x00"):]
	}
	cursorOnLiveKey := mixedKey(MaxScanPageVisits - 1) // where the first hold of a whole walk stops
	cursorOnExpiredKey := mixedKey(5)
	testCases := []struct {
		name           string
		prefix, cursor string
		limit          int
		wantKeys       []string
		wantLockHolds  int
	}{
		{name: "whole prefix, no limit", prefix: "mixed-", wantKeys: liveKeys,
			wantLockHolds: lockHoldsFor(storedKeys)},
		{name: "everything, no limit", wantKeys: append(append([]string{"a-before", "mixed"}, liveKeys...), "mixee", "z-after"),
			wantLockHolds: lockHoldsFor(storedKeys + 4)},
		{name: "limit that needs more than one hold", prefix: "mixed-", limit: MaxScanPageVisits, wantKeys: liveKeys[:MaxScanPageVisits],
			wantLockHolds: 2}, // two of every three stored keys are live
		{name: "limit of exactly what is left", prefix: "mixed-", limit: len(liveKeys), wantKeys: liveKeys,
			wantLockHolds: lockHoldsFor(storedKeys - 1)}, // stops on the last live key, one short of the end
		{name: "limit one more than what is left", prefix: "mixed-", limit: len(liveKeys) + 1, wantKeys: liveKeys,
			wantLockHolds: lockHoldsFor(storedKeys)},
		{name: "cursor on a live key", prefix: "mixed-", cursor: cursorOnLiveKey, wantKeys: keysAfter(cursorOnLiveKey),
			wantLockHolds: lockHoldsFor(storedKeys - MaxScanPageVisits)},
		{name: "cursor on an expired key", cursor: cursorOnExpiredKey, limit: 2 * MaxScanPageVisits, wantKeys: keysAfter(cursorOnExpiredKey)[:2*MaxScanPageVisits],
			wantLockHolds: 3}, // two of every three stored keys are live
		{name: "cursor before the prefix", prefix: "mixed-", cursor: "a-before", limit: 3, wantKeys: liveKeys[:3],
			wantLockHolds: 1},
		{name: "cursor past the prefix", prefix: "mixed-", cursor: "mixee", wantKeys: nil,
			wantLockHolds: 1},
		{name: "prefix with no key", prefix: "nothing-", wantKeys: nil,
			wantLockHolds: 1},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			clockReadsBefore := clock.reads.Load()
			gotKeys := store.ScanPage(testCase.prefix, testCase.cursor, testCase.limit)
			lockHolds := int(clock.reads.Load() - clockReadsBefore)
			requireSameKeys(t, "ScanPage", gotKeys, testCase.wantKeys)
			if lockHolds != testCase.wantLockHolds {
				t.Fatalf("ScanPage took %d lock holds, want %d of at most %d keys each", lockHolds, testCase.wantLockHolds, MaxScanPageVisits)
			}
		})
	}
}

// The store changes between the lock holds of one walk, and the walk still
// returns keys in order, none twice, and every key that stayed live. The
// test drives the holds itself, exactly as ScanPage does, and changes the
// store between them, so each case is placed deliberately:
//
//   - the key a hold stopped on is swept before the next hold (the walk has
//     to resume after a key that is no longer in the index);
//   - that key is swept and then written again (it was returned already and
//     must not come back a second time);
//   - keys ahead of the walk are swept, expire unswept, or are written;
//   - keys behind the walk are swept or written.
func TestScanPageKeepsOrderWhenKeysComeAndGoBetweenLockHolds(t *testing.T) {
	const storedKeys = 3*MaxScanPageVisits + 100
	store := newMemoryStoreWithoutWorker(0)
	clock := &countingClock{}
	clock.install(store)
	putLiveKeys(t, store, numberedLiveKeys(0, storedKeys))

	// expireKey gives the key a lifetime that has ended; sweepKey also
	// removes it from the index, as the cleanup worker would.
	expireKey := func(key string) {
		t.Helper()
		if err := store.Put(key, nil, time.Second); err != nil {
			t.Fatal(err)
		}
		clock.advance(2 * time.Second)
	}
	sweepKey := func(key string) {
		t.Helper()
		expireKey(key)
		store.sweepExpired(0)
		if _, stillStored := store.data[key]; stillStored {
			t.Fatalf("%q is still stored after a sweep; the test meant to remove it from the index", key)
		}
	}
	wantListed := make(map[string]bool, storedKeys)
	for _, key := range numberedLiveKeys(0, storedKeys) {
		wantListed[key] = true
	}

	walk := newScanPageWalk("live-", "", 0)

	store.scanPageHold(walk)
	firstStop := liveKey(MaxScanPageVisits - 1)
	if walk.finished || walk.resumeKey != firstStop {
		t.Fatalf("first hold finished=%v and stopped on %q, want it to stop on %q", walk.finished, walk.resumeKey, firstStop)
	}
	sweepKey(firstStop) // returned by the first hold; gone before the second
	sweptAhead := liveKey(MaxScanPageVisits + 10)
	sweepKey(sweptAhead)
	wantListed[sweptAhead] = false
	writtenRightAfterStop := firstStop + "-next" // sorts between the stop key and the key after it
	writtenAhead := liveKey(MaxScanPageVisits+20) + "-new"
	writtenBehind := liveKey(5) + "-new"
	putLiveKeys(t, store, []string{writtenRightAfterStop, writtenAhead, writtenBehind})
	wantListed[writtenRightAfterStop] = true
	wantListed[writtenAhead] = true
	sweepKey(liveKey(6)) // behind the walk and returned already
	expiredAhead := liveKey(MaxScanPageVisits + 11)
	expireKey(expiredAhead) // still in the index when the second hold passes it
	wantListed[expiredAhead] = false
	if _, stillStored := store.data[expiredAhead]; !stillStored {
		t.Fatalf("%q was swept; the test meant to leave it expired in the index", expiredAhead)
	}

	store.scanPageHold(walk)
	// The second hold visited the two keys written ahead of it and found
	// one numbered key swept, so its last key is this numbered one.
	secondStop := liveKey(2*MaxScanPageVisits - 2)
	if walk.finished || walk.resumeKey != secondStop {
		t.Fatalf("second hold finished=%v and stopped on %q, want it to stop on %q", walk.finished, walk.resumeKey, secondStop)
	}
	sweepKey(secondStop)
	putLiveKeys(t, store, []string{secondStop}) // back in the index, at the resume point

	for !walk.finished {
		store.scanPageHold(walk)
	}

	var wantKeys []string
	for key, listed := range wantListed {
		if listed {
			wantKeys = append(wantKeys, key)
		}
	}
	sort.Strings(wantKeys)
	requireSameKeys(t, "walk across changing lock holds", walk.keys, wantKeys)
}

// The same guarantees with real concurrency, for the race detector: while
// keys under the same prefix are written, expired and swept as fast as one
// goroutine can, every listing has all of the keys that never change, in
// order, none twice.
func TestScanPageDuringConcurrentWritesAndSweeps(t *testing.T) {
	const stableKeys = 2*MaxScanPageVisits + 500
	const churnKeys = 1500
	const listings = 12
	store := newMemoryStoreWithoutWorker(0)
	clock := &countingClock{}
	clock.install(store)

	stableKey := func(index int) string { return fmt.Sprintf("shared-%06d", index) }
	// A churn key sorts directly after a stable key, spread over the range.
	churnKey := func(index int) string { return stableKey(index*(stableKeys/churnKeys)) + "-churn" }
	wantStable := make([]string, stableKeys)
	for index := range wantStable {
		wantStable[index] = stableKey(index)
	}
	putLiveKeys(t, store, wantStable)

	stopChurn := make(chan struct{})
	var churnRounds atomic.Int64
	var churnGroup sync.WaitGroup
	churnGroup.Add(1)
	go func() {
		defer churnGroup.Done()
		for {
			for index := 0; index < churnKeys; index++ {
				select {
				case <-stopChurn:
					return
				default:
				}
				if err := store.Put(churnKey(index), nil, time.Microsecond); err != nil {
					t.Errorf("Put of a churn key: %v", err)
					return
				}
			}
			clock.advance(time.Millisecond) // every churn key written so far has expired
			store.sweepBatch()
			churnRounds.Add(1)
		}
	}()

	for listing := 0; listing < listings; listing++ {
		roundsBefore := churnRounds.Load()
		for churnRounds.Load() == roundsBefore && !t.Failed() { // a whole churn round between listings
			runtime.Gosched()
		}
		listedKeys := store.ScanPage("shared-", "", 0)
		var listedStable []string
		for index, key := range listedKeys {
			if index > 0 && listedKeys[index-1] >= key {
				t.Fatalf("listing %d: key %q does not sort after %q", listing, key, listedKeys[index-1])
			}
			if !strings.HasSuffix(key, "-churn") {
				listedStable = append(listedStable, key)
			}
		}
		requireSameKeys(t, fmt.Sprintf("listing %d, keys that never changed", listing), listedStable, wantStable)
	}
	close(stopChurn)
	churnGroup.Wait()
}
