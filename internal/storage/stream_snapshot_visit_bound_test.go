package storage

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Tests for CLO-873: Subscribe visits at most StreamSnapshotVisits entries
// of the recency list under the write lock, however many expired, unswept
// entries lie between the newest write and the live entries behind them.
// Before, the walk skipped expired entries without counting them, so one
// call behind a million expired entries was one hold over a million entries.
//
// Nothing here measures time. The clock is injected and no cleanup worker
// runs, so an entry is expired exactly when a test says so and nothing is
// swept unless a test sweeps it. The recency list is ordered by write, so
// the order of the Puts fixes what the walk meets, and the snapshot's
// entries and its omitted count together tell exactly how many entries the
// walk visited (the technique of scan_page_lock_hold_test.go).

func olderLiveKey(index int) string { return fmt.Sprintf("older-live-%06d", index) }
func newerLiveKey(index int) string { return fmt.Sprintf("newer-live-%06d", index) }

// oversizedKey is a key whose preview is over the budget of one stream
// event, so a snapshot visits it and leaves it out.
func oversizedKey(index int) string {
	return fmt.Sprintf("oversized-%06d-", index) + strings.Repeat("k", streamEventBytes/6)
}

func snapshotKeys(snapshot Snapshot) []string {
	keys := make([]string, len(snapshot.Entries))
	for index, entry := range snapshot.Entries {
		keys[index] = entry.Key
	}
	return keys
}

func requireSnapshotKeys(t *testing.T, snapshot Snapshot, wantKeys []string) {
	t.Helper()
	gotKeys := snapshotKeys(snapshot)
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("snapshot has %d entries, want %d", len(gotKeys), len(wantKeys))
	}
	for index := range wantKeys {
		if gotKeys[index] != wantKeys[index] {
			t.Fatalf("snapshot entry %d = %q, want %q", index, gotKeys[index], wantKeys[index])
		}
	}
}

// The store is written oldest first: olderLive live entries, then a run of
// skippedEntries that a snapshot visits and leaves out, then newerLive live
// entries. The walk starts at the newest write, so it meets them in the
// reverse order. Each case states which live entries a walk of exactly
// StreamSnapshotVisits entries reaches and what it counts as omitted; a walk
// that visited one entry more or fewer would give a different answer in the
// cases at the edge of the bound.
func TestSubscribeVisitsAtMostTheBound(t *testing.T) {
	const olderLive = 5
	testCases := []struct {
		name           string
		skippedEntries int
		oversized      bool // the skipped run is live but over the event budget, not expired
		newerLive      int
		wantOlderLive  int // how many of the older live entries the walk reaches
	}{
		{name: "expired run one short of the bound", skippedEntries: StreamSnapshotVisits - 1, wantOlderLive: 1},
		{name: "expired run exactly the bound", skippedEntries: StreamSnapshotVisits, wantOlderLive: 0},
		{name: "expired run past the bound", skippedEntries: StreamSnapshotVisits + 1000, wantOlderLive: 0},
		{name: "expired run of five bounds", skippedEntries: 5 * StreamSnapshotVisits, wantOlderLive: 0},
		{name: "live entries in front of a long expired run", skippedEntries: 5 * StreamSnapshotVisits, newerLive: 3, wantOlderLive: 0},
		{name: "live entries and an expired run that fit together", skippedEntries: StreamSnapshotVisits - 3 - 2, newerLive: 3, wantOlderLive: 2},
		{name: "oversized run one short of the bound", skippedEntries: StreamSnapshotVisits - 1, oversized: true, wantOlderLive: 1},
		{name: "oversized run exactly the bound", skippedEntries: StreamSnapshotVisits, oversized: true, wantOlderLive: 0},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			store := newMemoryStoreWithoutWorker(0)
			clock := &countingClock{}
			clock.install(store)

			if testCase.oversized {
				for index := 0; index < olderLive; index++ {
					mustPut(t, store, olderLiveKey(index), time.Hour)
				}
				for index := 0; index < testCase.skippedEntries; index++ {
					mustPut(t, store, oversizedKey(index), time.Hour)
				}
			} else {
				// The run expires and the live entries around it do not.
				for index := 0; index < olderLive; index++ {
					mustPut(t, store, olderLiveKey(index), time.Hour)
				}
				fillWithSmallEntries(t, store, 0, testCase.skippedEntries, time.Second)
				clock.advance(2 * time.Second)
			}
			for index := 0; index < testCase.newerLive; index++ {
				mustPut(t, store, newerLiveKey(index), time.Hour)
			}
			storedEntries := olderLive + testCase.skippedEntries + testCase.newerLive
			if entries := entryCount(store); entries != storedEntries {
				t.Fatalf("store holds %d entries, want %d: nothing may be swept before the snapshot", entries, storedEntries)
			}

			clockReadsBefore := clock.reads.Load()
			snapshot, subscription, err := store.Subscribe()
			if err != nil {
				t.Fatal(err)
			}
			defer subscription.Close()
			if clockReads := clock.reads.Load() - clockReadsBefore; clockReads != 1 {
				t.Fatalf("Subscribe read the clock %d times, want 1: the snapshot is one hold of the lock", clockReads)
			}

			// Newest first: the newer live entries, then as many of the
			// older ones as the visit bound still reaches.
			var wantKeys []string
			for index := testCase.newerLive - 1; index >= 0; index-- {
				wantKeys = append(wantKeys, newerLiveKey(index))
			}
			for reached := 0; reached < testCase.wantOlderLive; reached++ {
				wantKeys = append(wantKeys, olderLiveKey(olderLive-1-reached))
			}
			requireSnapshotKeys(t, snapshot, wantKeys)

			// Omitted is every stored entry that is neither returned nor
			// seen to be expired. A walk of exactly the bound sees
			// visits-minus-returned entries of the skipped run.
			visitedEntries := min(storedEntries, StreamSnapshotVisits)
			skippedSeen := visitedEntries - len(wantKeys)
			wantOmitted := storedEntries - len(wantKeys) - skippedSeen
			if testCase.oversized {
				wantOmitted = storedEntries - len(wantKeys) // oversized entries are live and always omitted
			}
			if snapshot.Omitted != wantOmitted {
				t.Fatalf("omitted = %d, want %d: the walk must visit exactly %d of the %d stored entries",
					snapshot.Omitted, wantOmitted, visitedEntries, storedEntries)
			}
		})
	}
}

func mustPut(t *testing.T, store *MemoryStore, key string, timeToLive time.Duration) {
	t.Helper()
	if err := store.Put(key, nil, timeToLive); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

// A snapshot cut short by the visit bound is still the start of a complete
// stream: every mutation after it arrives exactly once and in storage order,
// including mutations of entries the walk never reached, and nothing from
// before it arrives as an event.
func TestSubscribeBehindExpiredBacklogSeesEveryLaterEventOnce(t *testing.T) {
	const olderLive = 5
	const backlogEntries = 3 * StreamSnapshotVisits
	const newerLive = 4
	const sweptEntries = 10
	store := newMemoryStoreWithoutWorker(0)
	clock := &countingClock{}
	clock.install(store)
	for index := 0; index < olderLive; index++ {
		mustPut(t, store, olderLiveKey(index), time.Hour)
	}
	fillWithSmallEntries(t, store, 0, backlogEntries, time.Second)
	clock.advance(2 * time.Second)
	for index := 0; index < newerLive; index++ {
		mustPut(t, store, newerLiveKey(index), time.Hour)
	}

	snapshot, subscription, err := store.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Close()
	requireSnapshotKeys(t, snapshot, []string{newerLiveKey(3), newerLiveKey(2), newerLiveKey(1), newerLiveKey(0)})
	newestSnapshotRevision := snapshot.Entries[0].Revision
	if pending := len(subscription.events); pending != 0 {
		t.Fatalf("%d events queued before any write followed the snapshot, want 0", pending)
	}

	// After the snapshot: an overwrite of an entry in it, an overwrite of a
	// live entry the walk never reached, an overwrite of an expired entry
	// the walk never reached, a new key, and a sweep of the oldest expired
	// entries. Fewer events than one queue holds, so none is dropped.
	type wantedEvent struct{ kind, key string }
	wantedEvents := []wantedEvent{
		{"put", newerLiveKey(1)},
		{"put", olderLiveKey(2)},
		{"put", backlogKey(7)},
		{"put", "written-after-the-snapshot"},
	}
	for _, wanted := range wantedEvents {
		mustPut(t, store, wanted.key, time.Hour)
	}
	// The sweep removes entries in expiry order; the backlog was written
	// under one clock value, so which ten go first is the heap's choice.
	// What is fixed: ten expire events, each for a different backlog key
	// that is not the overwritten one.
	if removed := store.sweepExpired(sweptEntries); removed != sweptEntries {
		t.Fatalf("sweep removed %d entries, want %d", removed, sweptEntries)
	}
	mustPut(t, store, "written-after-the-sweep", time.Hour)

	if pending := len(subscription.events); pending != len(wantedEvents)+sweptEntries+1 {
		t.Fatalf("%d events queued, want %d: one per mutation after the snapshot", pending, len(wantedEvents)+sweptEntries+1)
	}
	lastPutRevision := newestSnapshotRevision
	for index, wanted := range wantedEvents {
		event := <-subscription.Events()
		if event.Kind != wanted.kind || event.Entry.Key != wanted.key {
			t.Fatalf("event %d is %s %q, want %s %q", index, event.Kind, event.Entry.Key, wanted.kind, wanted.key)
		}
		if event.Entry.Revision <= lastPutRevision {
			t.Fatalf("event %d has revision %d, not after %d: events follow the snapshot in storage order", index, event.Entry.Revision, lastPutRevision)
		}
		lastPutRevision = event.Entry.Revision
	}
	expiredKeys := map[string]bool{}
	for index := 0; index < sweptEntries; index++ {
		event := <-subscription.Events()
		if event.Kind != "expire" || !strings.HasPrefix(event.Entry.Key, "backlog-") || event.Entry.Key == backlogKey(7) {
			t.Fatalf("sweep event %d is %s %q, want the expiry of a backlog entry that was not overwritten", index, event.Kind, event.Entry.Key)
		}
		if expiredKeys[event.Entry.Key] {
			t.Fatalf("expiry of %q arrived twice", event.Entry.Key)
		}
		expiredKeys[event.Entry.Key] = true
	}
	finalEvent := <-subscription.Events()
	if finalEvent.Kind != "put" || finalEvent.Entry.Key != "written-after-the-sweep" || finalEvent.Entry.Revision <= lastPutRevision {
		t.Fatalf("final event is %s %q revision %d, want the put after the sweep", finalEvent.Kind, finalEvent.Entry.Key, finalEvent.Entry.Revision)
	}
	select {
	case <-subscription.Done():
		t.Fatal("subscriber was dropped")
	default:
	}
}

// The handoff of TestStreamSnapshotHandoffDuringWrites, with the snapshot
// cut short by the visit bound: writes racing Subscribe land in the snapshot
// or in the event queue, never both and never neither.
func TestSubscribeBehindExpiredBacklogHandoffDuringWrites(t *testing.T) {
	const racingWrites = 32
	for attempt := 0; attempt < 20; attempt++ {
		store := newMemoryStoreWithoutWorker(0)
		clock := &countingClock{}
		clock.install(store)
		fillWithSmallEntries(t, store, 0, StreamSnapshotVisits+100, time.Second)
		clock.advance(2 * time.Second)

		writerDone := make(chan struct{})
		go func() {
			defer close(writerDone)
			for index := 0; index < racingWrites; index++ {
				store.Put(newerLiveKey(index), nil, time.Hour)
			}
		}()
		snapshot, subscription, err := store.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		<-writerDone
		timesSeen := map[string]int{}
		for _, entry := range snapshot.Entries {
			timesSeen[entry.Key]++
		}
		for len(subscription.events) > 0 {
			event := <-subscription.Events()
			timesSeen[event.Entry.Key]++
		}
		for index := 0; index < racingWrites; index++ {
			if seen := timesSeen[newerLiveKey(index)]; seen != 1 {
				t.Fatalf("attempt %d: write %q seen %d times across snapshot and events, want exactly 1", attempt, newerLiveKey(index), seen)
			}
		}
		if len(timesSeen) != racingWrites {
			t.Fatalf("attempt %d: %d keys seen, want only the %d racing writes", attempt, len(timesSeen), racingWrites)
		}
		subscription.Close()
		store.Close()
	}
}
