package storage

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Capacity accounting tests for #217 and #162: the cap counts key bytes,
// value bytes and EntryOverheadBytes for every entry the store holds, and
// gives all of it back on overwrite and expiry.

// recomputedCharge sums the capacity charge from the entries the store holds.
// It spells the formula out instead of calling entryCharge so that a change
// to entryCharge shows up as a mismatch.
func recomputedCharge(store *MemoryStore) (int64, int) {
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	var total int64
	for key, entry := range store.data {
		total += int64(len(key)) + int64(len(entry.Data)) + EntryOverheadBytes
	}
	return total, len(store.data)
}

func countedBytes(store *MemoryStore) int64 {
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	return store.currentBytes
}

func TestCapacityCountsKeyOnlyEntries(t *testing.T) {
	const entriesThatFit = 3
	const keyLength = 5 // "key-0"
	store := newTestStore(entriesThatFit * (keyLength + EntryOverheadBytes))
	defer store.Close()

	for index := 0; index < entriesThatFit; index++ {
		if err := store.Put(fmt.Sprintf("key-%d", index), nil, time.Minute); err != nil {
			t.Fatalf("empty-value Put %d within capacity: %v", index, err)
		}
	}
	if err := store.Put("key-3", nil, time.Minute); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("empty-value Put past capacity returned %v, want ErrStoreFull", err)
	}
	if counted := countedBytes(store); counted != entriesThatFit*(keyLength+EntryOverheadBytes) {
		t.Fatalf("counted %d bytes for %d key-only entries, want %d",
			counted, entriesThatFit, entriesThatFit*(keyLength+EntryOverheadBytes))
	}
}

func TestCapacityCountsMaximumLengthKeys(t *testing.T) {
	const maximumKeyBytes = 1024 // the launch NODE_MAX_KEY_BYTES
	const capacityBytes = 1 << 20
	store := newTestStore(capacityBytes)
	defer store.Close()

	keyPadding := strings.Repeat("k", maximumKeyBytes-8)
	accepted := 0
	for index := 0; index < 2000; index++ {
		key := fmt.Sprintf("%08d%s", index, keyPadding)
		if len(key) != maximumKeyBytes {
			t.Fatalf("test key is %d bytes, want %d", len(key), maximumKeyBytes)
		}
		err := store.Put(key, nil, time.Minute)
		if errors.Is(err, ErrStoreFull) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		accepted++
	}

	wantAccepted := capacityBytes / (maximumKeyBytes + EntryOverheadBytes)
	if accepted != wantAccepted {
		t.Fatalf("accepted %d maximum-length keys under a 1 MiB cap, want %d", accepted, wantAccepted)
	}
}

func TestCapacityManyEmptyValuesAgainstSmallCap(t *testing.T) {
	const capacityBytes = 64 * 1024
	const keyLength = 10 // "empty-0000"
	store := newTestStore(capacityBytes)
	defer store.Close()

	accepted := 0
	for index := 0; index < 5000; index++ {
		err := store.Put(fmt.Sprintf("empty-%04d", index), []byte{}, time.Minute)
		if errors.Is(err, ErrStoreFull) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		accepted++
	}

	wantAccepted := capacityBytes / (keyLength + EntryOverheadBytes)
	if accepted != wantAccepted {
		t.Fatalf("accepted %d empty values under a 64 KiB cap, want %d", accepted, wantAccepted)
	}
}

// The #217 audit reproduction: against a 1 MiB cap, 200 entries with 100 KB
// keys and 200,000 empty-value entries were all accepted and counted as zero
// bytes. Both must now be refused once their charge reaches the cap.
func TestCapacityRefusesAuditReproduction(t *testing.T) {
	const capacityBytes = 1 << 20
	const longKeyCount = 200
	const emptyValueCount = 200000

	t.Run("long keys", func(t *testing.T) {
		store := newTestStore(capacityBytes)
		defer store.Close()

		keyPadding := strings.Repeat("k", 100000-4)
		accepted := 0
		for index := 0; index < longKeyCount; index++ {
			if err := store.Put(fmt.Sprintf("%04d%s", index, keyPadding), nil, time.Minute); err == nil {
				accepted++
			} else if !errors.Is(err, ErrStoreFull) {
				t.Fatal(err)
			}
		}
		if wantAccepted := capacityBytes / (100000 + EntryOverheadBytes); accepted != wantAccepted {
			t.Fatalf("accepted %d of %d 100 KB keys, want %d", accepted, longKeyCount, wantAccepted)
		}
	})

	t.Run("empty values", func(t *testing.T) {
		store := newTestStore(capacityBytes)
		defer store.Close()

		accepted := 0
		firstRefusal := -1
		for index := 0; index < emptyValueCount; index++ {
			if err := store.Put(fmt.Sprintf("empty-%06d", index), nil, time.Minute); err == nil {
				accepted++
			} else if !errors.Is(err, ErrStoreFull) {
				t.Fatal(err)
			} else if firstRefusal < 0 {
				firstRefusal = index
			}
		}

		mostThatCouldFit := capacityBytes / EntryOverheadBytes // 4096, ignoring key bytes
		if accepted > mostThatCouldFit {
			t.Fatalf("accepted %d of %d empty-value entries, want at most %d", accepted, emptyValueCount, mostThatCouldFit)
		}
		if firstRefusal < 0 || firstRefusal > mostThatCouldFit {
			t.Fatalf("first refusal at entry %d, want it within the first %d", firstRefusal, mostThatCouldFit)
		}
		if counted := countedBytes(store); counted > capacityBytes || counted == 0 {
			t.Fatalf("counted %d bytes, want between 1 and the %d cap", counted, capacityBytes)
		}
	})
}

// An overwrite keeps the same key and the same structures, so it must credit
// back the old entry's whole charge, not only its value bytes.
func TestCapacityOverwriteCreditsFullOldCharge(t *testing.T) {
	longKey := strings.Repeat("k", 1000)
	store := newTestStore(int64(len(longKey)) + 10 + EntryOverheadBytes) // exactly one such entry
	defer store.Close()

	for round := 0; round < 100; round++ {
		if err := store.Put(longKey, []byte("0123456789"), time.Minute); err != nil {
			t.Fatalf("same-size overwrite %d of a store-filling entry: %v", round, err)
		}
	}
	wantCounted := int64(len(longKey)) + 10 + EntryOverheadBytes
	if counted := countedBytes(store); counted != wantCounted {
		t.Fatalf("counted %d bytes after overwrites, want %d", counted, wantCounted)
	}

	// Shrinking the value frees exactly the difference.
	if err := store.Put(longKey, []byte("01234"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if counted := countedBytes(store); counted != wantCounted-5 {
		t.Fatalf("counted %d bytes after shrinking overwrite, want %d", counted, wantCounted-5)
	}
	if err := store.Put(longKey, []byte("01234567890"), time.Minute); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("overwrite one byte past capacity returned %v, want ErrStoreFull", err)
	}
}

// #162: a short-TTL workload that filled the store must be able to write
// again as soon as its entries have expired, without waiting for the sweeper.
func TestShortTTLWorkloadNearCapacityAcceptsWritesAfterExpiry(t *testing.T) {
	const heartbeatCount = 2000 // well past the 256-entry inline reclaim bound
	heartbeatValue := []byte("alive")
	heartbeatKey := func(generation, index int) string {
		return fmt.Sprintf("heartbeat-%d-%05d", generation, index)
	}
	perEntryCharge := int64(len(heartbeatKey(0, 0))) + int64(len(heartbeatValue)) + EntryOverheadBytes

	store := newTestStore(heartbeatCount * perEntryCharge)
	defer store.Close()
	now := time.Unix(1000000000, 0)
	store.now = func() time.Time { return now }

	for index := 0; index < heartbeatCount; index++ {
		if err := store.Put(heartbeatKey(0, index), heartbeatValue, time.Second); err != nil {
			t.Fatalf("filling the store, entry %d: %v", index, err)
		}
	}
	if err := store.Put("one-too-many-00000", heartbeatValue, time.Second); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("write to a full live store returned %v, want ErrStoreFull", err)
	}

	// Everything expires. No sweep runs: the fake clock never fires the
	// ticker, so only Put's own reclaim can free the space.
	now = now.Add(2 * time.Second)
	for index := 0; index < heartbeatCount; index++ {
		if err := store.Put(heartbeatKey(1, index), heartbeatValue, time.Minute); err != nil {
			t.Fatalf("write %d after every entry expired: %v", index, err)
		}
	}

	recomputed, entryCount := recomputedCharge(store)
	if counted := countedBytes(store); counted != recomputed || counted > heartbeatCount*perEntryCharge {
		t.Fatalf("counted %d bytes, recomputed %d, cap %d", counted, recomputed, heartbeatCount*perEntryCharge)
	}
	if entryCount != heartbeatCount {
		t.Fatalf("store holds %d entries, want the %d live ones", entryCount, heartbeatCount)
	}
}

// After any sequence of puts, overwrites, refusals, inline reclaims and
// sweeps, the running counter must equal a recomputation from the entries the
// store holds, and must be zero once the store is empty.
func TestCapacityAccountingNeverDrifts(t *testing.T) {
	for _, capacityBytes := range []int64{0, 8 * 1024} {
		t.Run(fmt.Sprintf("cap=%d", capacityBytes), func(t *testing.T) {
			store := newTestStore(capacityBytes)
			defer store.Close()
			now := time.Unix(1000000000, 0)
			store.now = func() time.Time { return now }

			random := rand.New(rand.NewPCG(256, 217))
			keyPool := make([]string, 60)
			for index := range keyPool {
				keyPool[index] = fmt.Sprintf("%02d-%s", index, strings.Repeat("k", random.IntN(120)))
			}

			var refusals, sweptEntries int
			for step := 0; step < 20000; step++ {
				switch action := random.IntN(10); {
				case action < 7:
					key := keyPool[random.IntN(len(keyPool))]
					value := make([]byte, random.IntN(300))
					timeToLive := time.Duration(1+random.IntN(10)) * time.Second
					if err := store.Put(key, value, timeToLive); errors.Is(err, ErrStoreFull) {
						refusals++
					} else if err != nil {
						t.Fatal(err)
					}
				case action < 9:
					now = now.Add(time.Duration(random.IntN(1500)) * time.Millisecond)
				default:
					sweptEntries += store.sweepExpired(random.IntN(4)) // 0 sweeps everything expired
				}

				counted := countedBytes(store)
				recomputed, _ := recomputedCharge(store)
				if counted != recomputed {
					t.Fatalf("step %d: counter %d, recomputed %d", step, counted, recomputed)
				}
				if capacityBytes > 0 && counted > capacityBytes {
					t.Fatalf("step %d: counter %d exceeds cap %d", step, counted, capacityBytes)
				}
			}
			if capacityBytes > 0 && refusals == 0 {
				t.Fatal("capped run never hit ErrStoreFull; the refusal path went untested")
			}
			if sweptEntries == 0 {
				t.Fatal("no entry was ever swept; the expiry path went untested")
			}

			now = now.Add(time.Hour)
			store.sweepExpired(0)
			recomputed, entryCount := recomputedCharge(store)
			if counted := countedBytes(store); counted != 0 || recomputed != 0 || entryCount != 0 {
				t.Fatalf("after everything expired: counter %d, recomputed %d, entries %d; want all zero",
					counted, recomputed, entryCount)
			}
		})
	}
}

// EntryOverheadBytes is meant to cover what an entry really costs beyond its
// key and value bytes. Measure that from the Go heap with empty values and
// keys allocated beforehand, and require the constant to cover the measurement
// without being more than twice it.
func TestEntryOverheadMatchesMeasuredHeap(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates up to a million entries")
	}
	for _, entryCount := range []int{1000, 10000, 200000, 1000000} {
		keys := make([]string, entryCount)
		for index := range keys {
			keys[index] = fmt.Sprintf("key-%012d", index)
		}

		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		store := NewMemoryStore(0)
		for _, key := range keys {
			if err := store.Put(key, nil, time.Hour); err != nil {
				t.Fatal(err)
			}
		}
		runtime.GC()
		runtime.ReadMemStats(&after)

		measuredOverhead := (float64(after.HeapAlloc) - float64(before.HeapAlloc)) / float64(entryCount)
		t.Logf("%d entries: %.1f heap bytes per entry beyond its key", entryCount, measuredOverhead)
		if measuredOverhead > EntryOverheadBytes {
			t.Errorf("%d entries: measured %.1f bytes per entry, more than EntryOverheadBytes (%d)",
				entryCount, measuredOverhead, EntryOverheadBytes)
		}
		if measuredOverhead < EntryOverheadBytes/2 {
			t.Errorf("%d entries: measured %.1f bytes per entry, less than half of EntryOverheadBytes (%d)",
				entryCount, measuredOverhead, EntryOverheadBytes)
		}
		runtime.KeepAlive(keys)
		store.Close()
	}
}
