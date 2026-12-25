package storage

import (
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// BenchmarkKeysListPaged measures listing cost against a large keyspace: a
// paged request should stay near-constant as the store grows (#220).
func BenchmarkKeysListPaged(b *testing.B) {
	for _, size := range []int{100000, 1000000} {
		b.Run(fmt.Sprintf("keys=%d", size), func(b *testing.B) {
			store := newTestStore(0)
			defer store.Close()

			for i := 0; i < size; i++ {
				if err := store.Put(strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					b.Fatal(err)
				}
			}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				keys := store.ScanPage("", "", 100)
				if len(keys) != 100 {
					b.Fatalf("page = %d keys, want 100", len(keys))
				}
			}
		})
	}
}

// BenchmarkPutUnderLargeKeyspace checks that writes stay O(log n) as the
// ordered index grows.
func BenchmarkPutUnderLargeKeyspace(b *testing.B) {
	store := newTestStore(0)
	defer store.Close()

	const base = 500000
	for i := 0; i < base; i++ {
		if err := store.Put(strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.Put("bench-"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSweepExpired verifies the incremental sweeper removes expired
// entries in batches without a full-map pass.
func BenchmarkSweepExpired(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		store := newTestStore(0)
		for j := 0; j < DefaultSweepBatch; j++ {
			_ = store.Put(strconv.Itoa(j), []byte("v"), time.Nanosecond)
		}
		b.StartTimer()
		store.sweepExpired(DefaultSweepBatch)
		store.Close()
	}
}

// BenchmarkPutDuringKeyListing measures a write while another goroutine lists
// the whole keyspace over and over (#220, #280). "paged" lists the way
// GET /v1/keys without a limit and MCP list_keys do: in pages of
// MaxScanPageLimit, with the read lock free between pages, so a write waits
// for at most one page. "one-unbounded-call" lists with a single ScanPage
// call without a limit. That call used to be one lock hold over the whole
// keyspace, so a write waited for what was left of the walk; since CLO-871
// it frees the lock every MaxScanPageVisits keys, and a write waits for one
// such hold whatever the size of the keyspace.
func BenchmarkPutDuringKeyListing(b *testing.B) {
	const storedKeys = 100000
	listings := []struct {
		name           string
		listEverything func(store *MemoryStore) int
	}{
		{name: "paged", listEverything: func(store *MemoryStore) int {
			listed, cursor := 0, ""
			for {
				page := store.ScanPage("", cursor, MaxScanPageLimit)
				listed += len(page)
				if len(page) < MaxScanPageLimit {
					return listed
				}
				cursor = page[len(page)-1]
			}
		}},
		{name: "one-unbounded-call", listEverything: func(store *MemoryStore) int {
			return len(store.ScanPage("", "", 0))
		}},
	}
	for _, listing := range listings {
		b.Run("listing="+listing.name, func(b *testing.B) {
			store := newTestStore(0)
			defer store.Close()
			for index := 0; index < storedKeys; index++ {
				if err := store.Put(strconv.Itoa(index), []byte("v"), time.Hour); err != nil {
					b.Fatal(err)
				}
			}

			stopListing := make(chan struct{})
			firstListingStarted := make(chan struct{})
			var listerGroup sync.WaitGroup
			listerGroup.Add(1)
			go func() {
				defer listerGroup.Done()
				close(firstListingStarted)
				for {
					select {
					case <-stopListing:
						return
					default:
					}
					if listed := listing.listEverything(store); listed != storedKeys {
						b.Errorf("listing returned %d keys, want %d", listed, storedKeys)
						return
					}
				}
			}()
			<-firstListingStarted

			b.ResetTimer()
			// Overwrites, so the keyspace stays the same size for the lister.
			for i := 0; i < b.N; i++ {
				if err := store.Put(strconv.Itoa(i%storedKeys), []byte("w"), time.Hour); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			close(stopListing)
			listerGroup.Wait()
		})
	}
}

// BenchmarkScanPageLockHoldOverExpiredBacklog measures a page of one live
// key that sits behind a backlog of expired, unswept keys (CLO-871). The
// whole call grows with the backlog, because every expired key in the way is
// visited. A writer waits for one hold of the read lock, not for the call:
// a hold visits at most MaxScanPageVisits keys whatever the backlog.
// "median-hold-ns" is the middle hold of all calls and "longest-hold-ns" the
// longest one; the longest also catches every time the scheduler or the
// collector paused the benchmark inside a hold, so read it on a quiet
// machine. "holds" is the number of lock holds per call. A hold is timed
// from the clock read that starts it to the clock read that starts the next
// one, or to the return of the call.
func BenchmarkScanPageLockHoldOverExpiredBacklog(b *testing.B) {
	for _, backlogEntries := range []int{1000, 10000, 100000} {
		b.Run(fmt.Sprintf("expired=%d", backlogEntries), func(b *testing.B) {
			store := newMemoryStoreWithoutWorker(0)
			fakeNow := time.Unix(1000000000, 0)
			var holdStarts []time.Time
			timeHolds := false
			store.now = func() time.Time {
				if timeHolds {
					holdStarts = append(holdStarts, time.Now())
				}
				return fakeNow
			}
			for index := 0; index < backlogEntries; index++ {
				if err := store.Put(fmt.Sprintf("backlog-%07d", index), nil, time.Second); err != nil {
					b.Fatal(err)
				}
			}
			if err := store.Put("live", nil, time.Hour); err != nil {
				b.Fatal(err)
			}
			fakeNow = fakeNow.Add(2 * time.Second)
			timeHolds = true

			var holdTimes []time.Duration
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				holdStarts = holdStarts[:0]
				page := store.ScanPage("", "", 1)
				callReturned := time.Now()
				if len(page) != 1 {
					b.Fatalf("ScanPage returned %d keys, want the one live key", len(page))
				}
				for holdIndex, holdStart := range holdStarts {
					holdEnd := callReturned
					if holdIndex+1 < len(holdStarts) {
						holdEnd = holdStarts[holdIndex+1]
					}
					holdTimes = append(holdTimes, holdEnd.Sub(holdStart))
				}
			}
			b.StopTimer()
			slices.Sort(holdTimes)
			b.ReportMetric(float64(holdTimes[len(holdTimes)/2].Nanoseconds()), "median-hold-ns")
			b.ReportMetric(float64(holdTimes[len(holdTimes)-1].Nanoseconds()), "longest-hold-ns")
			b.ReportMetric(float64(len(holdTimes))/float64(b.N), "holds")
		})
	}
}
