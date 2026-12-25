package storage

import (
	"fmt"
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
// for at most one page. "single-lock-hold" lists with one unbounded ScanPage
// call, so a write waits for what is left of a whole walk. The gap between
// the two grows with the keyspace.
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
		{name: "single-lock-hold", listEverything: func(store *MemoryStore) int {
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
