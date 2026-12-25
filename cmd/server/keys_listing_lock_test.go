package main

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sopholeth/internal/storage"
)

// Test for #280: GET /v1/keys without a limit reads the keyspace in pages of
// storage.MaxScanPageLimit and frees the store's read lock between pages, so
// a writer waits for one page, not for the whole walk.
//
// A writer stores pairs of keys while the listing runs. In each pair the
// "before" key sorts ahead of every key already stored and is written first;
// the "after" key sorts behind every stored key and is written once the
// "before" write has returned. A listing read under one hold of the lock is a
// single moment of the store: if it has a pair's "after" key it has that
// pair's "before" key too. A listing that shows an "after" key without its
// "before" key therefore took its first page, let both writes of that pair
// complete, and only then read its last page. Each such pair is two writes
// that completed in the middle of the walk.
//
// The test measures no time. A build that walks under one lock hold shows no
// such pair on any machine. This build's walk over listingPages pages frees
// the lock listingPages-1 times, and a write that is waiting when the lock is
// freed goes in before the next page is read. With the writer waiting at
// every release that is one write per release, so (listingPages-1)/2 pairs;
// in practice the writer gets in many times per release. Whether the writer
// is waiting at a given moment is up to the scheduler, which can only lower
// the count on a correct build, so the test asks for one pair per four
// releases and lists again if a walk fell short.
func TestKeysListingWithoutLimitLetsWritesCompleteBetweenPages(t *testing.T) {
	const listingPages = 24
	const storedKeys = listingPages * storage.MaxScanPageLimit
	const listingAttempts = 5
	const wantPairsMidWalk = (listingPages - 1) / 4

	server, cleanup := newTestServer(t)
	defer cleanup()
	for index := 0; index < storedKeys; index++ {
		putKey(t, server, fmt.Sprintf("key-%06d", index))
	}

	// '!' sorts before and '~' after the letters of the stored keys. "Before"
	// keys count down so that each new one sorts ahead of all earlier ones,
	// and so behind the cursor of any walk that has read its first page.
	beforeKey := func(pair int64) string { return fmt.Sprintf("!before-%09d", 999999999-pair) }
	afterKey := func(pair int64) string { return fmt.Sprintf("~after-%09d", pair) }

	var pairsWritten atomic.Int64
	stopWriter := make(chan struct{})
	var writerGroup sync.WaitGroup
	writerGroup.Add(1)
	go func() {
		defer writerGroup.Done()
		for pair := int64(0); ; pair++ {
			select {
			case <-stopWriter:
				return
			default:
			}
			for _, key := range []string{beforeKey(pair), afterKey(pair)} {
				if err := server.clusterNode.Put(context.Background(), key, []byte("v"), 10*time.Minute); err != nil {
					t.Errorf("Put %s during the listing: %v", key, err)
					return
				}
			}
			pairsWritten.Add(1)
		}
	}()
	defer func() {
		close(stopWriter)
		writerGroup.Wait()
	}()
	for pairsWritten.Load() == 0 { // the writer is running before the first listing
		if t.Failed() {
			return
		}
		runtime.Gosched()
	}

	mostPairsMidWalk := 0
	for attempt := 1; attempt <= listingAttempts; attempt++ {
		listedKeys, nextCursor := listKeys(t, server, "")
		if nextCursor != "" {
			t.Fatalf("listing without a limit returned next_cursor %q, want none", nextCursor)
		}
		if !sort.StringsAreSorted(listedKeys) {
			t.Fatal("listing without a limit is not in lexicographic order")
		}

		listed := make(map[string]struct{}, len(listedKeys))
		storedKeysListed := 0
		for _, key := range listedKeys {
			if _, duplicate := listed[key]; duplicate {
				t.Fatalf("key %s listed twice", key)
			}
			listed[key] = struct{}{}
			if strings.HasPrefix(key, "key-") {
				storedKeysListed++
			}
		}
		if storedKeysListed != storedKeys {
			t.Fatalf("listing returned %d of the %d keys stored before it began", storedKeysListed, storedKeys)
		}

		pairsMidWalk := 0
		for pair := int64(0); pair < pairsWritten.Load(); pair++ {
			_, afterListed := listed[afterKey(pair)]
			_, beforeListed := listed[beforeKey(pair)]
			if afterListed && !beforeListed {
				pairsMidWalk++
			}
		}
		t.Logf("listing %d: %d keys, %d pairs of writes completed between its first and last page",
			attempt, len(listedKeys), pairsMidWalk)
		mostPairsMidWalk = max(mostPairsMidWalk, pairsMidWalk)
		if mostPairsMidWalk >= wantPairsMidWalk {
			return
		}
	}
	t.Fatalf("at most %d pairs of writes completed inside one listing of %d pages in %d listings, want at least %d; "+
		"a listing that holds the store's read lock for the whole walk shows 0",
		mostPairsMidWalk, listingPages, listingAttempts, wantPairsMidWalk)
}
