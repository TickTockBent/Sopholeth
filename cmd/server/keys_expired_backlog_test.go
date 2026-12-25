package main

import (
	"fmt"
	"net/url"
	"testing"
	"time"

	"sopholeth/internal/storage"
)

// Test for CLO-871: GET /v1/keys returns every live key when a long run of
// expired, unswept keys sits in the middle of the range. The store reads
// such a page in several holds of its read lock (the storage tests count
// them); this checks the handler's paging on top of that loses and repeats
// nothing, with and without a limit.
//
// The node refuses lifetimes under five minutes, so the handler lists a
// store the test filled directly. The expired entries have a one-nanosecond
// lifetime and the store's sweeper first runs 30 seconds after the store is
// made, so they are still in the index when the listing runs. If the test
// were ever that slow the listing would be over a swept store and would pass
// for a weaker reason; it cannot fail because of it.
func TestKeysListingReturnsEveryLiveKeyAroundAnExpiredBacklog(t *testing.T) {
	const liveKeysOnEachSide = storage.MaxScanPageLimit + 500
	const expiredKeysBetween = 5*storage.MaxScanPageVisits + 123

	server, cleanup := newTestServer(t)
	defer cleanup()
	store := storage.NewMemoryStore(0)
	defer store.Close()
	server.scanPage = store.ScanPage

	// Every 500th key of the middle run is live. The visit bound and the
	// live keys before the run are multiples of 500, so the store's lock
	// holds inside the run end on those live keys: a walk that resumed in
	// the wrong place would list them twice or not at all.
	var wantKeys []string
	putKeys := func(prefix string, count int, liveEvery int) {
		for index := 0; index < count; index++ {
			key := fmt.Sprintf("%s%06d", prefix, index)
			timeToLive := time.Nanosecond
			if index%liveEvery == liveEvery-1 {
				timeToLive = time.Hour
				wantKeys = append(wantKeys, key)
			}
			if err := store.Put(key, []byte("v"), timeToLive); err != nil {
				t.Fatalf("Put %s: %v", key, err)
			}
		}
	}
	putKeys("range/a-live-", liveKeysOnEachSide, 1)
	putKeys("range/m-mostly-expired-", expiredKeysBetween, 500)
	putKeys("range/z-live-", liveKeysOnEachSide, 1)
	if err := store.Put("other", []byte("v"), time.Hour); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Millisecond) // well past one nanosecond on any clock

	requireKeys := func(what string, gotKeys []string) {
		t.Helper()
		if len(gotKeys) != len(wantKeys) {
			t.Fatalf("%s returned %d keys, want the %d live ones", what, len(gotKeys), len(wantKeys))
		}
		for index, wantKey := range wantKeys {
			if gotKeys[index] != wantKey {
				t.Fatalf("%s key %d = %q, want %q", what, index, gotKeys[index], wantKey)
			}
		}
	}

	unlimitedKeys, nextCursor := listKeys(t, server, "?prefix=range/")
	if nextCursor != "" {
		t.Fatalf("listing without a limit returned next_cursor %q, want none", nextCursor)
	}
	requireKeys("listing without a limit", unlimitedKeys)

	// 300 does not divide the live keys on either side, so one page starts
	// before the expired run and ends after it.
	for _, pageLimit := range []int{300, storage.MaxScanPageLimit} {
		var pagedKeys []string
		cursor := ""
		for pageNumber := 1; ; pageNumber++ {
			page, next := listKeys(t, server, fmt.Sprintf("?prefix=range/&limit=%d&cursor=%s", pageLimit, url.QueryEscape(cursor)))
			pagedKeys = append(pagedKeys, page...)
			if next == "" {
				break
			}
			if len(page) != pageLimit {
				t.Fatalf("limit=%d page %d has %d keys and a next_cursor; a page that is followed by another must be full",
					pageLimit, pageNumber, len(page))
			}
			if pageNumber > len(wantKeys) {
				t.Fatalf("limit=%d paging did not end", pageLimit)
			}
			cursor = next
		}
		requireKeys(fmt.Sprintf("paging with limit=%d", pageLimit), pagedKeys)
	}
}
