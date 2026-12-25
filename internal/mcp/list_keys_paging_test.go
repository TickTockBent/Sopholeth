package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"testing"
	"time"

	"sopholeth/internal/storage"
)

// Regression tests for #291: list_keys walked every live key under one store
// read lock. It now reads through ScanPage in pages of listKeysPageSize, and
// the lock is free between pages.

// scanPageCall is one recorded call to the server's scanPage.
type scanPageCall struct {
	prefix   string
	cursor   string
	limit    int
	returned []string
}

// newListKeysServer returns an MCP server over a single-node cluster holding
// the given keys. It does not run the request loop; tests call the tool
// handler directly so they can replace scanPage without racing Run.
func newListKeysServer(t *testing.T, storedKeys []string) *Server {
	t.Helper()
	clusterNode, server, inputReader, inputWriter, outputReader, outputWriter := newTestServer(t)
	t.Cleanup(func() {
		_ = inputReader.Close()
		_ = inputWriter.Close()
		_ = outputReader.Close()
		_ = outputWriter.Close()
		_ = clusterNode.Stop()
	})
	for _, key := range storedKeys {
		if err := clusterNode.Put(context.Background(), key, []byte("value"), 10*time.Minute); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	return server
}

func numberedKeys(prefix string, count int) []string {
	keys := make([]string, count)
	for index := range keys {
		keys[index] = fmt.Sprintf("%s%06d", prefix, index)
	}
	return keys
}

func listedKeys(t *testing.T, server *Server, arguments map[string]interface{}) []string {
	t.Helper()
	payload, err := server.toolListKeys(arguments)
	if err != nil {
		t.Fatalf("list_keys: %v", err)
	}
	keys, ok := payload.(map[string]any)["keys"].([]string)
	if !ok {
		t.Fatalf("list_keys payload has no []string keys: %#v", payload)
	}
	return keys
}

// TestListKeysReadsInBoundedPagesAndLetsWritesThrough shows that no single
// store read asks for more than one page, and that a write issued after the
// first page returns completes before the walk does: the walk goes on to
// list the key that write stored.
func TestListKeysReadsInBoundedPagesAndLetsWritesThrough(t *testing.T) {
	storedKeys := numberedKeys("key-", 2*listKeysPageSize+500)
	server := newListKeysServer(t, storedKeys)

	const keyWrittenMidWalk = "key-written-between-pages" // sorts after every numbered key

	var calls []scanPageCall
	var midWalkWriteError error
	clusterScanPage := server.scanPage
	server.scanPage = func(prefix, cursor string, limit int) []string {
		page := clusterScanPage(prefix, cursor, limit)
		calls = append(calls, scanPageCall{prefix: prefix, cursor: cursor, limit: limit, returned: page})
		if len(calls) == 1 {
			// The first page is back and the walk is not finished. A write
			// has to get the store's write lock here.
			midWalkWriteError = server.cluster.Put(context.Background(), keyWrittenMidWalk, []byte("value"), 10*time.Minute)
		}
		return page
	}

	listed := listedKeys(t, server, map[string]interface{}{})

	if midWalkWriteError != nil {
		t.Fatalf("write between pages failed: %v", midWalkWriteError)
	}
	if len(calls) != 3 {
		t.Fatalf("list_keys made %d store reads for %d keys, want 3 pages of at most %d", len(calls), len(storedKeys)+1, listKeysPageSize)
	}
	for callIndex, call := range calls {
		if call.limit <= 0 || call.limit > listKeysPageSize {
			t.Errorf("store read %d asked for limit %d, want 1..%d", callIndex, call.limit, listKeysPageSize)
		}
		if len(call.returned) > listKeysPageSize {
			t.Errorf("store read %d returned %d keys, more than one page of %d", callIndex, len(call.returned), listKeysPageSize)
		}
		wantCursor := ""
		if callIndex > 0 {
			previousPage := calls[callIndex-1].returned
			wantCursor = previousPage[len(previousPage)-1]
		}
		if call.cursor != wantCursor {
			t.Errorf("store read %d started after %q, want %q", callIndex, call.cursor, wantCursor)
		}
	}

	wantKeys := append(append([]string{}, storedKeys...), keyWrittenMidWalk)
	if len(listed) != len(wantKeys) {
		t.Fatalf("list_keys returned %d keys, want %d", len(listed), len(wantKeys))
	}
	if !sort.StringsAreSorted(listed) {
		t.Errorf("list_keys result is not in lexicographic order")
	}
	for keyIndex, wantKey := range wantKeys {
		if listed[keyIndex] != wantKey {
			t.Fatalf("list_keys key %d = %q, want %q", keyIndex, listed[keyIndex], wantKey)
		}
	}
}

// TestListKeysPagesWithinPrefix checks the prefix reaches every page read and
// the result is the same keys, in the same order, as filtering a full listing.
func TestListKeysPagesWithinPrefix(t *testing.T) {
	matchingKeys := numberedKeys("project-x:", listKeysPageSize+7)
	storedKeys := append(numberedKeys("other:", 20), matchingKeys...)
	storedKeys = append(storedKeys, numberedKeys("project-y:", 20)...)
	server := newListKeysServer(t, storedKeys)

	var calls []scanPageCall
	clusterScanPage := server.scanPage
	server.scanPage = func(prefix, cursor string, limit int) []string {
		page := clusterScanPage(prefix, cursor, limit)
		calls = append(calls, scanPageCall{prefix: prefix, cursor: cursor, limit: limit, returned: page})
		return page
	}

	listed := listedKeys(t, server, map[string]interface{}{"prefix": "project-x:"})

	if len(calls) != 2 {
		t.Fatalf("list_keys made %d store reads, want 2", len(calls))
	}
	for callIndex, call := range calls {
		if call.prefix != "project-x:" {
			t.Errorf("store read %d used prefix %q, want %q", callIndex, call.prefix, "project-x:")
		}
		if call.limit != listKeysPageSize {
			t.Errorf("store read %d asked for limit %d, want %d", callIndex, call.limit, listKeysPageSize)
		}
	}
	if len(listed) != len(matchingKeys) {
		t.Fatalf("list_keys returned %d keys, want %d", len(listed), len(matchingKeys))
	}
	for keyIndex, wantKey := range matchingKeys {
		if listed[keyIndex] != wantKey {
			t.Fatalf("list_keys key %d = %q, want %q", keyIndex, listed[keyIndex], wantKey)
		}
	}
}

// TestListKeysExactPageBoundary covers a keyspace that is a whole number of
// pages: the walk needs one more, empty read to learn it is done.
func TestListKeysExactPageBoundary(t *testing.T) {
	storedKeys := numberedKeys("key-", listKeysPageSize)
	server := newListKeysServer(t, storedKeys)

	listed := listedKeys(t, server, map[string]interface{}{})
	if len(listed) != len(storedKeys) {
		t.Fatalf("list_keys returned %d keys, want %d", len(listed), len(storedKeys))
	}
}

// TestListKeysEmptyIsAnEmptyArray pins the JSON shape when nothing matches.
func TestListKeysEmptyIsAnEmptyArray(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		storedKeys []string
		arguments  map[string]interface{}
	}{
		{name: "empty store", storedKeys: nil, arguments: map[string]interface{}{}},
		{name: "empty store with prefix", storedKeys: nil, arguments: map[string]interface{}{"prefix": "none:"}},
		{name: "no key under prefix", storedKeys: []string{"other"}, arguments: map[string]interface{}{"prefix": "none:"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			server := newListKeysServer(t, testCase.storedKeys)
			payload, err := server.toolListKeys(testCase.arguments)
			if err != nil {
				t.Fatalf("list_keys: %v", err)
			}
			encoded, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if string(encoded) != `{"keys":[]}` {
				t.Errorf("list_keys payload = %s, want {\"keys\":[]}", encoded)
			}
		})
	}
}

// TestListKeysReturnsEveryLiveKeyAroundAnExpiredBacklog is the MCP side of
// CLO-871: list_keys returns every live key when a long run of expired,
// unswept keys sits in the middle of the range. The store reads such a page
// in several holds of its read lock (the storage tests count them); this
// checks the tool's paging on top of that loses and repeats nothing.
//
// The node refuses lifetimes under five minutes, so the tool lists a store
// the test filled directly. The expired entries have a one-nanosecond
// lifetime and the store's sweeper first runs 30 seconds after the store is
// made, so they are still in the index when the listing runs; if the test
// were ever that slow it would pass for a weaker reason, never fail.
func TestListKeysReturnsEveryLiveKeyAroundAnExpiredBacklog(t *testing.T) {
	const liveKeysOnEachSide = listKeysPageSize + 500
	const expiredKeysBetween = 5*storage.MaxScanPageVisits + 123

	server := newListKeysServer(t, nil)
	store := storage.NewMemoryStore(0)
	t.Cleanup(store.Close)

	liveKeysBefore := numberedKeys("range:a-live-", liveKeysOnEachSide)
	liveKeysAfter := numberedKeys("range:z-live-", liveKeysOnEachSide)
	for _, key := range append(append([]string{"other"}, liveKeysBefore...), liveKeysAfter...) {
		if err := store.Put(key, []byte("value"), time.Hour); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	// Every 500th key of the middle run is live. The visit bound and the
	// live keys before the run are multiples of 500, so the store's lock
	// holds inside the run end on those live keys: a walk that resumed in
	// the wrong place would list them twice or not at all.
	var liveKeysInRun []string
	for keyIndex, key := range numberedKeys("range:m-mostly-expired-", expiredKeysBetween) {
		timeToLive := time.Nanosecond
		if keyIndex%500 == 499 {
			timeToLive = time.Hour
			liveKeysInRun = append(liveKeysInRun, key)
		}
		if err := store.Put(key, []byte("value"), timeToLive); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	time.Sleep(time.Millisecond) // well past one nanosecond on any clock

	var calls []scanPageCall
	server.scanPage = func(prefix, cursor string, limit int) []string {
		page := store.ScanPage(prefix, cursor, limit)
		calls = append(calls, scanPageCall{prefix: prefix, cursor: cursor, limit: limit, returned: page})
		return page
	}

	requireListed := func(what string, listed, wantKeys []string) {
		t.Helper()
		if len(listed) != len(wantKeys) {
			t.Fatalf("%s returned %d keys, want the %d live ones", what, len(listed), len(wantKeys))
		}
		for keyIndex, wantKey := range wantKeys {
			if listed[keyIndex] != wantKey {
				t.Fatalf("%s key %d = %q, want %q", what, keyIndex, listed[keyIndex], wantKey)
			}
		}
	}

	wantInRange := append(append(append([]string{}, liveKeysBefore...), liveKeysInRun...), liveKeysAfter...)
	requireListed("list_keys with a prefix", listedKeys(t, server, map[string]interface{}{"prefix": "range:"}), wantInRange)
	// The second page starts before the expired run and ends after it.
	if wantCalls := len(wantInRange)/listKeysPageSize + 1; len(calls) != wantCalls {
		t.Fatalf("list_keys made %d store reads for %d live keys, want %d", len(calls), len(wantInRange), wantCalls)
	}
	secondPage := calls[1].returned
	if len(secondPage) != listKeysPageSize || secondPage[0] >= "range:m" || secondPage[len(secondPage)-1] <= "range:m" {
		t.Fatalf("second page has %d keys from %q to %q, want a full page spanning the expired run",
			len(secondPage), secondPage[0], secondPage[len(secondPage)-1])
	}

	requireListed("list_keys without a prefix", listedKeys(t, server, map[string]interface{}{}), append([]string{"other"}, wantInRange...))
}
