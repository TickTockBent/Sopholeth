package storage

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func newTestStore(maxBytes int64) *MemoryStore {
	return NewMemoryStore(maxBytes)
}

// capacityFor returns a capacity that holds one entry for each of keys plus
// valueBytes of values in total. It lets a test state its cap in value bytes
// while the store also charges key bytes and EntryOverheadBytes per entry.
func capacityFor(valueBytes int, keys ...string) int64 {
	capacity := int64(valueBytes)
	for _, key := range keys {
		capacity += entryCharge(key, 0)
	}
	return capacity
}

func TestPutAndGet(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	err := store.Put("key1", []byte("hello"), 5*time.Second)
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	data, ok := store.Get("key1")
	if !ok {
		t.Fatal("Get returned not found for existing key")
	}
	if string(data) != "hello" {
		t.Fatalf("Get returned %q, want %q", data, "hello")
	}
}

func TestGetMissing(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	data, ok := store.Get("nonexistent")
	if ok {
		t.Fatalf("Get returned found for missing key, data: %q", data)
	}
}

func TestTTLExpiration(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	err := store.Put("expiring", []byte("data"), 50*time.Millisecond)
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	// Should exist immediately
	if _, ok := store.Get("expiring"); !ok {
		t.Fatal("key should exist before TTL expires")
	}

	time.Sleep(100 * time.Millisecond)

	// Should be gone after TTL
	if _, ok := store.Get("expiring"); ok {
		t.Fatal("key should not exist after TTL expires")
	}
}

func TestGetWithMetadata(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	ttl := 10 * time.Second
	before := time.Now()
	err := store.Put("meta", []byte("value"), ttl)
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	data, createdAt, originalTTL, ok := store.GetWithMetadata("meta")
	if !ok {
		t.Fatal("GetWithMetadata returned not found")
	}
	if string(data) != "value" {
		t.Fatalf("data = %q, want %q", data, "value")
	}
	if originalTTL != ttl {
		t.Fatalf("TTL = %v, want %v", originalTTL, ttl)
	}
	if createdAt.Before(before) {
		t.Fatalf("CreatedAt %v is before test start %v", createdAt, before)
	}
}

func TestGetWithMetadataExpired(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	store.Put("temp", []byte("data"), 50*time.Millisecond)
	time.Sleep(100 * time.Millisecond)

	_, _, _, ok := store.GetWithMetadata("temp")
	if ok {
		t.Fatal("GetWithMetadata should return not found for expired key")
	}
}

func TestOverwrite(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	store.Put("key", []byte("first"), 5*time.Second)
	store.Put("key", []byte("second"), 5*time.Second)

	data, ok := store.Get("key")
	if !ok {
		t.Fatal("Get returned not found after overwrite")
	}
	if string(data) != "second" {
		t.Fatalf("Get returned %q after overwrite, want %q", data, "second")
	}
}

func TestOverwriteRefreshesTTL(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	store.Put("key", []byte("v1"), 100*time.Millisecond)
	time.Sleep(60 * time.Millisecond)

	// Overwrite with fresh TTL before expiration
	store.Put("key", []byte("v2"), 200*time.Millisecond)
	time.Sleep(60 * time.Millisecond)

	// Original TTL (100ms) would have expired by now, but overwrite refreshed it
	data, ok := store.Get("key")
	if !ok {
		t.Fatal("key should still exist after overwrite refreshed TTL")
	}
	if string(data) != "v2" {
		t.Fatalf("data = %q, want %q", data, "v2")
	}
}

// Verify Get returns a copy, not a reference to internal data
func TestGetReturnsCopy(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	store.Put("key", []byte("original"), 5*time.Second)

	data, _ := store.Get("key")
	data[0] = 'X' // mutate the returned slice

	data2, _ := store.Get("key")
	if string(data2) != "original" {
		t.Fatalf("internal data was mutated via returned slice: got %q", data2)
	}
}

// Verify Put copies input, so caller mutations don't affect stored data
func TestPutCopiesInput(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	input := []byte("original")
	store.Put("key", input, 5*time.Second)
	input[0] = 'X' // mutate the input slice after Put

	data, _ := store.Get("key")
	if string(data) != "original" {
		t.Fatalf("stored data was mutated via input slice: got %q", data)
	}
}

func TestScan(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	store.Put("a", []byte("1"), 5*time.Second)
	store.Put("b", []byte("2"), 5*time.Second)
	store.Put("expired", []byte("3"), 50*time.Millisecond)

	time.Sleep(100 * time.Millisecond)

	keys := store.ScanPage("", "", 0)
	if len(keys) != 2 {
		t.Fatalf("Scan returned %d keys, want 2", len(keys))
	}

	found := map[string]bool{}
	for _, k := range keys {
		found[k] = true
	}
	if !found["a"] || !found["b"] {
		t.Fatalf("Scan returned %v, want [a, b]", keys)
	}
}

// --- Capacity limit tests ---

func TestCapacityLimitRejectsWrite(t *testing.T) {
	store := newTestStore(capacityFor(10, "small")) // one entry, 10 value bytes
	defer store.Close()

	err := store.Put("small", []byte("12345"), 5*time.Second)
	if err != nil {
		t.Fatalf("first Put should succeed: %v", err)
	}

	err = store.Put("toobig", []byte("123456"), 5*time.Second)
	if err != ErrStoreFull {
		t.Fatalf("second Put should return ErrStoreFull, got: %v", err)
	}

	// Original data should still be intact
	data, ok := store.Get("small")
	if !ok || string(data) != "12345" {
		t.Fatal("existing data should be unaffected by rejected write")
	}
}

func TestCapacityLimitOverwriteAllowed(t *testing.T) {
	store := newTestStore(capacityFor(10, "key"))
	defer store.Close()

	store.Put("key", []byte("12345"), 5*time.Second) // 5 bytes

	// Overwrite with larger value that still fits (old 5 subtracted, new 10 added = 10 total)
	err := store.Put("key", []byte("1234567890"), 5*time.Second)
	if err != nil {
		t.Fatalf("overwrite within capacity should succeed: %v", err)
	}

	data, _ := store.Get("key")
	if string(data) != "1234567890" {
		t.Fatalf("data = %q, want %q", data, "1234567890")
	}
}

func TestCapacityLimitOverwriteTooLarge(t *testing.T) {
	store := newTestStore(capacityFor(10, "key"))
	defer store.Close()

	store.Put("key", []byte("12345"), 5*time.Second) // 5 bytes

	// Overwrite with value that exceeds capacity (old 5 subtracted, new 11 added = 11 > 10)
	err := store.Put("key", []byte("12345678901"), 5*time.Second)
	if err != ErrStoreFull {
		t.Fatalf("overwrite exceeding capacity should return ErrStoreFull, got: %v", err)
	}

	// Original value should be preserved
	data, _ := store.Get("key")
	if string(data) != "12345" {
		t.Fatalf("original data should be preserved after rejected overwrite, got %q", data)
	}
}

func TestCapacityUnlimited(t *testing.T) {
	store := newTestStore(0) // 0 = unlimited
	defer store.Close()

	// Should accept any amount of data
	bigData := make([]byte, 1024*1024) // 1MB
	err := store.Put("big", bigData, 5*time.Second)
	if err != nil {
		t.Fatalf("unlimited store should accept any size: %v", err)
	}
}

func TestCapacityFreedAfterExpiration(t *testing.T) {
	store := newTestStore(capacityFor(10, "temp"))
	defer store.Close()

	store.Put("temp", []byte("1234567890"), 50*time.Millisecond) // fills capacity
	time.Sleep(100 * time.Millisecond)

	// Manually trigger cleanup (don't wait for the 30s worker)
	store.cleanupExpired()

	// Capacity should be freed
	err := store.Put("new", []byte("1234567890"), 5*time.Second)
	if err != nil {
		t.Fatalf("write should succeed after expired data is cleaned up: %v", err)
	}
}

func TestCapacityTracksOverwrites(t *testing.T) {
	store := newTestStore(capacityFor(20, "a", "b"))
	defer store.Close()

	store.Put("a", []byte("1234567890"), 5*time.Second) // 10 bytes
	store.Put("a", []byte("12345"), 5*time.Second)      // shrinks to 5 bytes

	// Should have 15 bytes free, so this 15-byte write should succeed
	err := store.Put("b", []byte("123456789012345"), 5*time.Second)
	if err != nil {
		t.Fatalf("write should succeed after overwrite freed space: %v", err)
	}
}

// --- Concurrency tests ---

func TestConcurrentReadWrite(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	var wg sync.WaitGroup
	const goroutines = 50
	const iterations = 100

	// Concurrent writers
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				key := "key"
				store.Put(key, []byte("data"), 5*time.Second)
			}
		}(i)
	}

	// Concurrent readers
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				store.Get("key")
				store.GetWithMetadata("key")
				store.ScanPage("", "", 0)
			}
		}()
	}

	wg.Wait()
}

func TestConcurrentReadWithExpiration(t *testing.T) {
	store := newTestStore(0)
	defer store.Close()

	// Write keys that will expire during concurrent reads
	for i := 0; i < 100; i++ {
		store.Put("key", []byte("data"), 10*time.Millisecond)
	}

	var wg sync.WaitGroup
	const goroutines = 50

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				store.Get("key")
				store.GetWithMetadata("key")
			}
		}()
	}

	wg.Wait()
	// If we get here without a race detector panic, the fix for #8 is working
}

// TestPutAfterCloseIsRefused covers #177: what Put does on a closed store was
// undefined. It stored the entry, which nothing would ever sweep.
func TestPutAfterCloseIsRefused(t *testing.T) {
	store := NewMemoryStore(1024)
	if err := store.Put("before-close", []byte("kept"), time.Minute); err != nil {
		t.Fatal(err)
	}
	store.Close()
	store.Close() // a second Close is harmless

	for _, key := range []string{"after-close", "before-close"} {
		if err := store.Put(key, []byte("refused"), time.Minute); !errors.Is(err, ErrStoreClosed) {
			t.Fatalf("Put(%q) after Close = %v, want ErrStoreClosed", key, err)
		}
	}
	if _, exists := store.Get("after-close"); exists {
		t.Fatal("a write after Close was stored")
	}
	if value, exists := store.Get("before-close"); !exists || string(value) != "kept" {
		t.Fatalf("entry written before Close reads %q, exists %t; want it unchanged", value, exists)
	}
	if store.currentBytes != entryCharge("before-close", len("kept")) {
		t.Fatalf("refused writes changed the accounted bytes to %d", store.currentBytes)
	}
}

// TestPutRefusesNonPositiveTTL covers #177: Put took any TTL. With zero or a
// negative one it stored an entry that was expired on arrival: no read
// returned it, it counted against capacity until the next sweep, a stream
// subscriber was told of a put, and an overwrite made a live key vanish.
// Every caller in the node clamps the TTL first; the store now refuses the
// write itself and changes nothing.
func TestPutRefusesNonPositiveTTL(t *testing.T) {
	store := newMemoryStoreWithoutWorker(0)
	defer store.Close()
	if err := store.Put("live", []byte("kept"), time.Minute); err != nil {
		t.Fatal(err)
	}
	_, subscription, err := store.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Close()
	accountedBytesBefore := store.currentBytes

	for _, refusedTTL := range []time.Duration{0, -time.Nanosecond, -time.Hour} {
		for _, key := range []string{"new-key", "live"} {
			if err := store.Put(key, []byte("refused"), refusedTTL); !errors.Is(err, ErrInvalidTTL) {
				t.Errorf("Put(%q) with TTL %v = %v, want ErrInvalidTTL", key, refusedTTL, err)
			}
		}
	}

	if value, exists := store.Get("live"); !exists || string(value) != "kept" {
		t.Errorf("live entry reads %q, exists %t after refused overwrites; want it unchanged", value, exists)
	}
	if entryCount, heapLength := len(store.data), len(store.expiryHeap); entryCount != 1 || heapLength != 1 {
		t.Errorf("store holds %d entries and %d heap slots after refused writes, want 1 and 1", entryCount, heapLength)
	}
	if store.currentBytes != accountedBytesBefore {
		t.Errorf("refused writes changed the accounted bytes from %d to %d", accountedBytesBefore, store.currentBytes)
	}
	select {
	case event := <-subscription.Events():
		t.Errorf("a refused write was published to the stream: %+v", event)
	default:
	}

	if err := store.Put("shortest", []byte("accepted"), time.Nanosecond); err != nil {
		t.Fatalf("Put with the smallest positive TTL = %v, want it accepted", err)
	}
}
