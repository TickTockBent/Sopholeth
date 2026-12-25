package storage

import (
	"bytes"
	"testing"
	"time"
)

// These tests pin the store's half of the local-lifetime contract (#183)
// on an injected clock, to the nanosecond. The sentences they test against
// are quoted from docs/core-principles.md, "Mandatory local lifetimes".
// The existing TestTTLExpiration and TestOverwriteRefreshesTTL show the
// same behaviour on the wall clock with sleeps, which cannot place the
// boundary.

// expectLive fails unless every read path serves key with wantValue.
func expectLive(t *testing.T, store *MemoryStore, key string, wantValue []byte, moment string) {
	t.Helper()
	value, found := store.Get(key)
	if !found || !bytes.Equal(value, wantValue) {
		t.Fatalf("%s: Get(%q) = %q, found %t; want %q", moment, key, value, found, wantValue)
	}
	if _, _, _, found := store.GetWithMetadata(key); !found {
		t.Fatalf("%s: GetWithMetadata(%q) reports the key absent", moment, key)
	}
	if listed := store.ScanPage("", "", 0); len(listed) != 1 || listed[0] != key {
		t.Fatalf("%s: listing = %v, want [%s]", moment, listed, key)
	}
}

// expectGone fails if any read path still serves key.
func expectGone(t *testing.T, store *MemoryStore, key string, moment string) {
	t.Helper()
	if value, found := store.Get(key); found {
		t.Fatalf("%s: Get(%q) still returns %q", moment, key, value)
	}
	if _, _, _, found := store.GetWithMetadata(key); found {
		t.Fatalf("%s: GetWithMetadata(%q) still reports the key", moment, key)
	}
	if listed := store.ScanPage("", "", 0); len(listed) != 0 {
		t.Fatalf("%s: listing = %v, want it empty", moment, listed)
	}
}

// TestValueExpiresExactlyOneTTLAfterLocalAccept: "Every stored value has a
// TTL." and "Expired values disappear from reads and listings at local
// expiration." The lifetime runs from the store's own clock reading when it
// accepted the write, and reads and listings stop serving the value at that
// instant without waiting for background cleanup (the sweep runs every 30
// seconds of wall time; this test takes milliseconds).
func TestValueExpiresExactlyOneTTLAfterLocalAccept(t *testing.T) {
	store, clock := newClockStore(t)
	acceptedAt := time.Unix(0, clock.Load())
	const lifetime = 5 * time.Minute

	if err := store.Put("lifetime", []byte("value"), lifetime); err != nil {
		t.Fatal(err)
	}
	_, createdAt, originalTTL, _ := store.GetWithMetadata("lifetime")
	if !createdAt.Equal(acceptedAt) || originalTTL != lifetime {
		t.Fatalf("metadata: created %v with TTL %v, want %v and %v", createdAt, originalTTL, acceptedAt, lifetime)
	}

	clock.Store(acceptedAt.Add(lifetime - time.Nanosecond).UnixNano())
	expectLive(t, store, "lifetime", []byte("value"), "one nanosecond before expiry")

	clock.Store(acceptedAt.Add(lifetime).UnixNano())
	expectGone(t, store, "lifetime", "at accept time plus TTL")
}

// TestOverwriteStartsAFreshLifetime: "An overwrite is a new write with a
// fresh local lifetime." The new lifetime replaces the old one whichever is
// longer: an overwrite one nanosecond before expiry keeps the key alive for
// a whole new TTL, and an overwrite with a shorter TTL ends the key sooner
// than the first write would have.
func TestOverwriteStartsAFreshLifetime(t *testing.T) {
	t.Run("overwrite just before expiry", func(t *testing.T) {
		store, clock := newClockStore(t)
		firstAcceptedAt := time.Unix(0, clock.Load())
		const lifetime = 5 * time.Minute
		if err := store.Put("key", []byte("first"), lifetime); err != nil {
			t.Fatal(err)
		}

		overwrittenAt := firstAcceptedAt.Add(lifetime - time.Nanosecond)
		clock.Store(overwrittenAt.UnixNano())
		if err := store.Put("key", []byte("second"), lifetime); err != nil {
			t.Fatal(err)
		}
		_, createdAt, _, _ := store.GetWithMetadata("key")
		if !createdAt.Equal(overwrittenAt) {
			t.Fatalf("created %v after the overwrite, want the overwrite time %v", createdAt, overwrittenAt)
		}

		clock.Store(firstAcceptedAt.Add(lifetime).UnixNano())
		expectLive(t, store, "key", []byte("second"), "at the first write's deadline")

		clock.Store(overwrittenAt.Add(lifetime - time.Nanosecond).UnixNano())
		expectLive(t, store, "key", []byte("second"), "one nanosecond before the overwrite's deadline")

		clock.Store(overwrittenAt.Add(lifetime).UnixNano())
		expectGone(t, store, "key", "at the overwrite's deadline")
	})

	t.Run("overwrite with a shorter TTL", func(t *testing.T) {
		store, clock := newClockStore(t)
		firstAcceptedAt := time.Unix(0, clock.Load())
		if err := store.Put("key", []byte("first"), time.Hour); err != nil {
			t.Fatal(err)
		}

		overwrittenAt := firstAcceptedAt.Add(time.Minute)
		clock.Store(overwrittenAt.UnixNano())
		if err := store.Put("key", []byte("second"), 5*time.Minute); err != nil {
			t.Fatal(err)
		}

		clock.Store(overwrittenAt.Add(5 * time.Minute).UnixNano())
		expectGone(t, store, "key", "at the overwrite's deadline, long before the first write's")
	})
}

// TestReadsDoNotExtendALifetime: "The client API provides no DELETE
// operation and no separate TTL extension operation." Nothing but a write
// moves an entry's deadline: reading, listing and reading metadata any
// number of times leave it where the accept put it.
func TestReadsDoNotExtendALifetime(t *testing.T) {
	store, clock := newClockStore(t)
	acceptedAt := time.Unix(0, clock.Load())
	const lifetime = 5 * time.Minute
	if err := store.Put("key", []byte("value"), lifetime); err != nil {
		t.Fatal(err)
	}

	for elapsed := time.Minute; elapsed < lifetime; elapsed += time.Minute {
		clock.Store(acceptedAt.Add(elapsed).UnixNano())
		expectLive(t, store, "key", []byte("value"), elapsed.String()+" after accept")
		if _, createdAt, originalTTL, _ := store.GetWithMetadata("key"); !createdAt.Equal(acceptedAt) || originalTTL != lifetime {
			t.Fatalf("%v after accept: created %v with TTL %v, want them unchanged at %v and %v",
				elapsed, createdAt, originalTTL, acceptedAt, lifetime)
		}
	}

	clock.Store(acceptedAt.Add(lifetime).UnixNano())
	expectGone(t, store, "key", "at accept time plus TTL, after reads every minute")
}

// TestExpiryDoesNotDependOnPayloadContent: "Nodes store and replicate values
// as opaque bytes. They do not interpret values" (docs/core-principles.md,
// and #183's "expiry decisions do not interpret application payload
// meaning"). Values of one length and very different content, written at
// the same instant with the same TTL, are charged the same capacity, are
// all served until the same instant, are all gone at it, and are all
// removed by the same sweep. internal/cluster has the replication half
// (TestReplicationDoesNotDependOnPayloadContent).
func TestExpiryDoesNotDependOnPayloadContent(t *testing.T) {
	const (
		lifetime     = 5 * time.Minute
		payloadBytes = 96
	)
	// Keys of one length too, so each entry is charged the same.
	payloads := map[string][]byte{
		"payload-0": []byte("an ordinary sentence of text, nothing more"),
		"payload-1": []byte(`{"ttl":1,"ttl_seconds":0,"expires_at":"1970-01-01T00:00:00Z","delete":true}`),
		"payload-2": []byte(`<!doctype html><meta http-equiv="refresh" content="0"><b>markup</b>`),
		"payload-3": {}, // NUL bytes throughout, once padded
		"payload-4": []byte(`{"type":"PUT","key":"payload-0","ttl":86400,"hops":8,"message_id":"m"}`),
		"payload-5": []byte("payload-0\r\nX-TTL: 86400\r\nttl=0&expire=now"),
	}
	store := newMemoryStoreWithoutWorker(0)
	defer store.Close()
	acceptedAt := time.Unix(1_700_000_000, 0)
	currentTime := acceptedAt
	store.now = func() time.Time { return currentTime }

	var chargedPerEntry int64
	for key, content := range payloads {
		if len(content) > payloadBytes {
			t.Fatalf("%s is %d bytes, over the common length %d", key, len(content), payloadBytes)
		}
		payloads[key] = append(content, make([]byte, payloadBytes-len(content))...)
		bytesBefore := store.currentBytes
		if err := store.Put(key, payloads[key], lifetime); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
		charged := store.currentBytes - bytesBefore
		if chargedPerEntry == 0 {
			chargedPerEntry = charged
		}
		if charged != chargedPerEntry {
			t.Errorf("%s was charged %d bytes of capacity, another value of the same length %d", key, charged, chargedPerEntry)
		}
	}

	currentTime = acceptedAt.Add(lifetime - time.Nanosecond)
	for key, value := range payloads {
		held, heldSince, heldLifetime, found := store.GetWithMetadata(key)
		if !found || !bytes.Equal(held, value) {
			t.Errorf("%s is not served one nanosecond before the common deadline (found %t, %d bytes)", key, found, len(held))
		}
		if heldLifetime != lifetime || !heldSince.Equal(acceptedAt) {
			t.Errorf("%s is held for %v from %v, want %v from the common accept time %v", key, heldLifetime, heldSince, lifetime, acceptedAt)
		}
	}
	if listed := store.ScanPage("", "", 0); len(listed) != len(payloads) {
		t.Errorf("the listing has %d of %d keys one nanosecond before the common deadline: %v", len(listed), len(payloads), listed)
	}
	currentTime = acceptedAt.Add(lifetime)
	for key := range payloads {
		if _, found := store.Get(key); found {
			t.Errorf("%s is still served at the common deadline", key)
		}
	}
	if listed := store.ScanPage("", "", 0); len(listed) != 0 {
		t.Errorf("the listing still has %v at the common deadline", listed)
	}
	if removed := store.sweepExpired(0); removed != len(payloads) {
		t.Errorf("the sweep at the common deadline removed %d of %d entries; every value expires at the same instant whatever it holds", removed, len(payloads))
	}
	if store.currentBytes != 0 {
		t.Errorf("the store still charges %d bytes after every entry expired and was swept", store.currentBytes)
	}
}
