package storage

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"sopholeth/internal/logging"
)

// The expiry half of the opacity canary (#183). The node-level canary in
// cmd/server cannot make a value expire: the shortest TTL a node accepts is
// 300 seconds and its store runs on the wall clock. This test runs the same
// check where the clock can be set. From docs/core-principles.md:
//
//	"Stored values must not be written to logs or metrics."
//
// and from docs/api.md, on the stream:
//
//	"| `expire` | `node`, `key`, `revision` | Cleanup removed this
//	revision. ..."
//
// Values that each carry a random marker expire and are removed by each
// path that removes an expired entry: the background sweep, and the reclaim
// a write to a full store does. The test captures every log line at debug
// level and every event a stream subscriber is sent, and fails if a marker
// appears in a log line or in an `expire` event, or if an `expire` event
// carries anything but the key and the revision. A `put` event does carry
// the value, as documented, and the test checks that it does, so it cannot
// pass because the subscriber saw nothing.

// lockedLogBuffer collects log output from any goroutine.
type lockedLogBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (captured *lockedLogBuffer) Write(line []byte) (int, error) {
	captured.mutex.Lock()
	defer captured.mutex.Unlock()
	return captured.buffer.Write(line)
}

func (captured *lockedLogBuffer) String() string {
	captured.mutex.Lock()
	defer captured.mutex.Unlock()
	return captured.buffer.String()
}

// markedValue returns a value that is one random marker, and the forms a
// careless log line or event field would carry it in: the bytes, hex, and
// base64 without the final group, which depends on what follows.
func markedValue(t *testing.T) (value []byte, leakForms map[string]string) {
	t.Helper()
	randomBytes := make([]byte, 16)
	if _, err := rand.Read(randomBytes); err != nil {
		t.Fatal(err)
	}
	marker := "canary" + hex.EncodeToString(randomBytes) + "yranac"
	encoded := base64.StdEncoding.EncodeToString([]byte(marker))
	return []byte(marker), map[string]string{
		"raw":    marker,
		"hex":    hex.EncodeToString([]byte(marker)),
		"base64": encoded[:len(encoded)-4],
	}
}

func TestExpiredValuesStayOutOfLogsAndExpireEvents(t *testing.T) {
	capturedLogs := &lockedLogBuffer{}
	previousOutput, previousFlags := log.Writer(), log.Flags()
	t.Setenv("NODE_LOG_LEVEL", "debug")
	logging.Init()
	log.SetOutput(capturedLogs)
	t.Cleanup(func() {
		_ = os.Setenv("NODE_LOG_LEVEL", "info")
		logging.Init()
		log.SetOutput(previousOutput)
		log.SetFlags(previousFlags)
	})

	sweptValue, sweptForms := markedValue(t)
	overwrittenValue, overwrittenForms := markedValue(t)
	reclaimedValue, reclaimedForms := markedValue(t)
	replacementValue, replacementForms := markedValue(t)
	everyLeakForm := map[string]map[string]string{
		"the value the sweep removed":                  sweptForms,
		"the value overwritten before the sweep":       overwrittenForms,
		"the value a write to a full store reclaimed":  reclaimedForms,
		"the value written over the reclaimed entries": replacementForms,
	}

	// Room for exactly two entries, so the third write has to reclaim.
	entryBytes := entryCharge("swept-key-0000", len(sweptValue))
	store := newMemoryStoreWithoutWorker(2 * entryBytes)
	defer store.Close()
	currentTime := time.Unix(1_700_000_000, 0)
	store.now = func() time.Time { return currentTime }
	_, subscription, err := store.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Close()

	mustPut := func(key string, value []byte, lifetime time.Duration) {
		t.Helper()
		if err := store.Put(key, value, lifetime); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}

	// The background sweep: one value expires as written, one after an
	// overwrite. cleanupExpired is what the sweeper's ticker runs.
	mustPut("swept-key-0000", sweptValue, time.Minute)
	mustPut("swept-key-0001", overwrittenValue, time.Hour)
	mustPut("swept-key-0001", sweptValue, time.Minute)
	currentTime = currentTime.Add(time.Minute)
	store.cleanupExpired()

	// The write-path reclaim: the store is full of expired entries the
	// sweeper has not reached, and a write frees them itself.
	mustPut("swept-key-0002", reclaimedValue, time.Minute)
	mustPut("swept-key-0003", reclaimedValue, time.Minute)
	if err := store.Put("swept-key-0004", replacementValue, time.Minute); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("a write to a store full of live entries returned %v, want ErrStoreFull", err)
	}
	currentTime = currentTime.Add(time.Minute)
	mustPut("swept-key-0004", replacementValue, time.Minute)
	// The write reclaimed only the room it needed; the sweep takes the rest.
	store.cleanupExpired()

	logging.Debug("expiry canary: the log capture is live")

	var putEvents, expireEvents []Event
	for draining := true; draining; {
		select {
		case event := <-subscription.Events():
			switch event.Kind {
			case "put":
				putEvents = append(putEvents, event)
			case "expire":
				expireEvents = append(expireEvents, event)
			default:
				t.Fatalf("unexpected stream event kind %q", event.Kind)
			}
		default:
			draining = false
		}
	}

	// Six accepted writes, each previewed; four entries removed, three by
	// the sweep and one by the reclaim.
	if len(putEvents) != 6 || len(expireEvents) != 4 {
		t.Fatalf("the subscriber was sent %d put and %d expire events, want 6 and 4", len(putEvents), len(expireEvents))
	}
	previewed := make(map[string]bool)
	for _, event := range putEvents {
		previewed[string(event.Entry.Payload)] = true
	}
	for _, value := range [][]byte{sweptValue, overwrittenValue, reclaimedValue, replacementValue} {
		if !previewed[string(value)] {
			t.Errorf("no put event previewed one of the written values; the check on expire events would pass whatever they carried")
		}
	}
	removedKeys := make(map[string]bool)
	for _, event := range expireEvents {
		removedKeys[event.Entry.Key] = true
		entry := event.Entry
		if entry.Payload != nil || entry.Truncated || entry.Size != 0 || entry.TTLSeconds != 0 || !entry.WrittenAt.IsZero() || !entry.ExpiresAt.IsZero() {
			t.Errorf("the expire event for %s carries more than the key and the revision docs/api.md lists: %+v", entry.Key, entry)
		}
		if event.Entry.Revision == 0 {
			t.Errorf("the expire event for %s has no revision", event.Entry.Key)
		}
		eventJSON, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		expectNoMarker(t, fmt.Sprintf("the expire event for %s", event.Entry.Key), string(eventJSON)+fmt.Sprintf("%+v", event), everyLeakForm)
	}
	for _, key := range []string{"swept-key-0000", "swept-key-0001", "swept-key-0002", "swept-key-0003"} {
		if !removedKeys[key] {
			t.Errorf("no expire event for %s; removed keys: %v", key, removedKeys)
		}
	}

	logText := capturedLogs.String()
	if !strings.Contains(logText, "the log capture is live") {
		t.Errorf("the log capture recorded nothing; the log check would pass whatever the store logged")
	}
	expectNoMarker(t, "the log at debug level", logText, everyLeakForm)
}

func expectNoMarker(t *testing.T, sinkName, text string, everyLeakForm map[string]map[string]string) {
	t.Helper()
	for valueName, leakForms := range everyLeakForm {
		for formName, form := range leakForms {
			if strings.Contains(text, form) {
				t.Errorf("%s appears (%s) in %s; a stored value must not be written to logs, and an expire event carries the key and revision only", valueName, formName, sinkName)
			}
		}
	}
}
