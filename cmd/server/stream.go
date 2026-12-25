package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"sopholeth/internal/storage"
)

const streamWriteTimeout = 5 * time.Second

// Stream slots (#218).
//
// A node serves at most NODE_STREAM_SUBSCRIBERS streams at once; the store
// holds that limit and this file reads it from there. On top of it, one
// client may hold at most streamSlotsPerClient of them, so that a node
// reached without a proxy cannot have every slot taken from one address.
// The share is derived, not configured: a quarter of the node's slots, and
// never fewer than streamMinSlotsPerClient, so that a page reload, whose new
// stream can open before the old one has closed, is not refused on a node
// with few slots.
//
// A client is what the rate limiter calls one (SecurityMiddleware.ClientKey:
// one IPv4 address or one IPv6 /64, taken from forwarding headers only
// behind a trusted proxy). Clients behind one address share its slots, as
// they share its rate limit. Nothing is remembered about a client once its
// streams are closed.
const (
	streamClientShareDivisor = 4
	streamMinSlotsPerClient  = 2
)

var errStreamClientLimit = errors.New("stream connection limit reached for this client")

// streamSlotsPerClient is how many of nodeLimit stream slots one client may
// hold.
func streamSlotsPerClient(nodeLimit int) int {
	return max(streamMinSlotsPerClient, nodeLimit/streamClientShareDivisor)
}

// streamSlots counts open streams, in total and per client. The zero value
// is ready to use.
type streamSlots struct {
	mutex          sync.Mutex
	active         int
	activeByClient map[netip.Prefix]int
}

// acquire takes one slot for clientKey, or says which limit refused it:
// errStreamClientLimit when the client holds its share, storage.ErrStreamLimit
// when the node is full. Every successful acquire must be paired with one
// release for the same client.
func (slots *streamSlots) acquire(clientKey netip.Prefix, nodeLimit int) error {
	slots.mutex.Lock()
	defer slots.mutex.Unlock()
	if slots.activeByClient[clientKey] >= streamSlotsPerClient(nodeLimit) {
		return errStreamClientLimit
	}
	if slots.active >= nodeLimit {
		return storage.ErrStreamLimit
	}
	if slots.activeByClient == nil {
		slots.activeByClient = make(map[netip.Prefix]int)
	}
	slots.active++
	slots.activeByClient[clientKey]++
	return nil
}

// release returns a slot taken by acquire. A client's entry is deleted when
// its last stream closes, so the map holds only clients with a stream open
// and never more entries than the node has slots.
func (slots *streamSlots) release(clientKey netip.Prefix) {
	slots.mutex.Lock()
	defer slots.mutex.Unlock()
	slots.active--
	if slots.activeByClient[clientKey] <= 1 {
		delete(slots.activeByClient, clientKey)
	} else {
		slots.activeByClient[clientKey]--
	}
}

func (s *HTTPServer) streamHandler(w http.ResponseWriter, r *http.Request) {
	if s.streamDisabled {
		http.Error(w, "stream disabled on this node", http.StatusNotFound)
		return
	}
	clientKey := s.securityMW.ClientKey(r)
	if err := s.streamSlots.acquire(clientKey, s.clusterNode.StreamSubscriberLimit()); err != nil {
		w.Header().Set("Retry-After", "5")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	// Deferred at once, so the slot comes back on every way out of the
	// handler, a panic included.
	defer s.streamSlots.release(clientKey)
	snapshot, sub, err := s.clusterNode.Subscribe()
	if err != nil {
		w.Header().Set("Retry-After", "5")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	defer sub.Close()
	controller := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	// No event IDs: reconnect always starts a new snapshot, never replays history.
	write := func(kind string, data any) error {
		body, err := json.Marshal(data)
		if err != nil {
			return err
		}
		if err := controller.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, body); err != nil {
			return err
		}
		return controller.Flush()
	}
	defer controller.SetWriteDeadline(time.Time{})
	if err := write("snapshot", struct {
		storage.Snapshot
		Node    string `json:"node"`
		Enclave string `json:"enclave"`
	}{snapshot, s.nodeID, s.clusterNode.Enclave()}); err != nil {
		return
	}
	snapshot.Entries = nil
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		// Prioritize overflow/shutdown over draining an obsolete queue.
		select {
		case <-sub.Done():
			return
		default:
		}
		select {
		case <-r.Context().Done():
			return
		case <-s.streamDone:
			return
		case <-sub.Done():
			return
		case event := <-sub.Events():
			var body any
			if event.Kind == "put" {
				body = map[string]any{"entry": event.Entry, "node": s.nodeID, "now": time.Now()}
			} else {
				body = map[string]any{"key": event.Entry.Key, "revision": strconv.FormatUint(event.Entry.Revision, 10), "node": s.nodeID}
			}
			if err := write(event.Kind, body); err != nil {
				return
			}
		case <-keepalive.C:
			if err := write("clock", map[string]any{"now": time.Now()}); err != nil {
				return
			}
		}
	}
}
