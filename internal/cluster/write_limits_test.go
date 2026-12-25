package cluster

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"sopholeth/internal/gossip"
	"sopholeth/internal/storage"
)

type writeObserver struct {
	forwarded []*gossip.Message
}

func (o *writeObserver) BroadcastToChildren(m *gossip.Message) { o.forwarded = append(o.forwarded, m) }

func TestConfiguredWriteLimits(t *testing.T) {
	cn := NewClusterNode("local", "localhost", 0, 8080, 1, 0, time.Second, "", "default")
	t.Cleanup(cn.store.(*storage.MemoryStore).Close)
	limits := WriteLimits{MaxValueBytes: 8, MaxKeyBytes: 16, MinTTLSeconds: 600, MaxTTLSeconds: 3600}
	if err := cn.SetWriteLimits(limits); err != nil {
		t.Fatal(err)
	}
	o := &writeObserver{}
	cn.SetChildBroadcaster(o)

	// Rejections must have no storage, forwarding, or dedup side effects. An
	// ACK is queued only after a successful store, so no store means no ACK.
	for _, tc := range []struct {
		key  string
		data []byte
		want error
	}{
		{"value-limit", make([]byte, 9), ErrValueTooLarge},
		{strings.Repeat("k", 17), nil, ErrKeyTooLong},
	} {
		if err := cn.Put(context.Background(), tc.key, tc.data, time.Hour); !errors.Is(err, tc.want) {
			t.Fatalf("local admission: %v, want %v", err, tc.want)
		}
		msg := &gossip.Message{Type: gossip.MessageTypePut, From: "stranger", Key: tc.key, Data: tc.data, TTL: 3600, MessageID: "retry-" + tc.key}
		beforeForward := len(o.forwarded)
		if err := cn.HandleGossipMessage(msg); !errors.Is(err, tc.want) {
			t.Fatalf("peer admission: %v, want %v", err, tc.want)
		}
		if _, exists := cn.Get(tc.key); exists || len(o.forwarded) != beforeForward || len(cn.pendingWrites) != 0 {
			t.Fatal("rejected write produced side effects")
		}
		msg.Key, msg.Data = "corrected", []byte("valid")
		if err := cn.HandleGossipMessage(msg); err != nil {
			t.Fatal(err)
		}
		if _, exists := cn.Get("corrected"); !exists || len(o.forwarded) != beforeForward+1 {
			t.Fatal("rejection poisoned retry dedup")
		}
	}

	// Apply custom bounds to local and peer writes, with no duration overflow.
	for i, seconds := range []int{-1, 1800, math.MaxInt} {
		want := time.Duration(min(max(seconds, 600), 3600)) * time.Second
		key := fmt.Sprintf("ttl-%d", i)
		msg := &gossip.Message{Type: gossip.MessageTypePut, From: "stranger", Key: key, Data: []byte("12345678"), TTL: seconds, MessageID: key}
		if err := cn.HandleGossipMessage(msg); err != nil {
			t.Fatal(err)
		}
		_, _, ttl, exists := cn.GetWithMetadata(key)
		if !exists || ttl != want || o.forwarded[len(o.forwarded)-1].TTL != int(want/time.Second) || msg.TTL != seconds {
			t.Fatalf("stored/forwarded TTL mismatch for %d seconds", seconds)
		}
		localTTL := time.Duration(seconds) * time.Second
		if seconds == math.MaxInt {
			localTTL = time.Duration(math.MaxInt64)
		}
		if err := cn.Put(context.Background(), key, msg.Data, localTTL); err != nil {
			t.Fatal(err)
		}
		_, _, ttl, _ = cn.GetWithMetadata(key)
		if ttl != want {
			t.Fatalf("local TTL = %s, want %s", ttl, want)
		}
	}
}

func TestWriteLimitConfiguration(t *testing.T) {
	cn := NewClusterNode("local", "localhost", 0, 8080, 1, 0, time.Second, "", "default")
	t.Cleanup(cn.store.(*storage.MemoryStore).Close)
	original := cn.WriteLimits()
	for _, invalid := range []WriteLimits{
		{0, 1024, 300, 86400}, {102400, -1, 300, 86400},
		{102400, 1024, 300, 299}, {102400, 1024, 600, 300},
	} {
		if err := cn.SetWriteLimits(invalid); err == nil || cn.WriteLimits() != original {
			t.Fatalf("invalid policy accepted or partially applied: %+v", invalid)
		}
	}
	original.MinTTLSeconds = 1
	if err := cn.SetWriteLimits(original); err != nil {
		t.Fatal(err)
	}
	if cn.WriteLimits().MinTTLSeconds != 300 {
		t.Fatal("protocol TTL floor bypassed")
	}
}

// TestMalformedPeerMessagesHaveNoSideEffects covers #177 at the entry every
// peer message passes, HTTP gossip and WebSocket alike: a refused message is
// not stored, not fanned out to children, and does not mark its ID seen.
func TestMalformedPeerMessagesHaveNoSideEffects(t *testing.T) {
	clusterNode := NewClusterNode("local", "localhost", 0, 8080, 1, 0, time.Second, "", "default")
	t.Cleanup(clusterNode.store.(*storage.MemoryStore).Close)
	observer := &writeObserver{}
	clusterNode.SetChildBroadcaster(observer)
	limits := clusterNode.WriteLimits()
	overlongMessageID := strings.Repeat("m", limits.MaxMessageIDBytes()+1)
	overlongNodeID := gossip.NodeID(strings.Repeat("n", GossipEnvelopeBytes+1))

	for name, malformed := range map[string]*gossip.Message{
		"PUT without a message ID":        {Type: gossip.MessageTypePut, From: "stranger", Key: "refused", Data: []byte("v")},
		"PUT with an overlong message ID": {Type: gossip.MessageTypePut, From: "stranger", Key: "refused", Data: []byte("v"), MessageID: overlongMessageID},
		"PUT without a key":               {Type: gossip.MessageTypePut, From: "stranger", Data: []byte("v"), MessageID: "shared-id"},
		"PUT from an overlong node ID":    {Type: gossip.MessageTypePut, From: overlongNodeID, Key: "refused", Data: []byte("v"), MessageID: "shared-id"},
		"SYNC with an overlong peer record": {Type: gossip.MessageTypeSync, From: "stranger", MessageID: "sync-id",
			NodeInfo: &gossip.Node{ID: "advertised", Address: strings.Repeat("a", GossipEnvelopeBytes), HTTPPort: 8080, Enclave: "default"}},
	} {
		if err := clusterNode.HandleGossipMessage(malformed); !errors.Is(err, ErrMalformedMessage) {
			t.Fatalf("%s: error = %v, want ErrMalformedMessage", name, err)
		}
		_, storedUnderKey := clusterNode.Get("refused")
		_, storedUnderEmptyKey := clusterNode.Get("")
		if storedUnderKey || storedUnderEmptyKey || len(observer.forwarded) != 0 || len(clusterNode.Topology()) != 0 {
			t.Fatalf("%s: refused message had side effects", name)
		}
	}

	// A refusal comes before the dedup cache: the ID two refused PUTs carried
	// is still new.
	if err := clusterNode.HandleGossipMessage(&gossip.Message{
		Type: gossip.MessageTypePut, From: "stranger", Key: "accepted", Data: []byte("v"), TTL: 300, MessageID: "shared-id",
	}); err != nil {
		t.Fatal(err)
	}
	if _, stored := clusterNode.Get("accepted"); !stored || len(observer.forwarded) != 1 {
		t.Fatal("a refused message marked its ID seen")
	}

	// At the bounds, a message is accepted.
	atBounds := &gossip.Message{
		Type: gossip.MessageTypePut, From: gossip.NodeID(strings.Repeat("n", GossipEnvelopeBytes)),
		Key: "at-bounds", Data: []byte("v"), TTL: 300, MessageID: strings.Repeat("m", limits.MaxMessageIDBytes()),
	}
	if err := clusterNode.HandleGossipMessage(atBounds); err != nil {
		t.Fatalf("message at the bounds: %v", err)
	}
}

// TestClusterEntryPointsRefuseKeys covers #171 at the two functions every
// write passes: Put (HTTP PUT and MCP store) and HandleGossipMessage (HTTP
// gossip and both directions of a WebSocket attachment). It includes the
// keys no JSON transport can deliver, invalid UTF-8 above all, which the
// tests in cmd/server cannot send by MCP, gossip or WebSocket.
func TestClusterEntryPointsRefuseKeys(t *testing.T) {
	clusterNode := NewClusterNode("local", "localhost", 0, 8080, 1, 0, time.Second, "", "default")
	t.Cleanup(clusterNode.store.(*storage.MemoryStore).Close)
	observer := &writeObserver{}
	clusterNode.SetChildBroadcaster(observer)

	for name, refused := range map[string]struct {
		key      string
		wantText string
	}{
		"empty":                     {"", `invalid key: a key must not be empty`},
		"slash in the middle":       {"project-x/task", `invalid key: a key must not contain "/"`},
		"leading slash":             {"/task", `invalid key: a key must not contain "/"`},
		"trailing slash":            {"task/", `invalid key: a key must not contain "/"`},
		"only a slash":              {"/", `invalid key: a key must not contain "/"`},
		"dot segments with a slash": {"../task", `invalid key: a key must not contain "/"`},
		"dot":                       {".", `invalid key: a key must not be "." or ".."`},
		"dot dot":                   {"..", `invalid key: a key must not be "." or ".."`},
		"invalid UTF-8 byte":        {"bad\xffkey", `invalid key: a key must be valid UTF-8`},
		"truncated UTF-8 sequence":  {"bad\xc3", `invalid key: a key must be valid UTF-8`},
		"UTF-16 surrogate in UTF-8": {"sur\xed\xa0\x80", `invalid key: a key must be valid UTF-8`},
	} {
		if err := CheckKey(refused.key); !errors.Is(err, ErrInvalidKey) || err.Error() != refused.wantText {
			t.Errorf("%s: CheckKey = %v, want %q", name, err, refused.wantText)
		}
		if err := clusterNode.ValidateKey(refused.key); !errors.Is(err, ErrInvalidKey) || err.Error() != refused.wantText {
			t.Errorf("%s: ValidateKey = %v, want %q", name, err, refused.wantText)
		}
		if err := clusterNode.Put(context.Background(), refused.key, []byte("v"), time.Hour); !errors.Is(err, ErrInvalidKey) || err.Error() != refused.wantText {
			t.Errorf("%s: Put = %v, want %q", name, err, refused.wantText)
		}
		messageID := "refused-" + name
		err := clusterNode.HandleGossipMessage(&gossip.Message{
			Type: gossip.MessageTypePut, From: "stranger", Key: refused.key, Data: []byte("v"), TTL: 300, MessageID: messageID,
		})
		if !errors.Is(err, ErrMalformedMessage) || !errors.Is(err, ErrInvalidKey) || err.Error() != "malformed gossip message: "+refused.wantText {
			t.Errorf("%s: HandleGossipMessage = %v, want a malformed message with %q", name, err, refused.wantText)
		}
		if _, stored := clusterNode.Get(refused.key); stored || len(clusterNode.ScanPage("", "", 10)) != 0 || len(observer.forwarded) != 0 {
			t.Errorf("%s: a refused key was stored or fanned out", name)
		}
		if clusterNode.protocol.MarkSeen(messageID) {
			t.Errorf("%s: a refused PUT marked its message ID seen", name)
		}
	}

	// The rule is about reachability, not taste: these are kept as given.
	for _, accepted := range []string{
		"plain", "project-x:task-42", "two words", "100%", "a%2Fb", "a+b", "what?now", "issue#171", `back\slash`,
		"a..b", ".hidden", "...", "café-☃", "nul\x00byte", "line\r\nbreak", "already�replaced",
	} {
		if err := CheckKey(accepted); err != nil {
			t.Errorf("CheckKey(%q) = %v, want it accepted", accepted, err)
		}
		if err := clusterNode.Put(context.Background(), accepted, []byte("v"), time.Hour); err != nil {
			t.Errorf("Put(%q) = %v", accepted, err)
		}
		if _, stored := clusterNode.Get(accepted); !stored {
			t.Errorf("key %q was not stored exactly as given", accepted)
		}
	}

	// Length is still its own refusal, checked before the rule, so an
	// overlong key of any content is told its size.
	overlongSlashes := strings.Repeat("/", clusterNode.WriteLimits().MaxKeyBytes+1)
	if err := clusterNode.ValidateKey(overlongSlashes); !errors.Is(err, ErrKeyTooLong) {
		t.Errorf("overlong key: ValidateKey = %v, want ErrKeyTooLong", err)
	}

	// Only a PUT writes under its key. An ACK names the key of the write it
	// answers and is not refused for it.
	if err := clusterNode.HandleGossipMessage(&gossip.Message{
		Type: gossip.MessageTypeAck, From: "stranger", Key: "project-x/task", MessageID: "ack-for-an-old-write",
	}); errors.Is(err, ErrMalformedMessage) {
		t.Errorf("an ACK was refused for its key: %v", err)
	}
}
