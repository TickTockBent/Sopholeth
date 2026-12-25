package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"sopholeth/internal/gossip"
)

// TestReplicationDoesNotDependOnPayloadContent guards the second line of
// #183's scope, "Routing/replication/expiry decisions do not interpret
// application payload meaning", against docs/core-principles.md:
//
//	"Nodes store and replicate values as opaque bytes. They do not
//	interpret values, assign schemas or ownership, or index application
//	content."
//
// Values of one length and very different content are written under the
// same conditions, as a client write on an origin and as a relayed copy on
// a relay above the fanout threshold. Everything a node decides for a write
// must come out the same for each: the answer, what it hands its store and
// for how long, how many peers it sends to, the TTL and hop count on the
// wire, the ACK, and the hand-off to attached children. The value itself
// must arrive byte for byte. internal/storage has the expiry half
// (TestExpiryDoesNotDependOnPayloadContent).
//
// A value's length is allowed to matter (the value cap, the store's
// capacity), which is why every value here has the same length.

// sameLengthPayloads returns values of payloadBytes bytes each whose
// content a node that looked inside could be tempted to act on.
func sameLengthPayloads(t *testing.T, payloadBytes int) map[string][]byte {
	t.Helper()
	gossipLookalike, err := json.Marshal(gossip.SimpleMessage{
		Type: string(gossip.MessageTypePut), From: "relay", To: "peer-1", Key: "another-key", Data: []byte("another value"),
		TTL: 1, Hops: gossip.MaxForwardHops, MessageID: "another-message",
	})
	if err != nil {
		t.Fatal(err)
	}
	contents := map[string][]byte{
		"plain text":            []byte("an ordinary sentence of text, nothing more"),
		"JSON":                  []byte(`{"owner":"nobody","schema":"v2","delete":true,"nested":{"list":[1,2,3]}}`),
		"HTML":                  []byte(`<!doctype html><script>fetch("/v1/keys")</script><b>markup</b>`),
		"NUL bytes":             {},
		"gossip PUT lookalike":  gossipLookalike,
		"gossip ACK lookalike":  []byte(`{"type":"ACK","from":"peer-0","to":"relay","message_id":"blind-relayed-0"}`),
		"key and TTL lookalike": []byte("blind-key-0\r\nX-TTL: 1\r\nttl=0&ttl_seconds=86400&hops=8"),
	}
	payloads := make(map[string][]byte, len(contents))
	for name, content := range contents {
		if len(content) > payloadBytes {
			t.Fatalf("the %s payload is %d bytes, over the common length %d", name, len(content), payloadBytes)
		}
		// Pad with NUL bytes: the all-NUL payload is then NUL throughout.
		payloads[name] = append(content, make([]byte, payloadBytes-len(content))...)
	}
	return payloads
}

// writeOutcome is everything a node decided for one write.
type writeOutcome struct {
	answer            string
	storeWrites       int
	storedLifetime    time.Duration
	heldLifetime      time.Duration
	peersSentTo       int
	wireTTLSeconds    int
	wireHops          int
	acknowledgements  int
	handedToChildren  int
	valueArrivedWhole bool
}

// putsReceivedForKey returns every PUT for key the peers received.
func putsReceivedForKey(peers []*recordingPeer, key string) []gossip.SimpleMessage {
	var received []gossip.SimpleMessage
	for _, peer := range peers {
		peer.mu.Lock()
		for _, message := range peer.messages {
			if message.Type == string(gossip.MessageTypePut) && message.Key == key {
				received = append(received, message)
			}
		}
		peer.mu.Unlock()
	}
	return received
}

// outcomeFor reads back what observed did with the one write to key.
// messageID is the write's ID when the test chose it, or empty to take it
// from the copies the peers received.
func (observed *observedRelay) outcomeFor(t *testing.T, key string, value []byte, messageID, answer string) writeOutcome {
	t.Helper()
	outcome := writeOutcome{answer: answer, valueArrivedWhole: true, wireTTLSeconds: -1, wireHops: -1}
	storeWrites := observed.store.putsFor(key)
	outcome.storeWrites = len(storeWrites)
	for _, storeWrite := range storeWrites {
		outcome.storedLifetime = storeWrite.lifetime
		outcome.valueArrivedWhole = outcome.valueArrivedWhole && storeWrite.value == string(value)
	}
	_, outcome.heldLifetime = localLifetime(t, observed.relay.node, key)
	held, _ := observed.relay.node.Get(key)
	outcome.valueArrivedWhole = outcome.valueArrivedWhole && bytes.Equal(held, value)

	sentToPeers := putsReceivedForKey(observed.peers, key)
	outcome.peersSentTo = len(sentToPeers)
	for sendIndex, sent := range sentToPeers {
		if sendIndex > 0 && (int(sent.TTL) != outcome.wireTTLSeconds || sent.Hops != outcome.wireHops) {
			t.Errorf("%s: the copies sent to peers differ in TTL or hops: %d/%d and %d/%d", key, outcome.wireTTLSeconds, outcome.wireHops, sent.TTL, sent.Hops)
		}
		outcome.wireTTLSeconds, outcome.wireHops, messageID = int(sent.TTL), sent.Hops, sent.MessageID
		outcome.valueArrivedWhole = outcome.valueArrivedWhole && bytes.Equal(sent.Data, value)
	}
	outcome.acknowledgements = totalReceived(observed.peers, gossip.MessageTypeAck, messageID)
	outcome.handedToChildren = observed.children.count(messageID)
	return outcome
}

func TestReplicationDoesNotDependOnPayloadContent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const payloadBytes = 160
	payloads := sameLengthPayloads(t, payloadBytes)

	expectSameOutcomes := func(t *testing.T, outcomes map[string]writeOutcome, want writeOutcome) {
		t.Helper()
		for payloadName, outcome := range outcomes {
			if outcome != want {
				t.Errorf("the %s payload: the node decided %+v, want %+v, the same as for every other %d-byte value", payloadName, outcome, want, payloadBytes)
			}
		}
	}

	t.Run("a relayed copy", func(t *testing.T) {
		observed := startObservedRelay(t, ctx)
		outcomes := make(map[string]writeOutcome)
		payloadIndex := 0
		for payloadName, value := range payloads {
			key := fmt.Sprintf("blind-key-%d", payloadIndex)
			messageID := fmt.Sprintf("blind-relayed-%d", payloadIndex)
			payloadIndex++
			status := postGossipPutWithHops(t, observed.relay, "peer-0", key, value, messageID, 2)
			observed.settle(t, 0, "after-"+messageID)
			outcomes[payloadName] = observed.outcomeFor(t, key, value, messageID, http.StatusText(status))
		}
		expectSameOutcomes(t, outcomes, writeOutcome{
			answer: "OK", storeWrites: 1, storedLifetime: 300 * time.Second, heldLifetime: 300 * time.Second,
			peersSentTo: observed.wantForwards, wireTTLSeconds: 300, wireHops: 3,
			acknowledgements: 1, handedToChildren: 1, valueArrivedWhole: true,
		})
	})

	t.Run("a client write", func(t *testing.T) {
		// Replication factor 1: the write is confirmed by the local store,
		// so Put returns without waiting for peers that never ACK.
		origin := newTestNode(t, "relay", "default", 1)
		store := recordStorePuts(origin.node)
		children := &childRecorder{}
		origin.node.SetChildBroadcaster(children)
		origin.start(t, ctx, nil)
		t.Cleanup(origin.stop)
		replicationPeers := gossip.FanoutThreshold + 2
		peers := make([]*recordingPeer, replicationPeers)
		for peerIndex := range peers {
			peers[peerIndex] = newRecordingPeer(t)
			registerFakePeer(t, origin, fmt.Sprintf("peer-%d", peerIndex), peers[peerIndex].port())
		}
		waitForPeers(t, origin, replicationPeers, time.Second)
		observed := &observedRelay{relay: origin, store: store, children: children, peers: peers, wantForwards: expectedFanout(replicationPeers)}

		outcomes := make(map[string]writeOutcome)
		payloadIndex := 0
		for payloadName, value := range payloads {
			key := fmt.Sprintf("blind-key-%d", payloadIndex)
			payloadIndex++
			answer := "accepted"
			if err := origin.node.Put(ctx, key, value, 10*time.Minute); err != nil {
				answer = err.Error()
			}
			waitUntil(t, 5*time.Second, "the write of the "+payloadName+" payload reaches its peers", func() bool {
				return len(putsReceivedForKey(peers, key)) >= observed.wantForwards
			})
			observed.settle(t, 0, fmt.Sprintf("after-blind-client-write-%d", payloadIndex))
			outcomes[payloadName] = observed.outcomeFor(t, key, value, "", answer)
		}
		// The recording peers store nothing and send no ACK, and an origin
		// does not ACK itself.
		expectSameOutcomes(t, outcomes, writeOutcome{
			answer: "accepted", storeWrites: 1, storedLifetime: 10 * time.Minute, heldLifetime: 10 * time.Minute,
			peersSentTo: observed.wantForwards, wireTTLSeconds: 600, wireHops: 0,
			acknowledgements: 0, handedToChildren: 1, valueArrivedWhole: true,
		})
	})
}
