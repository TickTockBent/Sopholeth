package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"sopholeth/internal/gossip"
	"sopholeth/internal/tree"
)

// TestDuplicateAndDelayedWritesDownTheWebSocketPipe is the WebSocket half of
// internal/cluster/stale_message_test.go (#183). A transient's only source
// of values is its parent's pipe, so its store shows what the parent sent
// down it. From docs/architecture.md, "Duplicates and late copies":
//
//	"any later copy is recognized and dropped: it is not stored again,
//	ACKed or forwarded."
//
//	"Two writes to one key have no order: an older write's copy can still
//	reach a node after a newer write."
//
// The substrate receives an overwrite, then the original it replaced, an
// hour older by its writer's stamp, then a second copy of the overwrite.
// It sends the first two down the pipe and not the duplicate: a second
// child that only records frames shows what the pipe carried. The transient
// stores the two in that order, so it ends holding the original: the last
// write delivered wins on the pipe as it does over HTTP gossip. That is the
// documented behaviour, not a defect, and it implies no global order of
// writes.
func TestDuplicateAndDelayedWritesDownTheWebSocketPipe(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrate := startMatrixSubstrates(t, tree.Options{MaxChildren: tree.DefaultMaxChildren}, "stale-substrate")[0]
	transient := startMatrixTransient(t, "stale-transient", nil, 0)
	transient.attachTo(t, substrate)
	// The transient drops a duplicate frame itself, so its store cannot
	// show whether the substrate sent one. This child keeps every frame.
	frameObserver := attachSigningChild(t, substrate.seedAddress(), "", "stale-frame-observer")
	observedFrames := make(chan string, 16)
	frameObserver.OnMessage(func(message *gossip.Message) {
		if message.Type == gossip.MessageTypePut {
			observedFrames <- message.MessageID + " " + message.Key + "=" + string(message.Data)
		}
	})
	_, transientStore, err := transient.clusterNode.Subscribe()
	if err != nil {
		t.Fatalf("subscribe to the transient's store: %v", err)
	}
	defer transientStore.Close()

	deliverToSubstrate := func(messageID, key, value string, stampedAt time.Time) {
		t.Helper()
		body, err := json.Marshal(gossip.SimpleMessage{
			Type: string(gossip.MessageTypePut), From: "stale-stranger", Key: key, Data: []byte(value), TTL: 600,
			Timestamp: stampedAt.Unix(), MessageID: messageID,
		})
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.Post(substrate.baseURL+"/v1/gossip/message", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("deliver %s: %v", messageID, err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("deliver %s: status %d, want 200", messageID, response.StatusCode)
		}
	}

	writtenAt := time.Now()
	deliverToSubstrate("pipe-overwrite", "pipe-contested-key", "overwrite", writtenAt)
	deliverToSubstrate("pipe-original", "pipe-contested-key", "original", writtenAt.Add(-time.Hour))
	deliverToSubstrate("pipe-overwrite", "pipe-contested-key", "overwrite", writtenAt)
	// The pipe carries frames in order, so once the transient holds this
	// write it has handled every frame sent before it.
	deliverToSubstrate("pipe-sentinel", "pipe-sentinel-key", "sentinel", writtenAt)
	waitForStoredValue(t, transient.nodeID, transient.clusterNode, "pipe-sentinel-key", []byte("sentinel"))

	wantFrames := []string{
		"pipe-overwrite pipe-contested-key=overwrite",
		"pipe-original pipe-contested-key=original",
		"pipe-sentinel pipe-sentinel-key=sentinel",
	}
	var framesOnThePipe []string
	for len(framesOnThePipe) == 0 || framesOnThePipe[len(framesOnThePipe)-1] != wantFrames[len(wantFrames)-1] {
		select {
		case frame := <-observedFrames:
			framesOnThePipe = append(framesOnThePipe, frame)
		case <-time.After(matrixWait):
			t.Fatalf("the frame observer never received the sentinel; it received %v", framesOnThePipe)
		}
	}
	if !slices.Equal(framesOnThePipe, wantFrames) {
		t.Errorf("the substrate sent %v down the pipe, want %v: each write once, in the order it received them, and the duplicate not at all", framesOnThePipe, wantFrames)
	}

	var storedByTransient []string
	for draining := true; draining; {
		select {
		case event := <-transientStore.Events():
			storedByTransient = append(storedByTransient, event.Kind+" "+event.Entry.Key+"="+string(event.Entry.Payload))
		default:
			draining = false
		}
	}
	wantStored := []string{
		"put pipe-contested-key=overwrite",
		"put pipe-contested-key=original",
		"put pipe-sentinel-key=sentinel",
	}
	if !slices.Equal(storedByTransient, wantStored) {
		t.Errorf("the transient stored %v, want %v: each write once, in the order the substrate received them", storedByTransient, wantStored)
	}
	for holderID, holder := range map[string]interface {
		Get(string) ([]byte, bool)
	}{substrate.nodeID: substrate.clusterNode, transient.nodeID: transient.clusterNode} {
		if value, _ := holder.Get("pipe-contested-key"); string(value) != "original" {
			t.Errorf("%s holds %q, want %q, the write delivered last: writes are not ordered by their timestamp, on the pipe or off it", holderID, value, "original")
		}
	}
}
