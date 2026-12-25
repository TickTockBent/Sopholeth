package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"testing"
	"time"

	"sopholeth/internal/gossip"
)

// TestArbitraryValueBytesRoundTripOnEveryPath covers the other half of the
// opacity contract (#183), from docs/core-principles.md: "Nodes store keys,
// byte values, and the transport and lifecycle metadata needed to handle
// them. They do not interpret values, assign schemas or ownership, or index
// application content." and from docs/api.md: "GET returns `200` with the
// raw byte value".
//
// Values that a node could damage by treating them as text, JSON or HTML
// are written through the production router and read back, byte for byte,
// from the node written to, from a peer that got them over HTTP gossip, and
// from a node that got them only down a WebSocket attachment. Every read is
// served as application/octet-stream whatever the value looks like.
//
// Existing tests pin one hop each: ws.TestPreservesBinaryData (one frame
// between two connections) and client.TestPutGetRoundTripPreservesBytes
// (the soph client against a stand-in server). Keys are out of scope here:
// their byte contract is #171.
func TestArbitraryValueBytesRoundTripOnEveryPath(t *testing.T) {
	everyByte := make([]byte, 256)
	for byteValue := range everyByte {
		everyByte[byteValue] = byte(byteValue)
	}
	values := []struct {
		name  string
		value []byte
	}{
		{"empty", []byte{}},
		{"NUL bytes", []byte("before\x00\x00after\x00")},
		{"only a NUL byte", []byte{0}},
		{"invalid UTF-8", []byte{0xff, 0xfe, 0xc3, 0x28, 0xe2, 0x82, 0xf0, 0x9f, 0x92, 0xed, 0xa0, 0x80}},
		{"every byte value", everyByte},
		{"UTF-8 with a byte order mark", []byte("\xef\xbb\xbfnaïve ☃ \U0001F600")},
		{"JSON object", []byte(`{"type":"PUT","key":"other-key","data":"aGVsbG8=","ttl":1,"message_id":"x"}`)},
		{"JSON null", []byte("null")},
		{"JSON string with escapes", []byte(`"line\nbreak \u0000 \ud83d"`)},
		{"HTML", []byte(`<!DOCTYPE html><html><script>alert("x")</script><b>&amp;&lt;</b></html>`)},
		{"base64 text", []byte("aGVsbG8gd29ybGQ=")},
		{"percent escapes and plus", []byte("a%00b%2Fc+d%zz")},
		{"line endings", []byte("first\r\nsecond\nthird\r\n\r\n")},
		{"server-sent event text", []byte("event: put\ndata: {\"key\":\"forged\"}\n\n")},
		{"leading and trailing spaces", []byte("  \t padded \t  ")},
	}

	writer := newRouterNode(t, "bytes-writer", routerNodeOptions{})
	gossipReplica := newRouterNode(t, "bytes-gossip-replica", routerNodeOptions{seeds: []string{writer.hostPort}})
	writer.waitForPeerCount(t, 1)
	gossipReplica.waitForPeerCount(t, 1)
	// A node with no peers that stores what the writer sends a WebSocket
	// child, as a transient's parent dispatch does: the pipe is the only
	// path a value can take to it.
	webSocketReplica := newRouterNode(t, "bytes-websocket-replica", routerNodeOptions{replicationFactor: 1})
	childPuts := attachPutCollectingChild(t, writer, "bytes-child")
	stopDispatch, dispatchStopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(dispatchStopped)
		for {
			select {
			case received := <-childPuts:
				_ = webSocketReplica.clusterNode.HandleGossipMessage(received)
			case <-stopDispatch:
				return
			}
		}
	}()
	defer func() {
		close(stopDispatch)
		<-dispatchStopped
	}()

	expectIdentical := func(t *testing.T, node *routerNode, nodeName, key string, want []byte) {
		t.Helper()
		waitForValue(t, node, key, want)
		response, err := http.Get(node.httpServer.URL + "/v1/data/" + url.PathEscape(key))
		if err != nil {
			t.Fatalf("GET on %s: %v", nodeName, err)
		}
		defer response.Body.Close()
		var got bytes.Buffer
		if _, err := got.ReadFrom(response.Body); err != nil {
			t.Fatalf("read GET body on %s: %v", nodeName, err)
		}
		if response.StatusCode != http.StatusOK || !bytes.Equal(got.Bytes(), want) {
			t.Errorf("GET on %s: status %d, body %q; want 200 and the %d bytes written %q", nodeName, response.StatusCode, got.Bytes(), len(want), want)
		}
		if contentType := response.Header.Get("Content-Type"); contentType != "application/octet-stream" {
			t.Errorf("GET on %s: Content-Type %q, want application/octet-stream for every value", nodeName, contentType)
		}
		if contentLength := response.Header.Get("Content-Length"); contentLength != strconv.Itoa(len(want)) {
			t.Errorf("GET on %s: Content-Length %q, want %d", nodeName, contentLength, len(want))
		}
	}

	for valueIndex, testCase := range values {
		t.Run(testCase.name, func(t *testing.T) {
			// Written by a client: HTTP gossip to the peer, the WebSocket
			// pipe to the child.
			clientKey := "bytes-client-" + strconv.Itoa(valueIndex)
			if status, responseBody := writer.put(t, clientKey, testCase.value); status != http.StatusCreated {
				t.Fatalf("PUT: status %d (%s), want 201", status, responseBody)
			}
			expectIdentical(t, writer, "the node written to", clientKey, testCase.value)
			expectIdentical(t, gossipReplica, "the HTTP gossip replica", clientKey, testCase.value)
			expectIdentical(t, webSocketReplica, "the WebSocket replica", clientKey, testCase.value)

			// Arriving as a peer's gossip message, in the JSON a peer sends.
			peerKey := "bytes-peer-" + strconv.Itoa(valueIndex)
			messageBody, err := json.Marshal(gossip.SimpleMessage{
				Type: "PUT", From: "bytes-stranger", Key: peerKey, Data: testCase.value, TTL: 600,
				Timestamp: time.Now().Unix(), MessageID: "bytes-peer-message-" + strconv.Itoa(valueIndex),
			})
			if err != nil {
				t.Fatal(err)
			}
			if status, _, responseBody := postToNode(t, writer, "/v1/gossip/message", messageBody); status != http.StatusOK {
				t.Fatalf("gossip PUT: status %d (%s), want 200", status, responseBody)
			}
			expectIdentical(t, writer, "the node the peer message reached", peerKey, testCase.value)
			// The substrate hands a peer's write down to its children too.
			expectIdentical(t, webSocketReplica, "the WebSocket replica of a peer's write", peerKey, testCase.value)
		})
	}
}
