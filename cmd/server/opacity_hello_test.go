package main

import (
	"crypto/rand"
	"encoding/json"
	"math/big"
	"strings"
	"testing"
	"time"

	"sopholeth/internal/transport/ws"
)

// TestMalformedHelloIsNotEchoedIntoTheLog covers the one log line the
// canary test does not reach (#183): what a substrate logs when the hello
// on a new WebSocket connection does not decode. A hello is not a stored
// value, but it comes from whoever connects and can be as large as a frame,
// so the node logs that the hello was refused and why, not what it held.
// Each hello here puts a random marker where a JSON decoding error could
// quote it, and the test fails if any marker reaches the log.
func TestMalformedHelloIsNotEchoedIntoTheLog(t *testing.T) {
	capturedLogs := captureDebugLogs(t)
	parent := newRouterNode(t, "hello-canary-parent", routerNodeOptions{replicationFactor: 1})

	var canaries []canaryValue
	textMarker := func(helloShape string) string {
		canary := newCanaryValue(t, helloShape, 0)
		canaries = append(canaries, canaryValue{writePath: helloShape, marker: canary.marker, value: []byte(canary.marker)})
		return canary.marker
	}
	// A marker of digits, for the fields a decoder reads as numbers. It is
	// far outside the range of any integer field.
	numberMarker := func(helloShape string) string {
		randomNumber, err := rand.Int(rand.Reader, new(big.Int).Exp(big.NewInt(10), big.NewInt(40), nil))
		if err != nil {
			t.Fatal(err)
		}
		digitMarker := "7" + randomNumber.Text(10) + "7"
		canaries = append(canaries, canaryValue{writePath: helloShape, marker: digitMarker, value: []byte(digitMarker)})
		return digitMarker
	}
	malformedHellos := []json.RawMessage{
		json.RawMessage(`{"node_id":["` + textMarker("a hello whose node_id is an array") + `"],"enclave":"default"}`),
		json.RawMessage(`{"node_id":{"` + textMarker("a hello whose node_id is an object") + `":true},"enclave":"default"}`),
		json.RawMessage(`{"node_id":"hello-canary-child","enclave":"default","capabilities":"` + textMarker("a hello whose capabilities are a string") + `"}`),
		json.RawMessage(`{"node_id":"hello-canary-child","enclave":"default","http_port":"` + textMarker("a hello whose http_port is a string") + `"}`),
		json.RawMessage(`{"node_id":"hello-canary-child","enclave":"default","http_port":` + numberMarker("a hello whose http_port is a number too large for the field") + `}`),
		json.RawMessage(`{"node_id":"hello-canary-child","enclave":"default","http_port":0.` + numberMarker("a hello whose http_port is a fraction") + `}`),
		json.RawMessage(`"` + textMarker("a hello that is a JSON string") + `"`),
	}
	for helloIndex, malformedHello := range malformedHellos {
		child := dialWS(t, parent.httpServer)
		if err := child.SendAttachment(ws.AttachmentTypeHello, malformedHello); err != nil {
			t.Fatalf("send %s: %v", canaries[helloIndex].writePath, err)
		}
		select {
		case <-child.Done():
		case <-time.After(10 * time.Second):
			t.Fatalf("the substrate did not close the connection after %s", canaries[helloIndex].writePath)
		}
		if parent.server.treeManager.HasChild("hello-canary-child") {
			t.Fatalf("the substrate attached a child after %s", canaries[helloIndex].writePath)
		}
	}

	logText := capturedLogs.String()
	if refusals := strings.Count(logText, "hello decode failed"); refusals != len(malformedHellos) {
		t.Errorf("the log has %d \"hello decode failed\" lines for %d malformed hellos; the check below would pass whatever such a line carried:\n%s",
			refusals, len(malformedHellos), logText)
	}
	sinks := &canarySinks{}
	sinks.record("the node log at debug level", logText)
	sinks.expectNoCanary(t, canaries)
}
