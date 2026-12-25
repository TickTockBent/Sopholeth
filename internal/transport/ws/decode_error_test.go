package ws

import (
	"encoding/json"
	"strings"
	"testing"

	"sopholeth/internal/gossip"
)

// TestDescribeDecodeErrorNeverQuotesThePayload decodes payloads that put a
// marker wherever a JSON decoding error could repeat it and checks that the
// description names the field or the payload kind and never the marker.
func TestDescribeDecodeErrorNeverQuotesThePayload(t *testing.T) {
	const textMarker = "peerchosentextmarker"
	const digitMarker = "7310593847561029384756102938475610293847"
	cases := []struct {
		name            string
		payload         string
		target          any
		payloadName     string
		wantDescription string
	}{
		{
			name:            "a welcome whose depth is a number too large for the field",
			payload:         `{"topology":[],"your_position":{"depth":` + digitMarker + `,"parent_id":"substrate"}}`,
			target:          &WelcomePayload{},
			payloadName:     "welcome",
			wantDescription: "field your_position.depth does not hold a value of type int",
		},
		{
			name:            "a welcome whose topology entry has a fraction for a TTL",
			payload:         `{"topology":[{"type":"SYNC","ttl":0.` + digitMarker + `}]}`,
			target:          &WelcomePayload{},
			payloadName:     "welcome",
			wantDescription: "field topology.0.ttl does not hold a value of type int32",
		},
		{
			name:            "a welcome that is a JSON string",
			payload:         `"` + textMarker + `"`,
			target:          &WelcomePayload{},
			payloadName:     "welcome",
			wantDescription: "the payload is not a welcome object",
		},
		{
			name:            "a hello whose node_id is an object",
			payload:         `{"node_id":{"` + textMarker + `":true}}`,
			target:          &HelloPayload{},
			payloadName:     "hello",
			wantDescription: "field node_id does not hold a value of type string",
		},
		{
			name:            "a gossip message whose data is not base64",
			payload:         `{"type":"PUT","key":"some-key","data":"!` + textMarker + `!"}`,
			target:          &gossip.SimpleMessage{},
			payloadName:     "gossip message",
			wantDescription: "field data does not hold a value of type []uint8",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			decodeErr := json.Unmarshal([]byte(testCase.payload), testCase.target)
			if decodeErr == nil {
				t.Fatal("the payload decoded; the case tests nothing")
			}
			description := DescribeDecodeError(decodeErr, testCase.payloadName)
			if description != testCase.wantDescription {
				t.Errorf("description %q, want %q", description, testCase.wantDescription)
			}
			for _, marker := range []string{textMarker, digitMarker} {
				if strings.Contains(description, marker) {
					t.Errorf("description %q repeats text the peer sent", description)
				}
			}
		})
	}
}
