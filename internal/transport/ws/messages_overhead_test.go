package ws

import (
	"encoding/json"
	"strings"
	"testing"

	"sopholeth/internal/gossip"
)

// TestEnvelopeOverheadBoundsEveryType pins EnvelopeOverheadBytes: a signed
// envelope of any type adds no more than that to its payload. The node's
// startup check relies on it to decide whether the largest gossip message
// its write limits admit fits one WebSocket message (#214).
func TestEnvelopeOverheadBoundsEveryType(t *testing.T) {
	payload := json.RawMessage(`{"key":"` + strings.Repeat("k", 512) + `"}`)
	for _, attachmentType := range []AttachmentType{
		AttachmentTypePut, AttachmentTypeAck, AttachmentTypePing, AttachmentTypePong,
		AttachmentTypeTopologySync, AttachmentTypeHello, AttachmentTypeWelcome, AttachmentTypeGoodbye,
	} {
		frame, err := json.Marshal(AttachmentMessage{
			Type:      attachmentType,
			Signature: gossip.SignBody("cluster-secret", payload),
			Payload:   payload,
		})
		if err != nil {
			t.Fatal(err)
		}
		if overheadBytes := len(frame) - len(payload); overheadBytes > EnvelopeOverheadBytes {
			t.Errorf("%s envelope adds %d bytes, over EnvelopeOverheadBytes (%d)", attachmentType, overheadBytes, EnvelopeOverheadBytes)
		}
	}
}
