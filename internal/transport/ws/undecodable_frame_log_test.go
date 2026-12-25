package ws

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"sopholeth/internal/gossip"
)

// lockedLogBuffer collects log output written from several goroutines.
type lockedLogBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (captured *lockedLogBuffer) Write(logBytes []byte) (int, error) {
	captured.mutex.Lock()
	defer captured.mutex.Unlock()
	return captured.buffer.Write(logBytes)
}

func (captured *lockedLogBuffer) String() string {
	captured.mutex.Lock()
	defer captured.mutex.Unlock()
	return captured.buffer.String()
}

// TestUndecodableGossipFrameIsLoggedWithoutItsContents sends PUT frames
// whose payload does not decode as a gossip message, each followed by a
// good frame the receiver must still deliver. Every dropped frame gets one
// warn line that gives the length of its key, and the line holds nothing of
// the frame: not the data, not the key, not the message ID, and not the
// JSON decoder's text, which repeats a number that does not fit its field.
func TestUndecodableGossipFrameIsLoggedWithoutItsContents(t *testing.T) {
	const (
		dataMarker      = "undecodabledatamarker"
		keyMarker       = "keymarker-0123456789" // 20 bytes
		messageIDMarker = "messageidmarker"
		digitMarker     = "7640192837465019283746501928374650192837"
	)
	validData := base64.StdEncoding.EncodeToString([]byte(dataMarker))
	undecodablePayloads := []struct {
		shape           string
		payload         string
		wantDescription string
		wantKeyBytes    int
	}{
		{"data that is not base64",
			`{"type":"PUT","from":"sender","key":"` + keyMarker + `","message_id":"` + messageIDMarker + `","ttl":600,"data":"!!` + dataMarker + `!!"}`,
			"field data does not hold a value of type []uint8", len(keyMarker)},
		{"data that is a JSON array",
			`{"type":"PUT","from":"sender","key":"` + keyMarker + `","message_id":"` + messageIDMarker + `","ttl":600,"data":["` + dataMarker + `"]}`,
			"field data.0 does not hold a value of type uint8", len(keyMarker)},
		{"valid data and a TTL too large for the field",
			`{"type":"PUT","from":"sender","key":"` + keyMarker + `","message_id":"` + messageIDMarker + `","ttl":` + digitMarker + `,"data":"` + validData + `"}`,
			"field ttl does not hold a value of type int32", len(keyMarker)},
		{"a payload that is a JSON string",
			`"` + dataMarker + `"`,
			"the payload is not a gossip message object", 0},
	}

	for _, undecodable := range undecodablePayloads {
		t.Run(undecodable.shape, func(t *testing.T) {
			captured := &lockedLogBuffer{}
			previousOutput := log.Writer()
			log.SetOutput(captured)
			defer log.SetOutput(previousOutput)

			receiver, sender, cleanup := newPair(t, "")
			defer cleanup()
			delivered := make(chan *gossip.Message, 2)
			receiver.OnMessage(func(message *gossip.Message) { delivered <- message })

			if err := sender.SendAttachment(AttachmentTypePut, json.RawMessage(undecodable.payload)); err != nil {
				t.Fatalf("send the undecodable frame: %v", err)
			}
			// Frames are handled in order: once this one is delivered the
			// frame before it has been handled, and the connection survived.
			if err := sender.SendGossip(sampleMessage(nil)); err != nil {
				t.Fatalf("send the following frame: %v", err)
			}
			followingMessage := waitOnMessage(t, delivered, 5*time.Second)
			if followingMessage.Key != "test-key" {
				t.Fatalf("delivered a message with key %q, want only the good frame's", followingMessage.Key)
			}
			if len(delivered) != 0 {
				t.Fatal("the undecodable frame was delivered as a message")
			}

			logText := captured.String()
			wantLine := fmt.Sprintf("[WARN] WebSocket put frame from %q dropped, payload does not decode: %s (key of %d bytes)",
				receiver.RemoteNodeID(), undecodable.wantDescription, undecodable.wantKeyBytes)
			if occurrences := strings.Count(logText, wantLine); occurrences != 1 {
				t.Fatalf("the log has %d lines %q, want 1:\n%s", occurrences, wantLine, logText)
			}
			for markerName, marker := range map[string]string{
				"data": dataMarker, "base64 data": validData, "key": keyMarker,
				"message ID": messageIDMarker, "out-of-range number": digitMarker,
				"decoder's text": "cannot unmarshal",
			} {
				if strings.Contains(logText, marker) {
					t.Errorf("the log holds the frame's %s:\n%s", markerName, logText)
				}
			}
		})
	}
}
