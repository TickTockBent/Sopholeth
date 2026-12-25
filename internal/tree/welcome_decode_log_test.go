package tree

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"

	"sopholeth/internal/transport/ws"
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

// captureLogs routes the standard logger to a buffer for the test.
func captureLogs(t *testing.T) *lockedLogBuffer {
	t.Helper()
	captured := &lockedLogBuffer{}
	previousOutput := log.Writer()
	log.SetOutput(captured)
	t.Cleanup(func() { log.SetOutput(previousOutput) })
	return captured
}

// TestMalformedWelcomeIsNotEchoedIntoTheLog covers what a transient logs
// when the welcome from the substrate it dialled does not decode. The
// welcome comes from whoever answered the dial and can be as large as a
// frame, so the line says that the welcome was refused and which field was
// wrong, not what the welcome held. Each welcome puts a marker where a JSON
// decoding error could quote it.
func TestMalformedWelcomeIsNotEchoedIntoTheLog(t *testing.T) {
	const textMarker = "welcomechosentextmarker"
	const digitMarker = "7482019283746501928374650192837465019283"
	malformedWelcomes := []struct {
		shape   string
		payload string
	}{
		{"a welcome whose depth is a number too large for the field",
			`{"topology":[],"your_position":{"depth":` + digitMarker + `,"parent_id":"raw-substrate"}}`},
		{"a welcome whose depth is a fraction",
			`{"topology":[],"your_position":{"depth":0.` + digitMarker + `,"parent_id":"raw-substrate"}}`},
		{"a welcome whose topology entry has a timestamp too large for the field",
			`{"topology":[{"type":"SYNC","timestamp":` + digitMarker + `}],"your_position":{"depth":1,"parent_id":"raw-substrate"}}`},
		{"a welcome whose parent_id is an array",
			`{"topology":[],"your_position":{"depth":1,"parent_id":["` + textMarker + `"]}}`},
		{"a welcome that is a JSON string", `"` + textMarker + `"`},
	}

	for _, malformedWelcome := range malformedWelcomes {
		t.Run(malformedWelcome.shape, func(t *testing.T) {
			capturedLogs := captureLogs(t)
			upgrader := websocket.Upgrader{}
			substrateServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rawConnection, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer rawConnection.Close()
				if _, _, err := rawConnection.ReadMessage(); err != nil { // the hello
					return
				}
				welcomeFrame, _ := json.Marshal(ws.AttachmentMessage{
					Type:    ws.AttachmentTypeWelcome,
					Payload: json.RawMessage(malformedWelcome.payload),
				})
				_ = rawConnection.WriteMessage(websocket.TextMessage, welcomeFrame)
				// Hold the socket open until the transient gives up on it.
				for {
					if _, _, err := rawConnection.ReadMessage(); err != nil {
						return
					}
				}
			}))
			defer substrateServer.Close()

			transient := newHandshakeTransient(t)
			transientConnection := dialSubstrate(t, substrateServer)
			if _, err := transient.Attach(context.Background(), transientConnection); err == nil {
				t.Fatal("Attach succeeded on a welcome that does not decode")
			}
			if transient.Parent() != nil {
				t.Fatal("a parent is set after a welcome that does not decode")
			}
			transientConnection.Close(websocket.CloseNormalClosure, "")
			waitJoined(t, transientConnection, "transient connection")

			logText := capturedLogs.String()
			if refusals := strings.Count(logText, "Welcome payload decode failed"); refusals != 1 {
				t.Fatalf("the log has %d \"Welcome payload decode failed\" lines, want 1; the check below would pass whatever such a line carried:\n%s",
					refusals, logText)
			}
			for _, marker := range []string{textMarker, digitMarker} {
				if strings.Contains(logText, marker) {
					t.Errorf("the log repeats text from the welcome (%s):\n%s", malformedWelcome.shape, logText)
				}
			}
		})
	}
}
