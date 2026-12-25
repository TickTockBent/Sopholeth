package ws

import (
	"net/http"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/logging"
)

// Handler returns the HTTP handler for the /v1/ws endpoint. On successful
// upgrade, onAccept is invoked with the wrapped Connection before its read
// loop starts, so every handler onAccept registers sees the first frame.
// Keep onAccept short: nothing is read until it returns. The read loop then
// drives the connection's lifecycle.
//
// allowOrigin matches gorilla's Upgrader.CheckOrigin contract — pass nil to
// accept any origin (the node's CORS policy is intentionally permissive; see #38).
func Handler(clusterSecret string, allowOrigin func(*http.Request) bool, onAccept func(*Connection)) http.HandlerFunc {
	upgrader := &websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			if allowOrigin != nil {
				return allowOrigin(r)
			}
			return true
		},
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			// Upgrader.Upgrade has already written the HTTP error response.
			logging.Warn("WebSocket upgrade failed: %v", err)
			return
		}
		// The HTTP server sets read and write deadlines on its connections
		// (#219), and an attachment must outlive them. net/http clears both
		// when it hands a connection over, but the Hijacker contract leaves
		// that to the caller, so do not depend on it.
		if err := ws.NetConn().SetDeadline(time.Time{}); err != nil {
			logging.Warn("WebSocket upgrade: clearing HTTP deadlines failed: %v", err)
		}
		// Run onAccept before the read loop starts, so handlers it registers
		// see the first frame. A hello sent right after the upgrade was
		// otherwise dispatched to no handlers and lost (#175).
		conn := newUnstartedConnection(ws, clusterSecret)
		if onAccept != nil {
			onAccept(conn)
		}
		conn.startReading()
	}
}
