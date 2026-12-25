package ws

import (
	"net/http"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/logging"
)

// anyOriginUpgrader upgrades requests from any origin. An Upgrader holds only
// configuration and is safe for concurrent use, so every handler built
// without an origin check shares this one; the node builds a handler for each
// /v1/ws request and used to allocate an upgrader each time (#178).
var anyOriginUpgrader = &websocket.Upgrader{
	CheckOrigin: func(*http.Request) bool { return true },
}

// upgraderFor returns the upgrader for an origin check: the shared one when
// allowOrigin is nil, otherwise one that applies allowOrigin.
func upgraderFor(allowOrigin func(*http.Request) bool) *websocket.Upgrader {
	if allowOrigin == nil {
		return anyOriginUpgrader
	}
	return &websocket.Upgrader{CheckOrigin: allowOrigin}
}

// Handler returns the HTTP handler for the /v1/ws endpoint. On successful
// upgrade, onAccept is invoked with the wrapped Connection before its read
// loop starts, so every handler onAccept registers sees the first frame.
// Keep onAccept short: nothing is read until it returns. The read loop then
// drives the connection's lifecycle.
//
// allowOrigin matches gorilla's Upgrader.CheckOrigin contract — pass nil to
// accept any origin (the node's CORS policy is intentionally permissive; see #38).
func Handler(clusterSecret string, allowOrigin func(*http.Request) bool, onAccept func(*Connection)) http.HandlerFunc {
	upgrader := upgraderFor(allowOrigin)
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
