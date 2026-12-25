package main

import (
	"errors"
	"net/http"
	"time"

	"sopholeth/internal/logging"
)

// Timeouts and header bound of the node's HTTP server (#219). They are
// fixed: none depends on the deployment the way a rate or a connection cap
// does. Tests shorten them through the HTTPServer fields of the same names.
//
// Three kinds of request outlive the server-wide write timeout by design,
// and each replaces the deadline it inherited:
//   - a PUT may wait for quorum up to NODE_WRITE_TIMEOUT, so it starts a
//     fresh write deadline when it begins its response (#170);
//   - /v1/stream sets a deadline before every event it writes;
//   - /v1/ws clears both deadlines when it takes the connection over.
const (
	// defaultReadHeaderTimeout is how long a client may take to send its
	// request line and headers.
	defaultReadHeaderTimeout = 10 * time.Second

	// defaultRequestReadTimeout is how long a client may take to send a
	// whole request, headers and body. A PUT restarts this clock for its
	// body alone (putBodyReadTimeout).
	defaultRequestReadTimeout = 30 * time.Second

	// defaultResponseWriteTimeout is how long a client may take to read a
	// response once the node starts writing it.
	defaultResponseWriteTimeout = 30 * time.Second

	// defaultIdleTimeout is how long a keep-alive connection may sit
	// between requests. It is longer than the 90 seconds Go HTTP clients
	// (peer gossip included) keep an idle connection, so the client closes
	// first and never sends a request into a connection the node is closing.
	defaultIdleTimeout = 120 * time.Second

	// headerHeadroomBytes is the room left for the method, the fixed path,
	// and every header a client or proxy sends, on top of the keys in the
	// request line.
	headerHeadroomBytes = 8 * 1024

	// keysPerRequestLine and percentEncodedBytesPerKeyByte size the request
	// line: /v1/keys carries two keys (prefix and cursor), and a
	// percent-encoded key byte takes three bytes.
	keysPerRequestLine            = 2
	percentEncodedBytesPerKeyByte = 3
)

func durationOr(configured, fallback time.Duration) time.Duration {
	if configured <= 0 {
		return fallback
	}
	return configured
}

// maxHeaderBytesFor sizes the request line and headers from the key limit,
// because keys travel in the URL. With the default 1 KiB keys this is
// 14 KiB; net/http allows 4 KiB of slack above it. A request over the bound
// is answered 431.
func maxHeaderBytesFor(maxKeyBytes int) int {
	return keysPerRequestLine*percentEncodedBytesPerKeyByte*maxKeyBytes + headerHeadroomBytes
}

// webSocketAttachPath is the one path served outside the router.
const webSocketAttachPath = "/v1/ws"

// httpHandler is the node's whole HTTP handler: /v1/ws beside the router,
// and every other request on the router.
//
// /v1/ws bypasses the router's middleware (CORS headers, the rate limiter,
// the body limit and the request timeout): the upgrade needs Hijack() and a
// long-lived connection, which the timeout and body-limit wrappers fight. It
// shares only the http.Server's own timeouts and header bound, and clears
// both deadlines when it takes the connection over.
//
// The branch is on the request path exactly as sent. This used to be an
// http.ServeMux, which cleans paths: a doubled slash or a dot segment was
// answered 307 to the cleaned path before the router saw it, so
// `PUT /v1/data//lead` sent a redirect-following client to write the key
// `lead`. The router does no cleaning either (SkipClean, #91), so a path is
// now served as given or refused, never rewritten (CLO-887).
func (s *HTTPServer) httpHandler() http.Handler {
	router := s.Router()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The request target "*" names no path. OPTIONS * never reaches a
		// handler (net/http answers it); any other method is answered as
		// http.ServeMux answered it.
		if r.RequestURI == "*" {
			if r.ProtoAtLeast(1, 1) {
				w.Header().Set("Connection", "close")
			}
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.EscapedPath() == webSocketAttachPath {
			s.wsHandler(w, r)
			return
		}
		router.ServeHTTP(w, r)
	})
}

// newHTTPServer returns the node's HTTP server around httpHandler.
func (s *HTTPServer) newHTTPServer() *http.Server {
	return &http.Server{
		Handler:           s.httpHandler(),
		ReadHeaderTimeout: durationOr(s.readHeaderTimeout, defaultReadHeaderTimeout),
		ReadTimeout:       durationOr(s.requestReadTimeout, defaultRequestReadTimeout),
		// The write deadline starts when the headers have been read, so it
		// has to cover the handler (bounded by the request timeout) and
		// then the write itself.
		WriteTimeout:   durationOrDefault(s.requestTimeout) + durationOr(s.responseWriteTimeout, defaultResponseWriteTimeout),
		IdleTimeout:    durationOr(s.idleTimeout, defaultIdleTimeout),
		MaxHeaderBytes: maxHeaderBytesFor(s.clusterNode.WriteLimits().MaxKeyBytes),
	}
}

// freshWriteDeadlineWriter starts a new write deadline when the response
// begins, replacing the server-wide one, which counts from the start of the
// request. A PUT uses it: by the time it answers it may have waited for
// quorum longer than the server-wide deadline allows, and a 201 or 202 that
// cannot be written would report a stored write as a broken connection.
type freshWriteDeadlineWriter struct {
	http.ResponseWriter
	timeout time.Duration
	started bool
}

func (w *freshWriteDeadlineWriter) startDeadline() {
	if w.started {
		return
	}
	w.started = true
	err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now().Add(w.timeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		logging.Warn("Response write deadline not set: %v", err)
	}
}

func (w *freshWriteDeadlineWriter) WriteHeader(statusCode int) {
	w.startDeadline()
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *freshWriteDeadlineWriter) Write(data []byte) (int, error) {
	w.startDeadline()
	return w.ResponseWriter.Write(data)
}

func (w *freshWriteDeadlineWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
