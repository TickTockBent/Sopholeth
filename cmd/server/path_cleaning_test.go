package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	gws "github.com/gorilla/websocket"
)

// These tests cover CLO-887: the node serves a request path as given or
// refuses it, and never answers a redirect to a cleaned path. The handler
// around the router used to be an http.ServeMux, which answered 307 for any
// path with a doubled slash or a dot segment, so `PUT /v1/data//lead` sent a
// redirect-following client to write the key `lead`.

// TestUncleanedPathIsNeverRedirected sends paths that path cleaning would
// rewrite, byte for byte over a real listener, and pins each answer: 400
// with the key rule's text where the path is under /v1/data/, 404 anywhere
// else, never a redirect, and nothing stored.
func TestUncleanedPathIsNeverRedirected(t *testing.T) {
	node := newRouterNode(t, "uncleaned-paths", routerNodeOptions{replicationFactor: 1})
	const (
		slashKeyText   = `invalid key: a key must not contain "/"`
		dotSegmentText = `invalid key: a key must not be "." or ".."`
		notFoundText   = "404 page not found"
	)
	keysBefore := listedKeys(t, node)

	for _, candidate := range []struct {
		requestTarget string
		putStatus     int
		putBody       string
		getStatus     int
		getBody       string
	}{
		// Under /v1/data/ everything after the prefix is the key the
		// request names, and a key with a slash is refused.
		{requestTarget: "/v1/data//lead", putStatus: 400, putBody: slashKeyText, getStatus: 400, getBody: slashKeyText},
		{requestTarget: "/v1/data/a//b", putStatus: 400, putBody: slashKeyText, getStatus: 400, getBody: slashKeyText},
		{requestTarget: "/v1/data/lead/", putStatus: 400, putBody: slashKeyText, getStatus: 400, getBody: slashKeyText},
		{requestTarget: "/v1/data/./x", putStatus: 400, putBody: slashKeyText, getStatus: 400, getBody: slashKeyText},
		{requestTarget: "/v1/data/../x", putStatus: 400, putBody: slashKeyText, getStatus: 400, getBody: slashKeyText},
		// A lone dot segment is one path segment, so it routes as the key:
		// the write is refused by the key rule and the read is a miss.
		{requestTarget: "/v1/data/.", putStatus: 400, putBody: dotSegmentText, getStatus: 404},
		{requestTarget: "/v1/data/..", putStatus: 400, putBody: dotSegmentText, getStatus: 404},
		// A path that does not start with /v1/data/ as sent is not a data
		// path, so it is an unknown path.
		{requestTarget: "//v1/data/x", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1//data/x", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/./data/x", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},

		// Every other route: an uncleaned spelling is an unknown path.
		{requestTarget: "/v1//health", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/health/", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "//v1/health", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/../v1/health", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/./status", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1//keys", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/keys/", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/gossip//message", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/bootstrap/", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "//", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/./", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "http://other.example/v1//health", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},

		// /v1/ws is that path exactly. Any other spelling goes to the
		// router, which has no such route.
		{requestTarget: "/v1//ws", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/./ws", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/ws/", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/ws/x", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1%2Fws", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},
		{requestTarget: "/v1/%77s", putStatus: 404, putBody: notFoundText, getStatus: 404, getBody: notFoundText},

		// The request target "*" names no path.
		{requestTarget: "*", putStatus: 400, getStatus: 400},
	} {
		t.Run(candidate.requestTarget, func(t *testing.T) {
			for _, exchange := range []struct {
				method     string
				body       []byte
				wantStatus int
				wantBody   string
			}{
				{http.MethodPut, []byte("value sent to an uncleaned path"), candidate.putStatus, candidate.putBody},
				{http.MethodGet, nil, candidate.getStatus, candidate.getBody},
			} {
				status, header, responseBody := rawRequest(t, node.hostPort, exchange.method, candidate.requestTarget, exchange.body, true)
				if status != exchange.wantStatus {
					t.Errorf("%s: status %d (%s), want %d", exchange.method, status, truncateForLog(responseBody), exchange.wantStatus)
				}
				if status >= 300 && status < 400 {
					t.Errorf("%s: answered a redirect (%d); a path is served as given or refused", exchange.method, status)
				}
				if location, present := header["Location"]; present {
					t.Errorf("%s: Location %q, want no Location header", exchange.method, location)
				}
				if responseBody != exchange.wantBody {
					t.Errorf("%s: body %q, want %q", exchange.method, truncateForLog(responseBody), exchange.wantBody)
				}
			}
			if keysAfter := listedKeys(t, node); !slices.Equal(keysAfter, keysBefore) {
				t.Errorf("the requests stored something: keys %.80q, were %.80q", keysAfter, keysBefore)
			}
		})
	}
}

// TestCleanPathAnswersAreUnchanged walks every route the router registers,
// plus /v1/ws beside it, and pins the status a GET of the clean path gets.
// The statuses were captured from the http.ServeMux wiring before CLO-887
// replaced it. A route added later fails the test until it has a row here.
func TestCleanPathAnswersAreUnchanged(t *testing.T) {
	node := newRouterNode(t, "clean-paths", routerNodeOptions{replicationFactor: 1})
	if status, _, responseBody := rawRequest(t, node.hostPort, http.MethodPut, "/v1/data/present", []byte("stored value"), true); status != http.StatusCreated {
		t.Fatalf("PUT /v1/data/present: status %d (%s), want 201", status, truncateForLog(responseBody))
	}

	// getStatusByRouteTemplate holds the main listener's answers with no
	// operator listener. With one, /v1/status and /v1/metrics are not
	// registered and answer 404 (#222).
	getStatusByRouteTemplate := map[string]int{
		"/v1/data/{key}":     http.StatusOK,
		"/v1/keys":           http.StatusOK,
		"/v1/health":         http.StatusOK,
		"/v1/status":         http.StatusOK,
		"/v1/metrics":        http.StatusOK,
		"/v1/topology":       http.StatusOK,
		"/v1/stream":         http.StatusOK,
		"/v1/gossip/message": http.StatusMethodNotAllowed,
		"/v1/bootstrap":      http.StatusMethodNotAllowed,
	}
	registeredRouteTemplates := func(router *mux.Router) []string {
		var routeTemplates []string
		err := router.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
			routeTemplate, err := route.GetPathTemplate()
			if err != nil {
				return err
			}
			if !slices.Contains(routeTemplates, routeTemplate) {
				routeTemplates = append(routeTemplates, routeTemplate)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk routes: %v", err)
		}
		return routeTemplates
	}
	assertGetStatus := func(t *testing.T, hostPort, requestTarget string, wantStatus int) {
		t.Helper()
		// /v1/stream never ends its response, so no body is read.
		status, header, _ := rawRequest(t, hostPort, http.MethodGet, requestTarget, nil, false)
		if status != wantStatus {
			t.Errorf("GET %s: status %d, want %d as before", requestTarget, status, wantStatus)
		}
		if location, present := header["Location"]; present {
			t.Errorf("GET %s: Location %q, want no Location header", requestTarget, location)
		}
	}

	routeTemplates := registeredRouteTemplates(node.server.Router())
	if len(routeTemplates) != len(getStatusByRouteTemplate) {
		t.Errorf("the router registers %d paths %q, this test pins %d", len(routeTemplates), routeTemplates, len(getStatusByRouteTemplate))
	}
	for _, routeTemplate := range routeTemplates {
		wantStatus, pinned := getStatusByRouteTemplate[routeTemplate]
		if !pinned {
			t.Errorf("route %s has no pinned GET status in this test", routeTemplate)
			continue
		}
		assertGetStatus(t, node.hostPort, strings.ReplaceAll(routeTemplate, "{key}", "present"), wantStatus)
	}

	// Paths that are not router routes. A GET of /v1/ws that asks for no
	// upgrade reaches the WebSocket handler, which answers 400.
	for requestTarget, wantStatus := range map[string]int{
		"/v1/ws":                         http.StatusBadRequest,
		"/v1/ws?ignored=query":           http.StatusBadRequest,
		"/v1/data/absent":                http.StatusNotFound,
		"/v1/data/":                      http.StatusBadRequest,
		"/v1/data":                       http.StatusNotFound,
		"/v1":                            http.StatusNotFound,
		"/":                              http.StatusNotFound,
		"/unknown":                       http.StatusNotFound,
		"http://other.example/v1/health": http.StatusOK,
	} {
		assertGetStatus(t, node.hostPort, requestTarget, wantStatus)
	}

	// With an operator listener, the main listener has two routes fewer.
	node.server.operatorListenerEnabled = true
	t.Cleanup(func() { node.server.operatorListenerEnabled = false })
	withOperatorListener := httptest.NewServer(node.server.httpHandler())
	defer withOperatorListener.Close()
	withOperatorHostPort := strings.TrimPrefix(withOperatorListener.URL, "http://")
	routeTemplatesWithOperator := registeredRouteTemplates(node.server.Router())
	for routeTemplate, wantStatus := range getStatusByRouteTemplate {
		if routeTemplate == "/v1/status" || routeTemplate == "/v1/metrics" {
			if slices.Contains(routeTemplatesWithOperator, routeTemplate) {
				t.Errorf("with an operator listener the main router still registers %s", routeTemplate)
			}
			wantStatus = http.StatusNotFound
		}
		assertGetStatus(t, withOperatorHostPort, strings.ReplaceAll(routeTemplate, "{key}", "present"), wantStatus)
	}
}

// TestWebSocketUpgradesOnlyOnItsExactPath pins the /v1/ws branch of the
// plain handler: /v1/ws upgrades, and /v1/ws/ and /v1/ws/x are unknown
// paths, answered 404 by the router without an upgrade.
func TestWebSocketUpgradesOnlyOnItsExactPath(t *testing.T) {
	node := newRouterNode(t, "ws-exact-path", routerNodeOptions{replicationFactor: 1})
	dialer := &gws.Dialer{HandshakeTimeout: 5 * time.Second}

	for _, candidate := range []struct {
		path       string
		wantStatus int
	}{
		{path: "/v1/ws", wantStatus: http.StatusSwitchingProtocols},
		{path: "/v1/ws/", wantStatus: http.StatusNotFound},
		{path: "/v1/ws/x", wantStatus: http.StatusNotFound},
	} {
		t.Run(candidate.path, func(t *testing.T) {
			connection, response, err := dialer.Dial("ws://"+node.hostPort+candidate.path, nil)
			if connection != nil {
				defer connection.Close()
			}
			if response == nil {
				t.Fatalf("dial %s: no HTTP response: %v", candidate.path, err)
			}
			defer response.Body.Close()
			if response.StatusCode != candidate.wantStatus {
				t.Errorf("dial %s: status %d, want %d", candidate.path, response.StatusCode, candidate.wantStatus)
			}
			if upgraded := err == nil; upgraded != (candidate.wantStatus == http.StatusSwitchingProtocols) {
				t.Errorf("dial %s: upgraded %t (error %v)", candidate.path, upgraded, err)
			}
			if location, present := response.Header["Location"]; present {
				t.Errorf("dial %s: Location %q, want no Location header", candidate.path, location)
			}
		})
	}
}
