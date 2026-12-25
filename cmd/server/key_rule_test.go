package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sopholeth/internal/client"
	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
)

// These tests cover #171: one key rule on every write path. A key a node
// accepts by HTTP, MCP, peer gossip or a WebSocket attachment is one the
// HTTP data route can serve and that reads the same in gossip messages,
// listings and the stream. cluster.CheckKey is the rule; docs/api.md states
// it.

// rawRequest sends one request with requestTarget as its request line target,
// byte for byte: no client-side URL parsing, cleaning or escaping. It returns
// the status, the response headers and the trimmed body. With readBody false
// the body is left unread, for a response that never ends (/v1/stream).
func rawRequest(t *testing.T, hostPort, method, requestTarget string, body []byte, readBody bool) (int, http.Header, string) {
	t.Helper()
	connection, err := net.Dial("tcp", hostPort)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(30 * time.Second))
	request := fmt.Sprintf("%s %s HTTP/1.1\r\nHost: %s\r\nX-TTL: 600\r\nContent-Length: %d\r\nConnection: close\r\n\r\n",
		method, requestTarget, hostPort, len(body))
	if _, err := connection.Write(append([]byte(request), body...)); err != nil {
		t.Fatalf("write request: %v", err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), &http.Request{Method: method})
	if err != nil {
		t.Fatalf("%s %s: read response: %v", method, truncateForLog(requestTarget), err)
	}
	defer response.Body.Close()
	if !readBody {
		return response.StatusCode, response.Header, ""
	}
	responseBody, _ := io.ReadAll(response.Body)
	return response.StatusCode, response.Header, strings.TrimSpace(string(responseBody))
}

// rawDataRequest sends method for /v1/data/<requestTargetSegment> exactly as
// given (see rawRequest), and returns the status, the Location header and
// the trimmed body.
func rawDataRequest(t *testing.T, node *routerNode, method, requestTargetSegment string, body []byte) (int, string, string) {
	t.Helper()
	status, header, responseBody := rawRequest(t, node.hostPort, method, "/v1/data/"+requestTargetSegment, body, true)
	return status, header.Get("Location"), responseBody
}

// percentEncodeEveryByte writes every byte of key as %XX, so nothing between
// the test and the node's router can read a byte as a path delimiter or a
// dot segment.
func percentEncodeEveryByte(key string) string {
	var encoded strings.Builder
	for byteIndex := 0; byteIndex < len(key); byteIndex++ {
		fmt.Fprintf(&encoded, "%%%02X", key[byteIndex])
	}
	return encoded.String()
}

// listedKeys returns the keys in the node's /v1/keys listing, decoded.
func listedKeys(t *testing.T, node *routerNode) []string {
	t.Helper()
	status, _, responseBody := getFromNode(t, node, http.MethodGet, "/v1/keys")
	if status != http.StatusOK {
		t.Fatalf("GET /v1/keys: status %d: %s", status, truncateForLog(responseBody))
	}
	var listing struct {
		Keys []string `json:"keys"`
	}
	if err := json.Unmarshal([]byte(responseBody), &listing); err != nil {
		t.Fatalf("GET /v1/keys: not JSON: %v", err)
	}
	return listing.Keys
}

func keyRuleText(t *testing.T, key string) string {
	t.Helper()
	err := cluster.CheckKey(key)
	if err == nil {
		t.Fatalf("cluster.CheckKey(%q) = nil, want a refusal", key)
	}
	if !errors.Is(err, cluster.ErrInvalidKey) {
		t.Fatalf("cluster.CheckKey(%q) = %v, want it to wrap ErrInvalidKey", key, err)
	}
	return err.Error()
}

// TestDataRouteKeyTable pins what the HTTP data route does with each class
// of key, through the production handler on a real listener, with the
// request target sent byte for byte. The route defines which keys can be
// read back, so this table is the evidence for cluster.CheckKey: every key
// the route cannot serve is one the rule refuses, and every key the rule
// accepts is stored and served under exactly the bytes sent.
func TestDataRouteKeyTable(t *testing.T) {
	node := newRouterNode(t, "key-table", routerNodeOptions{replicationFactor: 1})
	const (
		emptyKeyText   = `invalid key: a key must not be empty`
		slashKeyText   = `invalid key: a key must not contain "/"`
		dotSegmentText = `invalid key: a key must not be "." or ".."`
		invalidUTF8    = `invalid key: a key must be valid UTF-8`
	)
	keyAtLimitThatGrowsWhenEscaped := strings.Repeat("é<%", 256) // 1024 bytes; 3072 percent-encoded

	for _, candidate := range []struct {
		name                 string
		requestTargetSegment string
		putStatus            int
		// putBody is the whole PUT response body. Empty means do not check.
		putBody string
		// storedKey is the key a 201 must have stored; the GET that follows
		// must then return the value.
		storedKey string
		getStatus int
	}{
		{name: "plain ASCII", requestTargetSegment: "plain-key", putStatus: 201, storedKey: "plain-key", getStatus: 200},
		{name: "colon and hyphen namespaces", requestTargetSegment: "project-x:task:42", putStatus: 201, storedKey: "project-x:task:42", getStatus: 200},
		{name: "space", requestTargetSegment: "a%20b", putStatus: 201, storedKey: "a b", getStatus: 200},
		{name: "percent sign", requestTargetSegment: "a%25b", putStatus: 201, storedKey: "a%b", getStatus: 200},
		{name: "percent sign before hex digits", requestTargetSegment: "a%252Fb", putStatus: 201, storedKey: "a%2Fb", getStatus: 200},
		{name: "plus, literal", requestTargetSegment: "a+b", putStatus: 201, storedKey: "a+b", getStatus: 200},
		{name: "plus, encoded", requestTargetSegment: "c%2Bd", putStatus: 201, storedKey: "c+d", getStatus: 200},
		{name: "question mark", requestTargetSegment: "a%3Fb", putStatus: 201, storedKey: "a?b", getStatus: 200},
		{name: "number sign", requestTargetSegment: "a%23b", putStatus: 201, storedKey: "a#b", getStatus: 200},
		{name: "multi-byte UTF-8, encoded", requestTargetSegment: "caf%C3%A9-%E2%98%83-%F0%9F%98%80", putStatus: 201, storedKey: "café-☃-\U0001F600", getStatus: 200},
		{name: "multi-byte UTF-8, raw bytes", requestTargetSegment: "raw-caf\xc3\xa9", putStatus: 201, storedKey: "raw-café", getStatus: 200},
		{name: "dots inside a key", requestTargetSegment: "a..b", putStatus: 201, storedKey: "a..b", getStatus: 200},
		{name: "leading dot", requestTargetSegment: ".hidden", putStatus: 201, storedKey: ".hidden", getStatus: 200},
		{name: "three dots", requestTargetSegment: "...", putStatus: 201, storedKey: "...", getStatus: 200},
		{name: "NUL byte", requestTargetSegment: "nul%00x", putStatus: 201, storedKey: "nul\x00x", getStatus: 200},
		{name: "line feed", requestTargetSegment: "lf%0Ax", putStatus: 201, storedKey: "lf\nx", getStatus: 200},
		{name: "carriage return", requestTargetSegment: "cr%0Dx", putStatus: 201, storedKey: "cr\rx", getStatus: 200},
		{name: "tab", requestTargetSegment: "tab%09x", putStatus: 201, storedKey: "tab\tx", getStatus: 200},
		{name: "DEL", requestTargetSegment: "del%7Fx", putStatus: 201, storedKey: "del\x7fx", getStatus: 200},
		{name: "C1 control U+0085", requestTargetSegment: "nel%C2%85x", putStatus: 201, storedKey: "nel\u0085x", getStatus: 200},
		{name: "line separator U+2028", requestTargetSegment: "ls%E2%80%A8x", putStatus: 201, storedKey: "ls x", getStatus: 200},
		{name: "key at the limit that triples when escaped", requestTargetSegment: percentEncodeEveryByte(keyAtLimitThatGrowsWhenEscaped), putStatus: 201, storedKey: keyAtLimitThatGrowsWhenEscaped, getStatus: 200},

		// Over the length limit: refused by size, as before #171. A read of
		// it is an ordinary miss.
		{name: "one byte over the limit", requestTargetSegment: strings.Repeat("%25", 1025), putStatus: 413, putBody: "key too long: limit is 1024 bytes", getStatus: 404},

		// A percent sign that does not start an escape is not a request
		// net/http parses, so no key arrives at all.
		{name: "invalid percent escape", requestTargetSegment: "a%zzb", putStatus: 400, putBody: "400 Bad Request", getStatus: 400},

		// The route is /v1/data/{key}: one segment. A slash never routes,
		// however it is written. A literal leading slash is a doubled slash
		// in the path; it used to be redirected (307) to /v1/data/lead,
		// where a client that followed wrote a key it had not asked for.
		// Nothing cleans the path now, so it is refused like any other
		// slash (CLO-887).
		{name: "encoded slash in the middle", requestTargetSegment: "a%2Fb", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "literal slash in the middle", requestTargetSegment: "a/b", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "encoded leading slash", requestTargetSegment: "%2Flead", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "literal leading slash", requestTargetSegment: "/lead", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "literal doubled slash in the middle", requestTargetSegment: "a//b", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "encoded trailing slash", requestTargetSegment: "trail%2F", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "literal trailing slash", requestTargetSegment: "trail/", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "only an encoded slash", requestTargetSegment: "%2F", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "empty", requestTargetSegment: "", putStatus: 400, putBody: emptyKeyText, getStatus: 400},

		// Dot segments. The node does not resolve them: a lone one reaches
		// the handler as the key, where the write is refused and a read is
		// an ordinary miss, whether it is written literally or as %2E; one
		// followed by more path is a key with a slash. They used to be
		// redirected (307) to the cleaned path, off the data route
		// (CLO-887). Before #171 the %2E spelling stored a key no standard
		// client could then read.
		{name: "dot", requestTargetSegment: ".", putStatus: 400, putBody: dotSegmentText, getStatus: 404},
		{name: "dot dot", requestTargetSegment: "..", putStatus: 400, putBody: dotSegmentText, getStatus: 404},
		{name: "dot segment before a key", requestTargetSegment: "./x", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "dot dot segment before a key", requestTargetSegment: "../x", putStatus: 400, putBody: slashKeyText, getStatus: 400},
		{name: "dot, percent-encoded", requestTargetSegment: "%2E", putStatus: 400, putBody: dotSegmentText, getStatus: 404},
		{name: "dot dot, percent-encoded", requestTargetSegment: "%2E%2E", putStatus: 400, putBody: dotSegmentText, getStatus: 404},

		// Invalid UTF-8 reaches the handler. Before #171 it was stored
		// here and replicated under a different key (see
		// TestRefusedKeysCannotRoundTrip).
		{name: "invalid UTF-8 byte", requestTargetSegment: "bad%FFx", putStatus: 400, putBody: invalidUTF8, getStatus: 404},
		{name: "truncated UTF-8 sequence", requestTargetSegment: "bad%C3%28x", putStatus: 400, putBody: invalidUTF8, getStatus: 404},
		{name: "UTF-16 surrogate in UTF-8", requestTargetSegment: "sur%ED%A0%80x", putStatus: 400, putBody: invalidUTF8, getStatus: 404},
	} {
		t.Run(candidate.name, func(t *testing.T) {
			keysBefore := listedKeys(t, node)
			value := []byte("value of " + candidate.name)
			putStatus, putLocation, putBody := rawDataRequest(t, node, http.MethodPut, candidate.requestTargetSegment, value)
			if putStatus != candidate.putStatus {
				t.Errorf("PUT: status %d (%s), want %d", putStatus, truncateForLog(putBody), candidate.putStatus)
			}
			if candidate.putBody != "" && putBody != candidate.putBody {
				t.Errorf("PUT: body %q, want %q", truncateForLog(putBody), candidate.putBody)
			}
			if putLocation != "" {
				t.Errorf("PUT: Location %q, want none: the node never redirects", putLocation)
			}

			var newKeys []string
			for _, key := range listedKeys(t, node) {
				if !slices.Contains(keysBefore, key) {
					newKeys = append(newKeys, key)
				}
			}
			if candidate.putStatus == http.StatusCreated {
				if len(newKeys) != 1 || newKeys[0] != candidate.storedKey {
					t.Errorf("PUT stored %.80q, want exactly the key %.80q", newKeys, candidate.storedKey)
				}
				if accepted := cluster.CheckKey(candidate.storedKey); accepted != nil {
					t.Errorf("the route stored a key the rule refuses: %v", accepted)
				}
			} else if len(newKeys) != 0 {
				t.Errorf("a PUT answered %d stored %.80q", putStatus, newKeys)
			}

			getStatus, getLocation, getBody := rawDataRequest(t, node, http.MethodGet, candidate.requestTargetSegment, nil)
			if getStatus != candidate.getStatus {
				t.Errorf("GET: status %d (%s), want %d", getStatus, truncateForLog(getBody), candidate.getStatus)
			}
			if getLocation != "" {
				t.Errorf("GET: Location %q, want none: the node never redirects", getLocation)
			}
			if candidate.getStatus == http.StatusOK && getBody != string(value) {
				t.Errorf("GET: body %q, want the value written %q", truncateForLog(getBody), value)
			}
		})
	}
}

// refusedKeys is one key or more from every class cluster.CheckKey refuses.
var refusedKeys = []struct {
	name string
	key  string
}{
	{"slash in the middle", "project-x/task"},
	{"leading slash", "/task"},
	{"trailing slash", "task/"},
	{"only a slash", "/"},
	{"dot", "."},
	{"dot dot", ".."},
	{"invalid UTF-8 byte", "bad\xffkey"},
	{"truncated UTF-8 sequence", "bad\xc3"},
	{"empty", ""},
}

// TestRefusedKeysCannotRoundTrip is the evidence for each class the rule
// refuses: each shows a key that a node could hold and a client could not
// then read under the same name. The JSON subtest does not depend on the
// rule. The dot segment subtest did until CLO-887: the node used to redirect
// such a request off the data route itself, and now refuses the write by the
// rule.
func TestRefusedKeysCannotRoundTrip(t *testing.T) {
	// The empty key and every spelling of a slash: see TestDataRouteKeyTable,
	// where the route answers 400 before any handler runs.

	t.Run("JSON cannot carry invalid UTF-8", func(t *testing.T) {
		for _, key := range []string{"bad\xffkey", "bad\xc3", "sur\xed\xa0\x80"} {
			wireBytes, err := json.Marshal(gossip.SimpleMessage{Type: "PUT", Key: key, MessageID: "wire"})
			if err != nil {
				t.Fatal(err)
			}
			var received gossip.SimpleMessage
			if err := json.Unmarshal(wireBytes, &received); err != nil {
				t.Fatal(err)
			}
			if received.Key == key {
				t.Errorf("key %q survived the gossip wire; the rule need not refuse it", key)
			}
			listingBytes, err := json.Marshal(map[string][]string{"keys": {key}})
			if err != nil {
				t.Fatal(err)
			}
			var listing map[string][]string
			if err := json.Unmarshal(listingBytes, &listing); err != nil {
				t.Fatal(err)
			}
			if listing["keys"][0] == key {
				t.Errorf("key %q survived a JSON listing; the rule need not refuse it", key)
			}
		}
	})

	// A client that sends a dot segment as it is (the soph client does)
	// reaches the data route with it as the key. Clients and proxies that
	// resolve dot segments first (curl by default, browsers, nginx) never
	// send one, which is why the rule refuses these two keys.
	t.Run("a dot segment sent by the soph client is refused and never redirected", func(t *testing.T) {
		node := newRouterNode(t, "key-dot-segment", routerNodeOptions{replicationFactor: 1})
		sophClient := client.New(node.httpServer.URL, nil)
		for _, key := range []string{".", ".."} {
			if escaped := url.PathEscape(key); escaped != key {
				t.Fatalf("url.PathEscape(%q) = %q: it now escapes dots, so the request would arrive as a key", key, escaped)
			}
			requestContext, cancelRequest := context.WithTimeout(context.Background(), 10*time.Second)
			result, err := sophClient.Put(requestContext, key, []byte("value"), 600)
			cancelRequest()
			if !errors.Is(err, client.ErrBadKey) {
				t.Errorf("soph client PUT of key %q: result %+v, error %v, want client.ErrBadKey", key, result, err)
			}
			if stored := listedKeys(t, node); len(stored) != 0 {
				t.Errorf("a PUT for key %q stored %q", key, stored)
			}
			requestContext, cancelRequest = context.WithTimeout(context.Background(), 10*time.Second)
			_, err = sophClient.Get(requestContext, key)
			cancelRequest()
			if !errors.Is(err, client.ErrNotFound) {
				t.Errorf("soph client GET of key %q: error %v, want client.ErrNotFound", key, err)
			}
		}
	})
}

// TestRefusedKeysAreRefusedOnEveryWritePath sends every refused class down
// each of the four write paths and expects the same error text from each,
// with nothing stored, acknowledged, forwarded or fanned out.
func TestRefusedKeysAreRefusedOnEveryWritePath(t *testing.T) {
	t.Run("HTTP PUT", func(t *testing.T) {
		node := newRouterNode(t, "key-refusal-http", routerNodeOptions{})
		replica := newRouterNode(t, "key-refusal-http-replica", routerNodeOptions{seeds: []string{node.hostPort}})
		node.waitForPeerCount(t, 1)
		replica.waitForPeerCount(t, 1)
		for _, refused := range refusedKeys {
			status, _, responseBody := rawDataRequest(t, node, http.MethodPut, percentEncodeEveryByte(refused.key), []byte("value"))
			if status != http.StatusBadRequest || responseBody != keyRuleText(t, refused.key) {
				t.Errorf("%s: status %d, body %q; want 400 and %q", refused.name, status, responseBody, keyRuleText(t, refused.key))
			}
		}
		// A write that is accepted reaches the replica, so the refused ones
		// had the same chance to.
		if status, responseBody := node.put(t, "after-refusals", []byte("value")); status != http.StatusCreated {
			t.Fatalf("PUT after refusals: status %d (%s)", status, responseBody)
		}
		waitForValue(t, replica, "after-refusals", []byte("value"))
		for nodeName, checked := range map[string]*routerNode{"the node written to": node, "its replica": replica} {
			if stored := listedKeys(t, checked); !slices.Equal(stored, []string{"after-refusals"}) {
				t.Errorf("%s holds %q, want only the accepted key", nodeName, stored)
			}
		}
	})

	// The key is in the request line, so the refusal does not wait for a
	// body: the client here announces one and never sends it. The announced
	// length is over the 256 KiB that net/http itself waits for before it
	// writes any early response.
	t.Run("HTTP PUT is refused before its body is read", func(t *testing.T) {
		node := newRouterNode(t, "key-refusal-http-unread-body", routerNodeOptions{replicationFactor: 1})
		for _, refused := range refusedKeys {
			connection, err := net.Dial("tcp", node.hostPort)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
			fmt.Fprintf(connection, "PUT /v1/data/%s HTTP/1.1\r\nHost: %s\r\nContent-Length: 1048576\r\n\r\n", percentEncodeEveryByte(refused.key), node.hostPort)
			response, err := http.ReadResponse(bufio.NewReader(connection), &http.Request{Method: http.MethodPut})
			if err != nil {
				_ = connection.Close()
				t.Errorf("%s: no answer while the body was still unsent: %v", refused.name, err)
				continue
			}
			responseBody, _ := io.ReadAll(response.Body)
			_ = response.Body.Close()
			_ = connection.Close()
			if responseText := strings.TrimSpace(string(responseBody)); response.StatusCode != http.StatusBadRequest || responseText != keyRuleText(t, refused.key) {
				t.Errorf("%s: status %d, body %q; want 400 and %q", refused.name, response.StatusCode, responseText, keyRuleText(t, refused.key))
			}
		}
	})

	t.Run("MCP store", func(t *testing.T) {
		node := newRouterNode(t, "key-refusal-mcp", routerNodeOptions{replicationFactor: 1})
		for refusedIndex, refused := range refusedKeys {
			if refused.key == "" {
				// An empty key asks store for a generated one (docs/api.md).
				// It is not a write under the empty key.
				continue
			}
			storeLine := mcpToolCall(t, 1, "store", map[string]any{"key": refused.key, "data": "value"})
			var sentArguments struct {
				Params struct {
					Arguments struct {
						Key string `json:"key"`
					} `json:"arguments"`
				} `json:"params"`
			}
			_ = json.Unmarshal([]byte(storeLine), &sentArguments)
			if sentArguments.Params.Arguments.Key != refused.key {
				// JSON cannot carry this key (invalid UTF-8), so no MCP
				// client can send it. TestClusterEntryPointsRefuseKeys
				// covers the function store calls.
				continue
			}
			responses := runMCPSession(t, node.clusterNode, []string{
				storeLine,
				mcpToolCall(t, 2, "retrieve", map[string]any{"key": refused.key}),
				mcpToolCall(t, 3, "exists", map[string]any{"key": refused.key}),
			})
			storeResult, _ := responses[1]["result"].(map[string]any)
			storeText := mcpResultText(storeResult)
			wantText := "store failed: " + keyRuleText(t, refused.key)
			if storeResult["isError"] != true || storeText != wantText {
				t.Errorf("%s (case %d): store result %v; want a tool error %q", refused.name, refusedIndex, storeResult, wantText)
			}
			// A key that can never be stored reads as any absent key does.
			retrieveResult, _ := responses[2]["result"].(map[string]any)
			if retrieveResult["isError"] == true || mcpResultText(retrieveResult) != "null" {
				t.Errorf("%s: retrieve result %v, want null", refused.name, retrieveResult)
			}
			existsResult, _ := responses[3]["result"].(map[string]any)
			if existsResult["isError"] == true || !strings.Contains(mcpResultText(existsResult), `"exists": false`) {
				t.Errorf("%s: exists result %v, want exists false", refused.name, existsResult)
			}
		}
		if stored := listedKeys(t, node); len(stored) != 0 {
			t.Errorf("refused MCP stores left %q in the store", stored)
		}
	})

	t.Run("HTTP gossip PUT", func(t *testing.T) {
		harness := newGossipIngressHarness(t, cluster.DefaultWriteLimits())
		for refusedIndex, refused := range refusedKeys {
			messageID := fmt.Sprintf("refused-gossip-%d", refusedIndex)
			// Built by hand so the key's bytes are the body's bytes: the
			// JSON encoder would replace invalid UTF-8 before sending.
			messageBody, sendable := gossipPutBody(refused.key, messageID)
			if !sendable {
				// JSON cannot carry this key, so no peer can send it over
				// HTTP gossip. TestClusterEntryPointsRefuseKeys covers the
				// function this handler calls.
				continue
			}
			response := harness.post("/v1/gossip/message", messageBody, false)
			wantText := "malformed gossip message: " + keyRuleText(t, refused.key)
			if responseText := strings.TrimSpace(response.Body.String()); response.Code != http.StatusBadRequest || responseText != wantText {
				t.Errorf("%s: status %d, body %q; want 400 and %q", refused.name, response.Code, responseText, wantText)
			}
			harness.expectNoTrace(t, refused.key, messageID)
		}
	})

	t.Run("WebSocket attachment", func(t *testing.T) {
		// A parent that still sends such keys down the pipe is an older
		// node: BroadcastToChildren does not check keys, so calling it
		// directly stands in for one. The frames cross a real WebSocket
		// and reach the child's node the way main.go's parent dispatch
		// delivers them.
		parent := newRouterNode(t, "key-refusal-ws-parent", routerNodeOptions{replicationFactor: 1})
		childHarness := newGossipIngressHarness(t, cluster.DefaultWriteLimits())
		dispatchErrors := dispatchParentFrames(t, parent, "key-refusal-ws-child", childHarness.server.clusterNode)

		sendDown := func(key, messageID string) error {
			t.Helper()
			parent.server.treeManager.BroadcastToChildren(&gossip.Message{
				Type: gossip.MessageTypePut, From: ingressSenderID, Key: key, Data: []byte("value"), TTL: 600,
				Timestamp: time.Now(), MessageID: messageID,
			})
			select {
			case dispatched := <-dispatchErrors:
				if dispatched.messageID != messageID {
					t.Fatalf("child handled message %q, want %q", dispatched.messageID, messageID)
				}
				if dispatched.key != key {
					return errKeyChangedInTransit
				}
				return dispatched.err
			case <-time.After(ingressWaitTimeout):
				t.Fatalf("the child never received message %q", messageID)
				return nil
			}
		}

		if err := sendDown("accepted-down-the-pipe", "accepted-ws"); err != nil {
			t.Fatalf("control: an accepted key was refused: %v", err)
		}
		childHarness.expectFullyHandled(t, "accepted-down-the-pipe", "accepted-ws")

		for refusedIndex, refused := range refusedKeys {
			messageID := fmt.Sprintf("refused-ws-%d", refusedIndex)
			err := sendDown(refused.key, messageID)
			if errors.Is(err, errKeyChangedInTransit) {
				// A WebSocket frame is JSON too: invalid UTF-8 does not
				// arrive as sent. See TestClusterEntryPointsRefuseKeys.
				continue
			}
			wantText := "malformed gossip message: " + keyRuleText(t, refused.key)
			if err == nil || err.Error() != wantText || !errors.Is(err, cluster.ErrMalformedMessage) || !errors.Is(err, cluster.ErrInvalidKey) {
				t.Errorf("%s: child's handler returned %v; want %q", refused.name, err, wantText)
			}
			childHarness.expectNoTrace(t, refused.key, messageID)
		}
	})
}

var errKeyChangedInTransit = errors.New("the key did not arrive as sent")

// gossipPutBody is a /v1/gossip/message PUT body with key written into it
// byte for byte. It reports false when key has bytes JSON cannot hold.
func gossipPutBody(key, messageID string) ([]byte, bool) {
	keyJSON, _ := json.Marshal(key)
	var decodedKey string
	if json.Unmarshal(keyJSON, &decodedKey) != nil || decodedKey != key {
		return nil, false
	}
	return []byte(fmt.Sprintf(`{"type":"PUT","from":%q,"key":%s,"data":"dmFsdWU=","ttl":600,"timestamp":%d,"message_id":%q}`,
		ingressSenderID, keyJSON, time.Now().Unix(), messageID)), true
}

type dispatchedFrame struct {
	messageID string
	key       string
	err       error
}

// dispatchParentFrames attaches a WebSocket child to parent and hands every
// PUT the parent sends down the pipe to receiver.HandleGossipMessage, which
// is what a transient node's parent dispatch does (main.go,
// SetParentDispatch). It returns what the handler said about each frame.
func dispatchParentFrames(t *testing.T, parent *routerNode, childID string, receiver *cluster.ClusterNode) <-chan dispatchedFrame {
	t.Helper()
	receivedPuts := attachPutCollectingChild(t, parent, childID)
	handled := make(chan dispatchedFrame, 64)
	stopDispatch, dispatchStopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(dispatchStopped)
		for {
			select {
			case received := <-receivedPuts:
				handled <- dispatchedFrame{messageID: received.MessageID, key: received.Key, err: receiver.HandleGossipMessage(received)}
			case <-stopDispatch:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(stopDispatch)
		<-dispatchStopped
	})
	return handled
}

func mcpResultText(toolResult map[string]any) string {
	contentItems, _ := toolResult["content"].([]any)
	if len(contentItems) == 0 {
		return ""
	}
	firstItem, _ := contentItems[0].(map[string]any)
	text, _ := firstItem["text"].(string)
	return text
}

// acceptedKeys are keys the rule accepts that a node could damage by reading
// them as a path, a query string, JSON, HTML or server-sent event text.
var acceptedKeys = []struct {
	name string
	key  string
}{
	{"plain", "plain-key"},
	{"colon and hyphen namespaces", "project-x:task:42"},
	{"space", "two words"},
	{"leading and trailing spaces", " padded "},
	{"percent sign", "100%"},
	{"percent sign before hex digits", "a%2Fb%2e%00"},
	{"plus", "a+b c"},
	{"question mark", "what?now=1&then=2"},
	{"number sign", "issue#171"},
	{"JSON and HTML punctuation", `"<&>'\{}[]`},
	{"backslash where a slash would be", `project-x\task`},
	{"semicolon, equals and comma", "matrix;parameter=1,2"},
	{"multi-byte UTF-8", "café-☃-\U0001F600-日本語"},
	{"dots inside a key", "a..b"},
	{"leading dot", ".hidden"},
	{"three dots", "..."},
	{"NUL byte", "nul\x00byte"},
	{"line feed and carriage return", "line\r\nbreak"},
	{"server-sent event text", "x\n\nevent: put\ndata: {}"},
	{"tab and DEL", "tab\tdel\x7f"},
	{"C1 control and line separator", "nel\u0085ls "},
	{"replacement character", "already�replaced"},
	{"key at the limit that triples when escaped", strings.Repeat("é<%", 256)},
}

// TestAcceptedKeysAreRelayedUnchanged covers the two hops the round-trip
// test's small mesh does not make: a node that takes a peer's PUT, by HTTP
// gossip or down a WebSocket attachment, forwards it to other peers and fans
// it out to its own children under the same key, byte for byte.
func TestAcceptedKeysAreRelayedUnchanged(t *testing.T) {
	harness := newGossipIngressHarness(t, cluster.DefaultWriteLimits())
	parent := newRouterNode(t, "relay-parent", routerNodeOptions{replicationFactor: 1})
	handledFrames := dispatchParentFrames(t, parent, "relay-child", harness.server.clusterNode)

	expectRelayedUnderSameKey := func(t *testing.T, key, messageID string) {
		t.Helper()
		harness.expectFullyHandled(t, key, messageID)
		harness.mutex.Lock()
		defer harness.mutex.Unlock()
		for _, sent := range harness.messagesToPeers {
			if sent.MessageID == messageID && sent.Key != key {
				t.Errorf("a %s reached a peer under key %.80q, want %.80q", sent.Type, sent.Key, key)
			}
		}
		for _, sent := range harness.messagesToChildren {
			if sent.MessageID == messageID && sent.Key != key {
				t.Errorf("the fan-out to children carried key %.80q, want %.80q", sent.Key, key)
			}
		}
	}

	for keyIndex, accepted := range acceptedKeys {
		t.Run(accepted.name, func(t *testing.T) {
			gossipMessageID := fmt.Sprintf("relay-gossip-%d", keyIndex)
			response := harness.postMessage(t, gossip.SimpleMessage{
				Type: "PUT", From: ingressSenderID, Key: accepted.key, Data: []byte("by gossip"), TTL: 600, MessageID: gossipMessageID,
			})
			if response.Code != http.StatusOK {
				t.Fatalf("gossip PUT: status %d (%s), want 200", response.Code, truncateForLog(response.Body.String()))
			}
			expectRelayedUnderSameKey(t, accepted.key, gossipMessageID)

			webSocketMessageID := fmt.Sprintf("relay-websocket-%d", keyIndex)
			parent.server.treeManager.BroadcastToChildren(&gossip.Message{
				Type: gossip.MessageTypePut, From: ingressSenderID, Key: accepted.key, Data: []byte("down the pipe"), TTL: 600,
				Timestamp: time.Now(), MessageID: webSocketMessageID,
			})
			select {
			case handledFrame := <-handledFrames:
				if handledFrame.messageID != webSocketMessageID || handledFrame.key != accepted.key || handledFrame.err != nil {
					t.Fatalf("frame handled as %+v; want message %q under the key as sent, accepted", handledFrame, webSocketMessageID)
				}
			case <-time.After(ingressWaitTimeout):
				t.Fatal("the frame never reached the child's handler")
			}
			expectRelayedUnderSameKey(t, accepted.key, webSocketMessageID)
		})
	}
}

// TestAcceptedKeysRoundTripFromEveryWritePath is the other half of #171: a
// key accepted on any write path reads back over HTTP GET, on the node that
// took the write and on a replica, and is byte-identical in /v1/keys, in MCP
// list_keys and in a /v1/stream event.
//
// The same key is written four times, once per path, each time with a new
// value, so a read can only pass on the write it follows.
func TestAcceptedKeysRoundTripFromEveryWritePath(t *testing.T) {
	writer := newRouterNode(t, "round-trip-writer", routerNodeOptions{})
	gossipReplica := newRouterNode(t, "round-trip-gossip-replica", routerNodeOptions{seeds: []string{writer.hostPort}})
	writer.waitForPeerCount(t, 1)
	gossipReplica.waitForPeerCount(t, 1)
	// The node a WebSocket attachment writes to. It has no gossip peers, so
	// the pipe is the only way a value reaches it.
	attachedNode := newRouterNode(t, "round-trip-attached", routerNodeOptions{replicationFactor: 1})
	handledFrames := dispatchParentFrames(t, writer, "round-trip-child", attachedNode.clusterNode)
	var handledFramesMutex sync.Mutex
	handledByMessageID := map[string]dispatchedFrame{}
	expectFrameAccepted := func(t *testing.T, messageID string) {
		t.Helper()
		deadline := time.After(ingressWaitTimeout)
		for {
			handledFramesMutex.Lock()
			handledFrame, wasHandled := handledByMessageID[messageID]
			handledFramesMutex.Unlock()
			if wasHandled {
				if handledFrame.err != nil {
					t.Fatalf("the attached node refused the frame: %v", handledFrame.err)
				}
				return
			}
			select {
			case nextFrame := <-handledFrames:
				handledFramesMutex.Lock()
				handledByMessageID[nextFrame.messageID] = nextFrame
				handledFramesMutex.Unlock()
			case <-deadline:
				t.Fatalf("the attached node never handled message %q", messageID)
			}
		}
	}

	writerStream := recordStream(t, writer)
	attachedStream := recordStream(t, attachedNode)

	// expectReadable checks one node: GET, /v1/keys, MCP list_keys.
	expectReadable := func(t *testing.T, node *routerNode, nodeName, key string, value []byte) {
		t.Helper()
		waitForValue(t, node, key, value)
		if status, served := node.get(t, key); status != http.StatusOK || string(served) != string(value) {
			t.Errorf("GET on %s: status %d, body %q; want 200 and %q", nodeName, status, served, value)
		}
		if !slices.Contains(listedKeys(t, node), key) {
			t.Errorf("/v1/keys on %s does not list the key byte for byte", nodeName)
		}
		// The listing also finds it by its own bytes as the prefix.
		status, _, prefixListing := getFromNode(t, node, http.MethodGet, "/v1/keys?prefix="+url.QueryEscape(key))
		var prefixed struct {
			Keys []string `json:"keys"`
		}
		if err := json.Unmarshal([]byte(prefixListing), &prefixed); err != nil || status != http.StatusOK || !slices.Contains(prefixed.Keys, key) {
			t.Errorf("/v1/keys?prefix=<key> on %s: status %d, keys %.80q, error %v", nodeName, status, prefixed.Keys, err)
		}
		responses := runMCPSession(t, node.clusterNode, []string{
			mcpToolCall(t, 1, "list_keys", map[string]any{}),
			mcpToolCall(t, 2, "retrieve", map[string]any{"key": key}),
		})
		listResult, _ := responses[1]["result"].(map[string]any)
		var mcpListing struct {
			Keys []string `json:"keys"`
		}
		if err := json.Unmarshal([]byte(mcpResultText(listResult)), &mcpListing); err != nil || !slices.Contains(mcpListing.Keys, key) {
			t.Errorf("MCP list_keys on %s does not list the key byte for byte (error %v)", nodeName, err)
		}
		retrieveResult, _ := responses[2]["result"].(map[string]any)
		var retrieved struct {
			Data string `json:"data"`
		}
		if err := json.Unmarshal([]byte(mcpResultText(retrieveResult)), &retrieved); err != nil || retrieved.Data != string(value) {
			t.Errorf("MCP retrieve on %s: %q (error %v), want %q", nodeName, retrieved.Data, err, value)
		}
	}
	// expectStreamed waits for a put event carrying exactly this key and
	// this write's value.
	expectStreamed := func(t *testing.T, recorder *streamRecorder, streamName, key string, value []byte) {
		t.Helper()
		wantPayload := base64.StdEncoding.EncodeToString(value)
		deadline := time.Now().Add(ingressWaitTimeout)
		for {
			for _, event := range recorder.events(t) {
				for _, entry := range streamEntries(event) {
					if entry["key"] == key && entry["payload"] == wantPayload {
						return
					}
				}
			}
			if time.Now().After(deadline) {
				t.Errorf("%s never showed a put for the key byte for byte", streamName)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	expectOnWriter := func(t *testing.T, key string, value []byte) {
		t.Helper()
		expectReadable(t, writer, "the node written to", key, value)
		expectStreamed(t, writerStream, "the writer's stream", key, value)
	}
	expectOnAttachedNode := func(t *testing.T, key string, value []byte) {
		t.Helper()
		expectReadable(t, attachedNode, "the attached node", key, value)
		expectStreamed(t, attachedStream, "the attached node's stream", key, value)
	}

	for keyIndex, accepted := range acceptedKeys {
		t.Run(accepted.name, func(t *testing.T) {
			key := accepted.key
			if err := cluster.CheckKey(key); err != nil {
				t.Fatalf("the rule refuses this key: %v", err)
			}

			t.Run("written by HTTP PUT", func(t *testing.T) {
				value := []byte(fmt.Sprintf("http-put-%d", keyIndex))
				if status, responseBody := writer.put(t, key, value); status != http.StatusCreated {
					t.Fatalf("PUT: status %d (%s), want 201", status, responseBody)
				}
				expectOnWriter(t, key, value)
				// A client write replicates over HTTP gossip and goes down
				// the pipe.
				expectReadable(t, gossipReplica, "the gossip replica", key, value)
				expectOnAttachedNode(t, key, value)
			})

			t.Run("written by MCP store", func(t *testing.T) {
				value := []byte(fmt.Sprintf("mcp-store-%d", keyIndex))
				responses := runMCPSession(t, writer.clusterNode, []string{
					mcpToolCall(t, 1, "store", map[string]any{"key": key, "data": string(value), "ttl_seconds": 600}),
				})
				storeResult, _ := responses[1]["result"].(map[string]any)
				var stored struct {
					Key string `json:"key"`
				}
				if err := json.Unmarshal([]byte(mcpResultText(storeResult)), &stored); err != nil || storeResult["isError"] == true || stored.Key != key {
					t.Fatalf("MCP store: result %v (error %v), want it to report the key as given", storeResult, err)
				}
				expectOnWriter(t, key, value)
				expectReadable(t, gossipReplica, "the gossip replica", key, value)
				expectOnAttachedNode(t, key, value)
			})

			t.Run("written by a peer's gossip PUT", func(t *testing.T) {
				value := []byte(fmt.Sprintf("gossip-put-%d", keyIndex))
				messageBody, err := json.Marshal(gossip.SimpleMessage{
					Type: "PUT", From: "round-trip-stranger", Key: key, Data: value, TTL: 600,
					Timestamp: time.Now().Unix(), MessageID: fmt.Sprintf("round-trip-gossip-%d", keyIndex),
				})
				if err != nil {
					t.Fatal(err)
				}
				if status, _, responseBody := postToNode(t, writer, "/v1/gossip/message", messageBody); status != http.StatusOK {
					t.Fatalf("gossip PUT: status %d (%s), want 200", status, responseBody)
				}
				// A node relays a peer's PUT to other peers only in a mesh
				// above gossip.FanoutThreshold (see
				// TestAcceptedKeysAreRelayedUnchanged), so here the replica
				// of a peer's write is the attached node.
				expectOnWriter(t, key, value)
				expectOnAttachedNode(t, key, value)
			})

			t.Run("written down a WebSocket attachment", func(t *testing.T) {
				// Only the pipe carries this write: the writer's own store
				// and its gossip peer never see it, and the attached node
				// is the one node that holds it.
				value := []byte(fmt.Sprintf("websocket-%d", keyIndex))
				messageID := fmt.Sprintf("round-trip-websocket-%d", keyIndex)
				writer.server.treeManager.BroadcastToChildren(&gossip.Message{
					Type: gossip.MessageTypePut, From: "round-trip-stranger", Key: key, Data: value, TTL: 600,
					Timestamp: time.Now(), MessageID: messageID,
				})
				expectFrameAccepted(t, messageID)
				expectOnAttachedNode(t, key, value)
				if held, _ := writer.clusterNode.Get(key); string(held) == string(value) {
					t.Fatal("the writer holds the value sent only down the pipe; the WebSocket path was not the one tested")
				}
			})
		})
	}
}
