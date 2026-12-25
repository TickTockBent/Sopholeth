package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"sopholeth/internal/gossip"
)

// TestNoRouteDeletesOrExtendsAValue covers, through the production router
// (#183), docs/core-principles.md: "Every stored value has a TTL. An
// overwrite is a new write with a fresh local lifetime. The client API
// provides no DELETE operation and no separate TTL extension operation."
//
// Every request shaped like a delete or a TTL extension is refused, with a
// status that says so, and afterwards the value, the time the node accepted
// it and its TTL are what the one PUT left. The only requests that change a
// stored entry are a PUT and a peer's PUT message; both are new writes.
//
// The node's own router had no such test; cmd/soph's serve_test.go has one
// for the `soph serve` proxy, and mcp.TestToolsList pins the four MCP
// tools (store, retrieve, exists, list_keys), none of which deletes or
// extends.
func TestNoRouteDeletesOrExtendsAValue(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()
	router := server.Router()

	const key = "kept"
	storedValue := []byte("the value one PUT stored")
	putRequest := httptest.NewRequest(http.MethodPut, "/v1/data/"+key+"?ttl=600", bytes.NewReader(storedValue))
	putResponse := httptest.NewRecorder()
	router.ServeHTTP(putResponse, putRequest)
	if putResponse.Code != http.StatusCreated {
		t.Fatalf("PUT: status %d (%s), want 201", putResponse.Code, putResponse.Body.String())
	}
	_, acceptedAt, acceptedTTL, _ := server.clusterNode.GetWithMetadata(key)
	if acceptedTTL != 600*time.Second {
		t.Fatalf("stored TTL %v, want 10m0s", acceptedTTL)
	}

	expectUnchanged := func(t *testing.T) {
		t.Helper()
		value, createdAt, originalTTL, found := server.clusterNode.GetWithMetadata(key)
		if !found {
			t.Fatal("the request deleted the value")
		}
		if !bytes.Equal(value, storedValue) {
			t.Fatalf("the request changed the value to %q", value)
		}
		if !createdAt.Equal(acceptedAt) || originalTTL != acceptedTTL {
			t.Fatalf("the request moved the lifetime: accepted %v for %v, was %v for %v", createdAt, originalTTL, acceptedAt, acceptedTTL)
		}
	}

	refusals := map[int]bool{
		http.StatusBadRequest:       true, // the router's answer for a key with a '/' in it
		http.StatusNotFound:         true,
		http.StatusMethodNotAllowed: true,
	}
	for _, request := range []struct {
		method string
		path   string
		header map[string]string
		body   string
	}{
		// Deletes.
		{method: http.MethodDelete, path: "/v1/data/" + key},
		{method: http.MethodDelete, path: "/v1/data/" + key + "?ttl=0"},
		{method: http.MethodDelete, path: "/v1/data"},
		{method: http.MethodDelete, path: "/v1/data/"},
		{method: http.MethodDelete, path: "/v1/keys"},
		{method: http.MethodDelete, path: "/v1/keys?prefix=" + key},
		{method: http.MethodPost, path: "/v1/data/" + key + "/delete"},
		{method: http.MethodPost, path: "/v1/delete/" + key},
		{method: http.MethodPost, path: "/v1/data/" + key, header: map[string]string{"X-HTTP-Method-Override": "DELETE"}},
		{method: "PURGE", path: "/v1/data/" + key},
		// TTL extensions and other in-place changes.
		{method: http.MethodPatch, path: "/v1/data/" + key + "?ttl=86400"},
		{method: http.MethodPatch, path: "/v1/data/" + key, header: map[string]string{"X-TTL": "86400"}, body: `{"ttl":86400}`},
		{method: http.MethodPost, path: "/v1/data/" + key + "?ttl=86400"},
		{method: http.MethodPost, path: "/v1/data/" + key, header: map[string]string{"X-TTL": "86400"}},
		{method: http.MethodPost, path: "/v1/data/" + key + "/ttl", body: "86400"},
		{method: http.MethodPut, path: "/v1/data/" + key + "/ttl", body: "86400"},
		{method: http.MethodPost, path: "/v1/data/" + key + "/extend"},
		{method: http.MethodPost, path: "/v1/data/" + key + "/touch"},
		{method: http.MethodPut, path: "/v1/ttl/" + key, body: "86400"},
		{method: http.MethodPost, path: "/v1/extend/" + key},
		{method: http.MethodPost, path: "/v1/touch/" + key},
		{method: http.MethodPost, path: "/v1/keys/" + key + "/ttl", body: "86400"},
		{method: "TOUCH", path: "/v1/data/" + key},
	} {
		t.Run(request.method+" "+request.path+fmt.Sprint(request.header), func(t *testing.T) {
			httpRequest := httptest.NewRequest(request.method, request.path, strings.NewReader(request.body))
			for name, value := range request.header {
				httpRequest.Header.Set(name, value)
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httpRequest)
			if !refusals[response.Code] {
				t.Errorf("status %d (%s), want 400, 404 or 405: the client API has no delete and no TTL extension", response.Code, response.Body.String())
			}
			expectUnchanged(t)
		})
	}

	// Reads take TTL parameters from nobody: a GET or HEAD that asks for a
	// longer lifetime is an ordinary read.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method+" with TTL parameters", func(t *testing.T) {
			httpRequest := httptest.NewRequest(method, "/v1/data/"+key+"?ttl=86400", nil)
			httpRequest.Header.Set("X-TTL", "86400")
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httpRequest)
			if response.Code != http.StatusOK || response.Header().Get("X-Original-TTL") != "600" {
				t.Errorf("status %d with X-Original-TTL %q, want 200 and 600", response.Code, response.Header().Get("X-Original-TTL"))
			}
			expectUnchanged(t)
		})
	}

	// Peers have no delete or extend message either: a message of a type
	// the node does not know is ignored, and an ACK or a SYNC for the key
	// changes nothing.
	for _, messageType := range []string{"DELETE", "EXPIRE", "EXTEND", "TOUCH", "TTL", "ACK", "SYNC"} {
		t.Run("gossip message of type "+messageType, func(t *testing.T) {
			messageBody, err := json.Marshal(gossip.SimpleMessage{
				Type: messageType, From: "stranger", Key: key, TTL: 86400, Timestamp: time.Now().Unix(), MessageID: "no-delete-" + messageType,
			})
			if err != nil {
				t.Fatal(err)
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/gossip/message", bytes.NewReader(messageBody)))
			if response.Code != http.StatusOK {
				t.Errorf("status %d (%s), want 200 for a message the node ignores", response.Code, response.Body.String())
			}
			expectUnchanged(t)
		})
	}
}
