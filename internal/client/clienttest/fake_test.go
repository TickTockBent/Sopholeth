package clienttest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestFakeNeverRedirectsAnUncleanedPath holds the fake to what the node
// does with a path that has a doubled slash or a dot segment (CLO-887,
// cmd/server httpHandler): the path is served as sent or refused, never
// answered with a redirect to a cleaned path. Under /v1/data/ everything
// after the prefix is the key as sent; anywhere else such a path is an
// unknown path. The fake used an http.ServeMux, which redirects these, so a
// client test could pass against the fake on a request the node refuses.
func TestFakeNeverRedirectsAnUncleanedPath(t *testing.T) {
	fakeNode := New()
	fakeServer := httptest.NewServer(fakeNode.Handler())
	defer fakeServer.Close()
	// A client that reports a redirect instead of following it.
	noRedirectClient := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	defer noRedirectClient.CloseIdleConnections()

	requests := []struct {
		method     string
		path       string
		wantStatus int
	}{
		// Under /v1/data/: the rest of the path is the key, and a key with
		// a "/" is refused for every method.
		{http.MethodPut, "/v1/data//lead", http.StatusBadRequest},
		{http.MethodGet, "/v1/data//lead", http.StatusBadRequest},
		{http.MethodHead, "/v1/data//lead", http.StatusBadRequest},
		{http.MethodPut, "/v1/data/a//b", http.StatusBadRequest},
		{http.MethodPut, "/v1/data/./x", http.StatusBadRequest},
		{http.MethodPut, "/v1/data/../x", http.StatusBadRequest},
		{http.MethodGet, "/v1/data/../x", http.StatusBadRequest},
		{http.MethodPut, "/v1/data/lead/", http.StatusBadRequest},
		// "." and ".." are keys no write accepts, so a read finds nothing.
		{http.MethodPut, "/v1/data/.", http.StatusBadRequest},
		{http.MethodGet, "/v1/data/.", http.StatusNotFound},
		{http.MethodHead, "/v1/data/.", http.StatusNotFound},
		{http.MethodPut, "/v1/data/..", http.StatusBadRequest},
		{http.MethodGet, "/v1/data/..", http.StatusNotFound},
		// Anywhere else an uncleaned path is an unknown path.
		{http.MethodPut, "//v1/data/x", http.StatusNotFound},
		{http.MethodGet, "/v1//data/x", http.StatusNotFound},
		{http.MethodGet, "/v1//health", http.StatusNotFound},
		{http.MethodGet, "//v1/health", http.StatusNotFound},
		{http.MethodGet, "/v1/./status", http.StatusNotFound},
		{http.MethodGet, "/v1/../v1/health", http.StatusNotFound},
		{http.MethodGet, "/v1//keys", http.StatusNotFound},
		{http.MethodGet, "//", http.StatusNotFound},
		{http.MethodGet, "/./", http.StatusNotFound},
		{http.MethodGet, "/v1/health/", http.StatusNotFound},
		{http.MethodGet, "/v1/data", http.StatusNotFound},
		// Clean paths answer as they did.
		{http.MethodPut, "/v1/data/lead-clean", http.StatusCreated},
		{http.MethodGet, "/v1/data/lead-clean", http.StatusOK},
		{http.MethodGet, "/v1/data/never-written", http.StatusNotFound},
		{http.MethodGet, "/v1/data/", http.StatusBadRequest},
		{http.MethodGet, "/v1/keys", http.StatusOK},
		{http.MethodGet, "/v1/health", http.StatusOK},
		{http.MethodGet, "/v1/status", http.StatusOK},
		{http.MethodGet, "/v1/topology", http.StatusOK},
		{http.MethodGet, "/v1/metrics", http.StatusOK},
	}
	for _, request := range requests {
		t.Run(request.method+" "+request.path, func(t *testing.T) {
			httpRequest, err := http.NewRequest(request.method, fakeServer.URL+request.path, strings.NewReader("value"))
			if err != nil {
				t.Fatal(err)
			}
			if httpRequest.URL.Path != request.path {
				t.Fatalf("the request would be sent to %q, not %q; the case tests nothing", httpRequest.URL.Path, request.path)
			}
			response, err := noRedirectClient.Do(httpRequest)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if location := response.Header.Get("Location"); location != "" || (response.StatusCode >= 300 && response.StatusCode < 400) {
				t.Fatalf("status %d with Location %q: the fake redirected; the node serves a path as sent or refuses it", response.StatusCode, location)
			}
			if response.StatusCode != request.wantStatus {
				t.Fatalf("status %d, want %d as the node answers", response.StatusCode, request.wantStatus)
			}
		})
	}

	// Nothing above may have written a key the client did not name.
	for _, unwrittenKey := range []string{"lead", "x", "b", ".", "..", ""} {
		if _, stored := fakeNode.Value(unwrittenKey); stored {
			t.Errorf("the fake stored the key %q, which no request named", unwrittenKey)
		}
	}
	if _, stored := fakeNode.Value("lead-clean"); !stored {
		t.Error("the fake did not store the one key written through a clean path")
	}
}
