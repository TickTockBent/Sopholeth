package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"sopholeth/internal/buildinfo"
	"sopholeth/internal/cluster"
)

// newTestServer returns a Server wired to a single-node cluster, ready for
// in-process MCP calls. Tests construct the cluster directly (skipping the
// gossip listener) because the MCP handlers only touch ClusterNode.Put,
// GetWithMetadata, and ScanPage — no peers are involved.
func newTestServer(t *testing.T) (*cluster.ClusterNode, *Server, *io.PipeReader, *io.PipeWriter, *io.PipeReader, *io.PipeWriter) {
	t.Helper()

	cn := cluster.NewClusterNode(
		"mcp-test",
		"localhost",
		0, // gossip port — not started
		0,
		1, // replication factor; quorum of 1 lets writes complete locally
		0,
		5*time.Second,
		"",
		"default",
	)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := NewServer(cn, inR, outW, 300, 86400)
	return cn, srv, inR, inW, outR, outW
}

// runOne starts srv, writes one request, reads one response, then closes input.
func runOne(t *testing.T, srv *Server, inW io.WriteCloser, outR io.Reader, req string) map[string]any {
	t.Helper()

	done := make(chan error, 1)
	go func() {
		done <- srv.Run(context.Background())
	}()

	if _, err := io.WriteString(inW, req+"\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}

	br := bufio.NewReader(outR)
	line, err := br.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read response: %v", err)
	}

	_ = inW.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("server did not exit after stdin close")
	}

	var resp map[string]any
	if err := json.Unmarshal(line, &resp); err != nil {
		t.Fatalf("unmarshal response %q: %v", line, err)
	}
	return resp
}

func TestInitialize(t *testing.T) {
	_, srv, _, inW, outR, outW := newTestServer(t)
	defer outW.Close()

	resp := runOne(t, srv, inW, outR,
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}`)

	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("no result: %+v", resp)
	}
	if got := result["protocolVersion"]; got != "2024-11-05" {
		t.Errorf("protocolVersion = %v, want 2024-11-05", got)
	}
	info, ok := result["serverInfo"].(map[string]any)
	if !ok || info["name"] != "sopholeth" {
		t.Errorf("unexpected serverInfo: %+v", result["serverInfo"])
	}
	// serverInfo carries the build version, the same value `soph version`
	// prints, not a hardcoded release number (CLO-580).
	if got := info["version"]; got != buildinfo.Version() || got == "" {
		t.Errorf("serverInfo.version = %v, want build version %q", got, buildinfo.Version())
	}
}

func TestToolsList(t *testing.T) {
	_, srv, _, inW, outR, outW := newTestServer(t)
	defer outW.Close()

	resp := runOne(t, srv, inW, outR,
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)

	result := resp["result"].(map[string]any)
	tools := result["tools"].([]any)
	if len(tools) != 4 {
		t.Fatalf("expected 4 tools, got %d", len(tools))
	}

	names := map[string]bool{}
	for _, raw := range tools {
		t := raw.(map[string]any)
		names[t["name"].(string)] = true
	}
	for _, want := range []string{"store", "retrieve", "exists", "list_keys"} {
		if !names[want] {
			t.Errorf("missing tool: %s", want)
		}
	}
}

// runStream lets tests send multiple requests and collect responses on the
// same Server.Run invocation.
type stream struct {
	t     *testing.T
	srv   *Server
	inW   io.WriteCloser
	br    *bufio.Reader
	done  chan error
	idSeq int
	mu    sync.Mutex
	cn    *cluster.ClusterNode
	outW  io.Closer
}

func openStream(t *testing.T) *stream {
	t.Helper()
	cn, srv, _, inW, outR, outW := newTestServer(t)
	s := &stream{
		t:    t,
		srv:  srv,
		inW:  inW,
		br:   bufio.NewReader(outR),
		done: make(chan error, 1),
		cn:   cn,
		outW: outW,
	}
	go func() { s.done <- srv.Run(context.Background()) }()
	return s
}

func (s *stream) call(method, params string) map[string]any {
	s.t.Helper()
	s.mu.Lock()
	s.idSeq++
	id := s.idSeq
	s.mu.Unlock()
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != "" {
		req["params"] = json.RawMessage(params)
	}
	enc, _ := json.Marshal(req)
	if _, err := s.inW.Write(append(enc, '\n')); err != nil {
		s.t.Fatalf("write: %v", err)
	}
	line, err := s.br.ReadBytes('\n')
	if err != nil {
		s.t.Fatalf("read: %v", err)
	}
	var resp map[string]any
	if err := json.Unmarshal(line, &resp); err != nil {
		s.t.Fatalf("unmarshal %q: %v", line, err)
	}
	return resp
}

func (s *stream) close() {
	_ = s.inW.Close()
	select {
	case <-s.done:
	case <-time.After(2 * time.Second):
		s.t.Fatalf("server did not exit")
	}
	_ = s.outW.Close()
	_ = s.cn.Stop()
}

// toolContent extracts the JSON-marshalled text payload from a tool/call
// response and re-parses it.
func toolContent(t *testing.T, resp map[string]any) map[string]any {
	t.Helper()
	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("no result: %+v", resp)
	}
	content := result["content"].([]any)
	first := content[0].(map[string]any)
	text := first["text"].(string)
	if text == "null" {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("inner unmarshal %q: %v", text, err)
	}
	return out
}

func TestStoreRetrieveRoundtrip(t *testing.T) {
	s := openStream(t)
	defer s.close()

	resp := s.call("tools/call", `{"name":"store","arguments":{"data":"hello world","ttl_seconds":600,"key":"greeting"}}`)
	stored := toolContent(t, resp)
	if stored["key"] != "greeting" {
		t.Errorf("key = %v, want greeting", stored["key"])
	}
	if stored["ttl_seconds"].(float64) != 600 {
		t.Errorf("ttl_seconds = %v, want 600", stored["ttl_seconds"])
	}
	// Single-node test cluster reaches quorum (1) locally, so the write
	// is confirmed synchronously. "pending" would indicate a regression
	// in the local-quorum fast path.
	if stored["quorum_status"] != "confirmed" {
		t.Errorf("quorum_status = %v, want confirmed", stored["quorum_status"])
	}

	resp = s.call("tools/call", `{"name":"retrieve","arguments":{"key":"greeting"}}`)
	got := toolContent(t, resp)
	if got["data"] != "hello world" {
		t.Errorf("data = %v, want hello world", got["data"])
	}
}

func TestRetrieveMissing(t *testing.T) {
	s := openStream(t)
	defer s.close()

	resp := s.call("tools/call", `{"name":"retrieve","arguments":{"key":"nope"}}`)
	result := resp["result"].(map[string]any)
	content := result["content"].([]any)
	first := content[0].(map[string]any)
	if first["text"] != "null" {
		t.Errorf("expected text 'null', got %v", first["text"])
	}
}

func TestExists(t *testing.T) {
	s := openStream(t)
	defer s.close()

	// Missing key → exists:false.
	resp := s.call("tools/call", `{"name":"exists","arguments":{"key":"missing"}}`)
	got := toolContent(t, resp)
	if got["exists"] != false {
		t.Errorf("exists for missing = %v, want false", got["exists"])
	}

	// Store then exists:true.
	_ = s.call("tools/call", `{"name":"store","arguments":{"data":"v","ttl_seconds":600,"key":"alive"}}`)
	resp = s.call("tools/call", `{"name":"exists","arguments":{"key":"alive"}}`)
	got = toolContent(t, resp)
	if got["exists"] != true {
		t.Errorf("exists for stored = %v, want true", got["exists"])
	}
	if got["remaining_ttl_seconds"] == nil {
		t.Errorf("missing remaining_ttl_seconds")
	}
}

func TestListKeys(t *testing.T) {
	s := openStream(t)
	defer s.close()

	_ = s.call("tools/call", `{"name":"store","arguments":{"data":"a","ttl_seconds":600,"key":"proj-x:a"}}`)
	_ = s.call("tools/call", `{"name":"store","arguments":{"data":"b","ttl_seconds":600,"key":"proj-x:b"}}`)
	_ = s.call("tools/call", `{"name":"store","arguments":{"data":"c","ttl_seconds":600,"key":"other"}}`)

	resp := s.call("tools/call", `{"name":"list_keys","arguments":{"prefix":"proj-x:"}}`)
	got := toolContent(t, resp)
	keys := got["keys"].([]any)
	if len(keys) != 2 {
		t.Fatalf("got %d keys, want 2: %+v", len(keys), keys)
	}
	if keys[0] != "proj-x:a" || keys[1] != "proj-x:b" {
		t.Errorf("unexpected keys: %+v", keys)
	}

	// No prefix → all 3.
	resp = s.call("tools/call", `{"name":"list_keys","arguments":{}}`)
	got = toolContent(t, resp)
	keys = got["keys"].([]any)
	if len(keys) != 3 {
		t.Errorf("got %d keys, want 3: %+v", len(keys), keys)
	}
}

func TestStoreGeneratesKey(t *testing.T) {
	s := openStream(t)
	defer s.close()

	resp := s.call("tools/call", `{"name":"store","arguments":{"data":"anon","ttl_seconds":600}}`)
	got := toolContent(t, resp)
	key, ok := got["key"].(string)
	if !ok || len(key) < 30 {
		t.Errorf("expected uuid-shaped key, got %q", key)
	}
}

func TestStoreOmittedTTLDefaultsToThirtyMinutes(t *testing.T) {
	s := openStream(t)
	defer s.close()

	resp := s.call("tools/call", `{"name":"store","arguments":{"data":"default","key":"default-ttl"}}`)
	got := toolContent(t, resp)
	if got["ttl_seconds"].(float64) != 1800 {
		t.Errorf("ttl_seconds = %v, want 1800", got["ttl_seconds"])
	}
}

func TestStoreClampsTTL(t *testing.T) {
	s := openStream(t)
	defer s.close()

	// The MCP and cluster policies match the node's five-minute floor.
	resp := s.call("tools/call", `{"name":"store","arguments":{"data":"x","ttl_seconds":1,"key":"clamped"}}`)
	got := toolContent(t, resp)
	if got["ttl_seconds"].(float64) != 300 {
		t.Errorf("ttl_seconds = %v, want 300 (clamped)", got["ttl_seconds"])
	}
	_, _, ttl, _ := s.cn.GetWithMetadata("clamped")
	if ttl != 300*time.Second {
		t.Fatalf("stored TTL = %s, want 5m", ttl)
	}
}

// rpcErrorOf returns the JSON-RPC error object of a response, failing the
// test when the response carries a result instead.
func rpcErrorOf(t *testing.T, resp map[string]any) map[string]any {
	t.Helper()
	rpcErr, ok := resp["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected JSON-RPC error, got %+v", resp)
	}
	if _, hasResult := resp["result"]; hasResult {
		t.Fatalf("response carries both result and error: %+v", resp)
	}
	return rpcErr
}

// Unknown and empty tool names are protocol errors with the invalid-params
// code (#129). Method not found stays reserved for unknown RPC methods, and
// isError results for failures of a tool that ran.
func TestUnknownTool(t *testing.T) {
	s := openStream(t)
	defer s.close()

	for _, testCase := range []struct {
		name        string
		params      string
		wantMessage string
	}{
		{"unknown name", `{"name":"not_a_tool","arguments":{}}`, `unknown tool: "not_a_tool"`},
		{"empty name", `{"name":"","arguments":{}}`, "tool name is required"},
		{"missing name", `{"arguments":{}}`, "tool name is required"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			rpcErr := rpcErrorOf(t, s.call("tools/call", testCase.params))
			if rpcErr["code"] != float64(codeInvalidParams) {
				t.Errorf("code = %v, want %d", rpcErr["code"], codeInvalidParams)
			}
			if rpcErr["message"] != testCase.wantMessage {
				t.Errorf("message = %q, want %q", rpcErr["message"], testCase.wantMessage)
			}
		})
	}
}

func TestUnknownMethodIsMethodNotFound(t *testing.T) {
	s := openStream(t)
	defer s.close()

	// server/discover is the probe a 2026-07-28 client sends to a stdio
	// server. Any unrecognized error tells it to fall back to initialize.
	for _, method := range []string{"no/such/method", "server/discover"} {
		rpcErr := rpcErrorOf(t, s.call(method, `{}`))
		if rpcErr["code"] != float64(codeMethodNotFound) {
			t.Errorf("%s: code = %v, want %d", method, rpcErr["code"], codeMethodNotFound)
		}
	}
}

func TestToolExecutionFailureIsErrorResult(t *testing.T) {
	s := openStream(t)
	defer s.close()

	resp := s.call("tools/call", `{"name":"retrieve","arguments":{}}`)
	result, ok := resp["result"].(map[string]any)
	if !ok || result["isError"] != true {
		t.Fatalf("expected isError result, got %+v", resp)
	}
}

// The server answers with the requested protocol version only when it
// implements it, and otherwise with the latest it implements (#132).
func TestInitializeNegotiatesProtocolVersion(t *testing.T) {
	s := openStream(t)
	defer s.close()

	const latestVersion = "2025-11-25"
	for _, testCase := range []struct {
		name        string
		params      string
		wantVersion string
	}{
		{"supported 2024-11-05", `{"protocolVersion":"2024-11-05"}`, "2024-11-05"},
		{"supported 2025-03-26", `{"protocolVersion":"2025-03-26"}`, "2025-03-26"},
		{"supported 2025-06-18", `{"protocolVersion":"2025-06-18"}`, "2025-06-18"},
		{"supported 2025-11-25", `{"protocolVersion":"2025-11-25"}`, "2025-11-25"},
		{"newer revision without a handshake", `{"protocolVersion":"2026-07-28"}`, latestVersion},
		{"future date", `{"protocolVersion":"2099-01-01"}`, latestVersion},
		{"older than any supported", `{"protocolVersion":"2024-10-07"}`, latestVersion},
		{"not a date", `{"protocolVersion":"1.0.0"}`, latestVersion},
		{"empty string", `{"protocolVersion":""}`, latestVersion},
		{"absent field", `{"capabilities":{}}`, latestVersion},
		{"null field", `{"protocolVersion":null}`, latestVersion},
		{"absent params", ``, latestVersion},
		{"null params", `null`, latestVersion},
		// The example requests printed on the 2024-11-05 and 2025-11-25
		// lifecycle pages of modelcontextprotocol.io. The initialize
		// payloads of Claude Code, Cursor and other real clients were not
		// established: Claude Code's documentation does not publish its
		// payload and no client was run against this server.
		{"2024-11-05 specification example",
			`{"protocolVersion":"2024-11-05","capabilities":{"roots":{"listChanged":true},"sampling":{}},"clientInfo":{"name":"ExampleClient","version":"1.0.0"}}`,
			"2024-11-05"},
		{"2025-11-25 specification example",
			`{"protocolVersion":"2025-11-25","capabilities":{"roots":{"listChanged":true},"sampling":{},"elicitation":{"form":{},"url":{}},"tasks":{"requests":{"elicitation":{"create":{}},"sampling":{"createMessage":{}}}}},"clientInfo":{"name":"ExampleClient","title":"Example Client Display Name","version":"1.0.0","description":"An example MCP client application","icons":[{"src":"https://example.com/icon.png","mimeType":"image/png","sizes":["48x48"]}],"websiteUrl":"https://example.com"}}`,
			"2025-11-25"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			resp := s.call("initialize", testCase.params)
			result, ok := resp["result"].(map[string]any)
			if !ok {
				t.Fatalf("no result: %+v", resp)
			}
			if got := result["protocolVersion"]; got != testCase.wantVersion {
				t.Errorf("protocolVersion = %v, want %s", got, testCase.wantVersion)
			}
		})
	}
}

func TestInitializeRejectsMalformedProtocolVersion(t *testing.T) {
	s := openStream(t)
	defer s.close()

	for _, testCase := range []struct {
		name   string
		params string
	}{
		{"number", `{"protocolVersion":20251125}`},
		{"boolean", `{"protocolVersion":true}`},
		{"object", `{"protocolVersion":{"date":"2025-11-25"}}`},
		{"array", `{"protocolVersion":["2025-11-25"]}`},
		{"params is an array", `["2025-11-25"]`},
		{"params is a string", `"2025-11-25"`},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			rpcErr := rpcErrorOf(t, s.call("initialize", testCase.params))
			if rpcErr["code"] != float64(codeInvalidParams) {
				t.Errorf("code = %v, want %d", rpcErr["code"], codeInvalidParams)
			}
			errorData, _ := rpcErr["data"].(map[string]any)
			supported, _ := errorData["supported"].([]any)
			if len(supported) != len(supportedProtocolVersions) || supported[0] != supportedProtocolVersions[0] {
				t.Errorf("error data supported = %v, want %v", errorData["supported"], supportedProtocolVersions)
			}
		})
	}
}

// writeLineReadLine sends one raw line and returns the next output line.
func (s *stream) writeLineReadLine(line string) []byte {
	s.t.Helper()
	if _, err := io.WriteString(s.inW, line+"\n"); err != nil {
		s.t.Fatalf("write: %v", err)
	}
	outputLine, err := s.br.ReadBytes('\n')
	if err != nil {
		s.t.Fatalf("read: %v", err)
	}
	return outputLine
}

// MCP 2025-03-26 requires servers to receive JSON-RPC batches.
func TestBatchRequests(t *testing.T) {
	s := openStream(t)
	defer s.close()

	outputLine := s.writeLineReadLine(`[` +
		`{"jsonrpc":"2.0","id":"first","method":"ping"},` +
		`{"jsonrpc":"2.0","method":"notifications/initialized"},` +
		`{"jsonrpc":"2.0","id":2,"method":"no/such/method"},` +
		`17]`)
	var batchResponses []map[string]any
	if err := json.Unmarshal(outputLine, &batchResponses); err != nil {
		t.Fatalf("batch reply is not an array: %s", outputLine)
	}
	if len(batchResponses) != 3 {
		t.Fatalf("got %d responses, want 3 (the notification gets none): %s", len(batchResponses), outputLine)
	}
	if batchResponses[0]["id"] != "first" || batchResponses[0]["result"] == nil {
		t.Errorf("first response = %+v", batchResponses[0])
	}
	if rpcErrorOf(t, batchResponses[1])["code"] != float64(codeMethodNotFound) || batchResponses[1]["id"] != float64(2) {
		t.Errorf("second response = %+v", batchResponses[1])
	}
	if rpcErrorOf(t, batchResponses[2])["code"] != float64(codeInvalidRequest) || batchResponses[2]["id"] != nil {
		t.Errorf("third response = %+v", batchResponses[2])
	}

	// A batch of notifications gets no reply, so the next line out answers
	// the ping that follows it.
	if _, err := io.WriteString(s.inW, `[{"jsonrpc":"2.0","method":"notifications/initialized"}]`+"\n"); err != nil {
		t.Fatalf("write: %v", err)
	}
	outputLine = s.writeLineReadLine(`{"jsonrpc":"2.0","id":"after","method":"ping"}`)
	if !bytes.Contains(outputLine, []byte(`"id":"after"`)) {
		t.Errorf("expected only the ping reply, got %s", outputLine)
	}

	for _, malformedBatch := range []struct {
		line     string
		wantCode int
	}{
		{`[]`, codeInvalidRequest},
		{`[{"jsonrpc":"2.0","id":1,"method":"ping"}`, codeParseError},
	} {
		var response map[string]any
		if err := json.Unmarshal(s.writeLineReadLine(malformedBatch.line), &response); err != nil {
			t.Fatalf("%s: reply is not one object: %v", malformedBatch.line, err)
		}
		if rpcErrorOf(t, response)["code"] != float64(malformedBatch.wantCode) {
			t.Errorf("%s: response = %+v, want code %d", malformedBatch.line, response, malformedBatch.wantCode)
		}
	}
}

func TestNotificationProducesNoResponse(t *testing.T) {
	_, srv, _, inW, outR, outW := newTestServer(t)
	defer outW.Close()

	done := make(chan error, 1)
	go func() { done <- srv.Run(context.Background()) }()

	// Notification (no id field), then a real call so we can prove the
	// reader only saw one response on the wire.
	io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/initialized"}`+"\n")
	io.WriteString(inW, `{"jsonrpc":"2.0","id":7,"method":"tools/list"}`+"\n")

	br := bufio.NewReader(outR)
	line, err := br.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	// The notification must not produce output; first frame is the tools/list reply.
	if !strings.Contains(string(line), `"id":7`) {
		t.Errorf("expected id=7 frame first, got %s", line)
	}

	_ = inW.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("server did not exit")
	}
}

func TestParseErrorEmitsResponse(t *testing.T) {
	_, srv, _, inW, outR, outW := newTestServer(t)
	defer outW.Close()

	done := make(chan error, 1)
	go func() { done <- srv.Run(context.Background()) }()

	io.WriteString(inW, "{not valid json\n")
	br := bufio.NewReader(outR)
	line, err := br.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Contains(line, []byte(`-32700`)) {
		t.Errorf("expected parse-error code, got %s", line)
	}
	_ = inW.Close()
	<-done
}
