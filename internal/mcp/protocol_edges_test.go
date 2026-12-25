package mcp

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

// Tests for the protocol edges of CLO-849: response objects from the client,
// invalid requests, and store arguments of the wrong JSON type.

// processedResponse runs one message through the server without the request
// loop and returns the reply as decoded JSON, or nil when there is none.
func processedResponse(t *testing.T, server *Server, message string) map[string]any {
	t.Helper()
	response := server.process(context.Background(), []byte(message))
	if response == nil {
		return nil
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	return decoded
}

// The server sends the client no requests, so a response object from the
// client is unsolicited. JSON-RPC does not answer a response.
func TestResponseObjectFromClientGetsNoReply(t *testing.T) {
	server := newListKeysServer(t, nil)

	for _, clientResponse := range []string{
		`{"jsonrpc":"2.0","id":1,"result":{}}`,
		`{"jsonrpc":"2.0","id":2,"result":null}`,
		`{"jsonrpc":"2.0","id":3,"error":{"code":-32000,"message":"client failure"}}`,
		`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`,
		`{"jsonrpc":"2.0","result":"no id"}`,
	} {
		if reply := processedResponse(t, server, clientResponse); reply != nil {
			t.Errorf("%s: got reply %+v, want none", clientResponse, reply)
		}
	}
}

// Over the wire: responses inside a batch are skipped, and a batch of only
// responses gets no reply line at all.
func TestResponseObjectsInBatchAreSkipped(t *testing.T) {
	s := openStream(t)
	defer s.close()

	outputLine := s.writeLineReadLine(`[` +
		`{"jsonrpc":"2.0","id":1,"result":{}},` +
		`{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"client failure"}},` +
		`{"jsonrpc":"2.0","id":"real","method":"ping"}]`)
	var batchResponses []map[string]any
	if err := json.Unmarshal(outputLine, &batchResponses); err != nil {
		t.Fatalf("batch reply is not an array: %s", outputLine)
	}
	if len(batchResponses) != 1 || batchResponses[0]["id"] != "real" {
		t.Errorf("batch reply = %s, want only the ping answer", outputLine)
	}

	// The lines of one stream are answered in order when each is written
	// only after the previous answer was read, so the ping is sent inside a
	// second batch whose reply would follow any reply to the first.
	outputLine = s.writeLineReadLine(`[{"jsonrpc":"2.0","id":3,"result":{}},{"jsonrpc":"2.0","id":"after","method":"ping"}]`)
	if err := json.Unmarshal(outputLine, &batchResponses); err != nil || len(batchResponses) != 1 || batchResponses[0]["id"] != "after" {
		t.Errorf("batch reply = %s, want only the ping answer", outputLine)
	}
}

// An object that is neither a request nor a response, and JSON that is not
// an object, are invalid requests (-32600). The id is echoed when the object
// has one. Text that is not JSON stays a parse error (-32700).
func TestInvalidRequests(t *testing.T) {
	server := newListKeysServer(t, nil)

	for _, testCase := range []struct {
		message  string
		wantCode int
		wantID   any
	}{
		{`{"jsonrpc":"2.0","id":5}`, codeInvalidRequest, float64(5)},
		{`{"jsonrpc":"2.0","id":"five","params":{}}`, codeInvalidRequest, "five"},
		{`{"jsonrpc":"2.0"}`, codeInvalidRequest, nil},
		{`{}`, codeInvalidRequest, nil},
		{`{"jsonrpc":"2.0","id":6,"method":7}`, codeInvalidRequest, float64(6)},
		{`{"jsonrpc":"2.0","id":7,"method":null}`, codeInvalidRequest, float64(7)},
		{`{"jsonrpc":"2.0","method":["ping"]}`, codeInvalidRequest, nil},
		{`17`, codeInvalidRequest, nil},
		{`"ping"`, codeInvalidRequest, nil},
		{`null`, codeInvalidRequest, nil},
		{`true`, codeInvalidRequest, nil},
		{`{"jsonrpc":"2.0","id":8,"method":"ping"`, codeParseError, nil},
		{`not json`, codeParseError, nil},
	} {
		reply := processedResponse(t, server, testCase.message)
		if reply == nil {
			t.Errorf("%s: no reply, want error %d", testCase.message, testCase.wantCode)
			continue
		}
		if code := rpcErrorOf(t, reply)["code"]; code != float64(testCase.wantCode) {
			t.Errorf("%s: code = %v, want %d", testCase.message, code, testCase.wantCode)
		}
		replyID, hasID := reply["id"]
		if !hasID || replyID != testCase.wantID {
			t.Errorf("%s: id = %v (present %t), want %v", testCase.message, replyID, hasID, testCase.wantID)
		}
	}
}

// A batch element that is not an object is an invalid request with a null
// id, not a parse error: the batch itself parsed.
func TestBatchElementThatIsNotAnObjectIsInvalidRequest(t *testing.T) {
	s := openStream(t)
	defer s.close()

	outputLine := s.writeLineReadLine(`[17,"text",null,[1],{"jsonrpc":"2.0","id":"real","method":"ping"}]`)
	var batchResponses []map[string]any
	if err := json.Unmarshal(outputLine, &batchResponses); err != nil {
		t.Fatalf("batch reply is not an array: %s", outputLine)
	}
	if len(batchResponses) != 5 {
		t.Fatalf("got %d responses, want 5: %s", len(batchResponses), outputLine)
	}
	for elementIndex, batchResponse := range batchResponses[:4] {
		if code := rpcErrorOf(t, batchResponse)["code"]; code != float64(codeInvalidRequest) {
			t.Errorf("element %d: code = %v, want %d", elementIndex, code, codeInvalidRequest)
		}
		if replyID, hasID := batchResponse["id"]; !hasID || replyID != nil {
			t.Errorf("element %d: id = %v (present %t), want null", elementIndex, replyID, hasID)
		}
	}
	if batchResponses[4]["id"] != "real" || batchResponses[4]["result"] == nil {
		t.Errorf("last response = %+v, want the ping answer", batchResponses[4])
	}
}

// toolErrorText returns the message of an isError tool result, failing the
// test when the call succeeded or failed as a JSON-RPC error.
func toolErrorText(t *testing.T, response map[string]any) string {
	t.Helper()
	result, hasResult := response["result"].(map[string]any)
	if !hasResult || result["isError"] != true {
		t.Fatalf("expected an isError tool result, got %+v", response)
	}
	return result["content"].([]any)[0].(map[string]any)["text"].(string)
}

// store refuses a key that is not a string. It used to ignore it and store
// the value under a generated key.
func TestStoreRefusesKeyThatIsNotAString(t *testing.T) {
	s := openStream(t)
	defer s.close()

	for _, keyJSON := range []string{`42`, `true`, `["a"]`, `{"name":"a"}`} {
		response := s.call("tools/call", `{"name":"store","arguments":{"data":"value","key":`+keyJSON+`}}`)
		if message := toolErrorText(t, response); !strings.HasPrefix(message, "key: ") {
			t.Errorf("key %s: error = %q, want one that names key", keyJSON, message)
		}
	}
	if storedKeys := s.cn.ScanPage("", "", 10); len(storedKeys) != 0 {
		t.Errorf("refused calls stored %v", storedKeys)
	}

	// No key, a null key, and an empty key get a generated one.
	for _, arguments := range []string{`{"data":"value"}`, `{"data":"value","key":null}`, `{"data":"value","key":""}`} {
		stored := toolContent(t, s.call("tools/call", `{"name":"store","arguments":`+arguments+`}`))
		if generatedKey, _ := stored["key"].(string); len(generatedKey) < 30 {
			t.Errorf("%s: key = %q, want a generated key", arguments, generatedKey)
		}
	}
}

// store refuses a ttl_seconds with a fractional part. It used to truncate
// it. A whole number written with a fraction (600.0) is the same JSON number
// as 600 and is accepted.
func TestStoreRefusesFractionalTTL(t *testing.T) {
	s := openStream(t)
	defer s.close()

	for _, ttlJSON := range []string{`600.7`, `599.999`, `0.5`, `-600.5`, `1e-3`} {
		response := s.call("tools/call", `{"name":"store","arguments":{"data":"value","key":"fractional","ttl_seconds":`+ttlJSON+`}}`)
		if message := toolErrorText(t, response); !strings.HasPrefix(message, "ttl_seconds: ") {
			t.Errorf("ttl_seconds %s: error = %q, want one that names ttl_seconds", ttlJSON, message)
		}
	}
	if storedKeys := s.cn.ScanPage("", "", 10); len(storedKeys) != 0 {
		t.Errorf("refused calls stored %v", storedKeys)
	}

	for _, testCase := range []struct {
		ttlJSON string
		wantTTL float64
	}{
		{`600`, 600},
		{`600.0`, 600},
		{`6e2`, 600},
		{`1e300`, 86400}, // beyond any int: clamped to the maximum, as 1e9 is
		{`-1e300`, 300},
	} {
		stored := toolContent(t, s.call("tools/call", `{"name":"store","arguments":{"data":"value","key":"whole","ttl_seconds":`+testCase.ttlJSON+`}}`))
		if stored["ttl_seconds"] != testCase.wantTTL {
			t.Errorf("ttl_seconds %s: stored with %v, want %v", testCase.ttlJSON, stored["ttl_seconds"], testCase.wantTTL)
		}
	}
}

func TestToInt(t *testing.T) {
	for _, testCase := range []struct {
		value   any
		want    int
		wantErr bool
	}{
		{float64(600), 600, false},
		{float64(-3), -3, false},
		{float64(0), 0, false},
		{600.7, 0, true},
		{-0.25, 0, true},
		{1e300, math.MaxInt32, false},
		{-1e300, math.MinInt32, false},
		{int(7), 7, false},
		{int64(8), 8, false},
		{"600", 0, true},
		{nil, 0, true},
	} {
		got, err := toInt(testCase.value)
		if (err != nil) != testCase.wantErr || got != testCase.want {
			t.Errorf("toInt(%#v) = %d, %v; want %d, error %t", testCase.value, got, err, testCase.want, testCase.wantErr)
		}
	}
}

// A null ttl_seconds counts as not given and gets the default lifetime, the
// same as leaving the argument out.
func TestStoreTreatsNullTTLAsNotGiven(t *testing.T) {
	s := openStream(t)
	defer s.close()

	withoutTTL := toolContent(t, s.call("tools/call", `{"name":"store","arguments":{"data":"value","key":"without-ttl"}}`))
	withNullTTL := toolContent(t, s.call("tools/call", `{"name":"store","arguments":{"data":"value","key":"null-ttl","ttl_seconds":null}}`))
	if withNullTTL["ttl_seconds"] != withoutTTL["ttl_seconds"] {
		t.Errorf("ttl_seconds with null = %v, want the default %v", withNullTTL["ttl_seconds"], withoutTTL["ttl_seconds"])
	}
}

// TestInitializedSentAsRequestGetsAResult covers #177: a client that sent
// notifications/initialized with an id got a response with neither a result
// nor an error, which is not a JSON-RPC response.
func TestInitializedSentAsRequestGetsAResult(t *testing.T) {
	serverStream := openStream(t)
	defer serverStream.close()

	outputLine := serverStream.writeLineReadLine(`{"jsonrpc":"2.0","id":7,"method":"notifications/initialized"}`)
	var response map[string]json.RawMessage
	if err := json.Unmarshal(outputLine, &response); err != nil {
		t.Fatalf("reply is not a JSON object: %s", outputLine)
	}
	if string(response["id"]) != "7" {
		t.Errorf("id = %s, want 7", response["id"])
	}
	if _, hasError := response["error"]; hasError {
		t.Errorf("reply carries an error: %s", outputLine)
	}
	if string(response["result"]) != "{}" {
		t.Errorf("result = %s, want {}: %s", response["result"], outputLine)
	}

	// As a notification it still gets no reply: the next line read is the
	// answer to the ping that follows it.
	outputLine = serverStream.writeLineReadLine(`{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n" +
		`{"jsonrpc":"2.0","id":8,"method":"ping"}`)
	if err := json.Unmarshal(outputLine, &response); err != nil || string(response["id"]) != "8" {
		t.Errorf("after a notification the next reply is %s, want the ping's (id 8)", outputLine)
	}
}
