package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"
	"time"

	"sopholeth/internal/cluster"
	"sopholeth/internal/transport/ws"
)

// Regression tests for #128: one line of input is bounded by MaxFrameBytes,
// an oversized line is discarded without being buffered and answered with a
// JSON-RPC error, and the server keeps serving the lines that follow.

// paddedPing returns a valid ping request of exactly frameBytes bytes, padded
// with insignificant JSON whitespace.
func paddedPing(t *testing.T, requestID string, frameBytes int) string {
	t.Helper()
	prefix := `{"jsonrpc":"2.0","id":"` + requestID + `","method":"ping"`
	paddingBytes := frameBytes - len(prefix) - len("}")
	if paddingBytes < 0 {
		t.Fatalf("frame of %d bytes is too small for a ping", frameBytes)
	}
	return prefix + strings.Repeat(" ", paddingBytes) + "}"
}

func decodeResponse(t *testing.T, outputLine []byte) map[string]any {
	t.Helper()
	var response map[string]any
	if err := json.Unmarshal(outputLine, &response); err != nil {
		t.Fatalf("unmarshal %.200q: %v", outputLine, err)
	}
	return response
}

func assertOversizedError(t *testing.T, response map[string]any) {
	t.Helper()
	rpcErr := rpcErrorOf(t, response)
	if rpcErr["code"] != float64(codeInvalidRequest) {
		t.Errorf("code = %v, want %d", rpcErr["code"], codeInvalidRequest)
	}
	if id, present := response["id"]; !present || id != nil {
		t.Errorf("id = %v, want null", id)
	}
	errorData, _ := rpcErr["data"].(map[string]any)
	if errorData["max_frame_bytes"] != float64(MaxFrameBytes) {
		t.Errorf("error data = %v, want max_frame_bytes %d", rpcErr["data"], MaxFrameBytes)
	}
}

func TestMaxFrameBytesIsTheNodeEnvelope(t *testing.T) {
	if int64(MaxFrameBytes) != ws.MaxFrameBytes || MaxFrameBytes != 10*1024*1024 {
		t.Fatalf("MaxFrameBytes = %d, want the 10 MiB node envelope %d", MaxFrameBytes, ws.MaxFrameBytes)
	}
}

// A frame larger than the old 1 MiB read buffer is an ordinary frame.
func TestFrameAboveOneMebibyteIsServed(t *testing.T) {
	s := openStream(t)
	defer s.close()

	const valueBytes = 2 * 1024 * 1024
	writeLimits := cluster.DefaultWriteLimits()
	writeLimits.MaxValueBytes = 3 * 1024 * 1024
	if err := s.cn.SetWriteLimits(writeLimits); err != nil {
		t.Fatalf("SetWriteLimits: %v", err)
	}

	stored := toolContent(t, s.call("tools/call",
		`{"name":"store","arguments":{"key":"large","ttl_seconds":600,"data":"`+strings.Repeat("v", valueBytes)+`"}}`))
	if stored["key"] != "large" {
		t.Fatalf("store result = %+v", stored)
	}
	retrieved := toolContent(t, s.call("tools/call", `{"name":"retrieve","arguments":{"key":"large"}}`))
	if retrievedData, _ := retrieved["data"].(string); len(retrievedData) != valueBytes {
		t.Fatalf("retrieved %d bytes, want %d", len(retrievedData), valueBytes)
	}
}

func TestFrameAtLimitOneByteOverAndRecovery(t *testing.T) {
	s := openStream(t)
	defer s.close()

	// Exactly at the limit: served. The terminator does not count, whether
	// it is "\n" or "\r\n".
	response := decodeResponse(t, s.writeLineReadLine(paddedPing(t, "at-limit", MaxFrameBytes)))
	if response["id"] != "at-limit" || response["result"] == nil {
		t.Fatalf("frame at the limit was not served: %+v", response)
	}
	response = decodeResponse(t, s.writeLineReadLine(paddedPing(t, "at-limit-crlf", MaxFrameBytes)+"\r"))
	if response["id"] != "at-limit-crlf" || response["result"] == nil {
		t.Fatalf("frame at the limit with CRLF was not served: %+v", response)
	}

	// One byte over: refused, although it is valid JSON.
	assertOversizedError(t, decodeResponse(t, s.writeLineReadLine(paddedPing(t, "over-limit", MaxFrameBytes+1))))

	// The oversized frame must not end the server. Checked here so that a
	// regression fails at once instead of blocking the next write.
	select {
	case err := <-s.done:
		t.Fatalf("server exited after an oversized frame: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	// Far over: refused, and the tail of the line is not taken for a request.
	assertOversizedError(t, decodeResponse(t, s.writeLineReadLine(paddedPing(t, "far-over-limit", 3*MaxFrameBytes))))

	// The server is still usable.
	stored := toolContent(t, s.call("tools/call", `{"name":"store","arguments":{"key":"after-oversized","ttl_seconds":600,"data":"still here"}}`))
	if stored["key"] != "after-oversized" {
		t.Fatalf("store after an oversized frame = %+v", stored)
	}
	retrieved := toolContent(t, s.call("tools/call", `{"name":"retrieve","arguments":{"key":"after-oversized"}}`))
	if retrieved["data"] != "still here" {
		t.Fatalf("retrieve after an oversized frame = %+v", retrieved)
	}
}

// endlessByteReader yields the same byte forever without allocating.
type endlessByteReader struct{ fill byte }

func (reader endlessByteReader) Read(destination []byte) (int, error) {
	for index := range destination {
		destination[index] = reader.fill
	}
	return len(destination), nil
}

// A line that never ends is read and dropped, not accumulated: memory use
// stays near the frame limit however long the line is, and when input ends
// the server reports the oversized line and exits cleanly.
func TestHugeUnterminatedLineThenEOF(t *testing.T) {
	const unterminatedLineBytes = 256 * 1024 * 1024
	const allocationCeilingBytes = 128 * 1024 * 1024

	clusterNode := cluster.NewClusterNode("mcp-frame", "localhost", 0, 0, 1, 0, 0, "", "default")
	t.Cleanup(func() { _ = clusterNode.Stop() })
	var serverOutput bytes.Buffer
	server := NewServer(clusterNode, io.LimitReader(endlessByteReader{fill: 'x'}, unterminatedLineBytes), &serverOutput, 300, 86400)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := server.Run(context.Background()); err != nil {
		t.Fatalf("Run returned %v, want nil at end of input", err)
	}
	runtime.ReadMemStats(&after)

	if allocatedBytes := after.TotalAlloc - before.TotalAlloc; allocatedBytes > allocationCeilingBytes {
		t.Errorf("allocated %d bytes reading a %d-byte line, want under %d", allocatedBytes, unterminatedLineBytes, allocationCeilingBytes)
	}
	outputLines := bytes.Split(bytes.TrimSuffix(serverOutput.Bytes(), []byte("\n")), []byte("\n"))
	if len(outputLines) != 1 {
		t.Fatalf("got %d output lines, want exactly one error: %.300q", len(outputLines), serverOutput.Bytes())
	}
	assertOversizedError(t, decodeResponse(t, outputLines[0]))
}

func TestReadFrame(t *testing.T) {
	const smallLimit = 40
	atLimit := strings.Repeat("a", smallLimit)
	overLimit := strings.Repeat("b", smallLimit+1)
	farOverLimit := strings.Repeat("c", 50*smallLimit)

	type wantFrame struct {
		payload   string
		oversized bool
	}
	for _, testCase := range []struct {
		name       string
		input      string
		wantFrames []wantFrame
	}{
		{"short lines", "one\ntwo\n", []wantFrame{{"one", false}, {"two", false}}},
		{"at limit", atLimit + "\n", []wantFrame{{atLimit, false}}},
		{"at limit with CRLF", atLimit + "\r\n", []wantFrame{{atLimit, false}}},
		{"one over", overLimit + "\nnext\n", []wantFrame{{"", true}, {"next", false}}},
		{"one over with CRLF", overLimit + "\r\nnext\n", []wantFrame{{"", true}, {"next", false}}},
		{"far over then usable", farOverLimit + "\nnext\n", []wantFrame{{"", true}, {"next", false}}},
		{"unterminated within limit", "one\n" + atLimit, []wantFrame{{"one", false}, {atLimit, false}}},
		{"unterminated over limit", farOverLimit, []wantFrame{{"", true}}},
		{"blank lines", "\n\r\none\n", []wantFrame{{"", false}, {"", false}, {"one", false}}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			// A 16-byte buffer forces every longer line through several
			// partial reads.
			reader := bufio.NewReaderSize(strings.NewReader(testCase.input), 16)
			var gotFrames []wantFrame
			for {
				frame, err := readFrame(reader, smallLimit)
				if err == nil || frame.oversized || len(frame.payload) > 0 {
					gotFrames = append(gotFrames, wantFrame{string(frame.payload), frame.oversized})
				}
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("readFrame: %v", err)
				}
			}
			if len(gotFrames) != len(testCase.wantFrames) {
				t.Fatalf("got %d frames %+v, want %+v", len(gotFrames), gotFrames, testCase.wantFrames)
			}
			for index, want := range testCase.wantFrames {
				if gotFrames[index] != want {
					t.Errorf("frame %d = %+v, want %+v", index, gotFrames[index], want)
				}
			}
		})
	}
}
