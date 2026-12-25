// Package mcp implements a Model Context Protocol server over stdio that
// exposes a local *cluster.ClusterNode through four tools: store,
// retrieve, exists, list_keys. The wire format is
// newline-delimited JSON-RPC 2.0, matching the MCP stdio transport.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"sopholeth/internal/buildinfo"
	"sopholeth/internal/cluster"
	"sopholeth/internal/storage"
	"sopholeth/internal/transport/ws"
)

const defaultStoreTTLSeconds = 30 * 60

// MaxFrameBytes is the largest JSON-RPC message the server reads from one
// line of input, not counting the line terminator. It is the node's one
// envelope size, ws.MaxFrameBytes (10 MiB), which also caps HTTP request
// bodies and WebSocket messages, so no surface accepts a larger write than
// another.
//
// The frame limit is separate from the value limit. A store call carries the
// value as a JSON string in "data", and the node checks the decoded value
// against NODE_MAX_VALUE_BYTES (default 100 KiB) after parsing. JSON
// escaping can make the serialized string up to six times the decoded size
// (every byte written as \u00XX), so a default-size value needs at most
// about 600 KiB of frame, plus up to 6 KiB for a 1 KiB key and a few hundred
// bytes of envelope. If NODE_MAX_VALUE_BYTES is raised, a value of up to
// about 1.6 MiB fits however it is escaped, a value that needs little
// escaping fits up to nearly 10 MiB, and above that the frame limit refuses
// the call first, as the HTTP body cap does for PUT.
const MaxFrameBytes = int(ws.MaxFrameBytes)

// readBufferBytes is the size of the input buffer. It bounds how much is
// read at a time, not how long a line may be; MaxFrameBytes does that.
const readBufferBytes = 64 * 1024

// maxInFlightRequests is how many input lines the server works on at once.
// A line is one request, one notification or one batch. When that many are
// in flight, Run stops taking lines until one finishes: the next line waits
// in the pipe and the host's writes block, which is the backpressure a stdio
// pipe already offers. Nothing is refused, so a client never has to retry.
//
// Sixteen is more than one MCP host sends in parallel (the tool calls of one
// model turn), and it bounds the input held in memory: at most this many
// frames in flight, one handed to Run and waiting for a slot, one queued
// behind it and one being read, each of at most MaxFrameBytes. It is not
// configurable.
const maxInFlightRequests = 16

// supportedProtocolVersions lists the MCP revisions this server implements,
// newest first. Each was checked against its published lifecycle, tools and
// stdio transport pages for a tools-only stdio server:
//
//   - 2024-11-05: the baseline this server was written against.
//   - 2025-03-26: adds one requirement that applies here, receiving JSON-RPC
//     batches (dispatchBatch). Authorization and Streamable HTTP are HTTP
//     only; tool annotations are optional.
//   - 2025-06-18: removes batching; structured output, title and _meta are
//     optional for servers.
//   - 2025-11-25: icons, tasks and elicitation are optional; input validation
//     failures are tool execution errors, which toolStore and the others
//     already return.
//
// 2026-07-28 is not supported. It replaces the initialize handshake with
// per-request metadata and requires server/discover, resultType on every
// result and cache fields on tools/list, none of which exist here. Its
// clients probe stdio servers with server/discover and fall back to
// initialize on any unrecognized error; this server answers that probe with
// method not found.
var supportedProtocolVersions = []string{"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}

// negotiateProtocolVersion applies the lifecycle rule shared by every
// supported revision: answer with the requested version when the server
// supports it, otherwise with the latest version the server supports. The
// client disconnects if it cannot use the answer.
func negotiateProtocolVersion(requestedVersion string) string {
	for _, supportedVersion := range supportedProtocolVersions {
		if requestedVersion == supportedVersion {
			return supportedVersion
		}
	}
	return supportedProtocolVersions[0]
}

// Server reads JSON-RPC requests line by line from in and writes replies to
// out. Concurrent writes from request-handler goroutines are serialized
// through writeMu so framing stays intact.
type Server struct {
	cluster *cluster.ClusterNode
	minTTL  int
	maxTTL  int

	in  *bufio.Reader
	out io.Writer

	maxFrameBytes int

	// scanPage reads one bounded page of live keys. It is the cluster
	// node's ScanPage; tests replace it to observe the paging.
	scanPage func(prefix, cursor string, limit int) []string

	writeMu sync.Mutex
}

func NewServer(cn *cluster.ClusterNode, in io.Reader, out io.Writer, minTTL, maxTTL int) *Server {
	return &Server{
		cluster:       cn,
		minTTL:        minTTL,
		maxTTL:        maxTTL,
		in:            bufio.NewReaderSize(in, readBufferBytes),
		out:           out,
		maxFrameBytes: MaxFrameBytes,
		scanPage:      cn.ScanPage,
	}
}

// inboundFrame is one line of input: its payload without the terminator, or
// a marker that the line was longer than the frame limit and was discarded.
type inboundFrame struct {
	payload   []byte
	oversized bool
}

// readFrame reads one line. It never holds more than maxFrameBytes of a line
// (plus its terminator and one read buffer): once a line passes the limit,
// what was collected is released and the rest of the line is read and
// dropped up to its newline, so the next line starts clean. A final line
// without a newline is returned together with io.EOF.
func readFrame(reader *bufio.Reader, maxFrameBytes int) (inboundFrame, error) {
	const terminatorAllowance = len("\r\n")
	var frame inboundFrame
	for {
		fragment, readErr := reader.ReadSlice('\n')
		if !frame.oversized {
			if len(frame.payload)+len(fragment) > maxFrameBytes+terminatorAllowance {
				frame = inboundFrame{oversized: true}
			} else {
				frame.payload = append(frame.payload, fragment...)
			}
		}
		if errors.Is(readErr, bufio.ErrBufferFull) {
			continue
		}
		if !frame.oversized {
			frame.payload = bytes.TrimSuffix(frame.payload, []byte("\n"))
			frame.payload = bytes.TrimSuffix(frame.payload, []byte("\r"))
			if len(frame.payload) > maxFrameBytes {
				frame = inboundFrame{oversized: true}
			}
		}
		return frame, readErr
	}
}

// Run reads requests until stdin closes or ctx is cancelled. Each line is
// dispatched in its own goroutine so a slow tools/call doesn't head-of-line
// block the next request, with at most maxInFlightRequests lines in flight.
// At that cap Run waits for a slot before it takes another line.
//
// Run returns only after every dispatched line has finished. When stdin
// closes while Run waits for a slot, the lines already read are still
// served. When ctx is cancelled, Run stops waiting at once and lines not yet
// dispatched are dropped unanswered.
func (s *Server) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()

	requestSlots := make(chan struct{}, maxInFlightRequests)

	// Buffered + ctx-aware send so a Run() exit via ctx cancellation
	// doesn't strand the reader goroutine forever blocked on `frames <-`.
	// The read still pins the goroutine until stdin closes, but that's
	// always finite — the parent closes our stdin when it tears us down.
	frames := make(chan inboundFrame, 1)
	readErr := make(chan error, 1)
	go func() {
		defer close(frames)
		for {
			frame, err := readFrame(s.in, s.maxFrameBytes)
			if frame.oversized || len(frame.payload) > 0 {
				select {
				case frames <- frame:
				case <-ctx.Done():
					readErr <- ctx.Err()
					return
				}
			}
			if err != nil {
				readErr <- err
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case frame, ok := <-frames:
			if !ok {
				err := <-readErr
				if errors.Is(err, io.EOF) {
					return nil
				}
				return err
			}
			if frame.oversized {
				// The request id went with the discarded line, so the error
				// carries a null id. The server stays up for the next line.
				oversizedError := nullIDError(codeInvalidRequest,
					fmt.Sprintf("message exceeds the %d-byte frame limit and was discarded", s.maxFrameBytes))
				oversizedError.Error.Data = map[string]any{"max_frame_bytes": s.maxFrameBytes}
				s.writeMessage(oversizedError)
				continue
			}
			select {
			case requestSlots <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			wg.Add(1)
			go func(raw []byte) {
				defer wg.Done()
				defer func() { <-requestSlots }()
				s.dispatch(ctx, raw)
			}(frame.payload)
		}
	}
}

// ─── JSON-RPC types ─────────────────────────────────────────────────

// inboundMessage is one JSON-RPC object from the client. Every member is
// kept raw so that a member of the wrong type is told apart from a line that
// is not JSON. Result and Error are read only to recognize a response.
type inboundMessage struct {
	ID     json.RawMessage `json:"id"`
	Method json.RawMessage `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  json.RawMessage `json:"error"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603
)

func (s *Server) dispatch(ctx context.Context, raw []byte) {
	if trimmed := bytes.TrimLeft(raw, " \t\r\n"); len(trimmed) > 0 && trimmed[0] == '[' {
		s.dispatchBatch(ctx, raw)
		return
	}
	if response := s.process(ctx, raw); response != nil {
		s.writeMessage(*response)
	}
}

// dispatchBatch handles a JSON-RPC batch: an array of requests and
// notifications answered with one array of responses, or with nothing when
// every element was a notification. MCP 2025-03-26 requires servers to
// receive batches; the revisions before and after do not use them. Elements
// are processed in order, one at a time, on the goroutine of the line that
// carried them. A batch therefore holds one of the maxInFlightRequests slots
// however many elements it has, and never waits for a second one.
func (s *Server) dispatchBatch(ctx context.Context, raw []byte) {
	var batchElements []json.RawMessage
	if err := json.Unmarshal(raw, &batchElements); err != nil {
		s.writeMessage(nullIDError(codeParseError, err.Error()))
		return
	}
	if len(batchElements) == 0 {
		s.writeMessage(nullIDError(codeInvalidRequest, "empty batch"))
		return
	}
	batchResponses := make([]rpcResponse, 0, len(batchElements))
	for _, batchElement := range batchElements {
		if response := s.process(ctx, batchElement); response != nil {
			batchResponses = append(batchResponses, *response)
		}
	}
	if len(batchResponses) > 0 {
		s.writeMessage(batchResponses)
	}
}

// nullIDError builds an error response for input whose request id is not
// known, which JSON-RPC answers with a null id.
func nullIDError(code int, message string) rpcResponse {
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      json.RawMessage("null"),
		Error:   &rpcError{Code: code, Message: message},
	}
}

// process handles one line, or one element of a batch, and returns the
// response to send. It returns nil for a notification and for a response
// object.
func (s *Server) process(ctx context.Context, raw []byte) *rpcResponse {
	var req inboundMessage
	if err := json.Unmarshal(raw, &req); err != nil {
		// No ID available, so the error carries a null id. Text that is not
		// JSON is a parse error. JSON that is not an object (a number, a
		// string, null, an array inside a batch) is an invalid request.
		response := nullIDError(codeParseError, err.Error())
		if json.Valid(raw) {
			response = nullIDError(codeInvalidRequest, "request must be a JSON object")
		}
		return &response
	}

	if len(req.Method) == 0 {
		// An object with a result or an error and no method is a response.
		// This server sends the client no requests, so every response is
		// unsolicited, and JSON-RPC does not answer a response.
		if len(req.Result) > 0 || len(req.Error) > 0 {
			return nil
		}
		return invalidRequest(req.ID, "request has no method")
	}
	var method string
	if err := json.Unmarshal(req.Method, &method); err != nil || bytes.Equal(req.Method, []byte("null")) {
		return invalidRequest(req.ID, "method must be a string")
	}

	// Notification: no id field. JSON-RPC requires we MUST NOT respond.
	isNotification := len(req.ID) == 0

	result, rpcErr := s.handle(ctx, method, req.Params)

	if isNotification {
		return nil
	}

	resp := rpcResponse{JSONRPC: "2.0", ID: req.ID}
	if rpcErr != nil {
		resp.Error = rpcErr
	} else {
		resp.Result = result
	}
	return &resp
}

// invalidRequest builds the error for an object that is not a request. It
// carries the object's id when it has one and a null id otherwise.
func invalidRequest(requestID json.RawMessage, message string) *rpcResponse {
	response := nullIDError(codeInvalidRequest, message)
	if len(requestID) > 0 {
		response.ID = requestID
	}
	return &response
}

// writeMessage writes one response, or one batch of responses, as a single
// line.
func (s *Server) writeMessage(message any) {
	data, err := json.Marshal(message)
	if err != nil {
		// Last-resort error envelope. If even this fails, we silently drop —
		// stdout is the only return channel and we can't log to it.
		data = []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"marshal failed"}}`)
	}
	data = append(data, '\n')
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, _ = s.out.Write(data)
}

// ─── Method dispatch ────────────────────────────────────────────────

func (s *Server) handle(ctx context.Context, method string, params json.RawMessage) (any, *rpcError) {
	switch method {
	case "initialize":
		return s.handleInitialize(params)
	case "notifications/initialized":
		// No-op; client tells server it's ready. Sent as a notification it
		// gets no reply. Sent with an id it is a request, and a request is
		// owed a response with a result or an error, so it gets an empty
		// result like ping (#177).
		return map[string]any{}, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return s.handleToolsList(), nil
	case "tools/call":
		return s.handleToolCall(ctx, params)
	default:
		return nil, &rpcError{Code: codeMethodNotFound, Message: "method not found: " + method}
	}
}

func (s *Server) handleInitialize(params json.RawMessage) (any, *rpcError) {
	// A client must send a protocol version string. One that sends none
	// (absent or null) is treated like one that asked for a version this
	// server does not have: it is offered the latest and decides for itself.
	// A protocolVersion of any other JSON type, or params that are not an
	// object, are malformed and rejected as invalid params, with the
	// supported versions in the error data as the lifecycle page shows.
	var initializeParams struct {
		ProtocolVersion json.RawMessage `json:"protocolVersion"`
	}
	if len(params) > 0 && !bytes.Equal(bytes.TrimSpace(params), []byte("null")) {
		if err := json.Unmarshal(params, &initializeParams); err != nil {
			return nil, &rpcError{
				Code:    codeInvalidParams,
				Message: "initialize params must be an object",
				Data:    map[string]any{"supported": supportedProtocolVersions},
			}
		}
	}
	requestedVersion := ""
	if rawVersion := initializeParams.ProtocolVersion; len(rawVersion) > 0 && !bytes.Equal(rawVersion, []byte("null")) {
		if err := json.Unmarshal(rawVersion, &requestedVersion); err != nil {
			return nil, &rpcError{
				Code:    codeInvalidParams,
				Message: "protocolVersion must be a string",
				Data:    map[string]any{"supported": supportedProtocolVersions, "requested": rawVersion},
			}
		}
	}

	return map[string]any{
		"protocolVersion": negotiateProtocolVersion(requestedVersion),
		"capabilities": map[string]any{
			"tools": map[string]any{},
		},
		"serverInfo": map[string]any{
			"name":    "sopholeth",
			"version": buildinfo.Version(),
		},
	}, nil
}

// ─── Tools ──────────────────────────────────────────────────────────

type toolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

func (s *Server) handleToolsList() any {
	return map[string]any{"tools": tools()}
}

func tools() []toolDef {
	return []toolDef{
		{
			Name: "store",
			Description: "Store temporary data with a mandatory TTL. Use this for handoffs, coordination hints, and disposable working state. " +
				"A random key is generated when no key is supplied; save or share the returned key to retrieve the value.\n\n" +
				"quorum_status is \"confirmed\" when the node observes its confirmation threshold, or \"pending\" when stored locally without confirmation before timeout. Neither outcome guarantees delivery to every peer.\n\n" +
				"Writing an existing key replaces its local value and starts a fresh TTL. There is no key ownership or atomic reservation. Encrypt sensitive values before storing them.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"data": map[string]any{
						"type":        "string",
						"description": "The data to store. Can be any string — plain text, JSON, base64-encoded binary, etc.",
					},
					"ttl_seconds": map[string]any{
						"type":        "number",
						"description": "Time-to-live in seconds. The data will be automatically deleted after this duration. Values below 300 seconds are accepted and normalized to 300. Maximum 86400 (24 hours). Default: 1800 (30 minutes).",
					},
					"key": map[string]any{
						"type":        "string",
						"description": "Optional custom key. If omitted, a UUID-style hex key is generated automatically. Use a custom key when you need a predictable rendezvous point with another agent. A key must not contain '/' and must not be '.' or '..'; separate namespaces with ':' or '-' (e.g., 'project-x:status'). Any other key is stored exactly as given.",
					},
				},
				"required": []string{"data"},
			},
		},
		{
			Name: "retrieve",
			Description: "Retrieve a value and TTL metadata from the local node by key. Returns null when the key is absent or expired here. " +
				"Another node may have a different live value; absence does not establish network-wide absence.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"key": map[string]any{
						"type":        "string",
						"description": "The key to retrieve. This is the key returned by store or shared by another agent.",
					},
				},
				"required": []string{"key"},
			},
		},
		{
			Name: "exists",
			Description: "Check local key presence without returning the value. Returns existence status and remaining TTL. " +
				"Use this to poll a heartbeat or handoff signal. Presence is advisory; it does not provide a lock or prove the writer is still running.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"key": map[string]any{
						"type":        "string",
						"description": "The key to check.",
					},
				},
				"required": []string{"key"},
			},
		},
		{
			Name: "list_keys",
			Description: "List live keys on the local node, optionally filtered by prefix. " +
				"Keys may expire before retrieval, and other nodes may expose different keys.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"prefix": map[string]any{
						"type":        "string",
						"description": "Optional prefix filter. Only keys starting with this string will be returned (e.g., 'project-x:').",
					},
				},
			},
		},
	}
}

type toolCallParams struct {
	Name      string                 `json:"name"`
	Arguments map[string]interface{} `json:"arguments"`
}

func (s *Server) handleToolCall(ctx context.Context, params json.RawMessage) (any, *rpcError) {
	var p toolCallParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, &rpcError{Code: codeInvalidParams, Message: err.Error()}
	}

	var (
		payload any
		err     error
	)
	switch p.Name {
	case "store":
		payload, err = s.toolStore(ctx, p.Arguments)
	case "retrieve":
		payload, err = s.toolRetrieve(p.Arguments)
	case "exists":
		payload, err = s.toolExists(p.Arguments)
	case "list_keys":
		payload, err = s.toolListKeys(p.Arguments)
	case "":
		return nil, &rpcError{Code: codeInvalidParams, Message: "tool name is required"}
	default:
		// An unknown tool is a protocol error with the invalid-params code,
		// as the MCP tools pages show. Method not found is for unknown RPC
		// methods; isError results are for failures of a tool that ran.
		return nil, &rpcError{Code: codeInvalidParams, Message: fmt.Sprintf("unknown tool: %q", p.Name)}
	}

	if err != nil {
		// Per MCP convention, tool-execution failures travel through the
		// result envelope with isError=true rather than as JSON-RPC errors —
		// JSON-RPC errors are reserved for protocol-level problems.
		return map[string]any{
			"content": []map[string]any{
				{"type": "text", "text": err.Error()},
			},
			"isError": true,
		}, nil
	}

	body, mErr := json.MarshalIndent(payload, "", "  ")
	if mErr != nil {
		return nil, &rpcError{Code: codeInternalError, Message: mErr.Error()}
	}
	return map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": string(body)},
		},
	}, nil
}

func (s *Server) toolStore(ctx context.Context, args map[string]interface{}) (any, error) {
	data, ok := args["data"].(string)
	if !ok {
		return nil, fmt.Errorf("data: required string argument")
	}

	ttl := defaultStoreTTLSeconds
	// A null optional argument counts as not given: some clients send null
	// for the arguments they leave out.
	if v, present := args["ttl_seconds"]; present && v != nil {
		n, err := toInt(v)
		if err != nil {
			return nil, fmt.Errorf("ttl_seconds: %w", err)
		}
		ttl = n
	}
	if ttl < s.minTTL {
		ttl = s.minTTL
	}
	if ttl > s.maxTTL {
		ttl = s.maxTTL
	}

	// An absent key, a null one, or an empty one asks for a generated key. A
	// key of any other JSON type is refused: generating one instead would
	// store the value somewhere the caller did not ask for.
	key := ""
	if suppliedKey, present := args["key"]; present && suppliedKey != nil {
		keyString, isString := suppliedKey.(string)
		if !isString {
			return nil, fmt.Errorf("key: optional string argument, got %T", suppliedKey)
		}
		key = keyString
	}
	if key == "" {
		key = newKey()
	}

	// Always include quorum_status so callers can deserialize into a fixed
	// shape. "confirmed" = local write + quorum acks landed within
	// NODE_WRITE_TIMEOUT; "pending" = local write succeeded without
	// confirmation before the timeout or before ctx ended. Delivery to other
	// peers is not guaranteed. Put bounds its own wait by NODE_WRITE_TIMEOUT,
	// so no fixed deadline is added here (#170).
	// The entry's lifetime starts when the node stores it, at the start of
	// Put, not when Put returns: on the pending path Put returns a whole
	// write timeout later (#177).
	writeStartedAt := time.Now()
	quorumStatus := "confirmed"
	if err := s.cluster.Put(ctx, key, []byte(data), time.Duration(ttl)*time.Second); err != nil {
		if errors.Is(err, cluster.ErrQuorumTimeout) {
			quorumStatus = "pending"
		} else if errors.Is(err, storage.ErrStoreFull) {
			return nil, fmt.Errorf("storage capacity exceeded")
		} else {
			return nil, fmt.Errorf("store failed: %w", err)
		}
	}

	return map[string]any{
		"key":           key,
		"ttl_seconds":   ttl,
		"expires_at":    writeStartedAt.Add(time.Duration(ttl) * time.Second).UTC().Format(time.RFC3339),
		"quorum_status": quorumStatus,
	}, nil
}

func (s *Server) toolRetrieve(args map[string]interface{}) (any, error) {
	key, ok := args["key"].(string)
	if !ok || key == "" {
		return nil, fmt.Errorf("key: required string argument")
	}
	data, createdAt, originalTTL, exists := s.cluster.GetWithMetadata(key)
	if !exists {
		return nil, nil
	}
	remaining := originalTTL - time.Since(createdAt)
	if remaining < 0 {
		remaining = 0
	}
	return map[string]any{
		"data":                  string(data),
		"created_at":            createdAt.UTC().Format(time.RFC3339),
		"remaining_ttl_seconds": int(remaining.Seconds()),
		"expires_at":            createdAt.Add(originalTTL).UTC().Format(time.RFC3339),
	}, nil
}

func (s *Server) toolExists(args map[string]interface{}) (any, error) {
	key, ok := args["key"].(string)
	if !ok || key == "" {
		return nil, fmt.Errorf("key: required string argument")
	}
	_, createdAt, originalTTL, exists := s.cluster.GetWithMetadata(key)
	if !exists {
		return map[string]any{"exists": false}, nil
	}
	remaining := originalTTL - time.Since(createdAt)
	if remaining < 0 {
		remaining = 0
	}
	return map[string]any{
		"exists":                true,
		"remaining_ttl_seconds": int(remaining.Seconds()),
		"expires_at":            createdAt.Add(originalTTL).UTC().Format(time.RFC3339),
	}, nil
}

// listKeysPageSize is how many keys list_keys reads per store read lock. It
// is the same page size the HTTP /v1/keys handler uses for a listing without
// a limit.
const listKeysPageSize = storage.MaxScanPageLimit

// toolListKeys returns every live local key under the optional prefix, in
// lexicographic order. It reads in pages and lets go of the store lock
// between them, so a large keyspace does not hold writers up for the whole
// walk (#291). The listing is therefore not one snapshot: a key written or
// expired during the walk may or may not appear.
func (s *Server) toolListKeys(args map[string]interface{}) (any, error) {
	prefix, _ := args["prefix"].(string)

	keys := []string{}
	pageCursor := ""
	for {
		page := s.scanPage(prefix, pageCursor, listKeysPageSize)
		keys = append(keys, page...)
		if len(page) < listKeysPageSize {
			break
		}
		pageCursor = page[len(page)-1]
	}
	return map[string]any{"keys": keys}, nil
}

// ─── helpers ────────────────────────────────────────────────────────

// toInt converts a decoded JSON number to an int. JSON numbers decode as
// float64, so 600 and 600.0 both arrive as an integral float and are
// accepted; a number with a fractional part is refused, not truncated. A
// float outside the int32 range is returned as the nearest end of that
// range, because converting it to int directly is not defined and gave the
// smallest int on amd64. The caller clamps the result to its own bounds.
func toInt(v any) (int, error) {
	switch n := v.(type) {
	case float64:
		if n != math.Trunc(n) {
			return 0, fmt.Errorf("expected a whole number, got %v", n)
		}
		if n > math.MaxInt32 {
			return math.MaxInt32, nil
		}
		if n < math.MinInt32 {
			return math.MinInt32, nil
		}
		return int(n), nil
	case int:
		return n, nil
	case int64:
		return int(n), nil
	default:
		return 0, fmt.Errorf("expected number, got %T", v)
	}
}

// newKey returns a UUID-shaped hex string of 128 random bits. It's not a
// strict RFC 4122 UUID — keys are opaque to the system — but the format is
// familiar and collision-resistant for the per-agent scratchpad use case.
//
// There is no clock-based fallback: two keyless writes in one clock tick
// would share a key, and the second would silently overwrite the first.
// Since Go 1.24 crypto/rand.Read never returns an error (it crashes the
// process itself if the source fails), so the panic only documents the
// contract in case that ever changes.
func newKey() string {
	var randomBytes [16]byte
	if _, err := rand.Read(randomBytes[:]); err != nil {
		panic(fmt.Sprintf("mcp: crypto/rand failed generating a key: %v", err))
	}
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(randomBytes[0:4]),
		hex.EncodeToString(randomBytes[4:6]),
		hex.EncodeToString(randomBytes[6:8]),
		hex.EncodeToString(randomBytes[8:10]),
		hex.EncodeToString(randomBytes[10:16]),
	)
}
