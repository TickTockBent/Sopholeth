package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"sopholeth/internal/cluster"
)

// Tests for CLO-849: Run works on at most maxInFlightRequests lines at once
// and stops reading at that cap. They run in a synctest bubble, where
// synctest.Wait returns once every goroutine of the server is blocked, so
// "nothing more will start" is observed and not waited out with a sleep.

// lockedOutput collects what the server writes. Unlike a pipe it never
// blocks the writer, so a test can read the lines after Run returns.
type lockedOutput struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (output *lockedOutput) Write(data []byte) (int, error) {
	output.mutex.Lock()
	defer output.mutex.Unlock()
	return output.buffer.Write(data)
}

func (output *lockedOutput) lines() []string {
	output.mutex.Lock()
	defer output.mutex.Unlock()
	written := strings.TrimSuffix(output.buffer.String(), "\n")
	if written == "" {
		return nil
	}
	return strings.Split(written, "\n")
}

// heldScans replaces a server's scanPage so that every list_keys call blocks
// until the test closes release, and counts the calls in progress.
type heldScans struct {
	inProgress    atomic.Int64
	maxInProgress atomic.Int64
	started       atomic.Int64
	release       chan struct{}
}

func holdListKeysCalls(server *Server) *heldScans {
	held := &heldScans{release: make(chan struct{})}
	server.scanPage = func(prefix, cursor string, limit int) []string {
		held.started.Add(1)
		nowInProgress := held.inProgress.Add(1)
		for {
			previousMax := held.maxInProgress.Load()
			if nowInProgress <= previousMax || held.maxInProgress.CompareAndSwap(previousMax, nowInProgress) {
				break
			}
		}
		<-held.release
		held.inProgress.Add(-1)
		return nil
	}
	return held
}

// newIdleClusterNode returns a node that is never started. It is built
// outside the synctest bubble; the held list_keys calls never reach it.
func newIdleClusterNode(t *testing.T) *cluster.ClusterNode {
	t.Helper()
	clusterNode := cluster.NewClusterNode("mcp-cap-test", "localhost", 0, 0, 1, 0, 5*time.Second, "", "default")
	t.Cleanup(func() { _ = clusterNode.Stop() })
	return clusterNode
}

func listKeysRequest(requestID int) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"list_keys","arguments":{}}}`, requestID)
}

// assertOneResultPerRequest checks that the responses answer request ids
// 1..requestCount exactly once each, every one with a result.
func assertOneResultPerRequest(t *testing.T, responses []map[string]any, requestCount int) {
	t.Helper()
	if len(responses) != requestCount {
		t.Errorf("got %d responses, want %d", len(responses), requestCount)
	}
	responsesPerID := map[int]int{}
	for _, response := range responses {
		requestID, isNumber := response["id"].(float64)
		if !isNumber {
			t.Errorf("response without a numeric id: %+v", response)
			continue
		}
		if _, hasResult := response["result"].(map[string]any); !hasResult {
			t.Errorf("response %v has no result: %+v", requestID, response)
		}
		responsesPerID[int(requestID)]++
	}
	for requestID := 1; requestID <= requestCount; requestID++ {
		if responsesPerID[requestID] != 1 {
			t.Errorf("request %d got %d responses, want 1", requestID, responsesPerID[requestID])
		}
	}
}

func decodeLines(t *testing.T, outputLines []string) []map[string]any {
	t.Helper()
	responses := make([]map[string]any, 0, len(outputLines))
	for _, outputLine := range outputLines {
		var response map[string]any
		if err := json.Unmarshal([]byte(outputLine), &response); err != nil {
			t.Fatalf("output line is not one JSON object: %q: %v", outputLine, err)
		}
		responses = append(responses, response)
	}
	return responses
}

// A flood of slow calls reaches the cap and stops there. The input is closed
// behind the flood, so the same run shows that a closed stdin does not cut
// short the lines waiting for a slot: Run returns only after all of them are
// answered.
func TestInFlightRequestsStopAtTheCap(t *testing.T) {
	const requestCount = 3 * maxInFlightRequests
	clusterNode := newIdleClusterNode(t)

	synctest.Test(t, func(t *testing.T) {
		inputReader, inputWriter := io.Pipe()
		output := &lockedOutput{}
		server := NewServer(clusterNode, inputReader, output, 300, 86400)
		held := holdListKeysCalls(server)

		runResult := make(chan error, 1)
		go func() { runResult <- server.Run(context.Background()) }()
		go func() {
			for requestID := 1; requestID <= requestCount; requestID++ {
				if _, err := io.WriteString(inputWriter, listKeysRequest(requestID)+"\n"); err != nil {
					t.Errorf("write request %d: %v", requestID, err)
				}
			}
			_ = inputWriter.Close()
		}()

		synctest.Wait()
		if inProgress := held.inProgress.Load(); inProgress != maxInFlightRequests {
			t.Errorf("%d calls in progress with %d requests offered, want exactly the cap %d",
				inProgress, requestCount, maxInFlightRequests)
		}
		if answered := len(output.lines()); answered != 0 {
			t.Errorf("%d responses written before any call was released", answered)
		}
		select {
		case err := <-runResult:
			t.Fatalf("Run returned %v while calls were still held", err)
		default:
		}

		close(held.release)
		if err := <-runResult; err != nil {
			t.Errorf("Run = %v, want nil after stdin closed", err)
		}
		if maxInProgress := held.maxInProgress.Load(); maxInProgress != maxInFlightRequests {
			t.Errorf("most calls in progress at once = %d, want exactly the cap %d", maxInProgress, maxInFlightRequests)
		}
		if started := held.started.Load(); started != requestCount {
			t.Errorf("%d calls ran, want %d", started, requestCount)
		}
		assertOneResultPerRequest(t, decodeLines(t, output.lines()), requestCount)
	})
}

// Cancelling the context ends a wait for a slot at once. Run still waits for
// the calls in flight, answers them, and leaves the lines it had not started
// unanswered.
func TestCancelEndsTheWaitForASlot(t *testing.T) {
	const requestCount = 3 * maxInFlightRequests
	clusterNode := newIdleClusterNode(t)

	synctest.Test(t, func(t *testing.T) {
		inputReader, inputWriter := io.Pipe()
		output := &lockedOutput{}
		server := NewServer(clusterNode, inputReader, output, 300, 86400)
		held := holdListKeysCalls(server)

		runContext, cancelRun := context.WithCancel(context.Background())
		defer cancelRun()
		runResult := make(chan error, 1)
		go func() { runResult <- server.Run(runContext) }()
		go func() {
			for requestID := 1; requestID <= requestCount; requestID++ {
				if _, err := io.WriteString(inputWriter, listKeysRequest(requestID)+"\n"); err != nil {
					return // the test closed the pipe on a writer the cap held back
				}
			}
		}()

		synctest.Wait()
		cancelRun()
		synctest.Wait()
		select {
		case err := <-runResult:
			t.Fatalf("Run returned %v before the calls in flight finished", err)
		default:
		}

		close(held.release)
		if err := <-runResult; !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
		_ = inputReader.Close()

		if started := held.started.Load(); started != maxInFlightRequests {
			t.Errorf("%d calls ran, want only the %d in flight at cancellation", started, maxInFlightRequests)
		}
		if answered := len(output.lines()); answered != maxInFlightRequests {
			t.Errorf("%d responses, want %d", answered, maxInFlightRequests)
		}
	})
}

// A batch is one line and holds one slot. Its elements run one at a time, so
// a batch with more elements than the cap neither exceeds the cap nor waits
// on slots it holds itself.
func TestBatchLargerThanTheCapRunsOneElementAtATime(t *testing.T) {
	const elementCount = 3 * maxInFlightRequests
	clusterNode := newIdleClusterNode(t)

	synctest.Test(t, func(t *testing.T) {
		batchElements := make([]string, elementCount)
		for elementIndex := range batchElements {
			batchElements[elementIndex] = listKeysRequest(elementIndex + 1)
		}
		output := &lockedOutput{}
		server := NewServer(clusterNode, strings.NewReader("["+strings.Join(batchElements, ",")+"]\n"), output, 300, 86400)
		held := holdListKeysCalls(server)

		runResult := make(chan error, 1)
		go func() { runResult <- server.Run(context.Background()) }()

		synctest.Wait()
		if inProgress := held.inProgress.Load(); inProgress != 1 {
			t.Errorf("%d batch elements in progress, want 1", inProgress)
		}

		close(held.release)
		if err := <-runResult; err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
		if maxInProgress := held.maxInProgress.Load(); maxInProgress != 1 {
			t.Errorf("most batch elements in progress at once = %d, want 1", maxInProgress)
		}
		outputLines := output.lines()
		if len(outputLines) != 1 {
			t.Fatalf("got %d output lines, want one batch reply", len(outputLines))
		}
		var batchResponses []map[string]any
		if err := json.Unmarshal([]byte(outputLines[0]), &batchResponses); err != nil {
			t.Fatalf("batch reply is not an array: %v", err)
		}
		assertOneResultPerRequest(t, batchResponses, elementCount)
	})
}
