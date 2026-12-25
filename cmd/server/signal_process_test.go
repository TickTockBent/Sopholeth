package main

import (
	"errors"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// buildNodeBinary builds the node binary for a process-level test, with the
// race detector when the tests run under it.
func buildNodeBinary(t *testing.T) string {
	t.Helper()
	binaryPath := filepath.Join(t.TempDir(), "server")
	buildArguments := []string{"build", "-o", binaryPath}
	if raceDetectorEnabled {
		buildArguments = append(buildArguments, "-race")
	}
	build := exec.Command("go", append(buildArguments, ".")...)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, output)
	}
	return binaryPath
}

// waitForLogLine waits until the node's output contains text.
func (process *nodeProcess) waitForLogLine(t *testing.T, text string, limit time.Duration) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !strings.Contains(process.output.String(), text) {
		if time.Now().After(deadline) {
			t.Fatalf("node never logged %q\nnode output:\n%s", text, process.output.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestSecondSignalEndsShutdownAtOnce runs the real node binary, holds its
// shutdown open with a PUT whose body never finishes, and sends a second
// SIGTERM. The process must exit at once with a non-zero status instead of
// waiting out the drain. A standalone node already did; an MCP node took
// the first signal and then ignored every later one until the 10-second
// drain ended (#177).
func TestSecondSignalEndsShutdownAtOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := buildNodeBinary(t)

	for _, mode := range []struct {
		name      string
		arguments []string
	}{
		{"standalone", nil},
		{"mcp", []string{"--mcp"}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			node := startNodeProcess(t, binaryPath, mode.arguments,
				"NODE_NETWORK=private",
				"NODE_ADDRESS=127.0.0.1",
				"NODE_HTTP_PORT=0",
			)
			boundAddress := node.waitForBoundAddress(t)
			waitForHealthy(t, fmt.Sprintf("http://127.0.0.1:%d/v1/health", boundAddress.Port), node.exited, node.output)

			unfinishedPut, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", boundAddress.Port))
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer unfinishedPut.Close()
			request := "PUT /v1/data/second-signal HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 10\r\nConnection: close\r\n\r\nhalf-"
			if _, err := unfinishedPut.Write([]byte(request)); err != nil {
				t.Fatalf("write request: %v", err)
			}
			time.Sleep(300 * time.Millisecond) // the handler is now reading the body

			if err := node.command.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("first SIGTERM: %v", err)
			}
			node.waitForLogLine(t, "Shutting down", 5*time.Second)
			select {
			case err := <-node.exited:
				t.Fatalf("node exited (%v) after one signal with a request in flight; the test needs the drain to be waiting\nnode output:\n%s", err, node.output.String())
			case <-time.After(700 * time.Millisecond):
			}

			secondSignalSentAt := time.Now()
			if err := node.command.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("second SIGTERM: %v", err)
			}
			select {
			case err := <-node.exited:
				var exitError *exec.ExitError
				if !errors.As(err, &exitError) || exitError.ExitCode() != forcedExitCode {
					t.Fatalf("node exited with %v after a second signal, want exit status %d\nnode output:\n%s", err, forcedExitCode, node.output.String())
				}
			case <-time.After(4 * time.Second):
				t.Fatalf("node still running %v after a second signal\nnode output:\n%s", time.Since(secondSignalSentAt), node.output.String())
			}
			logs := node.output.String()
			if !strings.Contains(logs, "Second signal received") {
				t.Errorf("no second-signal log line in node output:\n%s", logs)
			}
			if strings.Contains(logs, "Shutdown complete.") {
				t.Errorf("node logged \"Shutdown complete.\" although shutdown was cut short:\n%s", logs)
			}
		})
	}
}
