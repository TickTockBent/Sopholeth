package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

var operatorBoundAddressLine = regexp.MustCompile(`Operator listener bound to (\S+)`)

// waitForOperatorAddress reads the operator listener's address from the
// startup log, which is the only place it appears when the port is 0.
func (process *nodeProcess) waitForOperatorAddress(t *testing.T) *net.TCPAddr {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if match := operatorBoundAddressLine.FindStringSubmatch(process.output.String()); match != nil {
			address, err := net.ResolveTCPAddr("tcp", match[1])
			if err != nil {
				t.Fatalf("parse operator address %q: %v", match[1], err)
			}
			return address
		}
		select {
		case err := <-process.exited:
			t.Fatalf("node exited during startup: %v\nnode output:\n%s", err, process.output.String())
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatalf("node never logged its operator listener address\nnode output:\n%s", process.output.String())
	return nil
}

// getStatusAndBody performs one GET with a short timeout, so a listener
// that is bound but not served fails the test instead of hanging it.
func getStatusAndBody(t *testing.T, requestURL string, node *nodeProcess) (int, string) {
	t.Helper()
	requestClient := &http.Client{Timeout: 5 * time.Second}
	defer requestClient.CloseIdleConnections()
	response, err := requestClient.Get(requestURL)
	if err != nil {
		t.Fatalf("GET %s: %v\nnode output:\n%s", requestURL, err, node.output.String())
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("GET %s: read body: %v\nnode output:\n%s", requestURL, err, node.output.String())
	}
	return response.StatusCode, string(body)
}

// expectStartupFailure waits for the node to exit non-zero with wantInOutput
// in its log, and checks it never sent the seed a bootstrap request.
func expectStartupFailure(t *testing.T, node *nodeProcess, seed *recordingSeed, wantInOutput string) {
	t.Helper()
	select {
	case err := <-node.exited:
		if err == nil {
			t.Fatalf("node exited 0, want a startup failure\nnode output:\n%s", node.output.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("node did not exit\nnode output:\n%s", node.output.String())
	}
	if !strings.Contains(node.output.String(), "Operator listen failed") || !strings.Contains(node.output.String(), wantInOutput) {
		t.Fatalf("node output lacks \"Operator listen failed\" or %q:\n%s", wantInOutput, node.output.String())
	}
	if requests := seed.bootstrapCount(); requests != 0 {
		t.Fatalf("node sent %d bootstrap requests before failing to bind its operator listener\nnode output:\n%s", requests, node.output.String())
	}
}

// TestOperatorListenerProcess runs the real node binary and checks the
// exposure NODE_OPERATOR_ADDR promises (#222): with it set, metrics and
// status are served on the operator port and answer 404 on the main port;
// with it unset, nothing moves; a bad or occupied operator address stops
// the node before it contacts a peer; and SIGTERM still ends in a clean
// exit. Under -race the node binary is built with the race detector too.
func TestOperatorListenerProcess(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}

	binaryPath := filepath.Join(t.TempDir(), "server")
	buildArguments := []string{"build", "-o", binaryPath}
	if raceDetectorEnabled {
		buildArguments = append(buildArguments, "-race")
	}
	build := exec.Command("go", append(buildArguments, ".")...)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, output)
	}

	t.Run("operator listener on serves metrics and status there only", func(t *testing.T) {
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_OPERATOR_ADDR=127.0.0.1:0",
		)
		mainAddress := node.waitForBoundAddress(t)
		mainURL := fmt.Sprintf("http://127.0.0.1:%d", mainAddress.Port)
		waitForHealthy(t, mainURL+"/v1/health", node.exited, node.output)
		operatorAddress := node.waitForOperatorAddress(t)
		if !operatorAddress.IP.Equal(net.IPv4(127, 0, 0, 1)) || operatorAddress.Port == 0 || operatorAddress.Port == mainAddress.Port {
			t.Fatalf("operator listener bound %s (main listener %s), want 127.0.0.1 on a port of its own\nnode output:\n%s",
				operatorAddress, mainAddress, node.output.String())
		}
		operatorURL := "http://" + operatorAddress.String()

		metricsStatus, metricsBody := getStatusAndBody(t, operatorURL+"/v1/metrics", node)
		if metricsStatus != http.StatusOK || !strings.Contains(metricsBody, "go_goroutines") || !strings.Contains(metricsBody, "gossip_peers_active") {
			t.Fatalf("operator /v1/metrics: status %d, want 200 with the Prometheus registry; body:\n%.400s", metricsStatus, metricsBody)
		}
		statusStatus, statusBody := getStatusAndBody(t, operatorURL+"/v1/status", node)
		if statusStatus != http.StatusOK || !strings.Contains(statusBody, `"goroutines"`) {
			t.Fatalf("operator /v1/status: status %d, body %s", statusStatus, statusBody)
		}
		if healthStatus, healthBody := getStatusAndBody(t, operatorURL+"/v1/health", node); healthStatus != http.StatusOK {
			t.Fatalf("operator /v1/health: status %d, body %s", healthStatus, healthBody)
		}

		_, unknownPathBody := getStatusAndBody(t, mainURL+"/v1/no-such-route", node)
		for _, path := range []string{"/v1/metrics", "/v1/status"} {
			mainStatus, mainBody := getStatusAndBody(t, mainURL+path, node)
			if mainStatus != http.StatusNotFound || mainBody != unknownPathBody {
				t.Fatalf("main listener %s: status %d body %q, want 404 with an unknown path's body %q\nnode output:\n%s",
					path, mainStatus, mainBody, unknownPathBody, node.output.String())
			}
		}
		for _, path := range []string{"/v1/topology", "/v1/keys"} {
			if mainStatus, _ := getStatusAndBody(t, mainURL+path, node); mainStatus != http.StatusOK {
				t.Fatalf("main listener %s: status %d, want 200", path, mainStatus)
			}
			if operatorStatus, _ := getStatusAndBody(t, operatorURL+path, node); operatorStatus != http.StatusNotFound {
				t.Fatalf("operator listener %s: status %d, want 404", path, operatorStatus)
			}
		}
		if dataStatus, _ := getStatusAndBody(t, operatorURL+"/v1/data/operator-listener-probe", node); dataStatus != http.StatusNotFound {
			t.Fatalf("operator listener /v1/data/...: status %d, want 404", dataStatus)
		}

		node.terminateAndExpectCleanExit(t)
		if connection, err := net.DialTimeout("tcp", operatorAddress.String(), time.Second); err == nil {
			connection.Close()
			t.Fatalf("operator listener %s still accepts connections after the node exited", operatorAddress)
		}
	})

	t.Run("operator listener off keeps metrics and status on the main listener", func(t *testing.T) {
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
		)
		mainAddress := node.waitForBoundAddress(t)
		mainURL := fmt.Sprintf("http://127.0.0.1:%d", mainAddress.Port)
		waitForHealthy(t, mainURL+"/v1/health", node.exited, node.output)
		if metricsStatus, metricsBody := getStatusAndBody(t, mainURL+"/v1/metrics", node); metricsStatus != http.StatusOK || !strings.Contains(metricsBody, "go_goroutines") {
			t.Fatalf("main /v1/metrics with the operator listener off: status %d, body:\n%.400s", metricsStatus, metricsBody)
		}
		if statusStatus, statusBody := getStatusAndBody(t, mainURL+"/v1/status", node); statusStatus != http.StatusOK {
			t.Fatalf("main /v1/status with the operator listener off: status %d, body %s", statusStatus, statusBody)
		}
		logs := node.output.String()
		if !strings.Contains(logs, "Operator listener: off (NODE_OPERATOR_ADDR unset); /v1/metrics and /v1/status are served on the main listener") {
			t.Fatalf("startup log does not say where metrics and status are served:\n%s", logs)
		}
		if operatorBoundAddressLine.MatchString(logs) {
			t.Fatalf("startup log reports an operator listener although the setting is unset:\n%s", logs)
		}
		node.terminateAndExpectCleanExit(t)
	})

	t.Run("malformed operator address stops the node before it bootstraps", func(t *testing.T) {
		seed := newRecordingSeed(t)
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_PEERS="+seed.hostPort(),
			"NODE_OPERATOR_ADDR=127.0.0.1",
		)
		expectStartupFailure(t, node, seed, "not a host:port address")
	})

	t.Run("operator address in use stops the node before it bootstraps", func(t *testing.T) {
		seed := newRecordingSeed(t)
		occupying, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("occupy a port: %v", err)
		}
		defer occupying.Close()
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_PEERS="+seed.hostPort(),
			"NODE_OPERATOR_ADDR="+occupying.Addr().String(),
		)
		expectStartupFailure(t, node, seed, "address already in use")
	})

	t.Run("operator address on the main port stops the node before it bootstraps", func(t *testing.T) {
		seed := newRecordingSeed(t)
		mainPort := freeTCPPort(t)
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			fmt.Sprintf("NODE_HTTP_PORT=%d", mainPort),
			"NODE_PEERS="+seed.hostPort(),
			fmt.Sprintf("NODE_OPERATOR_ADDR=127.0.0.1:%d", mainPort),
		)
		expectStartupFailure(t, node, seed, "main HTTP port")
	})
}
