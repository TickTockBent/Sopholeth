package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

// TestHTTPListenerStartup runs the real node binary and checks what the
// startup order promises: the port a node advertises is the port its
// listener is bound to, also when NODE_HTTP_PORT is 0 (#158), and an
// embedded MCP node listens on loopback only while a standalone node still
// listens on every interface (#126). Under -race the node binary is built
// with the race detector too, so a data race on the startup path fails the
// subtest that started the node.
func TestHTTPListenerStartup(t *testing.T) {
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

	t.Run("private zero-port node advertises its bound port", func(t *testing.T) {
		seed := newRecordingSeed(t)
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_PEERS="+seed.hostPort(),
		)
		boundAddress := node.waitForBoundAddress(t)
		if !boundAddress.IP.IsUnspecified() {
			t.Fatalf("standalone node bound %s, want every interface\nnode output:\n%s", boundAddress, node.output.String())
		}
		waitForHealthy(t, fmt.Sprintf("http://127.0.0.1:%d/v1/health", boundAddress.Port), node.exited, node.output)

		bootstrapRequest := seed.waitForBootstrap(t, node)
		if bootstrapRequest.HTTPPort == 0 || bootstrapRequest.HTTPPort != boundAddress.Port {
			t.Fatalf("bootstrap request advertised http_port %d, listener is bound to %d\nnode output:\n%s",
				bootstrapRequest.HTTPPort, boundAddress.Port, node.output.String())
		}
		// A private transient attaches outbound; its hello comes from the
		// tree manager's copy of the local node.
		hello := seed.waitForHello(t, node)
		if hello.HTTPPort != boundAddress.Port {
			t.Fatalf("WebSocket hello advertised http_port %d, listener is bound to %d\nnode output:\n%s",
				hello.HTTPPort, boundAddress.Port, node.output.String())
		}
		if !strings.Contains(node.output.String(), fmt.Sprintf("HTTP: :%d ", boundAddress.Port)) {
			t.Fatalf("startup summary does not show the bound port %d\nnode output:\n%s", boundAddress.Port, node.output.String())
		}
		node.terminateAndExpectCleanExit(t)
	})

	// The signed-discovery path needs the public network. Public mode with
	// manual peers runs the same bootstrap exchange and is what can be
	// exercised locally.
	t.Run("public zero-port node with manual peers advertises its bound port", func(t *testing.T) {
		seed := newRecordingSeed(t)
		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=public",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_PEERS="+seed.hostPort(),
		)
		boundAddress := node.waitForBoundAddress(t)
		waitForHealthy(t, fmt.Sprintf("http://127.0.0.1:%d/v1/health", boundAddress.Port), node.exited, node.output)
		bootstrapRequest := seed.waitForBootstrap(t, node)
		if bootstrapRequest.HTTPPort == 0 || bootstrapRequest.HTTPPort != boundAddress.Port {
			t.Fatalf("bootstrap request advertised http_port %d, listener is bound to %d\nnode output:\n%s",
				bootstrapRequest.HTTPPort, boundAddress.Port, node.output.String())
		}
		node.terminateAndExpectCleanExit(t)
	})

	t.Run("MCP node binds loopback only and receives replicas on its bound port", func(t *testing.T) {
		// The peer is a real standalone node that accepts no WebSocket
		// children, so a replica can reach the MCP node only by HTTP
		// gossip to the address and port it advertised.
		peer := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ID=listener-test-peer",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT=0",
			"NODE_INBOUND=false",
		)
		peerAddress := peer.waitForBoundAddress(t)
		peerURL := fmt.Sprintf("http://127.0.0.1:%d", peerAddress.Port)
		waitForHealthy(t, peerURL+"/v1/health", peer.exited, peer.output)

		mcpNode := startNodeProcess(t, binaryPath, []string{"--mcp"},
			"NODE_ID=listener-test-mcp",
			"NODE_LOG_LEVEL=info",
			"NODE_PEERS=127.0.0.1:"+strconv.Itoa(peerAddress.Port),
		)
		mcpAddress := mcpNode.waitForBoundAddress(t)
		if !mcpAddress.IP.Equal(net.IPv4(127, 0, 0, 1)) {
			t.Fatalf("MCP node bound %s, want 127.0.0.1 only\nnode output:\n%s", mcpAddress, mcpNode.output.String())
		}
		mcpURL := fmt.Sprintf("http://127.0.0.1:%d", mcpAddress.Port)
		waitForHealthy(t, mcpURL+"/v1/health", mcpNode.exited, mcpNode.output)

		advertisedPort := waitForPeerHTTPPort(t, peerURL+"/v1/topology", "listener-test-mcp")
		if advertisedPort != mcpAddress.Port {
			t.Fatalf("peer table holds http_port %d for the MCP node, its listener is bound to %d\nMCP node output:\n%s",
				advertisedPort, mcpAddress.Port, mcpNode.output.String())
		}

		putRequest, err := http.NewRequest(http.MethodPut, peerURL+"/v1/data/listener-startup-replica", strings.NewReader("replicated"))
		if err != nil {
			t.Fatal(err)
		}
		putRequest.Header.Set("X-TTL", "600")
		putResponse, err := http.DefaultClient.Do(putRequest)
		if err != nil {
			t.Fatalf("PUT to the peer: %v", err)
		}
		putResponse.Body.Close()
		if putResponse.StatusCode != http.StatusCreated && putResponse.StatusCode != http.StatusAccepted {
			t.Fatalf("PUT to the peer: status %d", putResponse.StatusCode)
		}
		waitForReplica(t, mcpURL+"/v1/data/listener-startup-replica", "replicated", mcpNode, peer)

		if routableAddress, found := routableLocalIPv4(); found {
			peerProbe, err := net.DialTimeout("tcp", net.JoinHostPort(routableAddress, strconv.Itoa(peerAddress.Port)), 2*time.Second)
			if err != nil {
				t.Fatalf("standalone node not reachable on %s: %v", routableAddress, err)
			}
			peerProbe.Close()
			mcpProbe, err := net.DialTimeout("tcp", net.JoinHostPort(routableAddress, strconv.Itoa(mcpAddress.Port)), 2*time.Second)
			if err == nil {
				mcpProbe.Close()
				t.Fatalf("MCP node accepted a connection on %s:%d; it must listen on loopback only", routableAddress, mcpAddress.Port)
			}
		} else {
			t.Log("no routable IPv4 address on this host; skipped the off-loopback dial probes")
		}

		// MCP lifecycle: closing stdin shuts the node down.
		if err := mcpNode.stdin.Close(); err != nil {
			t.Fatalf("close MCP stdin: %v", err)
		}
		mcpNode.expectCleanExit(t)
		peer.terminateAndExpectCleanExit(t)
	})

	t.Run("port in use stops the node before it bootstraps", func(t *testing.T) {
		seed := newRecordingSeed(t)
		occupying, err := net.Listen("tcp", ":0")
		if err != nil {
			t.Fatalf("occupy a port: %v", err)
		}
		defer occupying.Close()
		occupiedPort := occupying.Addr().(*net.TCPAddr).Port

		node := startNodeProcess(t, binaryPath, nil,
			"NODE_NETWORK=private",
			"NODE_ADDRESS=127.0.0.1",
			"NODE_HTTP_PORT="+strconv.Itoa(occupiedPort),
			"NODE_PEERS="+seed.hostPort(),
		)
		select {
		case err := <-node.exited:
			if err == nil {
				t.Fatalf("node exited 0 although its port was in use\nnode output:\n%s", node.output.String())
			}
		case <-time.After(15 * time.Second):
			t.Fatalf("node did not exit although its port was in use\nnode output:\n%s", node.output.String())
		}
		if !strings.Contains(node.output.String(), "HTTP listen failed") {
			t.Fatalf("no \"HTTP listen failed\" in node output:\n%s", node.output.String())
		}
		if requests := seed.bootstrapCount(); requests != 0 {
			t.Fatalf("node sent %d bootstrap requests before failing to bind\nnode output:\n%s", requests, node.output.String())
		}
	})
}

// nodeProcess is one running node binary.
type nodeProcess struct {
	command *exec.Cmd
	stdin   io.WriteCloser
	output  *lockedBuffer
	exited  chan error
}

// startNodeProcess starts the node with only the given NODE_* settings; any
// inherited from the test's own environment are dropped. Logs (stderr) are
// collected in output. stdin stays open until the test closes it, which is
// what keeps an MCP node running.
func startNodeProcess(t *testing.T, binaryPath string, arguments []string, settings ...string) *nodeProcess {
	t.Helper()
	return startNodeProcessWithStdout(t, binaryPath, arguments, io.Discard, settings...)
}

// startNodeProcessWithStdout is startNodeProcess with the node's stdout sent
// to standardOutput: an MCP node answers there.
func startNodeProcessWithStdout(t *testing.T, binaryPath string, arguments []string, standardOutput io.Writer, settings ...string) *nodeProcess {
	t.Helper()
	command := exec.Command(binaryPath, arguments...)
	for _, variable := range os.Environ() {
		if !strings.HasPrefix(variable, "NODE_") {
			command.Env = append(command.Env, variable)
		}
	}
	command.Env = append(command.Env, "NODE_LOG_LEVEL=info", "NODE_MAX_STORAGE_MB=16")
	command.Env = append(command.Env, settings...)
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	process := &nodeProcess{command: command, stdin: stdin, output: &lockedBuffer{}, exited: make(chan error, 1)}
	command.Stdout = standardOutput
	command.Stderr = process.output
	if err := command.Start(); err != nil {
		t.Fatalf("start node: %v", err)
	}
	go func() { process.exited <- command.Wait() }()
	t.Cleanup(func() {
		if command.ProcessState == nil {
			_ = command.Process.Kill()
			<-process.exited
		}
		if strings.Contains(process.output.String(), "DATA RACE") {
			t.Errorf("race detector report in node output:\n%s", process.output.String())
		}
	})
	return process
}

var boundAddressLine = regexp.MustCompile(`HTTP listener bound to (\S+)`)

// waitForBoundAddress reads the listener's address from the startup log.
func (process *nodeProcess) waitForBoundAddress(t *testing.T) *net.TCPAddr {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if match := boundAddressLine.FindStringSubmatch(process.output.String()); match != nil {
			address, err := net.ResolveTCPAddr("tcp", match[1])
			if err != nil {
				t.Fatalf("parse bound address %q: %v", match[1], err)
			}
			return address
		}
		select {
		case err := <-process.exited:
			t.Fatalf("node exited during startup: %v\nnode output:\n%s", err, process.output.String())
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatalf("node never logged its bound address\nnode output:\n%s", process.output.String())
	return nil
}

func (process *nodeProcess) terminateAndExpectCleanExit(t *testing.T) {
	t.Helper()
	if err := process.command.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	process.expectCleanExit(t)
}

func (process *nodeProcess) expectCleanExit(t *testing.T) {
	t.Helper()
	select {
	case err := <-process.exited:
		if err != nil {
			t.Fatalf("node exited with %v, want 0\nnode output:\n%s", err, process.output.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("node did not exit within 20s\nnode output:\n%s", process.output.String())
	}
	if !strings.Contains(process.output.String(), "Shutdown complete.") {
		t.Fatalf("no \"Shutdown complete.\" in node output:\n%s", process.output.String())
	}
}

// recordingSeed stands in for a bootstrap seed: it records the bootstrap
// requests and WebSocket hellos a node sends it, and answers bootstrap with
// itself as a substrate so a transient tries to attach.
type recordingSeed struct {
	server *httptest.Server

	mu                sync.Mutex
	bootstrapRequests []gossip.BootstrapRequest
	hellos            []ws.HelloPayload
}

func newRecordingSeed(t *testing.T) *recordingSeed {
	t.Helper()
	seed := &recordingSeed{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/bootstrap", func(w http.ResponseWriter, r *http.Request) {
		var request gossip.BootstrapRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		seed.mu.Lock()
		seed.bootstrapRequests = append(seed.bootstrapRequests, request)
		seed.mu.Unlock()
		_, seedPortText, _ := net.SplitHostPort(seed.hostPort())
		seedPort, _ := strconv.Atoi(seedPortText)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(gossip.BootstrapResponse{
			Success: true,
			Peers: []*gossip.Node{{
				ID: "recording-seed", Address: "127.0.0.1", HTTPPort: seedPort,
				Enclave: "default", Inbound: "true",
			}},
		})
	})
	upgrader := websocket.Upgrader{}
	mux.HandleFunc("/v1/ws", func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		_ = connection.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, data, err := connection.ReadMessage()
		if err != nil {
			return
		}
		var envelope ws.AttachmentMessage
		var hello ws.HelloPayload
		if json.Unmarshal(data, &envelope) != nil || envelope.Type != ws.AttachmentTypeHello ||
			json.Unmarshal(envelope.Payload, &hello) != nil {
			return
		}
		seed.mu.Lock()
		seed.hellos = append(seed.hellos, hello)
		seed.mu.Unlock()
	})
	seed.server = httptest.NewUnstartedServer(mux)
	seed.server.Start()
	t.Cleanup(seed.server.Close)
	return seed
}

func (seed *recordingSeed) hostPort() string {
	return seed.server.Listener.Addr().String()
}

func (seed *recordingSeed) bootstrapCount() int {
	seed.mu.Lock()
	defer seed.mu.Unlock()
	return len(seed.bootstrapRequests)
}

func (seed *recordingSeed) waitForBootstrap(t *testing.T, node *nodeProcess) gossip.BootstrapRequest {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		seed.mu.Lock()
		if len(seed.bootstrapRequests) > 0 {
			request := seed.bootstrapRequests[0]
			seed.mu.Unlock()
			return request
		}
		seed.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("seed received no bootstrap request\nnode output:\n%s", node.output.String())
	return gossip.BootstrapRequest{}
}

func (seed *recordingSeed) waitForHello(t *testing.T, node *nodeProcess) ws.HelloPayload {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		seed.mu.Lock()
		if len(seed.hellos) > 0 {
			hello := seed.hellos[0]
			seed.mu.Unlock()
			return hello
		}
		seed.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("seed received no WebSocket hello\nnode output:\n%s", node.output.String())
	return ws.HelloPayload{}
}

// waitForPeerHTTPPort polls a node's topology until it lists peerID and
// returns the HTTP port recorded for it.
func waitForPeerHTTPPort(t *testing.T, topologyURL, peerID string) int {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		response, err := http.Get(topologyURL)
		if err == nil {
			var topology struct {
				Peers []struct {
					ID       string `json:"id"`
					HTTPPort int    `json:"http_port"`
				} `json:"peers"`
			}
			decodeErr := json.NewDecoder(response.Body).Decode(&topology)
			response.Body.Close()
			if decodeErr == nil {
				for _, peer := range topology.Peers {
					if peer.ID == peerID {
						return peer.HTTPPort
					}
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s never listed peer %s", topologyURL, peerID)
	return 0
}

func waitForReplica(t *testing.T, dataURL, wantValue string, receiver, sender *nodeProcess) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		response, err := http.Get(dataURL)
		if err == nil {
			body, _ := io.ReadAll(response.Body)
			response.Body.Close()
			if response.StatusCode == http.StatusOK && string(body) == wantValue {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("replica never arrived at %s\nreceiver output:\n%s\nsender output:\n%s",
		dataURL, receiver.output.String(), sender.output.String())
}

// routableLocalIPv4 returns one of this host's own non-loopback IPv4
// addresses, for dialing a listener from off the loopback interface.
func routableLocalIPv4() (string, bool) {
	interfaceAddresses, err := net.InterfaceAddrs()
	if err != nil {
		return "", false
	}
	for _, interfaceAddress := range interfaceAddresses {
		network, ok := interfaceAddress.(*net.IPNet)
		if !ok {
			continue
		}
		if ipv4 := network.IP.To4(); ipv4 != nil && ipv4.IsGlobalUnicast() {
			return ipv4.String(), true
		}
	}
	return "", false
}
