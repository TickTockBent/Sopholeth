package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/node"
	"sopholeth/internal/transport/ws"
	"sopholeth/internal/tree"
)

// This file is the in-process harness of the transient participation matrix
// (#147): real cluster nodes and tree managers wired the way main wires
// them, substrates meshed over real HTTP gossip on loopback listeners, and a
// TCP proxy that can reset or freeze a transient's connection to its parent.
// The tests are in ws_transient_matrix_test.go.

// matrixWait is the outer limit of every wait in the matrix. It is far above
// anything a healthy run needs, so a loaded machine does not fail a test.
const matrixWait = 30 * time.Second

// matrixWriteTimeout is how long a matrix node's PUT waits for quorum
// before it answers 202. The tests accept 201 and 202 alike; the timeout
// only decides how long a write takes when a peer has just gone away.
const matrixWriteTimeout = 2 * time.Second

// matrixHeartbeatInterval is the injected ping interval of the tests that
// depend on the heartbeat. A silent peer is dropped after
// matrixSilentPeerBound. A healthy peer survives as long as its pongs are
// handled within MaxMissedPongs intervals (1.5s), which leaves room for a
// loaded machine.
const (
	matrixHeartbeatInterval = 500 * time.Millisecond
	matrixSilentPeerBound   = (ws.MaxMissedPongs + 1) * matrixHeartbeatInterval
)

// waitUntil polls condition until it holds or matrixWait passes.
func waitUntil(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(matrixWait)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", matrixWait, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// expectNoAttachmentGoroutinesAtEnd is the matrix's leak check. Call it
// first: it waits for goroutines of earlier tests to finish, and registers
// the check that runs after every node this test starts has been stopped.
func expectNoAttachmentGoroutinesAtEnd(t *testing.T) {
	t.Helper()
	waitNoAttachmentGoroutines(t, "before the test")
	t.Cleanup(func() {
		deadline := time.Now().Add(10 * time.Second)
		for {
			remaining := attachmentGoroutines()
			if len(remaining) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("after every node stopped: %d WebSocket/tree goroutines still running:\n%s",
					len(remaining), strings.Join(remaining, "\n\n"))
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

// parentFrameLog records the gossip messages a node received from its
// parent, down its WebSocket attachment, in arrival order. A message is
// recorded once the node's cluster handler has returned for it, so a frame
// that is in the log has been stored or dropped already. Messages that
// arrived by HTTP gossip are not in it.
type parentFrameLog struct {
	mu       sync.Mutex
	messages []gossip.Message
}

// dispatchTo returns the parent dispatch main installs (the cluster node's
// handler), with the record added.
func (log *parentFrameLog) dispatchTo(clusterNode *cluster.ClusterNode) func(*gossip.Message) {
	return func(message *gossip.Message) {
		_ = clusterNode.HandleGossipMessage(message)
		log.mu.Lock()
		log.messages = append(log.messages, *message)
		log.mu.Unlock()
	}
}

// putsFor returns the PUT messages received from the parent for key, in
// arrival order, repeats included.
func (log *parentFrameLog) putsFor(key string) []gossip.Message {
	log.mu.Lock()
	defer log.mu.Unlock()
	var matching []gossip.Message
	for _, message := range log.messages {
		if message.Type == gossip.MessageTypePut && message.Key == key {
			matching = append(matching, message)
		}
	}
	return matching
}

// putCount is the number of PUT messages received from the parent, for any
// key.
func (log *parentFrameLog) putCount() int {
	log.mu.Lock()
	defer log.mu.Unlock()
	count := 0
	for _, message := range log.messages {
		if message.Type == gossip.MessageTypePut {
			count++
		}
	}
	return count
}

// waitForPutsFromParent waits until the log holds count PUT messages for
// key and returns them.
func waitForPutsFromParent(t *testing.T, receiverID string, log *parentFrameLog, key string, count int) []gossip.Message {
	t.Helper()
	var received []gossip.Message
	waitUntil(t, fmt.Sprintf("%s to have handled %d PUT frame(s) for %s from its parent", receiverID, count, key), func() bool {
		received = log.putsFor(key)
		return len(received) >= count
	})
	if len(received) != count {
		t.Fatalf("%s handled %d PUT frames for %s from its parent, want %d", receiverID, len(received), key, count)
	}
	return received
}

// matrixNode is one node with an HTTP listener: a substrate, or a node that
// accepts no children.
type matrixNode struct {
	// stop shuts the node down in main's order. The test's cleanup calls
	// it; a test may call it earlier.
	stop        func()
	nodeID      string
	clusterNode *cluster.ClusterNode
	treeManager *tree.Manager
	httpPort    int
	baseURL     string
	// fromParent records what the node received down its attachment, if it
	// attaches to a substrate.
	fromParent *parentFrameLog
}

func (target *matrixNode) seedAddress() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(target.httpPort))
}

func newMatrixSecurityMiddleware() *node.SecurityMiddleware {
	return node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit:      node.RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 2000, GlobalRate: 100000, GlobalBurst: 200000},
		PeerRate:       100000,
		PeerBurst:      200000,
		MaxRequestSize: ws.MaxFrameBytes,
	})
}

// startMatrixNode starts a node the way main does: it binds the listener,
// builds the cluster node on the bound port, bootstraps from bootstrapSeeds,
// wires the tree manager as the cluster node's child broadcaster, and serves
// the node's own HTTP server (newHTTPServer, so /v1/ws is the real handler).
// treeOptions.Inbound decides whether it is a substrate. The node is stopped
// in main's shutdown order when the test ends. Its enclave is "default".
func startMatrixNode(t *testing.T, nodeID string, bootstrapSeeds []string, treeOptions tree.Options) *matrixNode {
	t.Helper()
	return startMatrixNodeInEnclave(t, nodeID, "default", bootstrapSeeds, treeOptions)
}

// startMatrixNodeInEnclave is startMatrixNode for a node of the given
// enclave.
func startMatrixNodeInEnclave(t *testing.T, nodeID, enclave string, bootstrapSeeds []string, treeOptions tree.Options) *matrixNode {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("%s: listen: %v", nodeID, err)
	}
	httpPort := listener.Addr().(*net.TCPAddr).Port

	clusterNode := cluster.NewClusterNode(nodeID, "127.0.0.1", 0, httpPort, 3, 0, matrixWriteTimeout, "", enclave)
	clusterNode.SetInbound(treeOptions.Inbound == tree.InboundTrue)
	clusterContext, cancelCluster := context.WithCancel(context.Background())
	if err := clusterNode.Start(clusterContext, bootstrapSeeds); err != nil {
		cancelCluster()
		listener.Close()
		t.Fatalf("%s: cluster start: %v", nodeID, err)
	}
	treeManager := tree.NewManager(
		&gossip.Node{
			ID: gossip.NodeID(nodeID), Address: "127.0.0.1", HTTPPort: httpPort,
			Enclave: enclave, Inbound: string(treeOptions.Inbound),
		},
		clusterPeerer{cn: clusterNode},
		treeOptions,
	)
	clusterNode.SetChildBroadcaster(treeManager)
	fromParent := &parentFrameLog{}
	treeManager.SetParentDispatch(fromParent.dispatchTo(clusterNode))

	securityMiddleware := newMatrixSecurityMiddleware()
	server := &HTTPServer{
		clusterNode: clusterNode,
		treeManager: treeManager,
		nodeID:      nodeID,
		network:     "private",
		minTTL:      300,
		maxTTL:      86400,
		startTime:   time.Now(),
		streamDone:  make(chan struct{}),
		securityMW:  securityMiddleware,
	}
	httpServer := server.newHTTPServer()
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = httpServer.Serve(listener)
	}()

	var stopping sync.Once
	stop := func() {
		stopping.Do(func() {
			_ = httpServer.Close()
			<-served
			securityMiddleware.Close()
			treeManager.Stop()
			clusterNode.Stop()
			cancelCluster()
		})
	}
	t.Cleanup(stop)
	return &matrixNode{
		stop:        stop,
		nodeID:      nodeID,
		clusterNode: clusterNode,
		treeManager: treeManager,
		httpPort:    httpPort,
		baseURL:     "http://127.0.0.1:" + strconv.Itoa(httpPort),
		fromParent:  fromParent,
	}
}

// startMatrixSubstrates starts substrates that bootstrap from the ones
// started before them, and waits until every one lists every other as a
// peer, so a write accepted by any of them is sent to all of them.
func startMatrixSubstrates(t *testing.T, treeOptions tree.Options, nodeIDs ...string) []*matrixNode {
	t.Helper()
	treeOptions.Inbound = tree.InboundTrue
	var substrates []*matrixNode
	var seedAddresses []string
	for _, nodeID := range nodeIDs {
		substrate := startMatrixNode(t, nodeID, append([]string(nil), seedAddresses...), treeOptions)
		substrates = append(substrates, substrate)
		seedAddresses = append(seedAddresses, substrate.seedAddress())
	}
	for _, substrate := range substrates {
		waitUntil(t, fmt.Sprintf("%s to list %d peers", substrate.nodeID, len(substrates)-1), func() bool {
			return len(substrate.clusterNode.Topology()) == len(substrates)-1
		})
	}
	return substrates
}

// dialAttempt is one call of a transient's dialer.
type dialAttempt struct {
	port int
	err  error
}

// recordingDialer is the tree.Dialer of a matrix transient. It dials with
// ws.ConnectToSubstrate and adds three things a test needs: a record of
// every attempt, a port rewrite that sends dials for a substrate through a
// severableProxy, and a hold that keeps the transient detached for as long
// as the test wants.
type recordingDialer struct {
	mu           sync.Mutex
	attempts     []dialAttempt
	portRewrites map[int]int
	held         chan struct{}
	waitingDials int
}

func (dialer *recordingDialer) rewritePort(advertisedPort, dialedPort int) {
	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	if dialer.portRewrites == nil {
		dialer.portRewrites = make(map[int]int)
	}
	dialer.portRewrites[advertisedPort] = dialedPort
}

// hold makes every later dial wait until release.
func (dialer *recordingDialer) hold() {
	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	if dialer.held == nil {
		dialer.held = make(chan struct{})
	}
}

func (dialer *recordingDialer) release() {
	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	if dialer.held != nil {
		close(dialer.held)
		dialer.held = nil
	}
}

func (dialer *recordingDialer) waitingDialCount() int {
	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	return dialer.waitingDials
}

// attemptedPorts returns the advertised port of every attempt, in order.
func (dialer *recordingDialer) attemptedPorts() []int {
	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	ports := make([]int, 0, len(dialer.attempts))
	for _, attempt := range dialer.attempts {
		ports = append(ports, attempt.port)
	}
	return ports
}

func (dialer *recordingDialer) attemptsSnapshot() []dialAttempt {
	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	return append([]dialAttempt(nil), dialer.attempts...)
}

func (dialer *recordingDialer) dial(ctx context.Context, address string, port int, clusterSecret string, timeout time.Duration) (*ws.Connection, error) {
	dialer.mu.Lock()
	held := dialer.held
	dialedPort := port
	if rewritten, found := dialer.portRewrites[port]; found {
		dialedPort = rewritten
	}
	if held != nil {
		dialer.waitingDials++
	}
	dialer.mu.Unlock()

	dialContext := ctx
	if held != nil {
		// Wait for release however long it takes. The manager's context
		// carries a per-attempt timeout, which says nothing while the test
		// holds the dial, so only the manager stopping ends the wait early.
	waitForRelease:
		for {
			select {
			case <-held:
				break waitForRelease
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.Canceled) {
					break waitForRelease
				}
				<-held
				break waitForRelease
			}
		}
		dialer.mu.Lock()
		dialer.waitingDials--
		dialer.mu.Unlock()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			freshContext, cancelFresh := context.WithTimeout(context.Background(), timeout)
			defer cancelFresh()
			dialContext = freshContext
		}
	}

	connection, err := ws.ConnectToSubstrate(dialContext, address, dialedPort, clusterSecret, timeout)
	dialer.mu.Lock()
	dialer.attempts = append(dialer.attempts, dialAttempt{port: port, err: err})
	dialer.mu.Unlock()
	return connection, err
}

// matrixTransient is a transient with no HTTP listener. It never bootstraps,
// so no substrate has it in its peer table and no HTTP gossip can reach it:
// a value in its store arrived down its WebSocket attachment and no other
// way. The tree manager and the parent dispatch are wired as main wires them.
type matrixTransient struct {
	nodeID      string
	clusterNode *cluster.ClusterNode
	treeManager *tree.Manager
	dialer      *recordingDialer
	// fromParent records what came down the attachment.
	fromParent *parentFrameLog
}

// startMatrixTransient starts a transient of the enclave "default".
func startMatrixTransient(t *testing.T, nodeID string, seedAddresses []string, heartbeatInterval time.Duration) *matrixTransient {
	t.Helper()
	return startMatrixTransientInEnclave(t, nodeID, "default", seedAddresses, heartbeatInterval)
}

// startMatrixTransientInEnclave starts a transient that names enclave in
// its hello.
func startMatrixTransientInEnclave(t *testing.T, nodeID, enclave string, seedAddresses []string, heartbeatInterval time.Duration) *matrixTransient {
	t.Helper()
	clusterNode := cluster.NewClusterNode(nodeID, "127.0.0.1", 0, 0, 1, 0, 5*time.Second, "", enclave)
	clusterContext, cancelCluster := context.WithCancel(context.Background())
	if err := clusterNode.Start(clusterContext, nil); err != nil {
		cancelCluster()
		t.Fatalf("%s: cluster start: %v", nodeID, err)
	}
	dialer := &recordingDialer{}
	treeManager := tree.NewManager(
		&gossip.Node{ID: gossip.NodeID(nodeID), Address: "127.0.0.1", Enclave: enclave, Inbound: string(tree.InboundFalse)},
		clusterPeerer{cn: clusterNode},
		tree.Options{Inbound: tree.InboundFalse, Dialer: dialer.dial, HeartbeatInterval: heartbeatInterval},
	)
	clusterNode.SetChildBroadcaster(treeManager)
	fromParent := &parentFrameLog{}
	treeManager.SetParentDispatch(fromParent.dispatchTo(clusterNode))
	seeds := append([]string(nil), seedAddresses...)
	treeManager.SetSeedProvider(func() []string { return seeds })

	t.Cleanup(func() {
		// A dial still held would keep the reattach loop, and so Stop,
		// waiting.
		dialer.release()
		treeManager.Stop()
		clusterNode.Stop()
		cancelCluster()
	})
	return &matrixTransient{nodeID: nodeID, clusterNode: clusterNode, treeManager: treeManager, dialer: dialer, fromParent: fromParent}
}

// attachTo attaches the transient to parent directly, without the attach
// loop and its first-attempt delay, and waits until both ends agree.
func (transient *matrixTransient) attachTo(t *testing.T, parent *matrixNode) {
	t.Helper()
	connection, err := transient.dialer.dial(context.Background(), "127.0.0.1", parent.httpPort, "", 10*time.Second)
	if err != nil {
		t.Fatalf("%s: dial %s: %v", transient.nodeID, parent.nodeID, err)
	}
	if _, err := transient.treeManager.Attach(context.Background(), connection); err != nil {
		t.Fatalf("%s: attach to %s: %v", transient.nodeID, parent.nodeID, err)
	}
	waitUntil(t, parent.nodeID+" to register "+transient.nodeID+" as a child", func() bool {
		return parent.treeManager.HasChild(transient.nodeID)
	})
}

// parentID is the node ID of the transient's parent, or "" while detached.
func (transient *matrixTransient) parentID() string {
	parent := transient.treeManager.Parent()
	if parent == nil {
		return ""
	}
	return parent.RemoteNodeID()
}

// arbitraryBytes returns size bytes that are not text: every byte value
// once, then a fixed pseudo-random run. It includes NUL, invalid UTF-8 and
// the bytes JSON has to escape.
func arbitraryBytes(seed uint64, size int) []byte {
	value := make([]byte, size)
	generator := rand.New(rand.NewPCG(seed, seed))
	for position := range value {
		if position < 256 {
			value[position] = byte(position)
			continue
		}
		value[position] = byte(generator.UintN(256))
	}
	return value
}

// putValue writes value under key through the node's HTTP API, as a client
// would.
func putValue(t *testing.T, target *matrixNode, key string, value []byte) {
	t.Helper()
	putOverHTTP(t, target.baseURL, key, value)
}

// putOverHTTP writes value under key on the node at baseURL and fails unless
// the node accepted the write (201, or 202 when quorum was not confirmed).
func putOverHTTP(t *testing.T, baseURL, key string, value []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPut, baseURL+"/v1/data/"+key, bytes.NewReader(value))
	if err != nil {
		t.Fatalf("PUT %s on %s: %v", key, baseURL, err)
	}
	request.Header.Set("X-TTL", "600")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("PUT %s on %s: %v", key, baseURL, err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusCreated && response.StatusCode != http.StatusAccepted {
		t.Fatalf("PUT %s on %s: status %d", key, baseURL, response.StatusCode)
	}
}

// waitForStoredValue waits until the node's store holds key, and fails
// unless what it holds is want, byte for byte.
func waitForStoredValue(t *testing.T, holderID string, holder *cluster.ClusterNode, key string, want []byte) {
	t.Helper()
	var stored []byte
	waitUntil(t, holderID+" to hold "+key, func() bool {
		value, found := holder.Get(key)
		stored = value
		return found
	})
	if !bytes.Equal(stored, want) {
		t.Fatalf("%s holds %d bytes under %s that differ from the %d bytes written", holderID, len(stored), key, len(want))
	}
}

// requireNotStored fails if the node's store holds key.
func requireNotStored(t *testing.T, holderID string, holder *cluster.ClusterNode, key string, why string) {
	t.Helper()
	if _, found := holder.Get(key); found {
		t.Fatalf("%s holds %s: %s", holderID, key, why)
	}
}

// severableProxy forwards TCP connections to upstreamAddress until told to
// break them. reset drops every connection with a TCP reset towards the
// client and refuses new ones. freeze keeps every connection open but stops
// forwarding in both directions, and refuses new ones: the client sees a
// peer that neither answers nor closes.
type severableProxy struct {
	listener        net.Listener
	upstreamAddress string

	mu       sync.Mutex
	links    []proxiedLink
	frozen   chan struct{}
	released chan struct{}
	relays   sync.WaitGroup
	closing  sync.Once
}

type proxiedLink struct {
	downstream *net.TCPConn
	upstream   *net.TCPConn
}

func startSeverableProxy(t *testing.T, upstreamAddress string) *severableProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	proxy := &severableProxy{
		listener:        listener,
		upstreamAddress: upstreamAddress,
		frozen:          make(chan struct{}),
		released:        make(chan struct{}),
	}
	proxy.relays.Add(1)
	go proxy.accept()
	t.Cleanup(proxy.close)
	return proxy
}

func (proxy *severableProxy) port() int {
	return proxy.listener.Addr().(*net.TCPAddr).Port
}

func (proxy *severableProxy) accept() {
	defer proxy.relays.Done()
	for {
		accepted, err := proxy.listener.Accept()
		if err != nil {
			return
		}
		upstream, err := net.DialTimeout("tcp", proxy.upstreamAddress, 5*time.Second)
		if err != nil {
			accepted.Close()
			continue
		}
		link := proxiedLink{downstream: accepted.(*net.TCPConn), upstream: upstream.(*net.TCPConn)}
		proxy.mu.Lock()
		proxy.links = append(proxy.links, link)
		proxy.mu.Unlock()
		proxy.relays.Add(2)
		go proxy.relay(link, link.downstream, link.upstream)
		go proxy.relay(link, link.upstream, link.downstream)
	}
}

func (proxy *severableProxy) isFrozen() bool {
	select {
	case <-proxy.frozen:
		return true
	default:
		return false
	}
}

// relay copies source to destination. Once the proxy is frozen it forwards
// nothing more and closes nothing: it holds both sockets until the proxy is
// closed.
func (proxy *severableProxy) relay(link proxiedLink, source, destination *net.TCPConn) {
	defer proxy.relays.Done()
	buffer := make([]byte, 32*1024)
	for {
		read, readErr := source.Read(buffer)
		if proxy.isFrozen() {
			<-proxy.released
			return
		}
		if read > 0 {
			if _, writeErr := destination.Write(buffer[:read]); writeErr != nil {
				readErr = writeErr
			}
		}
		if readErr != nil {
			if proxy.isFrozen() {
				<-proxy.released
				return
			}
			link.downstream.Close()
			link.upstream.Close()
			return
		}
	}
}

func (proxy *severableProxy) linkCount() int {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	return len(proxy.links)
}

// reset aborts every proxied connection: SetLinger(0) and Close on the TCP
// connection to the client make the kernel send RST, not FIN, so the client
// sees a connection reset with no WebSocket close frame. New connections are
// refused from then on.
func (proxy *severableProxy) reset(t *testing.T) {
	t.Helper()
	proxy.listener.Close()
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	for _, link := range proxy.links {
		if err := link.downstream.SetLinger(0); err != nil {
			t.Fatalf("proxy: SetLinger(0): %v", err)
		}
		link.downstream.Close()
		link.upstream.Close()
	}
}

// freeze stops forwarding without closing anything, and refuses new
// connections.
func (proxy *severableProxy) freeze() {
	proxy.listener.Close()
	close(proxy.frozen)
}

func (proxy *severableProxy) close() {
	proxy.closing.Do(func() {
		proxy.listener.Close()
		close(proxy.released)
		proxy.mu.Lock()
		for _, link := range proxy.links {
			link.downstream.Close()
			link.upstream.Close()
		}
		proxy.mu.Unlock()
		proxy.relays.Wait()
	})
}

// reserveRefusingPort returns a loopback port that refuses connections for
// the rest of the test. The socket is bound but never listens, so the port
// cannot be handed to anyone else and a connect to it is answered with a
// reset.
func reserveRefusingPort(t *testing.T) int {
	t.Helper()
	socket, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("reserve a refusing port: socket: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Close(socket) })
	if err := syscall.Bind(socket, &syscall.SockaddrInet4{Port: 0, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("reserve a refusing port: bind: %v", err)
	}
	boundAddress, err := syscall.Getsockname(socket)
	if err != nil {
		t.Fatalf("reserve a refusing port: getsockname: %v", err)
	}
	return boundAddress.(*syscall.SockaddrInet4).Port
}
