package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"errors"
	// Registers pprof handlers on http.DefaultServeMux unconditionally;
	// only exposed via a listener when NODE_PPROF_ENABLED=true.
	_ "net/http/pprof"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"sopholeth/internal/buildinfo"
	"sopholeth/internal/cluster"
	"sopholeth/internal/discovery"
	"sopholeth/internal/endpoint"
	"sopholeth/internal/gossip"
	"sopholeth/internal/logging"
	mcprpc "sopholeth/internal/mcp"
	"sopholeth/internal/node"
	"sopholeth/internal/storage"
	"sopholeth/internal/transport/ws"
	"sopholeth/internal/tree"
)

const (
	defaultTTLSeconds = 30 * 60
	minimumTTLSeconds = cluster.MinTTLSeconds
	// defaultGlobalRateLimit is the node-wide request ceiling (requests per
	// second, across all clients) for rate-limited endpoints. It bounds what
	// a client can get by spreading requests over many addresses (#221).
	defaultGlobalRateLimit = 2000
	// peerRateLimitMultiple sets the per-sender limit on the peer endpoints
	// (gossip and bootstrap) as a multiple of the node-wide ceiling
	// (CLO-833). While the enclave is small enough that nodes do not forward
	// each other's writes (gossip.FanoutThreshold peers or fewer), one peer
	// sends this node at most:
	//   - a PUT for each client write it accepted: at most its own node-wide
	//     ceiling per second, since the write arrived through that ceiling;
	//   - an ACK for each write this node originated: at most this node's
	//     ceiling per second, one ACK per peer per write;
	//   - PING, PONG and SYNC messages: a few per 30 seconds.
	// With the same ceiling on both nodes that is under twice the ceiling.
	// A larger enclave forwards: each peer then also relays other nodes'
	// writes, to about ceil(sqrt(peers)) times the ceiling when every node is
	// at its ceiling at once, and this multiple no longer covers that case.
	// See docs/configuration.md#rate-limits.
	peerRateLimitMultiple = 2
)

// omegaLastRefreshGauge records the unix timestamp of the most recent
// successful signed-list refresh. The burn-in dashboard plots
// `time() - discovery_last_refresh_unix_seconds` to surface freshness.
// Stays at zero on private-network deployments (refresher never runs).
var omegaLastRefreshGauge = prometheus.NewGauge(prometheus.GaugeOpts{
	Name: "discovery_last_refresh_unix_seconds",
	Help: "Unix timestamp of the most recent successful omega root-list refresh (0 = never).",
})

func init() {
	prometheus.MustRegister(omegaLastRefreshGauge)
}

func main() {
	// Read the command line before logging.Init so embedded-defaults override
	// env-derived ones. An argument the node does not know stops it here:
	// starting anyway would run a standalone node where --mcp was meant.
	mcpMode, err := parseArguments(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprint(os.Stdout, commandLineUsage)
		return
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "server: %v\n%s", err, commandLineUsage)
		os.Exit(2)
	}

	if mcpMode {
		// In MCP mode the stdout channel carries JSON-RPC frames; logs must
		// not be interleaved with them. The default logger already writes to
		// stderr, but pin it explicitly so any future change can't regress.
		log.SetOutput(os.Stderr)
		// Quieter default — the host agent is the only audience for stderr.
		if os.Getenv("NODE_LOG_LEVEL") == "" {
			os.Setenv("NODE_LOG_LEVEL", "warn")
		}
	}

	logging.Init()

	// Generate a unique node ID. A generated ID changes on every start;
	// identityWarnings below tells the operator why that matters (#213).
	nodeID := os.Getenv("NODE_ID")
	nodeIDSet := nodeID != ""
	if !nodeIDSet {
		nodeID = newGeneratedNodeID()
	}

	address := os.Getenv("NODE_ADDRESS")
	addressSet := address != ""
	if !addressSet {
		address = "localhost"
	}

	// Defaults differ for embedded MCP: HTTP and gossip listeners pick
	// random free ports, storage is capped at 50MB so an agent fleet
	// doesn't blow out the host's memory, and the network is private —
	// agents that want to join the public mesh set NODE_NETWORK=public
	// explicitly and accept the omega bootstrap dependency.
	defaultHTTPPort := 8080
	defaultGossipPort := 9090
	defaultStorageMB := 0 // unlimited
	defaultNetwork := "public"
	if mcpMode {
		defaultHTTPPort = 0
		defaultGossipPort = 0
		defaultStorageMB = 50
		defaultNetwork = "private"
	}

	// Configuration: one name per setting, no aliases
	configuredHTTPPort := envInt("NODE_HTTP_PORT", defaultHTTPPort)
	gossipPort := envInt("NODE_GOSSIP_PORT", defaultGossipPort)
	replicationFactor := envInt("NODE_REPLICATION", 3)
	minTTL := envInt("NODE_MIN_TTL", 300)
	maxTTL := envInt("NODE_MAX_TTL", cluster.DefaultMaxTTLSeconds)
	// Five minutes is the protocol floor: callers may request less, but the
	// accepted value is normalized upward so it has time to propagate. An
	// operator may configure a stricter floor, never a looser one.
	if minTTL < minimumTTLSeconds {
		minTTL = minimumTTLSeconds
	}
	rateLimit := envInt("NODE_RATE_LIMIT", 100)
	if rateLimit <= 0 {
		log.Fatalf("NODE_RATE_LIMIT must be a positive number of requests per second, got %d", rateLimit)
	}
	globalRateLimit := envInt("NODE_GLOBAL_RATE_LIMIT", defaultGlobalRateLimit)
	if globalRateLimit <= 0 {
		log.Fatalf("NODE_GLOBAL_RATE_LIMIT must be a positive number of requests per second, got %d", globalRateLimit)
	}
	peerRateLimit := globalRateLimit * peerRateLimitMultiple
	maxConnections := envInt("NODE_MAX_CONNECTIONS", node.DefaultMaxConnections)
	if maxConnections <= 0 {
		log.Fatalf("NODE_MAX_CONNECTIONS must be a positive number of connections, got %d", maxConnections)
	}
	maxConnectionsPerClient := envInt("NODE_MAX_CONNECTIONS_PER_CLIENT", node.DefaultMaxConnectionsPerClient)
	if maxConnectionsPerClient <= 0 {
		log.Fatalf("NODE_MAX_CONNECTIONS_PER_CLIENT must be a positive number of connections, got %d", maxConnectionsPerClient)
	}
	// Zero is refused, not read as "no streams": NODE_STREAM=off is the one
	// way to turn the endpoint off.
	streamSubscribers := envInt("NODE_STREAM_SUBSCRIBERS", storage.DefaultStreamSubscribers)
	if streamSubscribers <= 0 {
		log.Fatalf("NODE_STREAM_SUBSCRIBERS must be a positive number of stream connections, got %d (set NODE_STREAM=off to disable /v1/stream)", streamSubscribers)
	}
	maxStorageMB := envInt("NODE_MAX_STORAGE_MB", defaultStorageMB)
	writeTimeout := envInt("NODE_WRITE_TIMEOUT", 5) // seconds
	clusterSecret := os.Getenv("NODE_CLUSTER_SECRET")
	trustedProxies, trustProxyErr := node.ParseTrustedProxies(os.Getenv("NODE_TRUST_PROXY"))
	if trustProxyErr != nil {
		log.Fatalf("NODE_TRUST_PROXY: %v", trustProxyErr)
	}
	enclave := os.Getenv("NODE_ENCLAVE") // default: "default"
	network := os.Getenv("NODE_NETWORK")
	if network == "" {
		network = defaultNetwork
	}
	pprofEnabled := strings.EqualFold(os.Getenv("NODE_PPROF_ENABLED"), "true")
	pprofAddr := os.Getenv("NODE_PPROF_ADDR")
	if pprofAddr == "" {
		pprofAddr = "127.0.0.1:6060"
	}

	// Resolve bootstrap peers.
	// NODE_PEERS are HTTP addresses (host:httpPort) since the bootstrap
	// handshake is an HTTP POST to /v1/bootstrap. Example: "node2:8080,node3:8080"
	var bootstrapNodes []string
	if peers := os.Getenv("NODE_PEERS"); peers != "" {
		bootstrapNodes = strings.Split(peers, ",")
		for i, n := range bootstrapNodes {
			bootstrapNodes[i] = strings.TrimSpace(n)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var publicDiscovery *discovery.Session
	httpOrigin := os.Getenv("NODE_HTTP_ORIGIN")
	if httpOrigin != "" {
		var err error
		httpOrigin, err = endpoint.Normalize(httpOrigin)
		if err != nil {
			log.Fatalf("NODE_HTTP_ORIGIN: %v", err)
		}
	}
	for _, warning := range identityWarnings(identitySettings{
		nodeIDSet: nodeIDSet, generatedID: nodeID,
		addressSet: addressSet, httpOriginSet: httpOrigin != "",
		network: network, mcpMode: mcpMode,
	}) {
		logging.Warn("%s", warning)
	}
	if network == "public" && len(bootstrapNodes) == 0 {
		var err error
		publicDiscovery, err = resolveOmegaBootstrap(ctx)
		if err != nil {
			log.Fatalf("Omega bootstrap failed: %v", err)
		}
		bootstrapNodes = publicDiscovery.Seeds()
	} else if network == "public" {
		logging.Warn("NODE_PEERS supplies unverified bootstrap seeds; this node cannot claim an official root role")
	}
	// Bind the HTTP listener before anything reads the port. NODE_HTTP_PORT
	// may be 0 (the MCP default), and the cluster node, bootstrap and the
	// tree manager all advertise the port they are given, so httpPort is the
	// bound port and is never assigned again (#158). The server serves on
	// this same listener below.
	listener, httpPort, err := bindHTTPListener(httpBindHost(mcpMode, address, httpOrigin), configuredHTTPPort)
	if err != nil {
		log.Fatalf("HTTP listen failed: %v", err)
	}
	// Bind the operator listener (NODE_OPERATOR_ADDR, #222) here too, so a
	// bad or occupied address stops the node before it contacts any peer.
	// Nil when the setting is unset. See operator.go.
	operatorListener, err := bindOperatorListener(os.Getenv(operatorAddressSetting), httpPort, pprofEnabled, pprofAddr)
	if err != nil {
		log.Fatalf("Operator listen failed: %v", err)
	}
	clusterNode := cluster.NewClusterNode(nodeID, address, gossipPort, httpPort, replicationFactor, int64(maxStorageMB)*1024*1024, time.Duration(writeTimeout)*time.Second, clusterSecret, enclave)
	limits := cluster.DefaultWriteLimits()
	limits.MaxValueBytes = envInt("NODE_MAX_VALUE_BYTES", limits.MaxValueBytes)
	limits.MaxKeyBytes = envInt("NODE_MAX_KEY_BYTES", limits.MaxKeyBytes)
	limits.MinTTLSeconds, limits.MaxTTLSeconds = minTTL, maxTTL
	if err := clusterNode.SetWriteLimits(limits); err != nil {
		log.Fatalf("Invalid write limits: %v", err)
	}
	// A value the client path accepts must fit every path that replicates
	// it (#214). See checkWriteLimitsFitTransports.
	if err := checkWriteLimitsFitTransports(clusterNode.WriteLimits(), maxRequestBodyBytes); err != nil {
		log.Fatalf("Invalid write limits: %v", err)
	}
	if err := clusterNode.SetStreamSubscriberLimit(streamSubscribers); err != nil {
		log.Fatalf("NODE_STREAM_SUBSCRIBERS: %v", err)
	}
	clusterNode.SetHTTPOrigin(httpOrigin)
	if enclave == "" {
		enclave = "default"
	}
	if publicDiscovery != nil {
		if err := configurePublicDiscovery(clusterNode, publicDiscovery, nodeID, httpOrigin, enclave); err != nil {
			log.Fatalf("Public root configuration: %v", err)
		}
		logging.Info("Omega bootstrap: official root=%t, advertised origin=%s", clusterNode.IsRoot(), httpOrigin)
		go publicDiscovery.Run(ctx, func(err error) {
			if err != nil {
				logging.Warn("Omega refresh: %v", err)
			} else {
				omegaLastRefreshGauge.SetToCurrentTime()
			}
		})
	} else if len(bootstrapNodes) > 0 {
		seeds := append([]string(nil), bootstrapNodes...)
		clusterNode.SetSeedProvider(func() []string { return seeds })
	}
	inbound := tree.InboundFalse
	if strings.EqualFold(os.Getenv("NODE_INBOUND"), "true") {
		inbound = tree.InboundTrue
	}
	// Advertise it, so transients skip non-substrates as attach candidates.
	clusterNode.SetInbound(inbound == tree.InboundTrue)
	if err := clusterNode.Start(ctx, bootstrapNodes); err != nil {
		log.Fatalf("Failed to start cluster node: %v", err)
	}

	// Tree manager owns substrate-transient attachment state. Substrate
	// nodes (NODE_INBOUND=true) accept inbound WS attachments and act as
	// ChildBroadcaster for the cluster node. Transients (default,
	// NODE_INBOUND=false) attach outbound after bootstrap.
	maxChildren := envInt("NODE_MAX_CHILDREN", tree.DefaultMaxChildren)
	treeMgr := tree.NewManager(
		&gossip.Node{
			ID: gossip.NodeID(nodeID), Address: address,
			Port: gossipPort, HTTPPort: httpPort, HTTPOrigin: httpOrigin, Enclave: enclave,
			Inbound: string(inbound),
		},
		clusterPeerer{cn: clusterNode},
		tree.Options{
			Inbound:       inbound,
			MaxChildren:   maxChildren,
			ClusterSecret: clusterSecret,
		},
	)
	clusterNode.SetChildBroadcaster(treeMgr)

	// Wire the parent-side gossip dispatch on the tree manager. Attach()
	// and every successful reattach install this handler on the new
	// connection BEFORE the function returns — closes the post-welcome
	// dispatch race the SetReattachCallback hook used to leave open.
	treeMgr.SetParentDispatch(func(m *gossip.Message) {
		if err := clusterNode.HandleGossipMessage(m); err != nil {
			logging.Debug("Parent WS dispatch: %v", err)
		}
	})

	// Seed provider for tree-side reattach mirrors the cluster's recovery seeds.
	// Set before StartAttach, whose seed layer reads it.
	if network != "public" {
		treeMgr.SetSeedProvider(func() []string { return bootstrapNodes })
	}

	// Transient bootstrap: if this node accepts no inbound, attach outbound
	// to a seed substrate after HTTP bootstrap. StartAttach keeps retrying
	// with jittered, capped backoff until a substrate accepts or the node
	// stops (#175). Until then the node runs HTTP-only: writes still
	// propagate via HTTP gossip, but other agents' writes reach it only
	// once it is attached.
	if network != "public" && inbound == tree.InboundFalse && len(bootstrapNodes) > 0 {
		go func() {
			// Give the gossip bootstrap a moment to settle so the peer
			// list reflects the actual cluster before we pick an attach
			// target. 500ms is enough for the bootstrap response round-trip.
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			treeMgr.StartAttach()
		}()
	}
	// Public transient/WSS support is deferred. Never reinterpret an HTTPS
	// discovery origin as a plaintext WebSocket address.

	server := &HTTPServer{
		clusterNode:    clusterNode,
		treeManager:    treeMgr,
		nodeID:         nodeID,
		network:        network,
		minTTL:         minTTL,
		maxTTL:         maxTTL,
		startTime:      time.Now(),
		streamDisabled: strings.EqualFold(os.Getenv("NODE_STREAM"), "off"),
		streamDone:     make(chan struct{}),
		// With an operator listener, /v1/metrics and /v1/status are served
		// there and not by Router (#222).
		operatorListenerEnabled: operatorListener != nil,
	}

	// Initialize security middleware
	securityMW := node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit: node.RateLimiterConfig{
			PerClientRate:  rateLimit,
			PerClientBurst: rateLimit * 2,
			GlobalRate:     globalRateLimit,
			GlobalBurst:    globalRateLimit * 2,
		},
		PeerRate:       peerRateLimit,
		PeerBurst:      peerRateLimit * 2,
		MaxRequestSize: maxRequestBodyBytes,
		TrustedProxies: trustedProxies,
	})
	server.securityMW = securityMW

	// Seeds are the addresses the node was given to bootstrap from; peers
	// are the nodes bootstrap put in its peer table. A node whose seeds are
	// all unreachable has seeds and no peers.
	// Register for signals before the node says it is online, in either
	// mode. Whoever reads that line may signal the node at once, and a
	// signal that arrived before registration would end the process without
	// a shutdown. A signal received from here on waits in the channel until
	// the handler below starts. Room for two: the first starts shutdown and
	// the second ends the process without waiting for it.
	sigChan := make(chan os.Signal, 2)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	logging.Info("Node online. Seeds: %d, peers: %d. Network: %s", len(bootstrapNodes), len(clusterNode.Topology()), network)
	logging.Info("  Node ID: %s", nodeID)
	logging.Info("  HTTP: :%d  Gossip: :%d  Enclave: %s", httpPort, gossipPort, clusterNode.Enclave())
	logging.Info("  Replication: %d  TTL range: %d-%ds  Write timeout: %ds", replicationFactor, minTTL, maxTTL, writeTimeout)
	if clusterSecret != "" {
		logging.Info("  Gossip authentication: HMAC-SHA256 (cluster secret configured)")
	} else {
		logging.Info("  Gossip authentication: none (open mode)")
	}
	logging.Info("  Rate limit: %d/s per client, %d/s per node, %d/s per peer sender (gossip and bootstrap). Trusted proxies: %s", rateLimit, globalRateLimit, peerRateLimit, trustedProxies)
	logging.Info("  Connections: %d per client, %d per node", maxConnectionsPerClient, maxConnections)
	if server.streamDisabled {
		logging.Info("  Stream: disabled")
	} else {
		logging.Info("  Stream: %d per client, %d per node", streamSlotsPerClient(streamSubscribers), streamSubscribers)
	}
	if pprofEnabled {
		logging.Info("  pprof: enabled on %s (do not expose in untrusted environments)", pprofAddr)
	}
	if operatorListener != nil {
		logging.Info("  %s", operatorStartupLine(operatorListener.Addr()))
	} else {
		logging.Info("  %s", operatorStartupLine(nil))
	}

	// Create HTTP server for graceful shutdown support. It serves on the
	// listener bound before the cluster node was built.
	logging.Info("  HTTP listener bound to %s", listener.Addr())
	// Cap open connections in total and per client; the server's timeouts
	// bound how long each may stall (#219).
	listener = node.NewConnectionLimiter(node.ConnectionLimiterConfig{
		MaxConnections:          maxConnections,
		MaxConnectionsPerClient: maxConnectionsPerClient,
		TrustedProxies:          trustedProxies,
	}).Listener(listener)
	httpServer := server.newHTTPServer()
	operatorServer := server.startOperatorServer(operatorListener)

	// Optional pprof server on a separate listener (diagnostic plane).
	// Uses http.DefaultServeMux which has pprof handlers auto-registered
	// via the net/http/pprof blank import.
	var pprofServer *http.Server
	if pprofEnabled {
		pprofServer = &http.Server{
			Addr:    pprofAddr,
			Handler: http.DefaultServeMux,
		}
		go func() {
			logging.Info("pprof listening on %s", pprofAddr)
			if err := pprofServer.ListenAndServe(); err != http.ErrServerClosed {
				logging.Warn("pprof server error: %v", err)
			}
		}()
	}

	shutdown := func() {
		logging.Info("Shutting down — draining in-flight requests...")
		close(server.streamDone)

		// Shut down pprof first with a short deadline. pprof has no
		// data-plane responsibilities; a 2s cap prevents a long-running
		// CPU profile (/debug/pprof/profile, 30s default) from starving
		// the main server's drain window.
		if pprofServer != nil {
			pprofCtx, pprofCancel := context.WithTimeout(context.Background(), 2*time.Second)
			if err := pprofServer.Shutdown(pprofCtx); err != nil {
				logging.Warn("pprof server shutdown error: %v", err)
			}
			pprofCancel()
		}
		// The operator listener goes next, for the same reason: it holds no
		// data-plane work. A nil operatorServer (listener off) is a no-op.
		operatorServer.shutdown()

		// Give in-flight data-plane requests up to 10 seconds to complete
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()

		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logging.Warn("HTTP server shutdown error: %v", err)
		}

		securityMW.Close()
		treeMgr.Stop()
		clusterNode.Stop()
		cancel()
	}

	if mcpMode {
		// MCP drives lifecycle: when the host closes stdin, we shut down.
		// SIGINT/SIGTERM are still honoured as a belt-and-braces fallback.
		mcpCtx, mcpCancel := context.WithCancel(context.Background())
		defer mcpCancel()
		go handleShutdownSignals(sigChan, mcpCancel, os.Exit)

		go func() {
			if err := httpServer.Serve(listener); err != http.ErrServerClosed {
				logging.Warn("HTTP server error: %v", err)
			}
		}()

		srv := mcprpc.NewServer(clusterNode, os.Stdin, os.Stdout, minTTL, maxTTL)
		if err := srv.Run(mcpCtx); err != nil && !errors.Is(err, context.Canceled) {
			logging.Warn("MCP server exited: %v", err)
		}
		shutdown()
		logging.Info("Shutdown complete.")
		return
	}

	// Graceful shutdown: drain in-flight requests before exiting. Serve
	// returns as soon as Shutdown closes the listener, before the drain and
	// the cluster cleanup have run, so main waits for shutdownDone; returning
	// from main earlier would cut in-flight requests off mid-drain (#151).
	shutdownDone := make(chan struct{})
	go handleShutdownSignals(sigChan, func() {
		shutdown()
		close(shutdownDone)
	}, os.Exit)

	if err := httpServer.Serve(listener); err != http.ErrServerClosed {
		log.Fatalf("HTTP server error: %v", err)
	}
	<-shutdownDone
	logging.Info("Shutdown complete.")
}

// forcedExitCode is the process exit status when a second signal cuts
// shutdown short.
const forcedExitCode = 1

// handleShutdownSignals waits for a signal and runs beginShutdown. A second
// signal, at any point after the first, calls exit with forcedExitCode
// without waiting for the shutdown to finish, so an operator is never left
// with a process that ignores signals while it drains.
func handleShutdownSignals(signals <-chan os.Signal, beginShutdown func(), exit func(int)) {
	<-signals
	go func() {
		<-signals
		logging.Warn("Second signal received; exiting without finishing shutdown.")
		exit(forcedExitCode)
	}()
	beginShutdown()
}

const commandLineUsage = `usage: server [--mcp]

  --mcp   serve MCP over stdio with an embedded node

Everything else is set through NODE_* environment variables; see
docs/configuration.md.
`

// parseArguments reads the node's command line, which has one optional flag.
// --mcp, -mcp, --mcp=true and --mcp=false are accepted, as the flag package
// reads them. Any other flag, a value that is not a boolean, or a positional
// argument is an error, and -h or --help returns flag.ErrHelp.
func parseArguments(arguments []string) (mcpMode bool, err error) {
	flagSet := flag.NewFlagSet("server", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard) // main prints the error and the usage
	flagSet.BoolVar(&mcpMode, "mcp", false, "serve MCP over stdio with an embedded node")
	if err := flagSet.Parse(arguments); err != nil {
		return false, err
	}
	if flagSet.NArg() > 0 {
		return false, fmt.Errorf("unexpected argument %q", flagSet.Arg(0))
	}
	return mcpMode, nil
}

// envInt reads an environment variable as int with a default fallback.
func envInt(key string, defaultVal int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return defaultVal
}

// corsAllowedMethods lists every method the router in Router serves.
const corsAllowedMethods = "GET, HEAD, PUT, POST, OPTIONS"

// corsMiddleware allows any origin by echoing the request's Origin header.
// Because the response then differs by Origin, it carries Vary: Origin on
// every response, so a shared cache does not hand one origin's copy to
// another.
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		if origin != "" {
			w.Header().Set("Access-Control-Allow-Origin", origin)
		}
		w.Header().Set("Access-Control-Allow-Methods", corsAllowedMethods)
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-TTL")
		w.Header().Set("Access-Control-Expose-Headers", "X-Created-At, X-Original-TTL, X-Remaining-TTL")
		w.Header().Set("Access-Control-Max-Age", "3600")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

type HTTPServer struct {
	clusterNode    *cluster.ClusterNode
	nodeID         string
	network        string
	minTTL         int
	maxTTL         int
	startTime      time.Time
	securityMW     *node.SecurityMiddleware
	streamDisabled bool
	streamDone     chan struct{}
	streamSlots    streamSlots
	// operatorListenerEnabled is true when NODE_OPERATOR_ADDR is set: the
	// operator listener then serves /v1/metrics and /v1/status, and Router
	// leaves both unregistered so they answer 404 here (#222).
	operatorListenerEnabled bool
	// treeManager owns substrate-transient attachment state. Always non-nil
	// — the constructor wires one up regardless of inbound capability so
	// transients can also call Attach when they have a substrate peer.
	treeManager *tree.Manager
	// requestTimeout bounds every request except streams and PUTs; a PUT
	// is bounded by putBodyReadTimeout and NODE_WRITE_TIMEOUT instead.
	// putBodyReadTimeout bounds how long a PUT may take to send its body.
	// Zero means defaultRequestTimeout for either. Tests shorten them.
	requestTimeout     time.Duration
	putBodyReadTimeout time.Duration
	// Server-level bounds; zero means the default in http_limits.go.
	readHeaderTimeout    time.Duration
	requestReadTimeout   time.Duration
	responseWriteTimeout time.Duration
	idleTimeout          time.Duration
	// scanPage reads one page of live keys for GET /v1/keys. Nil means the
	// cluster node's ScanPage. Tests set it to list a store they filled
	// with expired entries, which a write through the node cannot do.
	scanPage func(prefix, cursor string, limit int) []string
}

const defaultRequestTimeout = 30 * time.Second

func durationOrDefault(configured time.Duration) time.Duration {
	if configured <= 0 {
		return defaultRequestTimeout
	}
	return configured
}

// isDataPut reports whether r is a write. Writes run outside the request
// timeout: http.TimeoutHandler answers 503 when it fires, even after the
// value is stored, which would report a pending write as failed (#170).
func isDataPut(r *http.Request) bool {
	return r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/data/")
}

func (s *HTTPServer) Router() *mux.Router {
	r := mux.NewRouter()

	// Disable gorilla's default path cleaning. Without this, a request to
	// `/v1/data/%2F` decodes to `/v1/data//`, gorilla cleans it to
	// `/v1/data/`, and returns 301 — pre-empting the NotFoundHandler. PUT
	// clients then see a redirect that converts to GET (RFC 9110), so the
	// PUT never gets a coherent 400. With SkipClean, the original path
	// reaches the router, fails the `{key}` route, and lands in the
	// NotFoundHandler that returns 400. None of the node's routes need
	// path cleaning (no `..`, no double-slash semantics) (#91).
	r.SkipClean(true)

	// Apply middleware
	r.Use(corsMiddleware)
	r.Use(s.securityMW.Middleware)
	r.Use(node.MaxRequestSizeMiddleware(s.securityMW.MaxRequestSize()))
	r.Use(func(next http.Handler) http.Handler {
		timed := node.TimeoutMiddleware(durationOrDefault(s.requestTimeout))(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/stream" || isDataPut(r) {
				next.ServeHTTP(w, r)
				return
			}
			timed.ServeHTTP(w, r)
		})
	})

	// v1 API endpoints
	r.HandleFunc("/v1/data/{key}", s.putHandler).Methods("PUT", "OPTIONS")
	r.HandleFunc("/v1/data/{key}", s.getHandler).Methods("GET", "HEAD", "OPTIONS")
	r.HandleFunc("/v1/keys", s.keysHandler).Methods("GET", "OPTIONS")
	r.HandleFunc("/v1/health", s.healthHandler).Methods("GET", "OPTIONS")
	if !s.operatorListenerEnabled {
		// With an operator listener these two are served there only, and a
		// request here falls through to the NotFoundHandler like any
		// unknown path (#222). See operatorHandler.
		r.HandleFunc("/v1/status", s.statusHandler).Methods("GET", "OPTIONS")
		r.HandleFunc("/v1/metrics", promhttp.Handler().ServeHTTP).Methods("GET", "OPTIONS")
	}
	r.HandleFunc("/v1/topology", s.topologyHandler).Methods("GET", "OPTIONS")
	r.HandleFunc("/v1/stream", s.streamHandler).Methods("GET", "OPTIONS")

	// Internal gossip endpoints
	r.HandleFunc("/v1/gossip/message", s.gossipHandler).Methods("POST", "OPTIONS")
	r.HandleFunc("/v1/bootstrap", s.bootstrapHandler).Methods("POST", "OPTIONS")
	// /v1/ws is intentionally NOT registered here. The WebSocket upgrade
	// needs Hijack() and a long-lived connection, both of which fight the
	// http.TimeoutHandler + MaxRequestSize wrappers above. It's served
	// beside this router by httpHandler.

	r.NotFoundHandler = http.HandlerFunc(s.notFoundHandler)

	return r
}

// keyRefusalStatus is the status for a key ValidateKey refused: 413 for one
// over the length limit, 400 for one no write path accepts (#171).
func keyRefusalStatus(err error) int {
	if errors.Is(err, cluster.ErrKeyTooLong) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

// notFoundHandler turns the implicit 404 from gorilla/mux on slash-containing
// and empty keys into an explicit 400 with the text every write path gives
// for such a key (cluster.CheckKey). A request to `/v1/data/foo%2Fbar` gets
// the path decoded by gorilla/mux to `/v1/data/foo/bar` before route
// matching, which fails the `{key}` pattern. Without this handler clients
// see a generic 404 and can't tell whether the key expired or was malformed
// at the wire (#91).
func (s *HTTPServer) notFoundHandler(w http.ResponseWriter, r *http.Request) {
	if unroutedKey, isDataPath := strings.CutPrefix(r.URL.Path, "/v1/data/"); isDataPath {
		if err := cluster.CheckKey(unroutedKey); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	http.NotFound(w, r)
}

func (s *HTTPServer) healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "healthy",
		"node_id": s.nodeID,
		"network": s.network,
		"enclave": s.clusterNode.Enclave(),
	})
}

func (s *HTTPServer) statusHandler(w http.ResponseWriter, r *http.Request) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":     "healthy",
		"version":    buildinfo.Version(),
		"node_id":    s.nodeID,
		"network":    s.network,
		"enclave":    s.clusterNode.Enclave(),
		"uptime":     time.Since(s.startTime).String(),
		"goroutines": runtime.NumGoroutine(),
		"memory": map[string]interface{}{
			"alloc":       m.Alloc,
			"total_alloc": m.TotalAlloc,
			"sys":         m.Sys,
			"num_gc":      m.NumGC,
		},
	})
}

func (s *HTTPServer) topologyHandler(w http.ResponseWriter, r *http.Request) {
	peers := s.clusterNode.Topology()

	type peerInfo struct {
		ID         string `json:"id"`
		Address    string `json:"address"`
		HTTPPort   int    `json:"http_port"`
		HTTPOrigin string `json:"http_origin,omitempty"`
		Enclave    string `json:"enclave"`
	}

	peerList := make([]peerInfo, 0, len(peers))
	for _, p := range peers {
		peerList = append(peerList, peerInfo{
			ID:         string(p.ID),
			Address:    p.Address,
			HTTPPort:   p.HTTPPort,
			HTTPOrigin: p.HTTPOrigin,
			Enclave:    p.Enclave,
		})
	}

	// Attached children (transients) — visible only on substrate nodes
	// that have accepted WS attachments.
	type childInfo struct {
		ID      string `json:"id"`
		Enclave string `json:"enclave"`
	}
	var children []childInfo
	if s.treeManager != nil {
		for id, conn := range s.treeManager.Children() {
			children = append(children, childInfo{ID: id, Enclave: conn.RemoteEnclave()})
		}
	}

	// "attached" is always present so the response keeps one shape while a
	// transient is between parents: parent_id is omitted then, although the
	// role is still transient (#143).
	resp := map[string]interface{}{
		"node_id":  s.nodeID,
		"enclave":  s.clusterNode.Enclave(),
		"peers":    peerList,
		"attached": false,
	}
	if s.treeManager != nil {
		resp["role"] = string(s.treeManager.Role())
		resp["children"] = children
		if parent := s.treeManager.Parent(); parent != nil {
			resp["parent_id"] = parent.RemoteNodeID()
			resp["attached"] = true
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// closedStoreRetryAfterSeconds is the Retry-After a write refused by a closed
// store carries. It is the value GET /v1/stream sends for the same error.
const closedStoreRetryAfterSeconds = "5"

// refuseWriteToClosedStore answers a write that reached the node after
// ClusterNode.Stop closed its store: a request that outlived the shutdown
// drain, or a peer message on a connection not yet closed (#177). Nothing
// was stored. The node is stopping, not broken, so the answer is 503 and
// not 500.
func refuseWriteToClosedStore(w http.ResponseWriter) {
	w.Header().Set("Retry-After", closedStoreRetryAfterSeconds)
	http.Error(w, "Node is shutting down; the write was not stored", http.StatusServiceUnavailable)
}

func (s *HTTPServer) putHandler(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]
	if err := s.clusterNode.ValidateKey(key); err != nil {
		http.Error(w, err.Error(), keyRefusalStatus(err))
		return
	}

	// A PUT skips the request timeout (see isDataPut), so a slow upload is
	// cut off here instead. Nothing is stored until the body is complete.
	bodyReadDeadline := time.Now().Add(durationOrDefault(s.putBodyReadTimeout))
	if err := http.NewResponseController(w).SetReadDeadline(bodyReadDeadline); err != nil {
		logging.Warn("PUT body read deadline not set: %v", err)
	}

	// Bound reads as well as storage, including uploads without Content-Length.
	maxValueBytes := s.clusterNode.WriteLimits().MaxValueBytes
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(maxValueBytes)))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, fmt.Sprintf("%s: limit is %d bytes", cluster.ErrValueTooLarge, maxValueBytes), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		return
	}

	// From here the answer may come after a quorum wait longer than the
	// server-wide write deadline, so the response starts its own (#219).
	w = &freshWriteDeadlineWriter{
		ResponseWriter: w,
		timeout:        durationOr(s.responseWriteTimeout, defaultResponseWriteTimeout),
	}

	// TTL from header or query param
	ttl := defaultTTLSeconds
	if ttlStr := r.URL.Query().Get("ttl"); ttlStr != "" {
		if parsed, err := strconv.Atoi(ttlStr); err == nil && parsed > 0 {
			ttl = parsed
		}
	} else if ttlHeader := r.Header.Get("X-TTL"); ttlHeader != "" {
		if parsed, err := strconv.Atoi(ttlHeader); err == nil && parsed > 0 {
			ttl = parsed
		}
	}

	// Enforce TTL bounds
	if ttl < s.minTTL {
		ttl = s.minTTL
	}
	if ttl > s.maxTTL {
		ttl = s.maxTTL
	}

	// No deadline of our own: Put returns by NODE_WRITE_TIMEOUT, and a
	// fixed one shorter than that turned pending writes into 500s (#170).
	if err := s.clusterNode.Put(r.Context(), key, body, time.Duration(ttl)*time.Second); err != nil {
		if errors.Is(err, cluster.ErrValueTooLarge) || errors.Is(err, cluster.ErrKeyTooLong) {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		if errors.Is(err, cluster.ErrInvalidKey) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if errors.Is(err, storage.ErrStoreFull) {
			http.Error(w, "Node storage capacity exceeded", http.StatusInsufficientStorage)
			return
		}
		if errors.Is(err, cluster.ErrQuorumTimeout) {
			// Stored locally and offered to the enclave; quorum was not
			// confirmed before the write timeout or the request ended.
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintf(w, "Accepted (quorum pending)")
			return
		}
		if errors.Is(err, storage.ErrStoreClosed) {
			refuseWriteToClosedStore(w)
			return
		}
		http.Error(w, fmt.Sprintf("Write failed: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, "OK")
}

func (s *HTTPServer) getHandler(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]

	data, createdAt, originalTTL, exists := s.clusterNode.GetWithMetadata(key)
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	elapsed := time.Since(createdAt)
	remainingTTL := originalTTL - elapsed
	if remainingTTL < 0 {
		remainingTTL = 0
	}

	w.Header().Set("X-Created-At", createdAt.Format(time.RFC3339))
	w.Header().Set("X-Original-TTL", strconv.Itoa(int(originalTTL.Seconds())))
	w.Header().Set("X-Remaining-TTL", strconv.Itoa(int(remainingTTL.Seconds())))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	w.Write(data)
}

func (s *HTTPServer) keysHandler(w http.ResponseWriter, r *http.Request) {
	// Keys come back in lexicographic order from the store's ordered index,
	// so a request costs about its page size rather than a full keyspace
	// scan and sort (#220).
	const maxKeysLimit = storage.MaxScanPageLimit

	limit := 0
	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		if parsed, err := strconv.Atoi(limitStr); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	if limit > maxKeysLimit {
		limit = maxKeysLimit
	}

	prefix := r.URL.Query().Get("prefix")
	cursor := r.URL.Query().Get("cursor")

	scanPage := s.scanPage
	if scanPage == nil {
		scanPage = s.clusterNode.ScanPage
	}

	var keys []string
	var nextCursor string

	if limit > 0 {
		// Request limit + 1 keys to detect whether another page follows without a full scan
		keys = scanPage(prefix, cursor, limit+1)
		if len(keys) > limit {
			nextCursor = keys[limit-1]
			keys = keys[:limit]
		}
	} else {
		// Unbounded: no limit specified in query parameters, return all matching keys (#220).
		// Loop in pages of maxKeysLimit, releasing the read lock between batches so large
		// keyspaces do not stall concurrent writers. The store also frees the lock inside
		// a page that has to pass many expired keys (CLO-871).
		pageCursor := cursor
		for {
			page := scanPage(prefix, pageCursor, maxKeysLimit)
			if len(page) == 0 {
				break
			}
			keys = append(keys, page...)
			if len(page) < maxKeysLimit {
				break
			}
			pageCursor = page[len(page)-1]
		}
	}

	if keys == nil {
		keys = []string{}
	}

	resp := map[string]interface{}{
		"keys": keys,
	}
	if nextCursor != "" {
		resp["next_cursor"] = nextCursor
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *HTTPServer) verifyGossipSignature(w http.ResponseWriter, r *http.Request, body []byte) bool {
	secret := s.clusterNode.ClusterSecret()
	if secret == "" {
		return true // open mode
	}
	sig := r.Header.Get(gossip.SignatureHeader)
	if sig == "" {
		http.Error(w, "Missing signature", http.StatusForbidden)
		return false
	}
	if !gossip.VerifyBody(secret, body, sig) {
		http.Error(w, "Invalid signature", http.StatusForbidden)
		return false
	}
	return true
}

// readPeerBody reads a peer request body of at most maxBodyBytes. It answers
// 413 and counts the request when the body is longer, declared or not, and
// 400 when it cannot be read; ok is false in both cases.
func (s *HTTPServer) readPeerBody(w http.ResponseWriter, r *http.Request, maxBodyBytes int64) (body []byte, ok bool) {
	refuseOversized := func() {
		s.securityMW.RecordOversizedRequest()
		http.Error(w, fmt.Sprintf("Request body too large: limit is %d bytes", maxBodyBytes), http.StatusRequestEntityTooLarge)
	}
	if r.ContentLength > maxBodyBytes {
		refuseOversized()
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			refuseOversized()
			return nil, false
		}
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		return nil, false
	}
	return body, true
}

func (s *HTTPServer) gossipHandler(w http.ResponseWriter, r *http.Request) {
	// The body limit follows the value and key limits, so a body too long to
	// hold a message this node would accept is refused before it is read in
	// full or parsed (#177).
	body, ok := s.readPeerBody(w, r, s.clusterNode.WriteLimits().MaxGossipBodyBytes())
	if !ok {
		return
	}

	if !s.verifyGossipSignature(w, r, body) {
		return
	}

	var simpleMsg gossip.SimpleMessage
	if err := json.Unmarshal(body, &simpleMsg); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	gossipMsg := simpleMsg.ToMessage()

	if err := s.clusterNode.HandleGossipMessage(gossipMsg); err != nil {
		if errors.Is(err, cluster.ErrValueTooLarge) || errors.Is(err, cluster.ErrKeyTooLong) {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		if errors.Is(err, cluster.ErrMalformedMessage) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if errors.Is(err, storage.ErrStoreClosed) {
			refuseWriteToClosedStore(w)
			return
		}
		http.Error(w, fmt.Sprintf("Gossip error: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"success": true})
}

func (s *HTTPServer) bootstrapHandler(w http.ResponseWriter, r *http.Request) {
	// Only roots answer bootstrap requests. On the public network a node is
	// a root iff its advertised address is in the current signed omega list
	// (see resolveOmegaBootstrap). On private networks no one is a root
	// under this gate — peer discovery is driven by NODE_PEERS directly.
	if s.network == "public" && !s.clusterNode.IsRoot() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		json.NewEncoder(w).Encode(map[string]string{"error": "not a bootstrap root"})
		return
	}

	// A bootstrap request is one peer record and nothing else (#177).
	body, ok := s.readPeerBody(w, r, cluster.GossipEnvelopeBytes)
	if !ok {
		return
	}

	if !s.verifyGossipSignature(w, r, body) {
		return
	}

	var req gossip.BootstrapRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// A malformed peer record is refused as it is in a SYNC (#211).
	if err := s.clusterNode.ValidateBootstrapRequest(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	resp := s.clusterNode.HandleBootstrap(&req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// clusterPeerer adapts *cluster.ClusterNode to the tree.Peerer interface.
// ClusterNode.Topology already returns the full peer list with enclave
// metadata; this just renames the method to match what tree wants.
type clusterPeerer struct{ cn *cluster.ClusterNode }

func (c clusterPeerer) GetPeers() []*gossip.Node { return c.cn.Topology() }

// wsHandler accepts an incoming substrate-transient WebSocket attachment.
// The first non-control frame must be a hello. After that the child may
// send topology frames, which are dispatched to
// clusterNode.HandleGossipMessage; PUT and ACK frames from a child are
// dropped. Writes flow down the pipe only (tree.Manager.BroadcastToChildren).
//
// All routing decisions are driven by treeManager.HandleHello — if the
// substrate is at capacity or attachments are disabled, the manager sends
// a goodbye-with-alternatives and closes the connection itself. A hello
// under a node ID that another connection holds replaces that connection.
//
// ws.Handler is cheap to build per request: it shares one upgrader (#178).
func (s *HTTPServer) wsHandler(w http.ResponseWriter, r *http.Request) {
	if s.treeManager == nil || !s.treeManager.IsInboundCapable() {
		// Transient nodes don't accept inbound; refuse with 404 to
		// avoid leaking the role to scanners.
		http.NotFound(w, r)
		return
	}
	wsHandler := ws.Handler(s.clusterNode.ClusterSecret(), nil, func(conn *ws.Connection) {
		s.bindWSConnection(conn)
	})
	wsHandler.ServeHTTP(w, r)
}

// describeHelloDecodeError says what was wrong with a hello without quoting
// the hello. The decoder's own message for a number that does not fit its
// field repeats the number as sent, which can be as long as a frame; the log
// line names the field and the type it should hold and nothing the peer
// chose.
func describeHelloDecodeError(err error) string {
	var typeError *json.UnmarshalTypeError
	if errors.As(err, &typeError) && typeError.Field != "" {
		return fmt.Sprintf("field %s does not hold a value of type %s", typeError.Field, typeError.Type)
	}
	return "the payload is not a hello object"
}

// bindWSConnection sets up the gossip dispatch on a freshly accepted child
// connection and hands the connection to the tree manager, which owns it from
// then on: it closes the connection if no hello arrives in time or when the
// node shuts down, and Stop waits for its goroutines (#142). Once HandleHello
// accepts the child the manager also runs the ping/pong heartbeat on it, so a
// child that goes silent is dropped within ws.SilentPeerTimeout (#140).
// Called from ws.Handler's onAccept, before the read loop starts.
func (s *HTTPServer) bindWSConnection(conn *ws.Connection) {
	// Hello handler: install the gossip dispatch only after a valid hello
	// arrives. Until then ignore everything (matches the TS reference's
	// gate at handleUpgrade attachment handler). Only the first hello that
	// decodes is processed, and later ones are ignored (#178): the read
	// loop runs handlers one at a time, so the flag needs no lock, and
	// helloReceived is closed once. HandleHello refuses an empty node ID
	// and closes the connection the same way a hello that does not decode
	// is closed here, and it ignores a repeated hello on its own account.
	helloReceived := make(chan struct{})
	helloSeen := false

	conn.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
		if msg.Type != ws.AttachmentTypeHello || helloSeen {
			return
		}
		var h ws.HelloPayload
		if err := json.Unmarshal(msg.Payload, &h); err != nil {
			logging.Warn("WS attach: hello decode failed: %s", describeHelloDecodeError(err))
			conn.Close(1003, "bad hello")
			return
		}
		helloSeen = true
		close(helloReceived)
		if !s.treeManager.HandleHello(conn, &h) {
			// Not a child. HandleHello has either sent a goodbye with
			// alternatives and scheduled the close (at capacity), or closed
			// the connection itself (empty node ID, shutting down). Bail.
			return
		}
		// Dispatch the child's topology frames into the cluster handler. A
		// child sends no replication traffic up the pipe: its PUT and ACK
		// frames are dropped here, whatever enclave it declared and whatever
		// envelope carried them (#173). Its own writes and ACKs use HTTP
		// gossip.
		conn.OnMessage(func(gmsg *gossip.Message) {
			if !tree.AcceptFromChild(gmsg.Type) {
				logging.Debug("WS gossip handler: dropped %s from child %s (enclave %s): a child may send topology frames only",
					gmsg.Type, conn.RemoteNodeID(), conn.RemoteEnclave())
				return
			}
			if err := s.clusterNode.HandleGossipMessage(gmsg); err != nil {
				logging.Debug("WS gossip handler: %v", err)
			}
		})
	})

	// The manager closes the connection if hello never arrives within its
	// hello timeout (30s, the TS reference's silent-attachment ceiling).
	s.treeManager.AdoptInbound(conn, helloReceived)
}
