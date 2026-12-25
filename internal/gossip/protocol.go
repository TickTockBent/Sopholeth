package gossip

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"sopholeth/internal/endpoint"
	"sopholeth/internal/logging"
)

// clusterMetrics tracks gossip protocol health for Prometheus.
type clusterMetrics struct {
	peersActive   prometheus.Gauge
	peerEvictions prometheus.Counter
	peerJoins     prometheus.Counter
	pingFailures  prometheus.Counter
	// peerRetirements counts peers removed because another ID answered a
	// matched PONG at the same address (#213).
	peerRetirements prometheus.Counter
	// dedupCapacityEvictions counts unexpired message IDs dropped because the
	// dedup cache was full. A rising count means the duplicate window is
	// shorter than seenMessageTTL under the current message rate.
	dedupCapacityEvictions prometheus.Counter
}

var (
	sharedMetrics     *clusterMetrics
	sharedMetricsOnce sync.Once
)

func newClusterMetrics() *clusterMetrics {
	sharedMetricsOnce.Do(func() {
		sharedMetrics = &clusterMetrics{
			peersActive: prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "gossip_peers_active",
				Help: "Current number of active peers in the gossip protocol",
			}),
			peerEvictions: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "gossip_peer_evictions_total",
				Help: "Total number of peers evicted due to consecutive ping failures",
			}),
			peerJoins: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "gossip_peer_joins_total",
				Help: "Total number of peers added (initial join or rejoin after eviction)",
			}),
			pingFailures: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "gossip_ping_failures_total",
				Help: "Total number of failed health checks: PINGs that could not be sent or got no matching PONG",
			}),
			peerRetirements: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "gossip_peer_retirements_total",
				Help: "Total number of peer IDs retired because a different ID answered a matched PONG at the same address",
			}),
			dedupCapacityEvictions: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "gossip_dedup_capacity_evictions_total",
				Help: "Total number of unexpired message IDs dropped from the full dedup cache to make room for newer ones",
			}),
		}
		prometheus.MustRegister(sharedMetrics.peersActive, sharedMetrics.peerEvictions, sharedMetrics.peerJoins, sharedMetrics.pingFailures, sharedMetrics.peerRetirements, sharedMetrics.dedupCapacityEvictions)
	})
	return sharedMetrics
}

type NodeID string

type Node struct {
	ID         NodeID `json:"id"`
	Address    string `json:"address"`
	Port       int    `json:"port"`      // Gossip port
	HTTPPort   int    `json:"http_port"` // HTTP API port
	HTTPOrigin string `json:"http_origin,omitempty"`
	Enclave    string `json:"enclave"` // Replication boundary (default: "default")
	// Inbound is the node's own claim that it accepts WebSocket children:
	// "true", "false", or empty when unknown (older builds do not send it).
	// Routing metadata like Address, not a credential; a false claim only
	// costs a transient one failed dial (#175).
	Inbound string `json:"inbound,omitempty"`
}

func (n *Node) String() string {
	return fmt.Sprintf("%s@%s:%d", n.ID, n.Address, n.Port)
}

// Origin is a routing address, not a membership credential. An explicit HTTPS
// origin must never be replaced by an inferred http://address:port URL.
func (n *Node) Origin() (string, error) {
	if n.HTTPOrigin != "" {
		return endpoint.Normalize(n.HTTPOrigin)
	}
	return endpoint.Normalize(net.JoinHostPort(n.Address, strconv.Itoa(n.HTTPPort)))
}

type Message struct {
	Type      MessageType `json:"type"`
	From      NodeID      `json:"from"`
	To        NodeID      `json:"to,omitempty"`
	Key       string      `json:"key,omitempty"`
	Data      []byte      `json:"data,omitempty"`
	TTL       int         `json:"ttl,omitempty"`
	Timestamp time.Time   `json:"timestamp"`
	MessageID string      `json:"message_id"`
	// Hops counts how many times a PUT has been forwarded: 0 from the
	// originator, the received value plus one on each forward. A node stops
	// forwarding at MaxForwardHops (#152).
	Hops int `json:"hops,omitempty"`
	// InReplyTo is set on a PONG to the MessageID of the PING it answers, so
	// the pinger can match the reply to its outstanding probe (#213).
	InReplyTo string `json:"in_reply_to,omitempty"`
	// Peer information for discovery and liveness messages.
	NodeInfo *Node `json:"node_info,omitempty"`
}

// ErrWrongRecipient is returned for a message whose To names a different
// node. It usually means the sender's peer table holds a stale ID for this
// address, such as the ID this process had before a restart (#213).
var ErrWrongRecipient = errors.New("message addressed to a different node")

// ErrUnmatchedPong is returned for a PONG that does not answer this node's
// outstanding PING to that sender.
var ErrUnmatchedPong = errors.New("PONG does not answer an outstanding PING")

// AddressedElsewhere reports whether msg names a recipient other than localID.
// A message without To is addressed to whoever receives it.
func AddressedElsewhere(msg *Message, localID NodeID) bool {
	return msg.To != "" && msg.To != localID
}

type MessageType string

const (
	MessageTypePut         MessageType = "PUT"
	MessageTypeGet         MessageType = "GET"
	MessageTypePing        MessageType = "PING"
	MessageTypePong        MessageType = "PONG"
	MessageTypeSync        MessageType = "SYNC" // One-way peer announcement, including replies.
	MessageTypeSyncRequest MessageType = "SYNC_REQUEST"
	MessageTypeAck         MessageType = "ACK"
)

// MaxPingFailures is the number of consecutive failed health checks before
// a peer is evicted from the peer list. With a 30-second ping interval this
// means a peer is removed after ~90 seconds of unreachability. An evicted
// peer returns when it bootstraps again, or when a neighbour that still
// reaches it names it in the answer to a topology request (see
// performTopologySync).
//
// A health check passes only when the peer answers with a PONG that names
// the PING's MessageID (#213). A PING that was delivered but not answered by
// the next round counts as a failure, as does a PING that could not be sent.
// A PING the peer refused with 429 is neither: see pingPeer (CLO-874).
const MaxPingFailures = 3

// FanoutThreshold is the enclave peer count above which gossip switches from
// full broadcast (O(N)) to probabilistic fanout (O(√N) per hop). Below this
// threshold, every enclave peer receives each message directly.
const FanoutThreshold = 10

// MaxForwardHops is the hop count at which a node stops forwarding a PUT
// (#152). It still stores and ACKs the copy. With asynchronous delivery a
// node is often first reached along a long fast path, so a wave can run past
// 8 hops in large enclaves, but a copy stopped at the limit is still stored
// and its targets are reached by other paths: in simulation (12 to 1000
// nodes, exponential link latencies) the limit made no measurable difference
// to coverage. It bounds how far any copy can travel, so every
// copy of a message is gone from the mesh within
// (MaxForwardHops+1) * (DefaultMaxSendAge+DefaultSendTimeout) of the write,
// measured on each sender's own clock, even when the dedup cache is full.
const MaxForwardHops = 8

// seenMessageTTL is how long a message ID stays in the dedup cache. It covers
// the longest time any copy can stay in the mesh (see MaxForwardHops), so a
// late copy finds its ID still present and is neither stored nor forwarded a
// second time (#152). The cache cap still bounds memory: under pressure the
// effective window is shorter, and the hop limit is then the bound.
const seenMessageTTL = (MaxForwardHops + 1) * (DefaultMaxSendAge + DefaultSendTimeout)

// maxSeenMessages caps the dedup cache to prevent unbounded growth under
// sustained high write throughput between cleanup cycles.
const maxSeenMessages = 100000

type Protocol struct {
	localNode         *Node
	peers             map[NodeID]*Node
	peerFailures      map[NodeID]int         // consecutive ping failures per peer
	pendingProbes     map[NodeID]string      // MessageID of the unanswered PING per peer
	rootBindings      map[NodeID]PeerBinding // last verified root routes, independent of role expiry
	peersMutex        sync.RWMutex
	replicationFactor int
	clusterSecret     string
	messageHandler    func(*Message) error
	transport         Transport
	bootstrapClient   *http.Client // verified once in NewProtocol/ConfigureBootstrap
	checkSeed         func(string, []*Node) error
	topologyTicker    *time.Ticker
	// Topology ticks left until the next periodic repair request (#165).
	// Guarded by peersMutex.
	ticksUntilTopologyRepair int
	stopChan                 chan struct{}
	metrics                  *clusterMetrics // nil in tests (skip metrics)
	seenMessages             *seenCache      // dedup cache of recent message IDs, guarded by seenMutex
	seenMutex                sync.Mutex
	dispatcher               *sendDispatcher // bounded async delivery for PUT, forward and ACK

	// Shutdown state. stopContext ends when Stop begins; every background
	// goroutine sends under it. lifecycleMutex guards stopped and makes
	// spawn's background.Add exclusive with Stop's background.Wait.
	stopContext    context.Context
	cancelStop     context.CancelFunc
	stopOnce       sync.Once
	stopError      error
	lifecycleMutex sync.Mutex
	stopped        bool
	background     sync.WaitGroup
}

type Transport interface {
	Start(ctx context.Context) error
	Stop() error
	Send(ctx context.Context, node *Node, msg *Message) error
	SetMessageHandler(handler func(*Message) error)
}

// ConfigureBootstrap installs optional transport and signed-root checks before
// Start. Peer referrals remain ordinary routing information, not credentials.
// The client is verified here, once, and the verified copy is reused for every
// bootstrap request (#285). A client that disables certificate or hostname
// verification, or uses a custom TLS dialer, is rejected with an error and
// nothing is changed. nil uses a private transport with the system CA store.
func (p *Protocol) ConfigureBootstrap(client *http.Client, check func(string, []*Node) error) error {
	verifiedClient, err := newBootstrapClient(client)
	if err != nil {
		return err
	}
	p.bootstrapClient, p.checkSeed = verifiedClient, check
	return nil
}

func NewProtocol(localNode *Node, replicationFactor int, clusterSecret string) *Protocol {
	protocol := &Protocol{
		localNode:         localNode,
		peers:             make(map[NodeID]*Node),
		peerFailures:      make(map[NodeID]int),
		pendingProbes:     make(map[NodeID]string),
		replicationFactor: replicationFactor,
		clusterSecret:     clusterSecret,
		stopChan:          make(chan struct{}),
		seenMessages:      newSeenCache(maxSeenMessages, seenMessageTTL, time.Now),
		// A random first delay spreads the nodes of a mesh over the
		// interval, so they do not all ask in the same tick.
		ticksUntilTopologyRepair: 1 + rand.Intn(topologyRepairIntervalTicks),
	}
	protocol.stopContext, protocol.cancelStop = context.WithCancel(context.Background())
	defaultBootstrapClient, err := newBootstrapClient(nil)
	if err != nil {
		// A client without a transport gets a fresh default transport,
		// which always passes verification.
		panic(fmt.Sprintf("gossip: default bootstrap client failed verification: %v", err))
	}
	protocol.bootstrapClient = defaultBootstrapClient
	protocol.setSendLimits(defaultSendLimits())
	return protocol
}

// setSendLimits replaces the outbound dispatcher. Call it only before any
// message is queued (construction and tests).
func (p *Protocol) setSendLimits(limits sendLimits) {
	p.dispatcher = newSendDispatcher(p.localNode.ID, func() Transport { return p.transport }, limits)
}

// EnableMetrics registers Prometheus metrics for cluster health monitoring.
// Call this once during production startup. Tests skip this to avoid
// duplicate metric registration across parallel test runs.
func (p *Protocol) EnableMetrics() {
	p.metrics = newClusterMetrics()
	p.dispatcher.metrics = newSendMetrics()
}

func (p *Protocol) SetTransport(transport Transport) {
	p.transport = transport
	// Always use protocol's handleMessage which will delegate to app handler
	transport.SetMessageHandler(p.handleMessage)
}

func (p *Protocol) Start(ctx context.Context) error {
	if p.transport == nil {
		return fmt.Errorf("transport not set")
	}

	if err := p.transport.Start(ctx); err != nil {
		return fmt.Errorf("failed to start transport: %w", err)
	}

	// Create ticker before goroutine to avoid data race with Stop()
	p.topologyTicker = time.NewTicker(30 * time.Second)

	// Periodic health checks and topology synchronization end when ctx does
	// or when the protocol stops, whichever is first.
	runContext, cancelRun := context.WithCancel(ctx)
	context.AfterFunc(p.stopContext, cancelRun)
	p.spawn(func() { p.startHealthCheck(runContext) })
	p.spawn(func() { p.startTopologySync(runContext) })

	logging.Info("[%s] Gossip protocol started", p.localNode.ID)
	return nil
}

// spawn runs task on a goroutine that Stop waits for. Once Stop has begun it
// runs nothing and reports false.
func (p *Protocol) spawn(task func()) bool {
	p.lifecycleMutex.Lock()
	defer p.lifecycleMutex.Unlock()
	if p.stopped {
		return false
	}
	p.background.Add(1)
	go func() {
		defer p.background.Done()
		task()
	}()
	return true
}

// Stop ends the protocol's background work and returns once it has all
// exited: the health check, topology synchronization, peer announcements
// with their retries, and the send dispatcher's workers. Sends in flight are
// cancelled and queued ones discarded. A second call does nothing and
// returns the first call's result.
func (p *Protocol) Stop() error {
	p.stopOnce.Do(func() {
		p.lifecycleMutex.Lock()
		p.stopped = true
		p.lifecycleMutex.Unlock()

		p.cancelStop()
		close(p.stopChan)
		if p.topologyTicker != nil {
			p.topologyTicker.Stop()
		}
		// Abort in-flight gossip sends and discard queued ones.
		p.dispatcher.stop()
		p.background.Wait()

		if p.transport != nil {
			p.stopError = p.transport.Stop()
		}
	})
	return p.stopError
}

// addPeer accepts new peers and unchanged advertisements. Unsigned referrals
// cannot move an established peer or contradict a signed root binding, even
// when that root has not joined (or has been evicted).
func (p *Protocol) addPeer(node *Node) bool {
	if node == nil || node.ID == "" {
		return false
	}
	if node.ID == p.localNode.ID {
		logging.Warn("[%s] addPeer rejected: attempted to add self (%s) — caller likely missing a self-filter",
			p.localNode.ID, node.ID)
		return false
	}

	peerCopy := *node
	if peerCopy.Enclave == "" {
		peerCopy.Enclave = "default"
	}
	origin, err := peerCopy.Origin()
	if err != nil {
		return false
	}
	binding := PeerBinding{Origin: origin, Enclave: peerCopy.Enclave}
	p.peersMutex.Lock()
	if root, pinned := p.rootBindings[node.ID]; pinned && root != binding {
		p.peersMutex.Unlock()
		logging.Warn("[%s] Rejected peer %s: advertisement conflicts with signed root", p.localNode.ID, node.ID)
		return false
	}
	if existing := p.peers[node.ID]; existing != nil {
		existingOrigin, _ := existing.Origin()
		matches := existingOrigin == origin && existing.Enclave == peerCopy.Enclave
		// A record first learned from an older build has no inbound claim;
		// take one from a later advertisement of the same route. A known
		// claim is not overwritten, since relays may carry stale copies.
		// Replace rather than mutate: callers holding a GetPeers snapshot
		// read *Node fields without peersMutex (same rule as SetRootBindings).
		if matches && existing.Inbound == "" && peerCopy.Inbound != "" {
			updated := *existing
			updated.Inbound = peerCopy.Inbound
			p.peers[node.ID] = &updated
		}
		p.peersMutex.Unlock()
		if !matches {
			logging.Warn("[%s] Rejected peer %s: advertisement changes established route or enclave", p.localNode.ID, node.ID)
		}
		return matches
	}
	p.peers[node.ID] = &peerCopy
	delete(p.peerFailures, node.ID) // reset failure counter on (re-)add
	delete(p.pendingProbes, node.ID)
	peerCount := len(p.peers)
	p.peersMutex.Unlock()

	if p.metrics != nil {
		p.metrics.peersActive.Set(float64(peerCount))
		p.metrics.peerJoins.Inc()
	}
	return true
}

func (p *Protocol) removePeer(nodeID NodeID) {
	p.peersMutex.Lock()
	delete(p.peers, nodeID)
	delete(p.peerFailures, nodeID)
	delete(p.pendingProbes, nodeID)
	// Under peersMutex so no message can be queued for a peer that is gone.
	p.dispatcher.removePeer(nodeID)
	peerCount := len(p.peers)
	p.peersMutex.Unlock()

	if p.metrics != nil {
		p.metrics.peersActive.Set(float64(peerCount))
	}
}

func (p *Protocol) getPeers() []*Node {
	p.peersMutex.RLock()
	defer p.peersMutex.RUnlock()

	peers := make([]*Node, 0, len(p.peers))
	for _, peer := range p.peers {
		peers = append(peers, peer)
	}
	return peers
}

func (p *Protocol) handleMessage(msg *Message) error {
	if AddressedElsewhere(msg, p.localNode.ID) {
		return fmt.Errorf("%w: %s for %s received by %s", ErrWrongRecipient, msg.Type, msg.To, p.localNode.ID)
	}
	// Handle protocol-level messages first
	switch msg.Type {
	case MessageTypePing:
		return p.handlePing(msg)
	case MessageTypePong:
		return p.handlePong(msg)
	case MessageTypeSync, MessageTypeSyncRequest:
		return p.handleSync(msg)
	case MessageTypePut, MessageTypeAck:
		// Application-level messages - pass to handler
		if p.messageHandler != nil {
			return p.messageHandler(msg)
		}
		return nil
	default:
		// Unknown message type
		if p.messageHandler != nil {
			return p.messageHandler(msg)
		}
	}
	return nil
}

// handlePing answers a PING with a PONG that names it in InReplyTo. A PING
// addressed to another ID never reaches here (handleMessage rejects it), so
// answering proves to the pinger that this ID is the one at the address it
// pinged. A sender missing from the peer table gets no PONG: there is no
// route to send one on, and a PING carries none. Instead the next topology
// tick asks a peer for its peer list (#165). The sender lists this node, so
// it is a peer this node evicted or never learned, and a neighbour that
// reaches it will name it. The PING itself adds no peer, and however many
// arrive, the node sends at most one request per tick.
//
// The PONG is queued on the send dispatcher, not sent inline, so answering a
// PING never holds the inbound gossip handler on the network (CLO-718).
func (p *Protocol) handlePing(msg *Message) error {
	pong := &Message{
		Type:      MessageTypePong,
		From:      p.localNode.ID,
		To:        msg.From,
		Timestamp: time.Now(),
		MessageID: NewMessageID(),
		InReplyTo: msg.MessageID,
		NodeInfo:  p.localNode, // Include our identity and enclave membership
	}

	if !p.QueueToPeer(msg.From, pong) && msg.From != p.localNode.ID {
		p.peersMutex.Lock()
		p.ticksUntilTopologyRepair = 1
		p.peersMutex.Unlock()
	}
	return nil
}

// handlePong clears a peer's failures only when the PONG answers the PING
// outstanding for that peer (#213). An unsolicited, stale or uncorrelated
// PONG changes nothing.
//
// A matched PONG proves which ID answers at the peer's address, so any other
// ID in the peer table with the same address is stale (typically the ID the
// same process had before a restart) and is retired. This establishes which
// protocol handle answered, not who operates it; joining stays open.
func (p *Protocol) handlePong(msg *Message) error {
	if msg.NodeInfo != nil && msg.NodeInfo.ID != msg.From {
		return fmt.Errorf("PONG node ID does not match sender")
	}
	p.peersMutex.Lock()
	probeID, outstanding := p.pendingProbes[msg.From]
	peer := p.peers[msg.From]
	if !outstanding || peer == nil || msg.InReplyTo == "" || msg.InReplyTo != probeID {
		p.peersMutex.Unlock()
		return fmt.Errorf("%w: from %s", ErrUnmatchedPong, msg.From)
	}
	// PONG is only a liveness proof. It cannot update routing or enclave data.
	delete(p.pendingProbes, msg.From)
	delete(p.peerFailures, msg.From)
	var staleIDs []NodeID
	if origin, err := peer.Origin(); err == nil {
		for otherID, other := range p.peers {
			if otherID == msg.From {
				continue
			}
			if otherOrigin, err := other.Origin(); err == nil && otherOrigin == origin {
				staleIDs = append(staleIDs, otherID)
			}
		}
	}
	p.peersMutex.Unlock()

	for _, staleID := range staleIDs {
		p.removePeer(staleID)
		if p.metrics != nil {
			p.metrics.peerRetirements.Inc()
		}
		logging.Info("[%s] Retired peer %s: %s answered at the same address", p.localNode.ID, staleID, msg.From)
	}
	return nil
}

func (p *Protocol) handleSync(msg *Message) error {
	logging.Debug("[%s] Received SYNC message from %s", p.localNode.ID, msg.From)

	// SYNC messages carry information about a node (either the sender
	// introducing itself, or a peer propagating knowledge of a third node).
	if msg.NodeInfo != nil {
		// Don't add ourselves as a peer
		if msg.NodeInfo.ID == p.localNode.ID {
			return nil
		}

		if !p.addPeer(msg.NodeInfo) {
			return fmt.Errorf("rejected peer advertisement for %s", msg.NodeInfo.ID)
		}
	} else {
		logging.Debug("[%s] SYNC message from %s has no NodeInfo", p.localNode.ID, msg.From)
	}

	// Only explicit requests solicit a peer list. A SYNC announcing the
	// responder itself also has NodeInfo.ID == From, so that equality alone
	// cannot distinguish a request from a reply and creates a reply loop.
	if msg.Type == MessageTypeSyncRequest && msg.NodeInfo != nil && msg.NodeInfo.ID == msg.From {
		p.respondWithPeerList(msg.From)
	}

	return nil
}

// respondWithPeerList sends a SYNC message for each known peer (including
// ourselves) to the given node. This propagates peer knowledge transitively:
// if A knows B and C, but D only knows A, D will learn about B and C when
// A responds to D's SYNC_REQUEST. These SYNC announcements never solicit replies.
//
// A peer whose last health check failed is left out. With periodic repair
// requests (#165) a node that has just evicted a dead peer would otherwise
// learn it again from a neighbour that has not evicted it yet, and pass it
// on in turn. With rounds on schedule, every node has recorded a failure
// for a dead peer before any node evicts it, so a dead peer is no longer
// announced by the time anyone could re-learn it.
//
// The announcements are queued on the send dispatcher, so a SYNC_REQUEST
// returns without waiting on the requester (CLO-718). They share the
// requester's bounded queue, and any beyond its depth are dropped and counted.
func (p *Protocol) respondWithPeerList(targetID NodeID) {
	p.peersMutex.RLock()
	if _, exists := p.peers[targetID]; !exists {
		p.peersMutex.RUnlock()
		return
	}
	// Snapshot the peer list while holding the lock
	peers := make([]*Node, 0, len(p.peers))
	for _, peer := range p.peers {
		if p.peerFailures[peer.ID] > 0 {
			continue
		}
		peers = append(peers, peer)
	}
	p.peersMutex.RUnlock()

	// Send a SYNC for each peer we know about (including ourselves)
	allNodes := append(peers, p.localNode)
	for _, node := range allNodes {
		// Don't tell the target about itself
		if node.ID == targetID {
			continue
		}

		syncMsg := &Message{
			Type:      MessageTypeSync,
			From:      p.localNode.ID,
			Timestamp: time.Now(),
			MessageID: NewMessageID(),
			NodeInfo:  node,
		}

		if !p.QueueToPeer(targetID, syncMsg) {
			return // the requester left the peer table
		}
	}
}

// peerPingInterval is the time between rounds of PINGs to every peer.
const peerPingInterval = 30 * time.Second

func (p *Protocol) startHealthCheck(ctx context.Context) {
	ticker := time.NewTicker(peerPingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-p.stopChan:
			return
		case <-ticker.C:
			p.pingPeers(ctx)
			p.cleanupSeenMessages()
		}
	}
}

// maxConcurrentPings caps the PINGs in flight during one health-check round.
// Sending them one at a time let six or more unanswering peers, each holding
// the 5s send timeout, stretch a round past the 30s tick (CLO-718).
const maxConcurrentPings = 16

// pingPeers runs one health-check round. Each peer's PING gets a fresh
// MessageID that its PONG must echo. A round counts at most one failure per
// peer: the previous PING went unanswered, or this one could not be sent.
// The previous PING is only judged now, a full interval after it was sent,
// so a PONG that arrives asynchronously is not counted as missing.
//
// Up to maxConcurrentPings PINGs are sent at once, so dead peers delay a
// round by about one send timeout per maxConcurrentPings of them. The round
// ends early if ctx is cancelled or the protocol is stopped.
func (p *Protocol) pingPeers(ctx context.Context) {
	roundCtx, cancelRound := context.WithCancel(ctx)
	defer cancelRound()
	stopWatcherDone := make(chan struct{})
	defer close(stopWatcherDone)
	go func() {
		select {
		case <-p.stopChan:
			cancelRound()
		case <-stopWatcherDone:
		}
	}()

	var (
		pingSlots      = make(chan struct{}, maxConcurrentPings)
		pingWorkers    sync.WaitGroup
		evictionsMutex sync.Mutex
		evictions      []NodeID
	)
	for _, peer := range p.getPeers() {
		select {
		case pingSlots <- struct{}{}:
		case <-roundCtx.Done():
		}
		if roundCtx.Err() != nil {
			break
		}
		pingWorkers.Add(1)
		go func(peer *Node) {
			defer pingWorkers.Done()
			defer func() { <-pingSlots }()
			if p.pingPeer(roundCtx, peer) {
				evictionsMutex.Lock()
				evictions = append(evictions, peer.ID)
				evictionsMutex.Unlock()
			}
		}(peer)
	}
	pingWorkers.Wait()

	for _, id := range evictions {
		p.removePeer(id)
		if p.metrics != nil {
			p.metrics.peerEvictions.Inc()
		}
		logging.Info("[%s] Evicted peer %s after %d consecutive ping failures",
			p.localNode.ID, id, MaxPingFailures)
	}
}

// pingPeer sends one health-check PING to peer and reports whether the peer
// has now reached MaxPingFailures and should be evicted.
//
// A PING refused with 429 (ErrPeerRateLimited) is no check at all (CLO-874).
// The peer's address answered, so the send is not counted as a failure: a
// peer that refuses this node's gossip because it is busy must not be
// evicted for it. But a 429 is not a PONG either, and does not show which ID
// answers at that address, so the failure counter is left as it is and only
// a matched PONG resets it (#213). The probe is withdrawn, so the next round
// does not count it as unanswered. A failure already owed for the previous
// round's unanswered PING is still counted and can still evict.
func (p *Protocol) pingPeer(ctx context.Context, peer *Node) bool {
	ping := &Message{
		Type:      MessageTypePing,
		From:      p.localNode.ID,
		To:        peer.ID,
		Timestamp: time.Now(),
		MessageID: NewMessageID(),
	}

	// Record the probe before sending: the PONG can arrive before Send
	// returns. A missed probe is counted first, so a PONG that arrives
	// during Send still clears it.
	p.peersMutex.Lock()
	if p.peers[peer.ID] == nil {
		p.peersMutex.Unlock()
		return false // removed since the snapshot, e.g. retired by a PONG
	}
	_, previousUnanswered := p.pendingProbes[peer.ID]
	if previousUnanswered {
		p.peerFailures[peer.ID]++
	}
	p.pendingProbes[peer.ID] = ping.MessageID
	p.peersMutex.Unlock()

	sendErr := p.transport.Send(ctx, peer, ping)
	if sendErr != nil && ctx.Err() != nil {
		// The round was cancelled (shutdown), not the peer failing. Withdraw
		// the probe without counting a failure.
		p.peersMutex.Lock()
		if p.pendingProbes[peer.ID] == ping.MessageID {
			delete(p.pendingProbes, peer.ID)
		}
		p.peersMutex.Unlock()
		return false
	}

	// A rate-limited PING was not delivered, and is not a failed send.
	rateLimited := errors.Is(sendErr, ErrPeerRateLimited)
	sendFailed := sendErr != nil && !rateLimited

	p.peersMutex.Lock()
	if p.peers[peer.ID] == nil {
		p.peersMutex.Unlock()
		return false // retired or evicted while the PING was in flight
	}
	if sendErr != nil {
		// No PONG can answer a PING that was not delivered.
		if p.pendingProbes[peer.ID] == ping.MessageID {
			delete(p.pendingProbes, peer.ID)
		}
		if sendFailed && !previousUnanswered {
			p.peerFailures[peer.ID]++
		}
	}
	failures := p.peerFailures[peer.ID]
	p.peersMutex.Unlock()

	if rateLimited {
		logging.Debug("[%s] Ping to peer %s was rate limited; not counted as a health check (%d/%d): %v",
			p.localNode.ID, peer.ID, failures, MaxPingFailures, sendErr)
	}
	if !previousUnanswered && !sendFailed {
		return false
	}
	if p.metrics != nil {
		p.metrics.pingFailures.Inc()
	}
	if sendFailed {
		logging.Warn("[%s] Ping failed for peer %s (%d/%d): %v",
			p.localNode.ID, peer.ID, failures, MaxPingFailures, sendErr)
	} else {
		logging.Warn("[%s] Ping to peer %s got no matching PONG (%d/%d)",
			p.localNode.ID, peer.ID, failures, MaxPingFailures)
	}
	return failures >= MaxPingFailures
}

func (p *Protocol) Send(ctx context.Context, node *Node, msg *Message) error {
	if p.transport == nil {
		return fmt.Errorf("transport not set")
	}
	return p.transport.Send(ctx, node, msg)
}

func (p *Protocol) Broadcast(ctx context.Context, msg *Message) error {
	if p.transport == nil {
		return fmt.Errorf("transport not set")
	}

	// Send to all known peers
	peers := p.getPeers()
	logging.Debug("[%s] Broadcasting %s message to %d peers", p.localNode.ID, msg.Type, len(peers))
	for _, peer := range peers {
		logging.Debug("[%s] Sending %s to peer %s", p.localNode.ID, msg.Type, peer.ID)
		if err := p.transport.Send(ctx, peer, msg); err != nil {
			logging.Warn("[%s] Failed to send to peer %s: %v", p.localNode.ID, peer.ID, err)
			// Continue to other peers even if one fails
		}
	}

	return nil
}

// MarkSeen records a message ID in the dedup cache. Returns true if the
// message was already seen (duplicate), false if it's new.
// When the cache is full, the single oldest ID is dropped to make room, so the
// most recent maxSeenMessages IDs are always kept (#168).
func (p *Protocol) MarkSeen(messageID string) bool {
	p.seenMutex.Lock()
	duplicate, evictedForCapacity := p.seenMessages.markSeen(messageID)
	p.seenMutex.Unlock()

	if evictedForCapacity > 0 && p.metrics != nil {
		p.metrics.dedupCapacityEvictions.Add(float64(evictedForCapacity))
	}
	return duplicate
}

// cleanupSeenMessages removes expired entries from the dedup cache.
func (p *Protocol) cleanupSeenMessages() {
	p.seenMutex.Lock()
	defer p.seenMutex.Unlock()
	p.seenMessages.cleanup()
}

// fanoutSize returns the number of peers to forward to for probabilistic gossip.
// Returns √N (rounded up, minimum 1).
func fanoutSize(peerCount int) int {
	if peerCount <= 0 {
		return 0
	}
	f := int(math.Ceil(math.Sqrt(float64(peerCount))))
	if f < 1 {
		f = 1
	}
	return f
}

// selectRandomPeers picks n random peers from the given list, excluding skipID.
func selectRandomPeers(peers []*Node, n int, skipID NodeID) []*Node {
	// Filter out the node to skip (typically the sender)
	var candidates []*Node
	for _, p := range peers {
		if p.ID != skipID {
			candidates = append(candidates, p)
		}
	}
	if len(candidates) <= n {
		return candidates
	}
	rand.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	return candidates[:n]
}

// BroadcastToEnclave queues a message for peers in the same enclave.
// For small enclaves (≤ FanoutThreshold peers), it targets every peer.
// For larger enclaves, it uses probabilistic fanout: √N random peers, which
// forward to their own √N subset. Deduplication prevents re-processing.
//
// Sends are asynchronous and bounded by the dispatcher (#212): this returns
// once the message is queued, and delivery is not tied to any caller context,
// so a slow or dead peer neither delays the caller nor other peers.
func (p *Protocol) BroadcastToEnclave(msg *Message) error {
	if p.transport == nil {
		return fmt.Errorf("transport not set")
	}

	// Mark as seen by the originator so we don't re-forward our own messages
	p.MarkSeen(msg.MessageID)

	peers := p.GetReplicationPeers()
	targets := peers
	if len(peers) > FanoutThreshold {
		targets = selectRandomPeers(peers, fanoutSize(len(peers)), "")
		logging.Debug("[%s] Fanout %s to %d/%d enclave peers (%s)", p.localNode.ID, msg.Type, len(targets), len(peers), p.localNode.Enclave)
	} else {
		logging.Debug("[%s] Broadcasting %s to %d enclave peers (%s)", p.localNode.ID, msg.Type, len(peers), p.localNode.Enclave)
	}
	for _, peer := range targets {
		p.QueueToPeer(peer.ID, msg)
	}
	return nil
}

// ForwardToEnclave is called by receiving nodes to continue probabilistic gossip.
// It queues the message for √N random enclave peers (excluding the sender),
// but only if the enclave is above the fanout threshold. For small enclaves,
// the originator already sent to everyone, so no forwarding is needed.
// Like BroadcastToEnclave it never waits on a peer (#167).
//
// A message that has already been forwarded MaxForwardHops times, or carries a
// negative count, goes no further. The forwarded copy carries Hops+1; the
// caller's message is not changed.
func (p *Protocol) ForwardToEnclave(msg *Message) {
	if msg.Hops < 0 || msg.Hops >= MaxForwardHops {
		logging.Debug("[%s] Not forwarding %s (msg %s): hop limit reached (%d)", p.localNode.ID, msg.Type, msg.MessageID, msg.Hops)
		return
	}
	peers := p.GetReplicationPeers()
	if len(peers) <= FanoutThreshold {
		return // originator already sent to all peers
	}

	targets := selectRandomPeers(peers, fanoutSize(len(peers)), msg.From)
	if len(targets) == 0 {
		return
	}

	forwarded := *msg
	forwarded.Hops = msg.Hops + 1
	logging.Debug("[%s] Forwarding %s (key: %s, hop %d) to %d enclave peers", p.localNode.ID, msg.Type, msg.Key, forwarded.Hops, len(targets))
	for _, peer := range targets {
		p.QueueToPeer(peer.ID, &forwarded)
	}
}

// QueueToPeer queues msg for asynchronous delivery to the peer with the given
// ID. It reports whether that ID is currently in the peer table; a known peer
// whose send queue is full still returns true, and the drop is counted in
// gossip_send_queue_dropped_total. It never blocks on the network.
func (p *Protocol) QueueToPeer(id NodeID, msg *Message) bool {
	p.peersMutex.RLock()
	defer p.peersMutex.RUnlock()
	peer := p.peers[id]
	if peer == nil {
		return false
	}
	p.dispatcher.enqueue(peer, msg)
	return true
}

func (p *Protocol) GetPeers() []*Node {
	return p.getPeers()
}

// GetReplicationPeers returns only peers in the same enclave as the local node.
func (p *Protocol) GetReplicationPeers() []*Node {
	p.peersMutex.RLock()
	defer p.peersMutex.RUnlock()

	var peers []*Node
	for _, peer := range p.peers {
		if peer.Enclave == p.localNode.Enclave {
			peers = append(peers, peer)
		}
	}
	return peers
}

// IsReplicationPeer reports whether id is currently in the peer table and in
// the local node's enclave, that is, whether GetReplicationPeers would list it.
// The local node is never in its own peer table, so its ID reports false.
func (p *Protocol) IsReplicationPeer(id NodeID) bool {
	p.peersMutex.RLock()
	defer p.peersMutex.RUnlock()
	peer := p.peers[id]
	return peer != nil && peer.Enclave == p.localNode.Enclave
}

// PeerFailureCount returns the number of consecutive ping failures for a peer.
func (p *Protocol) PeerFailureCount(id NodeID) int {
	p.peersMutex.RLock()
	defer p.peersMutex.RUnlock()
	return p.peerFailures[id]
}

func (p *Protocol) SetMessageHandler(handler func(*Message) error) {
	p.messageHandler = handler
}

// HandleMessage is the public entry point for processing messages
func (p *Protocol) HandleMessage(msg *Message) error {
	return p.handleMessage(msg)
}

// topologyRepairIntervalTicks is the number of 30-second topology ticks
// between two periodic repair requests from a node that is not under-peered:
// one request every five minutes (#165).
//
// The interval sets how long a pair of live nodes can stay unknown to each
// other after they evicted each other, and what the repair costs. A request
// goes to one peer and is answered with one SYNC per peer the responder
// knows, so a mesh of N nodes exchanges about N*N repair messages per
// interval against 2*N*(N-1) PINGs and PONGs per tick: about 5% more
// messages at this interval, whatever N is.
const topologyRepairIntervalTicks = 10

// startTopologySync runs one topology tick every 30 seconds.
// The ticker is created in Start() before this goroutine is launched.
func (p *Protocol) startTopologySync(ctx context.Context) {
	for {
		select {
		case <-p.topologyTicker.C:
			p.performTopologySync(ctx)
		case <-p.stopChan:
			return
		case <-ctx.Done():
			return
		}
	}
}

// performTopologySync is one topology tick. An under-peered node (fewer than
// replicationFactor-1 peers) asks every peer for its peer list on every tick.
//
// Any other node asks one randomly chosen peer every
// topologyRepairIntervalTicks ticks, and on the tick after a PING from a
// sender it does not list (#165). Without that, a node with enough peers
// never asked anyone: after a link fault long enough for two live nodes to
// evict each other, neither learned the other again, because each still had
// replicationFactor-1 other peers and nothing else announces a peer that
// has not restarted. The neighbours that still reach both nodes name them
// in their answers.
//
// The timer alone is not enough. A node that re-learns a peer which does
// not list it back gets no PONG and evicts it again after three rounds; two
// nodes on different phases of the interval could each re-learn and lose
// the other indefinitely. The PING from the first to re-learn makes the
// second ask on its next tick, so both list each other within a round.
//
// The answer is the existing one-way SYNC announcements, which never solicit
// a reply, so a repair request costs one message out and at most one per
// peer of the responder back. A re-learned peer is an ordinary new peer: it
// receives writes made from then on and nothing earlier.
func (p *Protocol) performTopologySync(ctx context.Context) {
	p.peersMutex.Lock()
	peers := make([]*Node, 0, len(p.peers))
	for _, peer := range p.peers {
		peers = append(peers, peer)
	}
	expectedPeers := p.replicationFactor - 1 // Don't count ourselves
	underPeered := len(peers) < expectedPeers
	repairDue := false
	if !underPeered && len(peers) > 0 {
		p.ticksUntilTopologyRepair--
		if p.ticksUntilTopologyRepair <= 0 {
			repairDue = true
			p.ticksUntilTopologyRepair = topologyRepairIntervalTicks
		}
	}
	p.peersMutex.Unlock()

	if !underPeered && !repairDue {
		return
	}

	// Send explicit requests; ordinary SYNC announcements never solicit replies.
	msg := &Message{
		Type:      MessageTypeSyncRequest,
		From:      p.localNode.ID,
		Timestamp: time.Now(),
		MessageID: NewMessageID(),
		NodeInfo:  p.localNode, // Include our own node info
	}

	if underPeered {
		logging.Debug("[%s] Topology sync: have %d peers, expected %d - requesting peer lists",
			p.localNode.ID, len(peers), expectedPeers)
		if err := p.Broadcast(ctx, msg); err != nil {
			logging.Warn("[%s] Failed to broadcast topology sync: %v", p.localNode.ID, err)
		}
		return
	}

	askedPeer := peers[rand.Intn(len(peers))]
	logging.Debug("[%s] Topology repair: requesting peer list from %s", p.localNode.ID, askedPeer.ID)
	if err := p.Send(ctx, askedPeer, msg); err != nil {
		// Ask another randomly chosen peer on the next tick instead of
		// waiting a whole interval.
		logging.Debug("[%s] Topology repair request to %s failed: %v", p.localNode.ID, askedPeer.ID, err)
		p.peersMutex.Lock()
		p.ticksUntilTopologyRepair = 1
		p.peersMutex.Unlock()
	}
}
