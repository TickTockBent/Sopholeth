// Package tree manages substrate-transient attachment lifecycle for
// Discovery Protocol v2.
//
// Substrate nodes (NODE_INBOUND=true) accept inbound WS attachments, register
// transients as children, and send goodbye-with-alternatives during shutdown.
//
// Transient nodes (NODE_INBOUND=false) dial a substrate's /v1/ws after HTTP
// bootstrap, send hello, parse welcome, and cache the substrate's topology as
// fallback candidates. When the parent connection drops, a three-layer reattach
// loop tries goodbye-supplied alternatives → cached topology → seed list, with
// exponential backoff between full cycles.
//
// Replication traffic crosses an attachment in one direction only: a
// substrate fans the PUTs it receives down to the children in its enclave
// (BroadcastToChildren). Nothing travels up. A transient's own writes and
// every ACK go over HTTP gossip, and a substrate drops any PUT or ACK frame a
// child sends (AcceptFromChild). Relaying a child's write up the pipe and
// routing its ACKs back down is not implemented; it is parked in #153.
package tree

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sopholeth/internal/gossip"
	"sopholeth/internal/logging"
	"sopholeth/internal/transport/ws"
)

const (
	// DefaultMaxChildren is the default cap on transient attachments per
	// substrate. 0 disables inbound attachments entirely.
	DefaultMaxChildren = 100

	// ReattachBackoffInitial is the wait before the first reattach retry.
	ReattachBackoffInitial = 5 * time.Second

	// ReattachBackoffMax caps the exponential backoff between full cycles.
	ReattachBackoffMax = 60 * time.Second

	// FirstAttemptSpread bounds the random delay before an attach loop's
	// first dial, spreading out the children of a departing substrate.
	FirstAttemptSpread = 2 * time.Second

	// CachedAltConnectTimeout is the per-attempt timeout for cached
	// welcome-topology alternatives — short because entries may be stale.
	CachedAltConnectTimeout = 5 * time.Second

	// SeedConnectTimeout is the per-attempt timeout for fresh seed-list
	// alternatives (and goodbye-supplied alternatives).
	SeedConnectTimeout = 10 * time.Second

	// CachedLayerDeadline caps the total time spent in the cached-topology
	// layer before falling through to the seed list (#108).
	CachedLayerDeadline = 30 * time.Second

	// AttachTimeout is the default timeout for the hello/welcome handshake.
	AttachTimeout = 10 * time.Second

	// redirectCloseDelay gives a rejected hello time to receive the goodbye
	// frame before the substrate hangs up the socket.
	redirectCloseDelay = 500 * time.Millisecond

	// HelloTimeout is how long an accepted inbound connection may stay
	// silent before the substrate closes it for never sending hello.
	HelloTimeout = 30 * time.Second
)

// Role identifies the resolved node role.
type Role string

const (
	RoleSubstrate Role = "substrate"
	RoleTransient Role = "transient"
)

// InboundCapability mirrors the NODE_INBOUND env var: "true" makes the node
// a substrate, "false" (default) makes it a transient.
type InboundCapability string

const (
	InboundTrue  InboundCapability = "true"
	InboundFalse InboundCapability = "false"
)

// Peerer is the subset of gossip.Protocol that Manager depends on.
// *gossip.Protocol satisfies it; tests use a fake implementation.
type Peerer interface {
	GetPeers() []*gossip.Node
}

// Dialer opens a new outbound WS attachment. Defaults to ws.ConnectToSubstrate.
// Injected to keep reattach tests fast (no need to spin up live servers for
// each cached/seed alternative).
type Dialer func(ctx context.Context, address string, port int, clusterSecret string, timeout time.Duration) (*ws.Connection, error)

// Options configures Manager construction.
type Options struct {
	Inbound       InboundCapability
	MaxChildren   int    // 0 disables inbound attachments
	ClusterSecret string // empty → open-cluster mode (no HMAC)
	Dialer        Dialer // nil → ws.ConnectToSubstrate
	// HelloTimeout bounds how long an adopted inbound connection may go
	// without a hello (AdoptInbound). 0 → HelloTimeout.
	HelloTimeout time.Duration
	// HeartbeatInterval is the ping interval of the liveness heartbeat the
	// manager starts on every attachment it completes, as substrate or as
	// transient. A peer that stops answering is dropped after
	// (ws.MaxMissedPongs + 1) intervals. 0 → ws.HeartbeatInterval, which
	// gives ws.SilentPeerTimeout (120s); tests shorten it.
	HeartbeatInterval time.Duration
}

// Manager tracks the substrate/transient tree state for one node.
//
// All public methods are safe for concurrent use. Children are tracked by
// node ID; close-of-child cleans up automatically through an AddCloseHandler
// installed during HandleHello.
//
// Goroutine ownership (#142): every goroutine the manager starts is counted
// in wg, and Stop waits for wg. That covers the reattach loop, the delayed
// close of a redirected hello, and one supervisor per connection the manager
// owns: each inbound connection handed over with AdoptInbound and each parent
// connection that completes a handshake. A supervisor closes its connection
// when the manager stops (or, for an inbound connection, when no hello
// arrives in time) and then waits for the connection's own goroutines
// (ws.Connection.Wait). So once Stop returns, no owned socket is open and no
// goroutine in the tree or WebSocket path is still running.
//
// Connection lifetime (#140): an owned connection never waits on the OS to
// notice a dead peer. Before a hello it is bounded by the hello timeout;
// after a rejected hello by redirectCloseDelay; and once attached, on either
// side, by the ping/pong heartbeat the manager starts when the handshake
// completes (HandleHello for a child, attach for a parent), which drops a
// peer that stops answering within ws.SilentPeerTimeout.
type Manager struct {
	local  *gossip.Node
	gossip Peerer
	opts   Options
	dialer Dialer

	role           Role
	inboundCapable bool

	mu               sync.Mutex
	parent           *ws.Connection
	children         map[string]*ws.Connection
	lastKnownAlts    []ws.AlternativeParent
	reattachInFlight bool
	onReattach       func(*ws.Connection)
	seedProvider     func() []string

	// Backoff between full reattach cycles: starts at backoffInitial,
	// doubles, caps at backoffMax, and each wait is jittered. Fields rather
	// than constants so tests can shorten them.
	backoffInitial time.Duration
	backoffMax     time.Duration
	jitter         func(time.Duration) time.Duration
	// firstAttemptSpread bounds a random delay before the loop's first dial,
	// so the children of a departing substrate do not all dial the same
	// alternatives at once (#175).
	firstAttemptSpread time.Duration

	// parentDispatch is the application-level gossip handler installed on
	// every parent connection (initial Attach and every successful reattach)
	// before Attach returns. Setting this up-front closes the window where
	// the substrate could push a PUT between welcome arrival and the caller
	// wiring its own OnMessage.
	parentDispatch func(*gossip.Message)

	stopOnce sync.Once
	// stopping is set under mu, and goTracked checks it under mu before
	// wg.Add, so no goroutine is added to wg once Stop has begun waiting.
	stopping   atomic.Bool
	stopCh     chan struct{}
	stopCtx    context.Context
	stopCancel context.CancelFunc
	wg         sync.WaitGroup
}

// NewManager constructs a Manager. The Inbound option resolves the role
// immediately; subsequent calls to HandleHello / Attach honor that role.
func NewManager(local *gossip.Node, peers Peerer, opts Options) *Manager {
	if opts.Dialer == nil {
		opts.Dialer = ws.ConnectToSubstrate
	}
	if opts.HelloTimeout <= 0 {
		opts.HelloTimeout = HelloTimeout
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = ws.HeartbeatInterval
	}
	stopCtx, stopCancel := context.WithCancel(context.Background())
	m := &Manager{
		local:          local,
		gossip:         peers,
		opts:           opts,
		dialer:         opts.Dialer,
		children:       make(map[string]*ws.Connection),
		stopCh:         make(chan struct{}),
		stopCtx:        stopCtx,
		stopCancel:     stopCancel,
		backoffInitial: ReattachBackoffInitial,
		backoffMax:     ReattachBackoffMax,
		jitter:         equalJitter,

		firstAttemptSpread: FirstAttemptSpread,
	}
	if opts.Inbound == InboundTrue {
		m.role = RoleSubstrate
		m.inboundCapable = true
	} else {
		m.role = RoleTransient
		m.inboundCapable = false
	}
	return m
}

// Role reports the node's resolved tree role.
func (m *Manager) Role() Role { return m.role }

// IsInboundCapable reports whether this node accepts inbound attachments.
func (m *Manager) IsInboundCapable() bool { return m.inboundCapable }

// Parent returns the active outbound substrate attachment, or nil.
func (m *Manager) Parent() *ws.Connection {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.parent
}

// ChildCount returns the number of attached transients.
func (m *Manager) ChildCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.children)
}

// HasChild reports whether nodeID is currently attached.
func (m *Manager) HasChild(nodeID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.children[nodeID]
	return ok
}

// Children returns a snapshot of the attached-children map. The returned map
// is a copy — callers may inspect freely without holding any lock.
func (m *Manager) Children() map[string]*ws.Connection {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]*ws.Connection, len(m.children))
	for k, v := range m.children {
		out[k] = v
	}
	return out
}

// SetSeedProvider wires the freshest reattach fallback. For private clusters
// snapshot NODE_PEERS; for public, close over the omega refresher's current
// signed root list. Nil disables the seed-list layer.
func (m *Manager) SetSeedProvider(fn func() []string) {
	m.mu.Lock()
	m.seedProvider = fn
	m.mu.Unlock()
}

// SetReattachCallback registers a hook fired after a successful reattach.
// The application uses this to rewire any per-connection state that isn't
// already handled by SetParentDispatch (e.g., metrics labels, logging
// scopes). Parent message dispatch itself is wired by SetParentDispatch.
func (m *Manager) SetReattachCallback(fn func(*ws.Connection)) {
	m.mu.Lock()
	m.onReattach = fn
	m.mu.Unlock()
}

// SetParentDispatch registers the gossip-message handler that Attach and
// every successful reattach install on the parent connection — wired
// inside attach() before the function returns, so the substrate's first
// post-welcome PUT can't be silently dropped by a not-yet-wired OnMessage.
// Pass nil to disable parent-side dispatch (transient still receives via
// HTTP gossip; only WS-tree fan-out is muted).
func (m *Manager) SetParentDispatch(fn func(*gossip.Message)) {
	m.mu.Lock()
	m.parentDispatch = fn
	m.mu.Unlock()
}

// HandleHello processes an incoming hello frame on a freshly-accepted child
// connection. On accept it sends a welcome with the current peer topology and
// registers a close handler that removes the child from the map, then starts
// the liveness heartbeat on the connection. On reject (capacity, attachments
// disabled) it sends a goodbye-with-alternatives and closes the connection
// shortly afterward; a rejected connection gets no heartbeat.
func (m *Manager) HandleHello(conn *ws.Connection, hello *ws.HelloPayload) bool {
	// Normalize empty enclave to "default" so the BroadcastToChildren
	// enclave filter cannot be bypassed by a hello that omits the field
	// (the filter skips children whose RemoteEnclave doesn't match the
	// local one; "" used to slip through as "any"). Matches the same
	// normalization the gossip layer applies to peer enclaves.
	if hello.Enclave == "" {
		hello.Enclave = "default"
	}
	m.mu.Lock()
	if m.stopping.Load() {
		m.mu.Unlock()
		logging.Info("Rejecting attachment from %s: shutting down", hello.NodeID)
		conn.Close(1001, "shutting down")
		return false
	}
	if m.opts.MaxChildren == 0 {
		m.mu.Unlock()
		logging.Info("Rejecting attachment from %s: attachments disabled (MaxChildren=0)", hello.NodeID)
		m.sendRedirect(conn, hello.Enclave, "at capacity")
		return false
	}
	if m.opts.MaxChildren > 0 && len(m.children) >= m.opts.MaxChildren {
		count := len(m.children)
		m.mu.Unlock()
		logging.Info("Rejecting attachment from %s: at capacity (%d/%d)", hello.NodeID, count, m.opts.MaxChildren)
		m.sendRedirect(conn, hello.Enclave, "at capacity")
		return false
	}
	m.children[hello.NodeID] = conn
	count := len(m.children)
	m.mu.Unlock()

	conn.SetRemote(hello.NodeID, hello.Enclave)

	peers := m.gossip.GetPeers()
	topology := buildWelcomeTopology(peers, m.local)
	welcome := ws.WelcomePayload{
		Topology:     topology,
		YourPosition: ws.WirePosition{Depth: 1, ParentID: string(m.local.ID)},
	}
	if err := conn.SendAttachment(ws.AttachmentTypeWelcome, welcome); err != nil {
		logging.Warn("Send welcome to %s failed: %v", hello.NodeID, err)
	}

	nodeID := hello.NodeID
	conn.AddCloseHandler(func(int, string) {
		m.mu.Lock()
		if cur, ok := m.children[nodeID]; ok && cur == conn {
			delete(m.children, nodeID)
		}
		remaining := len(m.children)
		m.mu.Unlock()
		logging.Info("Transient %s detached (%d remaining)", nodeID, remaining)
	})

	// Liveness (#140): from here the substrate pings the child and drops it
	// once ws.MaxMissedPongs pings in a row go unanswered, so a half-open or
	// silent child leaves the children map, and gives back its socket and
	// its place in the HTTP connection cap, within ws.SilentPeerTimeout
	// instead of whenever the OS gives up on the TCP flow. It starts after
	// the close handler above, so that teardown always removes the child,
	// and only on this accept path: a redirected hello is closed after
	// redirectCloseDelay and a connection that never says hello by the
	// AdoptInbound watchdog, so neither needs one. The heartbeat goroutine
	// belongs to the connection and is joined by its Wait.
	conn.StartHeartbeatEvery(m.opts.HeartbeatInterval)

	logging.Info("Transient %s attached (enclave: %s, children: %d)", hello.NodeID, hello.Enclave, count)
	return true
}

func (m *Manager) sendRedirect(conn *ws.Connection, requestedEnclave, reason string) {
	alts := m.getAlternativeSubstrates(requestedEnclave)
	goodbye := ws.GoodbyePayload{Reason: reason, AlternativeParents: alts}
	if err := conn.SendAttachment(ws.AttachmentTypeGoodbye, goodbye); err != nil {
		logging.Debug("Send redirect goodbye failed: %v", err)
	}
	started := m.goTracked(func() {
		t := time.NewTimer(redirectCloseDelay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-m.stopCh:
		case <-conn.Done():
			return
		}
		conn.Close(1000, "redirected")
	})
	if !started {
		conn.Close(1000, "redirected")
	}
}

// goTracked runs fn in a goroutine counted in wg, unless Stop has begun, and
// reports whether it started.
func (m *Manager) goTracked(fn func()) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopping.Load() {
		return false
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		fn()
	}()
	return true
}

// AdoptInbound hands an accepted inbound connection to the manager, which
// then owns it: if helloReceived is not closed within the hello timeout the
// connection is closed for silence, and when the manager stops it is closed
// (after a goodbye, if it became a child). Stop waits for the connection's
// goroutines either way. Call it from ws.Handler's onAccept, before the read
// loop starts. If the manager is already stopping the connection is closed
// at once.
func (m *Manager) AdoptInbound(conn *ws.Connection, helloReceived <-chan struct{}) {
	started := m.goTracked(func() {
		timer := time.NewTimer(m.opts.HelloTimeout)
		defer timer.Stop()
		hello := helloReceived
		for {
			select {
			case <-hello:
				hello = nil
				timer.Stop()
				continue
			case <-timer.C:
				if hello != nil {
					logging.Warn("WS attach: no hello within %v, closing", m.opts.HelloTimeout)
					conn.Close(1002, "no hello")
				}
				continue
			case <-m.stopCh:
				conn.Close(1001, "shutting down")
			case <-conn.Done():
			}
			break
		}
		conn.Wait()
	})
	if !started {
		conn.Close(1001, "shutting down")
	}
}

// superviseParent owns a parent connection that completed a handshake: it
// closes the connection when the manager stops and waits for its goroutines.
func (m *Manager) superviseParent(conn *ws.Connection) {
	started := m.goTracked(func() {
		select {
		case <-m.stopCh:
			conn.Close(1000, "shutting down")
		case <-conn.Done():
		}
		conn.Wait()
	})
	if !started {
		conn.Close(1000, "shutting down")
	}
}

// Attach completes the hello/welcome handshake from the transient side over
// conn. On success the connection becomes the active parent; on timeout or
// goodbye-during-handshake it returns an error and conn is left untouched
// (the caller decides whether to close it).
//
// After Attach returns successfully it installs long-lived goodbye and
// close handlers that fire reattach when the parent goes away.
func (m *Manager) Attach(ctx context.Context, conn *ws.Connection) (*ws.WelcomePayload, error) {
	return m.attach(ctx, conn, AttachTimeout)
}

func (m *Manager) attach(ctx context.Context, conn *ws.Connection, timeout time.Duration) (*ws.WelcomePayload, error) {
	hello := ws.HelloPayload{
		NodeID:       string(m.local.ID),
		Enclave:      m.local.Enclave,
		Address:      m.local.Address,
		HTTPPort:     m.local.HTTPPort,
		HTTPOrigin:   m.local.HTTPOrigin,
		Capabilities: ws.Capabilities{Inbound: string(m.opts.Inbound)},
	}
	// Install the temporary handlers BEFORE sending hello — a fast substrate
	// can answer with welcome before SendAttachment returns, and missing the
	// event causes the select below to wait the full timeout.
	welcomeCh := make(chan *ws.WelcomePayload, 1)
	rejectedCh := make(chan struct{}, 1)
	removeAttach := conn.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
		switch msg.Type {
		case ws.AttachmentTypeWelcome:
			var w ws.WelcomePayload
			if err := json.Unmarshal(msg.Payload, &w); err != nil {
				logging.Warn("Welcome payload decode failed: %v", err)
				select {
				case rejectedCh <- struct{}{}:
				default:
				}
				return
			}
			select {
			case welcomeCh <- &w:
			default:
			}
		case ws.AttachmentTypeGoodbye:
			select {
			case rejectedCh <- struct{}{}:
			default:
			}
		}
	})
	removeClose := conn.AddCloseHandler(func(int, string) {
		select {
		case rejectedCh <- struct{}{}:
		default:
		}
	})

	// Install the parent-dispatch handler before sending hello. The WS
	// readLoop is single-threaded and processes frames in order, so once
	// welcome is delivered every subsequent gossip frame is guaranteed
	// to find OnMessage already wired. Without this, a fast substrate can
	// push a PUT into a not-yet-wired handler and the frame is dropped.
	m.mu.Lock()
	dispatch := m.parentDispatch
	m.mu.Unlock()
	if dispatch != nil {
		conn.OnMessage(dispatch)
	}

	if err := conn.SendAttachment(ws.AttachmentTypeHello, hello); err != nil {
		removeAttach()
		removeClose()
		return nil, err
	}

	var welcome *ws.WelcomePayload
	select {
	case welcome = <-welcomeCh:
	case <-rejectedCh:
		removeAttach()
		removeClose()
		return nil, errors.New("substrate attachment failed (goodbye or close)")
	case <-time.After(timeout):
		removeAttach()
		removeClose()
		return nil, errors.New("substrate attachment timed out")
	case <-ctx.Done():
		removeAttach()
		removeClose()
		return nil, ctx.Err()
	}
	removeAttach()
	removeClose()

	// parentDispatch was installed before SendAttachment to close the
	// post-welcome dispatch race; nothing to wire here.
	m.mu.Lock()
	if m.stopping.Load() {
		m.mu.Unlock()
		return nil, errors.New("tree manager stopping")
	}
	m.parent = conn
	m.role = RoleTransient
	m.lastKnownAlts = buildAltsFromTopology(welcome.Topology, string(m.local.ID), m.local.Enclave)
	m.mu.Unlock()
	m.superviseParent(conn)
	conn.SetRemote(welcome.YourPosition.ParentID, m.local.Enclave)

	// Install long-lived handlers. The identity guards prevent a stale
	// handler (from a connection that was replaced by a successful
	// reattach) from clobbering the active parent.
	conn.AddAttachmentHandler(func(msg *ws.AttachmentMessage) {
		if msg.Type != ws.AttachmentTypeGoodbye {
			return
		}
		m.mu.Lock()
		stale := m.parent != conn
		m.mu.Unlock()
		if stale {
			return
		}
		var p ws.GoodbyePayload
		if err := json.Unmarshal(msg.Payload, &p); err == nil {
			logging.Info("Substrate sent goodbye: %s (%d alternatives)", p.Reason, len(p.AlternativeParents))
			m.mu.Lock()
			m.parent = nil
			m.mu.Unlock()
			m.triggerReattach(p.AlternativeParents)
		}
	})
	conn.AddCloseHandler(func(int, string) {
		m.mu.Lock()
		stale := m.parent != conn
		m.mu.Unlock()
		if stale {
			return
		}
		logging.Warn("Substrate attachment to %s lost", conn.RemoteNodeID())
		m.mu.Lock()
		m.parent = nil
		m.mu.Unlock()
		m.triggerReattach(nil)
	})

	// Liveness, the transient's half (#140): ping the parent and drop it
	// once ws.MaxMissedPongs pings in a row go unanswered, which fires the
	// close handler above and so the reattach loop. Started here rather
	// than by the callers so that every completed handshake gets one, the
	// first Attach as well as a reattach, and after the close handler so a
	// teardown is never missed.
	conn.StartHeartbeatEvery(m.opts.HeartbeatInterval)

	logging.Info("Attached to substrate %s (depth %d, topology %d nodes)",
		welcome.YourPosition.ParentID, welcome.YourPosition.Depth, len(welcome.Topology))
	return welcome, nil
}

// StartAttach attaches a transient to a substrate in the background and
// keeps trying until one accepts or the manager stops (#175). It runs the
// reattach loop with no goodbye-supplied alternatives, so the first attach
// tries cached topology (empty at boot) and then the seed list, with the
// same jittered, capped backoff between full cycles. A transient that boots
// while every substrate is down joins the tree once one comes back instead
// of staying HTTP-only until restart. Safe to call more than once; a loop
// already running absorbs the call.
func (m *Manager) StartAttach() {
	m.triggerReattach(nil)
}

// triggerReattach is the single-flight entry point for the reattach loop.
// Concurrent invocations (goodbye and close firing back-to-back) collapse
// to one running loop. The loop runs in its own goroutine tracked by m.wg
// so Stop() can wait for clean exit before returning.
func (m *Manager) triggerReattach(supplied []ws.AlternativeParent) {
	m.mu.Lock()
	if m.stopping.Load() || m.reattachInFlight {
		m.mu.Unlock()
		return
	}
	m.reattachInFlight = true
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			m.reattachInFlight = false
			m.mu.Unlock()
		}()
		m.reattachLoop(supplied)
	}()
}

func (m *Manager) reattachLoop(supplied []ws.AlternativeParent) {
	if m.firstAttemptSpread > 0 && !m.sleep(rand.N(m.firstAttemptSpread+1)) {
		return
	}
	backoff := m.backoffInitial
	for !m.stopping.Load() {
		// Layer 1: goodbye-supplied alternatives — single-shot.
		if len(supplied) > 0 {
			if m.tryAlternatives(supplied, SeedConnectTimeout, time.Time{}) {
				return
			}
			supplied = nil
		}

		// Layer 2: cached welcome topology.
		m.mu.Lock()
		cached := append([]ws.AlternativeParent(nil), m.lastKnownAlts...)
		m.mu.Unlock()
		if len(cached) > 0 {
			deadline := time.Now().Add(CachedLayerDeadline)
			if m.tryAlternatives(cached, CachedAltConnectTimeout, deadline) {
				return
			}
		}

		// Layer 3: seed list.
		m.mu.Lock()
		provider := m.seedProvider
		m.mu.Unlock()
		var seeds []string
		if provider != nil {
			seeds = provider()
		}
		seedAlts := make([]ws.AlternativeParent, 0, len(seeds))
		for _, s := range seeds {
			if alt, ok := parseSeedAddress(s); ok {
				seedAlts = append(seedAlts, alt)
			}
		}
		if len(seedAlts) > 0 {
			if m.tryAlternatives(seedAlts, SeedConnectTimeout, time.Time{}) {
				return
			}
		}

		wait := m.jitter(backoff)
		logging.Warn("All attach paths failed — sleeping %v before retry (local store still serves reads)", wait)
		if !m.sleep(wait) {
			return
		}
		backoff *= 2
		if backoff > m.backoffMax {
			backoff = m.backoffMax
		}
	}
}

// equalJitter returns a duration in [d/2, d]. Transients that failed
// together (a substrate restart, a network blip) then retry spread over half
// the backoff instead of in lockstep, while every wait stays at least d/2.
func equalJitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	half := d / 2
	return half + rand.N(d-half+1)
}

// tryAlternatives walks alts in order, attempting attach to each. Returns
// true on the first success. Honors stopping and an optional layer deadline.
// Self-matching entries (same address+http_port) are skipped — this is the
// regression guard for #120.
func (m *Manager) tryAlternatives(alts []ws.AlternativeParent, perAttemptTimeout time.Duration, layerDeadline time.Time) bool {
	for _, alt := range alts {
		if m.stopping.Load() {
			return false
		}
		if !layerDeadline.IsZero() && !time.Now().Before(layerDeadline) {
			logging.Warn("Cached-alternatives layer hit deadline; falling through to seed list")
			return false
		}
		if alt.Address == m.local.Address && alt.HTTPPort == m.local.HTTPPort {
			continue
		}
		logging.Info("Attempting attach to %s (%s:%d)", alt.ID, alt.Address, alt.HTTPPort)
		ctx, cancel := context.WithTimeout(m.stopCtx, perAttemptTimeout)
		conn, err := m.dialer(ctx, alt.Address, alt.HTTPPort, m.opts.ClusterSecret, perAttemptTimeout)
		cancel()
		if err != nil {
			logging.Warn("Attach to %s failed: %v", alt.ID, err)
			continue
		}
		welcome, err := m.attach(m.stopCtx, conn, perAttemptTimeout)
		if err != nil {
			logging.Warn("Attach to %s handshake failed: %v", alt.ID, err)
			if !conn.IsClosed() {
				conn.Close(1000, "")
			}
			conn.Wait()
			continue
		}
		// Race guard: the conn might have dropped between welcome and now.
		m.mu.Lock()
		stillActive := m.parent == conn && !conn.IsClosed()
		cb := m.onReattach
		m.mu.Unlock()
		if !stillActive {
			logging.Warn("Attach to %s dropped before activation; trying next", alt.ID)
			continue
		}
		_ = welcome // attach() already populated lastKnownAlts and installed handlers
		logging.Info("Attached via %s — gossip resumed", alt.ID)
		if cb != nil {
			cb(conn)
		}
		return true
	}
	return false
}

// sleep blocks for d unless the manager is stopped first. Returns false if
// the wait was cut short by stop().
func (m *Manager) sleep(d time.Duration) bool {
	if m.stopping.Load() {
		return false
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return !m.stopping.Load()
	case <-m.stopCh:
		return false
	}
}

// AcceptFromChild reports whether a gossip frame from an attached child may
// enter this node's cluster handler. Only topology frames may: PING, PONG,
// SYNC and SYNC_REQUEST, from a child of any enclave. PUT, ACK and any type
// added later are replication traffic, which a substrate sends down to its
// children and never takes from them, so such a frame is dropped whatever
// enclave the child declared. That keeps a cross-enclave child out of this
// node's replication as well (#173).
func AcceptFromChild(msgType gossip.MessageType) bool {
	switch msgType {
	case gossip.MessageTypePing, gossip.MessageTypePong,
		gossip.MessageTypeSync, gossip.MessageTypeSyncRequest:
		return true
	}
	return false
}

// BroadcastToChildren fans msg out to every attached child whose enclave
// matches. A substrate uses this to deliver every PUT it accepts, from a
// client or from the HTTP gossip mesh, down to its attached transients, so
// transients see the enclave's writes in their local store. It only queues:
// each child has its own bounded send queue and writer, so this never waits
// on socket I/O. A child that is closed or too far behind misses the write
// (too far behind also disconnects it) — best-effort like HTTP gossip.
func (m *Manager) BroadcastToChildren(msg *gossip.Message) {
	m.mu.Lock()
	if len(m.children) == 0 {
		m.mu.Unlock()
		return
	}
	conns := make([]*ws.Connection, 0, len(m.children))
	for _, c := range m.children {
		conns = append(conns, c)
	}
	m.mu.Unlock()

	for _, c := range conns {
		// Enclave gating: substrate must not leak cross-enclave writes to
		// transients. The child's enclave is recorded on the Connection by
		// SetRemote during HandleHello, where empty hello.Enclave is
		// normalized to "default" — so strict inequality is safe (no
		// "" → bypass) and any child whose enclave differs is dropped.
		if c.RemoteEnclave() != m.local.Enclave {
			continue
		}
		// Never send a write back to the child that originated it (#175).
		// It already holds the value, and an echo would re-store it with a
		// fresh local lifetime. Same rule as gossip forwarding, which skips
		// msg.From when it picks peers; From survives every relay hop.
		if c.RemoteNodeID() == string(msg.From) {
			continue
		}
		// Queue, don't send: the caller is a client PUT or an inbound gossip
		// handler, and a stalled child must not delay it or its siblings.
		// A child too far behind is disconnected and reattaches.
		if !c.QueueGossip(msg) {
			logging.Debug("BroadcastToChildren: dropped %s for child %s (closed or too slow)", msg.MessageID, c.RemoteNodeID())
		}
	}
}

// SendGoodbyeToChildren broadcasts a goodbye-with-alternatives to every
// attached transient. Used during graceful shutdown so transients can
// reattach within seconds instead of waiting the heartbeat timeout.
func (m *Manager) SendGoodbyeToChildren(reason string) {
	if reason == "" {
		reason = "shutdown"
	}
	m.mu.Lock()
	if len(m.children) == 0 {
		m.mu.Unlock()
		return
	}
	conns := make([]*ws.Connection, 0, len(m.children))
	ids := make([]string, 0, len(m.children))
	for id, c := range m.children {
		conns = append(conns, c)
		ids = append(ids, id)
	}
	m.mu.Unlock()

	alts := m.getAlternativeSubstrates("")
	payload := ws.GoodbyePayload{Reason: reason, AlternativeParents: alts}

	logging.Info("Sending goodbye to %d attached transients (%d alternatives)", len(conns), len(alts))
	// One goroutine per child, so a stalled child costs at most one write
	// timeout in total rather than one each.
	var sends sync.WaitGroup
	for i, c := range conns {
		sends.Add(1)
		go func() {
			defer sends.Done()
			if err := c.SendAttachment(ws.AttachmentTypeGoodbye, payload); err != nil {
				logging.Debug("Failed to send goodbye to %s: %v", ids[i], err)
			}
		}()
	}
	sends.Wait()
}

// GetAlternativeSubstrates returns up to 5 candidate substrates for redirects
// and goodbyes, preferring same-enclave peers. Pass empty enclave to use the
// local node's enclave as the preference.
func (m *Manager) GetAlternativeSubstrates(enclave string) []ws.AlternativeParent {
	return m.getAlternativeSubstrates(enclave)
}

func (m *Manager) getAlternativeSubstrates(enclave string) []ws.AlternativeParent {
	if enclave == "" {
		enclave = m.local.Enclave
	}
	peers := m.gossip.GetPeers()
	candidates := make([]attachCandidate, 0, len(peers))
	for _, p := range peers {
		candidates = append(candidates, attachCandidate{
			alt: ws.AlternativeParent{
				ID:         string(p.ID),
				Address:    p.Address,
				HTTPPort:   p.HTTPPort,
				HTTPOrigin: p.HTTPOrigin,
				Enclave:    p.Enclave,
			},
			inbound: p.Inbound,
		})
	}
	out := rankAttachCandidates(candidates, enclave)
	if len(out) > 5 {
		out = out[:5]
	}
	return out
}

// Stop tears the manager down and returns once it is down. It sends goodbye
// with alternatives to every child, then closes every connection it owns
// (children, adopted inbound connections that never became children, the
// parent), stops the reattach loop, and waits for all of their goroutines
// (#142). HTTP Server.Shutdown does not track hijacked WebSockets, so this is
// what closes them. Safe to call more than once and from several goroutines;
// every call returns after the first has finished.
//
// The time Stop takes is bounded by the WebSocket write timeout: goodbyes go
// out in parallel, and so do the close frames.
func (m *Manager) Stop() {
	m.stopOnce.Do(func() {
		m.mu.Lock()
		m.stopping.Store(true)
		parent := m.parent
		m.parent = nil
		m.mu.Unlock()

		// Goodbye before stopCh closes: the supervisors close their
		// connections on stopCh, and a child should read the goodbye and its
		// alternatives before the close frame.
		m.SendGoodbyeToChildren("shutdown")
		close(m.stopCh)
		m.stopCancel()
		if parent != nil {
			parent.Close(1000, "shutting down")
		}

		// Children registered through HandleHello without AdoptInbound have
		// no supervisor; close and join them here.
		m.mu.Lock()
		children := make([]*ws.Connection, 0, len(m.children))
		for _, c := range m.children {
			children = append(children, c)
		}
		m.mu.Unlock()
		// In parallel: Close blocks on a stalled peer for up to the write
		// timeout, and concurrent Close calls on one connection wait for the
		// first, so a sequential loop would add those delays up.
		var closers sync.WaitGroup
		for _, c := range children {
			closers.Add(1)
			go func() {
				defer closers.Done()
				c.Close(1001, "shutting down")
			}()
		}
		closers.Wait()
		for _, c := range children {
			c.Wait()
		}
		if parent != nil {
			parent.Wait()
		}
		m.wg.Wait()
	})
}

// Stopping reports whether Stop has been invoked. Exposed for tests.
func (m *Manager) Stopping() bool { return m.stopping.Load() }

// LastKnownAlternatives returns a snapshot of the cached topology used as the
// reattach fallback. Exposed for testing.
func (m *Manager) LastKnownAlternatives() []ws.AlternativeParent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]ws.AlternativeParent(nil), m.lastKnownAlts...)
}

// buildWelcomeTopology builds the SimpleMessage topology entries advertised
// to a newly-attached transient. The list is the local node plus all known
// peers, each wrapped as a SYNC announcement (matching what the transient
// would learn through HTTP gossip's SYNC propagation path).
func buildWelcomeTopology(peers []*gossip.Node, local *gossip.Node) []gossip.SimpleMessage {
	now := time.Now().Unix()
	out := make([]gossip.SimpleMessage, 0, len(peers)+1)
	nodes := append(peers, local)
	for _, n := range nodes {
		out = append(out, gossip.SimpleMessage{
			Type:      string(gossip.MessageTypeSync),
			From:      string(local.ID),
			Timestamp: now,
			MessageID: "",
			NodeInfo: &gossip.SimpleNodeInfo{
				ID:         string(n.ID),
				Address:    n.Address,
				Port:       n.Port,
				HTTPPort:   n.HTTPPort,
				HTTPOrigin: n.HTTPOrigin,
				Enclave:    n.Enclave,
				Inbound:    n.Inbound,
			},
		})
	}
	return out
}

// buildAltsFromTopology distills welcome.topology into AlternativeParent
// entries for the reattach cache. Self is excluded — the address+port skip
// inside tryAlternatives is the literal-match safety net, but stripping self
// up front keeps the cache honest.
func buildAltsFromTopology(topology []gossip.SimpleMessage, selfID, enclave string) []ws.AlternativeParent {
	candidates := make([]attachCandidate, 0, len(topology))
	for _, sync := range topology {
		if sync.NodeInfo == nil {
			continue
		}
		if sync.NodeInfo.ID == selfID {
			continue
		}
		candidates = append(candidates, attachCandidate{
			alt: ws.AlternativeParent{
				ID:         sync.NodeInfo.ID,
				Address:    sync.NodeInfo.Address,
				HTTPPort:   sync.NodeInfo.HTTPPort,
				HTTPOrigin: sync.NodeInfo.HTTPOrigin,
				Enclave:    sync.NodeInfo.Enclave,
			},
			inbound: sync.NodeInfo.Inbound,
		})
	}
	return rankAttachCandidates(candidates, enclave)
}

// attachCandidate is a possible parent with its advertised inbound claim.
type attachCandidate struct {
	alt     ws.AlternativeParent
	inbound string
}

// rankAttachCandidates orders possible parents for a transient (#175).
// Peers that say they accept no children are dropped: dialing them only
// returns 404. The rest are ordered same enclave first, since a child
// replicates only within its parent's enclave, then within each enclave
// peers that say they accept children before peers that say nothing
// (older builds). The order within each group is kept.
func rankAttachCandidates(candidates []attachCandidate, enclave string) []ws.AlternativeParent {
	var groups [4][]ws.AlternativeParent
	for _, c := range candidates {
		if c.inbound == "false" {
			continue
		}
		group := 0
		if c.alt.Enclave != enclave {
			group += 2
		}
		if c.inbound != "true" {
			group++
		}
		groups[group] = append(groups[group], c.alt)
	}
	out := make([]ws.AlternativeParent, 0, len(candidates))
	for _, g := range groups {
		out = append(out, g...)
	}
	return out
}

// parseSeedAddress turns "host:port" into an AlternativeParent. Empty host or
// port, missing colon, non-numeric port, or out-of-range port → false. IPv6
// in bracket-less form isn't supported (TS reference behaves the same way).
func parseSeedAddress(seed string) (ws.AlternativeParent, bool) {
	idx := strings.LastIndex(seed, ":")
	if idx <= 0 || idx == len(seed)-1 {
		return ws.AlternativeParent{}, false
	}
	address := seed[:idx]
	port, err := strconv.Atoi(seed[idx+1:])
	if err != nil || port <= 0 || port > 65535 {
		return ws.AlternativeParent{}, false
	}
	return ws.AlternativeParent{
		ID:       "seed-" + seed,
		Address:  address,
		HTTPPort: port,
	}, true
}
