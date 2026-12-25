package ws

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"sopholeth/internal/gossip"
	"sopholeth/internal/logging"
)

const (
	// HeartbeatInterval is the default interval between WebSocket pings
	// while the heartbeat loop is running.
	HeartbeatInterval = 30 * time.Second

	// MaxMissedPongs is how many pings in a row may go unanswered, each for
	// a full interval, before the heartbeat terminates the connection.
	MaxMissedPongs = 3

	// SilentPeerTimeout is the teardown bound for a peer that has stopped
	// answering pings: (MaxMissedPongs + 1) x HeartbeatInterval = 4 x 30s =
	// 120s. The heartbeat counts ticks, not pongs: every tick adds one to a
	// counter that a pong resets to zero, and a tick that takes the counter
	// past MaxMissedPongs terminates. The first tick after the last pong
	// counts 1 and sends a ping, as do the second and third; the fourth
	// counts 4, sends nothing and terminates. So a peer that never answers
	// is dropped SilentPeerTimeout after the heartbeat starts, and one that
	// goes silent later is dropped SilentPeerTimeout after the last ping it
	// answered, which is between three and four intervals after it went
	// silent. Add only scheduling delay: each ping write is bounded by
	// writeTimeout, which is shorter than the interval, so a blocked write
	// cannot push a tick back. (Both ends of an attachment run this
	// heartbeat; see tree.Manager.)
	SilentPeerTimeout = (MaxMissedPongs + 1) * HeartbeatInterval

	// writeTimeout caps individual frame writes. Concurrent writes are
	// serialized through writeMu.
	writeTimeout = 10 * time.Second

	// gossipQueueSize bounds how many gossip messages QueueGossip holds for
	// one connection while its writer goroutine catches up. Queued entries
	// are pointers to the caller's message, so one write fanned out to many
	// children is held once, not once per child. A peer that falls this far
	// behind is disconnected rather than allowed to stall the sender.
	gossipQueueSize = 64
)

// ErrConnectionClosed is returned by a send on a connection that has been
// torn down, by either side. Nothing was written: the caller must not treat
// the message as sent (#178).
var ErrConnectionClosed = errors.New("websocket connection closed")

// ErrUnknownMessageType is returned by SendGossip for a gossip message type
// that has no WebSocket envelope type. The message is not sent; it is never
// relabelled as some other type (#178).
var ErrUnknownMessageType = errors.New("gossip message type has no WebSocket envelope type")

// MaxFrameBytes caps the size of one inbound WebSocket message, counted
// across all of its fragments. Every Connection, substrate side and
// transient side, enforces it. gorilla checks it against each frame header
// before reading the payload, so a peer that announces a larger frame is
// disconnected (close code 1009) without the frame being buffered (#154).
// The node's HTTP plane uses the same value as its request body cap.
const MaxFrameBytes int64 = 10 * 1024 * 1024

// Connection wraps a *websocket.Conn with the AttachmentMessage envelope,
// optional HMAC signing/verification, and a ping/pong heartbeat. A single
// internal goroutine reads frames and dispatches handlers; writes are
// serialized through writeMu. All public methods are safe for concurrent use.
//
// Every goroutine a Connection starts (the read loop, the heartbeat loop and
// the gossip writer) is tracked, and Wait blocks until all of them have
// returned. Once the connection is torn down no new ones start (#142).
type Connection struct {
	ws            *websocket.Conn
	clusterSecret string

	writeMu   sync.Mutex
	closeOnce sync.Once
	closed    atomic.Bool
	// localClose is the code and reason this side closed with (Close or
	// Terminate), set before the socket is closed. The read loop reports it
	// to the close handlers when it is set by the time the read ends
	// (#178).
	localClose atomic.Pointer[closeIntent]

	// done is closed once the connection is torn down, by either side. It
	// stops the gossip writer goroutine.
	done     chan struct{}
	doneOnce sync.Once

	// goroutines counts the goroutines this connection started. lifeMu
	// orders goroutines.Add against close(done): a goroutine starts only
	// while done is open, so once done is closed the count can only fall and
	// Wait cannot race an Add.
	lifeMu     sync.Mutex
	goroutines sync.WaitGroup

	// gossipQueue feeds the writer goroutine that QueueGossip starts on
	// first use, so fan-out callers never wait on socket I/O.
	gossipQueue chan *gossip.Message
	writerOnce  sync.Once

	missedPongs       atomic.Int32
	heartbeatStop     chan struct{}
	heartbeatStopOnce sync.Once
	heartbeatStarted  atomic.Bool
	heartbeatPeriod   time.Duration

	handlersMu         sync.RWMutex
	onMessage          func(*gossip.Message)
	onError            func(error)
	attachmentHandlers []handlerEntry[func(*AttachmentMessage)]
	closeHandlers      []handlerEntry[func(int, string)]
	handlerSeq         atomic.Uint64

	remoteMu      sync.RWMutex
	remoteNodeID  string
	remoteEnclave string
}

// closeIntent is the code and reason of a locally initiated close.
type closeIntent struct {
	code   int
	reason string
}

// NewConnection wraps an open *websocket.Conn. The Connection takes ownership
// of ws — call Close or Terminate to release it. The clusterSecret enables
// HMAC signing of every outgoing payload and verification of every incoming
// payload; passing "" disables signing (open-cluster mode).
func NewConnection(ws *websocket.Conn, clusterSecret string) *Connection {
	c := newUnstartedConnection(ws, clusterSecret)
	c.startReading()
	return c
}

// newUnstartedConnection builds a Connection without starting its read loop,
// so the owner can register handlers before the first frame is dispatched.
// Handler uses it: a hello the peer sends right after the upgrade would
// otherwise reach an empty handler list and be lost (#175).
func newUnstartedConnection(ws *websocket.Conn, clusterSecret string) *Connection {
	c := &Connection{
		ws:              ws,
		clusterSecret:   clusterSecret,
		heartbeatStop:   make(chan struct{}),
		heartbeatPeriod: HeartbeatInterval,
		done:            make(chan struct{}),
		gossipQueue:     make(chan *gossip.Message, gossipQueueSize),
	}
	ws.SetReadLimit(MaxFrameBytes)
	ws.SetPongHandler(func(string) error {
		c.missedPongs.Store(0)
		return nil
	})
	return c
}

// startReading starts the read loop. Call it once.
func (c *Connection) startReading() {
	c.spawn(c.readLoop)
}

// spawn runs fn in a tracked goroutine unless the connection is already torn
// down, and reports whether it started.
func (c *Connection) spawn(fn func()) bool {
	c.lifeMu.Lock()
	defer c.lifeMu.Unlock()
	select {
	case <-c.done:
		return false
	default:
	}
	c.goroutines.Add(1)
	go func() {
		defer c.goroutines.Done()
		fn()
	}()
	return true
}

// Done returns a channel that is closed once the connection is torn down, by
// either side.
func (c *Connection) Done() <-chan struct{} { return c.done }

// Wait blocks until the connection is torn down and every goroutine it
// started has returned. After Wait returns the connection makes no further
// writes to the socket and runs no further handlers. It does not close the
// connection itself: call Close or Terminate first, or Wait until the peer
// hangs up. Do not call Wait from a handler the connection runs (its message,
// attachment, close or error handlers): those run on the read loop, which
// Wait would then wait for.
func (c *Connection) Wait() {
	<-c.done
	c.goroutines.Wait()
}

// handlerEntry wraps a multi-subscriber lifecycle callback with a stable ID
// so a registration can be removed later (matches the EventEmitter
// addListener/removeListener pattern in the TS reference).
type handlerEntry[T any] struct {
	id uint64
	fn T
}

// OnMessage installs the single application-level gossip-message handler.
// Subsequent calls replace the previous handler. Lifecycle events use the
// multi-subscriber AddOn* methods instead.
func (c *Connection) OnMessage(fn func(*gossip.Message)) {
	c.handlersMu.Lock()
	c.onMessage = fn
	c.handlersMu.Unlock()
}

// OnError registers the read-loop error handler. Subsequent calls replace.
// Fatal errors surface through close handlers instead.
func (c *Connection) OnError(fn func(error)) {
	c.handlersMu.Lock()
	c.onError = fn
	c.handlersMu.Unlock()
}

// AddAttachmentHandler subscribes fn to every parsed AttachmentMessage
// (gossip + hello/welcome/goodbye). The returned function removes this
// subscription; multiple subscribers fire in registration order.
//
// The tree-manager attach handshake registers one welcome/goodbye handler
// before it sends hello and keeps it for the life of the connection; it
// removes the handler only if the handshake fails.
func (c *Connection) AddAttachmentHandler(fn func(*AttachmentMessage)) (remove func()) {
	id := c.handlerSeq.Add(1)
	c.handlersMu.Lock()
	c.attachmentHandlers = append(c.attachmentHandlers, handlerEntry[func(*AttachmentMessage)]{id: id, fn: fn})
	c.handlersMu.Unlock()
	return func() {
		c.handlersMu.Lock()
		defer c.handlersMu.Unlock()
		for i, h := range c.attachmentHandlers {
			if h.id == id {
				c.attachmentHandlers = append(c.attachmentHandlers[:i], c.attachmentHandlers[i+1:]...)
				return
			}
		}
	}
}

// AddCloseHandler subscribes fn to the one-shot close event. Multiple
// subscribers fire in registration order. The returned function removes
// the subscription (e.g., when a temporary handler should not run if
// close happens later).
func (c *Connection) AddCloseHandler(fn func(code int, reason string)) (remove func()) {
	id := c.handlerSeq.Add(1)
	c.handlersMu.Lock()
	c.closeHandlers = append(c.closeHandlers, handlerEntry[func(int, string)]{id: id, fn: fn})
	c.handlersMu.Unlock()
	return func() {
		c.handlersMu.Lock()
		defer c.handlersMu.Unlock()
		for i, h := range c.closeHandlers {
			if h.id == id {
				c.closeHandlers = append(c.closeHandlers[:i], c.closeHandlers[i+1:]...)
				return
			}
		}
	}
}

// RemoteNodeID returns the peer's node ID once the hello/welcome handshake
// has populated it. Empty before the handshake completes.
func (c *Connection) RemoteNodeID() string {
	c.remoteMu.RLock()
	defer c.remoteMu.RUnlock()
	return c.remoteNodeID
}

// RemoteEnclave returns the peer's enclave, populated alongside RemoteNodeID.
func (c *Connection) RemoteEnclave() string {
	c.remoteMu.RLock()
	defer c.remoteMu.RUnlock()
	return c.remoteEnclave
}

// SetRemote records the peer's identity after a successful hello/welcome.
// Intended to be called by the tree manager once it has processed the
// handshake payload.
func (c *Connection) SetRemote(nodeID, enclave string) {
	c.remoteMu.Lock()
	c.remoteNodeID = nodeID
	c.remoteEnclave = enclave
	c.remoteMu.Unlock()
}

// IsClosed reports whether the connection has been torn down.
func (c *Connection) IsClosed() bool { return c.closed.Load() }

// SendGossip serializes msg into a SimpleMessage payload, wraps it in an
// AttachmentMessage of the matching gossip type, and writes it. It returns
// ErrConnectionClosed on a connection that is torn down and
// ErrUnknownMessageType for a message type with no envelope type; in both
// cases nothing is written.
func (c *Connection) SendGossip(msg *gossip.Message) error {
	if c.closed.Load() {
		return ErrConnectionClosed
	}
	envelopeType, known := gossipTypeFor(msg.Type)
	if !known {
		return fmt.Errorf("%w: %q", ErrUnknownMessageType, msg.Type)
	}
	return c.SendAttachment(envelopeType, messageToWire(msg))
}

// QueueGossip hands msg to this connection's writer goroutine and returns
// without waiting for the socket, so one slow or half-open peer cannot hold
// up the caller or the other peers it is fanning out to. Messages are written
// in the order they are queued. msg must not be modified after it is queued.
//
// A full queue means the peer is not keeping up. Like an SSE subscriber that
// falls behind, it is disconnected: the connection is terminated, its close
// handlers run, and QueueGossip returns false. A transient that is dropped
// this way reattaches and receives later writes. QueueGossip also returns
// false on a closed connection.
//
// True means queued, not delivered. A message still in the queue when the
// connection is torn down is dropped, and one of a type SendGossip refuses is
// dropped with a warning; neither is reported to the caller. Nothing counts
// or acknowledges a queued message as delivered: an ACK is the receiver's
// own message, sent over HTTP gossip.
func (c *Connection) QueueGossip(msg *gossip.Message) bool {
	if c.closed.Load() {
		return false
	}
	c.writerOnce.Do(func() { c.spawn(c.gossipWriter) })
	select {
	case c.gossipQueue <- msg:
		return true
	default:
		logging.Warn("WebSocket to %q: send queue full (%d messages), disconnecting slow peer", c.RemoteNodeID(), gossipQueueSize)
		c.Terminate()
		return false
	}
}

// gossipWriter drains gossipQueue until the connection is torn down. A failed
// write leaves a WebSocket unusable, so it terminates the connection.
func (c *Connection) gossipWriter() {
	for {
		select {
		case <-c.done:
			return
		case msg := <-c.gossipQueue:
			err := c.SendGossip(msg)
			switch {
			case err == nil:
			case errors.Is(err, ErrUnknownMessageType):
				// The message is at fault, not the socket: drop it and keep
				// the connection.
				logging.Warn("WebSocket to %q: dropped queued %s: %v", c.RemoteNodeID(), msg.MessageID, err)
			case errors.Is(err, ErrConnectionClosed):
				logging.Debug("WebSocket to %q: connection closed, dropping queued %s", c.RemoteNodeID(), msg.MessageID)
				return
			default:
				logging.Debug("WebSocket to %q: queued send failed, disconnecting: %v", c.RemoteNodeID(), err)
				c.Terminate()
				return
			}
		}
	}
}

// markDone closes done exactly once. It holds lifeMu so that no goroutine
// starts after done is closed (see spawn).
func (c *Connection) markDone() {
	c.lifeMu.Lock()
	defer c.lifeMu.Unlock()
	c.doneOnce.Do(func() { close(c.done) })
}

// SendAttachment marshals payload, signs it with the cluster secret when set,
// and writes the framed envelope. On a connection that is torn down it writes
// nothing and returns ErrConnectionClosed.
func (c *Connection) SendAttachment(t AttachmentType, payload any) error {
	if c.closed.Load() {
		return ErrConnectionClosed
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	env := AttachmentMessage{Type: t, Payload: payloadBytes}
	if c.clusterSecret != "" {
		env.Signature = gossip.SignBody(c.clusterSecret, payloadBytes)
	}
	frame, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal envelope: %w", err)
	}
	return c.writeFrame(frame)
}

func (c *Connection) writeFrame(frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return ErrConnectionClosed
	}
	_ = c.ws.SetWriteDeadline(time.Now().Add(writeTimeout))
	return c.ws.WriteMessage(websocket.TextMessage, frame)
}

// StartHeartbeat begins sending WebSocket pings every HeartbeatInterval and
// terminates the connection once the peer has left MaxMissedPongs pings in a
// row unanswered: SilentPeerTimeout after the last ping it answered.
// Idempotent: repeated calls are no-ops. See StartHeartbeatEvery.
func (c *Connection) StartHeartbeat() {
	c.StartHeartbeatEvery(c.heartbeatPeriod)
}

// StartHeartbeatEvery is StartHeartbeat with a chosen ping interval, so
// tests can run the loop in milliseconds; zero or less means
// HeartbeatInterval. The silent-peer bound scales with it:
// (MaxMissedPongs + 1) x interval.
//
// Only a pong counts as liveness. Data frames from the peer do not reset
// the counter: a live peer answers pings from the same read loop that would
// deliver its data, so pongs are the one signal both ends always produce,
// and an attached child may legitimately send nothing else.
//
// The loop runs in a goroutine the connection tracks: it ends when the
// connection is closed or terminated by either side, and Wait joins it. It
// does not start on a connection that is already torn down.
func (c *Connection) StartHeartbeatEvery(interval time.Duration) {
	if interval <= 0 {
		interval = HeartbeatInterval
	}
	if !c.heartbeatStarted.CompareAndSwap(false, true) {
		return
	}
	c.spawn(func() { c.heartbeatLoop(interval) })
}

// StopHeartbeat halts the heartbeat goroutine. Idempotent.
func (c *Connection) StopHeartbeat() {
	if c.heartbeatStarted.Load() {
		c.closeHeartbeat()
	}
}

// closeHeartbeat closes heartbeatStop exactly once. Close, Terminate, the read
// loop seeing the peer go away, and StopHeartbeat can all reach it at the same
// moment.
func (c *Connection) closeHeartbeat() {
	c.heartbeatStopOnce.Do(func() { close(c.heartbeatStop) })
}

func (c *Connection) heartbeatLoop(interval time.Duration) {
	c.missedPongs.Store(0)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.heartbeatStop:
			return
		case <-ticker.C:
			if c.closed.Load() {
				return
			}
			// Increment first; an arriving pong resets to zero. The count
			// therefore runs one ahead of the pings that went unanswered:
			// it passes MaxMissedPongs on the tick after the
			// MaxMissedPongs-th unanswered ping (see SilentPeerTimeout).
			missed := c.missedPongs.Add(1)
			if missed > MaxMissedPongs {
				logging.Warn("WebSocket to %q: %d pings unanswered, terminating", c.RemoteNodeID(), MaxMissedPongs)
				c.Terminate()
				return
			}
			// WriteControl is documented safe alongside WriteMessage, so we
			// do not hold writeMu here — that would block heartbeat on slow
			// large-frame writes. The deadline bounds both the wait for
			// gorilla's own write lock and the write itself. A failed ping
			// needs no handling of its own: it earns no pong, so the count
			// above still runs out.
			if err := c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				logging.Debug("WebSocket ping failed: %v", err)
			}
		}
	}
}

// Close performs a graceful close, sending a close frame with the given code
// and reason. Idempotent: only the first Close or Terminate takes effect.
// The connection's close handlers receive the same code and reason, unless
// the connection had already ended (the peer closed it, or its socket
// failed) before this call.
func (c *Connection) Close(code int, reason string) {
	c.closeWith(code, reason, false)
}

// Terminate tears the connection down immediately without a close frame.
// Close handlers receive 1006 (abnormal closure) and an empty reason.
func (c *Connection) Terminate() {
	c.closeWith(websocket.CloseAbnormalClosure, "", true)
}

func (c *Connection) closeWith(code int, reason string, force bool) {
	c.closeOnce.Do(func() {
		c.localClose.Store(&closeIntent{code: code, reason: reason})
		c.closed.Store(true)
		c.markDone()
		c.closeHeartbeat()
		if !force {
			msg := websocket.FormatCloseMessage(code, reason)
			_ = c.ws.WriteControl(websocket.CloseMessage, msg, time.Now().Add(writeTimeout))
		}
		_ = c.ws.Close()
	})
}

func (c *Connection) readLoop() {
	closeCode := websocket.CloseAbnormalClosure
	closeReason := ""

	c.ws.SetCloseHandler(func(code int, text string) error {
		closeCode = code
		closeReason = text
		msg := websocket.FormatCloseMessage(code, "")
		_ = c.ws.WriteControl(websocket.CloseMessage, msg, time.Now().Add(writeTimeout))
		return nil
	})

	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			var closeErr *websocket.CloseError
			if intent := c.localClose.Load(); intent != nil {
				// This side closed first (Close or Terminate): report the
				// code and reason it closed with. That holds even when the
				// read ended on a close frame, because the peer answers our
				// close frame with one of its own, which can arrive before
				// the socket is shut and carries no reason.
				closeCode = intent.code
				closeReason = intent.reason
			} else if errors.As(err, &closeErr) {
				closeCode = closeErr.Code
				closeReason = closeErr.Text
			} else if errors.Is(err, websocket.ErrReadLimit) {
				// gorilla has already sent the peer a 1009 close frame.
				closeCode = websocket.CloseMessageTooBig
				closeReason = "frame exceeds read limit"
				logging.Warn("WebSocket peer sent a frame over %d bytes, disconnecting", MaxFrameBytes)
			}
			c.closed.Store(true)
			c.markDone()
			c.closeHeartbeat()
			_ = c.ws.Close()
			c.fireClose(closeCode, closeReason)
			return
		}
		c.handleFrame(data)
	}
}

func (c *Connection) handleFrame(data []byte) {
	var env AttachmentMessage
	if err := json.Unmarshal(data, &env); err != nil {
		logging.Warn("WebSocket received invalid JSON, ignoring")
		return
	}
	if env.Type == "" || len(env.Payload) == 0 {
		logging.Warn("WebSocket received malformed AttachmentMessage, ignoring")
		return
	}

	if c.clusterSecret != "" {
		if env.Signature == "" {
			logging.Warn("WebSocket message missing signature, rejecting")
			return
		}
		if !gossip.VerifyBody(c.clusterSecret, env.Payload, env.Signature) {
			logging.Warn("WebSocket message signature invalid, rejecting")
			return
		}
	}

	if !isGossipType(env.Type) {
		if !isLifecycleType(env.Type) {
			logging.Debug("WebSocket frame from %q has unknown type %q, dropping", c.RemoteNodeID(), env.Type)
			return
		}
		c.fireAttachment(&env)
		return
	}

	// A gossip frame names its type twice: on the envelope and in the
	// payload. Handlers above this package act on the payload's type, so a
	// frame whose two types disagree, or whose payload type is not a gossip
	// type this build sends over a WebSocket, is dropped before any handler
	// sees it (#178). Like other malformed frames it costs the peer the
	// frame, not the connection.
	var wire gossip.SimpleMessage
	if err := json.Unmarshal(env.Payload, &wire); err != nil {
		// Say that the frame was dropped: a PUT whose data is not base64
		// ends here, and no handler outside tests listens for the error
		// below. The line gives the length of the key if the decoder got as
		// far as one, never the key's or the data's bytes, and never the
		// decoder's own text, which can repeat what the peer sent
		// (DescribeDecodeError).
		logging.Warn("WebSocket %s frame from %q dropped, payload does not decode: %s (key of %d bytes)",
			env.Type, c.RemoteNodeID(), DescribeDecodeError(err, "gossip message"), len(wire.Key))
		c.fireError(fmt.Errorf("decode gossip payload: %w", err))
		return
	}
	payloadEnvelopeType, known := gossipTypeFor(gossip.MessageType(wire.Type))
	if !known {
		logging.Debug("WebSocket %s frame from %q carries unknown message type %q, dropping", env.Type, c.RemoteNodeID(), wire.Type)
		return
	}
	if payloadEnvelopeType != env.Type {
		logging.Debug("WebSocket %s frame from %q carries a %s message, dropping", env.Type, c.RemoteNodeID(), wire.Type)
		return
	}
	c.fireAttachment(&env)
	c.fireMessage(wireToMessage(&wire))
}

func (c *Connection) fireMessage(msg *gossip.Message) {
	c.handlersMu.RLock()
	fn := c.onMessage
	c.handlersMu.RUnlock()
	if fn != nil {
		fn(msg)
	}
}

func (c *Connection) fireAttachment(msg *AttachmentMessage) {
	c.handlersMu.RLock()
	handlers := append([]handlerEntry[func(*AttachmentMessage)](nil), c.attachmentHandlers...)
	c.handlersMu.RUnlock()
	for _, h := range handlers {
		h.fn(msg)
	}
}

func (c *Connection) fireClose(code int, reason string) {
	c.handlersMu.RLock()
	handlers := append([]handlerEntry[func(int, string)](nil), c.closeHandlers...)
	c.handlersMu.RUnlock()
	for _, h := range handlers {
		h.fn(code, reason)
	}
}

func (c *Connection) fireError(err error) {
	c.handlersMu.RLock()
	fn := c.onError
	c.handlersMu.RUnlock()
	if fn != nil {
		fn(err)
	}
}
