package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/transport/ws"
	"sopholeth/internal/tree"
)

// These tests cover the lifetime of connections accepted on /v1/ws, through
// the real handler (wsHandler and bindWSConnection): an attached child that
// goes silent or dies (#140), and a connection that never becomes a child
// (#144). The client is always a bare gorilla socket, so every goroutine
// that internal/transport/ws or internal/tree started belongs to the
// substrate under test and can be counted.

// attachmentGoroutines returns the stack of every goroutine that the
// WebSocket connection code or the tree manager started: read loops,
// heartbeats, gossip writers, connection supervisors, redirect closers and
// reattach loops. HTTP handler goroutines that merely call into those
// packages are not included.
func attachmentGoroutines() []string {
	stackDump := make([]byte, 1<<20)
	for {
		written := runtime.Stack(stackDump, true)
		if written < len(stackDump) {
			stackDump = stackDump[:written]
			break
		}
		stackDump = make([]byte, 2*len(stackDump))
	}
	var started []string
	for _, goroutineStack := range strings.Split(string(stackDump), "\n\n") {
		if strings.Contains(goroutineStack, "created by sopholeth/internal/transport/ws.") ||
			strings.Contains(goroutineStack, "created by sopholeth/internal/tree.") {
			started = append(started, goroutineStack)
		}
	}
	return started
}

// waitNoAttachmentGoroutines polls until no such goroutine is left. The 10s
// allowance is for a loaded machine; it is far below every timer the tests
// leave at a long value.
func waitNoAttachmentGoroutines(t *testing.T, when string) {
	t.Helper()
	waitNoAttachmentGoroutinesWithin(t, when, 10*time.Second)
}

func waitNoAttachmentGoroutinesWithin(t *testing.T, when string, allowance time.Duration) {
	t.Helper()
	deadline := time.Now().Add(allowance)
	for {
		remaining := attachmentGoroutines()
		if len(remaining) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d WebSocket/tree goroutines still running:\n%s",
				when, len(remaining), strings.Join(remaining, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitAttachmentGoroutinesAtLeast(t *testing.T, wanted int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(attachmentGoroutines()) < wanted {
		if time.Now().After(deadline) {
			t.Fatalf("substrate never started %d goroutines for the connection", wanted)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// rawWSPeer is a bare gorilla client of /v1/ws. Once reading, it counts the
// pings it is sent and answers them only if told to.
type rawWSPeer struct {
	socket        *gws.Conn
	pingsReceived atomic.Int32
	// ended is closed when the socket ends; frames and closeCode are set
	// before that.
	ended  chan struct{}
	frames chan ws.AttachmentType
	// closeCode is the close frame's code; gorilla reports 1006 when the
	// socket ended without one, and 0 means some other read error.
	closeCode int
}

func dialRawWSPeer(t *testing.T, wsURL string) *rawWSPeer {
	t.Helper()
	dialer := &gws.Dialer{HandshakeTimeout: 5 * time.Second}
	socket, resp, err := dialer.Dial(wsURL, nil)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatalf("dial /v1/ws: %v", err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	return &rawWSPeer{socket: socket, ended: make(chan struct{}), frames: make(chan ws.AttachmentType, 16)}
}

func wsURLOf(srv *httptest.Server) string {
	serverURL, _ := url.Parse(srv.URL)
	return "ws://" + serverURL.Host + "/v1/ws"
}

func (p *rawWSPeer) sendFrame(t *testing.T, frameType ws.AttachmentType, payload json.RawMessage) {
	t.Helper()
	frame, err := json.Marshal(ws.AttachmentMessage{Type: frameType, Payload: payload})
	if err != nil {
		t.Fatalf("marshal %s: %v", frameType, err)
	}
	if err := p.socket.WriteMessage(gws.TextMessage, frame); err != nil {
		t.Fatalf("send %s: %v", frameType, err)
	}
}

func (p *rawWSPeer) sendHello(t *testing.T, nodeID string) {
	t.Helper()
	payload, _ := json.Marshal(ws.HelloPayload{NodeID: nodeID, Enclave: "default", Capabilities: ws.Capabilities{Inbound: "false"}})
	p.sendFrame(t, ws.AttachmentTypeHello, payload)
}

// read starts the read loop.
func (p *rawWSPeer) read(answerPings bool) {
	p.socket.SetPingHandler(func(appData string) error {
		p.pingsReceived.Add(1)
		if answerPings {
			_ = p.socket.WriteControl(gws.PongMessage, []byte(appData), time.Now().Add(time.Second))
		}
		return nil
	})
	go func() {
		defer close(p.ended)
		for {
			_, data, err := p.socket.ReadMessage()
			if err != nil {
				var closeErr *gws.CloseError
				if errors.As(err, &closeErr) {
					p.closeCode = closeErr.Code
				}
				return
			}
			var envelope ws.AttachmentMessage
			if json.Unmarshal(data, &envelope) == nil {
				select {
				case p.frames <- envelope.Type:
				default:
				}
			}
		}
	}()
}

func (p *rawWSPeer) waitFrame(t *testing.T, wanted ws.AttachmentType) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case got := <-p.frames:
			if got == wanted {
				return
			}
		case <-p.ended:
			t.Fatalf("socket ended (close code %d) before a %s frame", p.closeCode, wanted)
		case <-timeout:
			t.Fatalf("no %s frame within 10s", wanted)
		}
	}
}

func (p *rawWSPeer) waitEnded(t *testing.T, what string) {
	t.Helper()
	select {
	case <-p.ended:
	case <-time.After(15 * time.Second):
		t.Fatalf("%s: the substrate still holds the socket open after 15s", what)
	}
}

// closeAbruptly drops the TCP connection with a reset and no close frame,
// as a crashed host or a severed path would.
func (p *rawWSPeer) closeAbruptly(t *testing.T) {
	t.Helper()
	if tcpConn, ok := p.socket.NetConn().(*net.TCPConn); ok {
		_ = tcpConn.SetLinger(0)
	}
	if err := p.socket.NetConn().Close(); err != nil {
		t.Fatalf("close socket: %v", err)
	}
}

func waitChildCount(t *testing.T, treeManager *tree.Manager, wanted int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for treeManager.ChildCount() != wanted {
		if time.Now().After(deadline) {
			t.Fatalf("ChildCount = %d, want %d", treeManager.ChildCount(), wanted)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func substrateTreeOptions(change func(*tree.Options)) tree.Options {
	options := tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren}
	if change != nil {
		change(&options)
	}
	return options
}

// TestWSSubstrateEvictsChildThatStopsAnsweringPings pins #140 through the
// node's own handler: a child that attaches and then answers no pings, which
// is what a half-open socket looks like from here, is pinged MaxMissedPongs
// times and then dropped. It leaves the children map, its socket is closed,
// and no goroutine is left. Without a substrate-side heartbeat it would stay
// attached for as long as the test cared to wait.
func TestWSSubstrateEvictsChildThatStopsAnsweringPings(t *testing.T) {
	const heartbeatInterval = 25 * time.Millisecond
	waitNoAttachmentGoroutines(t, "before the test")
	srv, _, treeManager, cleanup := newSubstrateTestServerWithTree(t, 1, 5*time.Second,
		substrateTreeOptions(func(o *tree.Options) { o.HeartbeatInterval = heartbeatInterval }))
	defer cleanup()

	child := dialRawWSPeer(t, wsURLOf(srv))
	child.read(false)
	heartbeatStartsAfter := time.Now()
	child.sendHello(t, "silent-child")
	child.waitFrame(t, ws.AttachmentTypeWelcome)

	child.waitEnded(t, "silent child")
	earliest := time.Duration(ws.MaxMissedPongs+1) * heartbeatInterval
	if elapsed := time.Since(heartbeatStartsAfter); elapsed < earliest {
		t.Fatalf("child dropped after %v, before the %v bound", elapsed, earliest)
	}
	if got := child.pingsReceived.Load(); got != ws.MaxMissedPongs {
		t.Fatalf("silent child received %d pings, want exactly %d", got, ws.MaxMissedPongs)
	}
	waitChildCount(t, treeManager, 0)
	waitNoAttachmentGoroutines(t, "after the silent child was dropped")
}

// TestWSSubstrateKeepsIdleChildThatAnswersPings: a child that sends nothing
// after hello but answers pings is still attached after three times as many
// pings as it takes to drop a silent one.
func TestWSSubstrateKeepsIdleChildThatAnswersPings(t *testing.T) {
	const pingsToAnswer = 3 * (ws.MaxMissedPongs + 1)
	srv, _, treeManager, cleanup := newSubstrateTestServerWithTree(t, 1, 5*time.Second,
		substrateTreeOptions(func(o *tree.Options) { o.HeartbeatInterval = 100 * time.Millisecond }))
	defer cleanup()

	child := dialRawWSPeer(t, wsURLOf(srv))
	child.read(true)
	child.sendHello(t, "idle-child")
	child.waitFrame(t, ws.AttachmentTypeWelcome)

	deadline := time.Now().Add(30 * time.Second)
	for child.pingsReceived.Load() < pingsToAnswer {
		select {
		case <-child.ended:
			t.Fatalf("idle child dropped after answering %d pings", child.pingsReceived.Load())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d pings arrived in 30s", child.pingsReceived.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !treeManager.HasChild("idle-child") {
		t.Fatal("a child that answered every ping was evicted")
	}
}

// TestWSSubstrateEvictsChildWhoseSocketIsReset is the TCP-failure case: the
// child's connection is reset with no close frame. The substrate's read
// fails at once, so the child is evicted long before the heartbeat (left at
// its 30s default here) would notice.
func TestWSSubstrateEvictsChildWhoseSocketIsReset(t *testing.T) {
	waitNoAttachmentGoroutines(t, "before the test")
	srv, _, treeManager, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	child := dialRawWSPeer(t, wsURLOf(srv))
	child.read(true)
	child.sendHello(t, "reset-child")
	child.waitFrame(t, ws.AttachmentTypeWelcome)
	waitChildCount(t, treeManager, 1)

	child.closeAbruptly(t)
	waitChildCount(t, treeManager, 0)
	waitNoAttachmentGoroutines(t, "after the child's socket was reset")
}

// wsChildProcessURLEnv makes TestHelperWSChildProcess act as a child process.
const wsChildProcessURLEnv = "SOPHOLETH_TEST_WS_CHILD_URL"

// TestHelperWSChildProcess is not a test. Run in a separate process by
// TestWSSubstrateEvictsKilledChildProcess, it attaches to the substrate at
// the URL in wsChildProcessURLEnv, reports "attached" on stdout, and then
// answers pings until it is killed.
func TestHelperWSChildProcess(t *testing.T) {
	substrateURL := os.Getenv(wsChildProcessURLEnv)
	if substrateURL == "" {
		return
	}
	child := dialRawWSPeer(t, substrateURL)
	child.read(true)
	child.sendHello(t, "killed-child")
	child.waitFrame(t, ws.AttachmentTypeWelcome)
	fmt.Println("attached")
	<-child.ended
}

// TestWSSubstrateEvictsKilledChildProcess kills a real child process with
// SIGKILL: the peer gets no chance to send a close frame or run any code.
// The substrate must evict it. On one host the kernel closes the dead
// process's socket, so the substrate sees the connection end; a peer whose
// host vanishes sends nothing at all, and that case is the silent-child test
// above.
func TestWSSubstrateEvictsKilledChildProcess(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a child process")
	}
	waitNoAttachmentGoroutines(t, "before the test")
	srv, _, treeManager, cleanup := newSubstrateTestServer(t)
	defer cleanup()

	childProcess := exec.Command(os.Args[0], "-test.run=^TestHelperWSChildProcess$", "-test.timeout=2m")
	childProcess.Env = append(os.Environ(), wsChildProcessURLEnv+"="+wsURLOf(srv))
	childOutput, err := childProcess.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := childProcess.Start(); err != nil {
		t.Fatalf("start child process: %v", err)
	}
	childExited := false
	defer func() {
		if !childExited {
			_ = childProcess.Process.Kill()
			_ = childProcess.Wait()
		}
	}()

	attached := make(chan bool, 1)
	go func() {
		outputLines := bufio.NewScanner(childOutput)
		for outputLines.Scan() {
			if strings.TrimSpace(outputLines.Text()) == "attached" {
				attached <- true
				return
			}
		}
		attached <- false
	}()
	select {
	case ok := <-attached:
		if !ok {
			t.Fatal("child process exited without attaching")
		}
	case <-time.After(60 * time.Second):
		t.Fatal("child process did not attach within 60s")
	}
	if !treeManager.HasChild("killed-child") {
		t.Fatal("child process reported attached but the substrate has no such child")
	}

	if err := childProcess.Process.Kill(); err != nil {
		t.Fatalf("SIGKILL child process: %v", err)
	}
	_ = childProcess.Wait()
	childExited = true

	waitChildCount(t, treeManager, 0)
	waitNoAttachmentGoroutines(t, "after the child process was killed")
}

// unattachedCase is one way a connection accepted on /v1/ws can fail to
// become a child (#144).
type unattachedCase struct {
	name        string
	treeOptions func(*tree.Options)
	// act drives the connection into the state under test, after the
	// substrate has started its goroutines for it.
	act func(t *testing.T, peer *rawWSPeer)
	// wantCloseCodes lists the close codes the client may see when the
	// substrate is left to finish on its own; nil for a case where the
	// client closes the socket itself.
	wantCloseCodes []int
}

// longHelloTimeout keeps the no-hello watchdog out of the cases that are not
// about it: with it, a watchdog that outlived its connection would still be
// running when the test looks.
const longHelloTimeout = 10 * time.Minute

var unattachedCases = []unattachedCase{
	{
		name:        "malformed hello",
		treeOptions: func(o *tree.Options) { o.HelloTimeout = longHelloTimeout },
		act: func(t *testing.T, peer *rawWSPeer) {
			peer.read(false)
			// A hello whose payload is valid JSON but not a hello object.
			peer.sendFrame(t, ws.AttachmentTypeHello, json.RawMessage(`"not a hello"`))
		},
		wantCloseCodes: []int{gws.CloseUnsupportedData},
	},
	{
		// #178: refused by HandleHello and closed like a malformed hello.
		name:        "hello with an empty node ID",
		treeOptions: func(o *tree.Options) { o.HelloTimeout = longHelloTimeout },
		act: func(t *testing.T, peer *rawWSPeer) {
			peer.read(false)
			peer.sendHello(t, "")
		},
		wantCloseCodes: []int{gws.CloseUnsupportedData},
	},
	{
		name:        "immediate close after upgrade",
		treeOptions: func(o *tree.Options) { o.HelloTimeout = longHelloTimeout },
		act: func(t *testing.T, peer *rawWSPeer) {
			peer.closeAbruptly(t)
		},
	},
	{
		name: "rejected hello",
		treeOptions: func(o *tree.Options) {
			o.HelloTimeout = longHelloTimeout
			o.MaxChildren = 0 // every hello is redirected
		},
		act: func(t *testing.T, peer *rawWSPeer) {
			peer.read(false)
			peer.sendHello(t, "rejected-child")
			peer.waitFrame(t, ws.AttachmentTypeGoodbye)
		},
		wantCloseCodes: []int{gws.CloseNormalClosure},
	},
	{
		name:        "no hello before the timeout",
		treeOptions: func(o *tree.Options) { o.HelloTimeout = 150 * time.Millisecond },
		act: func(t *testing.T, peer *rawWSPeer) {
			peer.read(false)
		},
		wantCloseCodes: []int{gws.CloseProtocolError},
	},
}

func closeCodeIn(code int, allowed []int) bool {
	for _, allowedCode := range allowed {
		if code == allowedCode {
			return true
		}
	}
	return false
}

// TestWSUnattachedConnectionLeavesNothingBehind pins #144. However a
// connection fails to become a child, the substrate closes its socket and
// every goroutine started for it exits, including the supervisor that runs
// the no-hello watchdog: it does not sit out the rest of the hello timeout.
// No such connection is ever pinged.
func TestWSUnattachedConnectionLeavesNothingBehind(t *testing.T) {
	for _, unattached := range unattachedCases {
		t.Run(unattached.name, func(t *testing.T) {
			waitNoAttachmentGoroutines(t, "before the test")
			srv, _, treeManager, cleanup := newSubstrateTestServerWithTree(t, 1, 5*time.Second,
				substrateTreeOptions(func(o *tree.Options) {
					o.HeartbeatInterval = 5 * time.Millisecond
					unattached.treeOptions(o)
				}))
			defer cleanup()

			peer := dialRawWSPeer(t, wsURLOf(srv))
			// The supervisor and the read loop: the substrate has adopted
			// the connection.
			waitAttachmentGoroutinesAtLeast(t, 2)
			unattached.act(t, peer)

			if unattached.wantCloseCodes != nil {
				peer.waitEnded(t, unattached.name)
				if !closeCodeIn(peer.closeCode, unattached.wantCloseCodes) {
					t.Fatalf("close code %d, want one of %v", peer.closeCode, unattached.wantCloseCodes)
				}
			}
			waitNoAttachmentGoroutines(t, "after "+unattached.name)
			if got := treeManager.ChildCount(); got != 0 {
				t.Fatalf("ChildCount = %d, want 0", got)
			}
			if got := peer.pingsReceived.Load(); got != 0 {
				t.Fatalf("a connection that never attached was pinged %d times", got)
			}
		})
	}
}

// TestWSShutdownWithUnattachedConnectionPending stops the tree manager while
// each of those connections is still in flight, and with an attached child
// whose heartbeat is running. Stop must return, and once it has no goroutine
// may be left and the client's socket must be closed. A second Stop (from
// cleanup) is harmless.
func TestWSShutdownWithUnattachedConnectionPending(t *testing.T) {
	pendingCases := append([]unattachedCase{}, unattachedCases...)
	for caseIndex := range pendingCases {
		if pendingCases[caseIndex].name == "no hello before the timeout" {
			// Pending means the timeout has not fired yet.
			pendingCases[caseIndex].treeOptions = func(o *tree.Options) { o.HelloTimeout = longHelloTimeout }
		}
	}
	pendingCases = append(pendingCases, unattachedCase{
		name:        "attached child with a running heartbeat",
		treeOptions: func(o *tree.Options) { o.HelloTimeout = longHelloTimeout },
		act: func(t *testing.T, peer *rawWSPeer) {
			peer.read(true)
			peer.sendHello(t, "attached-child")
			peer.waitFrame(t, ws.AttachmentTypeWelcome)
		},
	})

	for _, pending := range pendingCases {
		t.Run(pending.name, func(t *testing.T) {
			waitNoAttachmentGoroutines(t, "before the test")
			srv, _, treeManager, cleanup := newSubstrateTestServerWithTree(t, 1, 5*time.Second,
				substrateTreeOptions(func(o *tree.Options) {
					o.HeartbeatInterval = 5 * time.Millisecond
					pending.treeOptions(o)
				}))
			defer cleanup()

			peer := dialRawWSPeer(t, wsURLOf(srv))
			waitAttachmentGoroutinesAtLeast(t, 2)
			pending.act(t, peer)

			stopReturned := make(chan struct{})
			go func() {
				treeManager.Stop()
				close(stopReturned)
			}()
			select {
			case <-stopReturned:
			case <-time.After(20 * time.Second):
				t.Fatalf("Stop did not return within 20s:\n%s", strings.Join(attachmentGoroutines(), "\n\n"))
			}
			// Stop has joined them all. A goroutine that has signalled its
			// WaitGroup can still be on its way out for an instant, which
			// is all this short allowance is for.
			waitNoAttachmentGoroutinesWithin(t, "when Stop returned", 2*time.Second)

			// The socket is closed too: the client's read ends. (A client
			// that closed its own socket has nothing left to read.)
			if pending.name != "immediate close after upgrade" {
				peer.waitEnded(t, pending.name)
			}
		})
	}
}
