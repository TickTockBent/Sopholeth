package main

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"sopholeth/internal/transport/ws"
	"sopholeth/internal/tree"
)

// The transient participation matrix (#147), in-process rows: fan-out across
// several substrates, loss of the parent by TCP reset and by silence, seed
// fallback, and a substrate at its child limit. The harness is in
// ws_matrix_harness_test.go. The rows that need the node binary (--mcp, and
// SIGTERM with children attached) are in ws_transient_process_test.go.
//
// In every test here the transient under observation has no HTTP listener
// and is in no substrate's peer table, so its WebSocket attachment is the
// only way a value can reach its store.

// requireNotAGossipPeer fails if any of the nodes lists transientID as a
// peer, which would give writes a second way to reach it.
func requireNotAGossipPeer(t *testing.T, transientID string, nodes ...*matrixNode) {
	t.Helper()
	for _, candidate := range nodes {
		for _, peer := range candidate.clusterNode.Topology() {
			if string(peer.ID) == transientID {
				t.Fatalf("%s lists %s as a gossip peer, so HTTP gossip could have delivered the write", candidate.nodeID, transientID)
			}
		}
	}
}

// TestWSTransientReceivesWritesAcceptedByAnySubstrate is the multi-substrate
// fan-out row: three substrates in one enclave and a transient attached to
// the first. A write accepted by a substrate the transient is not attached
// to reaches the transient through its parent (HTTP gossip to the parent,
// then down the attachment), and so does a write accepted by the parent.
// The values are arbitrary bytes and must arrive byte for byte.
func TestWSTransientReceivesWritesAcceptedByAnySubstrate(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrates := startMatrixSubstrates(t, tree.Options{MaxChildren: tree.DefaultMaxChildren},
		"fanout-substrate-1", "fanout-substrate-2", "fanout-substrate-3")
	parent, secondSubstrate, thirdSubstrate := substrates[0], substrates[1], substrates[2]

	transient := startMatrixTransient(t, "fanout-transient", nil, 0)
	transient.attachTo(t, parent)
	if secondSubstrate.treeManager.ChildCount() != 0 || thirdSubstrate.treeManager.ChildCount() != 0 {
		t.Fatalf("the transient must be a child of %s only; child counts: %d and %d",
			parent.nodeID, secondSubstrate.treeManager.ChildCount(), thirdSubstrate.treeManager.ChildCount())
	}

	for writeIndex, write := range []struct {
		acceptedBy *matrixNode
		key        string
		valueSize  int
	}{
		{secondSubstrate, "fanout-from-second", 4096},
		{thirdSubstrate, "fanout-from-third", 257},
		{parent, "fanout-from-parent", 65536},
	} {
		value := arbitraryBytes(uint64(writeIndex+1), write.valueSize)
		putValue(t, write.acceptedBy, write.key, value)
		waitForStoredValue(t, transient.nodeID, transient.clusterNode, write.key, value)
		for _, substrate := range substrates {
			waitForStoredValue(t, substrate.nodeID, substrate.clusterNode, write.key, value)
		}
	}
	requireNotAGossipPeer(t, transient.nodeID, substrates...)
	if got := transient.parentID(); got != parent.nodeID {
		t.Fatalf("the transient's parent is %q at the end, want %s throughout", got, parent.nodeID)
	}
}

// TestWSTransientWriteReachesTransientOnAnotherSubstrate is the "transient A
// writes, transient B sees it" case of the ticket: two substrates with a
// transient on each. The writing transient is a full node with an HTTP
// listener, because a transient's own write travels by HTTP gossip and never
// up its attachment. The receiving transient has no HTTP listener, so the
// write can reach it only down its own parent's attachment.
func TestWSTransientWriteReachesTransientOnAnotherSubstrate(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrates := startMatrixSubstrates(t, tree.Options{MaxChildren: tree.DefaultMaxChildren},
		"pair-substrate-1", "pair-substrate-2")
	firstSubstrate, secondSubstrate := substrates[0], substrates[1]

	writer := startMatrixNode(t, "pair-writer-transient",
		[]string{firstSubstrate.seedAddress(), secondSubstrate.seedAddress()},
		tree.Options{Inbound: tree.InboundFalse})
	waitUntil(t, "the writing transient to list both substrates as peers", func() bool {
		return len(writer.clusterNode.Topology()) == 2
	})
	writerConnection, err := ws.ConnectToSubstrate(t.Context(), "127.0.0.1", firstSubstrate.httpPort, "", 10*time.Second)
	if err != nil {
		t.Fatalf("writer dial: %v", err)
	}
	if _, err := writer.treeManager.Attach(t.Context(), writerConnection); err != nil {
		t.Fatalf("writer attach: %v", err)
	}

	reader := startMatrixTransient(t, "pair-reader-transient", nil, 0)
	reader.attachTo(t, secondSubstrate)

	value := arbitraryBytes(11, 2048)
	putValue(t, writer, "pair-written-by-transient", value)
	waitForStoredValue(t, reader.nodeID, reader.clusterNode, "pair-written-by-transient", value)
	waitForStoredValue(t, firstSubstrate.nodeID, firstSubstrate.clusterNode, "pair-written-by-transient", value)
	waitForStoredValue(t, secondSubstrate.nodeID, secondSubstrate.clusterNode, "pair-written-by-transient", value)
	requireNotAGossipPeer(t, reader.nodeID, firstSubstrate, secondSubstrate, writer)
}

// parentFault is one way a transient's connection to its parent can die
// without a WebSocket close frame.
type parentFault struct {
	name string
	// heartbeatInterval is the transient's and the substrates' ping
	// interval; 0 leaves the 30-second default.
	heartbeatInterval time.Duration
	inject            func(t *testing.T, proxy *severableProxy)
}

// runParentLossScenario attaches a transient to the first of three
// substrates through a severableProxy, breaks that connection with fault,
// and checks the contract: the transient notices, attaches to another
// substrate, receives the writes made after that, and never receives the
// write made while it was detached, although its new parent holds it.
//
// The test decides how long the transient stays detached: its dialer is
// held from before the fault until the detached write is stored on every
// substrate, so the write cannot race the reattach.
func runParentLossScenario(t *testing.T, fault parentFault) {
	expectNoAttachmentGoroutinesAtEnd(t)
	substrates := startMatrixSubstrates(t,
		tree.Options{MaxChildren: tree.DefaultMaxChildren, HeartbeatInterval: fault.heartbeatInterval},
		"loss-substrate-1", "loss-substrate-2", "loss-substrate-3")
	lostParent := substrates[0]
	proxy := startSeverableProxy(t, lostParent.seedAddress())

	seedAddresses := []string{substrates[0].seedAddress(), substrates[1].seedAddress(), substrates[2].seedAddress()}
	transient := startMatrixTransient(t, "loss-transient", seedAddresses, fault.heartbeatInterval)
	transient.dialer.rewritePort(lostParent.httpPort, proxy.port())
	transient.attachTo(t, lostParent)
	if proxy.linkCount() != 1 {
		t.Fatalf("the attachment does not run through the proxy: it carries %d connections", proxy.linkCount())
	}

	valueBefore := arbitraryBytes(21, 1024)
	putValue(t, substrates[1], "loss-before-fault", valueBefore)
	waitForStoredValue(t, transient.nodeID, transient.clusterNode, "loss-before-fault", valueBefore)

	var parentCloseCode atomic.Int64
	transient.treeManager.Parent().AddCloseHandler(func(code int, reason string) {
		parentCloseCode.Store(int64(code))
	})

	transient.dialer.hold()
	faultInjectedAt := time.Now()
	fault.inject(t, proxy)
	waitUntil(t, "the transient to notice that its parent is gone", func() bool {
		return transient.treeManager.Parent() == nil
	})
	t.Logf("%s: parent loss noticed after %v", fault.name, time.Since(faultInjectedAt))
	waitUntil(t, "the lost connection's close handlers to run", func() bool { return parentCloseCode.Load() != 0 })
	if got := parentCloseCode.Load(); got != gws.CloseAbnormalClosure {
		t.Fatalf("the parent connection closed with code %d, want %d: the fault must not look like a clean close",
			got, gws.CloseAbnormalClosure)
	}
	waitUntil(t, lostParent.nodeID+" to drop the child", func() bool {
		return !lostParent.treeManager.HasChild(transient.nodeID)
	})
	waitUntil(t, "the reattach loop to reach a dial", func() bool { return transient.dialer.waitingDialCount() > 0 })

	// Written while the transient has no parent. Every substrate stores it,
	// so whichever one the transient attaches to next holds it.
	valueWhileDetached := arbitraryBytes(22, 1024)
	putValue(t, substrates[1], "loss-while-detached", valueWhileDetached)
	for _, substrate := range substrates {
		waitForStoredValue(t, substrate.nodeID, substrate.clusterNode, "loss-while-detached", valueWhileDetached)
	}
	if transient.treeManager.Parent() != nil {
		t.Fatal("the transient attached while its dialer was held")
	}

	transient.dialer.release()
	waitUntil(t, "the transient to attach to another substrate", func() bool { return transient.parentID() != "" })
	newParentID := transient.parentID()
	var newParent *matrixNode
	for _, substrate := range substrates[1:] {
		if substrate.nodeID == newParentID {
			newParent = substrate
		}
	}
	if newParent == nil {
		t.Fatalf("the transient attached to %q, want one of the two substrates it had not lost", newParentID)
	}
	waitUntil(t, newParent.nodeID+" to register the transient", func() bool {
		return newParent.treeManager.HasChild(transient.nodeID)
	})

	// Writes made after the reattach arrive: one accepted by the new parent,
	// one by the substrate the transient lost, which is still in the mesh.
	valueOnNewParent := arbitraryBytes(23, 1024)
	putValue(t, newParent, "loss-after-reattach-on-new-parent", valueOnNewParent)
	waitForStoredValue(t, transient.nodeID, transient.clusterNode, "loss-after-reattach-on-new-parent", valueOnNewParent)
	valueOnLostParent := arbitraryBytes(24, 1024)
	putValue(t, lostParent, "loss-after-reattach-on-lost-parent", valueOnLostParent)
	waitForStoredValue(t, transient.nodeID, transient.clusterNode, "loss-after-reattach-on-lost-parent", valueOnLostParent)

	// No backfill. The new parent holds the detached write and sends frames
	// in order, so a copy sent on attach would have arrived before the two
	// writes above.
	waitForStoredValue(t, newParent.nodeID, newParent.clusterNode, "loss-while-detached", valueWhileDetached)
	requireNotStored(t, transient.nodeID, transient.clusterNode, "loss-while-detached",
		"a write made while the transient was detached was delivered after it reattached; reattaching does not backfill")
	requireNotAGossipPeer(t, transient.nodeID, substrates...)
	t.Logf("%s: reattached to %s; dials after the fault (advertised ports): %v", fault.name, newParentID, transient.dialer.attemptedPorts()[1:])
}

// TestWSTransientReattachesAfterParentConnectionReset is the abrupt-loss
// row: the TCP connection to the parent is reset (SetLinger(0) and Close on
// the proxy's side of it), with no WebSocket close frame. The transient's
// read fails at once, so it notices without waiting for the heartbeat. The
// second case leaves the heartbeat at its 30-second default, where the
// silent-peer bound is 120 seconds and the test's waits are 30: there the
// heartbeat cannot be what noticed.
func TestWSTransientReattachesAfterParentConnectionReset(t *testing.T) {
	for _, fault := range []parentFault{
		{
			name:              "short heartbeat",
			heartbeatInterval: matrixHeartbeatInterval,
			inject:            func(t *testing.T, proxy *severableProxy) { proxy.reset(t) },
		},
		{
			name:   "default heartbeat",
			inject: func(t *testing.T, proxy *severableProxy) { proxy.reset(t) },
		},
	} {
		t.Run(fault.name, func(t *testing.T) { runParentLossScenario(t, fault) })
	}
}

// TestWSTransientReattachesAfterParentGoesSilent is the held-connection row:
// the parent stops reading and writing and closes nothing. Only the
// transient's heartbeat can notice, after matrixSilentPeerBound with the
// injected interval. The proxy never closes the connection, so the close
// the transient reports is its own.
func TestWSTransientReattachesAfterParentGoesSilent(t *testing.T) {
	runParentLossScenario(t, parentFault{
		name:              "silent parent",
		heartbeatInterval: matrixHeartbeatInterval,
		inject:            func(t *testing.T, proxy *severableProxy) { proxy.freeze() },
	})
}

// TestSeverableProxyFaults checks the fault injector itself: reset must
// reach the client as a TCP reset, not a clean end of stream, and freeze
// must leave the connection open and unanswered.
func TestSeverableProxyFaults(t *testing.T) {
	startEcho := func(t *testing.T) string {
		t.Helper()
		echoListener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("echo listen: %v", err)
		}
		t.Cleanup(func() { echoListener.Close() })
		go func() {
			for {
				accepted, err := echoListener.Accept()
				if err != nil {
					return
				}
				go func() {
					defer accepted.Close()
					_, _ = io.Copy(accepted, accepted)
				}()
			}
		}()
		return echoListener.Addr().String()
	}
	connectThrough := func(t *testing.T, proxy *severableProxy) net.Conn {
		t.Helper()
		client, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(proxy.port())), 5*time.Second)
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		t.Cleanup(func() { client.Close() })
		_ = client.SetDeadline(time.Now().Add(matrixWait))
		if _, err := client.Write([]byte("echo")); err != nil {
			t.Fatalf("write through proxy: %v", err)
		}
		echoed := make([]byte, 4)
		if _, err := io.ReadFull(client, echoed); err != nil || string(echoed) != "echo" {
			t.Fatalf("echo through proxy: %q, %v", echoed, err)
		}
		return client
	}

	t.Run("reset", func(t *testing.T) {
		proxy := startSeverableProxy(t, startEcho(t))
		client := connectThrough(t, proxy)
		proxy.reset(t)
		_, err := client.Read(make([]byte, 1))
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("read after reset: %v, want a connection reset", err)
		}
		refused, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(proxy.port())), 5*time.Second)
		if err == nil {
			refused.Close()
			t.Fatal("the proxy accepted a connection after reset")
		}
	})
	t.Run("freeze", func(t *testing.T) {
		proxy := startSeverableProxy(t, startEcho(t))
		client := connectThrough(t, proxy)
		proxy.freeze()
		if _, err := client.Write([]byte("lost")); err != nil {
			t.Fatalf("write to a frozen proxy: %v; the connection must stay open", err)
		}
		_ = client.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		read, err := client.Read(make([]byte, 4))
		var networkError net.Error
		if read != 0 || !errors.As(err, &networkError) || !networkError.Timeout() {
			t.Fatalf("read from a frozen proxy: %d bytes, %v; want nothing and a timeout", read, err)
		}
	})
}

// TestWSTransientFallsBackThroughItsSeeds is the seed fallback row, through
// StartAttach as main calls it. The first seed refuses the TCP connection.
// The second is reachable but takes no children: either it is not a
// substrate (/v1/ws answers 404) or it is at its child limit (the hello is
// answered with a goodbye). The third accepts. The transient must end up on
// the third after exactly one dial of each, in order: a fourth dial would
// mean a whole cycle failed and the transient sat out a backoff.
func TestWSTransientFallsBackThroughItsSeeds(t *testing.T) {
	for _, secondSeed := range []struct {
		name string
		// start returns the second seed and whether dialing it succeeds.
		start func(t *testing.T) (refusing *matrixNode, dialSucceeds bool)
	}{
		{
			name: "second seed is not a substrate",
			start: func(t *testing.T) (*matrixNode, bool) {
				return startMatrixNode(t, "fallback-not-a-substrate", nil, tree.Options{Inbound: tree.InboundFalse}), false
			},
		},
		{
			name: "second seed is at its child limit",
			start: func(t *testing.T) (*matrixNode, bool) {
				fullSubstrate := startMatrixNode(t, "fallback-full-substrate", nil,
					tree.Options{Inbound: tree.InboundTrue, MaxChildren: 1})
				occupant := startMatrixTransient(t, "fallback-occupant", nil, 0)
				occupant.attachTo(t, fullSubstrate)
				return fullSubstrate, true
			},
		},
	} {
		t.Run(secondSeed.name, func(t *testing.T) {
			expectNoAttachmentGoroutinesAtEnd(t)
			refusingPort := reserveRefusingPort(t)
			refusingSeed, secondDialSucceeds := secondSeed.start(t)
			childrenOfRefusingSeed := refusingSeed.treeManager.ChildCount()
			acceptingSubstrate := startMatrixNode(t, "fallback-accepting-substrate", nil,
				tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})

			transient := startMatrixTransient(t, "fallback-transient", []string{
				net.JoinHostPort("127.0.0.1", strconv.Itoa(refusingPort)),
				refusingSeed.seedAddress(),
				acceptingSubstrate.seedAddress(),
			}, 0)
			transient.treeManager.StartAttach()

			waitUntil(t, "the transient to attach", func() bool { return transient.parentID() != "" })
			if got := transient.parentID(); got != acceptingSubstrate.nodeID {
				t.Fatalf("the transient attached to %q, want the third seed %s", got, acceptingSubstrate.nodeID)
			}
			waitUntil(t, "the third seed to register the transient", func() bool {
				return acceptingSubstrate.treeManager.HasChild(transient.nodeID)
			})

			attempts := transient.dialer.attemptsSnapshot()
			wantPorts := []int{refusingPort, refusingSeed.httpPort, acceptingSubstrate.httpPort}
			if gotPorts := transient.dialer.attemptedPorts(); !slices.Equal(gotPorts, wantPorts) {
				t.Fatalf("dialed ports %v, want each seed once and in order: %v", gotPorts, wantPorts)
			}
			if !errors.Is(attempts[0].err, syscall.ECONNREFUSED) {
				t.Fatalf("first seed: dial error %v, want connection refused", attempts[0].err)
			}
			if secondDialSucceeds != (attempts[1].err == nil) {
				t.Fatalf("second seed: dial error %v, want success=%v", attempts[1].err, secondDialSucceeds)
			}
			if attempts[2].err != nil {
				t.Fatalf("third seed: dial error %v", attempts[2].err)
			}
			if got := refusingSeed.treeManager.ChildCount(); got != childrenOfRefusingSeed {
				t.Fatalf("the second seed has %d children, want %d as before", got, childrenOfRefusingSeed)
			}

			value := arbitraryBytes(31, 512)
			putValue(t, acceptingSubstrate, "fallback-after-attach", value)
			waitForStoredValue(t, transient.nodeID, transient.clusterNode, "fallback-after-attach", value)
		})
	}
}

// readRedirect says hello to target as nodeID over a bare socket and returns
// the goodbye it is answered with and the close code that follows.
func readRedirect(t *testing.T, target *matrixNode, nodeID string) (ws.GoodbyePayload, int) {
	t.Helper()
	socket, response, err := (&gws.Dialer{HandshakeTimeout: 10 * time.Second}).Dial(
		"ws://"+target.seedAddress()+"/v1/ws", nil)
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		t.Fatalf("dial /v1/ws of %s: %v", target.nodeID, err)
	}
	defer socket.Close()
	helloPayload, _ := json.Marshal(ws.HelloPayload{NodeID: nodeID, Enclave: "default", Capabilities: ws.Capabilities{Inbound: "false"}})
	helloFrame, _ := json.Marshal(ws.AttachmentMessage{Type: ws.AttachmentTypeHello, Payload: helloPayload})
	if err := socket.WriteMessage(gws.TextMessage, helloFrame); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	_ = socket.SetReadDeadline(time.Now().Add(matrixWait))
	_, frame, err := socket.ReadMessage()
	if err != nil {
		t.Fatalf("no frame in answer to the hello: %v", err)
	}
	var envelope ws.AttachmentMessage
	var goodbye ws.GoodbyePayload
	if err := json.Unmarshal(frame, &envelope); err != nil || envelope.Type != ws.AttachmentTypeGoodbye {
		t.Fatalf("the hello was answered with a %q frame (%v), want a goodbye", envelope.Type, err)
	}
	if err := json.Unmarshal(envelope.Payload, &goodbye); err != nil {
		t.Fatalf("decode goodbye: %v", err)
	}
	_, _, err = socket.ReadMessage()
	var closeError *gws.CloseError
	if !errors.As(err, &closeError) {
		t.Fatalf("after the goodbye the socket ended with %v, want a close frame", err)
	}
	return goodbye, closeError.Code
}

// TestWSSubstrateAtChildLimitTurnsSecondTransientAway is the capacity row,
// with NODE_MAX_CHILDREN=1 on one of two meshed substrates. A second hello
// is answered with a goodbye that says why and names the other substrate,
// and the connection is closed with 1000. The child already attached is not
// disturbed. A second transient whose seed list holds both substrates ends
// up on the other one and receives writes there.
//
// The goodbye's alternatives are not what gets it there: see
// TestRedirectedTransientFollowsGoodbyeAlternatives in internal/tree.
func TestWSSubstrateAtChildLimitTurnsSecondTransientAway(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	fullSubstrate := startMatrixNode(t, "limit-full-substrate", nil,
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: 1})
	otherSubstrate := startMatrixNode(t, "limit-other-substrate", []string{fullSubstrate.seedAddress()},
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})
	for _, substrate := range []*matrixNode{fullSubstrate, otherSubstrate} {
		waitUntil(t, substrate.nodeID+" to list the other substrate", func() bool {
			return len(substrate.clusterNode.Topology()) == 1
		})
	}

	firstTransient := startMatrixTransient(t, "limit-first-transient", nil, 0)
	firstTransient.attachTo(t, fullSubstrate)

	goodbye, closeCode := readRedirect(t, fullSubstrate, "limit-raw-newcomer")
	if goodbye.Reason != "at capacity" {
		t.Fatalf("goodbye reason %q, want \"at capacity\"", goodbye.Reason)
	}
	if len(goodbye.AlternativeParents) != 1 || goodbye.AlternativeParents[0].ID != otherSubstrate.nodeID ||
		goodbye.AlternativeParents[0].HTTPPort != otherSubstrate.httpPort {
		t.Fatalf("goodbye alternatives %+v, want exactly %s on port %d",
			goodbye.AlternativeParents, otherSubstrate.nodeID, otherSubstrate.httpPort)
	}
	if closeCode != gws.CloseNormalClosure {
		t.Fatalf("the refused connection was closed with %d, want %d", closeCode, gws.CloseNormalClosure)
	}

	secondTransient := startMatrixTransient(t, "limit-second-transient",
		[]string{fullSubstrate.seedAddress(), otherSubstrate.seedAddress()}, 0)
	secondTransient.treeManager.StartAttach()
	waitUntil(t, "the second transient to attach", func() bool { return secondTransient.parentID() != "" })
	if got := secondTransient.parentID(); got != otherSubstrate.nodeID {
		t.Fatalf("the second transient attached to %q, want %s", got, otherSubstrate.nodeID)
	}
	wantPorts := []int{fullSubstrate.httpPort, otherSubstrate.httpPort}
	if gotPorts := secondTransient.dialer.attemptedPorts(); !slices.Equal(gotPorts, wantPorts) {
		t.Fatalf("the second transient dialed ports %v, want its two seeds in order: %v", gotPorts, wantPorts)
	}
	waitUntil(t, "the other substrate to register the second transient", func() bool {
		return otherSubstrate.treeManager.HasChild(secondTransient.nodeID)
	})

	if got := fullSubstrate.treeManager.ChildCount(); got != 1 || !fullSubstrate.treeManager.HasChild(firstTransient.nodeID) {
		t.Fatalf("the full substrate has %d children (first transient attached: %v), want only the first transient",
			got, fullSubstrate.treeManager.HasChild(firstTransient.nodeID))
	}
	if got := firstTransient.parentID(); got != fullSubstrate.nodeID {
		t.Fatalf("the first transient's parent is %q, want %s still", got, fullSubstrate.nodeID)
	}

	value := arbitraryBytes(41, 512)
	putValue(t, fullSubstrate, "limit-after-redirect", value)
	for _, transient := range []*matrixTransient{firstTransient, secondTransient} {
		waitForStoredValue(t, transient.nodeID, transient.clusterNode, "limit-after-redirect", value)
	}
	requireNotAGossipPeer(t, firstTransient.nodeID, fullSubstrate, otherSubstrate)
	requireNotAGossipPeer(t, secondTransient.nodeID, fullSubstrate, otherSubstrate)
	if got := firstTransient.dialer.attemptedPorts(); len(got) != 1 {
		t.Fatalf("the first transient dialed again: %v", got)
	}
}

// TestWSTransientWhoseOnlySeedIsFullFollowsItsGoodbye is the redirect doing
// its job (CLO-886): a transient that knows one substrate, which is at
// NODE_MAX_CHILDREN, is turned away with a goodbye that names another. It
// dials that one in its next attach cycle, one backoff later, attaches and
// receives writes there. The goodbye is the only way it can know of the
// second substrate: it has one seed, no HTTP listener and no earlier welcome.
func TestWSTransientWhoseOnlySeedIsFullFollowsItsGoodbye(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	fullSubstrate := startMatrixNode(t, "onlyseed-full-substrate", nil,
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: 1})
	otherSubstrate := startMatrixNode(t, "onlyseed-other-substrate", []string{fullSubstrate.seedAddress()},
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})
	for _, substrate := range []*matrixNode{fullSubstrate, otherSubstrate} {
		waitUntil(t, substrate.nodeID+" to list the other substrate", func() bool {
			return len(substrate.clusterNode.Topology()) == 1
		})
	}

	occupyingTransient := startMatrixTransient(t, "onlyseed-occupying-transient", nil, 0)
	occupyingTransient.attachTo(t, fullSubstrate)

	redirectedTransient := startMatrixTransient(t, "onlyseed-redirected-transient",
		[]string{fullSubstrate.seedAddress()}, 0)
	redirectedTransient.treeManager.StartAttach()
	waitUntil(t, "the redirected transient to attach", func() bool { return redirectedTransient.parentID() != "" })
	if got := redirectedTransient.parentID(); got != otherSubstrate.nodeID {
		t.Fatalf("the redirected transient attached to %q, want %s, the substrate its full seed named", got, otherSubstrate.nodeID)
	}
	wantPorts := []int{fullSubstrate.httpPort, otherSubstrate.httpPort}
	if gotPorts := redirectedTransient.dialer.attemptedPorts(); !slices.Equal(gotPorts, wantPorts) {
		t.Fatalf("the redirected transient dialed ports %v, want its full seed once and then the substrate the goodbye named: %v",
			gotPorts, wantPorts)
	}
	waitUntil(t, "the other substrate to register the redirected transient", func() bool {
		return otherSubstrate.treeManager.HasChild(redirectedTransient.nodeID)
	})
	if got := fullSubstrate.treeManager.ChildCount(); got != 1 || !fullSubstrate.treeManager.HasChild(occupyingTransient.nodeID) {
		t.Fatalf("the full substrate has %d children (occupying transient attached: %v), want only the occupying transient",
			got, fullSubstrate.treeManager.HasChild(occupyingTransient.nodeID))
	}

	// Written after the attach, on the substrate that turned it away: the
	// value crosses HTTP gossip to the new parent and comes down from there.
	value := arbitraryBytes(43, 512)
	putValue(t, fullSubstrate, "onlyseed-after-redirect", value)
	waitForStoredValue(t, redirectedTransient.nodeID, redirectedTransient.clusterNode, "onlyseed-after-redirect", value)
	requireNotAGossipPeer(t, redirectedTransient.nodeID, fullSubstrate, otherSubstrate)
}

// TestWSSubstrateStopWithTransientsAttached is the in-process half of the
// shutdown row: a substrate is stopped, in main's shutdown order, with three
// transients attached. Each transient is told goodbye and attaches to the
// substrate the goodbye names, and receives writes there. The transients
// attached before that second substrate existed, and have no seeds, so the
// goodbye's alternatives are the only way they can know of it. The leak
// check at the end covers the stopped substrate's goroutines and everyone
// else's.
func TestWSSubstrateStopWithTransientsAttached(t *testing.T) {
	expectNoAttachmentGoroutinesAtEnd(t)
	stoppingSubstrate := startMatrixNode(t, "stop-substrate-leaving", nil,
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})

	var transients []*matrixTransient
	for _, nodeID := range []string{"stop-transient-1", "stop-transient-2", "stop-transient-3"} {
		transient := startMatrixTransient(t, nodeID, nil, 0)
		transient.attachTo(t, stoppingSubstrate)
		transients = append(transients, transient)
	}

	remainingSubstrate := startMatrixNode(t, "stop-substrate-remaining", []string{stoppingSubstrate.seedAddress()},
		tree.Options{Inbound: tree.InboundTrue, MaxChildren: tree.DefaultMaxChildren})
	waitUntil(t, "the stopping substrate to list the remaining one", func() bool {
		return len(stoppingSubstrate.clusterNode.Topology()) == 1
	})

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		stoppingSubstrate.stop()
	}()
	select {
	case <-stopped:
	case <-time.After(matrixWait):
		t.Fatal("stopping a substrate with three children attached did not return")
	}
	if got := stoppingSubstrate.treeManager.ChildCount(); got != 0 {
		t.Fatalf("the stopped substrate still lists %d children", got)
	}

	for _, transient := range transients {
		waitUntil(t, transient.nodeID+" to attach to the substrate its goodbye named", func() bool {
			return transient.parentID() == remainingSubstrate.nodeID
		})
		wantPorts := []int{stoppingSubstrate.httpPort, remainingSubstrate.httpPort}
		if gotPorts := transient.dialer.attemptedPorts(); !slices.Equal(gotPorts, wantPorts) {
			t.Fatalf("%s dialed ports %v, want its first parent and then the goodbye's alternative: %v",
				transient.nodeID, gotPorts, wantPorts)
		}
	}
	waitUntil(t, "the remaining substrate to register all three transients", func() bool {
		return remainingSubstrate.treeManager.ChildCount() == len(transients)
	})

	value := arbitraryBytes(51, 512)
	putValue(t, remainingSubstrate, "stop-after-goodbye", value)
	for _, transient := range transients {
		waitForStoredValue(t, transient.nodeID, transient.clusterNode, "stop-after-goodbye", value)
	}
}
