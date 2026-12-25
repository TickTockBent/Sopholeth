package gossip

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// refusingTransport fails every send at once and counts them.
type refusingTransport struct {
	sendCount atomic.Int64
	stopCount atomic.Int64
}

func (transport *refusingTransport) Start(ctx context.Context) error { return nil }
func (transport *refusingTransport) Stop() error {
	transport.stopCount.Add(1)
	return errors.New("transport stop result")
}
func (transport *refusingTransport) SetMessageHandler(func(*Message) error) {}
func (transport *refusingTransport) Send(ctx context.Context, node *Node, msg *Message) error {
	transport.sendCount.Add(1)
	return errors.New("peer refused")
}

// protocolGoroutineCount counts live goroutines running the named Protocol
// method.
func protocolGoroutineCount(methodName string) int {
	stackBuffer := make([]byte, 1<<20)
	for {
		written := runtime.Stack(stackBuffer, true)
		if written < len(stackBuffer) {
			stackBuffer = stackBuffer[:written]
			break
		}
		stackBuffer = make([]byte, 2*len(stackBuffer))
	}
	return strings.Count(string(stackBuffer), "(*Protocol)."+methodName+"(")
}

func stopWithin(t *testing.T, protocol *Protocol, limit time.Duration) error {
	t.Helper()
	stopped := make(chan error, 1)
	go func() { stopped <- protocol.Stop() }()
	select {
	case err := <-stopped:
		return err
	case <-time.After(limit):
		t.Fatalf("Stop did not return within %v", limit)
		return nil
	}
}

// TestStopIsSafeToCallTwice covers #177: a second Stop closed an already
// closed channel and panicked.
func TestStopIsSafeToCallTwice(t *testing.T) {
	protocol := NewProtocol(&Node{ID: "local", Address: "localhost", Port: 9090, HTTPPort: 8080, Enclave: "default"}, 3, "")
	transport := &refusingTransport{}
	protocol.SetTransport(transport)
	if err := protocol.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	firstResult := stopWithin(t, protocol, 5*time.Second)
	secondResult := stopWithin(t, protocol, 5*time.Second)
	if firstResult == nil || !errors.Is(secondResult, firstResult) {
		t.Fatalf("Stop results = %v then %v, want the transport's result both times", firstResult, secondResult)
	}
	if stops := transport.stopCount.Load(); stops != 1 {
		t.Fatalf("transport stopped %d times, want 1", stops)
	}
}

// TestStopJoinsHealthCheckAndTopologySync covers #177: the health check ran
// until the Start context ended, whatever Stop did, and Stop waited for
// neither loop.
func TestStopJoinsHealthCheckAndTopologySync(t *testing.T) {
	healthChecksBefore := protocolGoroutineCount("startHealthCheck")
	topologySyncsBefore := protocolGoroutineCount("startTopologySync")

	protocol := NewProtocol(&Node{ID: "local", Address: "localhost", Port: 9090, HTTPPort: 8080, Enclave: "default"}, 3, "")
	protocol.SetTransport(&refusingTransport{})
	// The Start context outlives Stop, as it does in the node binary.
	startContext, cancelStart := context.WithCancel(context.Background())
	defer cancelStart()
	if err := protocol.Start(startContext); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for protocolGoroutineCount("startHealthCheck") != healthChecksBefore+1 ||
		protocolGoroutineCount("startTopologySync") != topologySyncsBefore+1 {
		if time.Now().After(deadline) {
			t.Fatal("the health check and topology sync goroutines did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}

	stopWithin(t, protocol, 5*time.Second)
	if running := protocolGoroutineCount("startHealthCheck") - healthChecksBefore; running != 0 {
		t.Errorf("%d health check goroutine still running after Stop returned", running)
	}
	if running := protocolGoroutineCount("startTopologySync") - topologySyncsBefore; running != 0 {
		t.Errorf("%d topology sync goroutine still running after Stop returned", running)
	}
}

// TestStopEndsPeerAnnouncements covers #177: announcing a joined node to
// each peer ran on goroutines Stop knew nothing about, sent under a context
// nothing cancelled, and slept between retries, so sends continued for
// seconds after Stop returned.
func TestStopEndsPeerAnnouncements(t *testing.T) {
	joiner := &BootstrapRequest{NodeID: "joiner", Address: "127.0.0.1", HTTPPort: 8099, Enclave: "default"}

	t.Run("a send in flight is cancelled and joined", func(t *testing.T) {
		protocol, transport, _ := newStallingProtocol(t, 0, 3)
		if response := protocol.HandleBootstrap(joiner); !response.Success {
			t.Fatal("bootstrap refused")
		}
		for announcement := 0; announcement < 3; announcement++ {
			select {
			case <-transport.sendsStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("announcements did not start")
			}
		}

		stopWithin(t, protocol, 5*time.Second)
		transport.mu.Lock()
		inFlightAfterStop := transport.inFlight
		transport.mu.Unlock()
		if inFlightAfterStop != 0 {
			t.Fatalf("%d announcement sends still in flight after Stop returned", inFlightAfterStop)
		}
	})

	t.Run("no retry is sent after Stop", func(t *testing.T) {
		protocol := NewProtocol(&Node{ID: "local", Address: "localhost", Port: 9090, HTTPPort: 8080, Enclave: "default"}, 3, "")
		transport := &refusingTransport{}
		protocol.SetTransport(transport)
		addTestPeer(t, protocol, "peer-00")
		if response := protocol.HandleBootstrap(joiner); !response.Success {
			t.Fatal("bootstrap refused")
		}
		deadline := time.Now().Add(5 * time.Second)
		for transport.sendCount.Load() == 0 {
			if time.Now().After(deadline) {
				t.Fatal("the announcement was never sent")
			}
			time.Sleep(5 * time.Millisecond)
		}

		// The first retry is due one second after the failed send.
		stopWithin(t, protocol, 500*time.Millisecond)
		sendsAtStop := transport.sendCount.Load()
		time.Sleep(1500 * time.Millisecond)
		if retries := transport.sendCount.Load() - sendsAtStop; retries != 0 {
			t.Fatalf("%d announcement retries sent after Stop returned", retries)
		}
	})

	t.Run("a join after Stop announces nothing", func(t *testing.T) {
		protocol := NewProtocol(&Node{ID: "local", Address: "localhost", Port: 9090, HTTPPort: 8080, Enclave: "default"}, 3, "")
		transport := &refusingTransport{}
		protocol.SetTransport(transport)
		addTestPeer(t, protocol, "peer-00")
		stopWithin(t, protocol, 5*time.Second)
		protocol.HandleBootstrap(joiner)
		time.Sleep(100 * time.Millisecond)
		if sends := transport.sendCount.Load(); sends != 0 {
			t.Fatalf("%d announcements sent by a stopped protocol", sends)
		}
	})
}
