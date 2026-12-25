package main

import (
	"net"
	"strconv"
	"testing"
)

func TestHTTPBindHost(t *testing.T) {
	cases := []struct {
		name              string
		mcpMode           bool
		advertisedAddress string
		httpOrigin        string
		want              string
	}{
		{"standalone default binds all interfaces", false, "localhost", "", ""},
		{"standalone loopback address still binds all interfaces", false, "127.0.0.1", "", ""},
		{"standalone routable address binds all interfaces", false, "10.1.2.3", "", ""},
		{"mcp default binds one loopback address", true, "localhost", "", "127.0.0.1"},
		{"mcp localhost in any case", true, "LocalHost", "", "127.0.0.1"},
		{"mcp loopback literal binds that literal", true, "127.0.0.5", "", "127.0.0.5"},
		{"mcp IPv6 loopback literal binds that literal", true, "::1", "", "::1"},
		{"mcp loopback origin keeps the loopback bind", true, "localhost", "http://127.0.0.1:8443", "127.0.0.1"},
		{"mcp routable address binds all interfaces", true, "10.1.2.3", "", ""},
		{"mcp hostname is not resolved and binds all interfaces", true, "node-a.internal", "", ""},
		{"mcp routable origin binds all interfaces", true, "localhost", "https://node-a.example.net", ""},
		{"mcp unspecified address binds all interfaces", true, "0.0.0.0", "", ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := httpBindHost(testCase.mcpMode, testCase.advertisedAddress, testCase.httpOrigin)
			if got != testCase.want {
				t.Fatalf("httpBindHost(%t, %q, %q) = %q, want %q",
					testCase.mcpMode, testCase.advertisedAddress, testCase.httpOrigin, got, testCase.want)
			}
		})
	}
}

// TestBindHTTPListenerMCPBindsLoopbackOnly asserts the address of the
// listener an embedded MCP node opens with its defaults (#126).
func TestBindHTTPListenerMCPBindsLoopbackOnly(t *testing.T) {
	listener, boundPort, err := bindHTTPListener(httpBindHost(true, "localhost", ""), 0)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	defer listener.Close()
	tcpAddress := listener.Addr().(*net.TCPAddr)
	if !tcpAddress.IP.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Fatalf("MCP listener bound %s, want 127.0.0.1 only", tcpAddress)
	}
	if boundPort == 0 || boundPort != tcpAddress.Port {
		t.Fatalf("returned port %d, listener port %d; want the same non-zero port", boundPort, tcpAddress.Port)
	}
}

// TestBindHTTPListenerStandaloneBindsAllInterfaces asserts a standalone
// node's listener is still bound to the unspecified address.
func TestBindHTTPListenerStandaloneBindsAllInterfaces(t *testing.T) {
	listener, boundPort, err := bindHTTPListener(httpBindHost(false, "localhost", ""), 0)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	defer listener.Close()
	tcpAddress := listener.Addr().(*net.TCPAddr)
	if !tcpAddress.IP.IsUnspecified() {
		t.Fatalf("standalone listener bound %s, want every interface", tcpAddress)
	}
	if boundPort == 0 || boundPort != tcpAddress.Port {
		t.Fatalf("returned port %d, listener port %d; want the same non-zero port", boundPort, tcpAddress.Port)
	}
}

func TestBindHTTPListenerReturnsConfiguredPort(t *testing.T) {
	configuredPort := freeTCPPort(t)
	listener, boundPort, err := bindHTTPListener("127.0.0.1", configuredPort)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	defer listener.Close()
	if boundPort != configuredPort {
		t.Fatalf("bound port %d, want configured port %d", boundPort, configuredPort)
	}
}

func TestBindHTTPListenerFailsWhenPortInUse(t *testing.T) {
	occupying, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy a port: %v", err)
	}
	defer occupying.Close()
	occupiedPort := occupying.Addr().(*net.TCPAddr).Port
	listener, _, err := bindHTTPListener("127.0.0.1", occupiedPort)
	if err == nil {
		listener.Close()
		t.Fatalf("bound port %s although it is in use", strconv.Itoa(occupiedPort))
	}
}
