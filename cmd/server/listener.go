package main

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// defaultLoopbackBindHost is the single loopback interface an embedded MCP
// node listens on when it advertises "localhost".
const defaultLoopbackBindHost = "127.0.0.1"

// httpBindHost returns the host the HTTP listener binds: "" for every
// interface, otherwise one loopback address.
//
// The bind address is separate from the advertised address, with one rule
// between them: whatever the node advertises must reach the listener.
//
//   - A standalone node binds every interface, whatever it advertises.
//   - An embedded MCP node binds one loopback address when everything it
//     advertises is loopback: "localhost" (the default, bound as 127.0.0.1)
//     or a loopback IP literal (bound as given).
//   - An embedded MCP node whose NODE_ADDRESS or NODE_HTTP_ORIGIN names
//     anything else binds every interface, as a standalone node does. The
//     operator has asked for peers on other hosts to reach it, and the
//     advertised address may belong to a NAT or proxy in front of the host,
//     so it cannot be assumed to be bindable here (#126).
//
// Hostnames are not resolved: only "localhost" and IP literals count as
// loopback.
func httpBindHost(mcpMode bool, advertisedAddress, httpOrigin string) string {
	if !mcpMode {
		return ""
	}
	loopbackHost, addressIsLoopback := loopbackBindHost(advertisedAddress)
	if !addressIsLoopback {
		return ""
	}
	if httpOrigin != "" {
		parsedOrigin, err := url.Parse(httpOrigin)
		if err != nil {
			return ""
		}
		if _, originIsLoopback := loopbackBindHost(parsedOrigin.Hostname()); !originIsLoopback {
			return ""
		}
	}
	return loopbackHost
}

// loopbackBindHost reports whether host names a loopback address without a
// DNS lookup, and the IP literal to bind for it.
func loopbackBindHost(host string) (string, bool) {
	if strings.EqualFold(host, "localhost") {
		return defaultLoopbackBindHost, true
	}
	if parsedIP := net.ParseIP(host); parsedIP != nil && parsedIP.IsLoopback() {
		return parsedIP.String(), true
	}
	return "", false
}

// bindHTTPListener opens the node's HTTP listener and returns it with the
// port it is bound to. With configuredPort 0 the operating system picks the
// port, so the returned port, never the configured one, is what the node
// advertises (#158). main calls this once, before anything that reads the
// port is built, and serves on the listener it returns.
func bindHTTPListener(bindHost string, configuredPort int) (net.Listener, int, error) {
	listener, err := net.Listen("tcp", net.JoinHostPort(bindHost, strconv.Itoa(configuredPort)))
	if err != nil {
		return nil, 0, err
	}
	tcpAddress, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		listener.Close()
		return nil, 0, fmt.Errorf("HTTP listener has no TCP address: %s", listener.Addr())
	}
	return listener, tcpAddress.Port, nil
}
