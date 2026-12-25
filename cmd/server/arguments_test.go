package main

import (
	"errors"
	"flag"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestParseArguments covers #177: the node looked for the exact string
// "--mcp" among its arguments and ignored everything else, so --mcp=true,
// -mcp and any typo silently started a standalone node.
func TestParseArguments(t *testing.T) {
	for _, testCase := range []struct {
		arguments   []string
		wantMCPMode bool
	}{
		{nil, false},
		{[]string{"--mcp"}, true},
		{[]string{"-mcp"}, true},
		{[]string{"--mcp=true"}, true},
		{[]string{"-mcp=1"}, true},
		{[]string{"--mcp=false"}, false},
	} {
		mcpMode, err := parseArguments(testCase.arguments)
		if err != nil || mcpMode != testCase.wantMCPMode {
			t.Errorf("parseArguments(%q) = %t, %v; want %t, nil", testCase.arguments, mcpMode, err, testCase.wantMCPMode)
		}
	}

	for _, arguments := range [][]string{
		{"--mpc"},
		{"--mcp-mode"},
		{"mcp"},
		{"--mcp", "serve"},
		{"--mcp=yes-please"},
		{"--", "--mcp"},
	} {
		mcpMode, err := parseArguments(arguments)
		if err == nil || errors.Is(err, flag.ErrHelp) || mcpMode {
			t.Errorf("parseArguments(%q) = %t, %v; want false and an error", arguments, mcpMode, err)
		}
	}

	for _, arguments := range [][]string{{"-h"}, {"--help"}} {
		if _, err := parseArguments(arguments); !errors.Is(err, flag.ErrHelp) {
			t.Errorf("parseArguments(%q) error = %v, want flag.ErrHelp", arguments, err)
		}
	}
}

// TestNodeBinaryRefusesUnknownArguments runs the real binary: a mistyped
// flag must stop it with status 2 and the usage before it binds a port or
// contacts a peer.
func TestNodeBinaryRefusesUnknownArguments(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the node binary")
	}
	binaryPath := buildNodeBinary(t)

	node := startNodeProcess(t, binaryPath, []string{"--mpc"},
		"NODE_NETWORK=private",
		"NODE_ADDRESS=127.0.0.1",
		"NODE_HTTP_PORT=0",
	)
	select {
	case err := <-node.exited:
		var exitError *exec.ExitError
		if !errors.As(err, &exitError) || exitError.ExitCode() != 2 {
			t.Fatalf("node exited with %v, want exit status 2\nnode output:\n%s", err, node.output.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("node given --mpc is still running\nnode output:\n%s", node.output.String())
	}
	output := node.output.String()
	if !strings.Contains(output, "-mpc") || !strings.Contains(output, "usage: server [--mcp]") {
		t.Errorf("output does not name the argument and the usage:\n%s", output)
	}
	if strings.Contains(output, "HTTP listener bound") {
		t.Errorf("node bound its listener before refusing its arguments:\n%s", output)
	}
}
