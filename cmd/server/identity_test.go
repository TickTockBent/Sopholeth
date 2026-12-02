package main

import (
	"strings"
	"testing"
)

// #213: a node without a fixed NODE_ID or a reachable advertised address is
// warned at startup; the public network gets the stronger wording.
func TestIdentityWarnings(t *testing.T) {
	configured := identitySettings{nodeIDSet: true, addressSet: true, network: "public"}
	if warnings := identityWarnings(configured); len(warnings) != 0 {
		t.Fatalf("fully configured node warned: %v", warnings)
	}
	behindProxy := identitySettings{nodeIDSet: true, httpOriginSet: true, network: "public"}
	if warnings := identityWarnings(behindProxy); len(warnings) != 0 {
		t.Fatalf("node with NODE_HTTP_ORIGIN warned: %v", warnings)
	}
	embedded := identitySettings{mcpMode: true, network: "private", generatedID: "node-1"}
	if warnings := identityWarnings(embedded); len(warnings) != 0 {
		t.Fatalf("embedded MCP node warned: %v", warnings)
	}

	for _, network := range []string{"private", "public"} {
		warnings := identityWarnings(identitySettings{generatedID: "node-123", network: network})
		if len(warnings) != 2 {
			t.Fatalf("%s: got %d warnings, want 2: %v", network, len(warnings), warnings)
		}
		if !strings.Contains(warnings[0], "NODE_ID") || !strings.Contains(warnings[0], "node-123") {
			t.Errorf("%s: NODE_ID warning does not name the setting and generated ID: %q", network, warnings[0])
		}
		if !strings.Contains(warnings[1], "NODE_ADDRESS") || !strings.Contains(warnings[1], "localhost") {
			t.Errorf("%s: address warning does not name NODE_ADDRESS and localhost: %q", network, warnings[1])
		}
		publicWording := strings.Contains(warnings[0], "must set it") && strings.Contains(warnings[1], "public network")
		if publicWording != (network == "public") {
			t.Errorf("%s: public wording present = %v: %v", network, publicWording, warnings)
		}
	}
}
