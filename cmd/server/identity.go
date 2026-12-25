package main

import (
	"fmt"

	"sopholeth/internal/gossip"
)

// identitySettings is what the operator set for the node's gossip identity.
type identitySettings struct {
	nodeIDSet     bool // NODE_ID was set; otherwise generatedID is used
	generatedID   string
	addressSet    bool // NODE_ADDRESS was set; otherwise "localhost"
	httpOriginSet bool // NODE_HTTP_ORIGIN was set
	network       string
	mcpMode       bool
}

// identityWarnings explains, for the startup log, why a node without an
// explicit NODE_ID and advertised address is a liability to its peers (#213).
//
// A generated ID changes on every start, so peers hold the old ID for the
// same address until a health check retires it. An address left at the
// localhost default sends each peer's PINGs and PUTs to the peer itself, so
// the node is evicted and never receives replicas. Embedded MCP nodes are
// private and short-lived by design and get no warning.
func identityWarnings(settings identitySettings) []string {
	if settings.mcpMode {
		return nil
	}
	var warnings []string
	public := settings.network == "public"
	if !settings.nodeIDSet {
		message := fmt.Sprintf("NODE_ID is not set; using generated ID %s, which changes on every restart. "+
			"Peers keep the old ID until a health check retires it. Set a fixed NODE_ID for any node other nodes rely on.",
			settings.generatedID)
		if public {
			message += " A public node, and every root, must set it: a signed root is recognized only by its listed NODE_ID."
		}
		warnings = append(warnings, message)
	}
	if !settings.addressSet && !settings.httpOriginSet {
		message := "Neither NODE_ADDRESS nor NODE_HTTP_ORIGIN is set; advertising localhost. " +
			"Peers on other hosts will send PINGs and PUTs to themselves, evict this node, and never replicate to it. " +
			"Set NODE_ADDRESS (or NODE_HTTP_ORIGIN behind a proxy) to an address peers can reach."
		if public {
			message += " On the public network set NODE_HTTP_ORIGIN to this node's externally reachable origin."
		}
		warnings = append(warnings, message)
	}
	return warnings
}

// checkIdentityFitsPeerRecord refuses a NODE_ID or NODE_ENCLAVE longer than
// peers accept in a peer record (gossip.ValidatePeerRecord, #211). A node
// started with a longer one would run, and every peer would refuse its
// bootstrap request and its announcements, so it would never be listed or
// replicated to and nothing in its own log would say why. The limits are the
// peers' own constants. The message gives the setting and the lengths, not
// the value.
func checkIdentityFitsPeerRecord(nodeID, enclave string) error {
	if len(nodeID) > gossip.MaxNodeIDBytes {
		return fmt.Errorf("NODE_ID is %d bytes; the limit is %d bytes, and peers refuse a node with a longer ID",
			len(nodeID), gossip.MaxNodeIDBytes)
	}
	if len(enclave) > gossip.MaxEnclaveBytes {
		return fmt.Errorf("NODE_ENCLAVE is %d bytes; the limit is %d bytes, and peers refuse a node with a longer enclave name",
			len(enclave), gossip.MaxEnclaveBytes)
	}
	return nil
}
