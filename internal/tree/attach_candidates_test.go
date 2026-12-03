package tree

import (
	"reflect"
	"strconv"
	"testing"

	"sopholeth/internal/gossip"
	"sopholeth/internal/transport/ws"
)

func alternativeIDs(alts []ws.AlternativeParent) []string {
	ids := make([]string, 0, len(alts))
	for _, alt := range alts {
		ids = append(ids, alt.ID)
	}
	return ids
}

// TestRankAttachCandidates pins the #175 order: peers that refuse children
// are dropped; same enclave before other enclaves; within each enclave a
// "true" claim before no claim; input order kept within a group.
func TestRankAttachCandidates(t *testing.T) {
	candidate := func(id, enclave, inbound string) attachCandidate {
		return attachCandidate{alt: ws.AlternativeParent{ID: id, Enclave: enclave}, inbound: inbound}
	}
	ranked := rankAttachCandidates([]attachCandidate{
		candidate("other-unknown", "other", ""),
		candidate("same-refuses", "default", "false"),
		candidate("other-accepts", "other", "true"),
		candidate("same-unknown-1", "default", ""),
		candidate("same-accepts", "default", "true"),
		candidate("other-refuses", "other", "false"),
		candidate("same-unknown-2", "default", ""),
	}, "default")
	want := []string{"same-accepts", "same-unknown-1", "same-unknown-2", "other-accepts", "other-unknown"}
	if got := alternativeIDs(ranked); !reflect.DeepEqual(got, want) {
		t.Errorf("ranked = %v, want %v", got, want)
	}
}

// TestGetAlternativeSubstratesSkipsPeersThatRefuseChildren: before #175,
// the first five peers were taken as they came, so peers that cannot
// accept children could fill every slot and push a real substrate out.
func TestGetAlternativeSubstratesSkipsPeersThatRefuseChildren(t *testing.T) {
	peers := &fakePeerer{}
	for i := 0; i < 6; i++ {
		peers.Add(makeNode("transient-"+strconv.Itoa(i), func(n *gossip.Node) { n.Inbound = "false" }))
	}
	peers.Add(makeNode("substrate-2", func(n *gossip.Node) { n.Inbound = "true" }))

	m := NewManager(makeNode("substrate-1"), peers, Options{Inbound: InboundTrue, MaxChildren: DefaultMaxChildren})
	defer m.Stop()

	if got := alternativeIDs(m.GetAlternativeSubstrates("default")); !reflect.DeepEqual(got, []string{"substrate-2"}) {
		t.Errorf("alternatives = %v, want [substrate-2]", got)
	}
}

// TestCachedAlternativesFromWelcomeAreRanked: the topology a transient
// caches from its welcome is filtered and ordered the same way, and the
// claim travels in the welcome's node info.
func TestCachedAlternativesFromWelcomeAreRanked(t *testing.T) {
	local := makeNode("substrate-1", func(n *gossip.Node) { n.Inbound = "true" })
	peers := []*gossip.Node{
		makeNode("transient-a", func(n *gossip.Node) { n.Inbound = "false" }),
		makeNode("older-peer"),
		makeNode("substrate-2", func(n *gossip.Node) { n.Inbound = "true" }),
	}
	topology := buildWelcomeTopology(peers, local)

	got := alternativeIDs(buildAltsFromTopology(topology, "transient-self", "default"))
	want := []string{"substrate-2", "substrate-1", "older-peer"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("cached alternatives = %v, want %v", got, want)
	}
}
