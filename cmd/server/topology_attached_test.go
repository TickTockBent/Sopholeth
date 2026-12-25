package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"sopholeth/internal/cluster"
	"sopholeth/internal/gossip"
	"sopholeth/internal/node"
	"sopholeth/internal/tree"
)

// fetchTopology returns the decoded /v1/topology response of server.
func fetchTopology(t *testing.T, server *HTTPServer) map[string]interface{} {
	t.Helper()
	recorder := httptest.NewRecorder()
	server.topologyHandler(recorder, httptest.NewRequest(http.MethodGet, "/v1/topology", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("topology status: %d", recorder.Code)
	}
	var topology map[string]interface{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &topology); err != nil {
		t.Fatalf("decode topology: %v", err)
	}
	return topology
}

// requireAttached fails unless topology carries "attached" as a boolean with
// the wanted value. A missing field fails too: the field must always be there.
func requireAttached(t *testing.T, topology map[string]interface{}, wantAttached bool, situation string) {
	t.Helper()
	rawAttached, present := topology["attached"]
	if !present {
		t.Fatalf("%s: topology has no \"attached\" field: %v", situation, topology)
	}
	attached, isBoolean := rawAttached.(bool)
	if !isBoolean {
		t.Fatalf("%s: \"attached\" is %T, want bool", situation, rawAttached)
	}
	if attached != wantAttached {
		t.Fatalf("%s: attached = %v, want %v", situation, attached, wantAttached)
	}
}

// TestTopologyAttachedFollowsParent checks #143: /v1/topology always reports
// "attached", and it is true exactly while the node has a parent. parent_id
// keeps its old behaviour and appears only with a parent.
func TestTopologyAttachedFollowsParent(t *testing.T) {
	substrateListener, _, _, stopSubstrate := newSubstrateTestServer(t)
	defer stopSubstrate()

	transientCluster := cluster.NewClusterNode("transient-1", "127.0.0.1", 0, 0, 1, 0, 5*time.Second, "", "default")
	clusterContext, cancelCluster := context.WithCancel(context.Background())
	defer cancelCluster()
	if err := transientCluster.Start(clusterContext, nil); err != nil {
		t.Fatalf("cluster start: %v", err)
	}
	defer transientCluster.Stop()

	transientManager := tree.NewManager(
		&gossip.Node{ID: "transient-1", Address: "127.0.0.1", Enclave: "default"},
		clusterPeerer{cn: transientCluster},
		tree.Options{Inbound: tree.InboundFalse, MaxChildren: 0},
	)
	defer transientManager.Stop()

	securityMiddleware := node.NewSecurityMiddleware(node.SecurityConfig{
		RateLimit:      node.RateLimiterConfig{PerClientRate: 1000, PerClientBurst: 2000, GlobalRate: 100000, GlobalBurst: 200000},
		PeerRate:       100000,
		PeerBurst:      200000,
		MaxRequestSize: 10 * 1024 * 1024,
	})
	defer securityMiddleware.Close()

	transientServer := &HTTPServer{
		clusterNode: transientCluster,
		treeManager: transientManager,
		nodeID:      "transient-1",
		network:     "private",
		minTTL:      300,
		maxTTL:      86400,
		startTime:   time.Now(),
		securityMW:  securityMiddleware,
	}

	unattachedTopology := fetchTopology(t, transientServer)
	requireAttached(t, unattachedTopology, false, "transient before attach")
	if _, hasParentID := unattachedTopology["parent_id"]; hasParentID {
		t.Fatalf("transient before attach: parent_id present: %v", unattachedTopology)
	}

	parentConnection := dialWS(t, substrateListener)
	if _, err := transientManager.Attach(context.Background(), parentConnection); err != nil {
		t.Fatalf("attach: %v", err)
	}

	attachedTopology := fetchTopology(t, transientServer)
	requireAttached(t, attachedTopology, true, "transient after attach")
	if parentID, _ := attachedTopology["parent_id"].(string); parentID != "substrate-1" {
		t.Fatalf("transient after attach: parent_id = %q, want substrate-1", parentID)
	}

	// A node with no tree manager at all still reports the field.
	withoutTreeManager := &HTTPServer{clusterNode: transientCluster, nodeID: "transient-1"}
	requireAttached(t, fetchTopology(t, withoutTreeManager), false, "no tree manager")
}

// TestTopologySubstrateIsNotAttached checks that a substrate, which has
// children but no parent, reports attached=false.
func TestTopologySubstrateIsNotAttached(t *testing.T) {
	substrateServer, _, _, stopSubstrate := newSubstrateHTTPServer(t, 1, 5*time.Second)
	defer stopSubstrate()
	requireAttached(t, fetchTopology(t, substrateServer), false, "substrate")
}
