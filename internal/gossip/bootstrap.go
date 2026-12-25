package gossip

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"sopholeth/internal/endpoint"
	"sopholeth/internal/logging"
)

// bootstrapTimeout bounds one bootstrap request regardless of the caller's
// client timeout.
const bootstrapTimeout = 5 * time.Second

// maxBootstrapResponseBytes is the most a joining node reads of one seed's
// bootstrap response, the same 10 MiB ceiling the node puts on a request
// body. It holds tens of thousands of peer records; a longer response is an
// error and none of it is used.
const maxBootstrapResponseBytes = 10 * 1024 * 1024

// newBootstrapClient verifies client with endpoint.Client and applies the
// bootstrap timeout. Call it at configuration time only (see #285).
func newBootstrapClient(client *http.Client) (*http.Client, error) {
	verifiedClient, err := endpoint.Client(client)
	if err != nil {
		return nil, err
	}
	verifiedClient.Timeout = bootstrapTimeout
	return verifiedClient, nil
}

// BootstrapRequest is sent when a node wants to join the cluster
type BootstrapRequest struct {
	NodeID     string `json:"node_id"`
	Address    string `json:"address"`
	GossipPort int    `json:"gossip_port"`
	HTTPPort   int    `json:"http_port"`
	HTTPOrigin string `json:"http_origin,omitempty"`
	Enclave    string `json:"enclave,omitempty"` // Empty treated as "default"
	Inbound    string `json:"inbound,omitempty"` // See Node.Inbound
}

// BootstrapResponse contains the current cluster topology
type BootstrapResponse struct {
	Success bool    `json:"success"`
	Peers   []*Node `json:"peers"`
}

// Bootstrap connects to seed nodes and retrieves the cluster topology.
//
// Contacts ALL seeds (not just the first responder) so that every seed
// in the signed list registers the joining node directly. Stopping at
// the first success leaves later seeds unaware of the joiner until the
// next topology-sync round, producing asymmetric topologies (#82, F3).
//
// Peers from each response are deduplicated by NodeID across all
// seeds; "Discovered peer X" is logged once per peer regardless of how
// many seeds returned it (#82, F4).
func (p *Protocol) Bootstrap(ctx context.Context, seedNodes []string) error {
	logging.Info("[%s] Starting bootstrap process with %d seed nodes", p.localNode.ID, len(seedNodes))

	req := &BootstrapRequest{
		NodeID:     string(p.localNode.ID),
		Address:    p.localNode.Address,
		GossipPort: p.localNode.Port,
		HTTPPort:   p.localNode.HTTPPort,
		HTTPOrigin: p.localNode.HTTPOrigin,
		Enclave:    p.localNode.Enclave,
		Inbound:    p.localNode.Inbound,
	}

	// The omega signed list contains every root, so a root bootstrapping
	// against the list will see its own advertised address in seedNodes.
	// Skip self-bootstrap: it succeeds (we'd be POSTing to our own listener)
	// but pollutes our peer map with self until #87's addPeer self-filter
	// rejects it. Skipping here also avoids a wasted round-trip.
	selfAdvertised, _ := p.localNode.Origin()

	seen := make(map[NodeID]struct{})
	successfulSeeds := 0

	for _, seed := range seedNodes {
		seed, err := endpoint.Normalize(seed)
		if err != nil {
			return err
		}
		if seed == selfAdvertised {
			logging.Debug("[%s] Skipping self in seed list (%s)", p.localNode.ID, seed)
			continue
		}
		logging.Debug("[%s] Attempting to bootstrap from %s", p.localNode.ID, seed)

		peers, err := p.sendBootstrapRequest(ctx, seed, req)
		if err != nil {
			logging.Warn("[%s] Failed to bootstrap from %s: %v", p.localNode.ID, seed, err)
			continue
		}
		successfulSeeds++

		// The seed's own record is the first one listed at the origin this
		// node dialled. Only that one is taken as a seed; the rest of the
		// answer is referrals like any other.
		seedRecordTaken := false
		for _, peer := range peers {
			// A seed lists the joiner it has just stored.
			if peer == nil || peer.ID == p.localNode.ID {
				continue
			}
			if _, dup := seen[peer.ID]; dup {
				continue
			}
			source := peerSourceReferral
			if !seedRecordTaken {
				if peerOrigin, err := peer.Origin(); err == nil && peerOrigin == seed {
					source, seedRecordTaken = peerSourceSeed, true
				}
			}
			switch admission, err := p.admitPeer(peer, source); admission {
			case peerAdded, peerKnown:
				seen[peer.ID] = struct{}{}
				logging.Info("[%s] Discovered peer %s via bootstrap", p.localNode.ID, peer.ID)
			case peerRefusedMalformed:
				logging.Debug("[%s] Ignored a peer listed by %s: %v", p.localNode.ID, seed, err)
			}
		}
	}

	if successfulSeeds == 0 {
		logging.Info("[%s] No seed nodes available, starting as first node", p.localNode.ID)
		return nil
	}

	logging.Info("[%s] Bootstrap complete: contacted %d/%d seeds, discovered %d unique peers",
		p.localNode.ID, successfulSeeds, len(seedNodes), len(seen))
	return nil
}

func (p *Protocol) sendBootstrapRequest(ctx context.Context, seedAddr string, req *BootstrapRequest) ([]*Node, error) {
	jsonData, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	origin, err := endpoint.Normalize(seedAddr)
	if err != nil {
		return nil, err
	}
	if p.checkSeed != nil {
		if err := p.checkSeed(origin, nil); err != nil {
			return nil, err
		}
	}
	url := origin + "/v1/bootstrap"
	httpReq, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if p.clusterSecret != "" {
		httpReq.Header.Set(SignatureHeader, SignBody(p.clusterSecret, jsonData))
	}

	resp, err := p.bootstrapClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bootstrap rejected with status: %d", resp.StatusCode)
	}

	// One byte past the limit tells a response at the limit from one over it.
	boundedBody := &io.LimitedReader{R: resp.Body, N: maxBootstrapResponseBytes + 1}
	var bootstrapResp BootstrapResponse
	decodeErr := json.NewDecoder(boundedBody).Decode(&bootstrapResp)
	if boundedBody.N == 0 {
		return nil, fmt.Errorf("bootstrap response exceeds %d bytes", maxBootstrapResponseBytes)
	}
	if decodeErr != nil {
		return nil, fmt.Errorf("failed to decode response: %w", decodeErr)
	}

	if !bootstrapResp.Success {
		return nil, fmt.Errorf("bootstrap failed")
	}
	if p.checkSeed != nil {
		if err := p.checkSeed(origin, bootstrapResp.Peers); err != nil {
			return nil, err
		}
		if len(bootstrapResp.Peers) == 0 {
			return nil, fmt.Errorf("bootstrap response omitted its root")
		}
	}

	return bootstrapResp.Peers, nil
}

// PeerRecord is the peer record a bootstrap request advertises.
func (req *BootstrapRequest) PeerRecord() *Node {
	enclave := req.Enclave
	if enclave == "" {
		enclave = "default"
	}
	return &Node{
		ID:         NodeID(req.NodeID),
		Address:    req.Address,
		Port:       req.GossipPort,
		HTTPPort:   req.HTTPPort,
		HTTPOrigin: req.HTTPOrigin,
		Enclave:    enclave,
		Inbound:    req.Inbound,
	}
}

// HandleBootstrap processes incoming bootstrap requests
func (p *Protocol) HandleBootstrap(req *BootstrapRequest) *BootstrapResponse {
	newNode := req.PeerRecord()

	// Do not acknowledge or propagate a rejected route advertisement.
	admission, _ := p.admitPeer(newNode, peerSourceReferral)
	switch admission {
	case peerRefusedMalformed, peerRefusedConflict:
		return &BootstrapResponse{Success: false}
	case peerAdded:
		logging.Info("[%s] Node %s joined via bootstrap", p.localNode.ID, req.NodeID)
		// Tell the existing peers about the new node, once: a repeated
		// request for a record the table already holds, or one refused for
		// want of room, starts no sends.
		p.spawn(func() { p.notifyPeersAboutNewNode(newNode) })
	}

	// A requester that was not stored because the table is full still gets
	// the peer list, so it can reach the rest of the mesh. It announces
	// itself again with its topology requests.
	// Include self in the peers list — it's how the joiner learns about
	// this seed. The caller's bootstrap loop dedupes peers by NodeID across
	// multiple seeds and filters its own ID, so this is safe and necessary
	// (#82, F4 is addressed on the caller side, not here).
	peers := p.getPeers()
	allPeers := append(peers, p.localNode)

	return &BootstrapResponse{
		Success: true,
		Peers:   allPeers,
	}
}

// notifyPeersAboutNewNode sends a SYNC message to existing peers about a new node
func (p *Protocol) notifyPeersAboutNewNode(newNode *Node) {
	peers := p.getPeers()
	for _, peer := range peers {
		if peer.ID != newNode.ID {
			// Create a SYNC message with the new node info
			msg := &Message{
				Type:      MessageTypeSync,
				From:      p.localNode.ID,
				Timestamp: time.Now(),
				MessageID: NewMessageID(),
				NodeInfo:  newNode,
			}

			// Retry SYNC messages with exponential backoff
			p.spawn(func() { p.sendSyncWithRetry(peer, msg, newNode.ID, 3) })
		}
	}
}

// sendSyncWithRetry attempts to send a SYNC message with exponential backoff
// retry. It gives up as soon as the protocol stops: the send in flight is
// cancelled and a backoff wait ends early.
func (p *Protocol) sendSyncWithRetry(peer *Node, msg *Message, newNodeID NodeID, maxRetries int) {
	for attempt := 0; attempt < maxRetries; attempt++ {
		err := p.Send(p.stopContext, peer, msg)
		if err == nil {
			logging.Debug("[%s] Notified %s about new node %s (attempt %d)",
				p.localNode.ID, peer.ID, newNodeID, attempt+1)
			return
		}
		if p.stopContext.Err() != nil {
			return
		}
		if attempt == maxRetries-1 {
			logging.Error("[%s] Failed to notify %s about new node %s after %d attempts: %v",
				p.localNode.ID, peer.ID, newNodeID, maxRetries, err)
			return
		}
		// Exponential backoff: 1s, 2s, 4s
		delay := time.Duration(1<<attempt) * time.Second
		logging.Warn("[%s] Failed to notify %s about new node %s (attempt %d/%d), retrying in %v: %v",
			p.localNode.ID, peer.ID, newNodeID, attempt+1, maxRetries, delay, err)
		backoff := time.NewTimer(delay)
		select {
		case <-backoff.C:
		case <-p.stopContext.Done():
			backoff.Stop()
			return
		}
	}
}
