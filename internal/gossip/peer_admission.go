package gossip

import (
	"errors"
	"fmt"
	"unicode"
	"unicode/utf8"

	"sopholeth/internal/logging"
)

// Peer table bounds (#211). They are constants, not settings: the table is
// what one node keeps for itself, and a mesh larger than MaxPeers still
// replicates, because each node forwards a write to a random sample of the
// peers it does list.
const (
	// MaxPeers is the most peer records a node keeps, apart from signed
	// roots and the seeds it bootstrapped from. Every record costs a PING
	// per 30-second round and, once the node has queued a message for the
	// peer, a 128-slot send queue with DefaultMaxSendsPerPeer workers: about
	// 23 KB and 4 goroutines measured, so a full table is about 23 MB and
	// 4,096 goroutines. Each matched PONG also compares its sender's address
	// with every other record (handlePong, #213), so a round over a table of
	// answering peers costs time quadratic in its size: about 0.6s at 512
	// peers, 3s at 1,024 and 36s at 4,096 on a loaded 4-core machine. 4,096
	// would not fit the 30-second tick.
	MaxPeers = 1024

	// MaxUnverifiedPeers is how many of those records may be referrals that
	// have not yet answered a health check. A record enters the table on an
	// unauthenticated announcement and is tested only by the next round's
	// PING, so until a matched PONG arrives nothing shows that anything
	// answers at its address. Unanswering addresses are also what a round
	// spends its time on: each holds one of maxConcurrentPings slots for
	// the send timeout, so 64 of them add 64/16 × 5s = 20s to a round, which
	// still fits the 30-second tick.
	MaxUnverifiedPeers = 64
)

// Limits on one advertised peer record. Within GossipEnvelopeBytes a field
// could otherwise take 8 KiB, and a seed lists its whole peer table in one
// bootstrap response that the joiner refuses above 10 MiB.
const (
	MaxNodeIDBytes      = 128
	MaxEnclaveBytes     = 128
	MaxPeerAddressBytes = 253 // the longest DNS name
	MaxHTTPOriginBytes  = 300 // scheme, the longest DNS name, port
	maxPortNumber       = 65535
)

// ErrMalformedPeerRecord is returned for an advertised peer record this node
// cannot route to or will not keep: a field is missing, too long, or holds
// control characters, a port is out of range, the origin is not an HTTP(S)
// origin, or the record names this node's own ID or address. Every path a
// record can arrive by refuses the same records with this error. It says
// nothing about who sent the record.
var ErrMalformedPeerRecord = errors.New("malformed peer record")

// peerSource says how a record reached this node, which decides whether the
// bounds on unverified referrals apply to it.
type peerSource int

const (
	// peerSourceReferral is an announcement nothing vouches for: a bootstrap
	// request, a SYNC, or a peer a seed listed in its bootstrap response.
	peerSourceReferral peerSource = iota
	// peerSourceSeed is the record of a seed this node chose to bootstrap
	// from, taken from that seed's own answer at the address this node
	// dialled.
	peerSourceSeed
)

// peerAdmission is the outcome of offering a record to the peer table.
type peerAdmission int

const (
	// peerRefusedMalformed: the record failed ValidatePeerRecord.
	peerRefusedMalformed peerAdmission = iota
	// peerRefusedConflict: the record would move an established peer or
	// contradicts a signed root binding.
	peerRefusedConflict
	// peerRefusedFull: the record is acceptable but the table, or its share
	// for unverified referrals, is full. Nothing is stored.
	peerRefusedFull
	// peerKnown: the table already holds this ID at this route.
	peerKnown
	// peerAdded: a new entry was stored.
	peerAdded
)

func checkPeerText(field, text string, maxBytes int) error {
	if len(text) > maxBytes {
		return fmt.Errorf("%w: %s is %d bytes, limit is %d", ErrMalformedPeerRecord, field, len(text), maxBytes)
	}
	if !utf8.ValidString(text) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrMalformedPeerRecord, field)
	}
	for _, character := range text {
		if unicode.IsControl(character) {
			return fmt.Errorf("%w: %s contains a control character", ErrMalformedPeerRecord, field)
		}
	}
	return nil
}

// ValidatePeerRecord reports whether node is a record this node would keep
// in its peer table, before looking at whether there is room for it. It
// checks shape only: any sender may advertise any well-formed record.
//
//   - id is present, at most MaxNodeIDBytes, and not this node's own.
//   - enclave is at most MaxEnclaveBytes; empty means "default".
//   - id, enclave, address and http_origin hold no control characters.
//   - inbound is "true", "false" or empty.
//   - port, the legacy gossip port that no listener binds, is 0 to 65535.
//   - With http_origin: it is an HTTP or HTTPS origin of at most
//     MaxHTTPOriginBytes without credentials, path or query, and http_port
//     is 0 to 65535 (it is not used for routing then).
//   - Without http_origin: address is a host of at most MaxPeerAddressBytes
//     and http_port is 1 to 65535.
//   - The resulting origin is not this node's own advertised origin.
func (p *Protocol) ValidatePeerRecord(node *Node) error {
	if node == nil {
		return fmt.Errorf("%w: no record", ErrMalformedPeerRecord)
	}
	if node.ID == "" {
		return fmt.Errorf("%w: id is empty", ErrMalformedPeerRecord)
	}
	for _, field := range []struct {
		name     string
		text     string
		maxBytes int
	}{
		{"id", string(node.ID), MaxNodeIDBytes},
		{"enclave", node.Enclave, MaxEnclaveBytes},
		{"address", node.Address, MaxPeerAddressBytes},
		{"http_origin", node.HTTPOrigin, MaxHTTPOriginBytes},
	} {
		if err := checkPeerText(field.name, field.text, field.maxBytes); err != nil {
			return err
		}
	}
	if node.Inbound != "" && node.Inbound != "true" && node.Inbound != "false" {
		return fmt.Errorf("%w: inbound is not \"true\", \"false\" or empty", ErrMalformedPeerRecord)
	}
	if node.Port < 0 || node.Port > maxPortNumber {
		return fmt.Errorf("%w: port %d is outside 0-%d", ErrMalformedPeerRecord, node.Port, maxPortNumber)
	}
	lowestHTTPPort := 0
	if node.HTTPOrigin == "" {
		// The address and HTTP port are the route.
		lowestHTTPPort = 1
		if node.Address == "" {
			return fmt.Errorf("%w: address is empty", ErrMalformedPeerRecord)
		}
	}
	if node.HTTPPort < lowestHTTPPort || node.HTTPPort > maxPortNumber {
		return fmt.Errorf("%w: http_port %d is outside %d-%d", ErrMalformedPeerRecord, node.HTTPPort, lowestHTTPPort, maxPortNumber)
	}
	origin, err := node.Origin()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrMalformedPeerRecord, err)
	}
	if node.ID == p.localNode.ID {
		return fmt.Errorf("%w: id %s is this node's own", ErrMalformedPeerRecord, node.ID)
	}
	if localOrigin, err := p.localNode.Origin(); err == nil && origin == localOrigin {
		return fmt.Errorf("%w: origin %s is this node's own", ErrMalformedPeerRecord, origin)
	}
	return nil
}

// admitPeer offers a record to the peer table and reports what became of it.
// The error is set only for peerRefusedMalformed.
//
// A new record is stored when there is room for it:
//
//   - A referral needs a free slot among MaxPeers and among
//     MaxUnverifiedPeers. It holds its unverified slot until a matched PONG
//     shows that its ID answers at its address, or until it is evicted. When
//     either bound is reached the referral is not stored, and is counted in
//     gossip_peer_referrals_refused_total. No stored peer is displaced for
//     it, so peers that have answered a health check keep their entries
//     whatever arrives.
//   - A signed root advertised at its signed origin and enclave, and a seed
//     this node bootstrapped from, are stored whatever the table holds and
//     use no unverified slot. Their number is set by the signed root list
//     and by the node's own configuration, not by senders.
//
// Unsigned referrals cannot move an established peer or contradict a signed
// root binding, even when that root has not joined (or has been evicted).
func (p *Protocol) admitPeer(node *Node, source peerSource) (peerAdmission, error) {
	if err := p.ValidatePeerRecord(node); err != nil {
		return peerRefusedMalformed, err
	}
	peerCopy := *node
	if peerCopy.Enclave == "" {
		peerCopy.Enclave = "default"
	}
	origin, err := peerCopy.Origin()
	if err != nil {
		return peerRefusedMalformed, fmt.Errorf("%w: %v", ErrMalformedPeerRecord, err)
	}
	binding := PeerBinding{Origin: origin, Enclave: peerCopy.Enclave}

	p.peersMutex.Lock()
	root, pinned := p.rootBindings[node.ID]
	if pinned && root != binding {
		p.peersMutex.Unlock()
		logging.Warn("[%s] Rejected peer %s: advertisement conflicts with signed root", p.localNode.ID, node.ID)
		return peerRefusedConflict, nil
	}
	if existing := p.peers[node.ID]; existing != nil {
		existingOrigin, _ := existing.Origin()
		matches := existingOrigin == origin && existing.Enclave == peerCopy.Enclave
		// A record first learned from an older build has no inbound claim;
		// take one from a later advertisement of the same route. A known
		// claim is not overwritten, since relays may carry stale copies.
		// Replace rather than mutate: callers holding a GetPeers snapshot
		// read *Node fields without peersMutex (same rule as SetRootBindings).
		if matches && existing.Inbound == "" && peerCopy.Inbound != "" {
			updated := *existing
			updated.Inbound = peerCopy.Inbound
			p.peers[node.ID] = &updated
		}
		p.peersMutex.Unlock()
		if !matches {
			logging.Warn("[%s] Rejected peer %s: advertisement changes established route or enclave", p.localNode.ID, node.ID)
			return peerRefusedConflict, nil
		}
		return peerKnown, nil
	}

	countsAsUnverified := !pinned && source != peerSourceSeed
	if countsAsUnverified && (len(p.peers) >= p.maxPeers || len(p.unverifiedReferrals) >= p.maxUnverifiedPeers) {
		peerCount, unverifiedCount := len(p.peers), len(p.unverifiedReferrals)
		p.peersMutex.Unlock()
		p.refusedReferrals.Add(1)
		if p.metrics != nil {
			p.metrics.peerReferralsRefused.Inc()
		}
		// Debug only: the sender sets the rate of these.
		logging.Debug("[%s] Did not store peer %s: table holds %d peers (limit %d), %d of them unverified (limit %d)",
			p.localNode.ID, node.ID, peerCount, p.maxPeers, unverifiedCount, p.maxUnverifiedPeers)
		return peerRefusedFull, nil
	}

	p.peers[node.ID] = &peerCopy
	if countsAsUnverified {
		p.unverifiedReferrals[node.ID] = struct{}{}
	}
	delete(p.peerFailures, node.ID) // reset failure counter on (re-)add
	delete(p.pendingProbes, node.ID)
	peerCount := len(p.peers)
	p.peersMutex.Unlock()

	if p.metrics != nil {
		p.metrics.peersActive.Set(float64(peerCount))
		p.metrics.peerJoins.Inc()
	}
	return peerAdded, nil
}

// addPeer offers an unvouched referral and reports whether the table now
// holds the record: it was stored, or was already there unchanged.
func (p *Protocol) addPeer(node *Node) bool {
	admission, _ := p.admitPeer(node, peerSourceReferral)
	return admission == peerAdded || admission == peerKnown
}

// RefusedPeerReferrals returns how many new peer records were not stored
// because the peer table, or its share for unverified referrals, was full.
func (p *Protocol) RefusedPeerReferrals() int64 {
	return p.refusedReferrals.Load()
}

// UnverifiedPeerCount returns how many peer records are referrals that have
// not yet answered a health check.
func (p *Protocol) UnverifiedPeerCount() int {
	p.peersMutex.RLock()
	defer p.peersMutex.RUnlock()
	return len(p.unverifiedReferrals)
}
