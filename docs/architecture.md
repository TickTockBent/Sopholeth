# Sopholeth architecture

Sopholeth makes forgetting part of the storage lifecycle. A client leaves
named bytes, reachable peers carry them, and each node serves them for a
bounded local lifetime. Useful state survives through new writes from
participants who still need it.

The reference node is written in Go. The same executable runs an HTTP service
or an MCP stdio server with an embedded node. The service builds as `server`;
the [`soph` client](cli.md) is a separate executable.

## Components

| Component | Responsibility |
| --- | --- |
| [Memory store](../internal/storage/memory.go) | Local bytes, TTL checks, cleanup, and capacity accounting (keys, values, and per-entry overhead). |
| [Node entry point](../cmd/server/main.go) | Configuration, HTTP handlers, startup, and shutdown. |
| [Cluster](../internal/cluster/node.go) | Local writes, replication, and acknowledgement tracking. |
| [Gossip](../internal/gossip/protocol.go) | Peer knowledge, health checks, forwarding, and message deduplication. |
| [Tree manager](../internal/tree/manager.go) | Substrate and transient WebSocket attachment. |
| [Discovery](../internal/discovery/session.go) | HTTPS/TUF root discovery, runtime expiry, and refresh. |
| [Trust client](../internal/trust/bootstrap/README.md) | Signed metadata validation and durable rollback protection. |
| [MCP adapter](../internal/mcp/server.go) | Agent tools over stdio, sharing the local node. |
| [Dashboard](../cmd/dashboard/main.go) | Topology observation through a separate operator application. |

## Write lifecycle

1. A client writes a key, byte value, and TTL.
2. The receiving node stores the value in memory and begins its local TTL.
3. When replication peers are known, it queues the write for enclave gossip,
   whatever the quorum size. It does not wait for the sends.
4. Each receiving replica checks the write against its key and value limits
   and drops duplicates by message ID. It then stores the value with a new
   local TTL, queues any epidemic forwards and child fan-out, and answers its
   sender. It queues an ACK to the origin only if its store accepted the
   value, because an ACK means it holds a copy. A replica whose store refuses
   the value (for example, store full) still forwards it, so peers past it
   with room still receive it; it sends no ACK, answers its sender with the
   store error, and counts the miss in `gossip_relay_store_failed_total`. A
   write over the limits is rejected before any of this and is not forwarded.
5. The origin reports whether it observed the quorum threshold before its
   write timeout.

The origin gives each write a message ID of 128 random bits, independent of
the key, the node and the clock, so two writes to one key in the same clock
tick, on one node or on two, never share an ID. Forwards, ACKs and the
WebSocket envelope carry the origin's ID unchanged; the origin matches an ACK
to a write by that ID, then counts it once per sender (see
[Replication and quorum](#replication-and-quorum)).
6. Reads and listings exclude a value at local expiration. A periodic sweep
   removes the expired entry from the store.

Gossip sends (writes, forwards, ACKs, PONGs and SYNC replies) go through a bounded dispatcher in
[internal/gossip/dispatcher.go](../internal/gossip/dispatcher.go). Each peer
has a FIFO queue drained by a few workers (4 by default), which is also its
limit on sends in flight, and a global cap bounds sends in flight across
peers. Sends to one peer may complete out of order. Each send has its own deadline. Sends are
not tied to the client's request, so a slow or unreachable peer delays only
its own queue, and a `202` does not cancel delivery to other peers. When a
peer's queue is full, new messages for it are dropped and counted in
`gossip_send_queue_dropped_total`; there is no retry. A message that has
waited 15 seconds, in its queue and for a global send slot, is dropped unsent
and counted in `gossip_send_expired_total` (see
[Duplicates and late copies](#duplicates-and-late-copies)). Evicting a peer or
stopping the node cancels its queued and in-flight sends.

There is no client DELETE operation, durable payload archive, or payload
backfill when a node rejoins. Restarting a node loses its stored values.
Discovery caches and dashboard snapshots are operational metadata, separate
from the payload store.

## Replication and quorum

An enclave defines the set of peers that should receive the same values.
Every reachable member is a replication target; the design does not shard
data within an enclave. Other enclaves can share topology without exchanging
application values. An enclave name is not a credential.

For up to ten replication peers, gossip uses full broadcast. Above that
threshold, it uses approximately square-root fanout and epidemic forwarding.
A bounded message-ID cache suppresses repeated processing. This design aims
to spread writes across the enclave, but partitions, finite TTL, resource
limits, and process failures can prevent delivery.

### Duplicates and late copies

A write reaches a node once per path, so most nodes receive several copies.
The first copy is stored, ACKed and forwarded; later copies must not be, or a
copy that arrives late restarts the node's local lifetime and starts a
second propagation wave. Three local rules bound this (#152). None of them
compares clocks between nodes or reads the message's `timestamp`.

- **Send age.** A sender drops a gossip send that has waited more than 15
  seconds to start, measured on its own clock. With the 5-second send
  deadline, a copy reaches a peer within 20 seconds of the sender accepting
  it, or not at all.
- **Hop limit.** A PUT carries `hops`, the number of times it has been
  forwarded. The origin sends 0 and each forward adds one. A node stores and
  ACKs a copy whatever its count, but forwards only while `hops` is below 8.
  With the send age, every copy of a write is gone from the mesh within
  9 × 20 = 180 seconds of the write.
- **Duplicate window.** A node remembers each message ID for 180 seconds,
  the longest a copy can stay in the mesh, so any later copy is recognized
  and dropped: it is not stored again, ACKed or forwarded. The cache holds
  at most 100,000 IDs, so its memory is bounded. When it is full it drops
  the oldest ID first (#168) and counts the drop in
  `gossip_dedup_capacity_evictions_total`; the effective window is then
  shorter than 180 seconds. A copy that arrives after its ID was dropped is
  stored again with a fresh local lifetime and may be forwarded, but only
  until its hop count runs out, so the second wave stays bounded.

In simulations with asynchronous delivery, a wave can run past 8 hops in a
large enclave, because a node is often first reached along a long fast path.
The limit still made no measurable difference to coverage: a copy stopped at
the limit is stored, and its would-be targets are reached by other paths.

An overwrite is a new write with a new message ID, so it is never taken for
a late copy and propagates normally. The rules apply to copies inside the
mesh. Anyone can still write the same key and value again through the client
API or post a gossip message with `hops` 0; that is a new write, and its
lifetime starts on each replica when the replica accepts it. Two writes to
one key have no order: an older write's copy can still reach a node after a
newer write.

Nodes without these rules ignore `hops` and forward every copy as hop 0, so
the limit holds only along paths of nodes that have it. Below the fanout
threshold, nodes do not forward at all.

The current quorum calculation is:

```text
effective = min(known enclave nodes including self, replication factor)
quorum = max(1, floor(effective / 2) + 1)
```

The origin computes the quorum once, from its peer table when the write
starts; peers joining or leaving mid-write do not move it. The local write
supplies the first confirmation, under the origin's own node ID. A
single-node enclave can therefore confirm a write locally. The replication
factor controls the confirmation threshold, not a fixed placement set.

Each further confirmation is an ACK from a distinct sender ID, counted once
per write. The origin counts an ACK only if its sender is a replication peer
in the origin's own peer table: a peer in the origin's enclave now, or when
the write started (so a peer evicted mid-write still counts). Above the
fanout threshold that includes relays the origin never sent to, since they
ACK the origin directly. A repeated ACK from one sender, an ACK from an ID
the origin has no peer record for, one from another enclave, and one
claiming the origin's own ID are not counted. ACKs arriving after the write
completed or timed out are ignored.

HTTP returns `201` when the node observed enough distinct peers report a
stored copy to meet that quorum, and `202` when its quorum wait ends after
local storage, because the write timeout expired or the request ended. MCP
reports `confirmed` or `pending`. A request that ended before the local
store is an error, and nothing is stored. There is no durable
retry queue behind `202`.

This is replication bookkeeping from the origin's local peer table, not
authentication. Without `NODE_CLUSTER_SECRET`, a sender ID is an unchecked
claim, and a host that joins under several IDs can supply several ACKs. A
`201` is the origin's observation, not proof of independent copies and not a
consensus certificate.

## Same-key writes and time

The last PUT delivered to a node wins at that node. Writes do not compare
timestamps, merge values, reserve keys, or elect an authoritative writer.
Different delivery orders can leave different live values at different nodes,
even after connectivity recovers. A later write reaching those nodes or
expiration can remove that disagreement.

TTL begins on local acceptance, including acceptance of a replica. The wire
timestamp does not enforce a global expiration deadline. Delayed replication
can leave a value live after another node has expired its copy. A rewrite
starts a new lifetime.

Applications needing ordering, signatures, conflict resolution, or
observation age must encode those in their values and key conventions.
Client-side merge logic cannot recover competing values that were already
overwritten; use separate keys for branches that must remain observable.

## Discovery and reachability

All nodes run the same software, with separate discovery and connection roles:

| Role | Capability |
| --- | --- |
| Public root | Appears in the verified signed list and answers public bootstrap requests. |
| Substrate | Accepts inbound WebSocket attachments. |
| Transient | Attaches outbound to a substrate when one is available. |

These roles can overlap. They route and discover peers; they do not confer
ownership of client data. Roots do not approve client writes.

An under-peered node (fewer than replication factor − 1 peers) sends
`SYNC_REQUEST` to every known peer on each 30-second tick to ask for topology.
Each response is a one-way `SYNC` announcement, including the responder's own
entry and leaving out any peer whose last health check failed. The
announcements are queued on the requester's send queue, so
answering a `SYNC_REQUEST` never holds the inbound handler on the network. Bootstrap notifications and WebSocket welcome entries also use `SYNC`;
announcements never request another peer list. This prevents an endless exchange
when two nodes remain below their desired peer count. Upgrade participating
nodes together: older builds do not understand `SYNC_REQUEST`, and their legacy
`SYNC` messages are accepted as announcements without a peer-list response.

### Peer health

Every 30 seconds a node sends each peer a `PING` addressed to that peer's ID,
up to 16 at a time, so unanswering peers cannot stretch a round past the
next tick. The peer queues a `PONG` whose `in_reply_to` names the `PING`. A health
check passes only when that matching `PONG` arrives before the next round. A
`PING` that cannot be sent, or that goes unanswered, is one failure, and three
consecutive failures evict the peer. A node rejects any message whose `to`
names a different ID, so a process that restarted under a new ID, or a node
advertising someone else's address, cannot answer for the old record. An ACK
addressed elsewhere is rejected the same way and never counted.

A `PING` the peer refuses with `429` is neither a pass nor a failure. A node
answers that way when the sender is over its
[peer rate limit](configuration.md#peer-gossip-and-bootstrap), so the answer
means the peer is busy with this node's own gossip, not gone: evicting it
would remove a healthy peer exactly when it is under load. The round is
skipped for that peer. Its failure count stays where it was, since a `429`
does not show which ID answers at the address and only a matched `PONG`
clears the count. A failure already counted stays counted, and a `PING` that
was delivered in the round before and never answered is still counted in a
rate-limited round. So a peer that answers `429` in every round is never
evicted for it and never verified by it. Any other refusal (a `500`, a `503`,
a timeout, a refused connection) is a failure as before. A `PONG` that the
pinging node's own limit refuses is not seen by the pinger, which counts the
`PING` as unanswered.

A matched `PONG` shows which ID answers at that address. Any other ID in the
peer table with the same address is stale, usually the ID the same process
had before a restart, and is retired at once
(`gossip_peer_retirements_total`). This identifies the protocol handle at an
address, not the operator; joining stays open. Give long-running nodes a fixed
`NODE_ID` and a reachable `NODE_ADDRESS` or `NODE_HTTP_ORIGIN` (see
[configuration](configuration.md)). Upgrade nodes together: an older peer
does not echo `in_reply_to`, so a newer node evicts it after three rounds.

#### Peer table bounds

A node keeps at most 1,024 peer records, and at most 64 of them may be
records that have not yet answered a health check (#211). Both numbers are
fixed; there is no setting. A record enters the table on an unauthenticated
announcement (a bootstrap request, a `SYNC` or `SYNC_REQUEST`, or a peer
listed in a seed's bootstrap answer), and until its first matched `PONG`
nothing shows that anything answers at its address. That first `PONG`
releases the record's unverified slot. A record that never answers is evicted
after three rounds like any other.

When either bound is reached, a new record is not stored:

- Nothing is removed to make room. A peer that has answered a health check
  keeps its entry whatever arrives.
- The sender gets its ordinary answer: `200` for a `SYNC`, and the peer list
  for a bootstrap request, so a joining node can still reach the rest of the
  mesh. The record is not announced to other peers.
- The refusal is counted in `gossip_peer_referrals_refused_total` and logged
  at debug level only.

Two kinds of record are stored whatever the table holds, and use no
unverified slot: a signed root advertised at its signed origin and enclave,
and a seed the node bootstrapped from (the first record in the seed's answer
at the address the node dialled). The signed list and the node's own
configuration set how many of those there are; senders do not.

These are local resource limits, not membership. Any well-formed record is
accepted while there is room, nothing is approved or agreed, and a mesh of
more than 1,024 nodes still replicates: each node forwards a write to a
sample of the peers it does list.

What the limits cost a real node:

- While every unverified slot of a node is taken, a node that announces
  itself to it is not stored by it. The slots free within four rounds of
  the last unanswering record arriving; the node is then stored on its next
  announcement (an under-peered node announces every tick, any other node
  with its repair request) or when a neighbour names it.
- A node that starts in a mesh of more than 64 peers stores its seeds and
  the first 64 peers they list. The rest arrive with later repair answers,
  as health checks free the slots.
- A bootstrap request starts announcements to the other peers only when it
  stores a new record. Repeating a request for a stored record starts none.

Why these sizes. One record costs a `PING` every 30 seconds and, once the
node has queued a message for the peer, a 128-slot send queue with 4 workers:
about 23 KB and 4 goroutines. A health-check round sends 16 `PING`s at a
time, and an address that accepts a connection and never answers holds its
slot for the 5-second send timeout, so n such records add n/16 × 5 seconds to
a round: 20 seconds for 64, which still fits the tick, and 52 minutes for
10,000. A matched `PONG` is compared with every other record's address, so a
round over answering peers costs time quadratic in the table size: measured
on a loaded 4-core machine, 0.6 s for 512 peers, 3 s for 1,024 and 36 s for
4,096. Without a bound, announcements at the
[peer rate limit](configuration.md#peer-gossip-and-bootstrap) add records
faster than three failed rounds remove them.

A peer record is refused as malformed, on every path alike, when it has no
ID or names this node's own ID or advertised origin, when a field is too long
(ID and enclave 128 bytes, address 253, `http_origin` 300) or holds a control
character, when a port is out of range, when its address or `http_origin` is
not a usable HTTP(S) origin, or when `inbound` is not `true`, `false` or
empty. See [gossip messages](api.md) for the exact list.

#### Re-learning an evicted peer

Eviction is a local decision, and it can be wrong: a link that fails in one
direction for three rounds makes both ends evict each other, because the
`PONG` travels the failed direction for one of them. Two things bring a live
peer back, both through the same `SYNC_REQUEST` (#165):

- Every 10 ticks (5 minutes, starting at a random tick so nodes do not ask
  together) a node that is not under-peered sends one `SYNC_REQUEST` to one
  randomly chosen peer. A neighbour that still reaches the lost peer names
  it. A request that cannot be sent is tried with another peer on the next
  tick.
- A `PING` from a sender the node does not list gets no `PONG`, since the
  node has no route to it, but makes the node send that request on its next
  tick. So when one node re-learns the other, the other follows within a
  round, and neither evicts the other again for want of an answer. The
  `PING` itself adds no peer.

Two nodes that evicted each other list each other again within about six
minutes of the link working (one interval, then a round each way), provided
the peer they ask reaches both. This is local peer-table repair, not a membership protocol: no node's
list is authoritative, nothing is agreed, and a referral is still an
unauthenticated route that the health check then tests. A re-learned peer
receives writes made from then on. Writes it missed are not sent again. A
re-learned peer is a new record like any other: with the table or its
unverified share full it is stored once there is room
(see [peer table bounds](#peer-table-bounds)).

Cost: one request and one `SYNC` per peer the responder lists (at most the
128-message send queue), so a mesh of N nodes exchanges about N² repair
messages per 10 ticks against 2·N·(N−1) `PING`s and `PONG`s per tick, about
5% more messages for any N (12 nodes: 264 per tick, plus 14.4 on average).
A sender of `PING`s under unlisted IDs can raise one node's requests to one
per tick and no further.

Peers that are gone stay gone. With rounds on schedule, every node counts a
failed health check for a dead peer before any node evicts it, and a responder
does not name a peer with a failed check, so the dead peer is no longer
announced when the first node could learn it again. Two cases do come back
for a bounded time. A node that others reach but this node cannot is
re-learned once per interval and evicted again three rounds later, for as
long as the fault lasts. An ID retired after a restart can be named once by
a neighbour that has not yet pinged the new process; it is retired again in
the next round.

Private deployments supply manual HTTP seed addresses. Public discovery uses
a compiled public TUF bundle to verify an HTTPS bootstrap directory and
connect to its authenticated HTTPS origins. Runtime expiry withdraws official
root roles and recovery seeds while ordinary peer traffic continues. Advertised
`http_origin` preserves TLS routing through peer exchange. Omega does not
authorize ordinary peers or writes. See
[signed discovery](discovery.md) for the wire format and current limits.

WebSocket attachments use the same message format as HTTP gossip. They let a
transient that accepts no inbound connections still receive its enclave's
writes: a substrate sends each `PUT` it accepts down to the children in its own
enclave, except the child named in the `PUT`'s `from`. Each child has a
bounded send queue, so a slow child never delays the write or its siblings; a
child that falls too far behind is disconnected and reattaches, and misses the
writes it was dropped for. Both ends refuse an inbound WebSocket message over
10 MiB, the HTTP body cap, before reading its payload, and close the
connection with code 1009 (#154).
Replication does not travel up the attachment. A transient's own writes and
every ACK go over HTTP gossip, so a transient that its peers cannot reach
over HTTP receives no ACKs, and a write of its own that needs more than the
local copy for quorum reports 202. Sending a child's write up the attachment
and routing its ACKs back down is not implemented (#153). Public WebSocket
participation remains disabled pending multi-substrate validation and
safeguards; the testnet uses HTTP gossip.

Neither end of an attachment waits for the operating system to notice a dead
peer. Once the hello and welcome handshake completes, the substrate and the
transient each send a WebSocket ping every 30 seconds and count the pings the
other leaves unanswered; only a pong resets the count, not other traffic.
After three unanswered pings in a row the next tick closes the connection, so
a peer that goes silent or half-open is dropped 120 seconds (four intervals)
after the last ping it answered, which is between 90 and 120 seconds after it
went silent (#140). Each ping write is bounded by the 10-second write
timeout. The substrate then removes the child and frees its socket and its
place in the HTTP connection cap; the transient starts looking for another
parent. A connection whose socket fails outright is dropped as soon as the
read fails. Before the handshake the bounds are shorter: an accepted
connection that sends no hello is closed after 30 seconds, a malformed hello
at once, and a refused hello half a second after its goodbye. Ping and pong
are WebSocket control frames, not gossip messages, and say nothing about who
the peer is.

A hello must name a node ID: one with an empty ID is closed like a malformed
hello (code 1003). A connection is one child for its whole life, so further
hellos on a connection that has already sent one are ignored. A hello that
names a node ID another connection already holds replaces that connection:
the newcomer becomes the child and the older connection is closed (code 1000,
reason `replaced`). The usual cause is a transient that redialed after its
path to the parent died without a close frame, while the substrate still held
the dead socket; refusing the newcomer would turn it away from its own parent
until the heartbeat gave up on the old socket. A node ID is a label the node
chose, not a credential, so two live nodes started with the same ID displace
each other in turn, and anyone who can reach `/v1/ws` can displace a child by
naming it; the displaced transient reattaches. A replacement does not change
the child count, so it is allowed at capacity. A transient does not make a
connection its parent if that connection closed, or the substrate said
goodbye, between the welcome and the end of the handshake; it moves on to
its next candidate.

A goodbye can name up to five other substrates. What a transient does with
them depends on when the goodbye arrives. From its parent, it dials them
first, in the order given, when it looks for a new parent. From a substrate that turned
its hello away (at `NODE_MAX_CHILDREN`, with no welcome), or that said
goodbye between the welcome and the end of the handshake, the attempt has
failed like a refused dial: the transient adds the names to the front of its
cached candidates, goes on to whatever candidates it had left, and dials the
new ones in its next attach cycle, after the usual backoff (5 seconds,
doubling to 60, jittered). Each cycle dials the cached candidates first and
the configured seeds after them. So a transient whose only seed is full
reaches the substrate that seed names one backoff later, and two full
substrates that name each other are each dialed once per cycle, not in a
tight loop. A goodbye is no more trusted than the dial it answered: the
transient takes at most 16 alternatives from one goodbye, ignores entries
with no address or a port outside 1 to 65535, skips its own address, and
keeps at most 16 candidates learned from substrates that turned it away. A
wrong or stale entry costs one failed dial per cycle until a welcome
replaces the cached candidates.

A gossip frame names its type on the envelope and again in its payload. A
node does not send a message type that has no envelope type, and it drops a
received frame whose two types disagree or whose type it does not know,
without closing the connection. A send on a closed connection is an error,
never a silent success; a message still in a child's send queue when its
connection closes is dropped, and nothing reports it as delivered.

Any transient may attach to a substrate and share topology, whatever enclave
its hello names. From a child, a substrate accepts topology frames only
(`PING`, `PONG`, `SYNC`, `SYNC_REQUEST`). It drops a child's `PUT` and `ACK`
frames, whatever envelope carries them and whatever enclave the child
declared: such a write is not stored, forwarded or acknowledged, and such an
ACK is not counted. Writes go down only to children whose declared enclave is
the substrate's own; enclaves are replication scope, not authentication.

Each node advertises whether it accepts children (`inbound` in its node
information: `"true"`, `"false"`, or absent from older builds). When a
substrate hands a transient alternatives (in its welcome topology, or when it
says goodbye), and when the transient picks a new parent, peers that say
`"false"` are skipped. Peers in the transient's enclave come first, and within
an enclave peers that say `"true"` come before peers that say nothing. The
claim is routing metadata like an address, not a credential; a false claim
costs one failed dial. A transient waits a random delay of up to 2 seconds
before its first attach attempt, so the children of a departing substrate do
not all dial the same alternatives at once.

## Access and retention

Anyone who can reach the client API can read, list, or overwrite values.
Nodes can read plaintext and observe traffic metadata. Optional peer HMAC
does not add client access control. Keys may appear in diagnostics; payload
values must not be logged.

Encrypt confidential values before storing them. Authenticated encryption or
signatures can help clients reject altered content, but do not prevent
deletion by overwrite, withholding, or replay. Expiration is enforced by
cooperating nodes; it cannot erase copies retained by an observer or promise
secure erasure of process memory.

## Why this primitive extends beyond agents

Handoffs, temporary conversations, and presence signals all need information
that is useful while current. The longer-term research case is coordination
among autonomous, self-replicating probes with intermittent contact, limited
resources, and no shared present.

A probe can leave a signpost that later visitors inspect, update, and renew.
Information survives because successive participants choose to carry it,
rather than because a permanent archive preserves every observation.

The current implementation is terrestrial. Deep-time TTL representation,
bounded regional topology, store-and-carry transport, and evolving trust
require experiments and possibly new protocol versions. The
[simulation milestone](roadmap.md#probe-simulation) studies those questions
without treating them as current network capabilities.
