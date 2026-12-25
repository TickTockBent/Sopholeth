# Sopholeth node configuration

The node reads `NODE_*` environment variables, with `NODE_ID` for its ID.
The dashboard uses `DASHBOARD_STATE_DIR` for its own state.

## Network and listeners

| Variable | HTTP node default | Purpose |
| --- | --- | --- |
| `NODE_HTTP_PORT` | `8080` | HTTP API, gossip, and WebSocket port. `0` lets the operating system pick a free port; see [listener binding](#listener-binding). |
| `NODE_ID` | Generated | Node identifier, at most 128 bytes. Use distinct IDs within a deployment. A generated ID changes on every start; set a fixed one for any node others rely on. |
| `NODE_HTTP_ORIGIN` | Empty | External HTTP(S) origin for API/gossip behind a proxy; public roots must match their signed HTTPS origin. |
| `NODE_ADDRESS` | `localhost` | Advertised hostname or address peers use to reach this node. A standalone node binds every interface whatever this is; see [listener binding](#listener-binding) for MCP mode. |
| `NODE_NETWORK` | `public` | Signed public discovery or `private` manual discovery. |
| `NODE_PEERS` | Empty | Comma-separated bootstrap seeds, as bare `host:httpPort` or explicit HTTP(S) origins. |
| `NODE_ENCLAVE` | `default` | Data replication boundary. The name is at most 128 bytes. |
| `NODE_INBOUND` | `false` | Accept WebSocket children when `true`; otherwise attach outbound on private networks when seeds are available, retrying with jittered backoff (5s doubling to 60s) until a substrate accepts. Advertised to peers as `inbound`, so transients skip nodes that accept no children. Public outbound attachment is deferred. |
| `NODE_MAX_CHILDREN` | `100` | Substrate attachment limit; `0` disables attachments. |
| `NODE_GOSSIP_PORT` | `9090` | Legacy advertised metadata; no listener binds this port. |

Set `NODE_ID` and `NODE_ADDRESS` (or `NODE_HTTP_ORIGIN`) explicitly on every
node that other nodes rely on, and always on public nodes and roots; the node
logs a warning at startup when either is missing. With a generated ID, each
restart joins under a new ID, and peers keep the old record until a health
check retires it. With the `localhost` default, peers on other hosts send this
node's PINGs and PUTs to themselves, so they evict it and it receives no
replicas; a peer that advertises the same `localhost` origin itself refuses
the record outright. Embedded MCP nodes are exempt from the warning.

Peers refuse a record whose `NODE_ID` or `NODE_ENCLAVE` is longer than 128
bytes or holds a control character, whose `NODE_ADDRESS` is longer than 253
bytes, or whose `NODE_HTTP_ORIGIN` is longer than 300 bytes.

A node whose own `NODE_ID` or `NODE_ENCLAVE` is longer than 128 bytes does not
start, in standalone and `--mcp` mode alike: it exits with a message that
names the setting and the limit, before it contacts any peer. The other
limits above are not checked at startup.

Private mode disables public HTTPS discovery; it does not add authentication
or bind to loopback. An enclave is a replication boundary, not an
access-control boundary.

### Listener binding

The node opens its HTTP listener first, before it bootstraps or starts
gossip, and serves on that same listener. If the port cannot be bound (for
example, it is in use) the node logs `HTTP listen failed` and exits without
contacting any peer.

With `NODE_HTTP_PORT=0` the operating system picks the port. The node
advertises the port it was given, not `0`: bootstrap requests, gossip, the
WebSocket hello and the startup log all carry the bound port. The log line
`HTTP listener bound to <address>:<port>` shows it. Peers need a route to
that port, so use `0` only where they can reach any port on the node (the
same host, or a network without port filtering), and not behind a proxy or
port mapping.

The address the listener binds is separate from the address the node
advertises:

- A standalone node binds every interface, whatever `NODE_ADDRESS` is.
- An MCP node (`--mcp`) binds one loopback address when everything it
  advertises is loopback: `127.0.0.1` for the `localhost` default, or the
  loopback IP literal given in `NODE_ADDRESS` (`127.0.0.1`, `::1`). Only
  processes on the same host can reach it.
- An MCP node whose `NODE_ADDRESS` or `NODE_HTTP_ORIGIN` names anything other
  than `localhost` or a loopback IP literal binds every interface, as a
  standalone node does. Advertising such an address asks peers on other hosts
  to connect, and it may belong to a NAT or proxy in front of the host, so the
  node does not try to bind it. Hostnames are not resolved for this decision.

There is no separate bind setting. A loopback bind is not access control:
any local process can still read, list, and overwrite through the listener.

Setting manual peers bypasses signed discovery even in public mode. Such a
node does not become a verified root and returns `403` from public
`/v1/bootstrap`. Public roots must use verified discovery with no manual
peer override.

## Storage and replication

| Variable | Default | Purpose |
| --- | --- | --- |
| `NODE_REPLICATION` | `3` | Factor used to calculate the dynamic quorum threshold. |
| `NODE_MIN_TTL` | `300` | Local TTL floor for client and peer writes, in seconds; normalized to at least 300. |
| `NODE_MAX_TTL` | `86400` | Local TTL ceiling for client and peer writes, in seconds. |
| `NODE_MAX_VALUE_BYTES` | `102400` | Maximum decoded value size (100 KiB); larger writes return `413`. At most `7848480` (about 7.48 MiB) with the default key limit; see below. |
| `NODE_MAX_KEY_BYTES` | `1024` | Maximum decoded key size in bytes (1 KiB); longer write keys return `413`. |
| `NODE_WRITE_TIMEOUT` | `5` | Quorum wait in seconds; expiration normally produces `202`. |
| `NODE_MAX_STORAGE_MB` | `0` | Store capacity in MiB, counting each entry's key bytes, value bytes, and a fixed 256 bytes; `0` is unlimited. Full stores reject writes with `507`. |

Size limits must be positive. Maximum TTL must be at least the effective
minimum and at most 2147483647 seconds (the gossip wire format's ceiling);
invalid bounds fail startup. `NODE_WRITE_TIMEOUT` is the only bound on the
quorum wait: HTTP and MCP add no deadline of their own, and PUTs run outside
the 30-second response timeout other routes have. A wait that ends after the
local store, because the timeout expired or the client left, is reported as
`202` / `pending`.

These size caps are node settings, not protocol constants. Keep a network's
limits aligned so peers can accept each other's writes.

The body limit on `/v1/gossip/message` follows these caps, with no setting of
its own: four thirds of the value limit (values travel as base64), six times
the key limit for a JSON-escaped key, six times the key limit plus 64 bytes
for a JSON-escaped message ID, and 8 KiB for everything else in the message.
That is 157,400 bytes with the defaults. A longer body is answered `413`
without being parsed and counted in `http_oversized_requests_total`.
`/v1/bootstrap` bodies are limited to 8 KiB the same way. When raising the
caps, also raise the body limit of any proxy in front of the node to at least
the gossip figure.

The node also has a fixed 10 MiB (10,485,760 bytes) ceiling on one HTTP
request body and on one inbound WebSocket message (#154). A client sends a
value raw, but every path that replicates it carries it as base64 inside a
gossip message: an HTTP gossip body to peers, and the same message in a
256-byte envelope to WebSocket children. A value the client path accepts
must fit those too, or the node would store a write it can never replicate
and answer `202` for it. So the largest gossip message the caps admit (the
figure above) plus the 256-byte WebSocket envelope must fit the ceiling, and
a node whose caps do not fit refuses to start (#214):

```text
Invalid write limits: NODE_MAX_VALUE_BYTES=8388608 with NODE_MAX_KEY_BYTES=1024 cannot be replicated: ...; with this key limit the largest NODE_MAX_VALUE_BYTES is 7848480
```

With the default 1 KiB key limit the largest usable `NODE_MAX_VALUE_BYTES` is
7,848,480 bytes (about 7.48 MiB): 10,485,760 less the envelope (256), the
escaped key (6,144), the escaped message ID (6,528) and the rest of the
message (8,192) leaves 10,464,640 bytes of base64, which carries three
quarters of that. Each byte added to `NODE_MAX_KEY_BYTES` lowers the figure
by nine bytes. Nothing is clamped: the node starts with the caps it was
given or not at all. The ceiling itself is not configurable. A value at the
cap is replicated to peers and to WebSocket children; a test writes one at
the default cap and at 7,848,480 through the production router. The check
covers this node's own caps only: a peer with lower caps still refuses what
it would not store, and a proxy in front of a peer needs the body limit
described above.

Capacity counts, for every entry the store holds, its key bytes, its value
bytes, and a fixed 256 bytes for the entry's own bookkeeping (#217). The 256
is an estimate of what the store's entry, index, and expiry structures cost
per entry; a test measures 200–241 bytes on 64-bit Linux. An empty value
therefore still counts, and a store of `N` MiB holds at most `N` × 4096
entries however small they are. An overwrite replaces the old entry's count
with the new one. Expired entries stop counting when the sweeper removes them,
or sooner when a write that finds the store full reclaims them (up to 256 per
write). A write that is still refused with more expired entries left asks the
sweeper to run at once instead of at its next 30-second tick, so a retry
succeeds once the sweeper has caught up (#290).

Capacity is not total process memory. Stream subscribers, connections, request
buffers, and the Go runtime need memory on top of it, so keep the container
limit well above the capacity setting and plan from measured workloads. All
stored writes share key/value caps and TTL clamping, including HTTP and
WebSocket gossip. Peer messages are also bounded in their identifiers and
peer records; see the [API reference](api.md#node-endpoints). The number of
peer records a node keeps is not bounded.

## Operations

| Variable | Default | Purpose |
| --- | --- | --- |
| `NODE_CLUSTER_SECRET` | Empty | Optional shared HMAC secret for peer traffic; does not authenticate clients. |
| `NODE_RATE_LIMIT` | `100` | HTTP requests per second per client (burst: twice this). Must be positive. |
| `NODE_GLOBAL_RATE_LIMIT` | `2000` | HTTP requests per second across all clients (burst: twice this). Must be positive. |
| `NODE_MAX_CONNECTIONS` | `1024` | Open connections on the HTTP port, across all clients. Must be positive. |
| `NODE_MAX_CONNECTIONS_PER_CLIENT` | `256` | Open connections on the HTTP port from one client. Must be positive. |
| `NODE_TRUST_PROXY` | `false` | Proxies whose forwarding headers are believed: `false`, `true` (loopback and private ranges), or a list of addresses and CIDR prefixes. |
| `NODE_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error`, in any letter case. Any other value keeps the default and logs a warning naming it. |
| `NODE_STREAM` | Enabled | Set to `off` to disable `/v1/stream`. See [stream limits](api.md#live-stream). |
| `NODE_STREAM_SUBSCRIBERS` | `32` | `/v1/stream` connections the node serves at once. Must be positive; use `NODE_STREAM=off` to serve none. One client may hold a quarter of them, and never fewer than 2. See [stream limits](#stream-limits). |
| `NODE_STATE_DIR` | `$HOME/.sopholeth/state` | Persistent service-owned state; HTTPS trust lives in its `discovery/` subdirectory. |
| `NODE_PPROF_ENABLED` | `false` | Enable a separate profiling listener. |
| `NODE_PPROF_ADDR` | `127.0.0.1:6060` | Profiling listener address. |
| `NODE_OPERATOR_ADDR` | Empty | `host:port` of a separate listener for `/v1/metrics` and `/v1/status`. When set, the main listener answers `404` for both. See [operator listener](#operator-listener). |

### Rate limits

A client is one IPv4 address or one IPv6 `/64`: rotating addresses inside a
`/64` shares one limit. An IPv4-mapped IPv6 address counts as its IPv4
address. The node-wide limit caps what many clients get together, so
spreading requests over many addresses or prefixes gains nothing past it. A
client over its own limit does not use up the node-wide limit. Both refuse
with `429` and `Retry-After: 1`; they are counted separately in
`http_rate_limited_requests_total` and
`http_global_rate_limited_requests_total`.

The node keeps at most 65,536 client entries (about 10 MiB), evicting the
least recently used. An evicted client starts again with a full allowance;
eviction never refuses a request.

#### Peer gossip and bootstrap

`/v1/gossip/message` and `/v1/bootstrap` have a limit of their own: each
sender gets twice `NODE_GLOBAL_RATE_LIMIT` requests per second (4,000 by
default), with a burst of twice that. There is no setting for it. A sender is
counted like a client (one IPv4 address or one IPv6 `/64`, read through a
[trusted proxy](#trusted-proxies) the same way), and anyone who can reach
the path is a sender: the limit does not tell peers from other sources. A
refused request gets `429` and `Retry-After: 1` and is counted in
`http_peer_rate_limited_requests_total`.

The peer limit and the client limits share nothing. Gossip uses none of a
sender's client allowance and none of the node-wide limit, and client
requests use none of a sender's peer allowance. There is no node-wide limit
on peer requests. The node keeps at most 65,536 sender entries, separately
from the client entries and evicted the same way.

The size comes from what one peer can legitimately send another. In an
enclave where each node has at most 10 replication peers, nodes do not
forward each other's writes, and one peer sends another:

- one `PUT` for each client write it accepted, so at most its own
  node-wide limit per second;
- one `ACK` for each write the other node originated, so at most that node's
  node-wide limit per second;
- `PING`, `PONG` and `SYNC` messages, a few every 30 seconds.

With the same `NODE_GLOBAL_RATE_LIMIT` on both nodes, that stays under twice
the limit. Limits of this size assume:

- **Similar settings on peers.** A peer whose own node-wide limit is more
  than twice this node's can send more writes than this node admits.
- **One address per peer.** Peers that reach a node through one address (a
  NAT, a Docker bridge gateway when traffic enters through a published port,
  or a trusted proxy that passes no client address) share one sender entry
  and one allowance.
- **No forwarding.** With more than 10 replication peers, each node also
  forwards other nodes' writes to about √N peers. If every node in the
  enclave were writing at its node-wide limit at once, one peer could then
  send another about ⌈√N⌉ + 1 times that limit, which is more than this
  limit admits (N = 11 gives 5 times). Below that extreme a large enclave
  stays inside it.

The peer table has fixed bounds of its own, with no setting: 1,024 peer
records, of which at most 64 may be records that have not yet answered a
health check. Signed roots and the node's own bootstrap seeds are stored
beside them. A record that finds no room is not stored and is counted in
`gossip_peer_referrals_refused_total`; a steadily rising count means more
announcements are arriving than the node keeps. `gossip_peers_active` never
exceeds 1,024 plus the roots and seeds. See
[peer table bounds](architecture.md#peer-table-bounds).

A sender over the limit loses the refused messages: gossip sends are not
retried. A refused `PUT` is a missed replica and a refused `ACK` can turn a
`201` into a `202`. A refused `PING` is not a failed health check: the `429`
shows the peer is serving, so the sender skips that round for the peer,
neither counting a failure nor clearing earlier ones, and does not evict a
peer for refusing it (see
[peer health](architecture.md#peer-health)). A refused `PONG` is different:
the node that sent the `PING` refused the answer itself and only sees a
`PING` that went unanswered, which counts as a failed health check, and
three of those in consecutive 30-second rounds evict the peer until
bootstrap or a peer announcement adds it again. Watch
`http_peer_rate_limited_requests_total` on the receiving node and
`gossip_ping_failures_total` on the sender.

### Stream limits

`NODE_STREAM_SUBSCRIBERS` is the number of `/v1/stream` connections a node
serves at once. A request over it is answered `503` with `Retry-After: 5`.
Each subscriber costs the node in two ways, and the default of 32 was sized
from measurements of both (a 4-core Xeon E-2224, busy with other work at the
time):

- Every accepted write and every expiry the sweeper removes is sent to every
  subscriber while the store's write lock is held. With idle viewers that
  took about 1.4 µs per event at 8 subscribers, 6.5 µs at 32, 11 µs at 64,
  75 µs at 256 and 410 µs at 1024; a write of a 4 KiB value with no
  subscriber took about 15 µs. The sweeper removes up to 256 expired entries
  per lock hold, so under mass expiry that hold is up to about 1.7 ms at 32
  and 2.9 ms at 64, against 0.1 ms with no subscriber.
- An idle stream holds about 46 KiB. A stream that has just connected holds
  its encoded snapshot, up to 3.8 MiB, until the client has read it or the
  five-second write deadline passes, so a node whose every slot is taken by
  clients that connect and do not read holds 3.8 MiB per slot: 121 MiB at 32,
  242 MiB at 64. Building a snapshot also allocates 16–32 MiB that is freed
  at once. None of this counts toward `NODE_MAX_STORAGE_MB`.

Raise the setting on a node with memory to spare and a modest write rate;
the lock time per write grows in proportion.

One client may hold at most a quarter of the slots, rounded down, and never
fewer than 2: 8 of the default 32, 2 of 8, 16 of 64. This is not a setting. It
keeps a node that clients reach directly from having every slot taken from
one address. A client over its share is answered `503` with `Retry-After: 5`
and `stream connection limit reached for this client`; a full node answers
`stream connection limit reached`. A client is counted as for
[rate limits](#rate-limits): one IPv4 address or one IPv6 `/64`, taken from
forwarding headers only behind a [trusted proxy](#trusted-proxies). Clients
behind one address share its slots. Behind a proxy that is not trusted, every
stream counts against the proxy's address, so all of them together get one
client's share: set `NODE_TRUST_PROXY`. A proxy can apply a tighter cap of
its own, as the [public-network example](examples/public-network/nginx.conf)
does with two streams per visitor. The node keeps a count only for clients
with a stream open.

### Connection limits and timeouts

These protect a node that clients reach directly from connections that are
opened and then held: headers or a body sent a byte at a time, a response
never read, or keep-alive connections left idle. A reverse proxy in front of
the node normally absorbs these first; the node's own bounds still apply.

The timeouts are fixed:

| Bound | Value | When it passes |
| --- | --- | --- |
| Request line and headers | 10 s | The connection is closed without a response. |
| Whole request, headers and body | 30 s | The body read fails; the request is answered `400` or the connection is closed. A `PUT` gets 30 s for its body alone. |
| Response | 60 s from the end of the headers | The connection is closed. This covers the 30-second handler timeout and then 30 s for the client to read the response. |
| Idle keep-alive connection | 120 s | The connection is closed. Go HTTP clients, peers included, drop idle connections after 90 s, so they close first. |
| Request line and headers size | 6 × `NODE_MAX_KEY_BYTES` + 8 KiB (14 KiB by default) | `431`. Sized for two percent-encoded keys (`prefix` and `cursor` on `/v1/keys`) plus 8 KiB for everything else. |

Three kinds of request are meant to outlast the response bound and do: a
`PUT` waiting for quorum starts a fresh 30 s when it begins its answer, so
`NODE_WRITE_TIMEOUT` may be any length; `/v1/stream` allows 5 s per event,
however long the stream stays open; a `/v1/ws` attachment has no HTTP
deadline once upgraded.

The caps count open TCP connections on the HTTP port, including streams and
WebSocket attachments. Over `NODE_MAX_CONNECTIONS` a new connection is
answered `503`; over `NODE_MAX_CONNECTIONS_PER_CLIENT` it is answered `429`.
Both carry `Retry-After: 1` and are then closed, and are counted in
`http_global_refused_connections_total` and
`http_client_refused_connections_total`. `http_open_connections` shows the
current count. The refusal is written as soon as the connection is accepted,
so a client that had already sent its request may see a reset instead.

A client is counted as for [rate limits](#rate-limits) (one IPv4 address or
one IPv6 `/64`), but by the address of the TCP connection: the cap is applied
before any header is read, so forwarding headers play no part. Two
consequences:

- Connections from a [trusted proxy](#trusted-proxies) count toward the
  node-wide cap only. The proxy carries every client behind it, and only the
  proxy can limit connections per client. Set `NODE_MAX_CONNECTIONS` at or
  above the number of upstream connections the proxy may open. With
  `NODE_TRUST_PROXY=true`, direct clients at private addresses are exempt from
  the per-client cap too.
- Peers get no separate cap here, unlike with rate limits: when a connection
  is accepted nothing distinguishes a peer from any other source. The per-client
  default leaves room for peer gossip and for several clients or nodes behind
  one address. Raise it for a load generator or many nodes behind one
  address.

Both caps are settings because the right values depend on the host's file
descriptor limit and memory and on what shares an address in front of the
node. The node keeps a count per client only while that client has a
connection open.

### Trusted proxies

By default the node attributes each request to the address of the TCP
connection and ignores `X-Forwarded-For` and `X-Real-IP`. A client can write
those headers, so the node believes them only when the connection comes from
a proxy listed in `NODE_TRUST_PROXY`:

- `true` trusts loopback, RFC 1918, link-local and IPv6 ULA addresses: a
  reverse proxy on the same host or Docker network.
- A comma-separated list, such as `10.0.0.2,fd00::/8`, trusts exactly those
  addresses and prefixes. Use it for a proxy at a public address, or to
  narrow `true`. An invalid entry stops the node at startup.

From a trusted proxy the node reads `X-Forwarded-For` right to left and uses
the first address that is not a trusted proxy; anything left of it was
written by the client. If the header is missing, a parsed `X-Real-IP` is used
instead. A malformed entry ends the walk at the last trusted hop. A
connection from any other address is attributed to that address whatever
its headers say.

Trusting a proxy is only safe if clients cannot reach the node except
through it, and the proxy itself sets the forwarding headers rather than
passing on the client's. See the
[public ingress policy](public-network-bringup.md#client-addresses-and-rate-limits).

Keep profiling reachable only through an operator access path.

Keep `NODE_STATE_DIR` persistent and owned by the service account. It stores
public metadata and rollback history, never signing keys or application
payloads. The trust directory is private; missing/corrupt existing state is not
silently reset. Set the variable explicitly for service accounts without a
home. The node no longer reads the legacy `NODE_CACHE_DIR` DNS cache.

## Operator listener

By default a node serves everything on its one HTTP port, including
`/v1/metrics` (the whole Prometheus registry) and `/v1/status` (memory
statistics, goroutine count, uptime and version). Whoever can reach the port
can read both. `NODE_OPERATOR_ADDR` moves those two to a second listener
(#222):

- **Unset (the default):** no second listener. `/v1/metrics` and `/v1/status`
  are served on the main listener, as before.
- **Set to `host:port`:** the node opens a second listener on that address
  serving `GET /v1/metrics`, `GET /v1/status` and `GET /v1/health`, and
  nothing else. The main listener then answers `404` for `/v1/metrics` and
  `/v1/status`, the same `404` any unknown path gets. `/v1/health` stays on
  the main listener too, because proxies, health checks and `soph join` use
  it.

The startup log says which applies: `Operator listener bound to
<address>:<port> ...`, or `Operator listener: off (NODE_OPERATOR_ADDR unset);
/v1/metrics and /v1/status are served on the main listener`.

The operator listener is for the operator's own network. It has no rate
limit, no connection cap, no CORS headers and no authentication, and it
answers `GET` only. Bind it where only the operator can reach it:
`127.0.0.1:9100` on a host, or a private interface. An empty host (`:9100`)
or `0.0.0.0` binds every interface, which in a container is how a scraper on
the same Docker network reaches it; do not publish that port. The request
timeouts are those of the main listener (see
[connection limits and timeouts](#connection-limits-and-timeouts)).

The node binds the operator listener at startup, right after the main
listener and before it contacts any peer. If the address is not `host:port`,
cannot be bound, or uses the main HTTP port or the port of an enabled pprof
listener, the node logs `Operator listen failed` with the reason and exits.
Port `0` lets the operating system pick; the log line shows the result. At
shutdown the listener stops with the node; a request still in flight on it
gets 2 seconds.

The address is local configuration. It is not advertised: nothing in
`/v1/topology`, gossip or bootstrap carries it, and peers never use it.

### Who each path is for

For a node that clients and peers reach directly, without a proxy that
filters paths:

| Audience | Paths | Listener |
| --- | --- | --- |
| Anyone | `PUT`, `GET`, `HEAD /v1/data/{key}`; `GET /v1/keys`; `GET /v1/stream` (unless `NODE_STREAM=off`); `GET /v1/health`; `GET /v1/topology` | Main |
| Peers | `POST /v1/gossip/message`; `POST /v1/bootstrap`; `GET /v1/ws` (answered `404` by a node that accepts no children) | Main |
| Operator | `GET /v1/metrics`; `GET /v1/status` | Operator listener when `NODE_OPERATOR_ADDR` is set, otherwise main |
| Operator | `/debug/pprof/` | pprof listener, only with `NODE_PPROF_ENABLED=true` |

"Peers" describes who the paths are meant for, not who may call them: the
node cannot tell a peer from any other caller, and `NODE_CLUSTER_SECRET`
is the only check on those paths. The node has no client authentication on
any path.

`/v1/topology` keeps publishing peer IDs, addresses and ports, on the main
listener, whether or not the operator listener is on. This is the recorded
decision for #222: routing addresses are operational metadata the mesh
needs, and the [core principles](core-principles.md#opaque-key-value-storage)
say peer addresses can be visible in API responses. Topology is not
anonymized and is not moved to the operator listener.

### Tools that read status and metrics

- **Prometheus** and other scrapers: point them at the operator address,
  path `/v1/metrics`.
- **`soph status` and `soph metrics`** read from the endpoint of the saved
  network. Against a main listener that answers `404` they report the `404`
  and name the operator listener as the likely reason. To use them, save the
  operator address
  as its own network, which works because the operator listener serves
  `/v1/health`: `soph join 127.0.0.1:9100 --name node-operator`, then
  `soph --network node-operator status`. Only `health`, `status` and
  `metrics` work on that network; every other command gets `404`.
- **The dashboard** reads `/v1/status` and `/v1/metrics` from the address
  each node advertises in topology and has no setting for an operator
  address. A node with an operator listener stays on the map as reachable,
  with its peers and edges, but its uptime, heap, goroutine and gossip
  counter figures read `0`. The snapshot has no field that tells this from a
  real zero.

## MCP defaults

With `--mcp`, the default network is private, HTTP port is `0` (OS-assigned),
store capacity is 50 MiB, gossip metadata port is `0`, and log level is
`warn`. Explicit environment values override these defaults. Logs go to
stderr; stdout carries MCP messages.

One MCP message (one line of JSON-RPC) may be at most 10 MiB. This is the
same fixed envelope that caps HTTP request bodies and WebSocket messages; it
is not configurable. `NODE_MAX_VALUE_BYTES` applies separately, to the decoded
`data` string of a `store` call. JSON escaping can make a string up to six
times its decoded size, so a value at the default 100 KiB limit needs at most
about 600 KiB of message and always fits. If `NODE_MAX_VALUE_BYTES` is raised,
values up to about 1.6 MiB fit however they are escaped and values that need
little escaping fit up to the largest value limit a node starts with (about
7.48 MiB with the default key limit; see
[storage and replication](#storage-and-replication)). A `store` whose
escaped message is longer is refused by the message limit and nothing is
stored.

MCP mode still starts an HTTP listener, which other nodes use to replicate to
it. With the defaults it listens on `127.0.0.1` only and advertises
`localhost` with the port the operating system assigned, so peers on the same
host reach it and other hosts cannot. Setting `NODE_ADDRESS` or
`NODE_HTTP_ORIGIN` to a non-loopback address makes it listen on every
interface; see [listener binding](#listener-binding).

## Dashboard state

`DASHBOARD_STATE_DIR` overrides the dashboard state directory. Its default is
`$HOME/.local/state/sopholeth/dashboard`, falling back to
`/var/lib/sopholeth/dashboard`. This holds discovery metadata and topology
snapshots, not application payloads.
