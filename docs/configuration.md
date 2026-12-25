# Sopholeth node configuration

The node reads `NODE_*` environment variables, with `NODE_ID` for its ID.
The dashboard uses `DASHBOARD_STATE_DIR` for its own state.

## Network and listeners

| Variable | HTTP node default | Purpose |
| --- | --- | --- |
| `NODE_HTTP_PORT` | `8080` | HTTP API, gossip, and WebSocket port. |
| `NODE_ID` | Generated | Node identifier. Use distinct IDs within a deployment. A generated ID changes on every start; set a fixed one for any node others rely on. |
| `NODE_HTTP_ORIGIN` | Empty | External HTTP(S) origin for API/gossip behind a proxy; public roots must match their signed HTTPS origin. |
| `NODE_ADDRESS` | `localhost` | Advertised hostname or address peers use to reach this node; does not control listener binding. |
| `NODE_NETWORK` | `public` | Signed public discovery or `private` manual discovery. |
| `NODE_PEERS` | Empty | Comma-separated bootstrap seeds, as bare `host:httpPort` or explicit HTTP(S) origins. |
| `NODE_ENCLAVE` | `default` | Data replication boundary. |
| `NODE_INBOUND` | `false` | Accept WebSocket children when `true`; otherwise attach outbound on private networks when seeds are available, retrying with jittered backoff (5s doubling to 60s) until a substrate accepts. Advertised to peers as `inbound`, so transients skip nodes that accept no children. Public outbound attachment is deferred. |
| `NODE_MAX_CHILDREN` | `100` | Substrate attachment limit; `0` disables attachments. |
| `NODE_GOSSIP_PORT` | `9090` | Legacy advertised metadata; no listener binds this port. |

Set `NODE_ID` and `NODE_ADDRESS` (or `NODE_HTTP_ORIGIN`) explicitly on every
node that other nodes rely on, and always on public nodes and roots; the node
logs a warning at startup when either is missing. With a generated ID, each
restart joins under a new ID, and peers keep the old record until a health
check retires it. With the `localhost` default, peers on other hosts send this
node's PINGs and PUTs to themselves, so they evict it and it receives no
replicas. Embedded MCP nodes are exempt from the warning.

The HTTP listener binds all interfaces. Private mode disables public HTTPS
discovery; it does not add authentication or bind to loopback. An enclave is
a replication boundary, not an access-control boundary.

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
| `NODE_MAX_VALUE_BYTES` | `102400` | Maximum decoded value size (100 KiB); larger writes return `413`. |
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
limits aligned so peers can accept each other's writes. When raising them,
also raise the ingress body limits: gossip carries base64 values and needs
about 1.4 times the value limit plus room for keys and JSON metadata.
The node also retains a 10 MiB envelope ceiling on HTTP request bodies and on
inbound WebSocket messages (#154); raising value caps into that range needs
additional transport work (#214).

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
WebSocket gossip. Broader peer-message validation and resource accounting
remain tracked in #177/#178.

## Operations

| Variable | Default | Purpose |
| --- | --- | --- |
| `NODE_CLUSTER_SECRET` | Empty | Optional shared HMAC secret for peer traffic; does not authenticate clients. |
| `NODE_RATE_LIMIT` | `100` | HTTP requests per second per client (burst: twice this). Must be positive. |
| `NODE_GLOBAL_RATE_LIMIT` | `2000` | HTTP requests per second across all clients (burst: twice this). Must be positive. |
| `NODE_TRUST_PROXY` | `false` | Proxies whose forwarding headers are believed: `false`, `true` (loopback and private ranges), or a list of addresses and CIDR prefixes. |
| `NODE_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error`. |
| `NODE_STREAM` | Enabled | Set to `off` to disable `/v1/stream`. See [stream limits](api.md#live-stream). |
| `NODE_STATE_DIR` | `$HOME/.sopholeth/state` | Persistent service-owned state; HTTPS trust lives in its `discovery/` subdirectory. |
| `NODE_PPROF_ENABLED` | `false` | Enable a separate profiling listener. |
| `NODE_PPROF_ADDR` | `127.0.0.1:6060` | Profiling listener address. |

### Rate limits

A client is one IPv4 address or one IPv6 `/64`: rotating addresses inside a
`/64` shares one limit. An IPv4-mapped IPv6 address counts as its IPv4
address. The node-wide limit caps what many clients get together, so
spreading requests over many addresses or prefixes gains nothing past it. A
client over its own limit does not use up the node-wide limit. Both refuse
with `429` and `Retry-After: 1`; they are counted separately in
`http_rate_limited_requests_total` and
`http_global_rate_limited_requests_total`. Peer gossip and bootstrap are not
rate-limited.

The node keeps at most 65,536 client entries (about 10 MiB), evicting the
least recently used. An evicted client starts again with a full allowance;
eviction never refuses a request.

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
little escaping fit up to nearly 10 MiB; a larger `store` is refused by the
message limit, as a larger HTTP `PUT` is by the body limit.

MCP mode still starts an HTTP listener on all interfaces. A dedicated bind
setting and its defaults remain [prelaunch work](roadmap.md#before-public-alpha).

## Dashboard state

`DASHBOARD_STATE_DIR` overrides the dashboard state directory. Its default is
`$HOME/.local/state/sopholeth/dashboard`, falling back to
`/var/lib/sopholeth/dashboard`. This holds discovery metadata and topology
snapshots, not application payloads.
