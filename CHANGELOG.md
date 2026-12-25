# Sopholeth changelog

## Unreleased

### Test applications

- Recreate Fade at `sopholeth.com/fade/`: a public ephemeral chat channel with
  optional callsign/location, 5-minute to 1-day lifetimes, node selection,
  live updates, key lookup, and polling fallback. Use the current site design
  tokens and ordinary node APIs; no separate backend or message database.
- Keep the chat composer in view, order messages oldest first, support
  Enter-to-send, and preserve the reader's position when new messages arrive.
  Move node controls and key lookup into Channel details. Redirect slashless
  site paths so `/fade` loads its own stylesheet, script, and configuration.

### Repository maintenance

- Gate Docker publishing on tests and protected refs (#223). Publishing runs
  the Go suite on the same commit first. `main` publishes `:edge` and
  `:sha-<short>`; only `v*` release tags publish `:latest`, after the tagged
  commit is shown to be on `main` and the trust anchor is checked against
  `OMEGA_EXPECTED_SHA256` from the reviewer-protected `release` environment.
  Registry credentials move to a `publish` environment limited to `main` and
  `v*` tags.
  The Test workflow now always reports a required **Test gate** check. The
  `main` and `v*` tag rulesets are kept in `.github/rulesets/`.
- Remove archived burn-in output, completed rehearsal/audit reports, the old
  stream mockup, and unused marketing assets. Condense the network/stream plans
  and omega design; update current guides for the running public testnet.
  Historical records remain in Git history.
- Stop setting the legacy `NODE_GOSSIP_PORT` in the development
  `docker-compose.yml`. No listener binds that port. The setting itself and the
  advertised `port` field stay until the next wire-contract change.
- Remove code nothing read (`Protocol.quorumSize`, the `client_ip` request
  context value, `MemoryStore.GetStats`), close the WebSocket heartbeat stop
  channel with `sync.Once` instead of recovering from a double close, and
  correct a stale comment in the dashboard orchestrator (CLO-719).
- Remove two more pieces of code nothing read (#177): the message handler
  `HTTPTransport` stored and never called (inbound gossip arrives through the
  node's HTTP server; `SetMessageHandler` stays as a no-op because the
  `Transport` interface has it), and `WriteOperation.Error`, which nothing
  ever set.

### HTTP ingress

- Never redirect a request to a cleaned path (CLO-887). The node's router
  has not cleaned paths since #91, but the handler around it, which serves
  `/v1/ws` beside the router, was an `http.ServeMux`, and that answered `307`
  to the cleaned path for any path with a doubled slash or a dot segment.
  `PUT /v1/data//lead` was answered `307` to `/v1/data/lead`, where a client
  that followed the redirect wrote the key `lead`, which it had not asked
  for. The handler now branches on the exact path `/v1/ws` and sends
  everything else to the router as sent; `/v1/ws` skips and shares the same
  wrappers as before. A path is served as given or refused, never rewritten:
  - Under `/v1/data/`, everything after the prefix is the key as sent.
    `/v1/data//lead`, `/v1/data/a//b`, `/v1/data/./x` and `/v1/data/../x`
    answer `400` with the key rule's text for a key with a `/` (#171), as
    `/v1/data/lead/` already did. `/v1/data/.` and `/v1/data/..` are the keys
    `.` and `..`: a PUT answers `400` with the rule's text and a GET or HEAD
    answers `404`, as the `%2E` spellings already did. `soph put .` now
    reports a refused key and `soph get .` reports not found, instead of
    `node returned HTTP 307`.
  - Anywhere else, an uncleaned path is an unknown path and answers `404`
    instead of `307`: `//v1/data/x`, `/v1//data/x`, `/v1//health`,
    `//v1/health`, `/v1/./status`, `/v1/../v1/health`, `/v1//keys`,
    `/v1/gossip//message`, `/v1//ws`, `/v1/./ws`, `//` and `/./`, for every
    method. A trailing slash (`/v1/health/`, `/v1/ws/`) already answered
    `404`.
  - `/v1/ws` is matched on the path exactly as sent, so the percent-encoded
    spelling `/v1/%77s`, which reached the WebSocket handler, answers `404`.
  - Clean paths answer as before on every route, and a request target of `*`
    still answers `400`.

- Add `NODE_OPERATOR_ADDR`, a separate listener for `/v1/metrics` and
  `/v1/status` (#222). A node served both on its one HTTP port, next to the
  data API, so what a directly reachable node revealed (the whole Prometheus
  registry, memory statistics, goroutine count, uptime, version) was decided
  only by whatever proxy sat in front of it. With the setting unset nothing
  changes. With it set to `host:port`, the node serves `GET /v1/metrics`,
  `GET /v1/status` and `GET /v1/health` on that address and nothing else
  there, and the main listener answers `404` for `/v1/metrics` and
  `/v1/status`, as for any unknown path. `/v1/health` stays on the main
  listener as well. The operator listener has no rate limit and no CORS
  headers, is bound before the node contacts any peer, and stops the node at
  startup with `Operator listen failed` if the address is malformed, in use,
  or on the main HTTP port or an enabled pprof port. The address is not
  advertised to peers. `/v1/topology` keeps publishing peer addresses and
  ports: routing addresses are operational metadata the mesh needs. The
  public roots keep their nginx policy and do not set it. `soph status` and
  `soph metrics` now name the operator listener when they get a `404`; the
  dashboard keeps such a node on the map with zero status figures. See
  [operator listener](docs/configuration.md#operator-listener).
- Send `Vary: Origin` on every response that passes the CORS middleware, and
  list `HEAD` in `Access-Control-Allow-Methods` (CLO-719). The node echoes the
  request's `Origin` in `Access-Control-Allow-Origin`, so a shared cache could
  have served one origin's copy to another. `HEAD /v1/data/{key}` was already
  served but not listed.
- Answer a request with no key (`/v1/data/`) with `400 key must not be empty`
  (CLO-719). It was answered `400 key must not contain '/'`.
- Stop refusing requests by User-Agent and stop sending `X-XSS-Protection`
  (CLO-719). The node answered `403` when the User-Agent named one of six
  scanners (`sqlmap`, `nikto`, `nmap`, `masscan`, `gobuster`, `dirbuster`). A
  client chooses its own User-Agent, so the list stopped nothing. The
  `http_suspicious_requests_total` metric goes with it. Browsers have removed
  the filter `X-XSS-Protection` controlled; the `Content-Security-Policy`
  header stays.
- Limit peer gossip and bootstrap requests per sender (CLO-833).
  `/v1/gossip/message` and `/v1/bootstrap` passed no rate limit, so a write
  arriving as gossip was counted against neither the per-client limit nor
  the node-wide limit. Each sender (IPv4 address or IPv6 `/64`, as for
  clients) now gets twice `NODE_GLOBAL_RATE_LIMIT` requests per second on
  these paths, 4,000 by default, with a burst of twice that. There is no new
  setting. The peer limit is separate state: gossip uses none of a sender's
  client allowance or of the node-wide limit, and client requests use none
  of the peer allowance. Over the limit a request is answered `429` with
  `Retry-After: 1` and counted in `http_peer_rate_limited_requests_total`.
  The size covers what one peer legitimately sends another while nodes do
  not forward each other's writes (up to 10 replication peers) and peers
  have similar limits; peers that share one address share one allowance. See
  [peer gossip and bootstrap](docs/configuration.md#peer-gossip-and-bootstrap).
- Test that an empty `/v1/keys` listing is `{"keys":[]}` (#177). The handler
  already answered that way, but the only test decoded the body into a
  slice, which reads `null` and `[]` alike. The new test compares the body,
  with and without `limit` and `prefix`.
- Refuse at startup value and key limits whose writes cannot be replicated
  (#214). `NODE_MAX_VALUE_BYTES` could be raised up to the 10 MiB request
  ceiling, and a client value travels raw while every replication path
  carries it as base64 in a gossip message, a third larger. With an 8 MiB
  cap a node stored an 8 MiB value and answered `202`, its peer answered
  `413` to the 11.2 MB gossip body, and an attached WebSocket child dropped
  the connection, so the value existed on one node only. The node now checks
  that the largest gossip message its limits admit, plus the 256-byte
  WebSocket envelope, fits the fixed 10 MiB ceiling on HTTP request bodies
  and WebSocket messages, and otherwise stops with `Invalid write limits`,
  naming both settings and the largest value limit that fits. With the
  default 1 KiB keys that is 7,848,480 bytes (about 7.48 MiB). Nothing is
  clamped and there is no new setting. The defaults and any cap up to that
  figure behave as before; tests write an at-cap value through the
  production router at the default cap and at 7,848,480 bytes and read it
  back from a peer (HTTP gossip) and a WebSocket child. See
  [storage and replication](docs/configuration.md#storage-and-replication).
- Size the `/v1/gossip/message` body limit from the value and key limits
  (#177). The path read up to the node's 10 MiB request ceiling whatever
  `NODE_MAX_VALUE_BYTES` was, so a body a hundred times larger than any
  message the node would store was read and parsed before the value check
  refused it. The limit is now the size of the largest message the node's
  limits admit: four thirds of the value limit for base64, twelve times the
  key limit plus 384 bytes for a JSON-escaped key and message ID, and 8 KiB
  for the rest (157,400 bytes with the defaults). `/v1/bootstrap` bodies are
  limited to 8 KiB. There is no new setting; see
  [storage and replication](docs/configuration.md#storage-and-replication).
  - A longer body on either path is answered `413` before it is parsed, also
    when it is sent without a `Content-Length`. A chunked body over the
    10 MiB ceiling used to be answered `400 Failed to read request body`.
  - `http_oversized_requests_total` now counts a body that runs past a limit
    while it is read, on any route. It counted only requests that declared
    an oversized `Content-Length`.
  - Compatibility: a proxy in front of a node needs a body limit of at least
    the gossip figure, as before. A peer whose own limits are higher than
    this node's gets `413` for the messages this node would have refused
    after parsing them.
- Bound header, body, response and idle time and cap connections on the node
  HTTP server (#219). The server set no timeouts and accepted any number of
  connections, so a client could hold connections open indefinitely by
  sending headers or a body a byte at a time, by never reading a response,
  or by leaving keep-alive connections idle. The per-request rate limit never
  saw these, because no request had completed.
  - Fixed timeouts: 10 s for the request line and headers, 30 s for the whole
    request including its body, 60 s from the end of the headers for the
    response (the 30-second handler timeout plus 30 s to write), and 120 s
    for an idle keep-alive connection.
  - The request line and headers are limited to 6 × `NODE_MAX_KEY_BYTES` +
    8 KiB (14 KiB by default, down from Go's 1 MiB); more is answered `431`.
  - New caps on open connections: `NODE_MAX_CONNECTIONS` (default 1024) for
    the node and `NODE_MAX_CONNECTIONS_PER_CLIENT` (default 256) per IPv4
    address or IPv6 `/64` of the TCP peer. Over the node cap a connection is
    answered `503`, over the client cap `429`, with `Retry-After: 1`, and
    closed. Refusals are counted in `http_global_refused_connections_total`
    and `http_client_refused_connections_total`; `http_open_connections` is
    the current count. Connections from a trusted proxy count toward the node
    cap only. Peer connections are counted like any other.
  - A `PUT` waiting for quorum, `/v1/stream` and `/v1/ws` attachments are not
    cut off by the response timeout: a `PUT` starts a fresh write deadline
    when it answers, the stream keeps its 5 s per event, and the WebSocket
    upgrade clears the HTTP deadlines.
  - Compatibility: a client that takes more than 30 s to send a request,
    has not finished reading the response 60 s after sending its headers, or
    sends more than about 14 KiB of headers is now cut off. A response that cannot be written
    within its deadline is truncated, which includes a very large unpaged
    `/v1/keys` listing on a slow link; page with `limit`. Idle connections
    are closed after 120 s; clients that reuse connections should retry a
    request that fails on a closed connection. A node behind a proxy that
    opens more than 1024 upstream connections, or a load generator holding
    more than 256 connections from one address, needs the caps raised.
- Rebuild the HTTP rate limiter (#221, #159).
  - Forwarding headers are believed only from a trusted proxy.
    `NODE_TRUST_PROXY` now takes `false`, `true` (loopback and
    private-network peers) or a list of addresses and CIDR prefixes.
    `X-Forwarded-For` is read right to left past trusted hops, so entries
    a client adds are ignored. `X-Real-IP` is used only if it parses. A
    direct connection from any other address is attributed to that address.
    Before, `true` trusted the leftmost `X-Forwarded-For` entry from anyone,
    so a client could pick a fresh rate-limit bucket on every request.
  - IPv6 clients share one limit per `/64`. IPv4-mapped addresses count as
    IPv4.
  - The per-client table holds at most 65,536 entries and evicts the least
    recently used. Before, rotating addresses grew it without bound for up to
    15 minutes.
  - New node-wide ceiling `NODE_GLOBAL_RATE_LIMIT` (default 2000/s, burst
    twice that). It is counted in `http_global_rate_limited_requests_total`.
    A client over its own limit does not use it up.
  - No lock is shared by every request any more: the table is split into 64
    independently locked shards, and the ceiling is a single atomic value.
  - The limit is now exact. The old refill dropped fractional tokens, so a
    client sending steadily got about half the configured rate.
  - `429` responses carry `Retry-After: 1`.
  - `NODE_RATE_LIMIT` and `NODE_GLOBAL_RATE_LIMIT` must be positive. Before,
    `0` refused every client request. An invalid `NODE_TRUST_PROXY` entry
    stops the node at startup.

### MCP

- Report the build version in MCP `serverInfo` (CLO-580). `initialize`
  answered with a hardcoded `2.1.0` from before the rename. The node and
  `soph version` now read one value from `internal/buildinfo`: the version
  linked into a release build, else the module version the Go toolchain stamps
  from the checkout (for example `v0.0.0-20261219190306-351d99a95190`), else
  `devel`. The Docker image takes it from an optional `VERSION` build argument
  and reports `devel` without one; the publish workflow does not pass it yet.
  `soph version` printed "development build" and now prints the same value.
- Negotiate only the MCP revisions the server implements (#132). `initialize`
  echoed back any `protocolVersion` the client sent. It now answers with the
  requested version for `2024-11-05`, `2025-03-26`, `2025-06-18` and
  `2025-11-25`, and with `2025-11-25` for anything else, including an absent
  version. A version that is not a string returns `-32602` with the supported
  list. To make `2025-03-26` true the server now accepts JSON-RPC batches,
  the one requirement of that revision it lacked. `2026-07-28` is not
  implemented: it has no handshake and needs `server/discover`. See
  [MCP protocol](docs/api.md#mcp-protocol).
- Return invalid params (`-32602`) for an unknown or empty tool name in
  `tools/call` (#129). It returned method not found (`-32601`), which is for
  unknown RPC methods, and an empty name gave the message "unknown tool: ".
  Failures of a tool that ran still come back as `isError: true` results.
- Bound the size of one MCP message (#128). The server read each line with no
  limit; the 1 MiB buffer was a starting size, not a cap, so a line of any
  length was held in memory. A message may now be at most 10 MiB, the same
  envelope as HTTP bodies and WebSocket messages. A longer line is dropped as
  it is read, answered with `-32600` and a null `id`, and the server carries
  on with the next line. The value limit (`NODE_MAX_VALUE_BYTES`) still
  applies to the decoded `data` of a `store`; see
  [MCP defaults](docs/configuration.md#mcp-defaults).
- Read MCP `list_keys` in pages of 1,000 keys (#291). The tool walked every
  live key under one store read lock, so a large keyspace held writers up for
  the whole walk. It now reads the way `/v1/keys` without a limit does and
  frees the lock between pages. Keys and their lexicographic order are
  unchanged, and the prefix is applied by the store instead of afterwards.
  The listing is no longer one snapshot: a key written or expired during the
  walk may or may not appear. A listing with no keys is now always `[]`; an
  empty store used to give `null`. The unpaged `Scan` is removed from the
  store and the cluster node.
- Cap the MCP requests in flight at 16 (CLO-849). The server started one
  goroutine per input line with no limit, so a host that sent requests faster
  than they finished could grow memory without bound, up to 10 MiB a line. It
  now works on at most 16 lines at once and stops reading stdin until one
  finishes; later messages wait in the pipe and none is refused. A batch is
  one line and its elements still run one after another. When stdin closes
  the server answers what it has read before it exits, and a cancelled
  context ends the wait for a slot. The number is fixed; see
  [MCP protocol](docs/api.md#mcp-protocol).
- Tidy four MCP protocol edges (CLO-849).
  - A JSON-RPC response object from the client (a `result` or `error` and no
    `method`) gets no reply. It was answered with `-32601` "method not
    found: ".
  - JSON that is not an object, as a line or as a batch element, is an
    invalid request (`-32600`, null `id`); it was a parse error (`-32700`).
    So is an object with no `method`, or with a `method` that is not a
    string, answered with the object's `id` when it has one. Text that is not
    JSON is still `-32700`.
  - `store` refuses a `key` that is not a string with a tool error. It
    ignored such a key and stored the value under a generated one. An absent
    or empty `key` still gets a generated key.
  - A `null` `key` or `ttl_seconds` counts as not given, since some clients
    send `null` for the arguments they leave out. A `null` `ttl_seconds` was
    refused before.
  - `store` refuses a `ttl_seconds` with a fractional part (`600.7`) with a
    tool error; it was truncated to `600`. `600.0` is still accepted. A
    number too large for an integer (`1e300`) is now clamped to the maximum
    TTL like any other large value; on amd64 it was stored with the minimum.
- Refuse command-line arguments the node does not know (#177). The node
  looked for the exact string `--mcp` among its arguments and ignored
  everything else, so `--mcp=true`, `-mcp` and any typo started a standalone
  node with standalone defaults (public network, port 8080, every
  interface) where an embedded MCP node was meant. The command line is now
  parsed: `--mcp`, `-mcp` and `--mcp=true` select MCP mode, `--mcp=false`
  does not, `-h` and `--help` print the usage, and any other argument stops
  the node with exit status 2 and the usage, before it binds a port.
  Compatibility: a launcher that passed extra arguments, which were ignored,
  must stop passing them.
- Two MCP corrections (#177).
  - `store` computed `expires_at` after the write returned, so a `pending`
    result reported an expiry late by the whole `NODE_WRITE_TIMEOUT`. The
    estimate is now taken when the write starts, which is when the node
    stores the value, and matches what `retrieve` reports to within a
    second.
  - `notifications/initialized` sent with an `id` was answered with a
    response that had neither a `result` nor an `error`. It now gets an
    empty result, like `ping`. Without an `id` it is a notification and
    still gets no reply.
- Test the `store` tool's `pending` result over JSON-RPC (#131). The suite
  called `tools/call` only on a single node, where every write is confirmed.
  A test now stores through a node whose one peer never acknowledges and
  whose write timeout is 200ms, and checks that the result says `pending`,
  has the same fields as a confirmed one, and that `retrieve` returns the
  value. Tests only.

### Node lifecycle

- Register for shutdown signals before the node logs that it is online
  (CLO-879). The node logged `Node online.` and registered for SIGINT and
  SIGTERM a few steps later, so a signal sent as soon as that line appeared
  could end the process at once, with no shutdown. A signal received from
  that line on now waits until the handler starts and begins a normal
  shutdown. A signal earlier in startup still ends the process at once.
- Refuse to start with a `NODE_ID` or `NODE_ENCLAVE` longer than 128 bytes
  (CLO-890). Peers have refused a peer record with a longer ID or enclave
  name since #211, so such a node started, was listed by no peer, and logged
  nothing about it. It now exits at startup with a message that names the
  setting and the limit, before it contacts any peer, in standalone and
  `--mcp` mode alike. The limits are the ones peers apply
  (`gossip.MaxNodeIDBytes`, `gossip.MaxEnclaveBytes`).
- Close the parent connection a new one replaces (CLO-890).
  `tree.Manager.Attach` on a manager that already had a parent made the new
  connection the parent and left the old one open: its substrate kept the
  transient as a child and kept sending it writes until the manager stopped.
  The replaced connection is now closed with `1000`, as a substrate closes
  the connection a new hello under the same node ID replaces, and no
  reattach starts. The node itself attaches only through the reattach loop,
  which runs when there is no parent, so this was reached through `Attach`
  directly. Reconnect and backoff behaviour is unchanged.
- Generate node IDs and keys from random bytes only (CLO-395). A node started
  without `NODE_ID` took `node-<nanosecond clock>`, so two nodes started in
  the same clock tick shared an ID; it now takes `node-` and 16 random hex
  characters. Keyless `soph put` and MCP `store` already made random
  UUID-shaped keys, with a fallback to `k-<nanosecond clock>` if the random
  source failed; that fallback is removed, since two keyless writes in one
  tick would have shared a key and the second would have overwritten the
  first. Nothing changes on the wire.
- Bind the HTTP listener before anything reads its port, and bind loopback
  only in MCP mode (#158, #126). The node built its cluster node, sent its
  bootstrap requests and built the tree manager with the configured
  `NODE_HTTP_PORT` and opened the listener afterwards. With port `0`, the MCP
  default, it advertised `http_port: 0`, so peers sent its gossip to port 0
  and it received no replicas. The listener is now opened first and the bound
  port is the only port value the rest of startup sees; the server serves on
  that same listener. A port that cannot be bound stops the node before it
  contacts a peer. The listener was also bound to every interface in every
  mode. An MCP node now binds `127.0.0.1` (or the loopback IP literal in
  `NODE_ADDRESS`) unless `NODE_ADDRESS` or `NODE_HTTP_ORIGIN` advertises a
  non-loopback address, in which case it binds every interface so that what
  it advertises stays reachable. Standalone nodes bind every interface as
  before. The startup log line is now `HTTP listener bound to
  <address>:<port>`. See [listener binding](docs/configuration.md#listener-binding).
- Finish shutdown before the process exits (#151). On SIGINT or SIGTERM a
  standalone node returned from `main` as soon as `http.Server.Serve` did,
  which happens the moment `Shutdown` closes the listener. In-flight requests
  were cut off mid-drain, and the security middleware, tree manager and
  cluster were never stopped. `main` now waits for the whole shutdown
  sequence before logging "Shutdown complete." and exiting. A second signal
  exits at once. MCP mode already waited.
- Tell seeds from peers in the startup log (#177). The line
  `Node online. Peers: 3.` printed the number of configured bootstrap seeds,
  so a node that reached none of them still reported three peers. It now
  reads `Node online. Seeds: 3, peers: 0. Network: private`, with the peer
  count taken from the peer table after bootstrap.
- Report an unknown `NODE_LOG_LEVEL` (#177). A value that is not `debug`,
  `info`, `warn` or `error` (for example `warning`) was ignored without a
  word and the node logged at its default. It still keeps the default, and
  now logs one warning that names the value and the level in effect. The
  level itself is now read and set atomically; it was a plain variable
  shared by every logging goroutine.
- Exit on a second signal in MCP mode too (#177). A standalone node already
  exited at once, with status 1, when a second SIGINT or SIGTERM arrived
  during shutdown. An MCP node (`--mcp`) took the first signal and ignored
  every later one, so it could not be interrupted during the drain of up to
  10 seconds. Both modes now share one handler. An MCP node also registers
  for signals before its HTTP listener starts serving, not after. A test now
  runs the real binary in both modes and checks the second signal.
- Make `Protocol.Stop` wait for the gossip background work, and safe to call
  twice (#177). The health-check loop ignored `Stop` and ran until the
  context given to `Start` ended. Announcing a joined node to each peer ran
  on goroutines `Stop` did not track, under a context nothing cancelled and
  with sleeps between three attempts, so a stopped node could go on sending
  for up to about 18 seconds. A second `Stop` panicked on an already closed
  channel. `Stop` now cancels the sends in flight, ends the backoff waits,
  returns only when the health check, topology sync, announcements and send
  workers have exited, and does nothing on a second call. A join handled
  after `Stop` announces nothing.
- `ClusterNode.Stop` now closes the local store as well as stopping gossip,
  which ends the store's cleanup worker and its stream subscriptions.
- Close and join WebSocket connections on shutdown (#142). `http.Server`
  does not track hijacked sockets, and `tree.Manager.Stop` used to send
  children a goodbye and forget them, so a child saw its socket drop without
  a close frame when the process exited, and `Stop` waited only for the
  reattach loop. The tree manager now owns every accepted `/v1/ws`
  connection, runs the 30s no-hello watchdog itself, and on `Stop` sends
  children goodbye, then a `1001` close frame, closes silent connections and
  the parent, and returns only after every connection's read loop,
  heartbeat and send queue goroutine has exited. Goodbyes and closes go out
  in parallel, so a stalled child costs one write timeout, not one each.
  `Stop` is safe to call more than once.
- Run the WebSocket heartbeat on accepted children and bound a silent
  peer's lifetime (#140, #144). Only the transient pinged its parent; a
  substrate never pinged a child, so a half-open or silent child stayed in
  the children map, with its socket, its goroutines and (since #219) a place
  in the HTTP connection cap, until the OS gave up on the TCP flow. The tree
  manager now starts the ping/pong heartbeat on both ends when the handshake
  completes: in `HandleHello` for an accepted child and in `Attach` for a
  parent (it used to start only on the reattach path). A peer that leaves
  three pings in a row unanswered is dropped on the next tick:
  `ws.SilentPeerTimeout`, 4 x 30 s = 120 s after the last ping it answered,
  not the ~90 s older comments claimed. Only a pong counts as liveness. Ping
  writes are bounded by the 10 s write timeout, and the heartbeat goroutine
  ends with its connection and is joined by `Connection.Wait`. A redirected
  hello and a connection that never says hello get no heartbeat; their own
  timers already bound them. `tree.Options.HeartbeatInterval` and
  `Connection.StartHeartbeatEvery` let tests shorten the interval; there is
  no new setting, message type or wire field.
  The no-hello watchdog leak in #144 was already fixed by #142: the
  connection supervisor exits as soon as its connection closes. New tests
  pin it for a malformed hello, an immediate close, a redirected hello, the
  no-hello timeout, and shutdown with each of those pending.
- Close the remaining WebSocket and tree audit findings (#178). No new
  setting, message type or wire field.
  - Hello validation. A hello with an empty node ID was registered as
    `children[""]`; it is now closed with `1003`, like a hello that does not
    decode. A hello under a node ID that another connection already holds
    replaced the map entry and left the older socket open, unmapped and
    unowned until its peer went away. The newcomer still becomes the child (a
    transient redialing after a half-open failure is the usual cause, and a
    node ID is a label, not a credential), and the older connection is now
    closed with `1000` "replaced" and joined, also by `Stop`. A replacement
    is allowed at capacity because the child count does not change. A second
    hello on a connection that is already a child is ignored by
    `HandleHello` itself: it used to register the one connection under a
    second node ID, send another welcome and stack another close handler
    when the caller did not guard against it (`/v1/ws` already did). A hello
    that arrives on a connection that is already closed registers nothing.
  - `attach` on the transient side used a temporary goodbye/close handler
    pair for the handshake and installed a long-lived pair after removing
    it. A close that landed between the two ran no handler, so the dead
    connection became the parent and stayed it, with no reattach; a goodbye
    there lost its alternatives. One pair now serves the whole connection
    and switches behaviour in the same critical section that sets the
    parent. A connection that closed after its welcome is never made the
    parent, and the alternatives of a goodbye that follows the welcome are
    kept for the reattach loop.
  - Envelope and payload types. A gossip message of a type with no
    WebSocket envelope type was sent labelled `put`. `SendGossip` now
    returns `ws.ErrUnknownMessageType` and sends nothing, and the queued
    path drops such a message with a warning instead of disconnecting the
    child. On receive, a frame whose envelope type is unknown, or whose
    envelope and payload types disagree, or whose payload type is unknown,
    is dropped before any handler sees it; the connection stays open, as
    for other malformed frames.
  - `SendGossip` and `SendAttachment` on a closed connection returned nil.
    They return `ws.ErrConnectionClosed`. Callers already logged send errors
    and carried on; fan-out to children queues and never fails a client's
    write. `QueueGossip` reporting true means queued, not delivered, and
    nothing counts a queued message as delivered.
  - Close handlers on the side that called `Close` were told `1006` and an
    empty reason whatever it closed with. They now get the code and reason
    passed to `Close` (`Terminate` still reports `1006`). No handler in the
    tree manager acts on the code. Two test comments that said a socket
    ending without a close frame reports code 0 are corrected: gorilla
    reports `1006`.
  - `/v1/ws` built a new `websocket.Upgrader` for every upgrade request.
    Handlers without an origin check now share one, with the same settings.
- Test transient participation across several substrates (#147). The suite
  had one substrate at a time and bare sockets as children. New tests run
  real cluster nodes and tree managers, meshed over HTTP gossip in one
  process, with a transient that has no HTTP listener, so a value in its
  store came down its attachment:
  - A write accepted by a substrate the transient is not attached to reaches
    it through its parent, as does a write on the parent and a write by a
    transient on another substrate. Values are arbitrary bytes and arrive
    byte for byte.
  - The parent connection is reset at the TCP level, or goes silent without
    closing, through a proxy the test controls. The transient notices (at
    once for a reset, by the heartbeat for silence), attaches to another
    substrate and receives later writes. A write made while it was detached
    is not delivered afterwards, although the new parent holds it.
  - With a first seed that refuses connections and a second that takes no
    children (not a substrate, or at `NODE_MAX_CHILDREN`), the transient
    attaches to the third after one dial of each.
  - A substrate at `NODE_MAX_CHILDREN=1` answers a second hello with a
    goodbye naming the other substrate and closes with 1000; the attached
    child is undisturbed.
  - A substrate stopped with children attached says goodbye, and transients
    that knew no other substrate attach to the one the goodbye names. Checked
    in process, with the goroutine leak check, and with node processes under
    SIGTERM.
  - An MCP node started with `NODE_PEERS` attaches to a substrate, falls back
    past a dead seed and a seed that takes no children, or stays on HTTP
    gossip when no seed takes children, and each time returns a value
    written on a peer through `retrieve` over stdio.
  - A write keeps its identity from the node that accepted it to a transient
    under another substrate: the HTTP gossip send and each substrate's
    fan-out carry the message ID the writer assigned, `from` names the
    writer at every hop and never the last hop, and the hop count a child
    receives is the one its parent received, since a fan-out is not a
    forward.
  - A transient that gets a second copy of a message, by HTTP gossip or from
    a new parent that had not seen it, does not store it again or restart its
    local lifetime. The same key and value under a new message ID is stored
    again.
  - With two substrates of one enclave and one of another in each other's
    peer tables, and a transient under each, a write reaches the substrates
    and transients of its own enclave and nothing in the other, in both
    directions. A transient whose hello names another enclave than its
    substrate's is accepted and welcomed, stays attached, and receives no
    write of either enclave.
  - A client write on a transient reaches all three substrates of its
    enclave, a peer that is not a substrate, the transients under each
    substrate and the other child of its own parent, and is not sent back
    down to the transient that wrote it.

  Tests only. They found one gap, since fixed (CLO-886, below): a transient
  turned away at a full substrate did not dial the alternatives in that
  goodbye, and reached another substrate only through its own seeds or an
  earlier welcome.
- Follow the alternatives of a substrate that turns a transient away
  (CLO-886). A substrate at `NODE_MAX_CHILDREN` answers a hello with a
  goodbye that names other substrates, and no welcome. The transient failed
  that handshake and dropped the names, so one whose only seed was full
  redialed that seed every backoff for as long as it stayed full. It now
  keeps them with its cached candidates, the same place it keeps the
  alternatives of a goodbye that follows a welcome, newest first, and dials
  them in its next attach cycle, before its seeds. Being turned away still
  counts as a failed attempt, so the transient waits out the usual backoff
  first, and two full substrates that name each other get one dial each per
  cycle plus the seed, with the backoff doubling to its cap in between. A
  transient now takes at most 16 alternatives from any one goodbye
  (`tree.MaxGoodbyeAlternatives`; a substrate sends at most 5) and ignores
  entries with no address or a port outside 1 to 65535, on all three paths a
  goodbye can arrive by; the candidates kept from substrates that turned it
  away are capped at the same 16. A goodbye with no welcome and nothing
  usable to follow fails the handshake as before. No wire change.

### Storage

- Count key bytes and per-entry overhead against storage capacity (#217).
  `NODE_MAX_STORAGE_MB` used to count value bytes only, so empty values and
  long keys grew a node's memory without ever counting: 200,000 empty-value
  entries fitted under a 1 MiB cap. Each entry now counts its key bytes, its
  value bytes, and a fixed 256 bytes (`storage.EntryOverheadBytes`) for the
  entry, key-index, map and expiry-heap structures; a test measures 200–241
  bytes per entry on 64-bit Linux. An overwrite credits back the old entry's
  whole count, and expiry, sweeping and reclaim on a full store credit it
  back too (#162). No new setting.
  **Compatibility:** an existing cap now admits fewer entries, and a node
  that was below its cap can start answering `507` after upgrading. A store
  of `N` MiB holds at most `N` × 4096 entries. For 100 KiB values the change
  is about 1%; for small values it is large (a 64 MiB root holds at most
  262,144 entries, where before the number of empty-value entries was
  unbounded). Raise `NODE_MAX_STORAGE_MB` if the old entry count is wanted,
  and keep the container memory limit above it.
- Wake the sweeper when a full-store write cannot reclaim enough (#290). A
  write to a full store reclaims at most 256 expired entries itself, so a
  large write against a store full of small expired entries was refused with
  `507` until the sweeper's next 30-second tick. The refused write now asks
  the sweeper to run at once when expired entries remain; it still returns
  `507` and does not wait. The retry succeeds once the sweeper has caught up.
  Any number of refused writes leave at most one sweep pending, the sweep
  works in the same 256-entry batches as before, and a full store of live
  entries never wakes the sweeper. No new setting.
- Refuse writes to a closed store (#177). `MemoryStore.Put` after `Close`
  stored the entry as usual, although the sweeper that would remove it at
  expiry had stopped and stream subscribers were gone. It now returns
  `ErrStoreClosed` and changes nothing; reads still answer from what the
  store held. `ClusterNode.Stop` closes the store, so a client or peer write
  that reaches a node after `Stop` gets that error (HTTP `503`, see the
  entry above) and is not stored. In a normal shutdown the HTTP server has stopped taking requests
  before `Stop` runs.
- Answer a write to a closed store `503`, not `500` (#177). A client `PUT`
  that outlives the shutdown drain, or a peer PUT that arrives after
  `ClusterNode.Stop` has closed the store, got `500 Write failed` or
  `500 Gossip error`, which reads as a fault in the node. `/v1/data/{key}`
  and `/v1/gossip/message` now answer `503` with `Retry-After: 5`, the answer
  `/v1/stream` already gave for a closed store, and the text
  `Node is shutting down; the write was not stored`. As before, nothing is
  stored or acknowledged. The MCP `store` tool already returned a tool error
  naming the closed store; a test now pins it. See
  [store](docs/api.md#store).
- Refuse a TTL that is not positive in the store itself (#177).
  `MemoryStore.Put` took any TTL. With zero or a negative one it kept an
  entry that was expired on arrival: no read returned it, it counted against
  capacity until the next sweep, stream subscribers were sent a `put` for it,
  and an overwrite made a live key unreadable. `Put` now returns
  `storage.ErrInvalidTTL` and changes nothing. No request can reach this:
  client and peer writes are clamped to the node's TTL bounds, at least 300
  seconds, before the store sees them. It is a floor for code that calls the
  store directly, not a new limit.
- Add tests that fail when a request stalls behind the store lock (#280).
  Two earlier versions of the bounded storage paths held the lock for a whole
  pass and still passed every test. The new tests count work per lock hold
  instead of measuring time, with an injected clock for expiry: a sweep of
  entries that expire together takes one lock hold per 256 entries and a
  waiting `Get` runs between holds; a write to a store full of expired entries
  removes only what it needs, at most 256; and `GET /v1/keys` without a limit
  lets writes complete between its 1000-key pages. A benchmark measures a
  write while the whole keyspace is being listed. No behavior change.
- Bound the work one key-listing read does under the store lock (CLO-871).
  A page read held the read lock until it had collected its limit of live
  keys, and expired keys that were not swept yet were skipped without
  counting, so one read could walk any number of them while writes waited: a
  page of one key behind 100,000 expired keys held the lock for about 19 ms,
  behind 1,000,000 for about 180 ms. `ScanPage` now visits at most 2,000 index
  keys (`storage.MaxScanPageVisits`, two pages), expired or live, per hold of
  the lock, then frees it and continues after the last key it visited. The
  whole read takes as long as before; the longest wait for a write no longer
  grows with the backlog (a typical hold measured about 0.3 ms at 1,000,000
  expired keys). `GET /v1/keys` and MCP `list_keys` return the same keys in
  the same shape. A single page is now not one moment of the store, as a
  listing over several pages never was: a key written or expired during the
  read may or may not appear, keys stay sorted with no duplicates, and a key
  live for the whole read is listed. New tests count index keys visited per
  lock hold with an injected clock, and change the store between holds. No
  new setting.
- Bound the work one new stream subscriber does under the store lock
  (CLO-873). `Subscribe` builds its snapshot under the write lock, walking
  entries from the newest write, and expired entries that were not swept yet
  were skipped without counting, so one new `/v1/stream` connection could
  hold up every write for a whole backlog of them: about 3 ms behind 100,000
  expired entries and 13 ms behind 1,000,000. The walk now visits at most
  8,192 entries (`storage.StreamSnapshotVisits`, twice the snapshot's entry
  limit), expired, oversized or live, and that hold measured about 0.04 ms
  at any backlog. The snapshot and the subscription are still taken in one
  hold, so events follow the snapshot with none lost and none repeated. The
  cost is in the snapshot: behind more than 8,192 expired, unswept entries it
  can be short or empty until the sweeper catches up, and `omitted`, which
  already counted unvisited entries when a snapshot was full, then counts
  expired entries the walk did not reach as well as live ones. It is an upper
  bound on the live entries left out, and `docs/api.md` now says so. The
  event format is unchanged. New tests fix what the walk meets with an
  injected clock and check the exact entries returned and omitted at the edge
  of the bound, and that every later event arrives once.
- Remove `MemoryStore.Range` and its tests. Nothing called it; it walked the
  whole key index under one hold of the read lock.

### Replication

- Apply one key rule on every write path (#171). A key is a non-empty string
  of valid UTF-8, within the key length limit, that is not `.` or `..` and
  contains no `/`. HTTP PUT, MCP `store`, peer gossip and WebSocket
  attachments now refuse any other key with the same text
  (`invalid key: ...`), from one function (`cluster.CheckKey`). Before, only
  the length was checked: MCP `store`, gossip and the WebSocket pipe accepted
  keys with a `/`, which `/v1/data/<key>` cannot serve; HTTP PUT accepted
  invalid UTF-8, which the JSON gossip wire replaced with U+FFFD so replicas
  held the value under a different key than the node written to; and `.` and
  `..` were storable by MCP or as `%2E` but redirected away from the data
  route when a client sent them the standard way. This is a reachability
  rule, not a naming policy: every other key, including spaces, `%`, `+`,
  `?`, `#`, non-ASCII text and control characters, is stored exactly as
  given and tested to read back byte for byte over HTTP GET, `/v1/keys`, MCP
  `list_keys` and `/v1/stream` from each of the four write paths. Keys are
  never normalized. Arbitrary-byte keys remain out of scope.
  Changed answers: an HTTP PUT for such a key is `400` (a key over the length
  limit is still `413`); the texts for an empty key and a `/` are now
  `invalid key: a key must not be empty` and
  `invalid key: a key must not contain "/"`; MCP `store` returns a tool
  error; a gossip PUT is answered `400 malformed gossip message: invalid
  key: ...` and, like other malformed messages, is not stored, acknowledged,
  forwarded or sent to attached children (an empty key used to read `a PUT
  must have a key`). MCP `retrieve` and `exists` are unchanged and report
  such a key missing.
  Mixed versions: a node from before this change can still accept a key with
  a `/` by MCP and gossip it. A current node refuses that PUT (`400` over
  HTTP gossip, dropped on a WebSocket attachment), does not acknowledge it,
  so it does not count toward the writer's quorum, and does not relay it.
  Entries already stored under such keys are not migrated or removed: they
  stay readable by the paths that could already read them and expire on
  their TTL.
- Bound the peer table and refuse malformed peer records alike on every path
  (#211). The table had no limit: every well-formed record in a bootstrap
  request, a `SYNC` or a seed's bootstrap answer was stored, and each one
  costs a `PING` per 30-second round and, once a message is queued for it, a
  send queue with 4 workers. Measured with fabricated records at addresses
  that refuse connections: 10,000 records are 1.6 MB of table, 228 MB and
  40,000 goroutines once each has a send queue, and 10,000 dials per round;
  100,000 are 15.5 MB, 2.1 GB and 400,000 goroutines, and 100,000 dials
  taking 7 to 11 seconds per round. At addresses that accept a connection and
  never answer, a round takes 5 seconds per 16 records: 20 seconds for 64
  (measured), 52 minutes for 10,000, so records were added faster than three
  failed rounds could remove them.
  - A node now keeps at most 1,024 peer records, of which at most 64 may be
    records that have not yet answered a health check. Both are fixed
    numbers with no setting. A new record that finds no room is not stored,
    is counted in the new `gossip_peer_referrals_refused_total`, and is
    logged at debug level only. Its sender gets the ordinary answer: `200`
    for a `SYNC`, the peer list for a bootstrap request.
  - Nothing is removed to make room, so a peer that has answered a health
    check keeps its entry whatever arrives. Its first matched `PONG`
    releases a record's unverified slot.
  - A signed root at its signed origin and enclave, and a seed the node
    bootstrapped from, are stored whatever the table holds.
  - Joining stays permissionless: any well-formed record is stored while
    there is room, and nothing is approved. While every unverified slot of a
    node is taken, a node announcing itself to it is not stored by it until
    slots free (within four rounds); it still receives the peer list. A
    node starting in a mesh of more than 64 peers learns the rest over later
    repair answers.
  - A bootstrap request starts announcements to the other peers only when it
    stores a new record. Each request used to start one send per peer, also
    for a record the table already held.
  - A peer record is refused with one error on every path into the table
    when it has no ID, names this node's own ID or advertised origin, has an
    ID or enclave over 128 bytes, an address over 253 or an `http_origin`
    over 300, holds a control character, has a port out of range (`http_port`
    0 where it is the route), gives no usable HTTP(S) origin, or carries an
    `inbound` other than `true`, `false` or empty. `/v1/gossip/message`
    answers `400` for such a `SYNC` or `SYNC_REQUEST`, and `/v1/bootstrap`
    now answers `400` with the same message where it answered `200` with
    `"success": false`; a WebSocket frame is dropped. A seed's answer that
    lists such a record has that record skipped. Before, an `http_origin`
    made the address and ports unchecked, no field but the 8 KiB envelope
    limited an ID or enclave, and a record at the node's own address was
    stored and pinged.
  - Compatibility: a `SYNC` naming the receiving node's own ID was ignored
    with `200` and is now answered `400`; current nodes do not send one. Two
    nodes that both advertise the same origin, such as the `localhost`
    default, now refuse each other's records at once where they stored and
    then evicted them. The per-sender limit on peer requests (CLO-833) and
    the body and envelope limits (#177) are unchanged. See
    [peer table bounds](docs/architecture.md#peer-table-bounds).
- Add tests that fail when the opacity or local-lifetime contract is broken
  (#183). No node behaviour changes; the tests found no violation.
  - A canary test writes values that each carry a random marker through
    `/v1/data`, HTTP gossip, a WebSocket attachment and the MCP `store`
    tool, and drives the paths that produce output: accepted, overwritten,
    over the cap, malformed, duplicate, addressed elsewhere, a full store,
    a write without quorum, frames a child sends up the pipe. It captures
    every log line at debug level, the metrics text, `/v1/status`,
    `/v1/topology`, `/v1/keys`, every refusal's response and every MCP
    result, and fails if a marker appears in any of them, raw, as hex or as
    base64. A value may appear only where the API returns one: the `GET`
    body, the stream's `payload` preview and the MCP `retrieve` result,
    each of which the test checks does carry it. Keys and peer addresses in
    logs and responses are not treated as leaks.
  - Values with NUL bytes, invalid UTF-8, every byte value, and JSON, HTML,
    base64 and event-stream lookalikes come back byte for byte, as
    `application/octet-stream`, from the node written to, from a peer
    reached by HTTP gossip and from a node reached only through a WebSocket
    attachment.
  - Local lifetimes: on an injected store clock a value is served until
    exactly one TTL after the store accepted it and not at that instant, an
    overwrite replaces the deadline whether the new one is later or
    earlier, and reads never move it. A replica whose writer's clock is an
    hour slow or fast still holds the value for the whole TTL from its own
    accept. Two nodes that receive the same write and overwrite at
    different moments keep different deadlines. A node that joins after a
    write does not receive it and does receive later writes. The router
    refuses `DELETE` and every TTL-extension-shaped request and leaves the
    value and its lifetime as the one `PUT` left them.
- Do not repeat a refused WebSocket hello in the log (#183). When a hello
  did not decode, the substrate logged the JSON decoder's own message, and
  for a number that does not fit its field that message repeats the number
  as sent, which can be as long as a frame. The `hello decode failed` line
  now names the field and the type it should hold, and nothing the peer
  chose. The connection is closed with `1003` as before. No stored value was
  involved: a hello carries none.
- Do not repeat a refused WebSocket welcome in the log either (CLO-890). A
  transient logged the JSON decoder's own message when the welcome from the
  substrate it dialled did not decode, with the same repeated number. The
  `Welcome payload decode failed` line now names the field and the type it
  should hold. The hello and welcome lines share one function
  (`ws.DescribeDecodeError`). The attach attempt fails as before.
- Log a WebSocket gossip frame that is dropped because its payload does not
  decode (CLO-890). A PUT frame whose `data` was not base64, or any gossip
  frame with a field of the wrong type, was dropped with no log line. The
  node now logs one warning with the frame type, the sender's node ID, the
  field that did not decode and the length of the key. The line holds no
  part of the data, the key or the message ID, and not the decoder's own
  message. The frame is dropped and the connection kept, as before.
- Finish the opacity and local-lifetime tests (#183). No node behaviour
  changes beyond the hello log line above.
  - Duplicate, late and delayed copies, under the policy of #152. A second
    copy of a write inside the duplicate window is answered `200` and
    otherwise dropped: not stored, so the local lifetime still runs from the
    first accept, not ACKed, not forwarded and not handed to attached
    children. A copy that arrives after the node has forgotten its ID is
    treated as a first delivery: stored again for the whole TTL, ACKed,
    handed to children and forwarded with the hop count it arrived with plus
    one, and a forgotten copy at the hop limit is stored and ACKed and goes
    no further. The window is 180 seconds to the nanosecond on an injected
    clock. An original that arrives after the write that replaced it is
    stored like any write, so the node holds the one delivered last,
    whatever the messages' timestamps say, and two nodes that receive the
    two in opposite orders hold different values. The same holds down a
    WebSocket attachment, and the duplicate is not sent down the pipe.
  - Expiry in the canary. On an injected store clock, values that expire and
    are removed by the sweep or by a write to a full store appear in no log
    line, and their `expire` events carry the key and revision only.
  - The canary now runs a second time with a cluster secret set, where it
    also sends unsigned and wrongly signed peer requests and WebSocket
    frames.
  - Values of one length and very different content (text, JSON, HTML, NUL
    bytes, lookalikes of a gossip PUT, an ACK, a key and a TTL header) get
    the same answer, store write, lifetime, fan-out, wire TTL and hop count,
    ACK and hand-off to children, as a client write and as a relayed copy,
    and expire at the same instant.
- Refuse peer messages with out-of-bounds identifiers or peer records, and
  PUTs without a message ID or key (#177). Key, value and TTL were already
  limited on peer writes; the rest of a message was limited only by the
  transport, 10 MiB on either path. The dedup cache keeps up to 100,000
  message IDs and the peer table keeps every advertised record, so both
  could be made to hold far more than they were sized for. A node now
  refuses, on HTTP gossip and on WebSocket frames in both directions:
  - a `message_id` or `in_reply_to` longer than the key limit plus 64 bytes
    (1088 by default). IDs from nodes older than #166, built from the key
    and a clock, still fit;
  - a PUT with no `message_id`. PUTs are deduplicated by ID, so the first
    one without an ID was stored and the rest were dropped as its copies;
  - a PUT with no `key`. It was stored and listed under an empty key that
    the client API can neither write nor read;
  - node IDs and an advertised peer record (`from`, `to`, and the strings in
    `node_info`) that together exceed 8 KiB.

  `/v1/gossip/message` answers `400`; a WebSocket frame is dropped and the
  connection stays open. A refused message is not stored, acknowledged,
  forwarded, sent to attached children or recorded as seen. This checks
  shape and size only: any sender may still send, and an empty or unknown
  `from` is handled as before. A message of an unknown type is still
  answered `200` and ignored. No new setting or wire field. See
  [node endpoints](docs/api.md#node-endpoints).
- Read a peer's response before closing it, within bounds (#177).
  - A gossip send closed the peer's response body unread. Go's HTTP client
    keeps an HTTP/1.1 connection for reuse only when the body was read to
    its end; for a body closed unread it reads the rest itself for at most
    50 ms. So a send whose response body arrived a little after its headers
    cost the connection, and the next message to that peer dialled (and over
    TLS, handshook) again. Sends and bootstrap requests now read up to
    4 KiB of the response before closing it, so reuse no longer depends on
    that timing. A longer body is closed unread as before.
  - A joining node decoded a seed's bootstrap response however long it was.
    It now reads at most 10 MiB, the node's request-body ceiling, and treats
    a longer response as a failed seed without using any of it.
- Resend a gossip message that was written to a dead pooled connection
  (CLO-864). A node keeps HTTP connections to its peers open between sends.
  When a peer, or the proxy in front of it, closed an idle connection and the
  next send was written to it before the close was seen, the send failed with
  `EOF` or `server closed idle connection` and the message was dropped: a
  `PING` lost this way counted toward eviction, and a replication `PUT` left
  that peer without the write. Gossip POSTs are now marked replayable for Go's
  HTTP client, which resends such a request on a new connection. Nothing is
  added on the wire. A send on a new connection, a refused connection and a
  timeout are not resent, so a peer that is down still costs one failed send.
  This covers HTTP/1.1 connections; the next entry covers HTTP/2.
- Close an HTTP/2 gossip connection that has stopped answering (CLO-869). A
  node speaks HTTP/2 to a peer behind a TLS proxy or CDN, and the resend
  above does not apply there. When such a connection went dead without being
  closed (the path dropped packets, or a middlebox lost its state), it stayed
  in use: every send to that peer waited out the 5-second timeout and failed,
  and a new connection was tried only after as many failed sends as the peer
  allows concurrent streams (250, measured against a Go server). The default
  gossip client now runs Go's HTTP/2 health check: a connection that has
  delivered nothing for 10 seconds is pinged, and closed if the ping is not
  answered within 5 seconds. A dead connection is therefore closed at most 15
  seconds after its last frame, inside one 30-second gossip ping interval: a
  connection that dies while idle is replaced before the next ping round, and
  no send fails. The 15 seconds are longer than the send timeout, so a send
  in flight when the connection dies, or written to it before it is closed,
  still times out, and so can the sends after it in that window; the first
  send after the close dials. An idle HTTP/2 connection to a peer now carries
  one HTTP/2 PING frame every 10 seconds, a rate kept low because it crosses
  proxies and CDNs.
  Two cases were measured and left alone: a close announced with GOAWAY, as
  servers send for an idle connection, is already resent by Go on a new
  connection; a close without GOAWAY that arrives just as a send is written
  still costs that one send. HTTP/1.1 connections and the bootstrap client
  are unchanged.
- Cap inbound WebSocket messages at 10 MiB on every connection, substrate
  and transient side (#154). Nothing bounded them before, so one peer could
  send a single huge frame and the node buffered all of it before any
  handler ran. The cap is checked against each frame header, counted across
  fragments, so an oversize message is refused before its payload is read;
  the sender is disconnected with close code 1009. It is the same value as
  the HTTP request body cap, and both now come from one constant.
- Re-learn a live peer after a wrongful eviction in meshes larger than the
  replication factor (#165). A node asked for peer lists only while it had
  fewer than replication factor − 1 peers. In a larger mesh, a link that
  failed in one direction for three health-check rounds made both ends evict
  each other (one end's `PONG`s travel the failed direction), each kept
  enough other peers, and neither learned the other again until one of them
  restarted: writes between the two stopped for good.
  - Every 10 topology ticks (5 minutes, from a random first tick) a node
    with enough peers now sends one `SYNC_REQUEST` to one randomly chosen
    peer. A `PING` from a sender the node does not list makes it send that
    request on its next tick, so a pair that lost each other is restored
    within a round of the first one re-learning the other. The `PING` adds
    no peer.
  - An answer to a `SYNC_REQUEST` no longer names a peer whose last health
    check failed. A dead peer is therefore not passed back to a node that
    has just evicted it.
  - Cost in a healthy mesh of 12: 264 `PING`s and `PONG`s per tick as
    before, plus 12 requests and 132 announcements per 10 ticks (14.4 per
    tick, about 5%).
  - No new message type, wire field or setting. A re-learned peer gets
    writes made from then on; nothing it missed is sent again. A peer that
    others reach and this node cannot is re-learned once per interval and
    evicted again three rounds later while the fault lasts. See
    [re-learning an evicted peer](docs/architecture.md#re-learning-an-evicted-peer).
- Stop counting a rate-limited `PING` as a failed health check (CLO-874). A
  node answers `/v1/gossip/message` with `429` when one sender is over the
  per-sender peer limit, and the sender counted a `PING` refused that way as
  a failure, like a `PING` that could not be sent. Three such rounds evicted
  a peer that had just answered, and after one the peer was already left out
  of `SYNC_REQUEST` answers. A `429` on a `PING` now skips the round for that
  peer: no failure is counted, and the failure count is not cleared either,
  because a `429` does not show which ID answers at the address; only a
  matched `PONG` clears it (#213). A failure counted earlier stays, and a
  `PING` delivered in the previous round and never answered is still counted.
  Any other refusal, a timeout or a refused connection is a failure as
  before. Sends of `PUT`, `ACK`, `PONG` and `SYNC` are unchanged: a refused
  one is logged and lost, not retried. No new message type, wire field or
  setting. See [peer health](docs/architecture.md#peer-health).
- Stop answering peers inline on the gossip handler (CLO-718). A `PING`'s
  `PONG` and the `SYNC` announcements that answer a `SYNC_REQUEST` are now
  queued on the bounded send dispatcher, like PUTs and ACKs. Before, a
  `SYNC_REQUEST` made the handler POST one announcement per known peer to the
  requester in turn, each waiting up to the 5s send timeout, and
  `/v1/gossip/message` is exempt from the rate limiter. Health-check rounds
  now ping up to 16 peers at once, so six or more unanswering peers no longer
  push a round past the 30s tick, and `Protocol.Stop` ends a round in
  progress without counting the cancelled pings as failures.
- Fan a substrate's own client writes out to its attached WebSocket children.
  Previously, `ClusterNode.Put` offered direct client writes (HTTP `PUT` and
  MCP `store`) to HTTP enclave peers only, while only gossip-relayed writes
  reached attached children. `Put` now calls the child broadcaster after
  `BroadcastToEnclave` marks the message ID seen, across every quorum outcome
  including quorum-of-one; a child that also receives the write over HTTP
  gossip deduplicates it by message ID.
- Stop a stalled WebSocket child from delaying writes. A substrate wrote to
  each child inline, under a 10-second write deadline, inside the gossip
  handler and now the client `PUT` path, so a child that stopped reading (a
  suspended laptop, a half-open connection) held up every write and its
  sibling children once its socket buffers filled. Each child connection now
  has a bounded send queue (64 messages) drained by its own writer goroutine;
  fan-out only queues. A child whose queue overflows or whose write fails is
  disconnected and reattaches, the same policy as a `/v1/stream` subscriber
  that falls behind.
- Fix a data race in `Protocol.addPeer` when populating an unknown `inbound`
  claim. `addPeer` mutated `existing.Inbound` on the shared `*Node` pointer
  returned by `GetPeers`; it now replaces the map entry with a copy, matching
  `SetRootBindings`.
- Remove the unused WebSocket relay path and reverse ACK routing (#153). A
  substrate recorded a route for each `PUT` a child sent up its attachment
  and wrote the matching ACKs back down it, but no node ever sent a write up
  an attachment, so the path never ran and a transient never got a
  substrate-confirmed 201 through it. The route table, the hook the cluster
  node called to use it and the ACK fallback are gone. A substrate now
  accepts only topology frames (`PING`, `PONG`, `SYNC`, `SYNC_REQUEST`) from
  a child and drops `PUT` and `ACK` frames from every child, which extends
  the cross-enclave rule from #173 to children in its own enclave. An ACK
  whose `to` names another node is rejected like any other misaddressed
  message. Writes still fan out down to children, and ACKs travel over HTTP
  gossip only, as they did in practice. No wire format change: the `ack`
  attachment type stays defined, and no released node sends the frames that
  are now dropped. The relay stays tracked in #153.
- Spread out reattachment and skip candidates that accept no children
  (#175). When a substrate left, every child dialed the same alternatives at
  once, and the alternatives were the first five peers as they came, so peers
  that cannot accept children (their `/v1/ws` returns 404) could fill every
  slot. Nodes now advertise an optional `inbound` field (`"true"`/`"false"`)
  in bootstrap and gossip node information. Alternatives, both those a
  substrate hands out and those a transient caches from its welcome, drop
  peers that say `"false"` and list same-enclave peers first, then peers that
  say `"true"` before peers that say nothing. A transient waits a random
  delay of up to 2 seconds before its first attach attempt. Older builds omit
  the field and are treated as unknown; no coordinated upgrade is needed.
- Stop echoing a child's WebSocket PUT back to that child (#175). A
  substrate fanned every stored PUT out to all children in its enclave,
  including the child that sent it, which would re-store the value with a
  fresh local lifetime. It now skips the child named in the PUT's `from`,
  the same rule gossip forwarding already applies to peers.
- Keep retrying a transient's first WebSocket attach (#175). A transient
  tried each seed once at boot; if none accepted, it logged "degraded — HTTP
  gossip only" and stayed unattached until restart, because the reattach loop
  only starts after a parent connection closes. The first attach now runs
  through that loop: cached topology, then the seed list, with backoff from
  5 seconds doubling to 60, until a substrate accepts or the node stops. Each
  wait between full cycles is jittered to between half and all of the
  backoff, so transients that failed together do not retry in lockstep.
- Stop losing a WebSocket hello that arrives right after the upgrade
  (#175). The substrate started reading frames before it registered its
  hello handler, so a hello the transient sent immediately could reach no
  handler: the transient waited out its 10-second attach timeout and the
  substrate held the socket until its 30-second no-hello watchdog. The
  substrate now registers its handlers before it reads the first frame.
- Keep a cross-enclave WebSocket child out of the substrate's replication
  (#173). A substrate accepted children of any enclave and filtered only the
  writes it sent down to them. A `PUT` from a child in another enclave, sent
  directly or inside a `topology_sync` envelope, was stored, relayed into the
  substrate's enclave and acknowledged, and the child's `ACK` frames could be
  relayed to another child's write. The substrate now drops `PUT` and `ACK`
  frames from a child whose hello names another enclave; topology frames
  (`PING`, `PONG`, `SYNC`, `SYNC_REQUEST`) are still accepted. WebSocket
  attachment stays disabled on the public network.
- Match health checks to the node that answers (#213). A node rejects a
  message whose `to` names another ID, and a `PONG` now carries `in_reply_to`
  with the `PING` it answers. A peer passes a health check only with a
  matching `PONG` before the next round; an unanswered `PING` is a failure,
  like one that could not be sent. A matched `PONG` retires any other ID
  recorded at the same address, counted in `gossip_peer_retirements_total`.
  A process that restarted under a new ID no longer leaves a permanent ghost
  record, and a node advertising the wrong address is evicted instead of
  looking healthy. An ACK addressed to another node is never counted. The node
  warns at startup when `NODE_ID`, or both `NODE_ADDRESS` and
  `NODE_HTTP_ORIGIN`, are unset. Upgrade nodes together: older peers do not
  echo `in_reply_to` and are evicted after three rounds.
- Report a write that is stored but unconfirmed as pending, not failed
  (#170). The PUT handler and the MCP `store` tool wrapped the write in a
  fixed 10-second deadline, and every route but the stream ran under a
  30-second response timeout. When either ended the quorum wait before
  `NODE_WRITE_TIMEOUT` did, the client got `500`, `503` or an MCP error for a
  value the node had already stored and offered to its enclave. The node now
  answers `202` (MCP `quorum_status: "pending"`) whenever the wait ends after
  the local store, whether the write timeout expired, a deadline fired or the
  client left. A request that ended before the store, or a store error such as
  a full store, is still an error, and nothing is stored. PUTs no longer run
  under the 30-second response timeout; a 30-second deadline on reading the
  request body replaces it, and `NODE_WRITE_TIMEOUT` bounds the rest. Nothing
  retries a PUT.
- Bound re-propagation of gossip copies that arrive late (#152). A copy
  that waited in a sender's queue past the receiver's 60-second duplicate
  window was stored again, with a fresh local lifetime, and forwarded again,
  starting a second wave. Senders now drop a gossip send that has waited 15
  seconds to start (`gossip_send_expired_total`). PUTs carry a `hops` count,
  and nodes stop forwarding at 8 hops; they still store and ACK the copy. The
  duplicate window is 180 seconds, the longest a copy can now stay in the
  mesh. Its memory is still capped at 100,000 IDs; when the cache is full,
  the hop limit keeps any second wave bounded. Overwrites have new message
  IDs and are unaffected. Older nodes ignore `hops`.
  Every HTTP and WebSocket path now uses one conversion between `Message`
  and its wire form, so a new field cannot be dropped on one path.

- Keep the most recent message IDs when the gossip dedup cache is full
  (#168). The old "drop the oldest half" step anchored its midpoint at the
  latest possible expiry, so a burst that filled the 100,000-ID cache within
  a few seconds was deleted all at once, and messages still in flight were
  stored, ACKed and forwarded again. The cache is now an insertion-ordered
  ring: expired IDs leave from the front, and a full cache drops exactly one
  oldest ID per new one, so it always holds the newest 100,000 IDs. Memory
  stays bounded by the cap, and the ring grows only as traffic needs it.
  `gossip_dedup_capacity_evictions_total` counts unexpired IDs dropped for
  room; a rising count means the duplicate window is shorter than 60 seconds
  at the current message rate.
- Count each peer's ACK once per write, and only from replication peers
  (#164). The originator kept a bare counter: a peer re-sending its ACK, or
  any host putting any ID in `From`, counted again, so one real replica could
  reach quorum alone. The target was also recomputed from the live peer table
  on every ACK, so peers joining mid-write moved it. Each pending write now
  fixes its quorum target when `Put` starts and keeps the set of sender IDs
  already counted, starting with the local node. One critical section looks
  up the write, checks the sender, drops a repeat, counts, and completes and
  removes the write at the target; the timeout and cancel paths remove it
  under the same lock, so a late ACK is ignored. A sender counts if it is a
  same-enclave peer in the originator's peer table now or when the write
  started; above the fanout threshold that covers relays that ACK directly.
  An ACK under the originator's own ID never counts. This is bookkeeping from
  the local peer table, not authentication: in an open mesh sender IDs are
  unchecked claims, and a `201` does not prove independent copies. No wire
  change.
- Give every gossip message an opaque random ID (#166). A client PUT's ID was
  the key plus the local nanosecond clock, so two writes to one key in one
  clock tick, on one node or on two, shared an ID: peers dropped the second
  as a duplicate, and an ACK for one write counted toward the other's quorum.
  Coarse clocks made this likely. Other messages (PING, PONG, SYNC,
  SYNC_REQUEST) used the clock plus a counter that restarted at zero on every
  restart. All of them now use `gossip.NewMessageID`: 128 bits from
  `crypto/rand` as 32 lowercase hex characters. Only the originator creates
  an ID; forwards, ACKs and the WebSocket envelope carry it unchanged. No
  wire change: `message_id` keeps its name and type, and
  nodes only compare IDs for equality, so old and new nodes interoperate.
- Fix a data race between concurrent gossip sends (#285). Every gossip send
  and bootstrap request re-checked its HTTP client's TLS settings, reading the
  shared `http.DefaultTransport` while another send's first request was
  initializing it; since the dispatcher (#212) runs sends concurrently, a
  node's first gossip burst raced. The gossip and bootstrap clients are now
  verified once, when they are configured, and reused for every request.
  A client with no transport gets a private clone of the default transport;
  the shared global is never inspected or used by node or `soph` requests
  verified this way. Verification guarantees are unchanged: certificate and
  hostname checks stay on, redirects are not followed, cookies are not kept.
  A client that disables verification is now rejected when it is configured
  (`ConfigureBootstrap` and `HTTPTransport.SetHTTPClient` return an error,
  and `ClusterNode.Start` fails) instead of on each send. The server always
  configures the default client, so its startup is unchanged. Gossip and
  bootstrap now keep their own connection pools. No wire change.
- Forward gossip when the local store is full (#163). A node that received a
  PUT it could not store used to return before forwarding it, after already
  marking it seen, so above the fanout threshold every peer behind it lost
  the write even with room to spare. Now a receiving node forwards the PUT
  to its enclave peers and attached children whatever its store does. It
  ACKs only a value it stored, so a full node never counts toward the
  originator's quorum, and it still answers its sender with the store error.
  Redelivered copies are still dropped as duplicates, and writes over the
  key/value limits are still rejected without forwarding. New metric:
  `gossip_relay_store_failed_total`. No wire change.
- Send gossip through a bounded asynchronous dispatcher, so a slow, dead or
  unanswering peer no longer delays a write or delivery to healthy peers
  (#212, #167). A client PUT stores locally, queues the broadcast and answers
  on quorum or the write timeout; it no longer waits for each peer in turn
  (one unanswering peer used to add 5s to every write, two used the whole 10s
  handler budget). An inbound gossip PUT stores the value and returns; its ACK
  and epidemic forwards are queued instead of sent before the response.
  Each peer has a FIFO of 128 messages drained by 4 workers, so up to 4 sends
  to it are in flight and a WAN peer is not held to one message per round
  trip; at most 256 sends are in flight in total, and each send has a 5s
  deadline. Messages to one peer may complete out of order. A full queue drops
  the message and counts it. Delivery is not tied
  to the client request, so a `202` does not cancel sends still queued.
  Removing a peer or stopping the node cancels its sends. New metrics:
  `gossip_send_queue_dropped_total`, `gossip_send_duration_seconds`,
  `gossip_sends_in_flight` and `gossip_sends_queued`. No wire change.
- Replicate writes even when quorum is one (#215). A node with replication
  factor 1 still confirms on its local write, but now also sends the write to
  its enclave peers instead of keeping it local.
- Apply shared, configurable key/value limits to client and peer writes
  (defaults: 1 KiB keys, 100 KiB values), rejecting oversized writes before
  storage, ACKs, or forwarding. Clamp peer TTLs to the node's configured bounds
  and forward the accepted TTL. Give the testnet separate 128 KiB client and
  192 KiB gossip ingress limits so full-size values can replicate (#245).
- Stop under-peered nodes from exchanging peer lists indefinitely (#150).
  `SYNC_REQUEST` explicitly requests topology; `SYNC` remains a one-way peer
  announcement. HTTP and WebSocket paths carry the request type. Upgrade nodes
  together because older builds do not understand the new request type.

### Public discovery

- `soph omega rotate` and `publish` reports list the active generations' key
  file states, the same inventory `status` shows, instead of the retired
  initialization files (#234). When the active generations cannot be
  established, `status`, `rotate` and `publish` drop those stale states and
  report why in `key_files_error` ("Key file inventory incomplete" in text
  output). The commands' outcome, Problem and Action are unchanged.
- `soph omega status --check-keys` fails closed when the bound renewal home is
  missing or incomplete, its publication history cannot be opened, or its
  journal is missing or empty after a key rotation. The action is to restore
  that home at its original path, not to check the passphrase or wait for a
  lock (#235).
- Privileged `soph omega` runs no longer chown files they did not create
  (#236). Only locks created by the run take the home's owner; an existing
  publish or network lock with the wrong owner or mode stops the command and
  asks you to remove it. Leftover pending files are always rewritten, never
  committed in place.

- Embed the intended `sopholeth` authority's public TUF bundle for node and CLI
  discovery at `https://sopholeth.io/omega`. Record the initial fingerprint and
  remaining activation steps. Restored keys and first HTTPS publication are
  verified; production scheduling and live root deployment remain pending.
- Prepare the three-root bring-up runbook and unprivileged container/ingress
  configuration for Kraid, Ridley, and Motherbrain. Record the approved public
  origins and Cloudflare Tunnel setup; intended authority activation remains
  an operator step.
- Connect nodes and `soph join` to omega HTTPS/TUF discovery, durable rollback
  state, and an embedded public bundle checked by the release fingerprint gate.
  Preserve HTTPS origins through bootstrap/gossip and refuse redirects. Expire
  official root roles and recovery seeds independently of refresh failures.
- Pin signed root origins/enclaves across bootstrap and gossip updates, including
  roots not yet contacted. Allow verified manifest updates to move root routes;
  retain pins through discovery expiry. Reject unsigned changes to established
  ordinary peer routes and stop PONG from changing enclaves (#211).
- Refresh saved public CLI profiles without manual rejoining, bind them to
  their original authority, and select a healthy current root before sending
  data commands. Never implicitly retry PUT. `soph serve` follows the same
  profile and renews its viewing connection with fresh snapshots.
  Real-network validation and native Windows discovery remain ahead.

- Give newly created public repositories the operational account's ownership,
  so privileged publication can hand off to an unprivileged renewal service.
  Reject existing repository ownership mismatches with an actionable path.

- Accept formatted operator JSON in the Vercel config and wait briefly for
  production-edge propagation after promotion. The hosted rehearsal exercises
  signed publication, CLI renewal and rotation, and docs deployment isolation.

- Add Vercel publication to `soph omega publish`, renewal, and rotation application.
  Retain public history in a metadata-only project, verify staged bytes/cache rules
  before promotion, reconcile interrupted promotions, and verify canonical HTTPS
  before success. Hourly checks do not redeploy unchanged metadata. Public
  authority creation and the signed hosted rehearsal remain separate launch steps.

- Support HTTPS metadata base paths such as `sopholeth.io/omega/` throughout
  authority initialization, TUF downloads, and publisher verification. Confine
  downloads to the configured directory and retain origin-only node endpoints.
  Add Vercel metadata routes with uncached timestamp/error responses and immutable
  caching only for existing numbered/hash-addressed objects. Hosted publication
  automation remains separate; no live authority or metadata is created.

- Complete encrypted `soph omega` publication, provisioning, and all three
  rotation roles. Production init defaults to schema 2; new passphrases require
  12 characters while existing copies still unlock for recovery. Keep online
  secrets in separate service-owned files and root/membership keys encrypted in
  operator custody. Verify active restored keys after rotation, rehearse backup
  recovery and deliberate reset, and document the separate-account workflow.
  Retire the standalone operator binary; retain legacy DNS signing only as a
  burn-in helper. Hosted metadata and discovery integration remain launch work.


- Add `soph omega init --encrypted --disposable` with a public-only schema-2
  authority and six separate age-encrypted key files. Recover interrupted
  initialization without replacing allocations, inspect public identity without
  passwords, and verify a restored backup with `status --check-keys`. Document
  terminal unlock, missing/damaged key reports, and backup recovery. Encrypted
  publication/rotation and production creation are covered by the lifecycle above.

- Renew omega snapshot/timestamp metadata daily with seven-day validity, retaining
  hourly scheduler checks/retries and root/membership expiry caps. Preserve older
  one-day releases and interrupted signing reservations byte-for-byte; their
  next new release adopts the longer window. Signing keys do not rotate on this
  schedule.

- Add `soph omega rotate --role root` for disposable Linux authorities, with
  old/new 2-of-3 signatures, offline signer generations, reviewed root expiry,
  and explicit `--renew-approval` of the unchanged membership. Recover expired
  roots, one missing rotated signer, and interrupted publication using retained
  history and a signed public handoff. Operator status and later approvals use
  the active root instead of rejecting an expired initial bundle. Production
  custody and independent backup/compromise recovery remain pending.

- Add `soph omega rotate --role targets` for disposable Linux membership-key
  rotation. Keep replacement private keys offline, preserve the approved root
  list and expiry, recover publication from a signed public handoff, and select
  the active membership key for later approvals. Test interrupted/killed
  processes, retired keys, alternating role generations, expiry repair, and
  recovery from a lost rotated key while approval remains valid. Root-quorum
  rotation, root-expiry recovery, and production custody remain pending.

- Add `soph omega rotate` for disposable Linux online-key rotation. Prepare and
  review replacement snapshot/timestamp keys, apply the exact successor-root
  digest, preserve the original trust bundle and approved membership, and verify
  the retained root chain over HTTPS. Recover interrupted application through
  the online renewal command, including higher-version expiry repair. Document
  adoption, retirement, and recovery limits; root/membership-key rotation and
  production custody remain pending.

- Add `soph omega provision-renewal` and scheduled `publish --renew` for disposable
  Linux authorities. Hand off the journal recoverably to a separate home with
  only snapshot/timestamp keys, preserve offline-approved membership, recover
  interrupted renewal without offline custody, and cap freshness at approval
  deadlines. Expose renewal timing and warnings in status; document scheduling,
  monitoring, and recovery with example systemd units. Production custody and
  root/membership-key rotation remain pending.

- Add `soph omega publish` and `status --verify` for disposable Linux authorities.
  Journal exact signed releases separately from authority material, install
  immutable public objects before the timestamp, and verify the served release
  through the durable HTTPS client. Preserve versions and bytes across retries,
  report publication failures and role deadlines, and retain history for recovery.
  The first backend writes a local directory served by separately configured
  HTTPS; production custody/hosting remain pending.
- Add `soph omega init` and local `status` (#208) for disposable Linux authorities.
  Verify and durably commit the complete authority atomically; retries recover
  the same transaction or inspect the existing keys. Report local identity,
  expiration, and actionable failures in text or JSON. Production custody,
  root/membership-key rotation and discovery integration remain pending.
- Add the TUF bootstrap client with validated public bundles/manifests,
  bounded HTTPS, durable rollback state, process locks, and expiring cached
  authority. Move disposable lifecycle tests into the application suite and
  retire the isolated spike. Node/CLI discovery integration remains pending.
  Upgrade builds, Docker builders, and CI to Go 1.27.1.
- Reject unset and all-zero omega trust anchors before DNS lookup or cached
  root authorization (#192). Ordinary builds have public discovery disabled;
  private networks, explicit dashboard seeds, and disposable test keys remain
  supported. Require an independently recorded authority fingerprint before
  publishing version-tagged node images.

### Dashboard

- Publish dashboard snapshots immutably (#157). On an empty poll cycle, the
  orchestrator mutated `prior.Stale = true` in place on the `*Snapshot`
  pointer being concurrently encoded by `/api/snapshot`, and `SaveSnapshot`
  sorted the published snapshot's slices in place. Stale fallback now publishes
  a copy, `cycle` canonicalizes before storing, and `SaveSnapshot` canonicalizes
  a cloned copy.
- Prevent the dashboard topology BFS walk from deadlocking or hanging (#176).
  Workers previously enqueued discovered peers into a 256-slot channel while
  `MaxVisitedNodes` allowed 1024 visits, wedging the cycle until timeout when
  a node advertised >256 peers; cancelling `ctx` mid-enqueue could leave
  `pending` above zero, and an all-invalid seed list hung workers until timeout.
  `Poller.Walk` now sizes the queue to `MaxVisitedNodes`, performs the visit
  check, `pending++`, and non-blocking send atomically under the mutex, guards
  queue closure, and returns immediately when no valid seeds are enqueued.

### Live stream

- Add `/v1/stream`: atomic local snapshots followed by accepted writes and
  advisory expiration events, including replicated writes. Preview payloads
  are bounded to 4 KiB. Subscriber queues, snapshot sizes, connections, and
  network writes have explicit limits; `NODE_STREAM=off` disables the feed.
- Make the stream subscriber limit a setting, raise its default from 8 to 32,
  and cap the streams one client may hold (#218). A node served eight
  `/v1/stream` connections, fixed, so four visitors with two streams each
  filled a public root. `NODE_STREAM_SUBSCRIBERS` now sets the number; it
  must be positive, and `NODE_STREAM=off` remains the way to serve none. The
  store holds the limit and the HTTP handler reads it from there. The default
  is sized from two measured costs. Each event is sent to every subscriber
  under the store's write lock: about 1.4 µs per event at 8 idle subscribers,
  6.5 µs at 32, 11 µs at 64, 75 µs at 256 and 410 µs at 1024, next to about
  15 µs for a 4 KiB write with no subscriber (`BenchmarkStreamFanOut`, on a
  busy 4-core machine). And a stream that has connected and does not read
  holds its encoded snapshot, up to 3.8 MiB, for five seconds: 121 MiB with
  32 slots stalled, 242 MiB with 64, against the roots' 384 MiB `GOMEMLIMIT`
  with a 64 MiB store. An idle stream holds about 46 KiB.
  One client, counted as for rate limits (one IPv4 address or one IPv6 `/64`,
  from forwarding headers only behind a trusted proxy), may hold a quarter of
  the slots and never fewer than 2, so a node reached without a proxy cannot
  have every slot taken from one address. The share is derived, not a
  setting. Both refusals are `503` with `Retry-After: 5`; the body says
  `stream connection limit reached` for a full node and
  `stream connection limit reached for this client` for a client at its
  share. The roots' nginx already allows two streams per visitor, which is
  tighter, so 16 visitors now fill a root instead of 4. The node counts
  streams only for clients that have one open. No change to the event
  format.
- Replace the soph.stream holding page with a live viewer in the existing
  terminal aesthetic: stable slots, overwrite feedback, local TTLs, preview
  filtering, full-value inspection, mobile layout, and fresh-snapshot reconnects.
- Add `soph serve` with named-network selection, explicit node overrides,
  bind/port controls, initial search, and browser opening. It embeds the same
  files as the standalone static site. Public deployment and peer failover
  remain later phases.

### Client

- Accept `soph put key "value"` for direct text input, including empty values,
  while retaining stdin and file input. Show the direct form in CLI help and
  quick-start examples.

- Add the `soph` client CLI (#187): a direct HTTP client in `cmd/soph` with
  `join`, `use`, `networks`, `forget`, `put`, `get`, `exists`, `list`, and
  the read-only diagnostics. Joining validates a node's health and saves it
  as the current network; multiple named networks persist in
  `$XDG_CONFIG_HOME/sopholeth/soph.json` with no fallback between them.
  Public joining resolves signed discovery and reports clearly that it is
  unavailable until the trust anchor exists. Writes report confirmed versus
  pending quorum, with subsequent current-key TTL observations reported
  separately. Stable exit codes distinguish missing keys, unreachable nodes,
  and usage errors.
- Cancel blocked write input on interruption, reject invalid join health
  reports without changing saved profiles, and report output failures while
  preserving known write outcomes. Add command-specific help.
- Add `internal/client`, the reusable node API client the CLI is built on,
  and `internal/client/clienttest`, an in-memory node for tests.
- Make the test node in `internal/client/clienttest` answer uncleaned paths
  as the node does (CLO-890). It routed with an `http.ServeMux`, so a path
  with a doubled slash or a dot segment got the `307` the node stopped
  sending in CLO-887, and a client test could pass on a request the node
  refuses. It now matches the path as sent: under `/v1/data/` the rest of
  the path is the key (`400` for a key with a `/`, `400` for a PUT of `.` or
  `..`, `404` for a read of them), and any other unknown path answers `404`.
  Clean paths answer as before. No node or client behaviour changes.

### Websites

- Move the marketing site to `sites/sopholeth.com` and add starter sites for
  documentation (`sopholeth.io`), development updates (`sopholeth.dev`), and
  `soph.stream`. Each folder has its own static Vercel configuration and 404.
- Link the domain sites and document their independent deployment roots.
  Devlog automation remains future work.

### Build and deployment

- Deploy each Vercel site only when its own folder changes. Limit Go checks
  and node image builds to their source and build inputs, while retaining
  Docker release/manual builds. Cancel superseded PR runs and test the
  deployment filters in a separate fast workflow.
- Pass the version into Docker image builds and report it in `/v1/status`
  (CLO-850). The build context has no `.git`, so an image reported `devel`.
  Published images now get the release tag, or the commit for an `:edge`
  build; `make docker-build` and the root build step in
  `docs/public-network-bringup.md` pass the commit. `GET /v1/status` gains a
  `version` field, so what a node runs can be read without shelling in.

### Documentation and identity

- Record the omega signing audit and first public-network plan: implement
  the unified `soph omega` suite, then rehearse and activate three roots in
  the `default` enclave. Defer MCP and reconcile the viewer/roadmap sequence.
- Adopt **Sopholeth**, pronounced **SOF-oh-leth**, with the identity line
  **Wisdom through intentional forgetting**. Use `soph` for the client CLI;
  the node executable is `server`.
- Replace the README with a private-network quick start and local builds that
  work before artifact and repository renames.
- Consolidate the project overview and whitepaper into an architecture guide.
  Add focused API, configuration, discovery, and rebrand references.
- Correct retention, access-control, quorum, and coordination claims.
  Document known implementation limits as public-launch work.
- Focus the roadmap on public alpha, a demo web application, and probe simulation.
- Retire the obsolete host-specific burn-in runbook and TS deployment
  instructions. Preserve historical releases and experiment observations.

### Code and interfaces

- Rename the Go module to `sopholeth` and service commands to `server`,
  `omega`, and `dashboard`; update imports, containers, CI, and examples.
- Replace branded configuration with `NODE_*` and `DASHBOARD_STATE_DIR`,
  and give MCP tools plain names: `store`, `retrieve`, `exists`, `list_keys`.
- Use `gossip_*`, `http_*`, and `discovery_*` metrics with matching dashboard
  and burn-in consumers. Authenticate HTTP gossip with `X-Gossip-Signature`.
- Move default application state to Sopholeth directories and configure
  discovery names under `sopholeth.io`. No compatibility aliases or automatic
  state migration are provided.
- Rebrand the active site and dashboard, replace obsolete installation
  examples, and make burn-in targets and output directories configurable.
- Add an `attached` boolean to `GET /v1/topology` (#143). It is always
  present and is true only while the node has a WebSocket parent. `parent_id`
  is unchanged and still appears only with a parent, so a transient between
  parents no longer changes the shape of the response.

Published artifacts, repository hosting, DNS, and running infrastructure are
separate launch steps at the time of the rebrand.

### Existing implementation awaiting release

The implementation work recorded before this documentation pass includes:

- Go-native MCP over stdio with an embedded node, replacing the TypeScript
  implementation.
- Restored substrate/transient WebSocket attachments in Go, with write
  fan-out to children, enclave filtering, and reconnection.
- HTTP key listing with pagination, enclave gossip, resource limits, and
  signed public discovery.

At the rebrand, the restored Go tree still needed sustained multi-substrate
validation and the public trust anchor was unset. See the [roadmap](docs/roadmap.md)
for current status.

## Earlier history

The [pre-rebrand changelog in Git history](https://github.com/TickTockBent/Sopholeth/blob/043fe22/docs/archive/repram-changelog.md)
contains the original development record and 2.0.0 release notes. Use current
documentation for setup and behavior.
