# Sopholeth API

This describes the Go implementation. See [configuration](configuration.md)
for node settings and [the CLI guide](cli.md) for `soph` commands.

The HTTP client API has no authentication or key ownership. All reads,
existence checks, and listings inspect the contacted node's local store.
A missing value may exist elsewhere.

## Store

```bash
curl -i -X PUT -H "X-TTL: 300" --data-binary "hello" \
  http://localhost:8080/v1/data/example:message
```

A key is a non-empty string of valid UTF-8, no longer than the node's key
limit, that is not `.` or `..` and contains no `/`. Every write path applies
this one rule and answers with the same text (`invalid key: ...`): HTTP PUT,
MCP `store`, peer gossip and WebSocket attachments. It is a reachability
rule, not a naming policy: a key occupies one URL path segment of
`/v1/data/<key>`, and it travels as a JSON string in gossip messages,
listings and stream events, so a key outside the rule could be stored and
then not read back under the same name. Every other key is stored exactly as
given, never normalized, and reads back byte for byte on every path; that
includes spaces, `%`, `+`, `?`, `#`, non-ASCII text and control characters.
A proxy in front of a node may be stricter than the node.

Use `:` or `-` for namespaces. Percent-encode the key as one path segment in
clients (`url.PathEscape`, `encodeURIComponent`); a `/` in a key is refused
however it is encoded. Any writer can silently replace an existing value.

The default node policy allows values up to **100 KiB (102400 bytes)** and
decoded keys up to **1 KiB (1024 bytes)**, measured in bytes rather than
characters. Empty values remain valid. Operators can change these limits with
`NODE_MAX_VALUE_BYTES` and `NODE_MAX_KEY_BYTES`; they apply to both client and
peer writes. Oversized writes are rejected before storage or replication.

| Response | Meaning |
| --- | --- |
| `201 Created` | Stored locally; the node observed enough distinct peers report a stored copy to meet the quorum it fixed when the write started. |
| `202 Accepted` | Stored locally; quorum was not confirmed before the write timeout, or before the request ended. |
| `400 Bad Request` | The key breaks the key rule above. Nothing is stored. The node does not clean paths and never redirects: everything after `/v1/data/` is the key as sent, so a doubled slash (`/v1/data//lead`) or a dot segment followed by more path (`/v1/data/./x`) is a key with a `/`, and `/v1/data/.` and `/v1/data/..` are the keys `.` and `..`. |
| `413 Request Entity Too Large` | The value, key, or ingress request body exceeds its configured limit. |
| `503 Service Unavailable` | The node is shutting down and its store no longer takes writes. Nothing was stored. Sent with `Retry-After: 5`; a retry is a new write to whichever node answers it. |
| `507 Insufficient Storage` | The local storage capacity limit prevented the write. Capacity counts key bytes, value bytes, and a fixed per-entry overhead; see [configuration](configuration.md). |

Quorum is an acknowledgement threshold, not proof of global agreement. Each
peer is counted once per write, and only peers in the node's own enclave peer
table count. Peer IDs are unauthenticated in an open mesh, so a `201` does
not prove independent copies.
Neither success response guarantees eventual delivery to every peer. A failed
or interrupted request can also have stored data before its response was
lost; retries are new writes and restart TTL.

### TTL

TTL is an integer number of seconds. A nonempty `?ttl=` query parameter takes
precedence over the `X-TTL` header.

- Omitted TTL defaults to `1800` seconds.
- Positive values below the local minimum are raised to that minimum.
- Values above the local maximum are lowered to that maximum.
- The default minimum is `300` seconds and the default maximum is `86400`.
  Operators can set local bounds; the minimum cannot be configured below 300.
- In the current HTTP handler, malformed, zero, or negative input falls back
  to the default before clamping. An invalid nonempty query value does not
  fall through to the header.

Peer PUTs are also clamped to the receiving node's minimum and maximum,
including zero and negative TTLs. Gossip forwarding carries the clamped TTL.

Each replica starts its own TTL when storing the value. Overwrites reset it.
Expired values are excluded on access; a background sweep every 30 seconds
removes expired entries from the store.

## Retrieve or check existence

```bash
curl -i http://localhost:8080/v1/data/example:message
curl -I http://localhost:8080/v1/data/example:message
```

GET returns `200` with the raw byte value or `404` for an absent or expired
key. HEAD returns the corresponding status and headers without the body.

Successful reads include:

| Header | Meaning |
| --- | --- |
| `X-Created-At` | Local storage time in RFC 3339 format. |
| `X-Original-TTL` | Local TTL in seconds. |
| `X-Remaining-TTL` | Remaining local lifetime, truncated to whole seconds. |

## List keys

```bash
curl "http://localhost:8080/v1/keys?prefix=example:&limit=10"
curl "http://localhost:8080/v1/keys?prefix=example:&limit=10&cursor=example:message"
```

Responses contain a `keys` array and, when another page is available, a
`next_cursor`. Keys are sorted lexicographically. Pass the returned cursor
unchanged, URL-encoded, to continue after that key. The maximum page `limit` is
1000; larger limits are clamped to 1000. Without a positive `limit`, the response
is unbounded.

Pagination is not a snapshot: concurrent writes and expiration can change the
set between requests. A single response is not a snapshot either: the node
reads its key index in bounded steps and lets writes in between them, so a
key written or expired while the request runs may or may not be listed. Keys
are still sorted with no duplicates, and a key that stays live for the whole
request is listed. An empty result serializes as `{"keys":[]}`.

## Live stream

```bash
curl -N http://localhost:8080/v1/stream
```

The response is `text/event-stream`, with one JSON object per named event.
The initial snapshot and subscription are captured together: subsequent
accepted mutations follow the snapshot in storage order. This is local
observation, independent of quorum confirmation.

| Event | JSON fields | Meaning |
| --- | --- | --- |
| `snapshot` | `now`, `node`, `enclave`, `entries`, `omitted` | The newest live local entries at subscription time, newest first, within the snapshot limits. `omitted` is an upper bound on the live entries left out; see the limits below. Replaces the previous view. |
| `put` | `now`, `node`, `entry` | An accepted write or overwrite, including replicated writes. |
| `expire` | `node`, `key`, `revision` | Cleanup removed this revision. Advisory; clients can expire their view by local timestamps. |
| `clock` | `now` | Node time, sent every 15 seconds to keep the connection active. |

An entry contains `key`, `payload` (base64, empty string for an empty value),
`truncated`, `size` (full payload bytes), `ttl_seconds`, `written_at`,
`expires_at`, and `revision`. Timestamps use RFC 3339 with subsecond precision.
The payload preview contains at most 4096 bytes. `revision` is a decimal
string identifying a write within this node process; it is not a network-wide
version and resets after restart. Apply an expiration only to its matching
revision. Reconnection always starts with a new snapshot; there is no event
replay or retained history.

Fetch the current full value through `GET /v1/data/<key>`. It may differ from
the preview because the key can be overwritten or expire between requests.
The read's TTL headers are exposed to browsers through CORS.

The limits are `NODE_STREAM_SUBSCRIBERS` active stream connections per node
(32 by default), a quarter of those for one client and never fewer than 2, 64
queued events per subscriber, 4096 snapshot entries, and a conservative 4 MiB JSON
snapshot budget. An individual event has a conservative 16 KiB budget,
including the escaped key. When live entries exceed the snapshot limits, the
snapshot keeps the most recent writes and reports the rest in `omitted`; it
never fails because of store contents. An entry over the event budget is
omitted from snapshots and its live events are not sent.

A snapshot looks at no more than the 8192 most recently written entries the
node still holds, counting entries that have expired but are not cleaned up
yet. This bounds the time one new subscriber can make writes wait. `omitted`
counts every stored entry that is neither in `entries` nor seen to be expired
among those 8192, so it never undercounts the live entries left out but can
overcount them: entries the snapshot did not look at are counted whether or
not they have expired. Right after many entries expire together, a snapshot
can therefore be short or empty, with `omitted` above zero, although older
live entries exist. Background cleanup runs every 30 seconds, and a later
connection gets a fuller snapshot; `GET /v1/keys` lists every live key at any
time. Writes after the snapshot are sent as events whether or not the
snapshot showed their key.

A full queue drops
the subscriber; writes continue. Each network write has a five-second deadline. These bounds
add memory overhead beyond the storage capacity setting.

`NODE_STREAM=off` makes the endpoint return `404`. A request over a
connection limit is answered `503` with `Retry-After: 5` and a plain-text
reason: `stream connection limit reached` when the node is serving all the
streams it allows, `stream connection limit reached for this client` when
the node has room but this client holds its share. A client is one IPv4
address or one IPv6 `/64`, as for rate limits; see
[stream limits](configuration.md#stream-limits). Either refusal can be
retried: a slot is free as soon as another stream closes. Normal request admission,
[rate limits](configuration.md#rate-limits) and CORS apply; the stream bypasses the ordinary 30-second response timeout.
PUTs bypass it too: the request body must arrive within 30 seconds, and
`NODE_WRITE_TIMEOUT` bounds the quorum wait.
Responses set `Cache-Control: no-store` and `X-Accel-Buffering: no`.

## Node endpoints

| Method and path | Purpose |
| --- | --- |
| `GET /v1/health` | Process health, node ID, and configured network. |
| `GET /v1/status` | Node status, storage and runtime statistics. `version` is the build version: a release tag, a commit, or `devel` for an image built without one. Served on the operator listener only when `NODE_OPERATOR_ADDR` is set. |
| `GET /v1/topology` | Known peers, enclave membership, and tree attachment state. `attached` is always present and is true only while the node has a WebSocket parent; `parent_id` appears only then. |
| `GET /v1/stream` | SSE snapshot and live changes in the local store; see [stream format](#live-stream). |
| `GET /v1/metrics` | Prometheus metrics grouped under `gossip_*`, `http_*`, and `discovery_*`. Served on the operator listener only when `NODE_OPERATOR_ADDR` is set. |
| `POST /v1/bootstrap` | Peer bootstrap; gated by root status in public mode. |
| `POST /v1/gossip/message` | Peer gossip transport. |
| `GET /v1/ws` | WebSocket upgrade for substrate attachments. |

`/v1/status` and `/v1/metrics` are for the node's operator. By default they
are served on the HTTP port with everything else. With `NODE_OPERATOR_ADDR`
set, the node serves them, and a copy of `/v1/health`, on that separate
address, and the HTTP port answers `404` for both, as for an unknown path.
The operator listener answers `GET` only and applies no rate limit and no
CORS headers. See
[operator listener](configuration.md#operator-listener), which also lists
which paths are meant for clients, for peers and for the operator.

Client endpoints are rate-limited per client and per node and return `429`
with `Retry-After: 1` when a limit is reached; see
[rate limits](configuration.md#rate-limits). `/v1/gossip/message` and
`/v1/bootstrap` have a separate, higher limit per sender, refused the same
way; see [peer gossip and bootstrap](configuration.md#peer-gossip-and-bootstrap).

A node also bounds how long a request may take to send and a response to be
read, and how many connections it holds open. A request whose line and
headers exceed the node's bound (14 KiB by default) is answered `431`. A
connection over the node's connection cap is answered `503`, and one over
the per-client cap `429`, each with `Retry-After: 1`, and closed. A client
that stalls is disconnected. See
[connection limits and timeouts](configuration.md#connection-limits-and-timeouts).

Gossip and WebSocket traffic use the HTTP port. There is no separate gossip
listener. Health alone does not establish replication, quorum, or public
discovery readiness.

When `NODE_CLUSTER_SECRET` is set, HTTP gossip and bootstrap requests carry
their body HMAC in `X-Gossip-Signature`. WebSocket message signatures retain
their existing wire fields.

Every gossip message carries a `message_id`. Nodes treat it as an opaque
string and only compare it for equality (duplicate suppression and ACK
matching). Current nodes generate 32 lowercase hex characters
(128 random bits); older nodes used other formats, and those IDs are still
accepted.

A node refuses a peer message that is malformed or out of bounds, whoever
sent it:

- a `message_id` or `in_reply_to` longer than the key limit plus 64 bytes
  (1088 bytes by default, which covers the IDs older nodes built from the
  key);
- a PUT without a `message_id`;
- a PUT whose `key` breaks the [key rule](#store) (empty, `.`, `..`,
  containing `/`, or not valid UTF-8), with the text
  `malformed gossip message: invalid key: ...`. A node running a version
  from before this rule may still forward such a key; it is refused like any
  other malformed PUT;
- node IDs and an advertised peer record (`from`, `to`, and the strings in
  `node_info`) that together exceed 8 KiB;
- a `SYNC` or `SYNC_REQUEST` whose `node_info` is not a peer record the node
  would keep. `/v1/bootstrap` refuses the same records in a bootstrap
  request, with the same message. A record is refused when:
  - `id` is empty, longer than 128 bytes, or this node's own ID;
  - `enclave` is longer than 128 bytes (empty means `default`);
  - `id`, `enclave`, `address` or `http_origin` holds a control character;
  - `inbound` is anything but `true`, `false` or empty;
  - `port` (legacy, unused) is outside 0 to 65535;
  - with `http_origin`: it is longer than 300 bytes or is not an HTTP or
    HTTPS origin without credentials, path or query, or `http_port` is
    outside 0 to 65535;
  - without `http_origin`: `address` is empty, longer than 253 bytes or not
    a host, or `http_port` is outside 1 to 65535;
  - the origin it gives is this node's own advertised origin.

A well-formed record can still go unstored when the receiving node's
[peer table is full](architecture.md#peer-table-bounds); that is not an
error and the request is answered as usual.

`/v1/gossip/message` and `/v1/bootstrap` answer these `400`, and a body over the
[gossip body limit](configuration.md#storage-and-replication) `413`. The same
message in a WebSocket frame is dropped and the connection stays open. A
refused message is not stored, acknowledged, forwarded or sent to attached
children. A message of a type the node does not know is ignored and answered
`200`.

A PUT that reaches a node whose store is already closed for shutdown is
answered `503` with `Retry-After: 5`. It is not stored or acknowledged.

A forwarded PUT carries `hops`, the number of times it has been forwarded,
omitted when 0. Nodes forward a PUT only while `hops` is below 8 (see
[duplicates and late copies](architecture.md#duplicates-and-late-copies)).
A message without the field counts as hop 0.

The HTTP API accepts browser requests from any origin. A reverse proxy can
control transport exposure, but CORS is not client authentication. See
[configuration](configuration.md) for resource limits and proxy settings.

## MCP tools

Run the locally built `server --mcp` through an MCP client. `--mcp` is the
node's only command-line flag (`-mcp` and `--mcp=true` mean the same); any
other argument stops the node with exit status 2 and a usage message, so a
mistyped flag does not start a standalone node. The server hosts an embedded
node and exposes these tool IDs:

| Tool | Arguments | Result |
| --- | --- | --- |
| `store` | Required string `data`; optional `key`, integer `ttl_seconds` | Key, accepted TTL, expiry estimate, and `quorum_status` (`confirmed` or `pending`). |
| `retrieve` | `key` | Value and local TTL metadata, or a missing result. |
| `exists` | `key` | Existence and local TTL metadata. |
| `list_keys` | Optional `prefix` | Matching local keys. |

Store generates a random UUID-shaped key when one is not supplied. MCP
accepts string values; encode binary payloads, such as ciphertext, before
passing them through this interface. MCP listing does not currently expose
HTTP cursor pagination.

MCP TTL defaults to 1800 seconds and whole-number values are clamped to local
bounds. Unlike HTTP, an explicit nonpositive integer is clamped to the
minimum. A `ttl_seconds` that is not a number, or that has a fractional part
(`600.7`; `600.0` is fine), returns a tool error, and so does a `key` that is
not a string. An absent or empty `key` gets a generated one. A `null` `key` or
`ttl_seconds` counts as not given. A `key` that breaks the
[key rule](#store) returns the tool error `store failed: invalid key: ...`
and stores nothing. `retrieve` and `exists` do not check the rule: such a key
cannot have been stored, so they report it missing like any absent key.

The store response's expiry is an estimate taken when the write starts, so
it does not move with the time spent waiting for quorum. Use retrieve or
exists for metadata from the actual stored entry.

### MCP protocol

The server speaks MCP over stdio only: one JSON-RPC message per line on
stdin and stdout, logs on stderr. It offers the `tools` capability and
nothing else.

It implements MCP revisions `2024-11-05`, `2025-03-26`, `2025-06-18` and
`2025-11-25`. `initialize` answers with the requested `protocolVersion` when
it is one of these, and otherwise with `2025-11-25`, including when the field
is absent. A `protocolVersion` that is not a string returns invalid params
(`-32602`) with the supported list in the error data. JSON-RPC batches, which
only `2025-03-26` uses, are accepted.

Revision `2026-07-28` is not implemented. It drops the `initialize` handshake
and requires `server/discover`, which this server answers with method not
found (`-32601`); clients of that revision then fall back to `initialize`.

| Condition | Response |
| --- | --- |
| Unknown RPC method | JSON-RPC error `-32601` |
| `tools/call` with an unknown or empty tool name | JSON-RPC error `-32602` |
| A tool ran and failed, including bad arguments | Result with `isError: true` |
| Line is not valid JSON | JSON-RPC error `-32700` with a null `id` |
| Line or batch element is JSON but not an object | JSON-RPC error `-32600` with a null `id` |
| Object with no `method` and no `result` or `error`, or a `method` that is not a string | JSON-RPC error `-32600` with the object's `id`, or null without one |
| Response object (a `result` or `error`, no `method`) | No reply; the server sends the client no requests |
| `notifications/initialized` sent with an `id` | Empty result; without an `id` it is a notification and gets no reply |
| Line longer than 10 MiB | JSON-RPC error `-32600` with a null `id`; the line is discarded |

One message may be at most 10 MiB (10,485,760 bytes), not counting the line
terminator. A longer line is read and dropped without being held in memory,
answered with one error whose `data.max_frame_bytes` gives the limit, and the
server goes on to the next line. The `id` is null because the request was not
parsed. See [MCP defaults](configuration.md#mcp-defaults) for how this relates
to the value limit.

The server works on at most 16 lines at once. A line is one request, one
notification or one batch; the elements of a batch run one after another.
With 16 in flight it stops reading stdin until one finishes, so further
messages wait in the pipe and are not refused. When stdin closes, the server
answers everything it has read before it exits. The number is fixed.
