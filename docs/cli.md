# soph: the Sopholeth client

`soph` is a command-line client for the Sopholeth node API. It is a direct
HTTP client: it talks to one node and runs no node of its own, so it needs no
inbound connectivity and no background process. Join a network once, then
`put`, `get`, `exists`, and `list` use that node until you switch.

The client covers the [HTTP API](api.md). It adds no operations the network
does not have: no delete, no TTL extension, no ownership, no history.

## Install

Build from source with the other binaries:

```bash
make build            # bin/server, bin/dashboard, bin/soph
go build -o bin/soph ./cmd/soph
```

Published binaries and packages are a release step that has not happened
yet; see the [roadmap](roadmap.md#before-public-alpha).

## Authority operations

`soph omega init` atomically creates an encrypted TUF authority on Linux.
It prompts for a new passphrase of at least 12 characters. Add
`--encrypted --disposable` for an encrypted rehearsal; subsequent mutations must
use `--disposable` for that authority.
`soph omega publish` publishes an approved numbered release to a local
HTTPS-served repository and verifies it through the trust client.
`soph omega provision-renewal` moves publication state to a separate home with
only the two online keys. `soph omega publish --renew` is the scheduled renewal
command and works without access to the offline authority.
`soph omega rotate --root-version N` prepares replacement snapshot/timestamp
keys. Review its digest and key IDs, then repeat with `--apply <root_sha256>`
to publish that exact transition and verify it over HTTPS.
Add `--role targets` to both commands to rotate the offline membership key
instead. Its private generation stays offline; application preserves the latest
approved root list and its expiry, and hands only signed public metadata to the
scheduler for recovery. `--role online` is the default.
Use `--role root` to replace the 2-of-3 authority and extend root validity.
Root application additionally requires `--renew-approval`: it explicitly renews
the unchanged current membership using its offline signer. The report shows
successor expiry, old/new root key IDs, and the current membership to review.
This also recovers an expired root when its signing quorum and custody remain
available.
`soph omega status` inspects local material; `--verify` checks the served release.
These commands use a separate private custody home and do not select or modify
a saved client network.
See [omega operations](omega-operations.md) for the commands, all-or-nothing
commit/retry contract, publication journal, custody limits, and JSON status.
`status --check-keys` unlocks all active keys to verify a restored backup.
Ordinary status, completed retries, and renewal need no passphrase. The
standalone `omega` operator binary is retired. The running testnet's authority
and deployed artifacts are recorded in [the authority record](public-network-authority.md).

## Join a network

```bash
soph join 192.168.0.1                 # private network through that node, port 8080
soph join node.example:9000 --name lab
soph join https://node.example        # TLS if a proxy terminates it
```

Explicit URLs retain HTTP/HTTPS default ports; bare addresses default to HTTP
port 8080. Join normalizes what you typed to a base URL, calls `/v1/health`, and on
success saves the connection and makes it current. The response must report
`healthy`, a non-empty node ID and enclave, and a `private` or `public` network.
A failed or invalid health check leaves saved profiles and the current
selection unchanged. The default name is the host you typed; `--name` overrides it.
Joining a name that already exists replaces it.

Any working node will do. The client never calls `/v1/bootstrap`, so the
public-network root gate does not apply to it.

### Public network

```bash
soph join                             # verified signed discovery
soph join host:port --public          # public network through a node you name
```

With no endpoint, `soph join` verifies the HTTPS/TUF bootstrap manifest using
the public bundle embedded in the build. It checks root health against the
signed node ID and enclave, then saves a client connection named `public`.
It does not start a node or join gossip.

The profile records the authority fingerprint, network, and repository. Each
command revalidates durable discovery state beside the config file; hourly
checks or invalid cached metadata trigger bounded refresh. A valid durable view
can cover a metadata outage until its deadline. The client keeps its selected
root while listed and healthy, otherwise probes other current roots before
sending the command. It never retries a PUT as part of discovery or failover.
Normal renewal no longer requires another `join`.

Builds from this checkout include the running testnet's public bundle;
see [public discovery](discovery.md) for bundle adoption, state retention,
and platform limits. Native Windows public discovery remains
unsupported; explicit connections still work. Legacy DNS profiles require an
explicit new `join`, and an existing public profile never silently adopts a
different network or authority.

Naming a node with `--public` records it as an operator-supplied entry point.
It is never verified against the signed list and never becomes a trust
anchor; `soph networks` shows it as `public, operator-supplied`. The client
warns when the node's own health report disagrees with the mode you chose.

## Manage saved networks

```bash
soph networks                         # * marks the current network
soph use lab
soph forget lab
```

A network name is a local label. It says nothing about enclave membership
or authentication; the node's reported enclave is shown for information.

Which network a command uses is decided in this order, and nothing falls
back to anything else:

1. `--network <name>` on the command line.
2. `SOPH_NETWORK` in the environment.
3. The saved current selection.

An unknown name, or no selection at all, is a usage error (exit 2).

Saved networks live in `$SOPH_CONFIG_DIR/soph.json`, defaulting to
`$XDG_CONFIG_HOME/sopholeth/soph.json` and then
`~/.config/sopholeth/soph.json`. The file is written atomically with
owner-only permissions. It holds endpoints and node identity reported at
join time, never payloads. Verified public discovery also uses `<config-file>.trust`, a
private durable metadata/rollback directory; retain it with the config across
updates. `--config <path>` selects both the profile file and adjacent trust state.

## Data commands

```bash
soph put greeting "hello from the testnet" --ttl 300
soph put demo:empty ""                # store an empty value
soph put --file report.bin --ttl 3600   # key is generated and printed
soph get greeting
soph get report --output report.bin
soph exists greeting
soph list --prefix demo: --limit 50
soph list --prefix demo: --all
```

`put key "value"` writes the second argument exactly as supplied, without
adding a newline or reading stdin. Quote values containing spaces. For a value
starting with a dash, end flag parsing first: `soph put greeting --ttl 300 -- "--hello"`.
Colons are ordinary characters in keys and values.

Without a value argument, `put` reads stdin or `--file`. For example,
`printf 'hello\n' | soph put greeting` stores a value with a trailing newline.
A value argument and `--file` cannot be combined. When the key is omitted, it
generates a UUID-shaped key for the stdin or file input. The key is printed to
stdout so scripts can capture it; everything else goes to stderr.
Writing to an existing key replaces the value
and restarts its TTL, as the protocol defines. If stdout fails after the node
accepts a write, the client exits 1 and reports the key and known quorum
outcome on stderr. It does not retry the write.

`get` writes the value's bytes to stdout exactly as stored, with nothing
added. An empty value writes nothing and exits 0; a missing key writes
nothing and exits 3. Use `--output` to write to a file instead.

`exists` (alias `head`) reports presence and the contacted node's local TTL
metadata without transferring the payload.

`list` prints one key per line. With `--limit`, a further page is announced
on stderr with the cursor to pass next; `--all` walks every page. Pages are
not a snapshot: keys can appear or expire between requests. The node's
empty listing may arrive as `null`; the client always prints `[]`.

Keys are opaque strings that occupy one URL path segment. They are
URL-escaped on the wire. The node refuses a key that contains `/` or is not
valid UTF-8 (see the [key rule](api.md#store)), and the client reports that
as a usage error. The keys `.` and `..` cannot be written or read either:
they are path dot segments, so the node redirects the request away from the
data route and the client reports `node returned HTTP 307`.

### TTL

TTL is mandatory and local to each replica. When `--ttl` is omitted the node
applies its default (1800 seconds). The node clamps requests to its bounds
(300 to 86400 seconds by default) without saying so in the write response.
After each write the client makes a best-effort `HEAD` request and reports
the current key's metadata separately:

```
stored 5 bytes under "greeting" on http://192.168.0.1:8080: quorum confirmed, requested ttl 5s
observed current key "greeting": local ttl 300s (may reflect a subsequent write)
```

Another writer can replace the key before that follow-up read. Its TTL and
creation time therefore describe the value observed at read time; they do
not establish the TTL applied to this write or prove clamping. JSON output
puts these fields under `observed_current_key`, omitted if the read fails.
The client never computes a network-wide expiration. Each replica starts
its own TTL when it stores the value.

### Confirmed and pending writes

A node answers `201` when it stored the value and observed its dynamic
quorum, and `202` when it stored the value but the quorum wait expired.
`soph put` reports these as `quorum confirmed` and `quorum pending`. Pending
is not a failure: the value is on the contacted node and replication
continues. It is also not a delivery promise.

Both exit 0 by default. Pass `--require-confirmed` to exit 5 on a pending
write; the key is still printed and the value is still stored.

The client never retries a write on its own. A retry is a new write that
restarts the TTL, and an interrupted request may already have stored data.

## Local stream viewer

```bash
soph join localhost:18080 --name local
soph serve                             # http://127.0.0.1:8181
soph --network local serve --q hello
soph serve --node localhost:18080 --port 8182 --open
```

`serve` embeds the same assets as `sites/soph.stream`; it works from any
directory and needs no separate frontend build. It prints the viewer URL
to stdout and the watched node/enclave to stderr. `--json` prints one object
with `url`, `endpoint`, `node`, and `enclave` before serving. Ctrl-C or SIGTERM
stops the viewer server and exits 0.

Selection is `--node`, otherwise the normal named-network selection. With
no selection at all it uses `localhost:8080`. Startup checks node health;
verified public profiles also refresh through the normal command path and save
the current verified endpoint. Invalid/expired discovery is an error when no
valid refresh is available. `--bind` defaults to `127.0.0.1`; `--port` defaults to `8181` and
accepts `0` for a free port. `--open` launches the system browser. `--q` sets
an initial case-insensitive search across keys and payload previews.

`soph serve` provides the startup node and filter to the browser, so opening
the viewer without query parameters still connects to the selected network.
It forwards streaming, full-value reads, and the write form's `PUT` requests
to that node through the viewer's own address. This also works through HTTPS port forwarding such as
`https://editor.example/proxy/8181/`; only the viewer port needs forwarding.
Assets and reads retain the proxy prefix. Forwarded requests target only the
selected network. Writes forward only the value, `Content-Type`, and `X-TTL`,
and are never retried. Verified
public viewing refreshes hourly or sooner near expiry, cancels the old stream
during checks, and reconnects to a fresh snapshot. It keeps the profile selected
at startup even if another command changes the current profile. If discovery
expires or becomes invalid, upstream viewing stops until verification recovers.

Query parameters `node` and `q` carry the viewer state and override startup
defaults. Selecting a different node in the browser connects to it directly.
The standalone site also connects directly, so an HTTPS-hosted standalone
viewer requires an HTTPS node. No public default endpoint is configured yet.

The initial viewer supports stable card slots, overwrite feedback, local
TTL countdowns, preview search, full-value inspection, and a mobile column.
Reconnects replace the view with a fresh snapshot. Verified public profiles
can select another current root during refresh. General peer failover, browser
topology refresh, sorting, and theme selection remain later work
in the [stream plan](soph-stream-plan.md).

## Diagnostics

```bash
soph health
soph status
soph topology
soph metrics
```

These pass the node's read-only endpoints through. `health`, `status`, and
`topology` print indented JSON, or compact JSON with `--json`. `metrics`
prints Prometheus text.

A node with `NODE_OPERATOR_ADDR` set answers `404` for `status` and
`metrics` on its main address, and `soph` says so. Its operator can save the
operator address as a network of its own and read them there; see
[operator listener](configuration.md#tools-that-read-status-and-metrics).

## Output formats

Human output is the default. `--json` (a global flag, before the command)
prints one JSON document to stdout. Binary values in JSON mode are carried
as `value_base64` with `"encoding": "base64"`.

```bash
soph --json put greeting --ttl 300 < value
# {"bytes":5,"endpoint":"http://...","generated_key":false,"key":"greeting","network":"lab","observed_current_key":{"key":"greeting","created_at":"...","remaining_seconds":298,"ttl_seconds":300},"quorum_status":"confirmed","ttl_requested":300}
soph --json get greeting
# {"bytes":5,"created_at":"...","encoding":"base64","key":"greeting","remaining_seconds":298,"ttl_seconds":300,"value_base64":"aGVsbG8="}
soph --json exists missing
# {"endpoint":"http://...","exists":false,"key":"missing"}   (exit 3)
```

Flags may appear before or after positional arguments. A literal `--` ends
flag parsing for keys or values that start with a dash.

Use `soph <command> --help` (or `soph help <command>`) for the command's
arguments and flags. Help exits 0 and does not load config or contact a node.

## Timeouts and cancellation

Omega commands that unlock keys default to two minutes including terminal entry;
use the global `--timeout` to override this. Status/verification and renewal retain
the ordinary default unless an explicit timeout is supplied.

`--timeout` bounds each request (default 15s). `list --all` applies it per
page. Ctrl-C or SIGTERM cancels a request or a blocked input read. Cancelling
while `put` reads stdin or `--file` exits 4 without sending the value. Input
reading itself has no timeout. If the write request has started but no node
response arrives, timeout or cancellation also exits 4; the write's outcome
is then unknown. Once the node has acknowledged a write, interruption of the
optional metadata read preserves that known write outcome.

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Success. A pending write is a success unless `--require-confirmed`. |
| 1 | The node returned an error (for example `507` capacity), or a local failure such as unreadable input or failed output. An output failure can follow a successful write. |
| 2 | Usage: bad arguments, no network selected, unknown network, expired public profile, or a key the node rejects. |
| 3 | The contacted node has no live value for the key. |
| 4 | Connection refused, DNS failure, timeout, or cancellation (including while reading input). |
| 5 | Write stored locally with quorum pending, only with `--require-confirmed`. |

## What the client cannot tell you

Reads, existence checks, and listings describe the contacted node's local
store. A missing key there does not establish that the key is absent from
the network; another node may hold it. Ask a different node if that matters
to you. The client does not aggregate across nodes.

## Node and MCP modes

`soph` is the client only. Run a node with `server`, and an embedded node
for an MCP host with `server --mcp`. See [configuration](configuration.md).
