# Three-root public test-network bring-up

This is the operator procedure used to start Kraid, Ridley, and Motherbrain on
2026-09-29. All three roots are running and passed the initial
[live checks](public-network-validation.md). The authority, checked off-host
backup, release 2, and enabled production timer are recorded in the
[authority record](public-network-authority.md).
Run commands as the normal login user. Only host administration and omega
custody use `sudo`.

## Hosts and public ingress

| Node ID | Host | Public ingress | Signed origin |
| --- | --- | --- | --- |
| `kraid` | DigitalOcean | Cloudflare Tunnel | `https://kraid.sopholeth.io` |
| `ridley` | Hetzner | Cloudflare Tunnel | `https://ridley.sopholeth.io` |
| `motherbrain` | Operator workstation | Cloudflare Tunnel | `https://motherbrain.sopholeth.io` |

Host and Tailscale addresses are kept in private operator notes, not here.

These placements and hostnames are approved. Each host runs its own root and
tunnel; no root proxies through another root. Cloudflare remains a shared
ingress dependency, and Motherbrain depends on the workstation staying awake.
Tailscale is for administration. Kraid also runs the separate omega renewal
service; root containers never receive signing keys or deployment tokens.

The host inventory on 2026-09-24 found Docker, Compose, and `cloudflared` on all
three machines. Kraid and Ridley run Ubuntu 24.04 and Docker 29.8.1. Motherbrain
has Docker 27.4.1 and already uses port 8080. The new ingress uses **127.0.0.1:18080**
on every host. Docker before 28 has a documented same-L2 exception to localhost
port isolation: LAN peers may reach that ingress. Its request limits still apply;
the node's own port is never published. Record this limitation and schedule the
Docker upgrade with Motherbrain's other workloads. See
[Docker's port-publishing notes](https://docs.docker.com/engine/network/port-publishing/).

For each hostname, configure its own host's Cloudflare Tunnel with:

| Tunnel setting | Value |
| --- | --- |
| Public hostname | `<node-id>.sopholeth.io` |
| Path | Unrestricted (all paths) |
| Service type / URL | **HTTP**, `127.0.0.1:18080` |
| HTTP Host Header | Leave unset; preserve the public hostname |
| Access / service-token requirement | None; this is a public node |
| Cache rule | Bypass cache for the entire hostname |
| Redirects / browser challenges | None on HTTPS API and gossip requests |

The tunnel terminates public TLS. No local certificate or `noTLSVerify` setting
is needed for the loopback HTTP hop. No public 8080/18080 port or Tailscale-only
client membership is required. The DNS record targets that host's tunnel,
not its public IPv4 address. Follow the existing fleet configuration owner for
Kraid/Ridley so manual edits are not overwritten later.
See [published tunnel applications](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/routing-to-tunnel/)
and [cache bypass](https://developers.cloudflare.com/cache/how-to/cache-rules/settings/).

For a locally managed Motherbrain tunnel, add this rule **before** its final
catch-all, retaining the existing routes and tunnel credentials:

```yaml
- hostname: motherbrain.sopholeth.io
  service: http://127.0.0.1:18080
```

For a dashboard-managed tunnel, enter the same hostname and HTTP service there.
A 502 is expected until the local stack starts. Do not route directly to the
node container: the [ingress configuration](examples/public-network/nginx.conf)
enforces the launch limits and excludes unsupported paths.

### Client addresses and rate limits

This is the ingress policy for client attribution on the roots (#159):

1. Cloudflare terminates the visitor connection and sets
   `CF-Connecting-IP`, replacing any value the visitor sent.
2. The tunnel delivers to nginx on `127.0.0.1:18080`. nginx **replaces**
   `X-Forwarded-For` and `X-Real-IP` with `$http_cf_connecting_ip`, so no
   client-written forwarding header reaches the node.
3. The node publishes no host port. Only nginx, on the compose network,
   reaches it. `NODE_TRUST_PROXY: "true"` trusts private-range peers, which
   covers that network and nothing public.
4. The node limits each visitor (IPv4 address or IPv6 `/64`) and the node as
   a whole; see [rate limits](configuration.md#rate-limits).

Known gap: a LAN peer that reaches `18080` directly (the Docker-before-28
exception above) can set `CF-Connecting-IP` itself and choose its rate-limit
bucket. It is still subject to the node-wide limit and the nginx limits.
Closing it needs the Docker upgrade or an nginx check of the tunnel source.

### Metrics and status exposure

The roots do not set `NODE_OPERATOR_ADDR`, and nothing changes for them
(#222). Their node container publishes no host port, so nginx already
decides what each root reveals: it passes `/v1/health`, `/v1/status`,
`/v1/topology` and the data routes, and answers `404` for `/v1/metrics`.
That policy stays in the
[ingress configuration](examples/public-network/nginx.conf). The setting is
for nodes that clients reach directly; see
[operator listener](configuration.md#operator-listener). Setting it on a
root would turn the public `/v1/status` into a `404` from the node, so
leave it unset unless that is the intent.

### Peer gossip rate limit

`/v1/gossip/message` and `/v1/bootstrap` are publicly routed on the roots,
and the roots run without `NODE_CLUSTER_SECRET`, so they accept gossip from
any sender. These paths do not pass the client limits above. Each sender has
a separate limit instead:

1. A sender is attributed exactly as a visitor is: by `CF-Connecting-IP`, as
   rewritten by nginx. Each root reaches the others through Cloudflare from
   its own egress address, so each root is one sender. Any other source that
   posts to these paths is a sender too, with its own allowance.
2. Each sender gets twice the node-wide limit: 4,000 requests per second
   with a burst of 8,000 at the default `NODE_GLOBAL_RATE_LIMIT` of 2,000.
   The roots set no rate variables, so that is their limit. There is no
   separate setting; see
   [peer gossip and bootstrap](configuration.md#peer-gossip-and-bootstrap)
   for how the size was chosen and what it assumes.
3. A refused request gets `429` with `Retry-After: 1` and is counted in
   `http_peer_rate_limited_requests_total`. Gossip does not use the
   node-wide limit, and there is no node-wide limit on gossip.

Keep `NODE_GLOBAL_RATE_LIMIT` the same on all roots: a root with a much
higher limit than its peers can send them more than they admit. Anything
that shares a root's egress address shares that root's sender allowance. The
known gap above applies here as well: a LAN peer that reaches `18080`
directly can choose its sender entry.

## Create and back up the intended authority on Kraid

Initialization, the restored-backup check, first publication, full encrypted
backup, and first production renewal are complete for the recorded authority.
The production renewal timer is enabled and all three roots are deployed.
Continue with [operating the live network](#check-the-live-network-and-operate-it).
Retain the existing authority and fingerprint; the commands below record setup.

For a fresh host, build the reviewed CLI and prepare the same service-account
layout. Run the build as the normal login user; administration uses explicit
`sudo`. The authority is **`sopholeth`**, with repository
**`https://sopholeth.io/omega`**. Retain those values on retries; keep the old
disposable timer disabled.

```bash
make build-soph
sudo install -m 0755 bin/soph /usr/local/bin/soph
id soph-omega >/dev/null 2>&1 || sudo useradd --system --no-create-home --shell /usr/sbin/nologin soph-omega
sudo install -d -o root -g root -m 0700 /srv/omega-offline
sudo install -d -o soph-omega -g soph-omega -m 0700 /srv/omega-online
sudo install -d -o soph-omega -g soph-omega -m 0755 /srv/omega-public
sudo install -d -o root -g root -m 0755 /etc/soph
sudo install -m 0644 docs/examples/omega/vercel.json /etc/soph/omega-vercel.json
```

Create `/etc/soph/omega-vercel.env` as root, mode `0600`, and enter
`VERCEL_TOKEN=<deployment token>` through an editor. Load it only for publishing;
the renewal service reads the same file through systemd. These Bash commands
prepare the file and load the variable without printing it:

```bash
sudo touch /etc/soph/omega-vercel.env
sudo chown root:root /etc/soph/omega-vercel.env
sudo chmod 0600 /etc/soph/omega-vercel.env
sudoedit /etc/soph/omega-vercel.env
set -a
. <(sudo cat /etc/soph/omega-vercel.env)
set +a
```

The offline home contains encrypted operator keys; the renewal account cannot
access them. The online home holds renewal keys and publication history. Use
stable local paths and preserve these ownership boundaries on restoration.

Before `init`, request `https://sopholeth.io/omega/timestamp.json` without following
redirects. Expect anonymous JSON 404 with `Cache-Control: no-store`. If metadata
already exists, inspect it instead of initializing another authority.

```bash
curl --max-time 15 -i https://sopholeth.io/omega/timestamp.json
sudo soph --json omega init --home /srv/omega-offline --network sopholeth \
  --repository https://sopholeth.io/omega
sudo soph --json omega status --home /srv/omega-offline --network sopholeth --check-keys
```

Record the initial fingerprint outside this checkout. Back up the encrypted
authority, restore it to a separate private location **before provisioning**, and
run `status --check-keys` on that restored copy. Confirm the same fingerprint.
Keep the passphrase recoverable separately. See the
[backup procedure](omega-operations.md#verify-a-restored-copy).

Review [roots.json](examples/public-network/roots.json), then install and publish
it. Load `VERCEL_TOKEN` from the private environment file as above; never put
it in arguments or source control.

```bash
sudo install -m 0644 docs/examples/public-network/roots.json /etc/soph/public-roots.json
sudo soph --json omega provision-renewal --home /srv/omega-offline \
  --network sopholeth --renewal-home /srv/omega-online
sudo --preserve-env=VERCEL_TOKEN soph --json --timeout 5m omega publish \
  --home /srv/omega-offline --network sopholeth \
  --manifest /etc/soph/public-roots.json --version 1 \
  --repository-dir /srv/omega-public/sopholeth \
  --vercel-config /etc/soph/omega-vercel.json
sudo soph --json --timeout 2m omega status --home /srv/omega-online \
  --network sopholeth --verify
```

Expect `publication: verified`. Preserve both homes and the public spool on any
error and retry the same operation after correcting it. Take a fresh backup of
both homes and the repository after this handoff.

## Adopt the bundle and build the release

The public bundle is already adopted in merged #249 (`03ff9b2`). Use that reviewed
release for the initial deployment. The adoption procedure below is retained for
reference; no new authority or bundle copy is needed for this launch.

Copy **only** `/srv/omega-offline/sopholeth/bundle.json` into
`internal/discovery/bundle.json`. Review and commit that public trust adoption;
do not deploy the unconfigured development bundle. Build the node and CLI from
that exact commit on each host, or distribute identical built artifacts.

```bash
read -r -p 'Independently recorded initial fingerprint: ' omega_fingerprint
make check-public-release OMEGA_EXPECTED_SHA256="$omega_fingerprint"
make build-soph
release_commit=$(git rev-parse HEAD)
test -z "$(git status --porcelain)" || { echo 'Use the clean reviewed release checkout'; exit 1; }
docker build --build-arg "VERSION=$release_commit" -t "sopholeth/public-test:$release_commit" .
node_image=$(docker image inspect "sopholeth/public-test:$release_commit" --format '{{.Id}}')
docker pull nginx@sha256:985220252f3863977e468f611ef118ebd01421289dd86ee1ae99cb068c3bce2b
sha256sum bin/soph
```

Record the source commit, fingerprint, CLI checksum, and local node image ID for
each deployment. The node image contains that checkout's public bundle. Compose
uses the recorded image ID and never silently pulls a newer node build.
The pinned NGINX image is shared by all three hosts.

## Start the root on each host

From the release checkout, set `root_id` to that machine's ID and install the
small [Compose stack](examples/public-network/compose.yml). Docker access is
already available to the operator on these hosts. The processes inside both
containers run with the operator's unprivileged UID/GID and read-only images.

```bash
root_id=motherbrain # Use kraid on Kraid and ridley on Ridley.
root_dir="$HOME/.local/share/sopholeth/root"
install -d -m 0700 "$root_dir" "$root_dir/state"
install -m 0644 docs/examples/public-network/{compose.yml,nginx.conf} "$root_dir/"
cat > "$root_dir/.env" <<EOF
SOPH_ROOT_ID=$root_id
SOPH_UID=$(id -u)
SOPH_GID=$(id -g)
SOPH_NODE_IMAGE=$node_image
SOPH_INGRESS_IMAGE=nginx@sha256:985220252f3863977e468f611ef118ebd01421289dd86ee1ae99cb068c3bce2b
EOF
docker compose --project-directory "$root_dir" -p soph-public-root config --quiet
docker compose --project-directory "$root_dir" -p soph-public-root up -d
docker compose --project-directory "$root_dir" -p soph-public-root logs --tail 40
curl --max-time 15 -i http://127.0.0.1:18080/v1/health
curl --max-time 15 -i "https://$root_id.sopholeth.io/v1/health"
```

The Compose file sets a fixed `NODE_ID` (the root ID), `NODE_ADDRESS`, and
`NODE_HTTP_ORIGIN` from `SOPH_ROOT_ID`. Keep all three fixed across restarts
and updates: the root role is matched by ID and origin, and a changed ID
appears to peers as a new node at the old address. The node warns at startup
if `NODE_ID` or both address settings are missing.

Start Kraid, then Ridley, then Motherbrain. The first root can start with the
other signed origins offline. Later roots contact all seeds; periodic recovery
handles missed startup notifications. Allow a minute for topology to settle.
Do not work around a bootstrap error by setting `NODE_PEERS`: that bypasses
verified discovery. Check DNS, tunnel routing, hostname/ID, and logs instead.

Each root uses enclave `default`, replication factor 3, a five-second write
wait, 64 MiB storage capacity, a 512 MiB container memory limit, and one CPU.
The 64 MiB counts each entry's key bytes, value bytes, and a fixed 256 bytes,
so a root holds at most about 262,000 entries (all empty values) and about 647
entries of the maximum size. The rest of the container limit is headroom for
connections, stream subscribers, request buffers, and the Go runtime.
The node admits at most **100 KiB (102400 bytes) per value** and **1 KiB per
decoded key** on client and peer writes, and clamps all stored TTLs to five
minutes–24 hours. Oversized writes return 413 without being stored, ACKed, or
forwarded. These are node settings, not permanent protocol size limits.
NGINX allows 128 KiB bodies on `/v1/data/` and 192 KiB on `/v1/gossip/message`,
leaving room for base64 and JSON around a full-size value. Raising the node's
cap also requires raising both ingress limits; budget about 1.4 times the
value cap plus key/metadata overhead on the peer route.

Streaming is enabled with `NODE_STREAM: "on"`. The SSE ingress route disables
buffering, allows 60 seconds between upstream reads, and limits each visitor
to two streams. The node still has eight total stream slots and a bounded
snapshot; large snapshots can fail under #218. Keep the initial viewer workload
small while testing that behavior.

To change this setting on an existing root, edit its installed `compose.yml`
and recreate the node with
`docker compose -p soph-public-root up -d --wait node` from `root_dir`.
A container restart alone does not apply environment changes. If the ingress
configuration also changed, recreate ingress as well. Preserve `state/` and the
pinned image IDs; node recreation clears that node's in-memory payloads.

On 2026-09-29, Kraid, Ridley, and Motherbrain were recreated one host at a time
with streaming enabled, retaining their deployed `03ff9b2` node images and
trust-state mounts. Public snapshots, 15-second clock events, browser CORS, and
`no-store` passed on every root. A five-minute probe written through each root
appeared on all three streams and was readable from all three roots. This checks
the initial live path; #218's large-snapshot behavior remains open.

The ingress also bounds header/body idle times, active requests, and worker
connections. Start ordinary probes at 32 KiB or less. These bounds do not
repair the deferred resource/slow-peer audits or prevent storage saturation.
About 655 full-size values still fill a root; they expire according to local
TTL, and overwrites restart that clock. NGINX's
[connection limits](https://nginx.org/en/docs/http/ngx_http_limit_conn_module.html)
count requests after complete headers; the worker and header-timeout limits
also matter. [Proxy retries](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_next_upstream)
are disabled so ingress does not replay a write.

## Enable intended-network renewal on Kraid

Install the existing service/timer if needed, and give **this instance** its
Vercel drop-in. The token file and `soph-omega` account come from the setup
above. The old disposable timer stays disabled.

```bash
sudo install -m 0644 docs/examples/omega/soph-omega-renewal@.{service,timer} /etc/systemd/system/
sudo install -d -m 0755 /etc/systemd/system/soph-omega-renewal@sopholeth.service.d
sudo install -m 0644 docs/examples/omega/vercel-renewal.conf \
  /etc/systemd/system/soph-omega-renewal@sopholeth.service.d/vercel.conf
sudo systemctl daemon-reload
sudo systemctl start soph-omega-renewal@sopholeth.service
sudo journalctl -u soph-omega-renewal@sopholeth.service -n 20 --no-pager
sudo systemctl enable --now soph-omega-renewal@sopholeth.timer
systemctl list-timers soph-omega-renewal@sopholeth.timer
```

It checks hourly and refreshes daily with seven-day validity. Record the first
actual daily renewal; do not delay initial network testing for that observation.
Use `status --verify` and the reported role expirations for monitoring.

## Check the live network and operate it

From another machine, request every root's `/v1/health` and `/v1/topology` over
HTTPS without `-k` or redirect following. Confirm its exact node ID, public
network/default enclave, and both other roots at their signed origins. Verify
`Cache-Control: no-store`, no cached data responses, and anonymous access.
`/v1/ws`, `/v1/metrics`, and unknown paths must return 404. `/v1/stream` is
open for the soph.stream viewer; `curl -N` should receive a snapshot, then a
`clock` event every 15 seconds. Port 18080
must be unreachable through the public and Tailscale addresses. Check each
root's write limits with both known-length and chunked requests:

- A 102400-byte client value must be accepted and readable through both other
  roots. Its base64 peer envelope is about 137 KB, below the 192 KiB backstop.
- A 102401-byte value must return 413 on both client and peer PUTs and remain
  absent. For a peer PUT, encode the value as JSON/base64.
- A 1025-byte decoded key, even with an empty value, must return 413 on either
  write path. A 1024-byte key is valid; URL-encode client keys.
- Bodies above 128 KiB on `/v1/data/` and 192 KiB on `/v1/gossip/message` must
  return 413 at ingress. Do not set a uniform 100 KiB body limit: it would
  reject otherwise valid gossip envelopes.
- A peer PUT with a ten-year TTL must store with `X-Original-TTL: 86400`;
  a below-minimum peer TTL must store with `X-Original-TTL: 300`.

Use a fresh profile with the adopted CLI, then explicitly select each root for
cross-node checks. Explicit profiles are routing choices; `soph join` without
an endpoint is the verified-discovery test.

```bash
smoke_dir=$(mktemp -d)
bin/soph --config "$smoke_dir/client.json" join
printf 'hello from public bring-up' | bin/soph --config "$smoke_dir/client.json" put bringup-probe --ttl 300
bin/soph --config "$smoke_dir/client.json" get bringup-probe
bin/soph --config "$smoke_dir/client.json" list
for root_id in kraid ridley motherbrain; do
  bin/soph --config "$smoke_dir/$root_id.json" join "https://$root_id.sopholeth.io" --public
  bin/soph --config "$smoke_dir/$root_id.json" get bringup-probe
done
```

Write a distinct probe through each root and read it through both others.
Check expiry after the five-minute TTL floor. Start an unlisted fourth node
with a distinct ID/origin, the same bundle, `NODE_NETWORK=public`, empty
`NODE_PEERS`, and enclave `default`; give it an anonymously reachable gossip
endpoint. Verify replication both ways without changing the signed manifest.
Then stop that temporary node. Record results and versions in #180.

From a host's `root_dir`, use `docker compose -p soph-public-root ps`,
`logs --tail 50`, `stop`, and `up -d` for routine management. Persist `state/`
across updates; it holds rollback history, not payloads. For an update, pull the
reviewed source, check the same initial fingerprint, build and record its image
ID, update `.env`, then `up -d --force-recreate`. Upgrade one root at a time.
Restart loses that node's payloads; rejoining does not backfill them. Check new
writes after each restart. A `201` reflects the current acknowledgment threshold,
not a guarantee of three independent copies.

See the [launch plan](public-network-plan.md#next-work)
for fault testing after the healthy path works. No shared peer secret, join
allowlist, or write identity is introduced by this deployment.

The earlier local fixture reports remain in Git history. Use the
[live validation record](public-network-validation.md) for deployed-host results
and the remaining fault/renewal observations.
