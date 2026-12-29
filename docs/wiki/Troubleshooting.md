# Troubleshooting

Start with the quick checks, then go to the section that matches what you see.

## Quick checks

```bash
curl http://127.0.0.1:6878/healthz             # is the daemon up?
curl http://127.0.0.1:6878/streams             # what is running?
curl "http://127.0.0.1:6878/streams/ace/${CONTENT_ID:?set a content id}/status"  # peers, bitrate, buffer
outpace --version                              # what you are running
```

- Try a different stream that you know is live. A dead channel looks exactly like a network
  problem.
- Turn off full-tunnel VPNs, Cloudflare WARP in particular, and test again.
- Look at the logs: `docker compose logs -f`, `docker logs -f outpace` or
  `journalctl -u outpace -f`.

## The daemon won't start

Outpace validates all settings before it opens any listener, and names the problem. A setting
is named by its property path followed by its variable, for example
`stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS) must be >= 1`:

| Message contains | Fix |
| --- | --- |
| `invalid <property> (OUTPACE_X): "..."; expected one of: 1, true, 0, false` | Use exactly `1`, `true`, `0` or `false`. |
| `(OUTPACE_X) must be valid UTF-8` | The variable holds bytes that aren't UTF-8, often from a file saved in a legacy encoding or a copy-paste. Retype the value. Only path variables accept non-UTF-8 bytes; see [Environment Variables](Environment-Variables). |
| `... must be >= ...`, `... must be <= ...` | A value is out of range or contradicts another one. See [Configuration](Configuration). |
| `OUTPACE_CACHE_DIR ... is not a dedicated Outpace cache` | The disk-cache directory isn't empty and has no `.outpace-cache` marker. Point it at an empty directory, or create the marker only if everything in it may be deleted. |
| `OUTPACE_CACHE_DIR must not equal or contain OUTPACE_DATA_DIR` | Use a cache directory inside the data directory, or somewhere separate. |
| `OUTPACE_CACHE_DIR ... must not be inside ... descriptors` | `<data dir>/descriptors` holds the [last-known-good descriptors](Configuration#last-known-good-descriptors), and the cache is wiped at startup. Move the cache to another directory, such as `<data dir>/cache`. |
| `exceeds this target's conservative ...-byte memory-cache limit` | Lower `OUTPACE_SEED_STORE_BYTES`, or use `OUTPACE_CACHE_TYPE=disk`. Common on 32-bit. |
| `broadcast_store_too_small` | `OUTPACE_SEED_STORE_BYTES` must hold at least one full broadcast piece. |
| `invalid_broadcast_options`, `invalid_source_config` | Fix the JSON in `OUTPACE_BROADCAST_OPTIONS` or `OUTPACE_BROADCAST_SOURCES`. |
| `private_mode_conflict_*`, `local_descriptors_require_private_mode` | See [Private Peer Mode](Private-Peer-Mode#settings-that-conflict). |
| `srt_feature_unavailable` | `OUTPACE_SRT_BIND` is set, but this binary was built without SRT. |
| `srt_unsafe_passphrase_file` | Fix the key file's owner and permissions (`chmod 600`, owned by the daemon user). |
| `cannot read or create the broadcast key ...: the key-name seed is readable by other users` | The [key name](Broadcasting#key-names) seed must be owner-only: `chmod 600 <data dir>/key-name.ed25519`. On mounts that report every file as `0777` (CIFS/SMB shares, some Docker-on-Windows volumes) that can't work: keep `OUTPACE_DATA_DIR` on a local Linux filesystem or a named Docker volume, or mount the share with `file_mode=0600`. |
| `would share one key: label` | Two broadcast profiles get the same default [key label](Broadcasting#key-names) (`Foo` and `foo`). Give one a `key_label`. |
| Address already in use | Another process (often the old AceStream engine) holds 6878, 1935 or 8621. |

With Compose, remember that most settings must go in `compose.override.yml`. If a change in
`.env` seems to do nothing, that's usually why; see
[Deployment](Deployment#passing-other-settings).

## Slow startup

Outpace keeps recent productive peer hints in its cache directory (`OUTPACE_CACHE_DIR`,
`<data dir>/cache` by default) to help later starts. They expire after 5 minutes. A
restart within that time can use them, with either `OUTPACE_CACHE_TYPE`.
On Linux and Android, this works through execute-only parent directories, including
Android app storage and Termux. Symlinks among the parent directories (such as Android's
`/data/user/0`, a link to `/data/data` inside each app) are resolved once at startup. The
cache directory itself must still belong to the daemon user, must not be group- or
world-writable, and must not be a symlink; nor may the hint files inside it.
If the log says `warm peer cache I/O failed at <stage>`, it names the failing step and the
OS error (`kind`, `errno`); check those permissions and that no other daemon is using the
same directory. Each distinct error is logged once. Streaming continues without durable hints.

A cold start has three stages:

1. **Resolving** the content id through the catalog.
2. **Discovering** peers through trackers and the DHT, then connecting.
3. **Prebuffering**: collecting media before the first byte goes out, up to 30 seconds of media
   or 15 seconds after the first byte, whichever comes first. If the peers hold less history
   than that, playback starts as soon as all of it has arrived. HLS also waits for six segments.

20–60 seconds in total is normal with the defaults. To start faster, at the cost of more
stutter on weak swarms:

```bash
export OUTPACE_PREBUFFER_MS=5000          # direct TS and HLS
export OUTPACE_HLS_STARTUP_SEGMENTS=2     # HLS
```

Then start (or restart) Outpace from the same shell. With `docker run`, pass each setting
as `-e NAME=value`; with Compose, see [Deployment](Deployment#passing-other-settings).

The logs show which stage is slow:

```text
[ace] discovery stage=resolved resolve_ms=...
[ace] discovery stage=first-candidates after_resolution_ms=... count=...
[ace] discovery stage=tcp-connected
[ace] discovery stage=first-source-output
[prebuffer] first live TS startup_id=1 since_resolved_ms=...
[prebuffer] startup buffer released: reason=TargetDuration duration_ms=... queued_bytes=... startup_id=1 since_resolved_ms=... collect_ms=...
```

For an Ace swarm with prebuffering enabled, match the two `[prebuffer]` lines by
`startup_id` within one daemon run. `since_resolved_ms` is wall time after the
descriptor was resolved, so the first TS line includes peer discovery and waiting
for media. `collect_ms` is wall time spent collecting after the first TS reached
the reservoir. `duration_ms` still reports the amount of media retained when the
reservoir released. A source that ends before delivering TS has no first TS line.

The `reason` on the `[prebuffer]` line tells you why playback started:

| Reason | Meaning |
| --- | --- |
| `TargetDuration` | The full target was reached. |
| `Deadline` | The 15-second limit expired; playback started with what was there. |
| `BacklogExhausted` | Every piece the peers hold up to the live edge has arrived and been handed to the player, so playback started with that shorter backlog instead of waiting for the target. |
| `ByteLimit` | The 128 MiB cap was hit. |
| `EndOfStream` | The source ended during startup. |
| `Disabled` | Prebuffering is off. |

## The same scene plays twice

(from v1.6.0) Some broadcasters, after their own source stalls, send the last seconds of the stream
again and then carry on. Outpace recognises the copy, leaves it out and logs:

```text
[ace] left out a repeat by the emitter: back_ms=27640 frames=691
```

This is on by default. Check that [`OUTPACE_SKIP_REPEATS`](Configuration#playback-and-startup-buffering)
isn't set to `0`. Only exact copies from the last 60 seconds are left out, also when the
broadcaster restarts its clock and sends them with new timestamps. A broadcaster that encodes the
same scene again, or goes back further, still shows it twice. A stream that keeps
repeating itself for more than 30 seconds is treated as a loop and shown as it is.

Leaving out a repeat can turn it into a short pause, because the copy was hiding the
broadcaster's stall. A larger `OUTPACE_PREBUFFER_MS` covers longer stalls.

## HLS returns 503 during startup

The playlist request waited `OUTPACE_HLS_STARTUP_TIMEOUT_MS` (45 seconds) and fewer than
`OUTPACE_HLS_STARTUP_SEGMENTS` segments were ready. The response carries `Retry-After: 1`, and
most players retry on their own.

- If it eventually plays, the stream is just slow to start. Lower the startup segment count or
  raise the timeout.
- If it never plays, check the stream's `/status`. `peers: 0` means a discovery problem;
  `bitrate` near 0 means the peers aren't delivering.
- A `503` that never goes away, after playback had worked, can mean
  [audio normalisation](HLS-Output#audio-normalisation) failed. Check `normalization` in
  `/status`. Stop the stream and start it again.

## Stalls and gaps during playback

When the next piece needed for playback is still missing after half the request timeout
(750 ms by default), Outpace can ask one other peer. The backup needs free request and
command slots and must advertise that piece. Both peers can send blocks until the piece
completes, so this can use extra bandwidth for that piece. (from v1.6.0) If the piece is still
missing one hedge delay later and the request has not timed out, Outpace can ask a second
peer that does not hold the request yet, so up to three peers can be sending it. A solo signature refetch uses
only its assigned peer.

Check the stream's `/status` while it stalls:

- `stalled: true` (with `idle_ms` climbing): the server itself has sent no media for 10 seconds
  or more, so the stall isn't in the player or the network between you and Outpace. If
  `stalled` stays `false` and `idle_ms` stays low, the server is still sending: look at the
  player or that network instead.
- `phase` is `ended` with `reason: "source_ended"`: Outpace gave up on the source, or it ended.
  Open the stream again.
- `peers` dropping, or `recovery.upstream_reconnects` and `recovery.stale_teardowns` climbing:
  Outpace is rebuilding the pool after peers disconnected or stopped delivering contiguous media.
  Each `upstream peer lost (<reason>)` line names the failing phase and cause: `read/...` or
  `write/...` followed by `closed`, `timeout`, `io(<ErrorKind>)`, `wire`, `protocol` or
  `infohash_mismatch`; `worker_closed` marks a loss synthesized after the worker exited;
  `signature_rejected` marks a peer the pool disconnected after a failed source-signature fetch.
- `harvesting gossip only` during a reconnect means a peer's advertised window ends before the
  resume point. Outpace briefly reads peer and source referrals from that connection, then closes
  it. When no current peer is available, Outpace tries eligible referrals before waiting on
  rediscovery.
- `sole-upstream rediscovery` marks a stall after a public stream has delivered media. The only
  upstream went stale, any earlier discovery pass had finished, and the same peer is the only
  known candidate. Outpace starts one discovery pass during that peer's retry cooldown so a
  new peer can resume playback sooner.
- `underfilled-pool discovery` marks a public pool below its active cap with no untouched
  candidate left to dial. Outpace starts one background discovery pass, using the short
  background target and DHT budget. Another pass waits until the stream has delivered more
  media, so a rebuild that adds no output does not search again. A peer it finds can fill a
  spare slot. Private peer mode does not do this. The pass is not started when a peer drops
  partway through a pool that is already running.
- `lagging upstream ... replaced after unchoked probe` marks a successful swap in a full pool.
  Outpace checks candidates one at a time while the current upstreams keep serving.
  A regular swap requires a fresher, unchoked candidate and another proven upstream
  that still covers the next piece. The lag threshold is five pieces. The decision uses
  the edge independent upstreams agree on, capped at the newest piece Outpace has received.
  (from v1.6.0) While another upstream that has delivered output and unchoked Outpace still
  covers the next piece, an upstream that has neither unchoked Outpace nor delivered
  anything after 6 seconds is the first one considered for a swap. It can be replaced by
  an unchoked candidate that covers the next piece and reaches the admission floor, even
  when that candidate is not fresher. When such a peer drops while another candidate is
  ready to dial, Outpace holds it back for up to 45 seconds; one replaced by a swap is
  held back for 30 seconds. If nothing else is left to dial before then, including when
  the whole pool has gone, it is dialled again once any ordinary failure backoff ends.
  If the next piece stays outstanding for two request timeouts without output, Outpace
  can probe a fresher candidate even while the current windows still cover that piece.
  The candidate must deliver the next piece before it replaces an upstream.
  If every active window ends before the stalled cursor, Outpace can resume from a
  candidate that delivers a complete piece. A skip from this probe is limited by
  `OUTPACE_MAX_PIECE_ADVANCE`. For signed streams, Outpace verifies the piece before swapping.
  Each round checks up to 16 candidates for up to 15 seconds. Regular rounds wait
  10 seconds after a swap. Repeated rounds that only find lagging windows can
  extend the wait to 16 minutes. A stalled pool can probe independently of
  that wait, at most once every 10 seconds. If a slot opens, ordinary refill takes priority.
- Outpace favors peers with shorter recent whole-piece delivery times for the next
  three pieces. A measured fast backup can be asked for the cursor piece as early as
  250 ms with the default timeout. (from v1.6.0) The threshold scales with the request timeout
  instead of a fixed 200 ms, so a backup measured at up to a quarter of the timeout, or
  within twice the owner's delivery time, also counts as fast on slower links. Later pieces use available slots and window coverage.
- `lag.head_pieces` climbing steadily: Outpace is falling further behind the live edge.
  Its peers may be slow to deliver, or the cursor may be stuck waiting for a missing piece
  while the edge moves on. A small, steady value is normal. Treat a growing value as a reason
  to look at `bitrate` and `recovery` alongside it; it often comes before a drained buffer
  and a stall. From v1.5.0.
- `recovery.skipped_evicted_gaps` climbing: Outpace skipped past a piece that peers had already
  evicted. During playback, it tracks peer windows as they report evictions. If the needed
  piece falls behind every unchoked peer's window, Outpace waits for the request timeout and
  skips to the oldest piece still available. A skip can show up as a jump or glitch in the picture.
- `bitrate` far below `metadata.bitrate`: not enough upload capacity in the swarm.
- `recovery.signature_rejects` climbing: peers sent pieces that failed the broadcaster's
  signature. Outpace never plays those bytes. It fetches the failed piece again from a single
  peer, and a peer whose solo fetch fails again is disconnected and not redialled for two
  minutes. A first failure penalises nobody, because the piece's blocks may have come from
  several peers.

Matching log lines:

```text
[ace] re-requesting 3 piece(s) outstanding > 1.5s (from ...)
[ace] upstream pool stale ...
[ace] ...: lagging upstream window max=... (next needed ..., corroborated head ...); replaced after unchoked probe with window max=...
[ace] rebuilding upstream pool: reason=PoolStale ...
[ace] sole-upstream rediscovery: target=... dht_budget=...
[ace] underfilled-pool discovery: active=... cap=... target=... dht_budget=...
[ace] next needed piece evicted from all upstream windows; skipping ahead to ...
[ace] cursor fell too far behind live edge ...; re-syncing forward to piece ...
[ace] ...: solo fetch of piece ... failed source signature; disconnecting and avoiding it for 120s
```

What helps:

- A larger startup buffer (the default 30 seconds is already generous) gives more slack.
- Being reachable (an open port 8621) lets more peers connect to you.
- Avoid VPNs.
- Leave the [live recovery](Configuration#live-recovery-advanced) settings alone. Raising
  `OUTPACE_REQUEST_TIMEOUT_MS` makes stalls longer, not shorter.

Also check the player: a client that reads slower than real time eventually falls behind the
server's window and gets a discontinuity.

## Why a stream won't start

The [status route](Playing-Streams#start-phase) shows a `phase` while a stream starts and,
when the start fails, an `error.code`. Native playback and VOD routes return the same JSON
`error` in their response body:

```bash
curl "http://127.0.0.1:6878/streams/ace/${CONTENT_ID:?set a content id}/status"
```

| What you see | What it means |
| --- | --- |
| `phase` stays `resolving` | The descriptor lookup is slow. Check outbound network access to the catalog. |
| `phase` stays `connecting` | No peer connected yet. See [No peers, or discovery fails](#no-peers-or-discovery-fails). |
| `phase` stays `buffering` | Peers are connected but media isn't arriving. See [Slow startup](#slow-startup). |
| `no_peers` | Nobody is sharing the stream right now. Try a stream you know is live. |
| `network` | The catalog couldn't be reached and there was no saved descriptor for the id. Check VPNs, WARP and firewalls. The log line `[catalog] lookup failed on every host:` gives each catalog host's cause, such as `Catalog("catalog timeout")`. See [The catalog is blocked or unreachable](#the-catalog-is-blocked-or-unreachable). |
| `unresolvable` | The id has no verified descriptor; `message` says what to try (often the `cid:` content id). |
| `protected` | Encrypted content. Outpace doesn't play it. |
| `capacity` | The session cap, the catalog resolver or audio conversion is at capacity. Retry shortly; see [Too many streams](#too-many-streams). |
| `no_space` | VOD only, with the disk cache: the file won't fit on the cache disk (`507`), and `message` gives both sizes. Free space on the disk holding `OUTPACE_CACHE_DIR`, move it to a bigger disk, lower `OUTPACE_SEED_STORE_BYTES` or `OUTPACE_VOD_DISK_RESERVE_BYTES`, or use the memory cache. See [VOD free-space check](Configuration#vod-free-space-check). |
| `internal` | Something else failed. Check the log. |

## The catalog is blocked or unreachable

An AceStream catalog lookup can fail because of an outage or network filtering. The swarm's
peers may still be reachable. Outpace keeps the last good descriptor for each content id it
has played (see [Last-known-good descriptors](Configuration#last-known-good-descriptors)).
When troubleshooting a stream you are authorized to use, check whether Outpace reused a
saved descriptor:

- Look for `[resolve] catalog unreachable; using the last-known-good descriptor stored <N>m
  ago` in the log. That start used the saved copy.
- (from v1.5.0) The first start during an outage waits for the catalog hosts to fail, about 6
  seconds when they drop packets. After that, `[resolve] catalog unavailable on every host`
  is logged and every channel with a saved copy starts from it at once. 30 seconds after the
  outage and then every minute while it lasts, one of those starts retries the catalog and
  waits up to 1 second for it. `[resolve] catalog reachable again` means lookups are back
  to normal.
- A content id that never played on this daemon, or whose saved copy is older than 30
  days, can't fall back. It fails with `network`.
- The saved copy only helps if the swarm still uses the same infohash. If the start then
  stays in `connecting`, the channel may have moved to a new swarm and need a fresh
  descriptor. See [Catalog hosts](Configuration#catalog-hosts) and [Resolvers](Resolvers)
  for descriptor sources you can configure.
- An error status from every catalog host (such as `403` or `503`) counts as an outage and
  falls back. A status `200` page with invalid catalog data counts as a rejection. For live
  lookups, Outpace also tries other hosts after an authenticated malformed descriptor or a
  swarm infohash mismatch. If every host fails and a host returned an authenticated malformed
  descriptor for a content ID, Outpace reports it as a descriptor error and discards the saved
  copy. The `[catalog] lookup failed on every host:` line shows each host's result.
- Keep the data directory on persistent storage (the container's `/var/lib/outpace` volume),
  or the saved descriptors are lost at each restart.

(from v1.5.0) You can transfer descriptors for streams you are authorized to use with a
[bundle](Resolvers#bundles):

1. On a machine that played the channels recently with a working catalog, run
   `outpace descriptors export --sign-key bundle.key --out channels.resolver-bundle`.
   Note the public key it prints.
2. Copy the file to the destination machine and run
   `outpace descriptors import channels.resolver-bundle --signer <that key>`, then restart
   `outpace serve`.
3. Start the channel. `[bundle] source=N file=1 answered:` in the log and
   `resolution.source` `"bundle"` show the bundle answered.

If the import is rejected, the message names the first problem and its line, for example
`the bundle is rejected as a whole: the bundle is signed by a different key`. A bundle only
helps while its swarms keep the same infohash, and its content ids answer for at most 30
days after it was made; export a fresh one when channels stop connecting. If the import says
the bundle from this signer already imported is newer, you copied an older export: use the
newer file, or pass `--force` if you really mean to go back.

### Court-ordered IP blocking in Spain

Some Spanish internet providers block IP addresses under judgment 310/2024 of Barcelona's
Commercial Court No. 6, issued on 18 December 2024. OONI measured how these blocks affected
access to unrelated websites sharing those IP addresses during live football broadcasts.
[Spanish government response to Congress](https://www.congreso.es/l15p/e7/e_0073172_n_000.pdf) ·
[OONI network measurements](https://ooni.org/post/2026-laliga-collateral)

Outpace can look up a stream descriptor in the catalog, then it discovers and connects to
peers that deliver the media. Catalog timeouts and peer connection failures have several
possible causes. If you report a playback failure, include the time, ISP, which step failed
if known, and the error message with stream identifiers removed.

## No peers, or discovery fails

`status` shows `peers: 0` for a long time, `phase` stays `connecting`, or the start fails
with `no_peers`:

- **Is the stream alive?** Try another one. Dead channels never find peers.
- **Outbound UDP** must work for the DHT and trackers (replies to outbound UDP must come back).
  Some firewalls and VPNs block this.
- **Outbound TCP** to arbitrary ports must work to reach peers.
- **Peer-to-peer blocked on this network?** If the same stream plays from another network,
  route Outpace's own connections through a SOCKS5 proxy with
  `OUTPACE_PROXY` and `OUTPACE_PROXY_MODE=on` or `fallback`. See [Outbound Proxy](Outbound-Proxy).
- **Proxy already on?** Check `network_path` in the stream's `/status`, and look for
  `[proxy] proxy unusable` or `proxy does not support UDP ASSOCIATE` in the log. Without
  `UDP ASSOCIATE` support and with the DHT off, a proxied start has fewer ways to find peers;
  bootstrap peers (`OUTPACE_ACE_PEERS`) help.
- `422` with code `unresolvable`: the id couldn't be resolved. For `ih:` infohashes, Outpace
  needs a verified descriptor; try the content id instead.
- Compat `502 stream start failed`: resolution or discovery failed. Compat `422 stream
  metadata unavailable`: no descriptor was found for an infohash or magnet. Neither proves the
  content is gone for good.
- A content id of a broadcast made by another Outpace daemon only resolves with
  `OUTPACE_BEP9_CONTENT_ID_FALLBACK=1`. See [Broadcasting](Broadcasting#watching-a-broadcast).
  If it still fails with `no metadata peer responded`, check that the receiver can reach the
  broadcaster's trackers: a broadcaster with custom `OUTPACE_TRACKERS` needs the same entries
  on the receiver, or a working DHT (no outbound proxy).

`[dht] walk done: ... peers=N` tells you how many peers the DHT found. When a search runs
out of nodes to ask before finding any peer, it asks the bootstrap routers once more,
together with up to a few DHT nodes that answered earlier searches in the last 15 minutes
(remembered in memory only, so a fresh process starts with none):
`recovery_queries` counts those extra queries and `recovery_peers` the peers they led to.
A search sends at most 256 lookup queries, plus up to 8 recovery queries if it runs dry
before finding peers. `query_cap_reached=true` means the lookup limit stopped it, which a
search that finds peers normally never reaches.

## No inbound peers

The log keeps saying:

```text
[reachability] externally reachable: no (0 inbound peer(s) ...)
[reachability] HINT: after 10 minutes, no inbound peers; check advertised peer TCP port 8621 ...
```

Work through these (this also applies when `yourip` observations appear in the log without any
inbound peers; replace `8621` below with the port in `OUTPACE_PEER_LISTEN` and,
if your router mapped a different external port, test that advertised external port from outside):

1. Is inbound serving on (`OUTPACE_ENABLE_INBOUND` not `0`)? Did you publish your listener port
   (default `8621:8621/tcp`)?
2. Does the router forward **TCP** on the advertised external port (default `8621`) to this
   machine's configured listener port (default `8621`, ideally matching unless automatic port
   mapping chose a different external port)?
3. Does the host firewall allow inbound TCP on the configured listener port (default `8621`)?
4. Test the advertised external port from **outside** your network:
   `timeout 8 bash -c 'echo > /dev/tcp/<public-ip>/<advertised-port>' && echo open`
   (for example port `8621`).
5. A `WARNING ... likely double-NAT / CGNAT` line means your ISP's NAT is in the way.
6. VPN or WARP? See [NAT and Port Mapping](NAT-and-Port-Mapping#vpns-and-cloudflare-warp).
7. Outbound proxy active? Nothing is advertised then; see
   [NAT and Port Mapping](NAT-and-Port-Mapping#through-a-proxy).

Playback doesn't need inbound peers. You can also run download-only
(`OUTPACE_ENABLE_INBOUND=0`).

## The API answers 403 Forbidden

The body says `outpace: Host not allowed`, and the log has
`[http] refused request with Host ...`. The client reached Outpace by a public DNS name that
isn't listed. This guard blocks DNS-rebinding attacks from web pages. Either:

- add the name to `OUTPACE_ALLOWED_HOSTS` (comma-separated, `*.example.com` for subdomains);
- or use the server's IP address, `localhost`, or a local name such as `nas.local`.

Router and VPN names that look local but aren't on the built-in list need an entry too, for
example `box.fritz.box` (FRITZ!Box), `nas.home`, `server.corp`, or a Tailscale MagicDNS name
(`*.ts.net`): `OUTPACE_ALLOWED_HOSTS=box.fritz.box,*.ts.net`. With
`OUTPACE_HOST_CHECK=strict`, single-label and `.local`/`.lan` names need one as well.

See [Allowed host names](Configuration#allowed-host-names). Behind a reverse proxy, the name to
add is the one the proxy forwards in `Host`.

## Too many streams

`503` with `Retry-After: 1` when opening a new stream, and
`[manager] session capacity reached` in the log: you hit `OUTPACE_MAX_SESSIONS`. Raise or unset
it, or stop unused streams. A slot frees up only after the stream's cleanup has finished.

## Shutdown takes a long time

Shutdown ends viewer connections first, then gives broadcasts up to 5 seconds to clean up. A
stop that still takes long usually means a stuck filesystem operation; the log names the step
that gave up. See [Deployment](Deployment#graceful-shutdown).

## The daemon exits unexpectedly

Check the exit code and the last log lines before the exit:

| Exit code | Meaning |
| --- | --- |
| `0` | A clean stop after `SIGTERM` or Ctrl+C. The log ends with `[serve] stopped; exit code 0`. |
| `1` | `serve` ended with an error. The log ends with `[serve] fatal: <error>; exit code 1`. |
| `101` | A panic on the main thread. Look for the `[panic] thread 'main' ...` line. |
| `128` + signal number | Killed by a signal: `137` is `SIGKILL` (something outside Outpace, such as an out-of-memory killer), `134` is `SIGABRT`. |

A `[panic]` line on any other thread usually means that one task or thread ended and the daemon
kept running. When Outpace runs as a Windows service, a panic in the service thread stops the
service. Report a `[panic]` line either way, with the log just before it.

## Reading the logs

Each line looks like `HH:MM:SS.mmm [tag] message`, where the time is UTC. The tag says which part
of Outpace logged it:

| Tag | Area |
| --- | --- |
| `[ace]` | Resolving content, discovering and managing peers, downloading a stream. Most playback lines. |
| `[ace-compat]` | The AceStream-compatible API. `playback start failed: error=<category> status=<code>`. |
| `[prebuffer]` | Startup buffer release, with reason and duration. |
| `[mpegts]` | Repairing a damaged or misaligned TS byte stream (`transport resync`). Occasional lines are harmless. |
| `[hls]` | HLS packaging, for example a segment ceiling too small. |
| `[manager]` | Stream lifecycle: capacity reached, idle cleanup. |
| `[session]` | Problems cleaning up one source. |
| `[dht]` | DHT peer search results. |
| `[reachability]` | Whether inbound peers can reach you, every two minutes. |
| `[portmap]` | UPnP/NAT-PMP mapping, renewal and removal. |
| `[dlna]` | [Casting](Casting): discovery results, skipped devices, play and stop on a renderer. |
| `[seed]`, `[seed-listener]` | Inbound seeding: accepted connections, cleanup of idle seeding data. |
| `[seed-session]` | Per-message seeding detail. Only shown with `OUTPACE_SEED_DEBUG` set. |
| `[cache]` | Disk cache errors. |
| `[vod]` | VOD failures by code, for example `start refused: code=no_space required=<bytes> available=<bytes>` or `download stopped at piece <n>: code=no_space`. |
| `[broadcast]` | Broadcasts: reloads, tracker warnings, cleanup. |
| `[rtmp]`, `[srt]` | Ingest listeners. |
| `[support]` | Support sources. |
| `[runtime]` | Daemon start and shutdown. |
| `[serve]` | How `serve` ended: `stopped; exit code 0`, or `fatal: <error>; exit code 1`. |
| `[catalog]` | Content-id catalog lookups that failed on every catalog host, with each host's cause. |
| `[panic]` | A panic: thread, source location and message. See [The daemon exits unexpectedly](#the-daemon-exits-unexpectedly). |

Lines without a tag are messages for the person at the terminal, such as
`outpace: listening on ...` at startup.

`OUTPACE_SEED_DEBUG=1` adds a log line for every seeding message. Turn it on only briefly while
debugging inbound peers.

## Reporting a bug

Open a [bug report](https://github.com/outpace-stream/outpace-engine/issues/new?template=bug_report.yml).
The form asks for everything below. For slow startup, stutter, CPU or memory problems, use the
[performance form](https://github.com/outpace-stream/outpace-engine/issues/new?template=performance.yml)
instead. A report should include:

- `outpace --version`, and whether you use a release, `edge` (with its `sha-` tag) or your own
  build;
- the platform (OS, architecture; container or bare metal);
- the non-default `OUTPACE_*` settings you use;
- what you did, what you expected and what happened: the HTTP status, the player's error, and
  a `/status` snapshot;
- whether it happens with other live streams, and whether the same stream plays in another
  engine at the same time, if you can check;
- the stream's characteristics instead of its identity: live or VOD, bitrate, codecs if known,
  and the peer count;
- a log excerpt around the problem.

**Don't include stream identifiers.** Before you paste anything:

- Replace content ids and infohashes (40-character hex strings) with a placeholder such as
  `0123456789abcdef0123456789abcdef01234567`. They appear in URLs, `/streams` output, `/status`
  and some `[ace]` log lines. Magnet links carry the infohash too, sometimes as a 32-character
  base32 value.
- Remove stream and channel names (the `title` and `Icy-Name` values).
- Remove broadcast source URLs and any tokens, SRT passphrases, your public IP and peer IP
  addresses (IPv4 and IPv6).
- Don't attach captures or recordings of the media.

If the specific stream turns out to matter, the maintainer will arrange a private channel. Don't
post it in the issue.

To mask hex ids and IPv4 addresses in a log, and the id and title in a `/status` snapshot:

```bash
sed -E 's/[0-9a-fA-F]{40}/<id>/g; s/([0-9]{1,3}\.){3}[0-9]{1,3}/<ip>/g' outpace.log > outpace-redacted.log
curl -s "http://127.0.0.1:6878/streams/ace/${CONTENT_ID:?set a content id}/status" \
  | jq '.id = "<id>" | .metadata.title = "<title>"'
```

Check the result by eye before you paste it: these commands don't catch stream names in log
lines, IPv6 addresses or base32 magnet links.

## More questions

Ask in [Discussions](https://github.com/outpace-stream/outpace-engine/discussions). See the
[FAQ](FAQ) for common questions: do you need the official engine, Docker, VLC,
Jellyfin and Dispatcharr, broadcasting, and the differences from the official engine. The
[Jellyfin](Jellyfin), [Dispatcharr](Dispatcharr) and [Kodi](Kodi) guides cover problems specific
to those clients.
