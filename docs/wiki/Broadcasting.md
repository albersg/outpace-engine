# Broadcasting

Outpace can publish your own MPEG-TS feed as a new signed AceStream live swarm. You feed it
media, and it cuts the feed into pieces, signs them with a per-broadcast key, announces the
swarm and serves it to peers and local players.

Only broadcast content you have the right to distribute. The output is a **public, unencrypted**
swarm.

## Concepts

- A **broadcast** has a **name** (1–64 ASCII letters, digits, `.`, `_` or `-`; not `.` or `..`).
  The name is local. It is how you refer to the broadcast in URLs and settings.
- The first use of a name creates a **signing identity**: a key, a transport descriptor, a
  content id and an infohash. These are saved in `<data dir>/broadcasts/` and reused when you
  restart.
- A broadcast takes media from **one producer at a time**: raw HTTP, RTMP, an HTTP pull source
  or SRT. A second producer gets `409 producer_conflict`. Different names can run side by side.
- Producers can take turns on the same name. The identity stays and piece numbering carries on.

## Start a broadcast

Either run a dedicated broadcast process:

```bash
outpace broadcast my-channel --public-host stream.example.com
```

It creates or resumes the broadcast, prints its ingest URLs and `acestream://` link to standard
error, and then runs the normal server. `--public-host` sets the host name used in those
printed URLs. This command always turns inbound peer serving on, and it refuses to run in
[private peer mode](Private-Peer-Mode).

Or run `outpace serve` and simply start pushing to a name: the first producer creates the
broadcast.

The node must be reachable by peers for others to watch. Publish and forward TCP 8621; see
[NAT and Port Mapping](NAT-and-Port-Mapping).

After a restart, the peer handshake points viewers at the resumed piece number while the
broadcast waits for its first complete piece. The seeder announces availability as pieces
complete and tells connected peers when older pieces leave the retained window.

## Feeding media

The input must be **MPEG-TS** (or RTMP, which Outpace muxes into TS), preferably with H.264 or
HEVC video and AAC audio.

### Raw HTTP PUT

```bash
# from a file
curl -T movie.ts http://127.0.0.1:6878/broadcast/my-channel
# live from FFmpeg
ffmpeg -re -i input.mp4 -c copy -f mpegts - | curl -T - http://127.0.0.1:6878/broadcast/my-channel
```

The `PUT` returns `200` straight away with `name`, `content_id` and `infohash`, while Outpace
keeps reading the body. When the upload ends, the buffered final piece is signed and published.

### RTMP

```text
rtmp://127.0.0.1:1935/live/my-channel
```

```bash
ffmpeg -re -i input.mp4 -c:v libx264 -c:a aac -f flv rtmp://127.0.0.1:1935/live/my-channel
```

In OBS, use `rtmp://<host>:1935/live` as the server and `my-channel` as the stream key. The key
must be exactly the broadcast name. RTMP listens on `127.0.0.1:1935` by default
(`OUTPACE_RTMP_BIND`). It has no authentication, so expose it only on trusted networks.

Outpace remuxes RTMP into MPEG-TS itself. It repeats the program tables before every keyframe
and carries a clock reference on every video frame, so viewers who join mid-stream can watch
over HLS, including in the [dashboard](Dashboard). When the publish has audio, audio frames add
clock references between slow or stalled video frames, keeping the gap to about 61 ms or less.
A video-only publish below 10 fps has a clock gap as long as one frame, for example 200 ms at
5 fps. An audio-only RTMP publish advertises a video track, so HLS waits for a video keyframe.
The [raw HTTP PUT](#raw-http-put) supports AAC-only MPEG-TS with recurring PAT, PMT and PCR for
HLS playback. Each new RTMP publish starts with a discontinuity marker, so HLS viewers continue
across an encoder reconnect even though its timestamps restart. Earlier releases sent
the tables only once, so a late viewer's HLS never started; only direct-TS players such as VLC
and mpv coped.

If your encoder already produces MPEG-TS (ffmpeg, for example), the
[raw HTTP PUT](#raw-http-put) or [SRT](#srt-ingest) ingest stores its output as it is, with no
RTMP conversion.

### HTTP pull sources

Outpace can pull a continuous HTTP(S) MPEG-TS stream and broadcast it, reconnecting on its own
when it drops.

Attach one through the API:

```bash
curl -X PUT http://127.0.0.1:6878/broadcast/my-channel/source \
  -H 'Content-Type: application/json' \
  --data '{"url":"https://source.example.com/live.ts"}'
curl http://127.0.0.1:6878/broadcast/my-channel/source
curl -X DELETE http://127.0.0.1:6878/broadcast/my-channel/source
```

Or declare sources at startup, so they reattach on every restart:

```bash
export OUTPACE_BROADCAST_SOURCES='{"my-channel":{"url":"https://source.example.com/live.ts"}}'
outpace serve
```

The provided Compose file reads `OUTPACE_BROADCAST_SOURCES` from `.env`.

| Field | Default | Range |
| --- | --- | --- |
| `url` | required | `http://` or `https://`, at most 8192 bytes, no credentials or fragment |
| `connect_timeout_secs` | 5 | 1–60 |
| `read_timeout_secs` | 15 | 1–300 |
| `reconnect_initial_secs` | 1 | 1–300 |
| `reconnect_max_secs` | 30 | 1–300, at least the initial value |

Things to know:

- **`202` means accepted, not healthy.** Check `GET /broadcast/<name>/source` for the actual
  state: `connecting`, `streaming`, `backoff`, `blocked`, `failed` or `stopping`. You'll also
  see `attempts`, `last_error` and `retry_in_ms`.
- **Reconnection:** retries back off exponentially from the initial delay to the maximum. The
  backoff resets after 30 seconds of successful streaming. When the source ends, it is treated as
  a live drop and Outpace reconnects.
- **Address policy:** sources on private or loopback addresses are refused unless you set
  `OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE=1`. That switch adds private, loopback and CGNAT
  IPv4 and ULA and loopback IPv6. It never allows link-local or cloud-metadata addresses.
  Redirects are rejected and proxies are ignored.
- **Secrets:** source URLs (and tokens in them) never appear in status, logs or saved state.
  The environment variable still contains them, so protect your `.env` and don't share
  `docker compose config` output.
- **Detaching vs deleting:** `DELETE .../source` stops pulling but keeps the identity. Detach
  before changing a source's URL or timings. API attachments are forgotten on restart. Startup
  declarations come back on restart even if you detached them, so remove them from the
  environment to stop them for good.
- **Sources follow the address policy in force.** (edge) Turning
  `broadcast.sources_allow_non_global` off ends, at its next packet, a connection to an address it
  no longer allows, and the reconnect is `blocked` (`address_blocked`). Connections to public
  addresses carry on.

#### Changing declared sources

(edge) `broadcast.sources` (`OUTPACE_BROADCAST_SOURCES`) is a [property](Properties) that applies
with a [reload](Properties#reloading), without a restart. Change it with `PATCH /properties`, then
`POST /engine/reload`. After editing the config file, reload with `{"reread_file": true}` or
`SIGHUP` instead: a reload without a body doesn't read the file again.

```bash
curl -X PATCH http://127.0.0.1:6878/properties -H 'Content-Type: application/json' \
  -d '{"set": {"broadcast.sources": {"my-channel": {"url": "https://source.example.com/live.ts"}}}}'
curl -X POST http://127.0.0.1:6878/engine/reload
```

The reload compares the new declarations with the ones in force, by name:

- A **new name** is attached, like `PUT .../source`.
- A **removed name** is detached, like `DELETE .../source`. Its identity stays; delete it with
  `DELETE /broadcast/<name>` if you want it gone.
- A name whose **URL or timings changed** is detached and attached again. Viewers see the stream
  continue from the new source.
- **Unchanged names are not touched**: their pull, viewers and announcements go on.

Declarations and the API share the same sources:

- A source you detached with `DELETE .../source` stays detached until its declaration changes or
  the engine restarts. One you attached with `PUT .../source` with the declared settings is
  adopted as the declared one.
- A name that is published another way when the reload runs (a source attached over the API
  with other settings, an RTMP, SRT or `PUT` publisher) makes the reload fail with
  `source_conflict` or `producer_conflict`, and none of the changed declarations apply. Stop the
  other publisher, or choose another name, and reload again. So does a new name whose
  [key name](#key-names) label another broadcast holds or names (`key_label_in_use`), for
  example one that differs from a kept broadcast only in case.
- Removing a declaration detaches the source only if it still has the declared settings: a
  source you replaced over the API keeps running.

The new values are checked first. When a check fails, the reload keeps every running source and
reports `kept: "previous"`. When the checks pass but a source still fails to attach (another
publisher took its name in between, or the broadcast is stopping), the others are applied, the
reload reports `kept: "partial"`, and the log names the source that failed; the next reload
tries again. A removed source that doesn't stop within the cleanup grace fails with
`broadcast_cleanup_timeout` the same way. Until it has stopped, later reloads apply the other
names, report `broadcast_cleanup_timeout` with `partial` again, and start nothing under its name,
even if you put its old settings back. An engine that stops
during a reload that already stopped or started a source also reports `partial`. A new broadcast
whose identity couldn't be saved (`broadcast_persistence_failed`) is tried again by the next
reload.

Turning `broadcast.sources_allow_non_global` off in the same change as removing private
sources works: the switch waits for the sources (it is listed with `blocked_by`) and applies
right after the reload removes them. The switch waits only for declarations the engine knows
are running. After a reload that reported `partial`, it can take effect before those
declarations are removed. A connection to a private address then still ends at its next packet,
but the source stays attached until a reload removes it. To confirm the removal, check the
reload's result and `GET /broadcast/<name>/source`, not the switch.

**Anyone who can reach the API can now start pull sources** that fetch any URL the address
policy allows, and broadcast it under a name of their choice. Keep the API on a trusted network;
see [Properties](Properties#changing-properties-over-http).

## SRT ingest

> **Only in special builds.** SRT isn't in any
> release binary or published image. Build from a release tag such as `v1.5.1`,
> on native Linux with `--features srt` and libsrt 1.5.7 or newer; see [Installation](Installation#building-with-srt-ingest).

SRT gives you an **encrypted** input over UDP, useful for publishing from a remote encoder.

```bash
install -d -m 700 ~/.config/outpace
(umask 077; openssl rand -hex 24 > ~/.config/outpace/srt.key)
OUTPACE_SRT_BIND=127.0.0.1:9000 \
OUTPACE_SRT_PASSPHRASE_FILE="$HOME/.config/outpace/srt.key" \
  outpace serve
```

| Setting | Default | Notes |
| --- | --- | --- |
| `OUTPACE_SRT_BIND` | unset (off) | Numeric UDP address. Setting it in a non-SRT build fails startup. |
| `OUTPACE_SRT_PASSPHRASE_FILE` | none (required) | Passphrase of 10–79 bytes, without NUL or line breaks (one trailing newline is fine). The file must be a regular file (not a symlink), owned by the daemon user, with no group or other access. It is read when the listener starts, so restart to change the key, or (edge) set `broadcast.ingest.srt.passphrase_file` to a file with another name and [reload](Properties#reloading). |
| `OUTPACE_SRT_LATENCY_MS` | `120` | 20–2000. SRT receive latency, not an end-to-end guarantee. |
| `OUTPACE_SRT_MAX_CONNECTIONS` | `4` | 1–16, counting connections that are still opening or closing. |

Publish in caller mode, with the broadcast name as the `streamid`:

```bash
ffmpeg -re -i input.mp4 -c:v libx264 -c:a aac -f mpegts \
  "srt://127.0.0.1:9000?mode=caller&streamid=my-channel&passphrase=$(cat ~/.config/outpace/srt.key)&pkt_size=1316"
```

Security notes:

- Encryption is mandatory; there is no plaintext fallback. The sender picks AES-128, -192 or -256.
- The passphrase admits a publisher to **any** broadcast name. The `streamid` isn't a credential.
- Encryption protects only the leg from the publisher into Outpace. The broadcast itself is
  still public and unencrypted.
- The passphrase ends up in the publisher's process arguments, so publish from a trusted host.
- Bind to loopback or a firewalled interface. Unauthenticated UDP still costs some work before
  it is rejected, so rate-limit or allowlist publishers at the network edge.
- Outpace never maps or advertises the SRT port.
- A disconnect is a live break, not end of file. The partial last piece is discarded, and
  reconnecting continues the same identity.

## Broadcast profiles

`OUTPACE_BROADCAST_OPTIONS` sets per-name descriptor metadata. It applies to every producer type
and to the `broadcast` command. Supported fields are listed below. Metatracker/startup-node
settings and tags/logo/description (#269) are explicitly deferred pending complete
wire and runtime evidence; arbitrary metadata is not accepted. See
[Releases and Versions](Releases-and-Versions#deferred-scope).


```bash
export OUTPACE_BROADCAST_OPTIONS='{"my-channel":{"title":"My Channel","bitrate_bytes_per_sec":500000,"piece_length":131072,"quality":"HD","categories":["other"]}}'
outpace broadcast my-channel
```

With Compose, forward it through `compose.override.yml`; see
[Deployment](Deployment#passing-other-settings).

| Field | Values | Default when omitted |
| --- | --- | --- |
| `title` | 1–256 bytes of text | The broadcast name |
| `bitrate_bytes_per_sec` | positive integer, in **bytes** per second | `8375` |
| `piece_length` | power of two, 65536–1048576 | `65536` |
| `quality` | `auto`, `SD` or `HD` | `auto` |
| `categories` | up to 32 distinct labels of 1–128 bytes | `["other"]` |
| `register` | `true` or `false` (from v1.5.0) | `false` |
| `key_name` | `true` or `false` (from v1.5.0) | `false` |
| `key_label` | a [key name](#key-names) label, or `null`/`""` for none (from v1.5.0); implies `key_name` | The broadcast name in lowercase |

Unknown fields, wrong types and out-of-range values stop startup with
`invalid_broadcast_options`.

`key_name` and `key_label` give the broadcast a [key name](#key-names). Like `register`, they
aren't part of the descriptor. Two profiles can't use the same label.

`register: true` opts the broadcast into [catalog
registration](#registering-with-the-acestream-catalog). Unlike the other fields it isn't part
of the descriptor: it applies to new and existing broadcasts alike, it is saved with the
identity, and setting it back to `false` or removing it doesn't clear it. In private peer mode
the key is ignored and nothing is saved, so leaving private mode later needs a fresh opt-in.

Profiles apply when an identity is **created**. For an existing broadcast, any field you set
explicitly (other than `register`) must match what was stored, or the broadcast fails with
`broadcast_options_conflict`. To change a broadcast's metadata or trackers, use a new name, or
`DELETE` the broadcast and recreate it. That gives it a new identity and content id.

`OUTPACE_SEED_STORE_BYTES` must hold at least one full piece. With the default 128 MiB that is
never a problem; with tiny budgets, startup fails with `broadcast_store_too_small`.

`OUTPACE_TRACKERS` (comma-separated tracker URLs) replaces the default tracker for **new**
broadcasts. Outpace announces itself only to `udp://` trackers. To announce to a tracker on a
private address (a Tailscale `100.64.x.x` one counts as private), also set
`OUTPACE_TRACKER_ALLOW_NON_GLOBAL=1`.

The same variable also matters on the **receiving** side. When another Outpace daemon or
`outpace play` looks up a broadcast's content id through the peer-metadata fallback, it asks
the built-in public tracker plus the `udp://` entries of its own `OUTPACE_TRACKERS`, and the
public DHT alongside. The built-in tracker counts toward the 64-tracker limit, so if the
combined list is longer, the last entries are left out. If your broadcaster uses custom trackers only, set the same
`OUTPACE_TRACKERS` on the receivers (and `OUTPACE_TRACKER_ALLOW_NON_GLOBAL=1` for a private
address), or they can only meet the broadcaster on the DHT. The DHT is not used while an
outbound proxy is active.

Bootstrap peers take precedence: when a receiver has `OUTPACE_ACE_PEERS` (or `outpace play
--peer`) set, the lookup asks only those peers and skips trackers and the DHT. In
[private peer mode](Private-Peer-Mode) it asks only the allowed peers.

## Registering with the AceStream catalog

By default a broadcast's `acestream://` link is the hash of its own descriptor. Stock AceStream
clients can't resolve it, because they look content ids up in the AceStream catalog and the
broadcast isn't there.

Registering a broadcast with the catalog, as the original engine does when you ask it for a
content id, gives it a catalog `acestream://` link that stock clients can play. You can choose
which broadcasts to register:

- **One broadcast (from v1.5.0):** run `outpace broadcast <name> --register`, call
  `POST /broadcast/<name>/register` on a running daemon, or set `"register": true` in the name's
  [profile](#broadcast-profiles).
- **Every public broadcast (from v1.3.0):** set `OUTPACE_BROADCAST_CATALOG_REGISTER=1`.

```bash
outpace broadcast my-channel --register
# later in the log:
# [broadcast] my-channel: catalog content id 0123456789abcdef0123456789abcdef01234567

curl -X POST http://127.0.0.1:6878/broadcast/my-channel/register
# 202 {"name":"my-channel","catalog_content_id":null} while registering
# 200 {"name":"my-channel","catalog_content_id":"0123456789abcdef0123456789abcdef01234567"} once known
```

- A per-broadcast choice is **saved with the broadcast's identity** and kept on every later
  run, including runs without `--register`. Registration can't be withdrawn, so the only way
  to clear the choice is to `DELETE` the broadcast, which also discards its identity.
- `POST /broadcast/<name>/register` saves the choice and answers at once. If the broadcast is
  announcing, registration starts now; otherwise it starts when the broadcast starts
  announcing, exactly as with `--register`. It returns `200` with `catalog_content_id` when
  the id is already known, and otherwise `202` with `catalog_content_id: null`. Repeating it is safe
  and never starts a second registration. It returns `404 broadcast_not_found` when the
  broadcast doesn't exist (it never creates one), and `422 catalog_disabled_in_private_mode`
  in private peer mode. A cross-site browser request (an `Origin` that doesn't match the
  `Host`) gets `403 cross_origin`.
- Registration only runs while the broadcast is announcing. It asks the catalog whether the
  descriptor is already known and uploads it if not. The catalog **assigns** the content id;
  it is a different value from the descriptor hash printed at startup.
- Failures are logged and retried with backoff from 30 seconds up to 30 minutes.
- The catalog id is saved next to the identity once known, so a restart reuses it without
  asking the catalog again, and `outpace broadcast` prints it first. The same descriptor
  always gets the same catalog id. Deleting a broadcast creates a new identity and therefore a
  new catalog id.
- The raw-HTTP `PUT` response includes `catalog_content_id`, which is `null` until
  registration has succeeded.
- **This publishes the descriptor to the AceStream catalog operator**, including its trackers
  and public key, and makes the broadcast discoverable by its catalog id. There is no
  unregister call. It is off by default and never runs in
  [private peer mode](Private-Peer-Mode), whatever a broadcast has saved.

## Key names

(from v1.5.0) A **key name** is a stream name your daemon owns and nobody can delist:

```text
key:<public key>/<label>
key:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/my-channel
```

The public key belongs to an ed25519 key kept in the data directory, so the name stays the same
when the daemon restarts, and also when the broadcast is deleted and recreated with a new
descriptor (and a new content id and infohash). Viewers keep the same name; there is no catalog
and no resolver to trust. The name is checked end to end: whoever answers a lookup, the answer
must carry your signature. See the
[open resolver protocol](https://github.com/outpace-stream/outpace-engine/blob/main/docs/protocol/open-resolver-v1.md#25-key-self-certifying-names)
for the format.

Turn it on for one broadcast with `outpace broadcast <name> --key-name` (optionally
`--key-label <label>`), or with `"key_name": true` or `"key_label": "…"` in its
[profile](#broadcast-profiles). `OUTPACE_BROADCAST_KEY_NAMES=1` gives every broadcast one. It is
off by default.

- **The key.** The seed is created on first use as `key-name.ed25519` in the
  data directory (`OUTPACE_DATA_DIR`, see [Storage and cache](Configuration#storage-and-cache)) as 64 hex digits. On Linux and macOS it is
  created `0600`, and Outpace refuses to start if anyone else can read it. On Windows it takes
  the data directory's permissions, which `outpace service install` makes private. **Back it
  up**: whoever holds it can publish under your names, and losing it loses the names. One key
  serves every broadcast of the daemon; each broadcast uses its own label.
- **The label** is 1–64 lowercase letters, digits, `.`, `_` or `-`, starting with a letter or
  digit. It defaults to the broadcast name in lowercase. A broadcast name that isn't a valid
  label (one starting with `_`, say) needs an explicit `key_label`. An empty label (`null` or
  `""`, or `--key-label ""`) gives the bare `key:<public key>`. Two broadcasts never share a
  label: a label is taken when its broadcast is created and freed when it is deleted. An explicit
  `key_label` always wins over a default one, whichever broadcast came first. (edge) The
  broadcast that held it by default keeps publishing until the new one's identity is saved, and
  keeps the label if that fails. While that save runs, another broadcast created with the same
  explicit label fails with `409 key_label_in_use`. Changing
  a broadcast's profile with `PATCH /properties` doesn't change its label while it exists: it
  goes on publishing the one it was created with. One created with an explicit `key_label` keeps
  it even if its profile drops the label and another profile names it. Delete and recreate the
  broadcast, or restart the daemon, to apply the new profile's label. Creating a
  broadcast whose label is taken fails with `409 key_label_in_use`; two configured profiles
  whose default labels clash (`Foo` and `foo`) stop startup. A saved broadcast whose label is
  taken still resumes, without a key name.
- **Publishing.** While the broadcast is announcing, Outpace signs a pointer to its current
  descriptor and stores it in the BitTorrent DHT ([BEP 44](https://www.bittorrent.org/beps/bep_0044.html)),
  then stores it again every 45 minutes, because DHT nodes drop items after about two hours.
  Each pointer is valid for 2 days and is re-signed once a day. Its sequence number is the
  current Unix time, and always above the last one signed: that one is saved per label as
  `key-name-seq.json` next to the seed, so a restarted or recreated broadcast replaces the older
  pointer even if the clock went back. If the DHT already holds a higher one (the key used on
  another machine, or a lost `key-name-seq.json`), Outpace signs above it and stores it again at
  once. A clock that reads before 2026 is treated as unset: nothing is signed until it is
  right. A put no node acknowledges is retried after 30 seconds, doubling up to 45 minutes. One
  timer per keyed broadcast; nothing else runs. Back up `key-name-seq.json` with the seed.
- **Retrieval.** The DHT holds the pointer only. Viewers fetch the descriptor by its hash from
  your broadcast's peers (outpace broadcasts serve it over the peer wire), or from an
  [open resolver](Resolvers#key-names) that has it. Inbound peer serving must be on, as for any
  broadcast.
- **Relays.** An Outpace [relay](Resolvers#running-a-relay) looks your name up in the DHT
  itself, so its users can play it without reaching the DHT. A relay that lists `records-put`
  also accepts your pointer and descriptor directly
  ([Publishing to a relay](Resolvers#publishing-to-a-relay)); Outpace doesn't push them there
  for you yet.
- **Stopping.** A deleted broadcast's name stops answering once its last pointer expires (at
  most 2 days). A recreated broadcast takes the name over at once.
- **Not in private peer mode** and not while the [outbound proxy](Outbound-Proxy) is active:
  both keep Outpace off the DHT.

`outpace broadcast` prints the name, an `outpace play` command and a native URL. On a running
daemon, `GET /broadcast/<name>/key-name` reports it:

```bash
curl http://127.0.0.1:6878/broadcast/my-channel/key-name
# {"name":"my-channel","key_name":"key:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/my-channel",
#  "route_id":"key:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef~my-channel","publishing":true,"seq":1796083200,
#  "published_at":1796083203,"acknowledged":8,"error":null}
```

`error` is `no_dht_acknowledgement`, `stale_seq`, `seq_conflict` or `put_refused` after a
failed put, `clock_not_set` while the clock reads before 2026, and `seq_exhausted` if the label
ever reaches the largest sequence number (publishing then stops). An unknown broadcast gets
`404 broadcast_not_found`, and one without a key name `404 key_name_not_configured`. The raw-HTTP
`PUT` response also carries `key_name` (`null` without one). Log lines start with `[keyname]`.

## Watching a broadcast

| From | How |
| --- | --- |
| The same daemon | `http://127.0.0.1:6878/streams/ace/<content_id>` or `http://127.0.0.1:6878/streams/ace/ih:<infohash>`. |
| A stock AceStream client or any Outpace daemon | The catalog `acestream://` link, once the broadcast is [registered](#registering-with-the-acestream-catalog). `outpace broadcast` prints it when the id is already saved; otherwise it appears in the log, in the raw-HTTP `PUT` response and in the `POST /broadcast/<name>/register` response. |
| Another Outpace daemon | Set `OUTPACE_BEP9_CONTENT_ID_FALLBACK=1` on that daemon and play the content id, or play the descriptor URL below. |
| Any client that takes a transport-file URL | `http://<host>:6878/broadcast/<name>` serves the descriptor. |

For the same daemon, use the broadcast's descriptor content id or swarm infohash. Append
`.ts` for MPEG-TS or `.m3u8` for HLS. With [AceStream HTTP compatibility](Engine-Camouflage)
enabled, `/ace/getstream?content_id=<content_id>` and `/ace/getstream?infohash=<infohash>` work too.
The daemon reads media from its own broadcast store as soon as the producer publishes it.
If a producer finishes with a short final piece and another producer attaches, local viewers
can still read that final piece in order while it remains in the store.
Local playback works while announcements are still propagating and when inbound peer listening
is disabled, including behind routers without NAT hairpin support. Deleting the broadcast ends
its local playback sessions and (edge) disconnects the inbound peers it was serving, unless a
running stream still uses the same store; a piece already being sent still finishes (see
[Seeding and Peers](Seeding-and-Peers#what-the-limits-dont-do)).

The descriptor-hash `acestream://` link that Outpace prints (labelled Outpace-only when a
catalog link is printed too) uses the descriptor's own hash as its content id. Other Outpace
daemons can only resolve it through the peer-metadata fallback above, because that value
isn't the id the public catalog knows.

How the fallback finds the broadcaster: without bootstrap peers, the receiver asks its lookup
trackers (see `OUTPACE_TRACKERS` above) and, unless an outbound proxy is active, the DHT at the same time, and tries up to four candidate peers
at once as they arrive. The first peer whose descriptor matches the content id wins. The
lookup does not advertise the receiver on the tracker (it announces port 0), because a
receiver has nothing to serve under that key.

## Managing broadcasts

| Request | Effect |
| --- | --- |
| `GET /broadcasts` | Lists every broadcast, ordered by name, as `{"broadcasts":[...]}`. See [Listing broadcasts](#listing-broadcasts). |
| `GET /broadcast/<name>` | The transport descriptor, or `404` before the identity exists. |
| `GET /broadcast/<name>/peers` | The inbound peers connected to this daemon for the broadcast. See [Broadcast peers](#broadcast-peers). |
| `DELETE /broadcast/<name>` | Stops all producers and announcements, and **permanently deletes the identity**, including its saved catalog choice and id. Returns `204` when finished. |
| `POST /broadcast/<name>/register` | Saves the broadcast's [catalog registration](#registering-with-the-acestream-catalog) choice, and starts registering it if the broadcast is announcing (otherwise once it starts announcing). `200` with `catalog_content_id` when known, `202` otherwise. Publishes the descriptor and can't be undone. A browser request whose `Origin` differs from the `Host` it was sent to gets `403 cross_origin`, so a web page can't trigger it; curl and other clients that send no `Origin` are unaffected. |
| `DELETE /broadcast/<name>/source` | Stops only the pull source. The identity stays. |

Errors use `{"error":{"code":"..."}}`:

| Status | Codes |
| --- | --- |
| `400` | `invalid_name`, `invalid_source_config`, `invalid_source_url`, `source_address_blocked` |
| `403` | `cross_origin` (cross-site browser `POST /broadcast/<name>/register`) |
| `404` | `broadcasts_disabled`, `source_not_found`, `broadcast_not_found` |
| `422` | `catalog_disabled_in_private_mode` |
| `409` | `producer_conflict`, `source_conflict`, `broadcast_options_conflict`, `broadcast_stopping`, `key_label_in_use` |
| `413`, `415` | `source_request_too_large`, `source_content_type_required` |
| `500` | `broadcast_persistence_failed`, `broadcast_state_invalid`, `piece_index_exhausted` |
| `503` | `broadcast_service_stopping`, `broadcast_cleanup_timeout` (retry the `DELETE` later) |

**None of these routes require authentication.** Keep the HTTP API on loopback or behind an
authenticating proxy.

### Listing broadcasts

`GET /broadcasts` answers `404 broadcasts_disabled` when broadcasting is off, like the other
broadcast routes. Otherwise each item has the same identity fields `PUT /broadcast/<name>`
returns, plus its state:

```json
{
  "broadcasts": [
    {
      "name": "my-channel",
      "content_id": "0123456789abcdef0123456789abcdef01234567",
      "infohash": "0123456789abcdef0123456789abcdef01234567",
      "catalog_content_id": null,
      "key_name": null,
      "state": "ingesting",
      "ingest": "pull",
      "ingesting_ms": 3600000,
      "source": {"state": "streaming", "attempts": 1, "last_error": null, "retry_in_ms": null},
      "catalog": "pending",
      "peers": 3,
      "ingested": 734003200,
      "ingest_rate": 524288,
      "uploaded": 1468006400,
      "upload_rate": 1048576
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `state` | `ingesting` while a producer is attached, `idle` otherwise (the identity exists but nothing feeds it). A pull source keeps its producer while it waits to retry, so check `source.state` to tell whether data is actually arriving. |
| `ingest` | The active producer: `http_put`, `rtmp`, `srt` or `pull`, or `null` when idle. |
| `ingesting_ms` | How long the active producer has been attached, in milliseconds, or `null` when idle. A producer that reconnects starts over from zero. A pull source counts from when it was attached, through any upstream retries. |
| `source` | The pull source's status, exactly as `GET /broadcast/<name>/source` reports it, or `null` without one. The source URL, its host and any credentials are never shown. |
| `catalog` | `off` (not registering), `pending` (registration chosen, waiting to announce or in progress), `registered` (`catalog_content_id` is set) or `disabled` ([private peer mode](Private-Peer-Mode)). |
| `catalog_content_id`, `key_name` | As in the `PUT /broadcast/<name>` answer: `null` until registered, or without a `key:` name. |
| `peers` | How many inbound peers are connected to this daemon for the broadcast (see below). Choked peers and peers not requesting data count too, until they disconnect. |
| `ingested`, `ingest_rate` | Media bytes received from producers since the daemon loaded the broadcast, and bytes per second. |
| `uploaded`, `upload_rate` | Media bytes served to peers under the infohash or the content id since the daemon loaded the broadcast, including peers that have since disconnected, and bytes per second. |

Rates are measured by the daemon between samples at least a second apart and shared by everyone reading the route: the first read takes a baseline and reports `null`, a read at least a second after the last sample measures since it, and a sooner read repeats the last rate.

Broadcasts that are being deleted are not listed.

### Broadcast peers

Peers download a broadcast by connecting to this daemon's
[inbound peer listener](NAT-and-Port-Mapping), so the list stays empty while inbound serving is
off or unreachable. `GET /broadcast/<name>/peers` lists the connected peers, oldest first,
whether they asked for the broadcast by its infohash or its content id:

```json
{
  "name": "my-channel",
  "peers": [
    {
      "address": "192.0.2.10",
      "client": {"version": "3020000", "platform": "2"},
      "peer_interested": true,
      "am_choking": false,
      "uploaded": 52428800,
      "upload_rate": 262144,
      "connected_ms": 184000
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `address` | The peer's IPv4 address. `null` for IPv6 peers and in [private peer mode](Private-Peer-Mode). Anyone who can reach the API can see it. |
| `client` | The engine version and platform codes from the peer's handshake, as decimal strings, or `null` when it sent none. |
| `peer_interested`, `am_choking` | Whether the peer wants data, and whether this daemon is currently choking it (only a few interested peers are unchoked at a time, see `OUTPACE_MAX_UNCHOKED`). |
| `uploaded`, `upload_rate` | Media bytes sent to the peer, and bytes per second between the last two samples. The first read of a connection takes a baseline and reports `null`; a read at least a second after the last sample measures since it and takes a new one; a sooner read repeats the last rate. Samples are shared by everyone reading the route. |
| `connected_ms` | How long the peer has been connected. |

It answers `404 broadcast_not_found` for an unknown name and `404 broadcasts_disabled` when
broadcasting is off.

## Backups, restarts and rollback

- Back up `<data dir>/broadcasts/` (it contains private signing keys) and keep it private.
- Piece numbers are reserved on disk in blocks of 128. After a restart, the unused part of the
  last block is skipped, so small gaps in numbering are normal.
- **Never restore an old copy of a broadcast's state** while keeping its identity, and never run
  two daemons on one data directory. Either could republish piece numbers that were already
  used.
- To downgrade Outpace while you have an active broadcast, stop it, delete the broadcast, roll
  back, and then create a fresh one.

## Related pages

- [Seeding and Peers](Seeding-and-Peers)
- [NAT and Port Mapping](NAT-and-Port-Mapping)
- [Configuration](Configuration#broadcasting-and-ingest)
- [Deployment](Deployment#upgrades-and-rollback)
