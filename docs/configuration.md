# Configuration reference

Every setting is an `OUTPACE_*` environment variable read once at daemon startup. The
[user wiki](https://github.com/outpace-stream/outpace-engine/wiki/Configuration) groups the same
settings by task with defaults and examples; this page keeps the detailed contract.

Each variable is also a dotted property (`outpace config schema` lists them) that two more
startup layers can set, resolved before any variable is parsed (design:
`docs/superpowers/specs/2026-12-07-runtime-properties-design.md`, section 3):

- `OUTPACE_CONFIG` - path of the engine config file (TOML). `--config PATH` overrides it,
  `--no-config` skips the file, and unset or empty selects `<config dir>/outpace/outpace.toml`
  (`dirs::config_dir()`; `%ProgramData%\outpace\outpace.toml` for the Windows service). A
  missing file is an empty layer. A file that cannot be read, is larger than 4 MiB, is not
  UTF-8 or TOML, has an unknown key or a wrongly typed value fails startup with the key and its
  line, never the value. Values rank below the environment and above the image defaults.
- `OUTPACE_DEFAULTS_FILE` - path of a distribution's image defaults file, same format, ranked
  just above the built-in defaults. The container images set
  `/usr/share/outpace/image-defaults.toml` (HTTP and RTMP binds on `0.0.0.0`, data directory
  `/var/lib/outpace`); the Windows service adds its `%ProgramData%\outpace` data directory to
  this layer. Unlike the config file, a missing defaults file fails startup.
- `--set PATH=VALUE` (repeatable) ranks above the environment.

Every layer is reduced to the environment's text form (booleans `true`/`false`, exact-`1`
switches `1` or unset, lists comma-joined, maps as JSON) and read through
`ace_swarm::config_env`, so all layers share each variable's parser and the merged result is
validated once, exactly as the environment alone was. An environment variable, including a
deprecated alias, hides the file values of its property. With no file, no defaults file and no
`--set`, nothing is installed and reads are the plain process environment.

[Outbound-only private peer mode](private-peer-mode.md) restricts peer traffic to
an exact operator allowlist and disables public discovery and advertising.

Audio normalization settings (`OUTPACE_HLS_AUDIO_NORMALIZE`,
`OUTPACE_LIVE_AUDIO_NORMALIZE`, and `OUTPACE_FFMPEG_PATH`) are documented in
[live audio](live-audio.md). SRT ingest settings (`OUTPACE_SRT_*`) are documented
in [SRT ingest](srt-ingest.md).

Other environment variables parsed by the daemon include:

- `OUTPACE_PRIVATE_PEERS` - unset preserves public mode; a nonempty bounded numeric
  IPv4 endpoint list selects strict outbound-only private mode.
- `OUTPACE_PRIVATE_DESCRIPTORS` - operator-owned local descriptor alias/path JSON
  admitted at startup in private mode; see the guide for file and size limits.

- `OUTPACE_BEP9_CONTENT_ID_FALLBACK` - raw transport-hash BEP-9 fallback for content-id
  resolution after catalog failure, default off. Set to `1` on the receiving daemon or
  standalone `play` process for Outpace broadcast Ace links from another daemon. Applies to
  live and VOD; peer results do not populate the catalog-provenance infohash index.
- `OUTPACE_CATALOG_HOSTS` - ordered, comma-separated `host[:port]` catalog endpoints for
  content-id and infohash catalog lookups (DNS name, IPv4, or IPv6; bracket IPv6 to give a
  port; default port `8081`; at most 8). Unset keeps the four built-in hosts in their order.
  Entries are trimmed; an empty or malformed list, an empty entry or a bad port fails startup
  without echoing the value. Lookups keep the 4-second per-host and 16-second overall limits,
  signing and reply validation, and proxy-side name resolution. Read by the daemon and
  standalone `play`; private mode never contacts the catalog. Search and broadcast catalog
  registration ignore it. The first custom list installed at startup applies to the whole
  process. Restart Outpace to change or remove it. Later runtime instances in the same
  process share the installed list, including instances created with the default config.
- `OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES` - how many live content ids keep their last good
  catalog descriptor under `<OUTPACE_DATA_DIR>/descriptors`, default `64`, `0` disables, at
  most `512`. A saved descriptor is used only when the catalog is unreachable or every host
  gave an unusable reply, never after a rejection or not-found, and a fresh catalog answer
  always replaces it. It takes precedence over the BEP-9 fallback and is off in private mode.
- `OUTPACE_RESOLVERS` - optional open resolvers asked for content ids and infohashes after
  the catalog: comma-separated `https://` URLs (plain `http://` only to loopback), each with
  optional `token-file=`, `token-env=`, `trust=` and `attesters=` options, at most 4. Resolver
  *i* starts *i* seconds after the catalog, or at once if the catalog has failed. Unset keeps
  catalog-only resolution. Setting it in private mode fails startup. Entries may also be
  `file:///path` bundle files with optional `signer=`, `trust=` (default `none` without
  `signer=`) and `attesters=`; bundles
  imported with `outpace descriptors import` (under `<OUTPACE_DATA_DIR>/bundles`) answer as
  one more source after the listed ones. See the Resolvers wiki page.
- `OUTPACE_RESOLVER_ATTESTERS` - trusted resolver attestation keys, comma-separated 64-hex
  ed25519 public keys. A content-id answer from any configured resolver or bundle carrying a valid
  attestation by one of them is accepted, whatever that resolver's `trust=` or `attesters=`.
  Unset trusts no attester, and a `trust=none` resolver is then asked for infohashes only.
- `OUTPACE_RESOLVER_BIND` - resolver relay mode (#614): also serve the open resolver API
  `/v1` on this address, a listener of its own, answering from the catalog and
  `OUTPACE_RESOLVERS`. Unset (default) keeps it off. Any address other than loopback needs
  `OUTPACE_RESOLVER_TOKENS` (comma-separated) or `OUTPACE_RESOLVER_TOKENS_FILE` (one per
  line), or startup fails; once tokens are set they are required on loopback too.
  `OUTPACE_RESOLVER_RATE` (names per minute per token, default `120`, `32`-`100000`),
  `OUTPACE_RESOLVER_CACHE_ENTRIES` (default `1024`, `0`-`16384`, cached under
  `<OUTPACE_DATA_DIR>/resolver-relay`) and `OUTPACE_RESOLVER_ATTESTATION_KEY_FILE` (a 64-hex
  ed25519 seed; the relay then attests its content-id answers) tune it. Refused in private
  mode. See the Resolvers wiki page.
- `OUTPACE_BIND` - HTTP bind address, default `127.0.0.1:6878`. The API has no
  authentication, and `/streams` lists the IP address of every client watching each stream
  ([stream clients](native-api.md#stream-clients)), so anyone who can reach this address can
  see who is watching.
- `OUTPACE_ALLOWED_HOSTS` - extra `Host` names the HTTP API answers, comma-separated: exact
  names, `*.suffix` for subdomains, or `*` to switch the check off. IP literals, `localhost`
  and `*.localhost` always pass, as does `outpace broadcast --public-host` (its port dropped);
  so do single-label names and `.local`/`.lan`/`.internal`/`.home.arpa`/`.localdomain` names
  unless `OUTPACE_HOST_CHECK=strict`. Any other DNS name gets `403` (DNS-rebinding guard, #584).
  Set it when a reverse proxy forwards a public domain as `Host`.
- `OUTPACE_HOST_CHECK` - `default` (unset) or `strict`. The implicit single-label and local-suffix
  names are safe only while the local resolver is honest: a hostile network can push a DHCP
  search domain or answer for those suffixes and rebind them. `strict` stops trusting them,
  leaving IP literals, `localhost`, `*.localhost` and `OUTPACE_ALLOWED_HOSTS` entries. Any other
  value stops startup.
- `OUTPACE_MEDIA_CORS_ORIGINS` - exact browser origins (`http(s)://host[:port]`, comma-separated,
  at most 16) allowed to read the native media routes cross-origin, default unset (no CORS
  headers anywhere). Applies only to `GET`/`HEAD` (and the matching `OPTIONS` preflight) of
  `/streams/<network>/<file>`, `/streams/<network>/<id>/seg/...`, `/vod/...` and
  `/origin-hls/<token>/...` resources; never to JSON, state-changing, `/origin-hls/<token>/cmd`
  or compatibility routes. Wildcards, paths and IPv4-mapped IPv6 hosts stop startup. Unlisted
  and no-`Origin` requests get today's response plus `Vary: Origin` on media `GET`/`HEAD`, so
  shared caches keep CORS and CORS-less copies apart. The Host guard is separate: public names still need
  `OUTPACE_ALLOWED_HOSTS` (#707).
- `OUTPACE_RTMP_BIND` - RTMP ingest bind address, default `127.0.0.1:1935`.
- `OUTPACE_BROADCAST_OPTIONS` - strict named startup profile JSON, default `{}`; at most
  64 names and 262144 UTF-8 bytes. Optional title, bitrate in bytes/second, piece length,
  quality and ordered categories; invalid values fail with `invalid_broadcast_options`.
  Defaults: path name, `8375`, `65536`, `auto`, `["other"]`. No hot reload or profile-only mint.
  See [bounds and immutable resume](native-api.md#broadcast-startup-profiles).
- `OUTPACE_BROADCAST_SOURCES` - startup source JSON map, default `{}`; at most 64 names,
  256 KiB UTF-8, URLs up to 8,192 bytes. Duplicate/unknown fields fail startup. Source timing
  defaults: connect 5s, read 15s, reconnect initial 1s, maximum 30s; see the native API limits.
- `OUTPACE_BROADCAST_KEY_NAMES` - give every broadcast a self-certifying `key:` name, default
  off; strict boolean. Single broadcasts can opt in through a profile's `key_name`/`key_label`
  or `outpace broadcast --key-name`. The ed25519 seed is created owner-only as
  `key-name.ed25519` in the data directory, next to the last published sequence numbers
  (`key-name-seq.json`). Pointers are put into the BitTorrent DHT (BEP 44) and re-put every
  45 minutes. Never runs in private peer mode.
- `OUTPACE_BROADCAST_CATALOG_REGISTER` - opt-in AceStream catalog registration for broadcasts,
  default off; strict boolean. Once a public broadcast is announcing, the daemon asks the
  catalog whether its descriptor is known and uploads it if not, so the catalog-assigned
  `acestream://` id plays on stock clients. This publishes the transport descriptor (trackers
  and public key) to the catalog operator, with no unregister call. Failures retry with
  exponential backoff from 30 seconds up to 30 minutes. Never runs in private peer mode. The raw
  `PUT /broadcast/<name>` response reports `catalog_content_id`, `null` until registration
  succeeds.
- `OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE` - independent operator-only source address
  opt-in; only exact `1` enables it, default off. It cannot be set in an API request.
- `OUTPACE_DATA_DIR` - persistent identity/cache root, default platform data dir
  plus `outpace`.
- `OUTPACE_PEER_LISTEN` - inbound peer listener bind, default `0.0.0.0:8621`.
- `OUTPACE_SEED_STORE_BYTES` - byte budget for retained piece data (sizes both cache backends),
  default `134217728` (128 MiB). A hard safety cap; on a live stream
  `OUTPACE_SEED_RETENTION_SECS` is the primary limiter.
- `OUTPACE_SEED_RETENTION_SECS` - age bound (seconds) for a live reseed store, default `45`:
  retain roughly this much recent downloaded data for reseeding instead of filling
  `OUTPACE_SEED_STORE_BYTES`, so RAM tracks bitrate rather than always growing to the byte cap.
  `0` disables the age bound (byte-only, the pre-0.2 behavior). VOD stores are always byte-only.
- `OUTPACE_CACHE_TYPE` - where the seed store keeps piece data: `memory` (default) or `disk`.
  `disk` trades RAM for capacity, mirroring Acestream's disk-cache option.
- `OUTPACE_CACHE_DIR` - root dir for disk-mode piece files (one subdir per served stream; see
  below), default `<data_dir>/cache`. Only used when `OUTPACE_CACHE_TYPE=disk`. Startup wipes
  this directory only when it is empty or already contains a regular `.outpace-cache` sentinel
  file (written automatically on first successful disk-cache start). A symlink is not accepted
  as a sentinel. An unmarked non-empty path is refused rather than deleted. The recent peer
  hints (`recent-peers-v1`) are put back after the wipe, except in private peer mode.
- `OUTPACE_VOD_DISK_RESERVE_BYTES` - free space (bytes) a disk-mode VOD start must leave on the
  `OUTPACE_CACHE_DIR` filesystem, default `268435456` (256 MiB). The start needs
  `min(file size, OUTPACE_SEED_STORE_BYTES)` minus bytes already cached, plus the larger of this
  reserve and 5% of that; otherwise it fails with `507` `no_space`. One free-space query per
  VOD start; an unknown free space allows the start. Memory mode skips the check.
- `OUTPACE_PREFETCH_PIECES` - optional exact number of pieces behind the live edge to start at.
  When unset, Outpace derives the depth from the startup target and advertised bitrate, falling
  back to `32` pieces when the bitrate is unavailable.
- `OUTPACE_SKIP_REPEATS` - leave out live video that the emitter sends a second time, default `1`.
  Only exact copies of the last 60 seconds are left out. `0` passes them on to the player.
- `OUTPACE_SESSION_BUFFER` - per-client fan-out channel depth, default `256`;
  must be at least `1`.
- `OUTPACE_PREBUFFER_MS` - target server-resident live startup queue duration, default `30000`.
  The server intentionally waits before sending the first media so clients begin with more
  tolerance for swarm jitter. `0` disables startup prebuffering and preserves the previous
  immediate-release behavior.
- `OUTPACE_PREBUFFER_BYTES` - hard byte ceiling for the startup queue, default `134217728`
  (128 MiB). Reaching it releases the available media early instead of exceeding the reservoir
  budget. Queue metadata and the rest of the daemon add memory overhead beyond this payload cap.
- `OUTPACE_PREBUFFER_TIMEOUT_MS` - deadline after the first media byte for reaching the
  target duration, default `15000`. It is absolute: a source gap or clock reset discards the
  queued media but does not restart the deadline. On expiry, Outpace degrades gracefully by
  releasing the available queue; it does not turn a short advertised live window into a playback
  failure.
- `OUTPACE_REQUEST_TIMEOUT_MS` - per-piece request timeout before re-requesting or skipping an
  evicted gap, default `1500`; must be lower than `OUTPACE_STALE_UPSTREAM_TIMEOUT_MS`. It counts
  silence per piece: a new chunk of a piece keeps the peer that holds it from being asked again
  for that piece and for the pieces above it that it holds, for one timeout after the chunk. It
  does not protect the pieces below that chunk. A live
  player drains in realtime, so raising this leaves a stuck piece to be healed by the much slower
  `OUTPACE_STALE_UPSTREAM_TIMEOUT_MS` pool teardown instead, which is a visible playback gap.
- `OUTPACE_STALE_UPSTREAM_TIMEOUT_MS` - whole-upstream no-progress timeout before reconnecting,
  default `12000`. After first output, output and new chunks from peers working on their assigned pieces
  count as progress. Unsolicited chunks do not restart this timer.
  Before first output, a new chunk does not extend the first-output deadline.
- `OUTPACE_REQUEST_CHECK_INTERVAL_MS` - request timeout sweep interval, default `1000`; must be
  lower than or equal to `OUTPACE_REQUEST_TIMEOUT_MS`.
- `OUTPACE_MAX_ACTIVE_UPSTREAMS` - active upstream peer cap for one live follower, default `4`;
  max `256`. A full pool replaces at most one upstream lagging behind the corroborated live
  head per 10 s (backing off to 320 s), and holds the freed slot up to 15 s for a fresher peer (#601).
- `OUTPACE_MAX_PARALLEL_CONNECT` - peer connect race batch size, default `12`; max `1024`.
- `OUTPACE_MAX_PIECE_ADVANCE` - max pieces scheduled in one forward step, default `256`;
  max `16384`.
- `OUTPACE_MAX_REASM_PIECES_AHEAD` - max pieces accepted ahead of the emit cursor, default `512`;
  must be at least `OUTPACE_MAX_PIECE_ADVANCE`, max `65536`.
- `OUTPACE_HLS_SEGMENT_PACKETS` - hard MPEG-TS packet ceiling per HLS segment and packet-count
  fallback for streams without usable PCR, default `65536` (about 12.3 MB). This is a
  memory-safety bound, not the primary cut mechanism: segments normally cut on a keyframe once
  the target duration elapses, so the ceiling must comfortably hold one target-duration segment
  of a peaky high-bitrate stream (a 2160p HEVC GOP can burst well past its average).
- `OUTPACE_HLS_WINDOW_SEGMENTS` - retained HLS live window size, default `8`.
- `OUTPACE_HLS_SEGMENT_DURATION_MS` - requested PCR-timed HLS segment duration, default `5000`.
- `OUTPACE_HLS_STARTUP_SEGMENTS` - completed segments retained before a new HLS playlist request
  becomes ready, default `6`. `0` is accepted as a compatibility setting and behaves as `1`.
- `OUTPACE_HLS_STARTUP_TIMEOUT_MS` - maximum HLS playlist startup wait, default `45000`; must be
  at least `OUTPACE_HLS_SEGMENT_DURATION_MS`. If the startup segment count is not reached, the
  request returns a retryable HTTP `503` at the deadline.
- `OUTPACE_HISTORY_SECONDS` - retained live-HLS replay (timeshift) span, default `0` (disabled),
  max `3600`. Active native HLS packagers retain history, and with `OUTPACE_MANAGED_HLS=1` so do
  eligible managed origin-HLS TS viewers. It is in-memory, ends with its packager or viewer, and is
  not a persistent or UTC-indexed archive. Retention obeys elapsed time,
  accepted media duration, both byte budgets and a 4096-segment cap; the first limit wins.
- `OUTPACE_HISTORY_BYTES` - retained-history backing-allocation budget per HLS source, default
  `134217728` (128 MiB). Must be at least `188` and within the target's safe in-memory pool
  limit. At 8 Mbit/s, 128 MiB holds roughly two minutes.
- `OUTPACE_HISTORY_TOTAL_BYTES` - retained-history budget shared by all HLS sources and managed
  origin viewers, default
  `268435456` (256 MiB). Must be at least `OUTPACE_HISTORY_BYTES`. This bounds history only, not
  total process memory. See [timeshift](timeshift.md) for the per-viewer seek and
  return-to-live controls.
- `OUTPACE_MAX_UNCHOKED` - stable desired unchokes per exact served key, default `8` (U).
  For I interested peers, the coordinator selects `min(I, U + 1)` desired states in
  interest-entry order, with one rotating tail peer on nominal 10-second ticks. `0` still
  selects one optimistic peer. Watch updates and pending writes make this a desired selection,
  not an instantaneous wire-visible bound. Metadata replies bypass Interested/Unchoke.
- `OUTPACE_SEED_TTL_SECS` - idle-TTL (seconds, default 300; 0 disables) after which an *ownerless*
  seed-registry entry (one with no live producer lease) is force-evicted by the reaper. A backstop
  only: normal teardown rides the lease drop, and entries held by a live producer or a broadcast
  are never reaped. This TTL limits registry lifetime, not connection lifetime.
- `OUTPACE_MAX_INBOUND` - retained inbound connection limit, default `64` (G); `0` acts as `1`.
  Unidentified/incomplete handshakes consume this capacity too. Excess accepted sockets close
  immediately without queuing behind retained connections.
- `OUTPACE_MAX_INBOUND_PER_STREAM` - admitted connections per canonical stream, default `16`
  (N), serialized in Config as `max_inbound_per_stream`. Broadcast media and metadata aliases
  share this allowance, including idle, uninterested, choked and metadata-only connections.
  At defaults the 17th combined admission closes before a handshake response. `0` restores
  global-only admission and preserves U; positive N greater than G is valid and redundant for
  occupancy. Empty, negative, malformed, overflow and non-Unicode environment values fail
  startup; absence retains 16. Changes require restart/recreation. For rollback set
  `OUTPACE_MAX_INBOUND_PER_STREAM=0`; Compose requires an explicit service environment override,
  shown in [deployment.md](deployment.md), rather than `.env` interpolation alone.
- `OUTPACE_SUPPORT_SOURCES` - opt-in bounded JSON declarations for autonomous public live
  support. Unset is off; shares provider admission with playback and creates no viewers.
  See [support operation](support-operation.md) for controls and cleanup semantics.
- `OUTPACE_METRICS` - serves Prometheus text metrics at `GET /metrics` on the HTTP bind,
  default off; strict boolean. Off, `/metrics` returns `404`. See the
  [route reference](native-api.md#http-routes).
- `OUTPACE_SEED_DEBUG` - when present with any value (even empty), logs every inbound seeding
  message as `[seed-session]` lines. Very verbose; diagnostics only. Unlike the boolean gates,
  `0` does not turn it off: unset it instead.
- `OUTPACE_ENABLE_SEEDING` (default: on) - reciprocal upload gate over outbound leech
  connections (answering peers' chunk requests); strict boolean. Self-announce is gated on
  `OUTPACE_ENABLE_INBOUND`. Outbound reciprocal serving is outside the inbound
  admission/coordinator budgets.
- `OUTPACE_ENABLE_INBOUND` (default: on) - inbound peer serving (S2) gate. On by default,
  intentionally matching the Acestream engine's out-of-the-box behavior: a full P2P participant
  that binds its peer port (`OUTPACE_PEER_LISTEN`), accepts inbound peers, seeds, and
  self-announces to trackers + DHT. Only the HTTP API (`OUTPACE_BIND`) stays on localhost by
  default; the exposed surface is the peer port, as with Acestream. Set
  `OUTPACE_ENABLE_INBOUND=0` for a pure-leecher deployment (no inbound listener, no seeder
  self-announce).
- `OUTPACE_ADOPT_INBOUND` (default: off) - strict boolean. With inbound serving on, a live
  stream that is already sending media can also download from one inbound TCP peer whose
  `mi.max_piece` is at or past the stream's floor, while it has a free upstream slot. Peers it
  does not take are served by the seeder unchanged. An address whose adopted connection a
  stream dropped is served by the seeder for two minutes before it can be adopted again. See
  the wiki's Seeding-and-Peers page.
- `OUTPACE_ENABLE_PORT_MAPPING` - best-effort UPnP/NAT-PMP mapping for the inbound TCP peer
  listener, default off. Use only when the process owns the host/LAN-facing network address;
  normal bridge-mode containers should use a manual router-to-Docker-host TCP forward.
- `OUTPACE_PORT_MAP_BACKEND` - `auto`, `upnp`, `natpmp`, or `none`; default `auto`.
- `OUTPACE_PORT_MAP_EXTERNAL_PORT` - optional external TCP port requested from the gateway.
- `OUTPACE_PROXY` - optional SOCKS5 proxy endpoint, `socks5://[user:password@]host:port`
  (`socks5h://` is accepted as the same thing; both resolve target names at the proxy). An IPv6
  host is bracketed; port must be nonzero; credentials are percent-decoded and each must be
  1-255 bytes; no path, query or fragment. Unset or empty means no proxy. Invalid values fail
  startup without echoing the value, and the endpoint is never logged with its credentials.
  Credentials sent to a non-loopback proxy travel unencrypted and are warned about at startup.
  Setting it while `OUTPACE_PROXY_MODE` is `off` logs that it is unused.
- `OUTPACE_PROXY_MODE` - `off` (default), `on` or `fallback`; unset or empty means `off`, other
  values fail startup. `on` and `fallback` require `OUTPACE_PROXY`. `on` proxies outgoing peer
  connections, UDP tracker announces (SOCKS5 `UDP ASSOCIATE`, turned off if the proxy refuses
  it) and catalog/search requests from the start, and turns inbound serving and port mapping off;
  an explicit `OUTPACE_ENABLE_INBOUND=1` or `OUTPACE_ENABLE_PORT_MAPPING=1` is a startup
  conflict, and `outpace broadcast` refuses to run. `fallback` stays direct until a live start
  finds no peers or none connects within 10 seconds, then proxies every later peer,
  tracker, catalog and search connection engine-wide until restart; connections already open
  stay direct. Transport-file URLs, HLS origins and broadcast pull sources are never proxied.
  While the proxy is active the DHT is off, the advertised listen port is `0` and there is no
  self-announce. `GET /network-policy` reports the mode and current path, never the endpoint.
- `OUTPACE_MANAGED_HLS` - serve descriptors that resolve to an HTTP(S) HLS origin through a
  bounded local relay, default off. Accepts exactly `1`, `true`, `0`, or `false`; anything
  else fails startup. Off, playback routes redirect the player straight to the origin. On,
  the daemon itself fetches origin playlists and media (public destinations only, with DNS
  pinning, deadlines and byte limits). With `OUTPACE_HISTORY_SECONDS` also set, qualifying TS
  origins gain bounded replay. See [origin HLS](native-api.md#origin-hls).
- `OUTPACE_HLS_AS_TS` - serve descriptors that resolve to an HTTP(S) HLS origin from
  `/ace/getstream` as one MPEG-TS body, default off. Accepts exactly `1`, `true`, `0`, or
  `false`; anything else fails startup. Only `getstream` changes: there it takes precedence
  over `OUTPACE_MANAGED_HLS`, and every other route keeps the handoff or relay. On, the daemon
  fetches origin playlists and segments itself under the same public-destination policy as
  the relay. See [HLS-as-TS](native-api.md#hls-as-ts).
- `OUTPACE_ENABLE_CAST` - adds the `/cast/*` routes for DLNA/UPnP media renderers, default
  off; strict boolean. Off, those paths return `404`. Discovery runs only when
  `GET /cast/targets` asks for it and is cached for 60 seconds (`?refresh=1` searches again);
  there is no background discovery. `play` needs an `OUTPACE_BIND` the renderer can reach: a
  loopback bind fails with `409` `loopback_bind`. See the [cast routes](native-api.md#casting).
- `OUTPACE_ACE_COMPAT` - enables the supported Ace HTTP subset, default on. Accepts
  exactly `1`, `true`, `0`, or `false`. A present value takes precedence over the legacy
  alias, including `0`/`false`; an empty, malformed, or non-Unicode selected value fails
  startup. Set `0` to disable compatibility routes. The default was off up to 1.2.1.
- `OUTPACE_EXPERIMENTAL_ACE_COMPAT` - deprecated fallback, parsed only when
  `OUTPACE_ACE_COMPAT` is unset, with the same strict boolean rules. Rename it to
  `OUTPACE_ACE_COMPAT` when migrating; an unused invalid alias is ignored.
- `OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS` - wait for the first output chunk on a direct raw
  live TS `GET /ace/getstream` after opening or joining the source. Accepts an integer from
  `0` to `600000` milliseconds. The default `0` disables the wait. Timeout or EOF before
  output returns `503` with `Retry-After: 1`. See [direct TS startup](wiki/Playing-Streams.md#direct-ts-startup).
- `OUTPACE_COMPAT_ACESTREAM_SERVICES` - enables `GET /search` and its external stream-name index
  requests, default off; strict boolean. Independent of `OUTPACE_ACE_COMPAT`. Enabling it in
  private peer mode fails startup. Queries and the server address are exposed to the external
  plain-HTTP search service; see [stream search](native-api.md#stream-search).
- `OUTPACE_ACESTREAM_IDENTITY` - present one official Linux AceStream engine profile to peers,
  trackers, search, catalog and UPnP, default off; strict boolean. Off, the
  `OUTPACE_ACESTREAM_IDENTITY_*` overrides below are not read at all. On, every override is
  validated at startup and a bad value fails startup naming the variable; non-Unicode values
  are errors.
- `OUTPACE_ACESTREAM_IDENTITY_VERSION` - claimed engine version, default `3.2.11`. Exactly
  `X.Y.Z` with one- or two-digit parts, `X` 1-9 and `Y`/`Z` 0-99; the numeric code is
  `X*1000000 + Y*10000 + Z*100`. Used by handshakes, search, catalog and the default User-Agent.
- `OUTPACE_ACESTREAM_IDENTITY_PLATFORM` - claimed platform, default `linux`; only `linux` is
  accepted.
- `OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID` - 40-hex device id (case-insensitive). When unset, a
  random id is generated once and persisted as 20 raw bytes in
  `<OUTPACE_DATA_DIR>/acestream-device-id` (mode `0600` on Unix); a file of the wrong length
  fails startup instead of being replaced.
- `OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY` - 40-hex hardware key (case-insensitive). Default is
  derived the way the official engine does on Linux, from `MemTotal` in `/proc/meminfo`; hosts
  where that cannot be read must set it or startup fails.
- `OUTPACE_ACESTREAM_IDENTITY_ASN` / `OUTPACE_ACESTREAM_IDENTITY_COUNTRY` - autonomous system
  number (positive 32-bit integer, optional `AS`/`as` prefix) and ISO 3166 alpha-2 country (two
  ASCII letters, case-insensitive). Set both or neither: one alone fails startup. With both set
  the location lookup is skipped; otherwise, once two distinct peers echo the same globally
  routable address, one bounded RIPEstat lookup fills them in. It runs at most once per process: a failure
  (timeout, error status or unusable answer) leaves both unset and is not retried. It is not
  scheduled while a proxy is active, but a lookup already scheduled when `fallback` engages
  still goes direct.
- `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT` - the one User-Agent every outbound HTTP request
  sends while camouflage is on, default the engine's fixed User-Agent for the claimed version.
  1-256 bytes of printable ASCII. Without camouflage every outbound request sends
  `outpace/<version>`.
- `OUTPACE_ACE_PEERS` - comma-separated bootstrap peer list for the live path.
- `OUTPACE_TRACKERS` - comma-separated `scheme://…` (typically `udp://host:port/announce`)
  tracker URLs minted into fresh broadcast descriptors for every producer path. Self-announce
  uses that stored list for both keys on resume; process changes affect future identities only,
  and empty stored lists remain empty.
  When set (non-empty after trimming) it fully replaces the built-in public default
  (`udp://t1.torrentstream.org:2710/announce`); unset leaves that default in place. Entries with
  no `scheme://` prefix (or longer than 256 bytes) are dropped with a warning, and the list is
  clamped to 64 entries. Note Outpace only **self-announces** to lowercase `udp://` trackers;
  entries with any other scheme are kept in the minted descriptor for other clients but warned
  about, since Outpace itself never announces there. Use this to point a broadcast at a
  private/local tracker (announcing to a private-address tracker also requires the non-global
  tracker allowance, tracked separately).
- `OUTPACE_TRACKER_ALLOW_NON_GLOBAL` - set to `1` to allow announcing to trackers that resolve
  to non-globally-routable addresses (private/LAN/loopback/link-local/multicast, shared
  `100.64.0.0/10` addresses such as Tailscale's, and other reserved ranges). Default deny;
  the SSRF guard on tracker destinations stays closed for normal use. Opt in only for controlled
  self-hosted or offline/test swarms on a trusted network. Scoped to tracker traffic and the
  peers trackers return: without it, a private, CGNAT, loopback or reserved peer address in a
  tracker's answer is dropped. One exception needs no opt-in: a tracker *name* may resolve to
  `198.18.0.0/15`, the range that "fake IP" proxies answer lookups from. A tracker URL that
  spells out such an address, and peers in that range, stay refused.
- `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT` - set to `1` to allow fetching a transport descriptor
  file from a private/LAN/loopback host. Default deny; this relaxes the SSRF guard on the
  transport-file fetch **specifically** (not peer or tracker traffic), and even when enabled it
  still blocks link-local (e.g. the `169.254.169.254` cloud-metadata endpoint), unspecified,
  multicast, broadcast, and documentation ranges. Opt in only for controlled self-hosted / LAN
  swarms. If that transport file also points at a private *tracker*, announcing to it
  additionally needs `OUTPACE_TRACKER_ALLOW_NON_GLOBAL`.

These two `*_ALLOW_NON_GLOBAL*` knobs enable on the exact string `1` only (unlike the general
boolean gates below, `true` does **not** enable them).

Boolean gates accept exactly `1`, `true`, `0`, or `false`; other values are configuration errors
rather than silently disabling a feature.

Inbound admission grants no bandwidth/equal-share or class reservation guarantee; metadata-only
clients can fill a stream's allowance. DELETE removes registry/producer ownership, while existing
connections retain data and coordinator Arcs; their old coordinators stop receiving registry
rotations. Aborting only the listener leaves detached handlers running. The serve loop's 250 ms
polling can cancel reads and their inner timeouts, so those per-operation timeouts do not establish
a whole-session idle deadline. See [shared seeding](protocol/shared-seeding.md) for the
admission, coordination and lifetime boundaries.

The disk cache is **ephemeral**: a dedicated cache directory is cleared when a store is created and
never reloaded across restarts (live piece data goes stale), which also avoids serving
evicted-stale pieces. Disk I/O is currently synchronous. The first disk-cache start writes a
`.outpace-cache` sentinel so later wipes can distinguish a dedicated cache from an accidental
operator path. An existing non-empty cache without that regular sentinel file fails startup
instead of being deleted; use an empty directory or create the file only after verifying that
all existing contents may be deleted.

Disk mode never silently converts `OUTPACE_SEED_STORE_BYTES` into an equal per-stream RAM
allocation. An invalid/unwritable cache root fails daemon startup. If a new per-stream directory
cannot be created later (for example after a permission change), Outpace logs an escalating
`disk store creation failure #N` error and keeps playback running with **zero piece retention** for
that stream: no memory cache fallback is allocated, and reciprocal/inbound seeding has no retained
pieces to serve. This favors the operator's RAM bound over transient seeding capacity.

In disk mode each served stream keeps its pieces under
`<OUTPACE_CACHE_DIR>/<infohash_hex>-<generation>` (a process-unique suffix per store instance).
The directory is removed automatically when the stream is torn down (leech consumer disconnects,
broadcast `DELETE`, or process exit), and a dedicated cache root is wiped on startup only if it
is empty or contains `.outpace-cache`, so no per-stream directories accumulate.

Variables named `OUTPACE_TEST_*`, `OUTPACE_RUN_*` or `OUTPACE_DHT_COMPARE_*`, and
`OUTPACE_CAST_LIVE`, belong to the test suite and harnesses and do nothing in normal operation.
`tools/docs/check_reference.py` checks that every other `OUTPACE_*` name the daemon source
reads is documented on this page or in a page it delegates to.

## Provider session admission

Provider admission is unlimited by default. Set `OUTPACE_MAX_SESSIONS=8` for
an opt-in daemon-wide cap; unset or `0` keeps it unlimited. Negative, malformed
or overflowing values fail startup. Pending live opens and VOD resolutions count
alongside retained resources. Direct TS and HLS viewers of one live source share
one slot; cached VOD content and all of its ranges share one slot. Existing
same-key viewers can join at capacity. Metadata-only negotiation can succeed
before later playback admission fails.

New resources at capacity receive HTTP 503 with `Retry-After: 1`; compatibility
JSON start errors retain the response/error envelope. Native stream status and
service `get_status` expose numeric `occupied_sessions` and `max_sessions`
(`null` for unlimited), without changing `active_sessions`. Occupancy includes
pending work and retained owners after stop or cache expiry. Pump abort is
asynchronous: reuse is possible only after actual source destruction, and VOD
ranges retain their content owner until the last range is dropped. This limits
provider ownership, not RSS or exact socket counts during asynchronous cleanup.
There is no separate aggregate seed-store byte budget. CLI `outpace play` is
unaffected.
