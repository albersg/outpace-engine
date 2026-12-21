# Runtime properties: dotted settings, config file, hot reload

Date: 2026-12-07. Status: draft for maintainer review. Epic: #750. This document is the design
step the epic asks for; it changes no code.

## Intent

Today every engine setting is an `OUTPACE_*` environment variable read once by
`runtime::config_from_env` (plus a few read later, straight from the process environment, by
`ace-swarm`). Changing anything means restarting the daemon, or recreating the container. The
epic replaces this with a property system:

- every setting is a typed **property** with a dotted path grouped by scope;
- startup sources, lowest to highest precedence: built-in defaults, an engine **config file**,
  `OUTPACE_*` environment variables (kept, unchanged), and **CLI overrides** (`--set path=value`);
- an **HTTP API** to read properties (bulk, by prefix), set them (bulk, validated atomically),
  read defaults, save the effective values to the config file, and reload the engine in place;
- **hot reload**: a property applies immediately wherever the owning subsystem can take it live,
  and is otherwise reported as pending until a reload (or, for a few, a restart).

Maintainer decision, restated plainly because the docs must say it plainly: **the write routes
are protected only by the same cross-origin guard as the other mutating routes. There is no admin
token. Anyone who can reach the HTTP API can reconfigure the engine, including its network
exposure** (which addresses it listens on, which Host names it answers, whether it accepts
inbound peers, whether it pulls from private-network URLs, whether it publishes broadcasts to the
public catalog). Section 4.6 lists the consequences and the one limit this design proposes.

## Goals and non-goals

Goals:

1. One registry that describes every setting once: path, env var, type, unit, default,
   validation, apply class, secrecy. Env parsing, file parsing, CLI parsing, the HTTP API, the
   reference docs and the docs checker all derive from it.
2. No behavior change for an operator who keeps using env vars: same names, same accepted values
   (including the "exact `1`" switches and the presence-only `OUTPACE_SEED_DEBUG`), same defaults,
   same strict startup validation.
3. Zero cost on hot paths (CLAUDE.md "Performance & Efficiency"): no property lookup per chunk,
   per piece, or per packet.
4. A reload that fails never leaves the engine unreachable.

Non-goals:

- An admin token, users or roles (maintainer decision).
- Watching the config file for changes (no new background loop; reload is explicit).
- A process restart route. Restart-class properties are saved and reported; the supervisor
  (systemd, Docker, the Windows service manager) restarts the process.
- Per-broadcast or per-stream property overrides. Broadcast profiles keep their own format
  (`broadcast.options`).
- Changing any default. This design only changes where values may come from.

## 1. The property tree

### 1.1 Scopes

| Scope | Owns |
| --- | --- |
| `engine.*` | Process-wide state: data directory, admission limit. |
| `http.*` | The HTTP API listener and its request guards. |
| `compat.*` | The AceStream-compatible HTTP subset and external search. |
| `identity.*` | The opt-in AceStream engine identity (camouflage). |
| `stream.*` | Live and VOD playback sessions: fan-out, startup buffering, live recovery, HLS output, timeshift, audio conversion, origin HLS handling. |
| `peer.*` | The peer-protocol listener, seeding, inbound admission and NAT port mapping. |
| `store.*` | Seed stores, the disk cache and the VOD free-space reserve. |
| `discovery.*` | How content is found: trackers, bootstrap peers, catalog hosts, resolvers, fallbacks, and the non-global-address opt-ins of the discovery path. |
| `relay.*` | Resolver relay mode (its own listener). |
| `broadcast.*` | Broadcasting: ingest listeners (`broadcast.ingest.*`), pull sources, profiles, catalog registration, key names. |
| `support.*` | Autonomous support sources. |
| `cast.*` | DLNA/UPnP casting. |
| `proxy.*` | The outbound SOCKS5 proxy. |
| `private.*` | Private peer mode. |
| `diagnostics.*` | Metrics endpoint and debug logging. |

On the maintainer's examples: `broadcast.ingest.*` is used as given. `broadcast.hls.*` and
`broadcast.performance.*` are not, because in the code the HLS packager
(`StreamManager`, `HlsConfig`) and the live recovery policy (`LiveRecoveryConfig`, handed to
`AceProvider`) serve **every** live stream, played or broadcast; placing them under `broadcast.`
would tell an operator that playback is unaffected. They live at `stream.hls.*` and
`stream.recovery.*`. If the maintainer prefers the `broadcast.` spelling anyway, it is a rename in
the registry and nothing else in this design changes (maintainer decision D1).

### 1.2 Apply classes

| Class | Meaning |
| --- | --- |
| `live` | Takes effect when the `PATCH` returns, with no reload. The **effect** note says what it reaches: `now` (every later request, accept, tick or check, including those of running sessions) or `new <thing>` (running sessions, packagers, stores or broadcasts keep the value they started with; every later one gets the new value). |
| `reload` | Accepted and stored, reported as pending, applied by `POST /engine/reload`. The **unit** says which part is rebuilt (section 5.3); a unit never touches parts it does not own. |
| `restart` | Accepted and stored (so it can be saved), reported as pending, applied only at the next process start. |

A property is `restart` only when the value is installed into process-global state that the
rest of the process relies on never changing, and when changing it mid-process would break a
guarantee the docs make. There are four such groups, justified in section 1.4, plus
`store.cache.*`, which is `restart` by maintainer decision so a reload never stops every session.

### 1.3 Flags

- **secret**: the value is never returned by a read, never written to a log, and never copied
  from env or CLI into the config file (section 2.4).
- **local-access**: the property names a local file, directory or executable, or makes the engine
  read other environment variables or local files. It is settable through the HTTP API like every
  other property (maintainer decision D2, section 9); the flag only marks it for the exposure
  warning in section 4.6, the Properties wiki page and `GET /properties` metadata
  (`"local_access": true`), so operators can see which writes amount to running things as the
  engine's user.

### 1.4 Rows

One row per `OUTPACE_*` setting the daemon reads, enumerated from the non-test sources
(`runtime::config_from_env`, `srt::config`, `outbound_proxy`, `resolvers`, `relay::settings`,
`engine_identity` / `ace_swarm::engine_profile`, `ace_swarm::discover`, `ace_swarm::resolve`,
`ace_swarm::seed`), not only from the wiki. Test and harness families (`OUTPACE_TEST_*`,
`OUTPACE_RUN_*`, `OUTPACE_DHT_COMPARE_*`, `OUTPACE_CAST_LIVE`) and the Compose-only variables
(`OUTPACE_IMAGE`, `OUTPACE_HTTP_HOST`, `OUTPACE_HTTP_PORT`, `OUTPACE_RTMP_HOST`,
`OUTPACE_RTMP_PORT`) are not engine settings and get no property. `Config::networks` has no env
var today and stays internal.

Defaults are the built-in defaults from `Config::default()` and the sub-config defaults; "image"
gives the container image's value where it differs (`Dockerfile`, `Dockerfile.release`), and
"service" the Windows service's. "Pool limit" is `safe_in_memory_pool_limit` (a quarter of the
target's largest object, capped at 8 GiB). Types: `bool`, `uint` (unsigned integer), `addr`
(numeric socket address), `path` (any OS path bytes), `string`, `enum`, `list<T>`, `map`.

#### engine

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `engine.data_dir` | `OUTPACE_DATA_DIR` | path | platform data dir + `outpace`; image `/var/lib/outpace`; service `%ProgramData%\outpace` | created at startup; must not equal or sit inside `store.cache.dir` | restart | local-access |
| `engine.max_sessions` | `OUTPACE_MAX_SESSIONS` | uint (sources) | `0` (unlimited) | non-negative integer | live (now: next admission; running sessions are never evicted) | |

`engine.data_dir` is `restart`: it holds `identity.seed` (loaded into the `Arc<Identity>` every
provider, broadcast and listener shares), the persisted broadcast identities and piece-index
reservations that `BroadcastRegistry::reload_persisted` rebuilds, the key-name seed, the
AceStream device id, the descriptor fallback store, the relay cache and imported resolver
bundles. On the Windows service it is also the directory whose ACL is verified and pinned
(`win_acl::ensure_private_dir`) for the life of the service. Moving it mid-process would change
the node identity under running sessions; that is a different engine, which is what a restart is.

#### http

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `http.bind` | `OUTPACE_BIND` | addr | `127.0.0.1:6878`; image `0.0.0.0:6878` | numeric IP and port | reload (`http`) | |
| `http.allowed_hosts` | `OUTPACE_ALLOWED_HOSTS` | list\<string\> | `[]` | at most 64 entries; host names up to 253 bytes; `*.suffix`; `*` disables the check | live (now) | |
| `http.host_check` | `OUTPACE_HOST_CHECK` | enum `default`, `strict` | `default` | one of the two | live (now) | |
| `http.media_cors_origins` | `OUTPACE_MEDIA_CORS_ORIGINS` | list\<string\> | `[]` | at most 16 exact `scheme://host[:port]` origins | live (now) | |

`http.bind` is `reload`: the `TcpListener` is bound once in `serve_http_inner` and owned by the
axum serve future; the cast service also captures the bound address (`set_http_bind`).

#### compat

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `compat.enabled` | `OUTPACE_ACE_COMPAT`, deprecated alias `OUTPACE_EXPERIMENTAL_ACE_COMPAT` (used only when the first is unset) | bool | `true` | strict boolean | live (now: route answers `404` while off; compat sessions already playing continue) | |
| `compat.ts_startup_timeout_ms` | `OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS` | uint (ms) | `0` (off) | `0` to `600000` | live (new requests) | |
| `compat.search.enabled` | `OUTPACE_COMPAT_ACESTREAM_SERVICES` | bool | `false` | conflicts with private mode | live (now) | |

#### identity

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `identity.acestream.enabled` | `OUTPACE_ACESTREAM_IDENTITY` | bool | `false` | strict boolean | restart | |
| `identity.acestream.version` | `OUTPACE_ACESTREAM_IDENTITY_VERSION` | string | `3.2.11` | `X.Y.Z` | restart | |
| `identity.acestream.platform` | `OUTPACE_ACESTREAM_IDENTITY_PLATFORM` | enum | `linux` | only `linux` | restart | |
| `identity.acestream.device_id` | `OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID` | string (40 hex) | random, saved in the data dir | 40 hex digits | restart | secret |
| `identity.acestream.hardware_key` | `OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY` | string (40 hex) | derived from this host | 40 hex; required where memory size cannot be read | restart | secret |
| `identity.acestream.asn` | `OUTPACE_ACESTREAM_IDENTITY_ASN` | string | looked up | set together with `country` | restart | |
| `identity.acestream.country` | `OUTPACE_ACESTREAM_IDENTITY_COUNTRY` | string | looked up | ISO country code; set together with `asn` | restart | |
| `identity.acestream.user_agent` | `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT` | string | engine UA | non-empty | restart | secret |

`identity.*` is `restart`: `engine_identity::apply` installs it into
`ace_swarm::engine_profile::IDENTITY`, a `OnceLock` read by handshakes, tracker and catalog
requests across the process. Beyond the `OnceLock`, the identity is only credible if it never
changes under the same peers, trackers and catalog that already saw this process; a mid-process
switch is observable. `user_agent` is marked secret because `AcestreamIdentitySettings`'s `Debug`
already redacts it.

#### stream

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `stream.session_buffer` | `OUTPACE_SESSION_BUFFER` | uint (messages) | `256` | `>= 1` | live (new sessions) | |
| `stream.prefetch_pieces` | `OUTPACE_PREFETCH_PIECES` | uint (pieces), optional | unset (derived) | u64 | live (new sessions) | |
| `stream.prebuffer.duration_ms` | `OUTPACE_PREBUFFER_MS` | uint (ms) | `30000` | `0` disables | live (new sessions) | |
| `stream.prebuffer.max_bytes` | `OUTPACE_PREBUFFER_BYTES` | uint (bytes) | `134217728` | `>= 188` | live (new sessions) | |
| `stream.prebuffer.timeout_ms` | `OUTPACE_PREBUFFER_TIMEOUT_MS` | uint (ms) | `15000` | `>= 1` when `duration_ms > 0` | live (new sessions) | |
| `stream.recovery.request_timeout_ms` | `OUTPACE_REQUEST_TIMEOUT_MS` | uint (ms) | `1500` | `>= 1`; `< stale_upstream_timeout_ms` | live (new sessions) | |
| `stream.recovery.stale_upstream_timeout_ms` | `OUTPACE_STALE_UPSTREAM_TIMEOUT_MS` | uint (ms) | `12000` | `>= 1` | live (new sessions) | |
| `stream.recovery.request_check_interval_ms` | `OUTPACE_REQUEST_CHECK_INTERVAL_MS` | uint (ms) | `1000` | `>= 1`; `<= request_timeout_ms` | live (new sessions) | |
| `stream.recovery.max_active_upstreams` | `OUTPACE_MAX_ACTIVE_UPSTREAMS` | uint (peers) | `4` | `1` to `256` | live (new sessions) | |
| `stream.recovery.max_parallel_connect` | `OUTPACE_MAX_PARALLEL_CONNECT` | uint (peers) | `12` | `1` to `1024` | live (new sessions) | |
| `stream.recovery.max_piece_advance` | `OUTPACE_MAX_PIECE_ADVANCE` | uint (pieces) | `256` | `1` to `16384` | live (new sessions) | |
| `stream.recovery.max_reasm_pieces_ahead` | `OUTPACE_MAX_REASM_PIECES_AHEAD` | uint (pieces) | `512` | `<= 65536`; `>= max_piece_advance` | live (new sessions) | |
| `stream.hls.segment_packets` | `OUTPACE_HLS_SEGMENT_PACKETS` | uint (188-byte packets) | `65536` | `>= 3`; segment bytes within the target's object limit | live (new HLS packagers) | |
| `stream.hls.window_segments` | `OUTPACE_HLS_WINDOW_SEGMENTS` | uint (segments) | `8` | `>= 1`; `(window + 1) * segment bytes <=` pool limit | live (new HLS packagers) | |
| `stream.hls.segment_duration_ms` | `OUTPACE_HLS_SEGMENT_DURATION_MS` | uint (ms) | `5000` | `>= 1` | live (new HLS packagers) | |
| `stream.hls.startup_segments` | `OUTPACE_HLS_STARTUP_SEGMENTS` | uint (segments) | `6` | `max(1, n) <= window_segments` | live (new HLS packagers) | |
| `stream.hls.startup_timeout_ms` | `OUTPACE_HLS_STARTUP_TIMEOUT_MS` | uint (ms) | `45000` | `>= segment_duration_ms` | live (new HLS packagers) | |
| `stream.hls.history.max_seconds` | `OUTPACE_HISTORY_SECONDS` | uint (s) | `0` (off) | `<= 3600` | live (new HLS packagers) | |
| `stream.hls.history.max_bytes` | `OUTPACE_HISTORY_BYTES` | uint (bytes) | `134217728` | `188` to pool limit | live (new HLS packagers) | |
| `stream.hls.history.total_bytes` | `OUTPACE_HISTORY_TOTAL_BYTES` | uint (bytes) | `268435456` | `>= max_bytes`; `<=` pool limit | live (now: next reservation; history above a lowered limit ages out normally) | |
| `stream.audio.hls_normalize` | `OUTPACE_HLS_AUDIO_NORMALIZE` | bool | `false` | FFmpeg preflight must pass when turned on | live (new sessions) | |
| `stream.audio.live_normalize` | `OUTPACE_LIVE_AUDIO_NORMALIZE` | bool | `false` | as above | live (new sessions) | |
| `stream.audio.ffmpeg_path` | `OUTPACE_FFMPEG_PATH` | path | `ffmpeg` | non-empty when normalization is on; preflight | live (new sessions) | local-access |
| `stream.origin_hls.managed` | `OUTPACE_MANAGED_HLS` | bool | `false` | strict boolean | live (new resolutions; relay viewers already playing continue) | |
| `stream.origin_hls.as_ts` | `OUTPACE_HLS_AS_TS` | bool | `false` | strict boolean | live (new requests) | |

Every `stream.*` value is already copied into the session, packager or provider when that object
is created (`AceProvider::with_startup_buffer`, `with_live_recovery`, `with_prefetch_pieces`,
`StreamManager::with_history_and_audio_config`). Running objects keep their copy, which is what
keeps the hot path free of lookups (section 6); new objects read the latest snapshot. HLS
geometry in particular cannot change under a running packager: its playlist sequence and segment
store assume one geometry. The audio normalizer is a `PreparedNormalizer` produced by an async
FFmpeg preflight; that preflight runs inside the `PATCH` validation step (bounded by its existing
timeout), so a broken FFmpeg path is a `422`, never a half-applied change.

#### peer

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `peer.listen` | `OUTPACE_PEER_LISTEN` | addr | `0.0.0.0:8621` | numeric IP and port | reload (`peer`) | |
| `peer.seeding.enabled` | `OUTPACE_ENABLE_SEEDING` | bool | `true` | strict boolean | live (new sessions) | |
| `peer.inbound.enabled` | `OUTPACE_ENABLE_INBOUND` | bool | `true` | conflicts with `proxy.mode = on` and private mode | reload (`peer`) | |
| `peer.inbound.adopt` | `OUTPACE_ADOPT_INBOUND` | bool | `false` | no effect while inbound is off | live (new inbound connections) | |
| `peer.inbound.max_connections` | `OUTPACE_MAX_INBOUND` | uint (connections) | `64` | `0` acts as `1` | live (now: next accept; existing connections are never dropped) | |
| `peer.inbound.max_per_stream` | `OUTPACE_MAX_INBOUND_PER_STREAM` | uint (connections) | `16` | `0` disables the per-stream cap | live (now: next admission) | |
| `peer.inbound.max_unchoked` | `OUTPACE_MAX_UNCHOKED` | uint (peers) | `8` | `0` still selects one optimistic peer | live (now: next rechoke, within 10 s) | |
| `peer.port_mapping.enabled` | `OUTPACE_ENABLE_PORT_MAPPING` | bool | `false` | needs inbound; conflicts with `proxy.mode = on` | reload (`peer`) | |
| `peer.port_mapping.backend` | `OUTPACE_PORT_MAP_BACKEND` | enum `auto`, `upnp`, `natpmp`, `none` | `auto` | one of the four | reload (`peer`) | |
| `peer.port_mapping.external_port` | `OUTPACE_PORT_MAP_EXTERNAL_PORT` | uint (port), optional | unset (the peer port) | `1` to `65535` | reload (`peer`) | |

The `peer` unit is `reload` because the peer `TcpListener` is bound in `serve_http_inner`, the
bound port is published through `engine_profile::set_listen_port` and the `announce_port_tx`
watch, the port-mapping task (`spawn_port_mapping`) and the reachability monitor and its status
loop are started only when inbound is on, and the rechoke task is spawned only when inbound is on
(`build_runtime`). All of these are owned tasks that can be rebuilt without touching playback
sessions, which already observe the announce port through a `watch::Receiver`. The inbound caps
are `live` because `InboundAdmission` is a three-number policy read at accept and rechoke time;
the design moves those numbers into atomics owned by the `SeedRegistry`.

#### store

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `store.seed.max_bytes` | `OUTPACE_SEED_STORE_BYTES` | uint (bytes) | `134217728` | in memory mode `<=` pool limit | live (new stores, including broadcasts admitted later) | |
| `store.seed.retention_secs` | `OUTPACE_SEED_RETENTION_SECS` | uint (s) | `45` | `0` keeps the byte bound only | live (new stores) | |
| `store.seed.ttl_secs` | `OUTPACE_SEED_TTL_SECS` | uint (s) | `300` | `0` disables the reaper | live (now: next sweep) | |
| `store.cache.type` | `OUTPACE_CACHE_TYPE` | enum `memory`, `disk` | `memory` | one of the two | restart | |
| `store.cache.dir` | `OUTPACE_CACHE_DIR` | path | `<data_dir>/cache` | must not equal or contain the data dir, nor sit in `<data_dir>/descriptors` or `<data_dir>/resolver-relay`; must be empty or carry the dedicated-cache sentinel (it is wiped) | restart | local-access |
| `store.vod_disk_reserve_bytes` | `OUTPACE_VOD_DISK_RESERVE_BYTES` | uint (bytes) | `268435456` | u64 | live (new VOD starts) | |

`store.cache.*` is `restart` (maintainer decision D4, section 9): the backend and directory are
captured by `AceProvider::with_cache` and by `BroadcastRegistry::with_persist_and_options` at
construction, and the startup wipe of the cache root (`remove_dir_all` after the sentinel check)
is only safe while no store has files in it. Applying a change in place would mean draining every
store and stopping every session, so a change is stored, reported as pending and applied at the
next process start.

#### discovery

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `discovery.trackers` | `OUTPACE_TRACKERS` | list\<string\> (URLs) | the built-in public tracker | the first 64 usable entries, each up to 256 bytes, `scheme://` prefix; ignored in private mode | live (new broadcast identities, new content-id lookups) | |
| `discovery.bootstrap_peers` | `OUTPACE_ACE_PEERS` | list\<addr\> (IPv4) | `[]` | `IPv4:port`; in private mode each must be in `private.peers` | live (new sessions) | |
| `discovery.tracker_allow_non_global` | `OUTPACE_TRACKER_ALLOW_NON_GLOBAL` | bool (env: exact `1`) | `false` | none | live (now: next announce) | |
| `discovery.transport_allow_non_global` | `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT` | bool (env: exact `1`) | `false` | none | live (now: next transport fetch) | |
| `discovery.bep9_content_id_fallback` | `OUTPACE_BEP9_CONTENT_ID_FALLBACK` | bool | `false` | strict boolean | live (new resolutions) | |
| `discovery.catalog_hosts` | `OUTPACE_CATALOG_HOSTS` | list\<string\> (`host[:port]`) | the built-in hosts | at most 8; port `8081` when omitted; never contacted in private mode | live (now: next lookup) | |
| `discovery.descriptor_fallback_entries` | `OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES` | uint (descriptors) | `64` | `0` to `512`; `0` disables | live (now: next write prunes past the new bound) | |
| `discovery.resolvers` | `OUTPACE_RESOLVERS` | list\<string\> (resolver specs) | `[]` | at most 4; `https://` or `file:///` with options `token-file=`, `token-env=`, `trust=`, `attesters=`, `signer=` | live (new lookups; per-resolver caches restart empty) | secret, local-access |
| `discovery.resolver_attesters` | `OUTPACE_RESOLVER_ATTESTERS` | list\<string\> (64-hex ed25519 keys) | `[]` | needs a resolver or an imported bundle | live (new lookups) | |

Two of these are `live` only after a small refactor, listed in the plan:
`OUTPACE_TRACKER_ALLOW_NON_GLOBAL` and `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT` are read today by
`std::env::var` at each use (`TrackerPolicy::from_env`, `allow_non_global_transport`), and
`OUTPACE_CATALOG_HOSTS` is installed into `ace_swarm::catalog_hosts::INSTALLED`, a `OnceLock`.
Both become reads of a swappable cell (section 6) on paths that run once per announce, fetch or
catalog request. `discovery.resolvers` is `local-access` because `token-env=` makes the engine
read an arbitrary environment variable and send it to a URL the caller chose, and `token-file=`
and `file:///` read arbitrary local files (section 4.6).

#### relay

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `relay.bind` | `OUTPACE_RESOLVER_BIND` | addr, optional | unset (relay off) | a non-loopback address needs tokens | reload (`relay`) | |
| `relay.tokens` | `OUTPACE_RESOLVER_TOKENS` | list\<string\> | `[]` | each a valid bearer token | reload (`relay`) | secret |
| `relay.tokens_file` | `OUTPACE_RESOLVER_TOKENS_FILE` | path, optional | unset | one token per line, `#` comments | reload (`relay`) | local-access |
| `relay.rate_per_minute` | `OUTPACE_RESOLVER_RATE` | uint (names per minute per token) | `120` | `32` to `100000` | reload (`relay`) | |
| `relay.cache_entries` | `OUTPACE_RESOLVER_CACHE_ENTRIES` | uint (entries) | `1024` | `0` to `16384` | reload (`relay`) | |
| `relay.attestation_key_file` | `OUTPACE_RESOLVER_ATTESTATION_KEY_FILE` | path, optional | unset | private to the daemon user; 64-hex ed25519 seed | reload (`relay`) | local-access |

`relay.*` is `reload`: `RelaySettings` is consumed by `Relay::new` / `Relay::with_dht` in
`build_runtime` and the relay's own listener is bound and served in `serve_http_inner`. Rebuilding
the relay touches nothing else (playback shares only the `Arc<Resolvers>`).

#### broadcast

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `broadcast.ingest.rtmp.bind` | `OUTPACE_RTMP_BIND` | addr | `127.0.0.1:1935`; image `0.0.0.0:1935` | numeric IP and port | reload (`rtmp`) | |
| `broadcast.ingest.srt.bind` | `OUTPACE_SRT_BIND` | addr, optional | unset (off) | needs the `srt` build feature and `passphrase_file` | reload (`srt`) | |
| `broadcast.ingest.srt.passphrase_file` | `OUTPACE_SRT_PASSPHRASE_FILE` | path, optional | unset | non-empty; required with `bind` | reload (`srt`) | local-access |
| `broadcast.ingest.srt.latency_ms` | `OUTPACE_SRT_LATENCY_MS` | uint (ms) | `120` | `20` to `2000` | reload (`srt`) | |
| `broadcast.ingest.srt.max_connections` | `OUTPACE_SRT_MAX_CONNECTIONS` | uint (connections) | `4` | `1` to `16` | reload (`srt`) | |
| `broadcast.sources` | `OUTPACE_BROADCAST_SOURCES` | map (name to source) | `{}` | at most 64 names, 256 KiB, URLs up to 8192 bytes, no unknown fields | reload (`broadcast_sources`) | secret |
| `broadcast.sources_allow_non_global` | `OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE` | bool (env: exact `1`) | `false` | none | live (new source attachments and reconnects) | |
| `broadcast.options` | `OUTPACE_BROADCAST_OPTIONS` | map (name to profile) | `{}` | at most 64 names, 262144 bytes, strict profile fields | live (new identity admissions; minted identities stay immutable) | |
| `broadcast.catalog_register` | `OUTPACE_BROADCAST_CATALOG_REGISTER` | bool | `false` | forced off in private mode | live (now: every public broadcast not yet registered) | |
| `broadcast.key_names` | `OUTPACE_BROADCAST_KEY_NAMES` | bool | `false` | strict boolean | live (new identity admissions) | |

`rtmp` and `srt` are `reload`: `OwnedRtmpListener::start` and the SRT owner are started in
`serve_http_inner` from the bind address and the `PreparedConfig` (which holds the loaded
passphrase); both stop cleanly through their existing cancel paths. `broadcast.sources` is
`reload` with its own unit because declared sources are validated into `source_configs` and
handed to `reload_persisted` at build, so the declared names reserve identities; the unit diffs
old and new declarations and attaches, detaches or restarts only the names that changed, through
the same paths as `PUT` / `DELETE /broadcast/<name>/source`. The live broadcast settings already
have setters on `BroadcastRegistry` (`set_source_policy`, `set_catalog_registration`) or are read
at admission (`configure_key_names`, profile lookup).

*As built (step 10):* the source policy is a `watch` value that each pull worker reads per
connection attempt, so `broadcast.sources_allow_non_global` reaches reconnects of running sources
as documented; before, a worker kept the policy it was attached with. A name the API detached
stays detached, an API source with the declared settings is adopted, and removing a declaration
detaches only a source that still has the declared settings.

#### support, cast, proxy, private, diagnostics

| Property | Env | Type (unit) | Default | Validation | Apply | Flags |
| --- | --- | --- | --- | --- | --- | --- |
| `support.sources` | `OUTPACE_SUPPORT_SOURCES` | list (declarations) | unset (off) | at most 8 declarations, 64 KiB, selectors up to 4096 bytes | reload (`support`) | secret |
| `cast.enabled` | `OUTPACE_ENABLE_CAST` | bool | `false` | warns when `http.bind` is loopback | live (now) | |
| `proxy.url` | `OUTPACE_PROXY` | string (`socks5://[user:password@]host:port`) | unset | valid SOCKS5 URL | restart | secret |
| `proxy.mode` | `OUTPACE_PROXY_MODE` | enum `off`, `on`, `fallback` | `off` | `on`/`fallback` need `proxy.url`; `on` conflicts with inbound and port mapping | restart | |
| `private.peers` | `OUTPACE_PRIVATE_PEERS` | list\<addr\> (IPv4) | unset (public mode) | at most 256 endpoints, 8192 bytes; conflicts with explicit public settings | restart | |
| `private.descriptors` | `OUTPACE_PRIVATE_DESCRIPTORS` | map (alias to path) | unset | at most 64 aliases, 64 KiB, descriptor files up to 1 MiB | restart | local-access |
| `diagnostics.metrics.enabled` | `OUTPACE_METRICS` | bool | `false` | strict boolean | live (now: `/metrics` answers `404` while off) | |
| `diagnostics.seed_debug` | `OUTPACE_SEED_DEBUG` | bool (env: set with any value) | `false` | none | live (new seeding sessions) | |

- `support.sources` is `reload` with its own unit: the support service starts its declarations
  at serve time; the unit diffs declarations by name and starts or stops only changed ones, as
  `POST /support/<name>/start|stop` already can.
  *As built (step 10):* the support service always exists, empty when nothing is declared, so
  the routes answer `[]` and a reload can add the first declaration. The unit runs after `peer`
  when `peer.inbound.enabled` is pending with it (the support change is held with `blocked_by`
  and the store's loop comes back to it).
- `proxy.*` is `restart`: `ace_swarm::proxy::install` writes a `OnceLock` "before any provider,
  listener or announcer opens a socket" (`build_runtime`). With `mode = on` the docs promise that
  no peer, tracker or catalog connection bypasses the proxy. Sockets opened before a mid-process
  switch (DHT, trackers, peer connections of running sessions) would break that promise, and
  `fallback` keeps per-infohash state in the installed value.
- `private.*` is `restart`: private mode changes the peer policy cloned into the provider, the
  broadcast state and the HTTP state, disables the catalog install, public discovery and
  advertising, and is validated together with inbound, port mapping, trackers and bootstrap peers
  in `private_network::apply_private_env`. Its guarantee ("never contacts the public network") is
  only simple to keep if the process never was public.
- `cast.enabled` and `diagnostics.metrics.enabled` become `live` by registering their routes
  always and answering `404` while off (today the routes are added conditionally when the router
  is built, section 5.2). `CastService` is created lazily on first use.
- `diagnostics.seed_debug` keeps its env semantics (set with any value, even empty, means on; `0`
  does not turn it off). In the file, CLI and API it is a normal boolean. `SeederSession` reads
  `std::env::var_os` per session today; it reads the snapshot instead.

### 1.5 Coverage check

The rows above cover 92 environment variables: 91 properties plus the deprecated alias
`OUTPACE_EXPERIMENTAL_ACE_COMPAT`. The registry test in step 1 of the plan enforces this
mechanically: the set of `OUTPACE_*` names in non-test string literals (the same scan
`tools/docs/check_reference.py` does) must equal the set of env names in the registry plus the
test-only patterns.

## 2. Naming rules and secrets

### 2.1 Paths

- Lowercase ASCII segments of `[a-z0-9_]`, joined by `.`. At most four segments.
- The first segment is one of the scopes in 1.1. A new setting picks an existing scope unless it
  belongs to a new subsystem.
- A segment names a thing, never a verb: `peer.inbound.enabled`, not `peer.enable_inbound`.
- Every path is either a leaf (has a value) or a prefix (has children), never both.
- Map-valued properties (`broadcast.sources`, `broadcast.options`, `private.descriptors`,
  `support.sources`) are leaves. Their keys are data (broadcast names, aliases), not path
  segments, and are set as a whole map. This keeps paths a closed, documented set.

### 2.2 Values

- **Units in names, plain numbers in values.** `_ms`, `_secs` (`_seconds` is not used; the one
  env var spelled `_SECONDS` maps to `max_seconds`), `_bytes`, `_entries`, `_connections`. No
  `"5s"` or `"128MiB"` strings: they would add a parser on every input path and a second way to
  write every value, and env values do not accept them today. A unit suffix that would only
  repeat the leaf name (`max_unchoked` counts peers) is omitted and the unit is in the registry
  metadata.
- **Booleans** are leaves named `enabled` for feature switches (`cast.enabled`) or an adjective
  or verb-noun for policies (`allow_non_global`, `adopt`). File, CLI and API accept only `true`
  and `false` (CLI: also `1` and `0`, matching env). The env parser keeps today's exact rules,
  including the three "exact `1`" switches and the presence-only `OUTPACE_SEED_DEBUG`.
- **Optional values** (`prefetch_pieces`, `external_port`, the relay and SRT binds) are absent
  when unset; the API reports `null`. Setting `null` through the API removes the API-layer value.
- **Lists** are TOML arrays and JSON arrays; env keeps comma separation. Order is preserved where
  it matters (`catalog_hosts`, `resolvers`).
- **Enums** are lowercase strings.
- **Addresses** stay numeric socket addresses (no host names), as today.

### 2.3 Registry entry

Each property is declared once, in a `props` module of `ace-engine`, by a declarative macro that
produces a static table:

```rust
prop! {
    path: "stream.hls.window_segments",
    env: "OUTPACE_HLS_WINDOW_SEGMENTS",
    ty: Uint, unit: "segments",
    field: hls.window_segments,          // where it lives in `Config`
    apply: Live(NewHlsPackagers),
    flags: [],
    doc: "Segments kept in the live playlist.",
}
```

`Config` stays the typed store (it already has the right shape and serde derive); the registry
maps paths to its fields and to the existing per-field env parsers. Cross-field validation keeps
using the existing `validate()` functions on the whole `Config`, so there is one validator for
env, file, CLI and API input. Error messages name the property and its env var together, for
example `stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS) must be >= 1`, so existing
tests and operator runbooks that grep for the env name keep working.

### 2.4 Secrets

Secret properties: `identity.acestream.device_id`, `identity.acestream.hardware_key`,
`identity.acestream.user_agent`, `proxy.url`, `relay.tokens`, `discovery.resolvers` (may carry
tokens), `broadcast.sources` (URLs carry access tokens), `support.sources` (a selector may be
a transport-file URL whose query carries a token), `private.peers` (the addresses of a private
network) and `private.descriptors` (local descriptor paths). This matches the fields the code
already keeps out of `Debug` and out of serde (`#[serde(skip)]` on `acestream_identity`,
`proxy`, `resolvers`, `relay`; `broadcast_sources` URLs "remain private and are never
persisted"; `SupportSources` has a redacting `Debug`; `PeerPolicy` prints only a count, and
`/engine` and `/network-policy` report private peers and descriptors only as counts).

- **Reads**: the value is replaced by `null` with `"set": true|false`; an empty value counts as
  unset, as the engine reads it. Map-valued secrets also report their keys (`"keys": ["sports"]`),
  since names are already public through `/broadcasts` and `/support` (descriptor aliases name
  routes, not paths).
- **Defaults**: `GET /properties/defaults` applies the same redaction to both its `default` and
  `image` fields: each is `{"value": null, "set": true|false}` (plus `keys` for a map), so a
  client can tell an image value that is set but hidden from no value. The built-in defaults of secrets are all unset today, but an image defaults file
  could set one (for example `relay.tokens`), and that value must not be readable either.
- **Writes**: allowed (write-only).
- **Logs**: a change is logged as `[props] set <path> from api (secret)` with no value. Non-secret
  changes log old and new values. Validation errors never echo the supplied value (native API
  rule).
- **Saves**: a secret is written to the config file only when its current source is `api` or
  `file`. A secret that came from env or CLI is never copied into the file; the save response
  lists it under `skipped` with reason `secret_from_env` (or `_from_cli`). Files the engine
  writes are always created `0600` (Unix) or with the data directory's private ACL (Windows).
- **The config file itself** may hold secrets. The engine warns at startup (once, `[props]`)
  when the file holds a secret and is readable by other users, as the relay already does for its
  attestation key, but does not refuse to start, so existing deployments that mount a
  world-readable file keep running.

## 3. Sources, precedence and the config file

### 3.1 Layers

Lowest to highest:

| Layer | Source tag | Where from |
| --- | --- | --- |
| built-in | `default` | `Config::default()` and the sub-config defaults. |
| image | `image` | An optional defaults file shipped by a distribution: the container image and the Windows service (section 7.2). Path from `OUTPACE_DEFAULTS_FILE`. |
| file | `file` | The engine config file (3.3). |
| env | `env:<NAME>` | `OUTPACE_*` variables, parsed exactly as today. |
| cli | `cli` | `--set path=value` and the existing flags that override settings (`outpace broadcast --public-host` adds to `http.allowed_hosts`). |
| api | `api` | Values set through `PATCH /properties` since the last start (or the last save, see 3.4). Not persisted until saved. |

The effective value of a property is the value of the highest layer that has one. Each layer
stores only the properties it sets, as a sparse map from property id to typed value, so every
value knows its source. `GET /properties/<path>?layers=true` shows every layer's value (secrets
redacted), which is how an operator answers "why is my file setting ignored" (it is shadowed by
env).

The `api` layer sits above env and CLI on purpose: a live change must win over the startup
configuration until the next start. After a restart, env and CLI win again over a saved file
value; the save response warns about exactly that (3.4).

Validation happens on the merged result, never per layer: an env var may legitimately depend on a
file value. Startup fails exactly as today if the merged configuration is invalid, before any
listener opens.

### 3.2 Format: TOML

TOML, as the epic assumes. Reasons: it is the Rust ecosystem's configuration format (operators
already know it from `Cargo.toml` and `rust-toolchain.toml`); dotted paths map one-to-one onto
TOML tables and dotted keys, so `stream.hls.window_segments = 10` is valid TOML; it has comments,
which JSON does not; and it has a mature format-preserving editor (`toml_edit`) for saving
without destroying comments. YAML was rejected for its implicit typing and much larger parser.

Example:

```toml
# /var/lib/outpace/outpace.toml

[http]
bind = "0.0.0.0:6878"
allowed_hosts = ["tv.example"]

[stream.hls]
window_segments = 10          # longer DVR window for the living-room box

[peer.inbound]
max_connections = 128

[broadcast.sources.sports]
url = "https://origin.example/live.ts"
```

Rules: unknown keys and wrong types fail startup (and fail `reload` with `reread_file`) with the
path and line, matching the env rule "a typo never silently turns a feature off". Keys may be
written as nested tables or dotted keys, interchangeably. Map-valued properties are TOML tables
whose keys are data (`[broadcast.sources.sports]`).

Dependency cost: `toml_edit` (with `toml_parser`, `toml_datetime`, `winnow`, `indexmap`) is in
`Cargo.lock` today only as a build-time dependency of a proc macro, so it is new in the binary.
Step 2 of the plan measures and states the release binary size delta, and the startup time with
and without a config file.

### 3.3 Path selection

1. `--config PATH` on `serve`, `broadcast` and `play`;
2. else `OUTPACE_CONFIG`;
3. else the platform default: `<config dir>/outpace/outpace.toml` from `dirs::config_dir()`
   (`$XDG_CONFIG_HOME` or `~/.config` on Linux, `~/Library/Application Support` on macOS,
   `%APPDATA%` on Windows).

The container image sets `OUTPACE_CONFIG=/var/lib/outpace/outpace.toml` so the file lives on the
data volume and survives container recreation. The Windows service uses
`%ProgramData%\outpace\outpace.toml`, inside its pinned private directory.

A missing file is not an error at any of the three: the layer is empty, and the first save
creates it. `--no-config` skips the file layer entirely (useful for `play` one-shots and tests).
A present but unreadable or invalid file stops startup. The path is fixed for the life of the
process; the API never chooses it.

`OUTPACE_CONFIG`, `OUTPACE_DEFAULTS_FILE` and `--config` / `--set` / `--no-config` are not
properties (they select property sources) and are documented on the env and CLI pages as such.
`OUTPACE_CONFIG` and `OUTPACE_DEFAULTS_FILE` are added to the `check_reference.py` scan like any
other `OUTPACE_*` name.

### 3.4 Save semantics

`POST /properties/save` (4.4) writes the file layer and folds the `api` layer into it.

- **What is written.** Default mode `overrides`: every property whose source is `file` or `api`.
  Mode `effective`: additionally every non-default property whose source is `env`, `cli` or
  `image`, except secrets from env or CLI (2.4). `paths` restricts either mode to listed paths
  or prefixes. A property whose API value equals its built-in default is written explicitly
  (the operator chose it).
- **Unset is not delete.** `unset` through `PATCH` only drops the API-layer value; a file value it
  was overriding becomes effective again and is preserved by the next save. Removing a key from
  the file is a separate, explicit operation: the save body's `remove` list (4.4), which deletes
  those keys from the file (and so from the file layer, at once).
- **What is not written.** Defaults the operator never set, so a future default change still
  reaches them. Properties shadowed by env or CLI are written (the operator asked for them) but
  listed in the response under `shadowed` with the shadowing source, because after a restart
  env and CLI win.
- **Comment and layout preservation.** The file is edited with `toml_edit`: existing keys are
  updated in place with their comments and position; new keys are appended to the table of their
  scope, created at the end of the file if missing; removed keys take their trailing comment
  with them. Whitespace and key order elsewhere are untouched.
- **Atomic write.** Write to `.<name>.<pid>.tmp` in the same directory with mode `0600`,
  `sync_all`, `rename` over the target, then `dir_sync::sync_directory`, the same sequence as
  `write_acestream_device_id`. Two failure cases are distinguished:
  - before the `rename` (create, write, `sync_all` or `rename` itself fails): the temporary file
    is removed, the old file is intact and unchanged, the engine's view of the file is unchanged,
    and the save answers `500 config_write_failed`;
  - after the `rename` (only the directory sync fails): the new content is already the file, but
    a crash could still lose the rename. The engine treats the save as done (file layer, recorded
    hash and `saved` markers updated, so it never re-detects its own write as an external edit)
    and answers `500 config_sync_failed` with the usual `written` and `removed` lists. Saving
    again re-runs the whole sequence and is the recovery; it is idempotent.
- **External edits.** The engine records the file's length, modification time and a SHA-256 of
  its content when it loads it. Before saving it re-reads the file; if it changed, the save fails
  with `409 config_file_changed` unless the request sets `"force": true`. An operator who edited
  the file by hand runs `POST /engine/reload` with `reread_file` first.
- **After a save** the file layer holds the saved values, and the `api` layer keeps them too:
  a saved API value must stay effective until restart even where env or CLI would outrank the
  file (3.1). Each API-layer value carries a `saved` marker, set when the file holds the same
  value and cleared when the value changes again; reads report it (`"source": "api", "saved":
  true`), and `POST /properties/save` in `overrides` mode skips values already saved.
- Saving never applies anything, never changes an effective value and never reloads.

## 4. HTTP API

### 4.1 Conventions

The routes follow `docs/native-api.md`: JSON bodies, `application/json` responses, failures as
`{"error":{"code":"..."}}` with optional extra fields, codes in `snake_case`, error messages that
never echo supplied values. All routes are on the existing HTTP bind and pass through the Host
guard (DNS-rebinding protection) like every other route. Media CORS (`http.media_cors_origins`)
never applies to them, so a browser preflight for them always fails.

| Route | Purpose |
| --- | --- |
| `GET /properties` | Bulk read, optionally by prefix. |
| `GET /properties/{path}` | One property. |
| `GET /properties/defaults` | Built-in and image defaults, optionally by prefix. |
| `PATCH /properties` | Set and unset properties, validated atomically. |
| `POST /properties/save` | Write to the config file (3.4). |
| `POST /engine/reload` | Apply pending reload-class properties in place (section 5). |

`/engine/reload` sits under `/engine` because it acts on the engine, not on a property; `GET
/engine` keeps its summary and gains a `properties` object with `revision` and the pending lists.

### 4.2 Reads

`GET /properties?prefix=stream.hls,peer.inbound&meta=true`

- `prefix` (optional, comma-separated, at most 16): matches on segment boundaries, so
  `stream.hls` matches `stream.hls.window_segments` and `stream.hls.history.max_bytes` but not a
  hypothetical `stream.hlsx`. An unknown prefix is `404 unknown_property` (it catches typos).
- `meta=true` adds registry metadata. `layers=true` adds per-layer values.

```json
{
  "revision": 18,
  "config_file": {"path": "/var/lib/outpace/outpace.toml", "exists": true, "changed_on_disk": false},
  "pending": {"reload": ["http.bind"], "restart": []},
  "properties": {
    "stream.hls.window_segments": {
      "value": 10, "source": "api", "pending": null,
      "meta": {
        "type": "uint", "unit": "segments", "default": 8, "env": "OUTPACE_HLS_WINDOW_SEGMENTS",
        "apply": "live", "effect": "new_hls_packagers", "secret": false, "api_writable": true,
        "min": 1, "doc": "Segments kept in the live playlist."
      }
    },
    "http.bind": {
      "value": "0.0.0.0:6878", "source": "api",
      "pending": {"needs": "reload", "unit": "http", "effective": "127.0.0.1:6878"}
    },
    "proxy.url": {"value": null, "set": false, "source": "default", "pending": null}
  }
}
```

`value` is the configured value (what a reload or restart would apply); when it differs from what
the running engine uses, `pending.effective` shows the running value. `GET /properties/{path}`
returns one entry of the same shape plus the top-level `revision`. `GET /properties/defaults`
returns `{"properties": {"<path>": {"default": ..., "image": ...}}}`, with `image` only where the
image layer sets the property (redacted for secrets, section 2.4). `layers=true` lists layers
lowest first, so the last entry is the layer `source` names; a deprecated alias comes before the
variable that overrides it. Enum values are reported in their declared spelling, as the engine
runs them.

Every non-secret property is readable by any client that reaches the API; only the secrets of
section 2.4 are hidden.

Reads are not cross-origin guarded (they are `GET`, and the server sends no CORS headers, so a
cross-origin page cannot read the response), matching every other `GET` route.

### 4.3 Writes

`PATCH /properties`, `Content-Type: application/json`, body at most 512 KiB:

```json
{
  "set": {"stream.hls.window_segments": 10, "http.bind": "0.0.0.0:6878"},
  "unset": ["peer.inbound.max_unchoked"],
  "if_revision": 17,
  "dry_run": false
}
```

- `set` takes typed JSON values (numbers, booleans, strings, arrays, objects). Strings are not
  coerced to numbers.
- `unset` removes the API-layer value, so the property falls back to the next layer.
- `if_revision` (optional) makes the write conditional: `409 revision_conflict` if another write
  happened since. The dashboard uses it; curl users may omit it.
- `dry_run: true` validates and reports what would happen without committing.

Processing, all under one writer lock:

1. Parse and type-check every entry. Unknown paths, wrong types: collect
   all errors, apply nothing.
2. Build the candidate configuration: current layers plus the changed `api` layer, merged.
3. Validate the whole candidate with the same validators as startup, plus the live preflights the
   change needs (FFmpeg probe for audio normalization, disk-cache path checks for
   `store.cache.*`). Any failure: apply nothing.
4. Validate what will actually run. The configured candidate can be valid while the engine runs
   something else: a `restart`-class value stays at its effective value until restart, and a
   `reload`-class value until reload. So the same validators also run on the **next effective**
   configuration: the current effective values with this change's live properties applied, and,
   for each reload unit, with that unit's pending properties applied. A live or reload change
   whose next effective configuration is invalid is not applied on its own: it is committed to
   `configured` but held as pending with `"needs": "restart"` and `"blocked_by": [paths]` until
   the values it depends on can take effect with it. Example: with `proxy.mode = on` effective,
   a `PATCH` setting `proxy.mode = off` and `peer.inbound.enabled = true` is valid as configured,
   but a reload of the `peer` unit would open an inbound listener while the installed proxy still
   says `on`; `peer.inbound.enabled` is therefore held with `blocked_by: ["proxy.mode"]` and
   applies at the next start together with the proxy change. `POST /engine/reload` re-runs this
   check per unit before `prepare`, so it can never publish an invalid effective combination.
5. Commit: bump `revision`, publish live changes (section 5.1), record reload and restart changes
   as pending. Publishing is infallible by construction: everything fallible happened in steps 3 and 4,
   and its products (for example the `PreparedNormalizer`) are carried into the commit.

Success is `200`:

```json
{
  "revision": 18,
  "applied": [{"path": "stream.hls.window_segments", "apply": "live", "effect": "new_hls_packagers"}],
  "pending": [{"path": "http.bind", "needs": "reload", "unit": "http"}],
  "unchanged": []
}
```

Setting a property to its current value is reported under `unchanged` and does not bump the
revision.

### 4.4 Save and reload

`POST /properties/save`, optional JSON body `{"mode": "overrides" | "effective", "paths": [...],
"remove": [...], "force": false}`.

`remove` (optional list of paths) deletes those keys from the file; it never touches the `api`
layer. The response:

```json
{
  "path": "/var/lib/outpace/outpace.toml",
  "written": ["stream.hls.window_segments", "http.bind"],
  "removed": ["peer.inbound.max_unchoked"],
  "skipped": [{"path": "proxy.url", "reason": "secret_from_env"}],
  "shadowed": [{"path": "http.bind", "by": "env:OUTPACE_BIND"}]
}
```

`POST /engine/reload`, optional JSON body `{"reread_file": false}`. With `reread_file`, the file
layer is re-read and validated first (a broken file is `422` and changes nothing). The response
comes after every affected unit has finished:

```json
{
  "revision": 19,
  "reloaded": ["peer", "http"],
  "failed": [],
  "pending": {"reload": [], "restart": ["proxy.mode"]}
}
```

A reload with nothing pending is a `200` with empty lists. Partial failure is `500`:

```json
{
  "error": {"code": "reload_failed"},
  "reloaded": ["relay"],
  "failed": [{"unit": "peer", "code": "bind_failed", "kept": "previous"}],
  "pending": {"reload": ["peer.listen"], "restart": []}
}
```

Each unit is atomic on its own (5.3): a failed unit keeps running on its previous configuration
and its properties stay pending, so the operator can correct them and reload again.

*As built (step 9):* both bodies also carry `revision` and `applied`, the live properties a re-read
file changed, since those apply in the same request. Each unit commits its own revision.

### 4.5 Errors

| Status | Code | When |
| --- | --- | --- |
| `400` | `invalid_json`, `invalid_request` | Malformed body or shape (unknown top-level key, `set` not an object). |
| `403` | `cross_origin` | Cross-site browser request (4.6). |
| `404` | `unknown_property` | Unknown path or prefix; `errors` lists them. |
| `409` | `revision_conflict` | `if_revision` is stale. |
| `409` | `reload_in_progress` | A write, save or reload while a reload runs. |
| `409` | `config_file_changed` | Save when the file changed on disk, without `force`. |
| `413` | `body_too_large` | Over 512 KiB. |
| `415` | `unsupported_media_type` | A body without `Content-Type: application/json`. |
| `422` | `validation_failed` | Type or rule failure; `errors` lists `{"path", "code", "message"}`. |
| `500` | `config_write_failed`, `reload_failed` | Save I/O failure; unit failure (4.4). |

`validation_failed` example: `{"error": {"code": "validation_failed", "errors": [{"path":
"stream.hls.startup_segments", "code": "out_of_range", "message": "must be <= stream.hls.window_segments"}]}}`.
Cross-field errors name every path involved.

### 4.6 Cross-origin guard and exposure

Write routes (`PATCH /properties`, `POST /properties/save`, `POST /engine/reload`) call the
existing `http::cross_site` check first and answer `403 cross_origin` when a browser sends an
`Origin` that is not the `Host`. They additionally require `Content-Type: application/json` on any
request with a body: that content type forces a CORS preflight, which fails because these routes
never send CORS headers, so a web page cannot send a "simple" cross-origin request that slips past
a missing `Origin`. Native clients (curl, the Android app, outpace-dash's server side) send no
`Origin` and pass, exactly as with `POST /streams/...` and `POST /support/...`.

There is no admin token (maintainer decision). The wiki will say, in a warning box on the new
Properties page, on Configuration and on Security notes:

> Anyone who can reach the HTTP API can change every API-writable property. That includes
> `http.bind` (expose the API on all interfaces), `http.allowed_hosts` (`*` turns off the
> DNS-rebinding guard), `peer.inbound.enabled` and `peer.port_mapping.enabled` (open a port on
> your router), `broadcast.sources_allow_non_global` together with `broadcast.sources` (make the
> engine fetch from your private network), `discovery.*_allow_non_global`,
> `broadcast.catalog_register` (publish your broadcasts to the public catalog, irreversibly), and
> every limit and buffer. Keep `OUTPACE_BIND` on loopback, or put the API behind a reverse proxy
> with authentication, unless every host that can reach it is trusted.

The maintainer decided (D2, section 9) that the API refuses nothing beyond the cross-origin and
content-type checks above. The warning therefore continues, for the properties flagged
`local-access` (1.3):

> The same caller can also make the engine **execute** any local binary
> (`stream.audio.ffmpeg_path`), wipe or fill a directory of its choosing (`store.cache.dir`,
> `engine.data_dir`, applied at the next restart), read local files (`*_file` properties,
> `file:///` resolver bundles, `private.descriptors`) and send any environment variable's value to
> a URL it controls (`token-env=` in `discovery.resolvers`). An API that anyone untrusted can
> reach is equivalent to a shell as the engine's user.

`GET /properties` marks those properties with `"local_access": true`, and every write to one is
logged as `[props] set <path> from api (local-access)` so it shows up in an audit of the log.

## 5. Hot reload architecture

### 5.1 Property store and scope channels

```text
PropertyStore (one per process, Arc)
  writer: tokio::sync::Mutex<()>        PATCH, save, reload serialize here
  layers: [builtin, image, file, env, cli, api]  sparse maps, id -> typed value
  configured: Arc<Config>               merged, validated, latest accepted
  effective:  Arc<Config>               what the running engine uses
  revision: u64
  scopes:                               one tokio::sync::watch per live scope
    http_guards:   watch<Arc<HttpGuards>>       allowed_hosts, host_check, media_cors, route gates
                                                (compat, search, cast, metrics)
    session:       watch<Arc<SessionPolicy>>    session_buffer, prebuffer, recovery, prefetch,
                                                hls (+ history per source), audio normalizers,
                                                seeding, seed store bounds, vod reserve, bep9,
                                                bootstrap peers, trackers, seed_debug
    discovery:     watch<Arc<DiscoveryPolicy>>  non-global opt-ins, catalog hosts, resolvers,
                                                attesters, descriptor fallback
    broadcast:     watch<Arc<BroadcastPolicy>>  options, key names, catalog register, source policy
  atomics owned by their subsystem:
    SeedRegistry: max_connections, max_per_stream, max_unchoked, adopt
    HistoryBudget: max (total_bytes)
    StreamManager: max_sessions
    origin HLS relay, HLS-as-TS service: accepting flags (stream.origin_hls.managed, .as_ts)
```

Rules:

- **Properties validated together share a scope.** Every cross-field rule in section 1 stays
  within one scope struct (for example all of `stream.hls.*`), so a reader can never observe half
  of a validated pair. Publishing to several scopes is not atomic across scopes, and does not
  need to be.
- **A subsystem subscribes only to the scope it owns.** Long-lived tasks that act on a value
  (the seed reaper, the rechoke loop) `select!` on `changed()` next to their existing timers; no
  new task is spawned for observation.
- **`effective` follows the commit for live properties** and is updated by the reload units for
  reload properties, so `pending` is simply the set of paths where `configured` and `effective`
  differ.
- `/engine`'s "startup-only parts computed once" are recomputed after each commit and reload.
- **Origin HLS is not a route gate.** Compat, search, cast and metrics are route gates in
  `GuardedApp`: a request is refused as soon as its gate is off. `stream.origin_hls.managed` and
  `stream.origin_hls.as_ts` instead flip an `accepting` flag on the origin HLS relay and the
  HLS-as-TS service. While the flag is off, a new resolution or request is handled as when the
  feature is not enabled, but a lease token the relay or service already knows keeps serving, so
  viewers who are already playing continue until their lease ends.

### 5.2 Live application per subsystem

- **HTTP guards and route gates.** The Host guard layer and the media CORS layer hold a
  `watch::Receiver<Arc<HttpGuards>>` and `borrow()` it once per request. Routes for compat,
  search, cast and metrics are always registered and answer `404` while their gate is off, as they
  do today when not registered (same body). Origin HLS and HLS-as-TS use accepting flags instead
  of gates (section 5.1), so running leases survive a switch-off. `AppState` reads
  `compat.ts_startup_timeout_ms` from the same snapshot.
- **Sessions.** `AceProvider` replaces its by-value builder fields with a
  `watch::Receiver<Arc<SessionPolicy>>`. Starting a session clones the `Arc` once and passes the
  values into the session exactly as today; nothing in the session reads the store again.
  `StreamManager` does the same for HLS packagers and the session fan-out channel depth.
- **Inbound peers.** `InboundAdmission` becomes atomics inside `SeedRegistry`, loaded with
  `Relaxed` at accept and at the 10-second rechoke.
- **Discovery.** `TrackerPolicy::from_env` and `allow_non_global_transport` stop reading the
  environment and take the policy as an argument from the discovery snapshot. The `OnceLock` in
  `ace_swarm::catalog_hosts` becomes a cell the engine can replace (a `RwLock<Arc<...>>` read once
  per catalog request; no new dependency). `Resolvers` is held behind the same kind of cell and
  replaced as a whole.
- **Broadcasts.** The existing `BroadcastRegistry` setters are called on commit.
- **Seed reaper.** Subscribes to `store.seed.ttl_secs`; a change recomputes its interval, `0`
  parks the loop on `changed()` instead of exiting.

### 5.3 What a reload does

A reload applies pending `reload`-class properties. The runtime is split into **units**, each
owning its sockets and its tasks (a `RuntimeTasks` per unit, the struct that exists today):

| Unit | Properties | Rebuilds | Sessions and broadcasts |
| --- | --- | --- | --- |
| `http` | `http.bind` | The HTTP listener. | Unaffected. Connections accepted by the old listener (including streaming responses) run to completion; new connections go to the new listener. |
| `rtmp` | `broadcast.ingest.rtmp.bind` | The RTMP listener. | Publishers connected to the old listener keep publishing until they disconnect; new publishers use the new address. |
| `srt` | `broadcast.ingest.srt.*` | The SRT owner and listener, re-reading the passphrase file. | SRT connections are closed (the SRT owner has one listener for all connections); broadcasts keep their identity and resume when the publisher reconnects. |
| `peer` | `peer.listen`, `peer.inbound.enabled`, `peer.port_mapping.*` | Peer listener, port mapping, reachability monitor and status loop, rechoke task, announce-port watch value. | Outbound peer connections and playback are unaffected. Inbound connections accepted by the old listener are closed; peers redial the newly announced port. |
| `relay` | `relay.*` | The `Relay` and its listener. | Unaffected. |
| `support` | `support.sources` | Diff by name: start new, stop removed, restart changed declarations. | Unchanged declarations and real viewers are untouched. |
| `broadcast_sources` | `broadcast.sources` | Diff by name, through the `PUT`/`DELETE /broadcast/<name>/source` paths. | Unchanged sources keep running; broadcast identities are never deleted by a reload. |

What always survives a reload: the process, the node identity (`Arc<Identity>`), the DHT node
id, process-global installs (proxy, identity, catalog-host and engine-profile cells), the
`PropertyStore` and its revision, and the HTTP listener unless `http.bind` itself changed.

Order: `relay`, `support`, `broadcast_sources`, `srt`, `rtmp`, `peer`, and `http` last,
so the HTTP response reports every other unit's outcome before the API address can change.

So that a unit can replace the state routes use under a kept listener, the HTTP server serves a router taken from
a `watch::Receiver<Router>` per new connection (one `borrow()` per connection), and the RTMP, SRT
and peer listeners reach the broadcast and seed registries through handles that the unit replaces.

### 5.4 Failure handling

**Two-phase units.** Every unit implements `prepare(new) -> Prepared` and `commit(Prepared)`.
`prepare` does everything that can fail: bind new sockets, read passphrase and key files,
validate paths. `commit` is infallible: start the new tasks, cancel and join the old ones with
the existing bounded grace. If `prepare` fails, the old unit is untouched and keeps serving.

**Make before break.** Listeners bind the new address before the old one closes. Listeners are
created with `SO_REUSEADDR`, which makes the common "same port, different interface" case
(`127.0.0.1:6878` to `0.0.0.0:6878`) bindable on the platforms we ship where the kernel allows
it. Where the kernel refuses the overlap, the unit fails with `bind_failed` and the old listener
keeps running; the operator saves the value and restarts. There is no break-before-make path for
any listener, so a bind failure can never leave the engine without its HTTP API.

**No session-stopping unit.** The cache backend and directory are restart-only (D4), so no reload
unit stops sessions or rebuilds the provider, and there is no degraded mode: a unit's `prepare`
failure leaves everything as it was.

**Concurrency.** Reload holds the writer lock for its whole duration; writes and saves during a
reload get `409 reload_in_progress`. Reads never block on the writer.

**SIGHUP.** On Unix, `SIGHUP` runs `POST /engine/reload` with `reread_file: true` and logs the
result under `[props]`. It is added to the existing signal handling, not a new loop. Windows has
no equivalent; the service uses the API.

*As built (step 9):*

- **One call per unit.** The store asks a unit to reload with one configuration; preparing and
  committing are two phases inside that call, so no half-prepared state outlives it.
- **SRT and the relay on an unchanged address** cannot run twice side by side: an SRT multiplexer
  has one listener, and one relay owns the cache directory. The new SRT listener is bound (sharing
  the old one's port) and the new relay reuses the open socket before the old one stops, so the
  address is never released, but the last step can still fail. Then the unit reports
  `listen_failed` or `start_failed` with `"kept": "none"`, the one exception to "a failed unit keeps
  its previous listener".
- **A unit the running configuration refuses is held**, not failed: it stays pending, with
  `blocked_by` when other pending properties would let it run.
- **SIGHUP from a terminal that closed ends the engine**, as before: it only means "reload" when
  the engine's terminal still exists or it never had one.
- **The relay takes the current resolvers** when its unit reloads; `discovery.resolvers` alone does
  not rebuild it. A `discovery.resolvers` value held for its token source stays held.

*As built (step 10):*

- **Declaration units are not two-phase across all names.** `support` registers every new
  declaration with the manager at once (all or nothing, within the cap of 8 that does not count
  the declarations being replaced) before stopping any, so a refused one changes nothing. The
  stopped workers get up to `CLEANUP_GRACE` (5 s) to release their session slots before the new
  ones start; that wait holds no lock that commands or shutdown need.
- **`broadcast_sources` checks, then applies.** The map is validated with the policy in force,
  then every added or changed name is checked against the registry without changing it
  (`producer_conflict`, `source_conflict`, and for a new identity `key_label_in_use`, also
  between the names this reload adds); any failure there reports `"kept": "previous"`.
  Removed and changed names are then detached concurrently and the new ones attached. A failure
  at that stage (a publisher took the name in between, the broadcast is stopping) leaves the
  other names applied and reports `"kept": "partial"`, the third `kept` value.
- **A unit that failed with `kept` `none` or `partial` is retried** by every later reload, even
  when nothing is pending, until it succeeds.
- **Shutdown ends a declaration reload** with `shutting_down`: the unit waits inside a `select!`
  on the service's cancellation, and starts nothing afterwards. `kept` is `partial` once the
  reload has stopped or started a declaration (`changing_sources`, or `replacing` for support).
- **A retirement that times out** moves the declaration from `sources` to `retiring`. Each later
  reload first drops the names whose registry cleanup has finished (`source_detach_pending`),
  never detaching them again: by then the name may carry a source attached over the API. A name
  still retiring is skipped by the checks and the attach, and the reload reports
  `broadcast_cleanup_timeout` as `partial`; the other names apply. So putting the old settings
  back can't report a source as running that the registry has stopped. The timeout aborts only
  the worker it was stopping.
- **A label takeover waits for the identity.** An explicit label held by default stays with its
  holder in `key_labels`, which goes on publishing, while the new identity is saved
  (`KeyReservation::from`). `commit` takes the label over and evicts the old publication, unless
  an explicit label took the slot meanwhile; a failed admission takes nothing, so there is
  nothing to restore (#840). The waiting taker is recorded on the label (`KeyLabel::taker`), so a
  second explicit admission is refused with `key_label_in_use` before it saves anything.
  Deleting the holder hands the label to the waiting taker rather than freeing it.
- **A replacement support declaration continues the old epochs under the manager lock.**
  `register_supports` takes the predecessor and reads its epoch after retiring it. A stop
  given to the old declaration just before is therefore continued. A retired control refuses
  `set_support_running` and `restart_support`, and a force stop of its stream skips it, so none can
  follow and two runs never share a
  name and epoch.
- **A stricter source policy ends private connections.** The pull worker checks the policy's
  version after each frame (one atomic load) and ends a connection whose peer address the new
  policy refuses with `address_blocked`. So a source the property store doesn't know about,
  left running by a partial reload or attached over the API, can't keep carrying private media
  after `broadcast.sources_allow_non_global` is turned off.
- **A failed identity save is not sticky.** `initialize` wrote nothing and published nothing, so
  only rejected state fences the entry; `broadcast_persistence_failed` is retried by the next
  admission, which reads the saved identity and cursor again.
- **Secrets and running state.** Both properties are pending after any write, never `unchanged`.
  A reload with the running value leaves the source untouched, which `GET /support` (`epoch`,
  `attempts`) and `GET /broadcast/<name>/source` (`attempts`) can show; confirming a guess that
  way needs the whole URL or selector, as `PUT /broadcast/<name>/source` answering `409` already
  does. Logs name the unit, the broadcast name and the code, never a value.

**Logging.** Every commit, save and reload is logged with `[props]`: paths, sources, apply class,
unit outcomes; values only for non-secret properties.

## 6. Performance

Hot paths (peer-wire decode and encode, the peer session receive loop, piece verification and
reassembly, the seed store and serving, TS/HLS output) must not pay for properties.

- **No lookups on hot paths.** Values reach them the way they do today: copied into the session,
  packager, store or connection when it is created. The only change is where the copy comes from
  (one `Arc` clone of the scope snapshot at creation instead of a builder field). Per-chunk and
  per-piece code does not change.
- **Per-request and per-accept reads are cheap and bounded.** A `watch::Receiver::borrow()` is a
  read lock on an uncontended `RwLock`, taken once per HTTP request or connection; atomics with
  `Relaxed` ordering at peer accept and rechoke. Neither happens per chunk.
- **No new background work.** No file watcher, no polling, no task per property or per scope.
  Existing loops (reaper, rechoke) gain a `changed()` branch.
- **Memory.** One `Config` snapshot per accepted revision is shared by `Arc`; old snapshots are
  freed when the last session started under them ends. Layers are sparse maps of at most ~100
  entries. The `PATCH` body is bounded at 512 KiB.
- **Startup.** Loading adds one optional file read and a TOML parse; the env path is unchanged.
- **Binary size.** `toml_edit` and its dependencies are new in the binary; the delta is measured
  and stated in step 2.

Measurements required in the PRs, release builds on the same machine, before and after:

| Step | Measurement |
| --- | --- |
| Loader (step 2) | Startup to `listening` with no file, a small file and a full file; release binary size. |
| Session policy (step 5) | `receive_buffer_measurement` (`ace-peer`), `live_chunk_inspection_measurement` (`ace-wire`), `shared_serving_measurement` (`ace-swarm`) to show no change; `tools/abcompare` startup. |
| Inbound atomics (step 6) | `shared_serving_measurement`. |
| Router swap (step 9) | Request latency for `/streams/<network>/<id>/seg/<n>.ts` under a local load loop. |
| Declaration units (step 10) | Idle RSS, startup to `listening` and release binary size; no hot path changes. |

## 7. Migration and compatibility

### 7.1 Environment variables

Every `OUTPACE_*` variable keeps its name, accepted values, default and validation. The env
parser for each property is today's parser, moved behind the registry. An operator who never
creates a config file sees no change except new routes and two new optional variables
(`OUTPACE_CONFIG`, `OUTPACE_DEFAULTS_FILE`). Error messages gain the property path in front of the
env name. `OUTPACE_EXPERIMENTAL_ACE_COMPAT` stays a deprecated alias of `compat.enabled`.

`outpace healthcheck` must probe the address the daemon actually listens on, which a `PATCH`
plus reload can change without any startup layer knowing. The daemon therefore records its
active HTTP address in `<data_dir>/http-addr` (atomic write, rewritten at startup and after every
`http` unit commit; `engine.data_dir` is `restart`-class, so both processes agree on the
directory). Without `--addr`, the healthcheck resolves the data directory through the startup
layers (file, env, `--set`), probes the address in that file when present, and otherwise falls
back to `http.bind` from the same layers. A stale file from an earlier run is harmless: the daemon
rewrites it before it reports healthy, and a dead daemon fails the probe either way.

### 7.2 Docker image, Compose and the Windows service

The image sets `OUTPACE_BIND`, `OUTPACE_RTMP_BIND` and `OUTPACE_DATA_DIR` as `ENV`. Since env
outranks the file, those three would silently shadow a mounted config file. The images therefore
move them into an image defaults file:

```toml
# /usr/share/outpace/image-defaults.toml (in the image)
[engine]
data_dir = "/var/lib/outpace"
[http]
bind = "0.0.0.0:6878"
[broadcast.ingest.rtmp]
bind = "0.0.0.0:1935"
```

with `ENV OUTPACE_DEFAULTS_FILE=/usr/share/outpace/image-defaults.toml` and
`OUTPACE_CONFIG=/var/lib/outpace/outpace.toml`. Effective values are identical for every existing
`docker run -e` and Compose deployment (their env still wins), and a config file on the volume now
works. The healthcheck finds the active bind as described in 7.1. `compose.yml` keeps its explicit
`environment:` entries, since they are its documented interface; the Docker wiki page says that an
operator who manages a setting through the config file must remove its `environment:` line.

The Windows service's data-directory default (`apply_service_data_dir`) becomes the service's
image layer in the same way.

### 7.3 Documentation

- New wiki page **Properties** (linked from `_Sidebar.md` and `Home.md`): the model (layers,
  apply classes, pending, reload), the config file, `--set`, the HTTP routes with examples, the
  exposure warning (4.6).
- `Configuration.md`: "How settings are applied" is rewritten (it says "read once at startup"
  and "restart after any change"); each topic section gains a property column next to the env
  names.
- `Environment-Variables.md`: a `Property` column; the env table stays the A to Z index.
- `Command-Line.md`: `--config`, `--no-config`, `--set`, `outpace config` (below).
- `docs/native-api.md`: the six routes, error codes and the cross-origin rule.
- `docs/configuration.md`: becomes the per-property contract, ordered by path, generated (below).
- Docker and Deployment pages: config file on the volume, image defaults, Compose caveat.

New CLI subcommand, no network, no listeners: `outpace config show [--prefix P] [--layers]`
(effective values and sources, secrets redacted), `outpace config check` (validate file, env and
`--set` and exit), `outpace config schema --format json|markdown` (the registry).

### 7.4 `tools/docs/check_reference.py`

Today it checks that every `OUTPACE_*` name in non-test string literals is documented in
`docs/configuration.md` (or a delegated page). It gains:

1. **Registry drift check.** `outpace config schema --format markdown` produces the property
   reference table; CI regenerates it and fails if the committed table in
   `docs/configuration.md` differs. Defaults, ranges and apply classes can then never drift from
   the code. (The checker runs the built binary in the CI job that already builds it; locally,
   `--schema PATH` lets it read a pre-generated schema.)
2. **Every property path documented** on the wiki Properties or Configuration page, the same way
   env names are checked today.
3. The existing env-name check stays, extended with `OUTPACE_CONFIG` and `OUTPACE_DEFAULTS_FILE`.
4. The route check picks up `/properties` and `/engine/reload` automatically from `.route(...)`.

## 8. Staged implementation plan

Each step is one issue and one PR, leaves `main` releasable, updates the wiki pages it affects in
the same PR, and states its performance impact.

1. **Property registry, no behavior change.** `props` module, `prop!` table for all 91
   properties with metadata; `config_from_env` drives env parsing through the registry; error
   messages gain paths; test that the registry's env names equal the scanned `OUTPACE_*` names
   minus test-only patterns, and that registry defaults equal `Config::default()`.
2. **Layered loader and CLI.** Layers with source tracking; TOML file (`--config`,
   `OUTPACE_CONFIG`, `--no-config`, platform default); `OUTPACE_DEFAULTS_FILE`; `--set`;
   `outpace config show|check|schema`; healthcheck through the loader; image defaults file in
   both Dockerfiles. Measure startup and binary size. Wiki: Properties (file part),
   Command-Line, Environment-Variables, Docker.
3. **Read API.** `GET /properties`, `/properties/{path}`, `/properties/defaults`, secret
   redaction, `/engine` `properties` object. Native API doc.
4. **Write path for already-live state.** `PropertyStore` with writer lock, revision,
   configured/effective, pending reporting; `PATCH /properties` with atomic validation,
   `dry_run`, `if_revision`, cross-origin and content-type guard, `local_access` metadata. Wire the
   `http_guards` scope (Host guard, media CORS, route gates for compat, search, cast, metrics),
   the origin HLS and HLS-as-TS accepting flags, and `engine.max_sessions`. Every other property is accepted as pending. Wiki:
   Properties (API part and exposure warning), Security notes.
5. **Session policy live.** `AceProvider` and `StreamManager` read `SessionPolicy` at creation;
   FFmpeg preflight in validation. Hot-path measurements required.
6. **Peer and store policy live.** Inbound atomics in `SeedRegistry`, rechoke and reaper
   observe changes, `HistoryBudget` atomic max, seed store bounds, VOD reserve.
7. **Discovery and broadcast policy live.** Non-global opt-ins out of `std::env`; replaceable
   catalog-host and resolver cells; descriptor fallback resize; broadcast registry setters;
   `diagnostics.seed_debug` from the snapshot.
8. **Save.** `POST /properties/save` with `toml_edit`, atomic write, external-edit detection,
   secret rules, `shadowed` report.
9. **Reload framework and listener units.** Unit split of `EngineRuntime`, two-phase
   `prepare`/`commit`, `POST /engine/reload` with `reread_file`, units `http`, `rtmp`, `srt`,
   `peer`, `relay`; router-by-watch; `<data_dir>/http-addr` for the healthcheck; `SIGHUP`. Measure the router swap.
10. **Declaration units.** `support` and `broadcast_sources` diff-based reload. As built, the
    pull-source policy also became a `watch` value read per reconnect (see 1.4).
11. *(Dropped by D4: no runtime unit and no degraded mode.)*
12. **Generated reference.** `outpace config schema --format markdown` output committed to
    `docs/configuration.md`, `check_reference.py` drift and path checks, `Configuration.md`
    rewrite of "How settings are applied". (Can land any time after step 1; it is listed last so
    the generated table includes the final apply classes.)

Steps 5, 6 and 7 are independent of each other after step 4. Restart-class properties need no
step of their own: they are accepted as pending from step 4 and saved from step 8.

## 9. Maintainer decisions (2026-12-07)

- **D1. Scope names.** `stream.hls.*` and `stream.recovery.*` as proposed: HLS packaging and live
  recovery serve all streams, not only broadcasts (1.1).
- **D2. No API refusals.** Every property is settable through the API; properties that name local
  files, directories or executables, or read arbitrary env vars or files, are flagged
  `local-access` for the exposure warning and metadata only (1.3, 4.6). There is no
  `property_read_only` error.
- **D3. API layer above env.** An API change wins over env and CLI until restart (3.1).
- **D4. Cache settings are restart-only.** `store.cache.type` and `store.cache.dir` are `restart`,
  so a reload never stops every session (1.4); there is no `runtime` reload unit.
- **D5. SIGHUP.** Kept as a reload trigger alongside `POST /engine/reload` (step 9).
