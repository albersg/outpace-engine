# Property Reference

(edge) Every [property](Properties) the daemon reads, in registry order. The table is the output
of `outpace config schema --format markdown`, generated from the same registry the daemon uses,
and a test fails whenever the two differ. For what each setting does and when to change it, see
[Configuration](Configuration) (by topic) or [Environment Variables](Environment-Variables)
(A to Z).

Columns:

- **Property**: the dotted name used in the [config file](Properties#the-config-file), `--set`
  and the [HTTP API](Properties#changing-properties-over-http).
- **Variable**: the `OUTPACE_*` environment variable that sets it, with any deprecated alias.
- **Type** and **Default**: the value type (with its unit) and the built-in default. Secrets show
  their built-in default too (usually empty, such as `[]` or `{}`); a configured secret value
  never appears here, and the HTTP API redacts secret defaults as well.
- **Applies**: how a change applies in this version. `now` means a `PATCH /properties` change
  takes effect when the request returns, unless it is held: behind a pending change it depends
  on, or by the running configuration itself (an embedded engine in private peer mode holds
  `compat.search.enabled`). The `PATCH` response and `pending` say what actually happened; see
  [Pending changes](Properties#pending-changes). `now (new …)` means the change takes effect at
  once, but only for what the parentheses name: a stream, HLS packager or request that is already
  running keeps the values it started with (see
  [What takes effect at once](Properties#what-takes-effect-at-once)). `reload` means the change is
  pending until a [reload](Properties#reloading) succeeds in replacing the listener it belongs to.
  `restart` means the change is kept as
  pending until the next start. A value set over HTTP is not kept across a restart: the
  restarted engine builds its values from the built-in and image defaults, the config file,
  the environment and `--set`. The change survives only when it was saved to the config file
  and no environment variable or `--set` overrides it (a saved `http.bind` stays overridden while
  `OUTPACE_BIND` is set). `GET /properties?meta=true` and `outpace config schema`
  report `now`, `reload` or `restart` as `applies`, and what a change affects as `effect`.
- **Planned apply**: the registry's apply class, which says how later versions will apply a
  change: `live` (with what it affects), `reload` (with the part of the engine restarted) or
  `restart`. It is the `apply` field of `GET /properties?meta=true` and `outpace config schema`.
- **Flags**: `secret` (the value is never shown) and `local-access` (the value names local files
  or reads the environment; see [Properties](Properties#changing-properties-over-http)).

<!-- BEGIN GENERATED: outpace config schema --format markdown -->
| Property | Variable | Type | Default | Applies | Planned apply | Flags | Description |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `engine.data_dir` | `OUTPACE_DATA_DIR` | `path` | the platform data directory joined with `outpace` | restart | restart | local-access | Directory for the identity seed, persisted broadcasts and other engine state. |
| `engine.max_sessions` | `OUTPACE_MAX_SESSIONS` | `uint (sources)` | `0` | now | live (now) |  | Most provider sessions admitted at once; 0 is unlimited. |
| `http.bind` | `OUTPACE_BIND` | `addr` | `"127.0.0.1:6878"` | reload | reload (http) |  | Address the HTTP API listens on. |
| `http.allowed_hosts` | `OUTPACE_ALLOWED_HOSTS` | `list<string>` | `[]` | now | live (now) |  | Extra Host names the HTTP API answers; `*` disables the check. |
| `http.host_check` | `OUTPACE_HOST_CHECK` | `enum(default, strict)` | `"default"` | now | live (now) |  | `strict` stops trusting single-label and local-suffix Host names. |
| `http.media_cors_origins` | `OUTPACE_MEDIA_CORS_ORIGINS` | `list<origin>` | `[]` | now | live (now) |  | Browser origins allowed to read the native media routes cross-origin. |
| `compat.enabled` | `OUTPACE_ACE_COMPAT`, `OUTPACE_EXPERIMENTAL_ACE_COMPAT` (deprecated) | `bool` | `true` | now | live (now) |  | Serve the AceStream-compatible HTTP subset. |
| `compat.ts_startup_timeout_ms` | `OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS` | `uint (ms)` | `0` | now (new requests) | live (new requests) |  | First-media deadline for direct Ace live TS requests; 0 is off. |
| `compat.search.enabled` | `OUTPACE_COMPAT_ACESTREAM_SERVICES` | `bool` | `false` | now | live (now) |  | Native external search through the AceStream services. |
| `identity.acestream.enabled` | `OUTPACE_ACESTREAM_IDENTITY` | `bool` | `false` | restart | restart |  | Present the engine as an AceStream engine. |
| `identity.acestream.version` | `OUTPACE_ACESTREAM_IDENTITY_VERSION` | `string` | `"3.2.11"` | restart | restart |  | AceStream engine version claimed by the identity. |
| `identity.acestream.platform` | `OUTPACE_ACESTREAM_IDENTITY_PLATFORM` | `enum(linux)` | linux | restart | restart |  | Platform claimed by the identity. |
| `identity.acestream.device_id` | `OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID` | `string (40 hex)` | random, saved in the data directory | restart | restart | secret | AceStream device id claimed by the identity. |
| `identity.acestream.hardware_key` | `OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY` | `string (40 hex)` | derived from this host | restart | restart | secret | Hardware key claimed by the identity. |
| `identity.acestream.asn` | `OUTPACE_ACESTREAM_IDENTITY_ASN` | `string` | looked up | restart | restart |  | Autonomous system number claimed by the identity. |
| `identity.acestream.country` | `OUTPACE_ACESTREAM_IDENTITY_COUNTRY` | `string` | looked up | restart | restart |  | Country code claimed by the identity. |
| `identity.acestream.user_agent` | `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT` | `string` | the engine's user agent | restart | restart | secret | HTTP user agent claimed by the identity. |
| `stream.session_buffer` | `OUTPACE_SESSION_BUFFER` | `uint (messages)` | `256` | now (new sessions) | live (new sessions) |  | Depth of each session's fan-out channel. |
| `stream.prefetch_pieces` | `OUTPACE_PREFETCH_PIECES` | `uint (pieces)` | `(unset)` | now (new sessions) | live (new sessions) |  | Pieces behind the live edge to start at; unset derives it. |
| `stream.skip_repeats` | `OUTPACE_SKIP_REPEATS` | `bool` | `true` | now (new sessions) | live (new sessions) |  | Leave out live video that the emitter sends a second time. |
| `stream.prebuffer.duration_ms` | `OUTPACE_PREBUFFER_MS` | `uint (ms)` | `30000` | now (new sessions) | live (new sessions) |  | Media duration buffered before playback starts; 0 disables. |
| `stream.prebuffer.max_bytes` | `OUTPACE_PREBUFFER_BYTES` | `uint (bytes)` | `134217728` | now (new sessions) | live (new sessions) |  | Byte ceiling of the startup buffer. |
| `stream.prebuffer.timeout_ms` | `OUTPACE_PREBUFFER_TIMEOUT_MS` | `uint (ms)` | `15000` | now (new sessions) | live (new sessions) |  | Longest wait for the startup buffer to fill. |
| `stream.recovery.request_timeout_ms` | `OUTPACE_REQUEST_TIMEOUT_MS` | `uint (ms)` | `1500` | now (new sessions) | live (new sessions) |  | Time a piece can go without a new chunk, of it or of a piece below it, from the peer that holds it before it is asked again. |
| `stream.recovery.stale_upstream_timeout_ms` | `OUTPACE_STALE_UPSTREAM_TIMEOUT_MS` | `uint (ms)` | `12000` | now (new sessions) | live (new sessions) |  | After first output, rebuild the peer pool after this long without progress. Output and new chunks from peers working on their assigned pieces count as progress. Before first output, a new chunk does not extend the first-output deadline. |
| `stream.recovery.request_check_interval_ms` | `OUTPACE_REQUEST_CHECK_INTERVAL_MS` | `uint (ms)` | `1000` | now (new sessions) | live (new sessions) |  | How often outstanding requests are checked for timeouts. |
| `stream.recovery.max_active_upstreams` | `OUTPACE_MAX_ACTIVE_UPSTREAMS` | `uint (peers)` | `4` | now (new sessions) | live (new sessions) |  | Upstream peers a live session downloads from at once. |
| `stream.recovery.max_parallel_connect` | `OUTPACE_MAX_PARALLEL_CONNECT` | `uint (peers)` | `12` | now (new sessions) | live (new sessions) |  | Peer connection attempts a live session runs in parallel. |
| `stream.recovery.max_piece_advance` | `OUTPACE_MAX_PIECE_ADVANCE` | `uint (pieces)` | `256` | now (new sessions) | live (new sessions) |  | How far ahead of playback a live session requests pieces. |
| `stream.recovery.max_reasm_pieces_ahead` | `OUTPACE_MAX_REASM_PIECES_AHEAD` | `uint (pieces)` | `512` | now (new sessions) | live (new sessions) |  | Pieces the reassembler holds ahead of the next one it needs. |
| `stream.hls.segment_packets` | `OUTPACE_HLS_SEGMENT_PACKETS` | `uint (188-byte packets)` | `65536` | now (new HLS packagers) | live (new HLS packagers) |  | Largest HLS segment, in TS packets. |
| `stream.hls.window_segments` | `OUTPACE_HLS_WINDOW_SEGMENTS` | `uint (segments)` | `8` | now (new HLS packagers) | live (new HLS packagers) |  | Segments kept in the live playlist. |
| `stream.hls.segment_duration_ms` | `OUTPACE_HLS_SEGMENT_DURATION_MS` | `uint (ms)` | `5000` | now (new HLS packagers) | live (new HLS packagers) |  | Target HLS segment duration. |
| `stream.hls.startup_segments` | `OUTPACE_HLS_STARTUP_SEGMENTS` | `uint (segments)` | `6` | now (new HLS packagers) | live (new HLS packagers) |  | Segments buffered before the first playlist is served. |
| `stream.hls.startup_timeout_ms` | `OUTPACE_HLS_STARTUP_TIMEOUT_MS` | `uint (ms)` | `45000` | now (new HLS packagers) | live (new HLS packagers) |  | Longest wait for the startup segments. |
| `stream.hls.history.max_seconds` | `OUTPACE_HISTORY_SECONDS` | `uint (s)` | `0` | now (new HLS packagers) | live (new HLS packagers) |  | Retained HLS history (timeshift) per source; 0 is off. |
| `stream.hls.history.max_bytes` | `OUTPACE_HISTORY_BYTES` | `uint (bytes)` | `134217728` | now (new HLS packagers) | live (new HLS packagers) |  | History byte budget per HLS source. |
| `stream.hls.history.total_bytes` | `OUTPACE_HISTORY_TOTAL_BYTES` | `uint (bytes)` | `268435456` | now | live (now) |  | History byte budget shared by every HLS source. |
| `stream.audio.hls_normalize` | `OUTPACE_HLS_AUDIO_NORMALIZE` | `bool` | `false` | now (new sessions) | live (new sessions) |  | Convert HLS audio to the fixed AAC profile. |
| `stream.audio.live_normalize` | `OUTPACE_LIVE_AUDIO_NORMALIZE` | `bool` | `false` | now (new sessions) | live (new sessions) |  | Convert shared live TS audio to the fixed AAC profile. |
| `stream.audio.ffmpeg_path` | `OUTPACE_FFMPEG_PATH` | `path` | `"ffmpeg"` | now (new sessions) | live (new sessions) | local-access | FFmpeg executable used for audio conversion. |
| `stream.origin_hls.managed` | `OUTPACE_MANAGED_HLS` | `bool` | `false` | now (new resolutions) | live (new resolutions) |  | Serve origin HLS through a bounded local relay. |
| `stream.origin_hls.as_ts` | `OUTPACE_HLS_AS_TS` | `bool` | `false` | now (new requests) | live (new requests) |  | Serve origin HLS from `/ace/getstream` as one MPEG-TS body. |
| `peer.listen` | `OUTPACE_PEER_LISTEN` | `addr` | `"0.0.0.0:8621"` | reload | reload (peer) |  | Address the peer-protocol listener binds to. |
| `peer.seeding.enabled` | `OUTPACE_ENABLE_SEEDING` | `bool` | `true` | restart | live (new sessions) |  | Upload to peers over connections the engine opens. |
| `peer.inbound.enabled` | `OUTPACE_ENABLE_INBOUND` | `bool` | `true` | reload | reload (peer) |  | Accept inbound peer connections and seed them. |
| `peer.inbound.adopt` | `OUTPACE_ADOPT_INBOUND` | `bool` | `false` | restart | live (new inbound connections) |  | Offer inbound peers to the live pool as download sources. |
| `peer.inbound.max_connections` | `OUTPACE_MAX_INBOUND` | `uint (connections)` | `64` | now | live (now) |  | Most inbound peer connections retained; 0 acts as 1. |
| `peer.inbound.max_per_stream` | `OUTPACE_MAX_INBOUND_PER_STREAM` | `uint (connections)` | `16` | now | live (now) |  | Most inbound connections per stream; 0 disables the per-stream cap. |
| `peer.inbound.max_unchoked` | `OUTPACE_MAX_UNCHOKED` | `uint (peers)` | `8` | now | live (now) |  | Stable unchoked peers per served stream, plus one optimistic slot. |
| `peer.port_mapping.enabled` | `OUTPACE_ENABLE_PORT_MAPPING` | `bool` | `false` | reload | reload (peer) |  | Map the peer port on the home gateway. |
| `peer.port_mapping.backend` | `OUTPACE_PORT_MAP_BACKEND` | `enum(auto, upnp, natpmp, none)` | `"auto"` | reload | reload (peer) |  | Gateway protocol used for port mapping. |
| `peer.port_mapping.external_port` | `OUTPACE_PORT_MAP_EXTERNAL_PORT` | `uint (port)` | `(unset)` | reload | reload (peer) |  | External port requested on the gateway; unset uses the peer port. |
| `store.seed.max_bytes` | `OUTPACE_SEED_STORE_BYTES` | `uint (bytes)` | `134217728` | now (new stores) | live (new stores) |  | Byte ceiling of each shared reseed store. |
| `store.seed.retention_secs` | `OUTPACE_SEED_RETENTION_SECS` | `uint (s)` | `45` | now (new stores) | live (new stores) |  | Recent live data kept for reseeding; 0 keeps the byte bound only. |
| `store.seed.ttl_secs` | `OUTPACE_SEED_TTL_SECS` | `uint (s)` | `300` | now | live (now) |  | Idle time after which an ownerless seed entry is evicted; 0 disables the reaper. |
| `store.cache.type` | `OUTPACE_CACHE_TYPE` | `enum(memory, disk)` | `"memory"` | restart | restart |  | Backend the seed store keeps piece data in. |
| `store.cache.dir` | `OUTPACE_CACHE_DIR` | `path` | `cache` under the data directory | restart | restart | local-access | Root of the disk cache; wiped at startup. |
| `store.vod_disk_reserve_bytes` | `OUTPACE_VOD_DISK_RESERVE_BYTES` | `uint (bytes)` | `268435456` | now (new VOD starts) | live (new VOD starts) |  | Free space a disk-mode VOD download leaves on the cache filesystem. |
| `discovery.trackers` | `OUTPACE_TRACKERS` | `list<URL>` | the built-in public tracker | restart | live (new broadcast identities and content-id lookups) |  | Extra trackers to announce to and ask. |
| `discovery.bootstrap_peers` | `OUTPACE_ACE_PEERS` | `list<IPv4 address>` | `[]` | restart | live (new sessions) |  | Peers every session dials first. |
| `discovery.tracker_allow_non_global` | `OUTPACE_TRACKER_ALLOW_NON_GLOBAL` | `bool` | `false` | now | live (now) |  | Allow trackers on non-global addresses (env: exact `1`). |
| `discovery.transport_allow_non_global` | `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT` | `bool` | `false` | now | live (now) |  | Allow transport-file fetches from non-global addresses (env: exact `1`). |
| `discovery.bep9_content_id_fallback` | `OUTPACE_BEP9_CONTENT_ID_FALLBACK` | `bool` | `false` | restart | live (new resolutions) |  | Allow the raw-transport-hash BEP-9 content-id fallback. |
| `discovery.catalog_hosts` | `OUTPACE_CATALOG_HOSTS` | `list<host[:port]>` | `(built-in)` | now | live (now) |  | Ordered catalog endpoints for content-id lookups. |
| `discovery.descriptor_fallback_entries` | `OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES` | `uint (descriptors)` | `64` | now | live (now) |  | Last-known-good descriptors kept for catalog outages; 0 disables. |
| `discovery.resolvers` | `OUTPACE_RESOLVERS` | `list<resolver spec>` | `[]` | now (new lookups) | live (new lookups) | secret, local-access | Open resolvers asked for names. |
| `discovery.resolver_attesters` | `OUTPACE_RESOLVER_ATTESTERS` | `list<64-hex ed25519 key>` | `[]` | now (new lookups) | live (new lookups) |  | Trusted resolver attestation keys. |
| `relay.bind` | `OUTPACE_RESOLVER_BIND` | `addr` | `(unset)` | reload | reload (relay) |  | Address the resolver relay listens on; unset turns the relay off. |
| `relay.tokens` | `OUTPACE_RESOLVER_TOKENS` | `list<string>` | `[]` | reload | reload (relay) | secret | Bearer tokens the relay accepts. |
| `relay.tokens_file` | `OUTPACE_RESOLVER_TOKENS_FILE` | `path` | `(unset)` | reload | reload (relay) | local-access | File of relay bearer tokens, one per line. |
| `relay.rate_per_minute` | `OUTPACE_RESOLVER_RATE` | `uint (names per minute per token)` | `120` | reload | reload (relay) |  | Names each token may resolve per minute. |
| `relay.cache_entries` | `OUTPACE_RESOLVER_CACHE_ENTRIES` | `uint (entries)` | `1024` | reload | reload (relay) |  | Cached relay answers; 0 disables the cache. |
| `relay.attestation_key_file` | `OUTPACE_RESOLVER_ATTESTATION_KEY_FILE` | `path` | `(unset)` | reload | reload (relay) | local-access | File holding the relay's ed25519 attestation seed. |
| `broadcast.ingest.rtmp.bind` | `OUTPACE_RTMP_BIND` | `addr` | `"127.0.0.1:1935"` | reload | reload (rtmp) |  | Address the RTMP ingest listener binds to. |
| `broadcast.ingest.srt.bind` | `OUTPACE_SRT_BIND` | `addr` | `(unset)` | reload | reload (srt) |  | Address the SRT ingest listener binds to; unset turns it off. |
| `broadcast.ingest.srt.passphrase_file` | `OUTPACE_SRT_PASSPHRASE_FILE` | `path` | `(unset)` | reload | reload (srt) | local-access | File holding the SRT passphrase. |
| `broadcast.ingest.srt.latency_ms` | `OUTPACE_SRT_LATENCY_MS` | `uint (ms)` | `120` | reload | reload (srt) |  | SRT receive latency. |
| `broadcast.ingest.srt.max_connections` | `OUTPACE_SRT_MAX_CONNECTIONS` | `uint (connections)` | `4` | reload | reload (srt) |  | Concurrent SRT publishers. |
| `broadcast.sources` | `OUTPACE_BROADCAST_SOURCES` | `map` | `{}` | reload | reload (broadcast_sources) | secret | Declared pull sources, by broadcast name. |
| `broadcast.sources_allow_non_global` | `OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE` | `bool` | `false` | now (new source attachments and reconnects) | live (new source attachments and reconnects) |  | Allow pull sources on non-global addresses (env: exact `1`). |
| `broadcast.options` | `OUTPACE_BROADCAST_OPTIONS` | `map` | `{}` | now (new identity admissions) | live (new identity admissions) |  | Origination profiles, by broadcast name. |
| `broadcast.catalog_register` | `OUTPACE_BROADCAST_CATALOG_REGISTER` | `bool` | `false` | now | live (now) |  | Register public broadcasts with the AceStream catalog. |
| `broadcast.key_names` | `OUTPACE_BROADCAST_KEY_NAMES` | `bool` | `false` | now (new identity admissions) | live (new identity admissions) |  | Give every broadcast a self-certifying `key:` name. |
| `support.sources` | `OUTPACE_SUPPORT_SOURCES` | `map` | `(unset)` | reload | reload (support) | secret | Autonomous support sources. |
| `cast.enabled` | `OUTPACE_ENABLE_CAST` | `bool` | `false` | now | live (now) |  | Serve the DLNA/UPnP casting routes. |
| `proxy.url` | `OUTPACE_PROXY` | `string` | `(unset)` | restart | restart | secret | Outbound SOCKS5 proxy URL. |
| `proxy.mode` | `OUTPACE_PROXY_MODE` | `enum(off, on, fallback)` | `"off"` | restart | restart |  | When peer, tracker and catalog connections use the proxy. |
| `private.peers` | `OUTPACE_PRIVATE_PEERS` | `list<IPv4 address>` | `(unset)` | restart | restart | secret | Private peer mode: the only peers the engine contacts. |
| `private.descriptors` | `OUTPACE_PRIVATE_DESCRIPTORS` | `map` | `(unset)` | restart | restart | secret, local-access | Private-mode descriptor files, by alias. |
| `diagnostics.metrics.enabled` | `OUTPACE_METRICS` | `bool` | `false` | now | live (now) |  | Serve Prometheus metrics at `/metrics`. |
| `diagnostics.seed_debug` | `OUTPACE_SEED_DEBUG` | `bool` | `false` | now (new seeding sessions) | live (new seeding sessions) |  | Log seeding sessions in detail (env: set with any value). |
<!-- END GENERATED -->
