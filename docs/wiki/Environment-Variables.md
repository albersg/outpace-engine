# Environment Variables

Every `OUTPACE_*` variable the daemon reads, A to Z. Each name links to its topic on the
[Configuration](Configuration) page, which explains accepted values, validation and when to
change it. See [Command Line](Command-Line) for commands and flags.

(edge) Each variable sets one [property](Properties), named in the **Property** column, which
the [config file](Properties#the-config-file) and `--set` can set too. A variable outranks the
config file and the image defaults file, and `--set` outranks the variable; see
[where a value comes from](Properties#where-a-value-comes-from). `OUTPACE_CONFIG` and
`OUTPACE_DEFAULTS_FILE` set no property: they choose those files. The
[Property Reference](Property-Reference) lists every property with its type and default.

Restart the daemon after any change to a variable. (edge) The same settings can also be changed
over HTTP while the daemon runs; some apply at once, the listener settings with a
[reload](Properties#reloading) and the rest at the next start. See
[Properties](Properties#changing-properties-over-http) and the
[Property Reference](Property-Reference). Booleans accept exactly `1`, `true`, `0` or `false`.
Variables marked "exact `1`" turn on only for the string `1`. **Avail.** says where a variable
is available: **all** means every release (v1.0.0 and later); **1.1.0**, **1.2.0**, **1.3.0**,
**1.4.0** and **1.5.0** mean that release and later (also in `edge` and builds from `main`); **edge** means
current `main` and the `edge` image, not yet in a numbered release;
**srt build** requires the optional `srt` feature.
See [Releases and Versions](Releases-and-Versions) for publication status.

Values must be valid UTF-8, except for file and directory paths. The path variables
`OUTPACE_DATA_DIR`, `OUTPACE_CACHE_DIR`, `OUTPACE_FFMPEG_PATH`, `OUTPACE_SRT_PASSPHRASE_FILE`,
`OUTPACE_RESOLVER_TOKENS_FILE` and `OUTPACE_RESOLVER_ATTESTATION_KEY_FILE` accept any bytes
the operating system allows in a path. Any other variable set to a non-UTF-8 value stops startup
with an error that names it, usually `<property> (OUTPACE_X) must be valid UTF-8`; it is never silently
treated as unset. `OUTPACE_SEED_DEBUG` is the one exception: it only checks whether the variable
is set. Unset variables keep their defaults.

| Variable | Property | Default | Avail. | Purpose |
| --- | --- | --- | --- | --- |
| [`OUTPACE_ACE_COMPAT`](Configuration#acestream-compatibility-api) | `compat.enabled` | `true` | all | Serve the AceStream-compatible `/ace/*` and `/server/api` routes. Set `0` to turn them off. The default was `false` through v1.2.1. |
| [`OUTPACE_COMPAT_ACESTREAM_SERVICES`](Configuration#acestream-search-services) | `compat.search.enabled` | `false` | all | Separate opt-in for external stream-name search. |
| [`OUTPACE_ACE_PEERS`](Configuration#discovery-trackers-and-resolution) | `discovery.bootstrap_peers` | unset | all | Extra bootstrap peers, as `IPv4:port` separated by commas. |
| [`OUTPACE_ACESTREAM_IDENTITY`](Configuration#acestream-identity) | `identity.acestream.enabled` | `false` | 1.1.0 | Present the official engine's identity on the public network. |
| [`OUTPACE_ACESTREAM_IDENTITY_ASN`](Configuration#acestream-identity) | `identity.acestream.asn` | looked up | 1.1.0 | Autonomous system number. Set together with the country. |
| [`OUTPACE_ACESTREAM_IDENTITY_COUNTRY`](Configuration#acestream-identity) | `identity.acestream.country` | looked up | 1.1.0 | ISO country code. Set together with the ASN. |
| [`OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID`](Configuration#acestream-identity) | `identity.acestream.device_id` | random, saved | 1.1.0 | 40-hex device id. Saved under the data directory when unset. |
| [`OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY`](Configuration#acestream-identity) | `identity.acestream.hardware_key` | from this host | 1.1.0 | 40-hex hardware key. Required where memory size can't be read. |
| [`OUTPACE_ACESTREAM_IDENTITY_PLATFORM`](Configuration#acestream-identity) | `identity.acestream.platform` | `linux` | 1.1.0 | Claimed platform. Only `linux` is accepted. |
| [`OUTPACE_ACESTREAM_IDENTITY_USER_AGENT`](Configuration#acestream-identity) | `identity.acestream.user_agent` | engine UA | 1.1.0 | The one outbound User-Agent under camouflage. |
| [`OUTPACE_ACESTREAM_IDENTITY_VERSION`](Configuration#acestream-identity) | `identity.acestream.version` | `3.2.11` | 1.1.0 | Claimed engine version, `X.Y.Z`. |
| [`OUTPACE_ADOPT_INBOUND`](Configuration#seeding-and-inbound-peers) | `peer.inbound.adopt` | `false` | 1.5.0 | Also download a live stream from inbound peers whose window is current enough. See [Seeding and Peers](Seeding-and-Peers#inbound-peers-as-download-sources). |
| [`OUTPACE_ALLOWED_HOSTS`](Configuration#allowed-host-names) | `http.allowed_hosts` | unset | 1.5.0 | Extra `Host` names the HTTP API answers, comma-separated (`*.suffix` for subdomains, `*` for any). Other public DNS names get `403` (DNS-rebinding guard). |
| [`OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE`](Configuration#broadcasting-and-ingest) | `broadcast.sources_allow_non_global` | off | all | Exact `1`: allow private and loopback broadcast pull sources. |
| [`OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT`](Configuration#discovery-trackers-and-resolution) | `discovery.transport_allow_non_global` | off | all | Exact `1`: allow transport-file URLs on private hosts. |
| [`OUTPACE_BEP9_CONTENT_ID_FALLBACK`](Configuration#discovery-trackers-and-resolution) | `discovery.bep9_content_id_fallback` | `false` | all | Resolve content ids from peer metadata when the catalog fails. |
| [`OUTPACE_BIND`](Configuration#network-and-listeners) | `http.bind` | `127.0.0.1:6878` | all | HTTP API address. The container image's defaults file sets `0.0.0.0:6878`. [Casting](Casting) needs a LAN address. Anyone who can reach it sees viewers' IP addresses in `/streams` and swarm peer addresses in `/streams/<network>/<id>/peers`. |
| [`OUTPACE_BROADCAST_OPTIONS`](Configuration#broadcasting-and-ingest) | `broadcast.options` | `{}` | all | Per-broadcast metadata profiles (JSON), plus the catalog `register` opt-in from v1.5.0. |
| [`OUTPACE_BROADCAST_CATALOG_REGISTER`](Configuration#broadcasting-and-ingest) | `broadcast.catalog_register` | `false` | 1.3.0 | Register every public broadcast with the AceStream catalog. Without it, single broadcasts can still opt in (`outpace broadcast --register`, edge). |
| [`OUTPACE_BROADCAST_KEY_NAMES`](Configuration#broadcasting-and-ingest) | `broadcast.key_names` | `false` | 1.5.0 | Give every broadcast a self-certifying [key name](Broadcasting#key-names) published in the DHT. Without it, single broadcasts can opt in (`--key-name`, a profile's `key_name`). |
| [`OUTPACE_BROADCAST_SOURCES`](Configuration#broadcasting-and-ingest) | `broadcast.sources` | `{}` | all | HTTP(S) MPEG-TS pull sources started at boot (JSON); (edge) a change applies with a reload. Treat as a secret. |
| [`OUTPACE_CACHE_DIR`](Configuration#storage-and-cache) | `store.cache.dir` | `<data dir>/cache` | all | Disk-cache root. Wiped at startup. |
| [`OUTPACE_CACHE_TYPE`](Configuration#storage-and-cache) | `store.cache.type` | `memory` | all | Where seeding pieces are kept: `memory` or `disk`. |
| [`OUTPACE_CATALOG_HOSTS`](Configuration#catalog-hosts) | `discovery.catalog_hosts` | built-in hosts | 1.5.0 | Catalog endpoints for content-id and infohash lookups, tried in order and replacing the built-in list: comma-separated `host[:port]`, port `8081` by default, at most 8. |
| [`OUTPACE_CONFIG`](Properties#which-file) | none: selects the source | platform default | edge | The engine [config file](Properties#the-config-file). `--config` overrides it and `--no-config` ignores it. The container image sets `/var/lib/outpace/outpace.toml`. A missing file sets nothing, except under the [Windows service](Deployment#windows-service), which refuses to start without a file it names. |
| [`OUTPACE_DATA_DIR`](Configuration#storage-and-cache) | `engine.data_dir` | platform data dir + `outpace` | all | Identity and broadcast state. The container image's defaults file sets `/var/lib/outpace`. |
| [`OUTPACE_DEFAULTS_FILE`](Properties#where-a-value-comes-from) | none: selects the source | unset | edge | A distribution's [image defaults file](Properties#where-a-value-comes-from), below the config file and the environment. The container image sets `/usr/share/outpace/image-defaults.toml`. The file must exist. |
| [`OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES`](Configuration#last-known-good-descriptors) | `discovery.descriptor_fallback_entries` | `64` | 1.4.0 | Content ids whose last catalog descriptor is kept to play while the catalog is unreachable. `0` turns it off. |
| [`OUTPACE_ENABLE_CAST`](Configuration#casting) | `cast.enabled` | `false` | 1.2.0 | Add the `/cast/*` routes for DLNA/UPnP renderers. Needs a LAN `OUTPACE_BIND`. |
| [`OUTPACE_ENABLE_INBOUND`](Configuration#seeding-and-inbound-peers) | `peer.inbound.enabled` | `true` | all | Accept inbound peers and announce to trackers and the DHT. |
| [`OUTPACE_ENABLE_PORT_MAPPING`](Configuration#nat-and-port-mapping) | `peer.port_mapping.enabled` | `false` | all | Ask the router to open the peer port with UPnP or NAT-PMP. |
| [`OUTPACE_ENABLE_SEEDING`](Configuration#seeding-and-inbound-peers) | `peer.seeding.enabled` | `true` | all | Upload to the peers you download from. |
| [`OUTPACE_EXPERIMENTAL_ACE_COMPAT`](Configuration#acestream-compatibility-api) | `compat.enabled` | unset | all | Deprecated name for `OUTPACE_ACE_COMPAT`. |
| [`OUTPACE_FFMPEG_PATH`](Configuration#audio-normalisation) | `stream.audio.ffmpeg_path` | `ffmpeg` | all | FFmpeg executable, used only for audio normalisation. |
| [`OUTPACE_HISTORY_BYTES`](Configuration#timeshift) | `stream.hls.history.max_bytes` | 128 MiB | all | Timeshift memory per source. |
| [`OUTPACE_HISTORY_SECONDS`](Configuration#timeshift) | `stream.hls.history.max_seconds` | `0` (off) | all | How far back viewers can rewind, up to 3600 seconds. |
| [`OUTPACE_HISTORY_TOTAL_BYTES`](Configuration#timeshift) | `stream.hls.history.total_bytes` | 256 MiB | all | Timeshift memory shared by all sources. |
| [`OUTPACE_HLS_AS_TS`](Configuration#managed-hls-origins) | `stream.origin_hls.as_ts` | `false` | 1.5.0 | Serve HLS-origin descriptors from `/ace/getstream` as MPEG-TS. |
| [`OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS`](Configuration#acestream-compatibility-api) | `compat.ts_startup_timeout_ms` | `0` | next | Wait for initial media on direct Ace live TS GET requests. |
| [`OUTPACE_HLS_AUDIO_NORMALIZE`](Configuration#audio-normalisation) | `stream.audio.hls_normalize` | `false` | all | Convert AC-3 or MPEG audio to ADTS AAC for live HLS only. E-AC-3 and LATM-AAC conversion is edge-only until a numbered release. |
| [`OUTPACE_HLS_SEGMENT_DURATION_MS`](Configuration#hls) | `stream.hls.segment_duration_ms` | `5000` | all | Target HLS segment length. |
| [`OUTPACE_HLS_SEGMENT_PACKETS`](Configuration#hls) | `stream.hls.segment_packets` | `65536` | all | Size ceiling per segment, in 188-byte packets. |
| [`OUTPACE_HLS_STARTUP_SEGMENTS`](Configuration#hls) | `stream.hls.startup_segments` | `6` | all | Segments ready before the first playlist is returned. |
| [`OUTPACE_HLS_STARTUP_TIMEOUT_MS`](Configuration#hls) | `stream.hls.startup_timeout_ms` | `45000` | all | HLS startup wait before answering `503`. |
| [`OUTPACE_HLS_WINDOW_SEGMENTS`](Configuration#hls) | `stream.hls.window_segments` | `8` | all | Segments kept in the live playlist. |
| [`OUTPACE_HOST_CHECK`](Configuration#allowed-host-names) | `http.host_check` | `default` | 1.5.0 | `strict`: stop trusting single-label and `.local`/`.lan`/`.internal`/`.home.arpa`/`.localdomain` names without an `OUTPACE_ALLOWED_HOSTS` entry. |
| [`OUTPACE_LIVE_AUDIO_NORMALIZE`](Configuration#audio-normalisation) | `stream.audio.live_normalize` | `false` | all | Convert audio once per source, for TS and HLS. |
| [`OUTPACE_MANAGED_HLS`](Configuration#managed-hls-origins) | `stream.origin_hls.managed` | `false` | all | Relay HLS-origin descriptors locally instead of redirecting players. |
| [`OUTPACE_MEDIA_CORS_ORIGINS`](Configuration#media-cors-for-direct-video) | `http.media_cors_origins` | unset | edge | Exact browser origins (`scheme://host[:port]`, comma-separated) allowed to read live HLS, TS, VOD and managed-HLS media cross-origin, for the [dashboard's](Dashboard#direct-video) direct video. JSON, control and `/ace/*` routes never get CORS. |
| [`OUTPACE_MAX_ACTIVE_UPSTREAMS`](Configuration#live-recovery-advanced) | `stream.recovery.max_active_upstreams` | `4` | all | Peers one stream downloads from at once. |
| [`OUTPACE_MAX_INBOUND`](Configuration#seeding-and-inbound-peers) | `peer.inbound.max_connections` | `64` | all | Total inbound peer connections. |
| [`OUTPACE_MAX_INBOUND_PER_STREAM`](Configuration#seeding-and-inbound-peers) | `peer.inbound.max_per_stream` | `16` | all | Inbound connections per stream. `0` means no per-stream cap. |
| [`OUTPACE_MAX_PARALLEL_CONNECT`](Configuration#live-recovery-advanced) | `stream.recovery.max_parallel_connect` | `12` | all | Peers dialled at once while searching. |
| [`OUTPACE_MAX_PIECE_ADVANCE`](Configuration#live-recovery-advanced) | `stream.recovery.max_piece_advance` | `256` | all | Pieces scheduled in one forward step. |
| [`OUTPACE_MAX_REASM_PIECES_AHEAD`](Configuration#live-recovery-advanced) | `stream.recovery.max_reasm_pieces_ahead` | `512` | all | Pieces accepted ahead of the playback cursor. |
| [`OUTPACE_MAX_SESSIONS`](Configuration#limits-and-admission) | `engine.max_sessions` | `0` (unlimited) | all | Cap on concurrent sources. |
| [`OUTPACE_MAX_UNCHOKED`](Configuration#seeding-and-inbound-peers) | `peer.inbound.max_unchoked` | `8` | all | Stable desired unchoke count per stream, plus one rotating optimistic peer. `0` still selects one optimistic peer; this is not an instantaneous wire-visible cap. |
| [`OUTPACE_METRICS`](Configuration#diagnostics) | `diagnostics.metrics.enabled` | `false` | all | Serve Prometheus metrics at `GET /metrics`. |
| [`OUTPACE_PEER_LISTEN`](Configuration#network-and-listeners) | `peer.listen` | `0.0.0.0:8621` | all | TCP peer listener. Its port is also the announced port. |
| [`OUTPACE_PORT_MAP_BACKEND`](Configuration#nat-and-port-mapping) | `peer.port_mapping.backend` | `auto` | all | `auto`, `upnp`, `natpmp` or `none`. |
| [`OUTPACE_PORT_MAP_EXTERNAL_PORT`](Configuration#nat-and-port-mapping) | `peer.port_mapping.external_port` | the peer port | all | External port to request from the router. |
| [`OUTPACE_PREBUFFER_BYTES`](Configuration#playback-and-startup-buffering) | `stream.prebuffer.max_bytes` | 128 MiB | all | Cap on the startup buffer. |
| [`OUTPACE_PREBUFFER_MS`](Configuration#playback-and-startup-buffering) | `stream.prebuffer.duration_ms` | `30000` | all | Media to collect before playback starts. `0` disables it. |
| [`OUTPACE_PREBUFFER_TIMEOUT_MS`](Configuration#playback-and-startup-buffering) | `stream.prebuffer.timeout_ms` | `15000` | all | Longest startup wait after the first media byte. |
| [`OUTPACE_PREFETCH_PIECES`](Configuration#playback-and-startup-buffering) | `stream.prefetch_pieces` | automatic | all | Pieces behind the live edge to start at. |
| [`OUTPACE_PRIVATE_DESCRIPTORS`](Configuration#private-peers-and-descriptors) | `private.descriptors` | unset | all | Local descriptor files, as an alias-to-path JSON object. |
| [`OUTPACE_PRIVATE_PEERS`](Configuration#private-peers-and-descriptors) | `private.peers` | unset | all | Allowlist that switches on private peer mode. |
| [`OUTPACE_PROXY`](Configuration#outbound-proxy) | `proxy.url` | unset | 1.2.0 | SOCKS5 proxy for peer, tracker and catalog connections, `socks5://[user:password@]host:port`. Treat as a secret when it has credentials. |
| [`OUTPACE_PROXY_MODE`](Configuration#outbound-proxy) | `proxy.mode` | `off` | 1.2.0 | `off`, `on` or `fallback` (proxy only after a live start finds no peers). |
| [`OUTPACE_REQUEST_CHECK_INTERVAL_MS`](Configuration#live-recovery-advanced) | `stream.recovery.request_check_interval_ms` | `1000` | all | How often outstanding piece requests are checked. |
| [`OUTPACE_REQUEST_TIMEOUT_MS`](Configuration#live-recovery-advanced) | `stream.recovery.request_timeout_ms` | `1500` | all | Wait before retrying a piece. A new chunk of a piece from the peer that holds it delays the retry of that piece and of the pieces above it, not of the pieces below it. The next needed piece can get up to two backup requests, the first at half this timeout or sooner. |
| [`OUTPACE_RESOLVERS`](Configuration#discovery-trackers-and-resolution) | `discovery.resolvers` | unset | 1.5.0 | Your own [open resolvers](Resolvers), asked for content ids and infohashes after the catalog, the first a second later and each next one a second after that: comma-separated `https://` URLs, each with optional `token-file=`, `token-env=`, `trust=` and `attesters=` options, at most 4. Also takes `file:///path` [bundle files](Resolvers#bundle-files-as-sources) with `signer=`, `trust=` (default `none` without `signer=`) and `attesters=`. The project runs none. |
| [`OUTPACE_RESOLVER_ATTESTATION_KEY_FILE`](Configuration#resolver-relay) | `relay.attestation_key_file` | unset | 1.5.0 | Relay mode: file holding a 64-hex ed25519 secret seed. The relay then attests the content-id answers it serves (unless a chain already holds four attestations) and lists the public key in `/v1/info`. See [Resolvers](Resolvers#running-a-relay). |
| [`OUTPACE_RESOLVER_ATTESTERS`](Configuration#discovery-trackers-and-resolution) | `discovery.resolver_attesters` | unset | 1.5.0 | Trusted resolver attestation keys, comma-separated 64-hex ed25519 public keys, for resolvers and bundles. See [Resolvers](Resolvers#what-is-checked). |
| [`OUTPACE_RESOLVER_BIND`](Configuration#resolver-relay) | `relay.bind` | unset (off) | 1.5.0 | Relay mode: serve the open resolver API `/v1` on this address, its own listener. Any address other than loopback needs tokens, or startup fails. See [Resolvers](Resolvers#running-a-relay). |
| [`OUTPACE_RESOLVER_CACHE_ENTRIES`](Configuration#resolver-relay) | `relay.cache_entries` | `1024` | 1.5.0 | Relay mode: answers and published key names kept in the relay's cache (also bounded to 16 MiB), `0`–`16384`, `0` = no cache and no publishing. |
| [`OUTPACE_RESOLVER_RATE`](Configuration#resolver-relay) | `relay.rate_per_minute` | `120` | 1.5.0 | Relay mode: names per minute per token, `32`–`100000`. Each name in a batch counts; a published key name counts as 4. |
| [`OUTPACE_RESOLVER_TOKENS`](Configuration#resolver-relay) | `relay.tokens` | unset | 1.5.0 | Relay mode: accepted bearer tokens, comma-separated. Treat as a secret. |
| [`OUTPACE_RESOLVER_TOKENS_FILE`](Configuration#resolver-relay) | `relay.tokens_file` | unset | 1.5.0 | Relay mode: file of accepted bearer tokens, one per line (`#` comments and blank lines skipped). (edge) Both relay files must be regular files of at most 1 MiB. |
| [`OUTPACE_RTMP_BIND`](Configuration#network-and-listeners) | `broadcast.ingest.rtmp.bind` | `127.0.0.1:1935` | all | RTMP ingest address. The container image's defaults file sets `0.0.0.0:1935`. |
| [`OUTPACE_SEED_DEBUG`](Configuration#diagnostics) | `diagnostics.seed_debug` | unset | all | Log every inbound seeding message. Very verbose. |
| [`OUTPACE_SEED_RETENTION_SECS`](Configuration#storage-and-cache) | `store.seed.retention_secs` | `45` | all | Seconds of recent pieces kept per live stream. |
| [`OUTPACE_SEED_STORE_BYTES`](Configuration#storage-and-cache) | `store.seed.max_bytes` | 128 MiB | all | Ceiling on retained pieces per stream. |
| [`OUTPACE_SEED_TTL_SECS`](Configuration#seeding-and-inbound-peers) | `store.seed.ttl_secs` | `300` | all | Safety net that frees seeding data nothing owns. |
| [`OUTPACE_SESSION_BUFFER`](Configuration#playback-and-startup-buffering) | `stream.session_buffer` | `256` | all | Per-viewer fan-out queue depth. |
| [`OUTPACE_SKIP_REPEATS`](Configuration#playback-and-startup-buffering) | `stream.skip_repeats` | `true` | edge | Leave out live video that the broadcaster sends twice. |
| [`OUTPACE_SRT_BIND`](Configuration#broadcasting-and-ingest) | `broadcast.ingest.srt.bind` | unset (off) | srt build | SRT ingest address (UDP). |
| [`OUTPACE_SRT_LATENCY_MS`](Configuration#broadcasting-and-ingest) | `broadcast.ingest.srt.latency_ms` | `120` | srt build | SRT receiver latency, 20–2000 ms. |
| [`OUTPACE_SRT_MAX_CONNECTIONS`](Configuration#broadcasting-and-ingest) | `broadcast.ingest.srt.max_connections` | `4` | srt build | Simultaneous SRT connections, 1–16. |
| [`OUTPACE_SRT_PASSPHRASE_FILE`](Configuration#broadcasting-and-ingest) | `broadcast.ingest.srt.passphrase_file` | unset | srt build | SRT passphrase file. Required with `OUTPACE_SRT_BIND`. |
| [`OUTPACE_STALE_UPSTREAM_TIMEOUT_MS`](Configuration#live-recovery-advanced) | `stream.recovery.stale_upstream_timeout_ms` | `12000` | all | After first output, rebuild the peer pool after this long without progress. Output and new chunks from peers working on their assigned pieces count as progress. Before first output, a new chunk does not extend the first-output deadline. |
| [`OUTPACE_SUPPORT_SOURCES`](Configuration#support-sources) | `support.sources` | unset (off) | all | Streams kept running and seeding with no viewer (JSON); (edge) a change applies with a reload. |
| [`OUTPACE_TRACKER_ALLOW_NON_GLOBAL`](Configuration#discovery-trackers-and-resolution) | `discovery.tracker_allow_non_global` | off | all | Exact `1`: allow announcing to trackers on private addresses. |
| [`OUTPACE_TRACKERS`](Configuration#broadcasting-and-ingest) | `discovery.trackers` | built-in public tracker | all | Trackers written into new broadcasts. From v1.5.0, also extra trackers for content-id lookups through the peer-metadata fallback. |
| [`OUTPACE_VOD_DISK_RESERVE_BYTES`](Configuration#vod-free-space-check) | `store.vod_disk_reserve_bytes` | 256 MiB | 1.2.0 | Free space a disk-cached VOD download must leave. For multi-file VOD, v1.5.0 and later apply the check to the selected file's covering pieces. |

Variables named `OUTPACE_TEST_*`, `OUTPACE_DHT_COMPARE_*` or `OUTPACE_RUN_*` belong to the test
suite. The repository's Compose file also reads `OUTPACE_IMAGE`, `OUTPACE_HTTP_HOST`,
`OUTPACE_HTTP_PORT`, `OUTPACE_RTMP_HOST` and `OUTPACE_RTMP_PORT`; see
[Configuration](Configuration#docker-compose-variables).
