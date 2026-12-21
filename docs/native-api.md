# Native CLI and HTTP API

The native CLI and HTTP routes are Outpace's supported integration surface. They are suitable for
players such as VLC, media servers such as Jellyfin, and playlist/proxy tools such as dispatcharr.
Playback requests start and share sessions, while status routes observe sessions already active.

Examples use `http://127.0.0.1:6878` and the built-in `ace` network. On live
`/streams/ace/` routes, a bare 40-character hex `<id>` is a **content id**, matching
compat `id=`. `cid:<content-id>` is its explicit alias; `ih:<infohash>` explicitly
selects a swarm with a verified descriptor (see [Infohash inputs](#infohash-inputs)).
Transport-url ids (`turl-…`) remain supported. VOD requires `cid:` or a transport-url id.

Hex values are normalized to lowercase. Bare content ids and their `cid:` aliases
share one session across TS, HLS, segment, status and DELETE routes. Native session
lists, status responses and HLS URLs return canonical `cid:` or `ih:` identifiers.
Malformed explicit hex selectors return `400`; status and segment requests never
start sessions. Other provider networks keep their own identifier semantics.

**Migration:** native live bare hex ids previously meant infohashes. Existing
infohash playlists must now use `ih:<infohash>`; there is no implicit infohash
fallback after a content-id resolution failure. Compat `infohash=`/`magnet=` and
CLI inputs retain their existing meanings.

## CLI

| Command | Behavior |
| --- | --- |
| `outpace serve` | Runs the native HTTP API, RTMP ingest, and enabled peer services. With no command, Outpace defaults to `serve`. |
| `outpace play <input>` | Writes live MPEG-TS bytes to stdout. Diagnostics go to stderr, so redirection and piping are safe. Accepts `acestream://`, `acestream:?`, `magnet:`, HTTP(S) transport-file, and `local:<alias>` ([private descriptor](private-peer-mode.md)) inputs; infohash and magnet inputs fail closed (no verified descriptor in a one-shot process). `--peer IPv4:PORT` (repeatable) adds a bootstrap peer. |
| `outpace play --vod <input>` | Downloads a single-file VOD, verifies every piece, and writes the file to stdout. |
| `outpace broadcast <name>` | Creates or resumes a broadcast, prints HTTP/RTMP ingest and playback metadata to stderr, and runs the server. `--public-host <host>` sets the host printed in ingest and transport URLs. Refused with `OUTPACE_PROXY_MODE=on`, since peers cannot reach the engine. |
| `outpace healthcheck` | Sends one `GET /healthz` to a running daemon and exits `0` on an HTTP `200`, `1` otherwise. `--addr IP:PORT` defaults to the address the daemon recorded in `<data_dir>/http-addr` (edge; written at startup and after every reload that moves the HTTP listener), else to `http.bind` from the startup layers (`OUTPACE_BIND`), else `127.0.0.1:6878`; a wildcard bind (`0.0.0.0` or `[::]`) is probed on loopback of the same family. `--timeout SECONDS` (default `3`, minimum `1`) bounds the connect and the response. Reads no settings but `http.bind` and the data directory; used by the container health checks, which have no `curl`. |
| `outpace service install` / `uninstall` / `run` | Windows only. Registers (not started) or removes the automatic-start `outpace` service running as `NT SERVICE\outpace` with a private data directory; both need an elevated prompt. `run` is the Service Control Manager entry point, not for manual use. See [Windows service](wiki/Deployment.md#windows-service). |

Use `outpace <command> --help` for arguments and accepted inputs. For example:

```bash
outpace play acestream://<content-id> | vlc -
outpace play --vod acestream://<content-id> > movie.mp4
outpace broadcast sports --public-host stream.example
```

## HTTP routes

| Route | Success response | Operational notes |
| --- | --- | --- |
| `GET /healthz` | `200 text/plain` (`ok`) | Process health probe; it does not prove swarm connectivity. |
| `GET /metrics` | `200 text/plain; version=0.0.4` | Prometheus exposition. Only while `diagnostics.metrics.enabled` (`OUTPACE_METRICS`) is on, which `PATCH /properties` can change at runtime; otherwise `404`, and requests are not counted. Labels carry provider network names and route templates, never stream ids. See the [metric list](wiki/Support-Sources-and-Operations.md#prometheus-metrics). |
| `GET /engine` | `200 application/json` | Engine summary: version, build, uptime, memory, session occupancy, enabled `features`, a read-only `config` summary with no secrets (only set/unset flags and counts), live `network` state (inbound listener, port mapping, DHT; peer and node addresses only as counts), `traffic` totals: `played`, `seeding`, `broadcast` and `total` objects, each with cumulative `downloaded`/`uploaded` media bytes since startup (a stopped stream or deleted broadcast stays counted, including a piece its seed store was still sending to an inbound peer, which is then disconnected unless a running stream still uses the same store) and `download_rate`/`upload_rate` in bytes per second (`null` until a second read; measured between reads at least 1 s apart and shared by every reader), and a `properties` object with the properties `revision` and the `pending` lists (`{"revision":0,"pending":{"reload":[],"restart":[]}}` before the first `PATCH /properties`). `features` and `config` are recomputed from the effective configuration after each committed properties revision; the rest of the startup-only parts are computed once; see the wiki page Support-Sources-and-Operations, "Engine summary" and "Traffic totals". |
| `GET /properties` | `200 application/json`, `{"revision":0,"config_file":{"path":…,"exists":…,"changed_on_disk":…},"pending":{"reload":[],"restart":[]},"properties":{"<path>":{"value":…,"source":…,"pending":null}}}` | Every [property](wiki/Properties.md) with its configured value and the layer it comes from (`default`, `image`, `file`, `env:<NAME>`, `cli`, `api`). `?prefix=a,b` (comma-separated or repeated, at most 16, else `400 too_many_prefixes`) keeps the properties under those prefixes, matching whole segments (`stream.hls` matches `stream.hls.window_segments`, never `stream.hlsx`); a prefix no property has is `404 unknown_property` with an `errors` list. `?meta=true` adds registry metadata (`type`, `values` or `items`, `unit`, `default`, `default_note`, `env`, `aliases`, `apply`, `effect` or `reload_unit`, `applies`, `secret`, `local_access`, `api_writable`, `doc`; `apply` is the registry's planned class, `live`, `reload` or `restart`, while `applies` is what a `PATCH` does in this version: `now` for a property it applies to the running engine, `reload` for one that waits for `POST /engine/reload`, `restart` for one it keeps pending until the next start; a `now` change can still be held pending when the configuration it would run with is invalid until another pending change applies, or when the running configuration itself rules it out (an embedder's private peer mode holds `compat.search.enabled`), so the `PATCH` response and `pending` report what actually happened; `blocked_by`, when present, names pending properties found to unblock it (see the `pending` description below for its limits)); `?layers=true` adds a `layers` list, lowest first, of every layer that sets the property (with `line` for a file value). Booleans take `true`, `false`, `1` or `0`; any other parameter or value is `400 invalid_request`. Secrets (including `private.peers` and `private.descriptors`) have `"value":null` with `"set":true\|false` (an empty value is not set), and map-valued secrets list their `keys`; the same redaction applies in `layers`, `meta` and the defaults. Every other property is readable by any client that reaches the API. Enum values are reported in their declared spelling. In `layers` the last entry is the winning layer: a deprecated alias is listed before the variable that overrides it. A `cli` source also covers what `outpace broadcast` sets itself (`http.allowed_hosts` from `--public-host`, `peer.inbound.enabled`, and `broadcast.options` from `--key-name`/`--key-label`). `config_file` is `null` with `--no-config`; `changed_on_disk` compares the file's length and modification time with those recorded when it was read. `revision` goes up with every committed change since startup: a `PATCH /properties`, a `POST /properties/save` that changed the file, each unit `POST /engine/reload` replaced, and a config file it read again and found changed. A property whose source is `api` also has `"saved":true\|false`: whether the config file, as the daemon last read or saved it, holds that value (for a secret, only when this process saved that exact value and no write has changed it since, so it never confirms a guessed secret). It does not read the disk: after an external edit it describes the old content until a forced save, a reload with `reread_file` or a restart, and `changed_on_disk` shows the edit. A property whose configured value the running engine does not use yet has `"pending":{"needs":"reload"\|"restart","apply":…,"effect"\|"unit":…,"effective":…}` (`unit` is the reload unit of a `reload` property; `effective` is the running value; a secret has `"effective":null` with `effective_set`, and a held live change adds `blocked_by`, the pending properties it needs, when any can be named; it is worked out from the configured values, so when an embedder's private running configuration holds the change it is usually left out but can also name a pending property that is not the actual cause), and the top-level `pending.reload` and `pending.restart` lists name every such property, under what it needs, in registry order. Behind the Host guard; never gets media CORS headers. |
| `PATCH /properties` | `200 application/json`, `{"revision":…,"applied":[{"path","apply","effect"}],"pending":[{"path","needs":"reload"\|"restart","apply",…}],"unchanged":[…]}` (plus `"dry_run":true`) | Sets and unsets values in the `api` layer, which wins over env and CLI until restart. Body (`Content-Type: application/json`, at most 512 KiB): `{"set":{"<path>":<typed JSON>},"unset":["<path>"],"if_revision":N,"dry_run":false}`, every key optional. The whole request is type-checked, then the resulting configuration runs through the startup parser and checks; any failure applies nothing. A property whose metadata has `applies` `now` applies without a restart, some to the next request or admission and others only to work that starts afterwards (for example, `stream.hls.segment_packets` reaches new HLS packagers and newly resolved VODs, while running ones keep their geometry); the wiki page Properties, "What takes effect at once", says what each one reaches. Every other change is stored and pending until `POST /engine/reload` (`needs` `reload`, with the `unit` that applies it) or a restart (`needs` `restart`). Setting the current value is `unchanged` and does not bump `revision`, except for a secret, which is never reported unchanged. Secrets are write-only. Errors: `403 cross_origin` (a browser `Origin` other than the `Host`), `403 host_guard_off` (any request with an `Origin` while `http.allowed_hosts` contains `*`; checked after `cross_origin`: with the Host guard off, a DNS-rebinding page is same-origin with the API and nothing else stops it), `415 unsupported_media_type`, `413 body_too_large`, `400 invalid_json`/`invalid_request` (unknown key, wrong shape, a path in both `set` and `unset`), `404 unknown_property` with `errors`, `409 revision_conflict` with the current `revision`, `409 reload_in_progress` while a reload runs, `422 validation_failed` with `errors` of `{"path","code","message"}` (`paths` for a cross-field rule; codes `invalid_type`, `invalid_value`). No error repeats a supplied value. Anyone who can reach the API can change every property: see the wiki page Properties, "Changing properties over HTTP". |
| `POST /properties/save` | `200 application/json`, `{"path":…,"revision":…,"written":[…],"removed":[…],"skipped":[{"path","reason"}],"shadowed":[{"path","by"}]}` | Writes properties to the config file the daemon read; never applies anything or changes an effective value. Body optional (with a body, `Content-Type: application/json`, at most 512 KiB): `{"mode":"overrides"\|"effective","paths":["<path or prefix>"],"remove":["<path>"],"force":false}`. `overrides` (default) writes every `api` value the file does not hold yet; `effective` also writes values from env, `--set` and the image defaults file. A secret is written only from the `api` layer; a secret from env, `--set` or the image is listed in `skipped` with reason `secret_from_env`, `secret_from_cli` or `secret_from_image`, and a value the file cannot hold (an integer above `i64::MAX`) with `not_representable`. `paths` restricts the save; `remove` deletes those keys from the file (a removed path is not also written, and the `api` layer keeps its value). `shadowed` lists written properties that env (`env:<NAME>`) or `--set` (`cli`) still outranks after a restart. The file is edited in place, keeping comments and layout, and replaced atomically (temporary file in the same directory, `fsync`, `rename`, directory sync), created `0600` on Unix (with private parent directories) and on Windows with a protected access list (under the service, the data directory's; otherwise owner, SYSTEM and Administrators only). A symbolic link keeps pointing at the updated file. With nothing to write or remove the file is not touched and `revision` is unchanged (except a forced save over a changed file, which takes that file as read and bumps `revision`). Errors: the `PATCH` guard errors (`403 cross_origin`, `403 host_guard_off`, `415`, `413`, `400 invalid_json`/`invalid_request`, `404 unknown_property`), `409 reload_in_progress`, `409 config_file_disabled` (no config file: `--no-config`, or no path could be chosen), `409 config_file_changed` (the file's content changed since the daemon read or last saved it; `"force":true` edits the file as it is now, and with nothing to write takes it as read after the usual validation; the check is not a lock against an edit made during the save), `422 config_file_invalid` with `message` (a forced save over a file that startup would refuse, or a file that is not UTF-8, is over 4 MiB, or would be after the save), `422 validation_failed` (the saved file would give an invalid configuration, now or at the next start without the `api` layer; nothing is written), `500 config_write_failed` (I/O failure before the rename: the file is unchanged), `500 config_sync_failed` with the usual fields (renamed but the directory sync failed: the save counts as done, and saving again is the recovery, syncing the directory even with nothing left to write). |
| `POST /engine/reload` | `200 application/json`, `{"revision":…,"applied":["<path>"],"reloaded":["<unit>"],"failed":[],"pending":{"reload":[…],"restart":[…]}}` | (edge) Applies the pending `reload` properties by replacing the listeners they belong to and diffing the declared sources by name, in this order: `relay`, `support` (`support.sources`), `broadcast_sources` (`broadcast.sources`), `srt`, `rtmp`, `peer`, `http` (`meta.reload_unit` names each property's). A declaration unit starts added names, stops removed ones, restarts changed ones and leaves unchanged ones running untouched, including one stopped or detached over the API; it never deletes a broadcast identity. Body optional (with a body, `Content-Type: application/json`): `{"reread_file":false}`. With `reread_file` the config file is read again and validated first; live properties it changed apply at once and are listed in `applied`, and `api`, `--set` and env values keep winning. The answer comes after every unit finished, on the connection that asked, even if `http.bind` moved: connections accepted by the old HTTP listener, streams included, run to completion. Nothing pending gives empty lists. Each unit first checks the configuration the engine would then run (one it refuses is not tried and stays pending), binds the new address and reads its files; only then does it stop the old listener. A unit that fails keeps its old listener and stays pending while the others apply: `500` with `{"error":{"code":"reload_failed"},…}` plus the usual fields and `failed` entries `{"unit","code","kept"}`, `code` one of `bind_failed` (also the same port on an overlapping interface, where the kernel refuses it), `invalid_config`, `record_failed` (the new HTTP address cannot be written for `outpace healthcheck`), `listen_failed`, `start_failed`, `cleanup_failed` (SRT did not confirm that it closed), `unavailable`, `shutting_down`, for `broadcast_sources` also a source attach code such as `producer_conflict` or `source_conflict`, and `kept` `previous`, or `none` when the old listener is already gone (`listen_failed`, `start_failed`, `cleanup_failed`), or `partial` when some declared sources applied and at least one did not (the log names it; `previous` if a check failed before anything changed); every later reload tries such a unit again, also when its old settings were put back. RTMP publishers stay connected, SRT publishers and inbound peers are disconnected. While a reload runs, `PATCH /properties`, `POST /properties/save` and another reload get `409 reload_in_progress`; it finishes even if the client disconnects. Other errors: the `PATCH` guard errors (`403 cross_origin`, `403 host_guard_off`, `415`, `413`, `400 invalid_json`/`invalid_request`), `422 config_file_invalid` with `message` and `422 validation_failed` with `errors` (both only with `reread_file`; nothing changes, and no path or value is repeated). `SIGHUP` does the same with `reread_file` on Unix. See the wiki page Properties, "Reloading". |
| `GET /properties/<path>` | `200 application/json`, one entry of the `GET /properties` shape plus `revision` | Takes `meta` and `layers`. An unknown path, or a prefix rather than a property, is `404 unknown_property`. Errors repeat a path only when it looks like one, never a value. |
| `GET /properties/defaults` | `200 application/json`, `{"properties":{"<path>":{"default":…,"image":…}}}` | Built-in defaults, and `image` where the image defaults file (`OUTPACE_DEFAULTS_FILE`) sets the property. A default worked out at startup that cannot be shown is `null` with a `default_note`. A secret's `default` and `image` are `{"value":null,"set":true\|false}` (plus `keys` for a map), so a hidden image value is distinguishable from none. Takes `prefix` with the same rules. |
| `GET /networks` | `200 application/json`, `{"networks":["ace"]}` | Provider networks configured in this daemon. |
| `GET /network-policy` | `200 application/json` | Peer-network mode: `{"mode":"public","allowed_peer_count":null}`, or in [private peer mode](private-peer-mode.md) `mode` `private` with `allowed_peer_count` and `inbound_peer_connections`/`public_discovery`/`public_advertising` all `false`. Always includes a `proxy` object with `mode`, current `path`, `udp_trackers`, `dht` and `inbound_advertised`; never the proxy endpoint or credentials. |
| `GET /debug/memstats` | `200 application/json` | Allocator counters. On jemalloc builds (64-bit, non-MSVC, non-Android): `allocator` `jemalloc`, `epoch_error` (`null` on success), and `allocated`, `active`, `resident`, `retained`, `mapped` in bytes (`null` if a counter cannot be read). Other builds return only `{"allocator":"system"}`. |
| `GET /streams` | `200 application/json`, `{"streams":[...]}` | Active shared sessions. Entries have `network`, `id`, client count `clients`, the per-client `client_list` (see [Stream clients](#stream-clients)), and descriptor `metadata`. |
| `GET /streams/<network>/<id>` | `200 video/mp2t` streaming body | Default live playback for dot-free provider ids; starts or joins the same shared session as the explicit `.ts` form. When the descriptor supplies a title, the response includes `Icy-Name`. Dotted ids, unknown networks, and invalid ids return `404`. An `ih:` selector without a verified descriptor returns `422` with a plain-text reason. Malformed `cid:`/`ih:` selectors return `400`. |
| `GET /streams/<network>/<id>.ts` | `200 video/mp2t` streaming body | Explicit continuous MPEG-TS form; equivalent for dot-free ids, preserves dots within the provider id, and includes `Icy-Name` when the descriptor supplies a title. |
| `GET /streams/<network>/<id>.m3u8` | `200 application/vnd.apple.mpegurl` | Starts or joins live HLS packaging and returns a sliding playlist. The same `422` applies. |
| `GET /streams/<network>/<id>/seg/<n>.ts` | `200 video/mp2t` | Retained live HLS segment. Missing, expired, or not-yet-produced segments return `404`; a segment request alone never starts a stream. |
| `GET /streams/<network>/<id>/status` | `200 application/json` | Active-session status, including `clients`, `client_list`, `download_bps`/`upload_bps` (bits per second) and `outputs` (outputs in use: `ts`, `hls`, `timeshift`, `cast`); `404` before playback starts or after teardown. |
| `GET /events` | `200 text/event-stream` | Live event feed (Server-Sent Events): `hello`, a `snapshot` every second (engine totals, including the `traffic` object of `GET /engine`, and the stream list), a `stream` message (status and peers) per tick for each stream named in `?streams=<network>:<id>,...` (at most 8, else `400 too_many_streams`; a malformed entry is `400 invalid_stream`), and discrete `stream_started`, `stream_stopped`, `stream_phase`, `stream_stalled`, `stream_recovered`, `upstream_reconnect`, `peer_joined`, `peer_dropped` and `peers_changed` (a summary when more than 16 peers change on one stream in one tick) events. Each message has `id:`, `event:`, JSON `data:` and `retry: 3000`; a heartbeat comment after 15 s of silence. At most 32 open feed connections (`503 capacity`); a subscriber whose 64-message queue stays full for 3 s, or whose next message is more than 3 s old when the engine writes it, gets `event: lagged` and is closed. No work is done while nobody subscribes. Schema in the wiki page Event-Feed. |
| `GET /streams/<network>/<id>/peers` | `200 application/json`, `{"network":…,"id":…,"peers":[...]}` | Connected upstream peers of an active live session: `address` (`null` in private peer mode), `direction`, `source`, `client` (`version` and `platform` as decimal strings or `null`), `distance_from_source`, `seeder`, choke/interest flags, `window`, `has_percent`, rates, totals and `connected_ms`. Empty `peers` while starting; `404` when neither running nor recently started. Peer addresses are visible to anyone who can reach the API. |
| `GET /streams/<network>/<id>/pieces` | `200 application/json`, `{"network":…,"id":…,"window":{...}}` | Piece window of an active live session near the live edge (availability: edge): `from`, `to` (at most 512 pieces, anchored on `pos`), `pos`, `delivered`, `head`, `last`, `live_first`, `live_last`, `truncated`, `states` (one character per piece: `p` played, `h` held, `r` requested, `e` evicted, `m` missing), `counts` per state, `in_flight` as `[piece, peers]` pairs and `age_ms`. Built on demand by the download loop and reused for 250 ms. `window` is `null` while starting or before the first snapshot; `404` when neither running nor recently started. No peer addresses. |
| `GET /streams/<network>/<id>/log` | `200 application/json`, `{"network":…,"id":…,"capacity":200,"running":…,"last_seq":…,"truncated":…,"entries":[...]}` | Bounded event log of one stream, oldest first (availability: edge): `stream_started`, `stream_stopped` (`reason`, `error`), `stream_phase`, `stream_stalled`, `stream_recovered`, `upstream_reconnect`, `peer_joined`/`peer_dropped` (`address`, `null` in private peer mode) and `peers_changed`, each with an engine-wide `seq` and `at_ms`. At most 150 stream events and 50 peer events per stream, so peer churn never evicts stream events; `?since=<seq>` returns only newer entries (`400` when not an integer). Seqs count up from the engine's start time in Unix microseconds, so every seq after a restart is above every seq before it, provided that the system clock was not set back and the previous run logged fewer events than microseconds it ran (more than a million events a second would break this), and a `since` kept across a restart reads the whole new log; a `since` above every seq the engine has handed out is read as `0`, also reading the whole log and `truncated` flags a gap. A stopped stream's log stays for 60 s (at most 16 such logs), independently of the `/status` end record. Recorded whether or not anyone subscribes to `/events`: one engine task samples every running session once a second, and runs only while a session runs; a stop takes one last sample before `stream_stopped` (it compares no phase when the session's statistics are busy at that moment). A retained log is served even after the `/status` end record is gone. `404` when there is no log, no session and no recent start. |
| `POST /streams/<network>/<id>` | `200`/`202` | Starts the session with no viewer and returns its status body (`200` once the session exists, `202` while starting) or a typed start failure; held 60 s after start or the latest POST, then stopped if no viewer joined. Same selectors and suffixes as GET; a cross-site `Origin` gets `403 cross_origin`; an HLS-origin source gets `409 origin_hls` (no redirect, no relay lease). |
| `DELETE /streams/<network>/<id>` | `204` | Force-stops an active session; `404` if inactive. A `.ts` or `.m3u8` suffix is also accepted. |
| `GET /origin-hls/status` | `200 application/json`, `{"enabled":false,"active_sessions":0}` | Managed origin-HLS relay state; never contains tokens or origin URLs. See [Origin HLS](#origin-hls). |
| `GET /origin-hls/<token>/<resource>` | `200`/`206` playlist or media | Only with `OUTPACE_MANAGED_HLS=1`; otherwise `404`. |
| `GET /origin-hls/<token>/cmd?method=…` | `200 application/json` envelope | Per-viewer `timeshift_status`/`timeshift_seek`/`timeshift_live`/`stop`; see [managed-origin TS replay](timeshift.md#managed-origin-ts-replay). |
| `GET /origin-hls/<token>/replay/<generation>/<resource>` | `200` playlist or retained TS | Finite replay of retained origin media; `410` once superseded or pruned. |
| `DELETE /origin-hls/<token>` | `204` | Stops one managed origin-HLS viewer; `404` if unknown, expired or already stopped. |
| `GET /vod/<network>/<id>` | `200` or `206` streaming body | Verified single-file VOD. Supports one byte range and advertises `Accept-Ranges: bytes`; an unsatisfiable range returns `416`. |
| `GET /vod/<network>/<id>/manifest.m3u8` | `200 application/vnd.apple.mpegurl` | Static VOD HLS playlist. |
| `GET /vod/<network>/<id>/seg/<n>.ts` | `200 video/mp2t` | Verified VOD HLS segment. The playlist adds `segment_packets=<p>`, the segment size it was made with, to each URL; without it the size the VOD was opened with applies. A malformed or out-of-bounds value is `400` `invalid_segment_packets`. |
| `PUT /broadcast/<name>` | `200 application/json` | Exclusively admits raw MPEG-TS ingest. Returns `name`, `content_id`, `infohash`, and `catalog_content_id` immediately while an owned task consumes the request body. `catalog_content_id` is `null` unless `OUTPACE_BROADCAST_CATALOG_REGISTER=1` registration has already succeeded. |
| `PUT /broadcast/<name>/source` | `202 application/json` | Attaches one managed HTTP(S) MPEG-TS source; returns `name`, `content_id`, `infohash`, `source`. Acceptance is independent of upstream health. |
| `GET /broadcast/<name>/source` | `200 application/json` | Returns exactly `name`, `source`; never creates a broadcast. |
| `DELETE /broadcast/<name>/source` | `204` | Cancels/joins the source only, retaining identity/store/announcements. Detached or unknown is idempotent. |
| `GET /broadcasts` | `200 application/json` | Returns `{"broadcasts":[...]}` ordered by name; each item has `name`, `content_id`, `infohash`, `catalog_content_id`, `key_name`, `state` (`ingesting`/`idle`), `ingest` (`http_put`, `rtmp`, `srt`, `pull` or `null`), `ingesting_ms` (milliseconds since the active producer attached, restarting when a producer reconnects, or `null` when idle), `source` (as `GET /broadcast/<name>/source`, never the URL, or `null`), `catalog` (`off`, `pending`, `registered`, `disabled`) `peers` (how many inbound peers are connected to be served the broadcast, choked or idle ones included, until they disconnect), `ingested` and `uploaded` (media bytes received from producers and served to peers since the broadcast was loaded, disconnected peers included) and `ingest_rate` and `upload_rate` (bytes per second, sampled as `upload_rate` on `GET /broadcast/<name>/peers`). `404 broadcasts_disabled` when broadcasting is off. |
| `GET /broadcast/<name>/peers` | `200 application/json` | Returns `{"name":…,"peers":[...]}`: the inbound peers served the broadcast under its infohash or content id, oldest first, each with `address` (IPv4; `null` for IPv6 and in private peer mode), `client` (`version`, `platform` as decimal strings or `null`), `peer_interested`, `am_choking`, `uploaded` (media bytes), `upload_rate` (bytes per second between the last two samples: the first read of a connection takes a baseline and reports `null`, a read at least a second after the last sample measures since it and takes a new one, and a sooner read repeats the last rate; samples are shared by all readers) and `connected_ms`. `404 broadcast_not_found` for an unknown name, `404 broadcasts_disabled` when broadcasting is off. Peer addresses are visible to anyone who can reach the API. |
| `GET /broadcast/<name>` | `200 application/octet-stream` | Returns the broadcast transport descriptor; `404` until minted. |
| `DELETE /broadcast/<name>` | `204` | Stops ingress/announcements and deletes identity after persistence settles; unknown names are idempotent. Names must be 1–64 ASCII letters, digits, `.`, `_`, or `-`, excluding `.` and `..`. |
| `GET /support` | `200 application/json` array | Declared [support sources](support-operation.md) and their desired/observed state; never selectors. Each item has `name`, `epoch`, `state`, `reason`, `attempts`, `downloaded`, `retry_ms`, `transition_pending` and, read when requested, the traffic of a `running` source: `uploaded` (media bytes uploaded to upstream peers plus bytes the seed listener served from its pieces, as `uploaded` on `GET /broadcasts`), `download_rate` and `upload_rate` (bytes per second; `download_rate` is the session's own measurement, `download_bps` / 8 on the status route, and `upload_rate` adds the seed listener's rate, sampled on reads as `upload_rate` on `GET /broadcast/<name>/peers`, counted as 0 on the first read), `peers` (upstream peers connected) and `peers_served` (distinct peers the session served a chunk to, as on the stream status route). The traffic fields are `null` unless the source is `running`. An unconfigured daemon returns `[]`. |
| `POST /support/<name>/start` | `202 application/json`, `{"running":true,"epoch":…}` | Enables one declaration or restarts it after a terminal error. The body must be empty (`400`/`413` `body_not_empty`, `408` `request_timeout`). Unknown names return `404` `not_found`; these routes cannot create a declaration ((edge) set `support.sources` and `POST /engine/reload`). A browser request whose `Origin` differs from the `Host` gets `403` `{"error":{"code":"cross_origin"}}` before name and body validation; requests without `Origin` are unaffected. |
| `POST /support/<name>/stop` | `202 application/json`, `{"running":false,"epoch":…}` | Releases that declaration's support pin; real viewers keep watching. Same body and error rules as `start`. |
| `GET /search` | `200 application/json` | External stream-name search. Only with `OUTPACE_COMPAT_ACESTREAM_SERVICES=1` (independent of compat routes, never in private peer mode); otherwise `404`. See [Stream search](#stream-search). |
| `GET /cast/targets` | `200 application/json` | DLNA/UPnP renderers. The `/cast/*` routes exist only with `OUTPACE_ENABLE_CAST=1`; otherwise `404`. See [Casting](#casting). |
| `POST /cast/targets/<target>/play` | `200 application/json` | Starts the live stream if needed and tells the renderer to play it. |
| `POST /cast/targets/<target>/stop` | `204` | Stops playback on the renderer and retires its stream URL. |
| `GET /cast/targets/<target>/status` | `200 application/json` | Renderer transport state and whether it is still fetching the stream. |
| `GET`/`HEAD /cast/s/<token>.ts` | `200 video/mp2t` streaming body | The per-cast stream URL handed to the renderer; `404` once retired. |

The API sends no CORS headers by default. `OUTPACE_MEDIA_CORS_ORIGINS` (see
[configuration](configuration.md)) adds them for an exact list of browser origins on `GET`/`HEAD`
of the media routes only: `/streams/<network>/<file>` (TS and `.m3u8`),
`/streams/<network>/<id>/seg/<n>.ts`, `/vod/<network>/<id>` and its `manifest.m3u8` and
`seg/<n>.ts`, and `/origin-hls/<token>/<resource>` and its `replay/...` resources. A listed
origin gets `Access-Control-Allow-Origin: <origin>`, `Vary: Origin` and
`Access-Control-Expose-Headers: Content-Length, Content-Range, Accept-Ranges` on every status
the routes return, and a preflight `OPTIONS` asking for `GET` or `HEAD` gets `204` with
`Access-Control-Allow-Methods: GET, HEAD`, `Access-Control-Allow-Headers: Range` and
`Access-Control-Max-Age: 600`. While the setting is on, every media `GET`/`HEAD` response
carries `Vary: Origin`, also for other origins and requests without `Origin`; that one header is
their only change. JSON and state-changing routes, `/origin-hls/<token>/cmd` and compatibility
routes are unchanged. The host-name check runs before this layer, so a `403` it returns for an
unlisted `Host` carries no CORS headers and the browser can't read it; list the engine's public
name in `OUTPACE_ALLOWED_HOSTS`.

A broadcast accepts one producer at a time across raw PUT, RTMP and managed HTTP sources. A competing publisher
receives `409` / `producer_conflict`; separate names can ingest concurrently. Sequential
producers retain the signing identity and continue piece numbering. RTMP keys use the exact
same name rules, without whitespace trimming. Ordinary PUT EOF/body termination and RTMP
unpublish sign the buffered finite tail once. Deletion, shutdown and fatal ingest failures
discard that tail. A short signed final piece retains the existing fixed-geometry consumer
limitation; it is not guaranteed playable by consumers that require full pieces.

New mutation failures are JSON with exactly `{"error":{"code":"..."}}`:

| Status | Code |
| --- | --- |
| `400` | `invalid_name` |
| `404` | `broadcasts_disabled` |
| `409` | `producer_conflict`, `broadcast_options_conflict`, `broadcast_stopping` |
| `500` | `broadcast_persistence_failed`, `broadcast_state_invalid`, `piece_index_exhausted` |
| `503` | `broadcast_service_stopping`, `broadcast_cleanup_timeout` |

DELETE returns `204` only after broadcast work has stopped, both seed registrations have been
evicted and the identity record has been deleted under the platform guarantees below. While
stopping, descriptor GET is `404` and new producers receive `409`. Cleanup has a shared
5-second grace. A blocked filesystem operation retains the stopping name and its I/O fence;
`503` does not authorize reuse. The owned deletion may complete later; repeat DELETE to observe
it. A settled disk failure returns `500` and requires an explicit DELETE retry. A successfully
deleted name mints a fresh identity on its next admission. A raw admission already answered
`200` cannot report a later ingest failure through that response; such failures stop its
session and log a fixed error code.

Before publication, the daemon saves exclusive reservations in blocks of 128 piece indexes.
Restart skips the entire last reservation, even after a very short ingest; repeated restarts
therefore create intentional forward gaps rather than reusing signed indexes. Unfinished
pieces are also skipped. Invalid/unreadable identity records fail closed instead of silently
minting over the same name. Shutdown preserves signing identities and reservations.

Linux saves use a private exclusive same-directory temporary file, complete write, file sync,
replacement and directory/new-link sync. macOS uses file `sync_all` (full-sync) and separate
directory `fsync`. These depend on the filesystem/storage honoring the requested operations;
they are not universal power-loss certification. Windows preserves process-crash/ordinary
daemon restart safety while OS/filesystem state survives, using checked write, file sync,
replacement and deletion without requiring directory sync. Windows system crash/power loss
can roll back reservations, lose identities or resurrect deleted records; DELETE has the same
limitation. Other filesystems without established namespace/flush semantics have the same
strong-guarantee limitation. See [deployment storage/rollback guidance](deployment.md#upgrade-rollback-and-removal).

RTMP cleanup fences broadcast operations and waits for the per-publisher mux/ingest/finish
barrier. Runtime cleanup also stops/joins its owned RTMP listener. The dependency owns
established connection tasks: they may remain connected, but canceled-session callbacks cannot
publish, finish tails or mutate a replacement publisher. New publish requests are rejected
after service admission closes. A publishing connection canceled by full deletion must reconnect
to publish that name again; ordinary unpublish may republish on the same connection.

## Broadcast startup profiles

`OUTPACE_BROADCAST_OPTIONS` is an immutable process-start JSON object keyed by broadcast
name. It applies through raw PUT, RTMP publishing, API-managed HTTP pull, startup-declared
HTTP pull, and `outpace broadcast <name>` creation/resume. There is no request-level override
or hot reload. A profile without a producer/source declaration creates no identity, record,
store, source worker or announcement. Existing records still reload at startup.

```bash
OUTPACE_BROADCAST_OPTIONS='{"synthetic-origin":{"title":"Synthetic broadcast","bitrate_bytes_per_sec":500000,"piece_length":131072,"quality":"HD","categories":[]}}' \
  outpace broadcast synthetic-origin
```

| Optional field | Explicit value | Fresh default when omitted |
| --- | --- | --- |
| `title` | UTF-8 text, 1–256 bytes | Broadcast path name |
| `bitrate_bytes_per_sec` | Integer, 1–2305843009213693951 | `8375` |
| `piece_length` | Power-of-two integer, 65536–1048576 bytes | `65536` |
| `quality` | Exactly `auto`, `SD`, or `HD` | `auto` |
| `categories` | 0–32 distinct text labels, each 1–128 UTF-8 bytes | `["other"]` |

Title/category text cannot have edge whitespace or Unicode control characters. Accepted
bytes and category order are preserved; explicit `[]` remains empty. Bitrate is a fixed
**bytes/second** hint in the descriptor; existing API metadata projects **bits/second**.
The arithmetic maximum permits exact multiplication by eight; it is no throughput promise.
There is no bitrate detection or zero sentinel. `chunk_length` stays `16384` and cannot be set.

Unset means `{}`; explicit `{}` and an empty profile object are valid. Blank, non-UTF-8,
non-object, trailing input, `null` (including any supplied field), wrong types, unknown keys,
duplicate decoded profile/field names, fractional/exponent numbers, and out-of-bounds values
fail with `invalid_broadcast_options`. Names follow the broadcast path rules above. The map
has at most 64 profiles and 262144 UTF-8 bytes; direct Rust Config values have the same bounds,
including compact JSON size counting every present field. Errors do not echo supplied values.

On resume the raw stored transport and private key are authoritative. Only explicitly present
profile fields assert equality against exact stored types/bytes/category order. Omission
asserts nothing; an explicit default conflicts with a different **or absent** stored field.
Resume does not insert defaults, normalize metadata, re-encode transports or remint a failed
record. Otherwise-valid legacy metadata/positive bitrate outside fresh bounds survives when
unasserted. Legacy piece lengths that are positive multiples of 16384 up to 8388608, including
98304, remain resumable when consumer/signing/allocation checks pass. An explicit profile
piece length still has to satisfy the narrower fresh-profile bounds.

`OUTPACE_SEED_STORE_BYTES` must fit at least one full wire piece on memory **and** disk:
the unprofiled default, every declared profile (even unused), and every valid stored record.
Startup rejects smaller budgets with `broadcast_store_too_small`; it never shrinks geometry
or resizes the budget. Existing memory upper bounds and disk-failure behavior remain. One
piece is a minimum admission budget, not a retention guarantee. Ingest signs using effective
geometry, counts only full pieces as progress, and retains finite short-tail consumer limits.

The complete configuration and stored preflight run before normalizer, identity/cache or task
effects. Explicit conflicts fail startup even without a source. Invalid records targeted by a
profile/source fail startup; unrelated malformed records retain blocked-name tombstones.
Initialization repeats checks under the actual entry fences before saving reservations or
exposing a store. A later failure uses existing cleanup, without rollback of completed writes.
Options conflicts use `broadcast_options_conflict`: HTTP `409` with the existing JSON error
envelope, the same RTMP rejection code, and a nonzero CLI/startup exit. Invalid stored state
retains `broadcast_state_invalid`; an inconsistent direct registry budget also uses that code.

`OUTPACE_TRACKERS` selects trackers only for fresh identities, retaining its existing unset/
blank/filter/count rules. Resumed announcements use the stored transport list for both keys;
process changes do not redirect them, an empty stored list stays empty, and non-UDP entries
remain available to other consumers. UDP resolution, DHT, port gating and cancellation rules
are unchanged. This is no private-distribution policy or new announcement protocol.

To change immutable options or trackers, use a new name or explicitly DELETE and recreate
the broadcast. Recreation loses its old signing/swarm/transport identity and cursor continuity.
Do not edit a live record or restore an old cursor. No profile copy is persisted, so retain
startup configuration separately and restart to apply it.

## Managed HTTP MPEG-TS sources

The source routes are native routes and remain available when Ace compatibility is off. They
use the existing native listener/exposure policy; protect broadcast mutation access with the
same firewall/authenticating proxy as raw ingest. They add no new authentication framework.
Names are 1–64 ASCII letters/digits/`.`/`_`/`-`, excluding `.` and `..`.

A PUT body requires `application/json` (JSON structured suffixes are also accepted), is at
most 16 KiB, and contains exactly this schema. `url` is required; timings default as shown:

```json
{
  "url": "https://source.invalid/live.ts?token=SYNTHETIC_TOKEN",
  "connect_timeout_secs": 5,
  "read_timeout_secs": 15,
  "reconnect_initial_secs": 1,
  "reconnect_max_secs": 30
}
```

The URL is synthetic. Durations must be integer seconds: connect 1–60, read 1–300, and both
reconnect values 1–300 with initial <= maximum. Reject null/float/negative/zero durations,
duplicate keys, unknown fields, userinfo (even empty), fragments, controls, non-HTTP(S)
schemes, missing hosts, port zero and URLs longer than 8,192 bytes. Literal address policy
is checked synchronously without DNS, before identity/producer admission. Hostname resolution
happens in the worker. Timings and normalized parsed URL determine idempotency: host case
and default-port normalization apply; path/query ordering and token values remain significant.

`OUTPACE_BROADCAST_SOURCES` declares a JSON object mapping names to those objects (default
`{}`). It allows at most 64 entries and 256 KiB UTF-8. Empty/malformed text and duplicate names
fail startup. Programmatic configuration passes the same validation. All declarations validate
before filesystem/identity/runtime effects, then attach in name order after the HTTP listener
and owned RTMP service start, before API traffic. A down/blocked origin is accepted; a local
identity/reservation failure unwinds startup, including earlier workers and HLS cleanup.

API attachment specifications are process-local and are never written to disk. Current
environment declarations reattach on each startup. Detach/full delete suppress a declaration
only until restart; remove it from the environment to keep it absent. API-only sources stay
detached after restart although persisted descriptors/signing identities survive. There is no
live environment reload, durable job specification or automatic source replacement.

With a controlled MPEG-TS origin already listening on loopback port 8080, start the daemon
with the independent operator opt-in, then issue these executable requests:

```bash
OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE=1 outpace serve
# In a second terminal:
curl --fail-with-body -X PUT http://127.0.0.1:6878/broadcast/demo-source/source \
  -H 'Content-Type: application/json' \
  --data '{"url":"http://127.0.0.1:8080/live.ts"}'
curl --fail-with-body http://127.0.0.1:6878/broadcast/demo-source/source
curl --fail-with-body -X DELETE http://127.0.0.1:6878/broadcast/demo-source/source
```

PUT returns `202` with exactly `{name, content_id, infohash, source}` after durable admission
and owned worker registration; this does not establish health. Identical normalized/default-filled
configuration returns the same attachment/identity/current attempts, even in backoff or failed
state. Changed URL/token/timing or a competing producer conflicts; detach before replacement.
GET returns `200` with exactly `{name, source}`, or `404` / `source_not_found`. Source detach
waits for cancellation and worker/publication cleanup; concurrent deletes share the stop. It
keeps descriptor, signing identity, cached seed lease/store and one announcement pair, and
does not stop raw PUT/RTMP. Full broadcast DELETE stops all producers/announcements, removes
the seed lease and durably deletes identity. During full deletion descriptor GET is `404`,
source GET may still show `stopping`, and new admissions get `broadcast_stopping`.

`source` always has exactly four fields, with no URL or upstream diagnostics:

```json
{"state":"backoff","attempts":2,"last_error":"upstream_eof","retry_in_ms":950}
```

| State | Meaning |
| --- | --- |
| `connecting` | Opening an attempt, including DNS; headers alone do not establish streaming. |
| `streaming` | Authorized ingest emitted aligned TS; this is alignment, not codec validation. |
| `backoff` | Waiting to retry a transient upstream failure or finite EOF. |
| `blocked` | DNS resolved only disallowed addresses; waiting to re-resolve/revalidate. |
| `failed` | Terminal local ingest/persistence/worker failure; keeps the exclusive attachment. |
| `stopping` | Canceling/joining work; producer authority remains fenced until cleanup settles. |

`attempts` saturates at `u64::MAX` and increments when each attempt (including DNS) begins.
`last_error` is nullable and clears on the first aligned TS of a new attempt. `retry_in_ms`
is nullable and reports monotonic remaining delay only in `backoff`/`blocked`.

Retryable status codes are `dns_timeout`, `dns_failed`, `address_blocked`, `connect_timeout`,
`connect_failed`, `tls_failed`, `headers_timeout`, `redirect_rejected`, `http_status`,
`unsupported_response`, `body_failed`, `body_frame_too_large`, `read_timeout`,
`progress_timeout`, `upstream_eof`. Terminal codes are `persistence_failed`,
`piece_index_exhausted`, `ingest_failed`, `worker_failed`. A terminal failure stays attached
without retry. Detach/reattach requests fresh admission, but a poisoned persistence generation
remains closed until safe reload on restart or successful full deletion.

Source errors and newly introduced mutation failures use `application/json` and exactly
`{"error":{"code":"..."}}`. Source names validate first, followed by disabled support,
service shutdown and per-name stopping, before any mutation:

| HTTP status | Fixed codes |
| --- | --- |
| `400` | `invalid_name`, `invalid_source_config`, `invalid_source_url`, `source_address_blocked` |
| `404` | `broadcasts_disabled`, `source_not_found` |
| `409` | `producer_conflict`, `source_conflict`, `broadcast_options_conflict`, `broadcast_stopping` |
| `413` | `source_request_too_large` |
| `415` | `source_content_type_required` |
| `500` | `broadcast_persistence_failed`, `broadcast_state_invalid`, `piece_index_exhausted` |
| `503` | `broadcast_service_stopping`, `broadcast_cleanup_timeout` |

Only exact `OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE=1` expands the source address policy;
all other strings deny. This operator switch is separate from transport/tracker opt-ins and
cannot be supplied in source JSON. The established denylist rejects IPv4 private/loopback,
CGNAT, link-local, unspecified, broadcast, documentation and multicast, and IPv6 loopback,
unspecified, multicast, ULA and link-local; mapped IPv4 follows IPv4. The opt-in adds only
private/loopback/CGNAT IPv4 and ULA/loopback IPv6 (including mapped equivalents). It never
unblocks link-local metadata services, unspecified, multicast, IPv4 broadcast/documentation.
Other special ranges retain the existing classifier; this is not a complete IANA classifier.

Each attempt resolves afresh with a fixed 5s DNS limit, chooses/pins one permitted candidate,
and preserves original Host/TLS SNI and certificate verification. There is no previous-address
fallback when DNS becomes blocked. Sources use fresh HTTP/1 clients, no proxies (including
environment/system proxies), redirects, hidden retries, compression, Range resume, forwarded
headers, cookies or custom authorization headers. HTTPS retains bundled roots and normal
hostname checks. Open/header completion is capped at 15s after DNS; configured connection
limits cannot extend it. Accept body-bearing 2xx except 204/205/206; reject partial semantics,
upgrades and nonidentity encoding. Generic/missing MIME is allowed, with TS progress required.
The header acceptance limits are 64 headers and 32 KiB parsed name/value bytes; the locked
HTTP/1 parser also has a finite 417,792-byte read-buffer bound (not a total heap guarantee).

Read idle measures nonempty body data while waiting upstream; empty frames do not reset it.
Aligned TS must progress within 30s, so junk trickle cannot keep a source alive. A local ingest
operation has a 15s terminal limit and never releases a still-active disk fence. Retries use
`min(maximum, initial * 2^k)` from `k=0`, with uniform integer milliseconds in
`[ceil(0.9 * base_ms), base_ms]`. Only 30s of streaming with at least one committed complete
piece resets backoff. Policy denials and clean finite Content-Length EOF also wait and retry.

Every attempt creates fresh resync/signing state at the shared cursor. Pull EOF/error/cancel
never calls finite `finish()`; incomplete TS/signing tails are discarded and exposed piece
indexes are skipped permanently. Completed signed pieces survive, but timestamp/PAT/PMT
continuity across origin restarts is not promised. Reads/ingest are sequential with backpressure,
frames <=256 KiB and feeds <=64 KiB; retained application buffers are one frame, resync tail,
signing payload and one slice's output vector. There is no lifetime body-size limit or claim
about total HTTP/TLS heap. No source URL/query token, address, upstream body/error chain,
storage path or key appears in status/logs/Debug or persisted broadcast records. Operational
source logs contain only validated name/state/fixed codes, throttled to 30s plus one terminal
event. See [deployment environment handling](deployment.md#managed-source-declarations) and
the reservation/storage/platform/RTMP guarantees above before backing up or rolling back.

## Stream status

An active stream status response has stable field names and numeric counters:

```json
{
  "network": "ace",
  "id": "<id>",
  "clients": 1,
  "client_list": [{"address": "192.168.1.20", "since": 1763100000, "output": "ts"}],
  "peers": 4,
  "bitrate": 2450000,
  "download_bps": 2450000,
  "upload_bps": 800000,
  "outputs": ["ts"],
  "buffer_ms": 6200,
  "normalization": null,
  "uploaded": 1048576,
  "peers_served": 2,
  "recovery": {
    "upstream_reconnects": 0,
    "stale_teardowns": 0,
    "skipped_evicted_gaps": 0,
    "signature_rejects": 0,
    "active_upstreams": 4
  },
  "lag": {
    "head": 1206,
    "request_head": 1208,
    "cursor": 1203,
    "head_pieces": 3,
    "request_pieces": 5,
    "head_ms": 4500
  },
  "metadata": {
    "title": "Example Sports",
    "bitrate": 2450000,
    "categories": ["sports"]
  },
  "resolution": {
    "source": "catalog",
    "namespace": "acestream",
    "saved_age_s": null
  }
}
```

`resolution` says which source answered the descriptor lookup when the stream started:
`source` is one of `catalog`, `peer` (opt-in raw-hash BEP-9 fallback), `resolver` (an open
resolver configured in `OUTPACE_RESOLVERS`), `bundle` (a bundle file in `OUTPACE_RESOLVERS` or
imported with `outpace descriptors import`), `broadcast` (this
daemon's own broadcast), `local` (`local:` descriptors) or `transport-url`; `namespace` is
`acestream` (content id), `btih` (bare infohash) or `null` for selectors that are not names.
`saved_age_s` is non-null only when the catalog was unreachable and the saved
last-known-good descriptor was used; it is that descriptor's age in seconds. Labels never
carry an id, host or URL. `resolution` appears only in responses from a running session, where it
is present from the start (also while connecting or buffering) and `null` for providers that
do not report it. It is absent from record responses: the attempt record given before a
session exists (while resolving or connecting, or after a failed start) and the retained
`ended` record after a session is removed.

`normalization` is `null` on raw sources, including when only HLS-only conversion
is enabled. Shared live-TS normalization exposes one latest snapshot, for example
`{"generation":2,"state":"failed","failure":"child_exit"}`. States are
`classifying`, `starting`, `ready`, `recovering`, `failed` and `stopped`; nonfailure
states have `failure: null`. Failure codes are `unsupported`, `deadline`,
`input_overflow`, `admission`, `child_exit`, `pipe`, `pump`, `output_invalid`,
`output_stall` and `recovery_limit`. This is current state, not an error history.
A failed source remains observable until normal stop/idle teardown; another request
does not automatically start a replacement child.

`download_bps` and `upload_bps` read the session's existing five-second rate meters (bits per
second; `download_bps` equals `bitrate`). `outputs` lists the outputs in use, in the fixed order
`ts`, `hls`, `timeshift`, `cast`: each client entry's `output`, plus `hls` while the native HLS
packager was fetched within the 30-second idle grace. It is read from the client registry when
the status is built, never per chunk. The start-attempt form has `0`, `0` and `[]`.

`clients` counts direct consumers of the shared byte stream; internal HLS packaging does not
inflate it. See [Stream clients](#stream-clients) for what counts and for `client_list`. The top-level `bitrate` is the measured session rate; `metadata.bitrate` is the
descriptor's advertised rate converted from its raw bytes-per-second unit. Both JSON rates
are bits per second (conversion saturates at the unsigned 64-bit maximum). `buffer_ms` is the
estimated duration currently queued on the server, and `uploaded` is bytes. In particular, `buffer_ms` is not a
decoder or player lead measurement: a client can drain the server queue faster than real time,
or maintain its own independent buffer. Metadata always has the stable `title`, `bitrate`, and
`categories` fields;
descriptors without metadata return `null`, `null`, and `[]` respectively.
The descriptor title is authoritative for both `metadata.title` and `Icy-Name`; Outpace does not
invent a title.
Live HLS media playlists are unchanged because they have no portable stream-title field.


## Stream clients

`GET /streams` entries and active `GET /streams/<network>/<id>/status` responses carry
`clients` and `client_list`. Both come from one per-session registry: every subscription
adds an entry when it opens and its RAII guard removes it when the subscription is dropped,
so the count and the list are read together and never disagree.

```json
{"network":"ace","id":"cid:0123456789abcdef0123456789abcdef01234567","clients":2,
 "client_list":[{"address":"192.168.1.20","since":1763100000,"output":"ts"},
                {"address":"127.0.0.1","since":1763100042,"output":"cast"}]}
```

- `output` is the kind of playback the entry serves: `ts` (default), `hls` (a compat HLS lease
  on the live edge), `timeshift` (a compat HLS lease whose view replays history) or `cast` (a
  renderer fetch, or the controller entry while `play` runs). `hls` also marks the short-lived
  entry that holds a session while a native HLS packager starts. RTMP, SRT and broadcasts do
  not open stream subscriptions, so they never appear here.

- `address` is the IP of the TCP peer of the HTTP request that opened the subscription.
  IPv4-mapped IPv6 peers are shown as IPv4. Forwarding headers such as `X-Forwarded-For`
  are never read, so behind a reverse proxy every client shows the proxy's address. It is
  `null` only when the router runs without connect info (in-process tests).
- `since` is the Unix time, in seconds, when that subscription opened.
- Entries are in subscription order, oldest first. The list holds at most 64 entries;
  `clients` stays exact beyond that and only the list is truncated.
- The start-attempt form of the status response (`resolving`, `connecting`, or a retained
  `failed`) has `clients: 0` and `client_list: []`.

What counts as one client:

| Playback | One client per | Address recorded | Removed when |
| --- | --- | --- | --- |
| Direct MPEG-TS (`/streams/<network>/<id>`, `.ts`) | open response body | the playback request | the body is dropped (client disconnect, EOF, stop) |
| Compat direct TS (`/ace/getstream`, `/ace/r/...`) | open response body | the playback request (not a `format=json` mint, which opens nothing) | the body is dropped or its lease ends |
| Compat HLS (`/ace/manifest.m3u8`) | playback lease | the request that opened the lease, once | the lease stops, expires or is evicted; playlist and segment fetches do no client work |
| Cast (`/cast/s/...`) | renderer fetch, plus a short-lived controller entry while `play` runs | the renderer, or the controller that called `play` | the fetch ends, or `play` returns |
| Native HLS (`/streams/<network>/<id>.m3u8`) | not counted (no lease) | - | - |

VOD (`/vod/...`) does not appear in `/streams`. The list costs one small registry entry
per subscription or lease and no per-chunk work.

Privacy: the list is always included. Anyone who can reach `OUTPACE_BIND` can see which IP
addresses are watching each stream; keep the API on loopback or a trusted network, or put an
authenticating proxy in front of it.

## Origin HLS

Some descriptors carry no swarm: they name an HTTP(S) HLS manifest. These are not
peer-to-peer sources, so Outpace never opens a session for them.

**Default: direct handoff.** Live playback routes (`/streams/…`, `/ace/getstream`,
`/ace/manifest.m3u8`, and a compat JSON lease's `playback_url`) answer `302` with the
origin URL (for `/ace/getstream`, unless [HLS-as-TS](#hls-as-ts) is on) and `Cache-Control: no-store`. The player then talks to the origin itself.
Compat JSON starts that resolve early return `playback_url` (the origin URL),
`is_direct: true` and `transport: "hls"`, without stat or command URLs. The daemon makes
no outbound request to the origin.

**Opt-in: managed relay (`OUTPACE_MANAGED_HLS=1`).** The same routes instead create a
per-viewer relay lease and redirect to `/origin-hls/<token>/0.m3u8`. JSON starts add
`managed_origin: true` and a `stop_url`; `DELETE stop_url` ends only that viewer. The
relay rewrites master variants, alternate renditions, I-frame playlists, media segments
and initialization maps to local URLs. Origin URLs and their signatures never reach the
player. Media sequence numbers, discontinuities, programme date-time, byte ranges and
`ENDLIST` are preserved. The relay neither transcodes nor buffers: the player chooses
variants and pulls segments, and each request is fetched from the origin (or from a
short cache).

Enabling the relay makes the daemon fetch URLs supplied by descriptors, so every fetch
runs under the public-destination policy:

- Only HTTP(S) is accepted, without credentials.
- Every request and every redirect is resolved, and the resolved address is checked.
  Loopback, private, link-local (including cloud metadata), CGNAT, unique-local,
  multicast and unspecified addresses are refused. There is no operator override.
- The connection is pinned to the checked address. System proxies, cookies and ambient
  authorization are not used.
- Connections are reused only after that check. The relay keeps at most 16 HTTP/1
  clients, keyed by origin authority *and* checked address, each with one idle
  connection. Idle connections close after 15 seconds, clients retire after 60 seconds,
  and a changed DNS answer retires the client pinned to the old address.
- At most three redirects are followed, and HTTPS-to-HTTP redirects fail.
- Each acquisition, including queueing, has a 30-second deadline.
- Playlists are capped at 1 MiB, 16 KiB per line and 512 references; media responses at
  16 MiB.
- Only playlist requests offer `Accept-Encoding: gzip, identity`; segments, maps and byte
  ranges request `identity`, and any other response encoding is refused. A gzip playlist
  is capped at 1 MiB both on the wire and decoded. Every member's CRC and length footer
  is verified, at most 16 concatenated members are accepted, trailing or malformed data
  fails, and decoding observes the same deadline and stop as the fetch.

Capacity is bounded too: at most 64 viewers, 16 admitted client requests and four
concurrent upstream fetches. Each viewer keeps at most 1,024 URL entries and 512 KiB of
URL text. A viewer expires after 60 seconds idle, and after six hours in any case. Media
is cached only with explicit fresh origin permission, for at most 30 seconds, within a
global budget of 16 MiB and 1,024 entries.

Relay errors are plain-text codes with `no-store`:

| Status | Code | Meaning |
| --- | --- | --- |
| `400` | `invalid_hls_origin`, `invalid_origin_range` | Refused origin URL or destination, or an invalid `Range` |
| `404` | `origin_not_found`, `origin_cancelled` | Unknown, expired or stopped token or resource |
| `415` | `unsupported_origin_playlist` | Unsupported HLS feature, or a query string on a relay URL |
| `502` | `invalid_origin_playlist`, `origin_resource_limit`, fetch codes | The origin response was invalid, too large or failed |
| `503` | `origin_capacity` | Viewer or admission limit reached |
| `504` | `origin_timeout`, timeout fetch codes | Acquisition deadline |

When the origin itself answers with an HTTP error, the relay still returns `502`. It
adds `X-Outpace-Upstream-Status: <origin status>`, and the body is one of
`origin_upstream_unauthorized` (401), `origin_upstream_forbidden` (403),
`origin_upstream_not_found` (404), `origin_upstream_gone` (410),
`origin_upstream_rate_limited` (429), `origin_upstream_unavailable` (503), or
`origin_upstream_http_status` for any other status. No other origin header or body
content, such as cookies, `Location` or error pages, is passed through.

Encrypted keys, content steering, variable substitution, low-latency HLS
(parts, preload hints, delta updates), `If-Range` and query-based playlist reloads are
unsupported. The relay has no swarm statistics, peer controls or audio conversion.
With retained history also enabled (`OUTPACE_HISTORY_SECONDS`, off by default),
JSON starts add a `command_url` (`/origin-hls/<token>/cmd`) for bounded replay of
qualifying MPEG-TS media playlists from retained bytes, under the same budget as
native timeshift; see [managed-origin TS replay](timeshift.md#managed-origin-ts-replay).
`GET /origin-hls/status` reports only `enabled` and `active_sessions`. Idle
checks must look at it as well as `/streams`, because relay viewers are not stream
sessions.

### HLS-as-TS

**Opt-in: `OUTPACE_HLS_AS_TS=1`.** Only `/ace/getstream` changes: for an origin
descriptor it serves one continuous `video/mp2t` body instead of the handoff or relay.
`/ace/manifest.m3u8`, native `/streams/…` routes and `get_media_files` are unchanged, so
with both switches on, `getstream` serves TS and `manifest.m3u8` uses the relay. A
direct start fetches the first playlist and opens the first segment before answering,
so an unusable origin, including one that refuses its segments, gets one of the relay
error codes above (with `X-Outpace-Upstream-Status` for an origin HTTP error). A `format=json` start returns `playback_url`
`/ace/hlsts/<token>` with `stat_url` (`/ace/hlsts/<token>/stat`) and `command_url`
(`/ace/hlsts/<token>/cmd`); stat reports `dl` and the bytes delivered, and `method=stop`
is the only command. A compat TS lease whose source resolves late plays the origin as TS
and keeps its lease. These routes exist only while the switch is on.

A master playlist is followed one level only, to its highest-`BANDWIDTH` variant (the
later one on a tie) among those whose `AUDIO` group is not a separate rendition with its
own URI; a master with no such variant answers `415`. The media playlist must hold whole,
unencrypted MPEG-TS segments (no `EXT-X-KEY` method other than `NONE`, no `EXT-X-MAP`,
no byte ranges, no segment or target duration over 20 seconds); otherwise the start
answers `415`. A viewer starts three segments behind the live edge and fetches each new
segment in order, one at a time, under the same fetch policy, redirect rule and
30-second deadline as the relay, with segments capped at 32 MiB. Everything before the
answer (playlists and up to three starting-segment attempts) shares one 30-second budget;
a start still waiting on the origin when it runs out answers `504`. Requests send the
shared `User-Agent: outpace/<version>`, or the engine User-Agent with
`OUTPACE_ACESTREAM_IDENTITY`, as the relay does.
Bodies are forwarded on 188-byte packet boundaries. The response aborts with an error
for a non-TS segment, a playlist that becomes unsupported, a viewer that delivered no
data, or a client still waiting to take a segment when its deadline passes. Media
sequence restarts, including a lower discontinuity sequence, rejoin the live edge. A
viewer ends when the client leaves, its lease is stopped or expires, the playlist ends,
or 45 seconds pass without a new segment. At most 256 JSON leases are kept; a full table
replaces the least recently used lease that has no viewer.
Origin body frames larger than 256 KiB, which the HTTP/1 parser can return under
backpressure, are forwarded as zero-copy 256 KiB slices instead of failing the segment.
Capacity: 16 viewers, 64 outstanding JSON leases, and 8 queued pieces per viewer, each
holding at most one 417,792-byte parser buffer (about 3.2 MiB per viewer, 51 MiB in
all). Over capacity, starts answer `503 origin_capacity`.

### Local engine aliases

A catalog-authenticated content-id entry may name the broadcaster's own stock engine,
for example `http://127.0.0.1:6878/ace/getstream?id=<content id>`. That URL is a typed
reference, not an origin: Outpace never fetches it, hands it to a player or relays it.
It qualifies only when all of these hold, checked on the raw text so that no URL
normalisation widens the accepted forms:

- scheme `http://`, no userinfo, no fragment;
- host a literal loopback address in canonical form (`127.0.0.0/8` dotted decimal, or
  `[::1]`), never a name; an optional canonical decimal port;
- path exactly `/ace/manifest.m3u8` or `/ace/getstream`;
- a query of `key=value` pairs, strictly percent-decoded, holding exactly one
  `infohash`, `id` or `content_id` key with a 40-hex value and nothing else.

A manifest URL on `localhost`, a dotted-digit `127.` host or a loopback IPv6 literal, with a path
under `/ace/`, that fails any rule is refused: native starts answer `422`
(`unresolvable`) and compat starts return their in-band error. Any other manifest URL
keeps the HLS handoff above. A qualifying alias resolves its target
once through the normal resolver: an infohash target needs an authenticated catalog
descriptor bound to that infohash, and a content-id target follows the content-id rules
below, its own HLS origin being handed off as usual. A target that is itself such an
alias, or the requested content id, is refused. The session stays keyed by the
requested content id. Nothing about the alias is cached: the requested entry is looked
up on every resolution, as for any HLS-origin entry (twice on a cold compat start, which
resolves once to answer and once to open), while the verified target lands in the usual
infohash index or catalog cache. Private peer mode never consults the catalog,
so it never sees an alias. Errors and logs name neither the URL nor its identifiers.

## Content-id resolution

Live and VOD content-id inputs resolve through the catalog by default. Catalog failure
returns an error; automatic BEP-9 peer fallback is disabled. The same daemon can resolve
its own broadcast content ids using its trusted local broadcast registry.

Set `OUTPACE_BEP9_CONTENT_ID_FALLBACK=1` on the receiving daemon or standalone `play`
process to enable BEP-9 fallback after catalog failure. This supports the raw wrapped
transport-file hash convention used by Outpace broadcasts. The peer result must satisfy
`SHA1(raw wrapped transport bytes) == requested identifier`; this is not an established
public catalog content-id derivation. Peer results stay outside the catalog-provenance
infohash index and do not authorize later bare-infohash playback.

The broadcast Ace link needs this opt-in when used across daemons or by standalone `play`.
Alternatively, use `http://<host>:<http-port>/broadcast/<name>` as a transport URL, subject
to the receiver's transport-URL access policy. Same-daemon broadcast playback needs no
opt-in.

Transport-file URL fetching explicitly ignores environment and system proxies and never
follows redirects. Its independent `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT=1` opt-in stays
narrow: private/loopback/CGNAT targets are permitted, while link-local, unspecified,
multicast, broadcast and documentation addresses remain blocked. Fetches retain a 1 MiB
body ceiling, a 5-second connect timeout and a 15-second finite request deadline.

See [protocol note 63](protocol/notes/63-bep9-content-id-policy.md) for evidence,
trust boundaries and migration details.

## Infohash inputs

Catalog resolution verifies the response signature, request nonce and transport checksum.
The engine-compatible signature uses an embedded shared key rather than a server-only trust
anchor; [protocol note 62](protocol/notes/62-catalog-response-authentication.md) describes the
remaining forgery risk over plain HTTP.

An `ih:<infohash>` selector first uses an owned broadcast or an indexed verified
descriptor, then queries the signed catalog on a cold lookup. Authentication,
nonce and checksum validation precede decoding; the descriptor's computed swarm
infohash must equal the requested hash before its geometry, pubkey and trackers
are used. The descriptor is indexed only after that check. Failed cold lookups
are cached for five seconds in a separate bounded 128-entry cache; verified local
metadata takes precedence. Unavailable or mismatched descriptors return
`422 Unprocessable Content` with a plain-text reason. BEP-9 and transport-URL
results do not populate this index. Native bare hex values still mean content ids;
use `ih:` explicitly for swarm infohashes.

## Live statistics

Top-level `bitrate` measures contiguous reassembled media payload in bits/second,
not the descriptor's advertised bitrate. A nominal five-second window is sampled
once per second independently of status polling. Reads do not alter the rate;
inactivity expires it even while source output is pending. Sampling limits
boundary precision to about one second. Framing, signatures, duplicate blocks and
injected tables are excluded. Existing `downloaded` totals, where exposed, still
count delivered MPEG-TS, so their delta need not equal this incoming-payload rate.

`buffer_ms` observes the startup reservoir while collecting/draining, using PCR
or the existing descriptor-rate estimate. After release it observes contiguous
complete media at the reassembler cursor; partial pieces and pieces beyond a
hole do not count. It excludes the provider handoff channel, socket buffers,
session broadcast backlog, HLS retention and all client buffers. It can correctly
approach zero after draining and must not be interpreted as player lead.

`livepos` is null until a position is known. Otherwise `pos` is the next piece
needed by reassembly, `last` the pool's request head (the highest piece any request
may target), native-only `head` the trusted live head described under `lag`, `live_first` and
`live_last` the advertised active-window bounds (null when unavailable), and
`buffer_pieces` the complete contiguous pieces ready at that cursor. `is_live` is
1; `first_ts` and `last_ts` are null because no verified mapping to engine
wall-clock timestamps is available. These observations are not a client's
playhead or an authenticated source clock. Other providers without independent
readers retain their existing post-output cached statistics behavior.

Native `livepos.buffer_complete` distinguishes a completed buffer measurement
from unavailable numeric zeros. When false, `buffer_ms` and `buffer_pieces` are
unavailable; when true, numeric zeros are completed measurements.
`buffer_pieces=0` indicates no complete contiguous pieces; `buffer_ms=0` alone
does not establish emptiness. Cursor
movement and completed-piece additions invalidate measurements while an
incremental scan catches up. These metrics do not gate media readiness. The
compatibility position object omits `buffer_complete`, so its numeric zeros alone
cannot distinguish unavailable from empty.

`recovery` is null for providers without recovery observations. Observed live
sources expose all five numeric fields from session creation, initially zero.
Counters last for one source session, survive upstream pool rebuilds, and reset
for a new source. Teardown clears active coverage and `active_upstreams` while
retained snapshots preserve historical counters.

- `upstream_reconnects`: successful runtime admissions after the first admitted
  pool has ended, once per admitted transport, including reuse of an address.
  Initial admissions, ordinary expansion of the initial pool, failed attempts,
  gossip-only transports and provisional startup replacement do not count.
- `stale_teardowns`: actual stale-budget pool shutdowns returning `PoolStale`,
  once per shutdown; individual peer losses do not count.
- `skipped_evicted_gaps`: actual forward cursor jumps in reconnect resume or
  evicted-gap recovery, once per gap regardless of piece count. Initial prefetch
  and live-head catchup pruning do not count.
- `signature_rejects`: assembled pieces whose source signature verification
  returns false. A retried piece can fail again. Malformed blocks, trailer split
  failures, invalid keys, stale/future pieces and duplicates do not count.
- `active_upstreams`: currently admitted peer runtimes, including choked and
  provisional runtimes; connecting, queued and gossip-only transports are excluded.
  Every pool exit, cancellation and source teardown clears this gauge.

Compatibility `/ace/stat` keeps its established fields and mappings unchanged;
these recovery observations are exposed only by native status.

`lag` reports how far the live pool's cursor trails the live edge (#601). It is null
for sources that publish no live position (VOD and non-pool providers) and until the
pool has placed its cursor; the attempt-only response (no running session) omits it,
as it omits `livepos`. All values are piece indexes or piece counts from the snapshot
`livepos` already reads, so it adds no sampling:

- `head`: the trusted live head. Once output has started it is the corroborated live
  edge, with one vote per host: with two or more hosts it follows the second-highest
  advertised edge, and a lone host can lift it at most one request horizon past the
  highest piece received, so it can run ahead of what has been received or delivered.
  Before the first byte is emitted, the startup policy applies instead and a single
  candidate's claim can move it, so a pre-output `head` does not mean peers agree. It
  never moves backward and is never behind `cursor - 1`.
- `request_head`: the highest piece any request may target (the trusted head or the
  highest claim a candidate advertised, whichever is higher); equal to `livepos.last`.
- `cursor`: the next piece reassembly needs; equal to `livepos.pos`.
- `head_pieces`: `head - cursor`, saturating at 0. 0 means only the head piece (or
  nothing) is outstanding.
- `request_pieces`: `request_head - cursor`, saturating at 0.
- `head_ms`: `head_pieces` scaled by the pool's measured duration per ready piece (the
  duration of the `livepos.buffer_pieces` complete pieces at the cursor, divided by their
  count). Null unless `livepos.buffer_complete` is true and both are nonzero. It uses the
  pool's own measurement, so it is not `buffer_ms / livepos.buffer_pieces` while the
  startup reservoir is collecting or draining, when top-level `buffer_ms` reports the
  reservoir instead. It is an estimate, not a playback-clock measurement.

A `head_pieces` that grows over successive polls means the pool is falling behind the
live edge. Compatibility `/ace/stat` does not expose `lag` or `livepos.head`.

## Live startup buffering

Direct MPEG-TS playback now defaults to a server-resident startup reservoir with a 30-second
target (`OUTPACE_PREBUFFER_MS=30000`), a 128 MiB payload ceiling
(`OUTPACE_PREBUFFER_BYTES=134217728`), and a 15-second collection deadline
(`OUTPACE_PREBUFFER_TIMEOUT_MS=15000`). The target is media-clock duration when usable timing is
present, with the advertised bitrate as a fallback. This intentionally adds startup latency in
exchange for resilience to transient swarm jitter. The server releases early when the byte limit
or deadline is reached, so a short advertised live window degrades to the media collected so far
rather than waiting indefinitely. The byte ceiling covers queued payload; allocation metadata,
the seed store, HLS segments, and other daemon state are additional memory overhead.

Set `OUTPACE_PREBUFFER_MS=0` to disable the reservoir and retain the earlier immediate-release
behavior. The byte budget must still hold at least one 188-byte MPEG-TS packet. A nonzero target
requires a nonzero timeout.

HLS defaults to 5-second target segments (`OUTPACE_HLS_SEGMENT_DURATION_MS=5000`), an eight-segment
retained window (`OUTPACE_HLS_WINDOW_SEGMENTS=8`), six completed startup segments
(`OUTPACE_HLS_STARTUP_SEGMENTS=6`), and a 45-second playlist startup timeout
(`OUTPACE_HLS_STARTUP_TIMEOUT_MS=45000`). A new playlist request waits for the startup count or
the timeout. `OUTPACE_HLS_STARTUP_SEGMENTS=0` retains compatibility by behaving as one segment.
The generated `EXT-X-START` points near the beginning of the retained startup window, but it is
advisory: clients may choose a different starting position and maintain their own buffer policy.

## Casting

With `OUTPACE_ENABLE_CAST=1` the daemon can find DLNA/UPnP media renderers with an AVTransport
service on the LAN and tell one to play a live stream. The user guide is the
[Casting wiki page](wiki/Casting.md); this section keeps the route contract.

- Discovery runs only when `GET /cast/targets` is called. The result (at most 16 renderers) is
  cached for 60 seconds; `?refresh=1` or `?refresh=true` searches again. The response is
  `{"targets":[...],"age_secs":N}`.
- `POST /cast/targets/<target>/play` requires `Content-Type: application/json` and the body
  `{"network":"ace","id":"<id>"}`, where `id` takes the same forms as `/streams/ace/<id>`,
  including a `key:` name written with `~` or `/` before its label, whose label may contain `.`
  (an optional `.ts` suffix is stripped). It holds a viewer on the shared live session while the
  renderer is told about it, then returns `target`, `network`, the canonical `id` and the
  stream `url`. The renderer sequence runs in its own task: a client that disconnects before
  the answer does not cut it short, so the cast either ends up playing or is cleaned up as a
  failed `play` (cast removed, best-effort `Stop`). Each `play` mints a new random `/cast/s/<token>.ts` URL; `stop`, a `play` that
  fails while controlling the renderer, and a successful `play` to the same renderer retire the
  old one and end any response still open. A `play` rejected before that (validation `400`s,
  an unknown target, or a stream that cannot start) returns its error and leaves the current
  cast untouched.
- `GET /cast/targets/<target>/status` returns `target`, `transport_state`, `transport_status`,
  `speed`, a `cast` object (`network`, `id`, `url`, `stream_connections`) or `null`, and
  `fetching`.
- Cross-site `POST` requests are refused with `403` `cross_origin`.

Errors are `{"error":"<code>","message":"..."}` (renderer SOAP faults add `upnp_error`):

| Status | Code |
| --- | --- |
| `400` | `invalid_request`, `unknown_network`, `invalid_id` |
| `403` | `cross_origin` |
| `404` | `unknown_target`, `no_peers`, `stream_not_found` |
| `409` | `loopback_bind`, `unsupported_bind` |
| `422` | `origin_hls_unsupported`, `stream_unavailable` |
| `502` | `renderer_unreachable`, `renderer_invalid`, `renderer_http_error`, `renderer_fault`, `network` |
| `503` | `discovery_failed`, `capacity_exhausted` |
| `504` | `renderer_timeout` |
| `507` | `no_space` |

`play` needs an `OUTPACE_BIND` address the renderer can reach; a loopback bind fails with
`409` `loopback_bind` before any renderer traffic. The routes add no authentication; keep the
HTTP bind on a trusted network.

## Stream search

`GET /search` exists only with `OUTPACE_COMPAT_ACESTREAM_SERVICES=1`; it does not need
`OUTPACE_ACE_COMPAT`, and private peer mode refuses the setting at startup. Query parameters:

| Parameter | Default | Limit |
| --- | --- | --- |
| `query` | empty (browse) | 256 UTF-8 bytes; no control characters |
| `page` | `0` | Zero-based integer, 0–10,000 |
| `page_size` | `10` | Integer, 1–200 |
| `category` | omitted | 64 UTF-8 bytes; no control characters; empty means omitted |

Unknown and duplicate parameters are rejected with `400` before outbound work. Success is
`{"result":{"total":N,"results":[...]},"error":null}`; failures are
`{"result":null,"error":"<code>"}`. Every response carries `Cache-Control: no-store`.

| Status | Code |
| --- | --- |
| `400` | `search_invalid_query` |
| `429` | `search_rate_limited` (`Retry-After: 30`) |
| `502` | `search_invalid_upstream_response`, `search_response_too_large`, `search_upstream_unavailable` |
| `503` | `search_busy` (`Retry-After: 1`), `search_unavailable` |
| `504` | `search_timeout` |

Result shape, deadlines, concurrency, caching and privacy trade-offs are described in the
[Stream Search wiki page](wiki/Stream-Search.md).

## Player and middleware integration

Point VLC or a media-server channel at the extensionless native URL for direct MPEG-TS playback:

```text
http://127.0.0.1:6878/streams/ace/<id>
```

The explicit MPEG-TS and HLS forms remain available:

```text
http://127.0.0.1:6878/streams/ace/<id>.ts
http://127.0.0.1:6878/streams/ace/<id>.m3u8
```

For dispatcharr-style playlist integration, generate entries using one of these URLs. No
`/ace/getstream` handshake is required. Use `GET /streams` and per-stream `/status` for
monitoring; do not poll a playback URL as a health check because that creates or joins a session.

## Supported Ace HTTP subset

Legacy `/ace/*`, `/server/api`, and `/webui/api/service` routes are enabled by default, so
middleware that cannot consume native URLs works unchanged. Disable the adapter with:

```bash
OUTPACE_ACE_COMPAT=0 outpace serve
```

The canonical variable wins whenever
present, including false; `OUTPACE_EXPERIMENTAL_ACE_COMPAT` is a deprecated fallback only
when it is unset. The selected value must be exactly `1`, `true`, `0`, or `false`;
empty, malformed, and non-Unicode selected values fail startup. Unused legacy values
are ignored. Rename the old variable when migrating and restart the daemon to apply changes
(recreate the service for Compose).

The flag does not change native routes. Compatibility is deliberately not a full engine clone:
account/premium, UI remote control, channel catalog, playlist/EPG, and encrypted-content features
are unsupported. The live `/ace/manifest.m3u8`, tokenized `/ace/m/...m3u8`, and
`/ace/c/<session>/<seq>.ts` adapter reuses the native live HLS packager; compatibility VOD remains
deferred. The exact supported methods and error envelopes are pinned in
[`protocol/compat-matrix.md`](protocol/compat-matrix.md). With `OUTPACE_HISTORY_SECONDS` set,
compatibility HLS viewers can also rewind into retained history and return to live through
Outpace-specific `/ace/cmd` methods; see [timeshift](timeshift.md).

Compatibility `getstream`, `manifest` JSON, and `stat` responses expose the same nested metadata
object. Compatibility direct and tokenized MPEG-TS playback do not emit `Icy-Name`;
the native TS routes described above include it when the descriptor supplies a title.
Compatibility live HLS follows the global `OUTPACE_HLS_AUDIO_NORMALIZE` policy.
The separate `OUTPACE_LIVE_AUDIO_NORMALIZE` switch normalizes the shared source for
both TS and HLS, superseding HLS-only conversion when both are set. Per-request
transcoding hints do not configure conversion. Both switches are off by default;
see [audio prerequisites and limits](live-audio.md).
