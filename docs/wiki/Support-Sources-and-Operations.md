# Support Sources and Operations

This page is for operators: keeping chosen streams running with nobody watching, and monitoring
a running daemon.

## Support sources

A **support source** is a live stream that Outpace keeps open and seeds to other peers even
when no local viewer is watching. Use it to:

- run a node that helps distribute particular public channels;
- keep a channel warm so the first viewer starts instantly.

The support pin works like an invisible viewer. Real viewers and HLS clients join the same
download and share its [session slot](Configuration#limits-and-admission).

### Configure

```bash
export OUTPACE_SUPPORT_SOURCES='{"relay1":"0123456789abcdef0123456789abcdef01234567"}'
outpace serve
```

The value is a JSON object mapping a name of your choice to a live selector: a content id, an
`ih:` infohash with a verified descriptor, or a transport-file URL.

- At most 8 entries and 64 KiB.
- Names are 1–64 ASCII letters, digits, `_` or `-`. Selectors are at most 4096 bytes.
- Don't put credentials in names.
- **Requires** `OUTPACE_ENABLE_INBOUND` and `OUTPACE_ENABLE_SEEDING` to be on. Outpace won't turn
  them on for you; startup, or the change, fails instead.
- Not compatible with [private peer mode](Private-Peer-Mode).
- VOD, protected content, and transport URLs on private or loopback addresses are rejected.
- Sources start after all listeners are up.

### Changing the declarations

(edge) `support.sources` (`OUTPACE_SUPPORT_SOURCES`) is a [property](Properties) that applies with
a [reload](Properties#reloading), without a restart. Change it with `PATCH /properties`, then
`POST /engine/reload`. After editing the config file, reload with `{"reread_file": true}` or
`SIGHUP` instead: a reload without a body doesn't read the file again.

```bash
curl -X PATCH http://127.0.0.1:6878/properties -H 'Content-Type: application/json' \
  -d '{"set": {"support.sources": {"relay1": "0123456789abcdef0123456789abcdef01234567"}}}'
curl -X POST http://127.0.0.1:6878/engine/reload
```

The reload compares the new declarations with the running ones, by name:

- A **new name** starts. A daemon started with no declarations gets its first ones this way, and
  `GET /support`, the start and stop routes and `features.support_sources` on `GET /engine`
  follow.
- A **removed name** stops; real viewers keep watching. Removing every name leaves none.
- A name whose **selector changed** restarts with the new one, and its `epoch` goes up.
- **Unchanged names are not touched.** One you stopped with `POST /support/<name>/stop` stays
  stopped; use `start`.

A support change needs `peer.inbound.enabled`: when you turn both on in one `PATCH`, the support
change is listed with `blocked_by` and the reload applies inbound first, then support. Turning
both off works the same way, in the other order. `peer.seeding.enabled` applies only at a
restart.

The new declarations are checked offline before anything changes: a selector that can't be
used, or more than 8 declarations running at once, makes the reload fail with `kept: "previous"`
and every source keeps running as it was. That check doesn't look the stream up: a replacement
that later can't be resolved or played retries like any support source, and the source it
replaced stays stopped. A stopped source can take up to 5 seconds to clean up before the new ones
start. If the engine shuts down during that wait, the reload reports `kept: "partial"`.

**Anyone who can reach the API can now start support streams**, which join swarms and upload
with your bandwidth with nobody watching. Keep the API on a trusted network; see
[Properties](Properties#changing-properties-over-http).

### Control

| Request | Effect |
| --- | --- |
| `GET /support` | Lists each declaration: name, desired and observed state, reason, attempts, bytes emitted, retry delay. A running declaration also shows its traffic: `uploaded` (bytes), `download_rate` and `upload_rate` (bytes per second), `peers` (upstream peers connected) and `peers_served`. They are `null` while it is not running. It never shows selectors. |
| `POST /support/<name>/stop` | Stops supporting that source. Real viewers keep watching. |
| `POST /support/<name>/start` | Starts it again, or restarts it after a terminal error. |

```bash
curl http://127.0.0.1:6878/support
curl -X POST http://127.0.0.1:6878/support/relay1/stop
curl -X POST http://127.0.0.1:6878/support/relay1/start
```

- POST bodies must be empty.
- A `202` means the command was accepted. Poll `GET /support` to see it take effect.
- Unknown names return `404`. These routes can't create declarations; (edge) change
  `support.sources` and [reload](#changing-the-declarations) instead.
- A browser request whose `Origin` differs from the `Host` it was sent to gets
  `403 cross_origin`, so a web page can't start or stop a source; curl and other clients that
  send no `Origin` are unaffected.
- `DELETE /streams/ace/<id>` on a supported stream also disables its support, so it isn't
  immediately restarted. Use `start` to re-enable it.
- API start and stop aren't saved. A restart applies the declarations again.

### Recovery

| Event | What happens |
| --- | --- |
| Network, discovery or admission failure | Retries after 1, 2, 4, 8 and 16 seconds, then every 30 seconds. The backoff resets after 30 seconds of real progress. |
| The source ends normally | A fresh run starts. Direct TS viewers see the stream end and reconnect. HLS viewers get a closed playlist (`ENDLIST`) and must reopen the URL. |
| Invalid, unsafe or protected descriptor | Stops with an error until you `start` it again. |
| `OUTPACE_MAX_SESSIONS` reached | Waits and retries. Existing streams stay joinable. |

## Health and status endpoints

None of these start a stream. Use them for monitoring, never a playback URL.

| Endpoint | Shows | Avail. |
| --- | --- | --- |
| `GET /healthz` | `ok` while the HTTP server runs. Liveness only: it doesn't prove peers or media. | all |
| `GET /engine` | Version, build, uptime, memory, session occupancy, enabled features, a read-only config summary, live network state (inbound listener, port mapping, DHT) and traffic totals by kind as JSON. See [Engine summary](#engine-summary). Not in 1.5.1 and earlier. | all |
| `GET /networks` | Provider networks, normally `{"networks":["ace"]}`. | all |
| `GET /properties` | Every [property](Properties#reading-properties-over-http): its value and where it comes from, optionally with metadata and every layer. Secrets show only whether they are set. Also `GET /properties/<path>` and `GET /properties/defaults`. `PATCH /properties` [changes them](Properties#changing-properties-over-http). | edge |
| `GET /streams` | Active streams with their viewer count and metadata. | all |
| `GET /streams/ace/<id>/status` | One stream: start `phase` and `error`, peers, bitrate, server buffer, upload, recovery counters, session occupancy, where the descriptor came from (`resolution`, see [Playing Streams](Playing-Streams)), and `network_path` (`direct` or `proxy`, see [Outbound Proxy](Outbound-Proxy#checking-which-path-is-in-use)). While starting, or shortly after a failed start, only `phase`, `error`, `clients`, `client_list`, `peers` and `network_path`. `404` when neither running nor recently started. | all |
| `GET /events` | Live event feed (Server-Sent Events): engine totals and the stream list every second, status and peers of streams you name, and events such as stream started, stopped, stalled and peer joined. See [Event Feed](Event-Feed). | edge |
| `GET /streams/ace/<id>/peers` | One stream's connected swarm peers: address, direction, discovery source, choke and interest flags, client, rates and totals (see [Playing Streams](Playing-Streams#connected-peers)). Exposes peer addresses to anyone who can reach the API. | edge |
| `GET /streams/ace/<id>/pieces` | One stream's piece window near the live edge: which pieces are held, requested or missing, as one character per piece, with counts (see [Playing Streams](Playing-Streams#piece-window)). No addresses. | edge |
| `GET /origin-hls/status` | Managed-relay state: `{"enabled":...,"active_sessions":...}`. | all |
| `GET /support` | Support-source states. | all |
| `GET /network-policy` | Public or private peer mode and allowlist size. The `proxy` object (from 1.2.0) shows the [outbound proxy](Outbound-Proxy) mode and current path. | all |
| `GET /debug/memstats` | The memory `allocator` the build links and its counters: live heap and resident bytes on jemalloc builds (the 64-bit Linux, FreeBSD and macOS release binaries), none on mimalloc or the system allocator. See [Installation](Installation#memory-allocator). | all |
| `GET /metrics` | Prometheus text metrics. Only when `OUTPACE_METRICS=1` (or, from edge, `diagnostics.metrics.enabled` set with `PATCH /properties`), otherwise `404`. | all |
| `GET /server/api?method=get_status` | `dl` or `idle`, plus `active_sessions`, `occupied_sessions` and `max_sessions`. Needs compat on. | all |
| `GET /server/api?method=get_version` | Outpace version. Needs compat on. | all |

The provided Compose file health-checks `/healthz` every 10 seconds.

### Engine summary

`GET /engine` returns one JSON object describing the running engine, for dashboards and
monitoring that would rather not parse Prometheus text. It is always on, needs no setting, starts
nothing and is cheap: the build, features and config parts are computed at startup (and again
after a [property change](Properties#changing-properties-over-http) that took effect), and each
request only reads uptime, allocator counters, session counts, the network state the listener,
port-mapping and DHT tasks already keep, and the byte counters of each running stream and
broadcast for the traffic totals. Like every route it sits behind
the [host check](Configuration#allowed-host-names) and has no authentication, so keep `OUTPACE_BIND` on a trusted
network. It always answers `200`.

```json
{
  "version": "1.5.2",
  "build": {"os": "linux", "arch": "x86_64", "debug": false, "srt_support": false, "allocator": "jemalloc"},
  "uptime_seconds": 3600,
  "memory": {"allocator": "jemalloc", "allocated": 41943040, "active": 50331648,
             "resident": 67108864, "retained": 16777216, "mapped": 83886080},
  "networks": ["ace"],
  "sessions": {"active_sessions": 1, "viewers": 2, "occupied_sessions": 1, "max_sessions": null},
  "features": {
    "compat": true, "hls_as_ts": false, "search": false, "cast": false, "metrics": false,
    "managed_hls": false, "timeshift": false,
    "audio_normalization": {"enabled": false, "hls": false, "live": false},
    "broadcasts": true, "srt": false, "support_sources": false, "seeding": true, "inbound": true,
    "adopt_inbound": false, "port_mapping": false, "broadcast_catalog_register": false,
    "broadcast_key_names": false, "resolver_relay": false
  },
  "config": {
    "listen": {"http": "127.0.0.1:6878", "rtmp": "127.0.0.1:1935", "srt": null,
               "peer": "0.0.0.0:8621", "resolver_relay": null},
    "http": {"host_check": "default", "allowed_hosts_any": false, "media_cors_origin_count": 0},
    "sessions": {"max_sessions": null},
    "peers": {"mode": "public", "allowed_peer_count": null, "max_unchoked": 8,
              "max_inbound_peers": 64, "max_inbound_per_stream": 16,
              "port_map_backend": "auto", "port_map_external_port": null},
    "cache": {"type": "memory", "seed_store_bytes": 134217728, "seed_retention_secs": 45,
              "seed_ttl_secs": 300, "vod_disk_reserve_bytes": 268435456,
              "descriptor_fallback_entries": 64},
    "hls": {"segment_duration_ms": 5000, "window_segments": 8, "history_max_seconds": 0,
            "history_max_bytes": 134217728, "history_global_max_bytes": 268435456},
    "proxy": {"mode": "off", "endpoint_set": false},
    "srt": {"latency_ms": 120, "max_connections": 4, "passphrase_set": false},
    "resolvers": {"count": 0, "attester_count": 0, "imported_bundle_count": 0},
    "acestream_identity": false,
    "support_source_count": 0,
    "broadcast_source_count": 0,
    "broadcast_profile_count": 0,
    "private_descriptors_set": false
  },
  "network": {
    "mode": "public",
    "inbound": {"enabled": true, "bound": "0.0.0.0:8621", "accepting": true, "advertised": true,
                "accepted_total": 3, "reachable": true, "observed_ip": "203.0.113.7",
                "observed_agreeing": 5, "observed_total": 5, "cross_check": "skipped"},
    "port_mapping": {"enabled": false, "state": "disabled"},
    "dht": {"enabled": true, "disabled_reason": null, "cached_nodes": 12, "bootstrap": "ok",
            "lookups_started": 40, "lookups_in_flight": 1,
            "last_response_unix": 1764900000, "last_success_unix": 1764899990}
  },
  "traffic": {
    "played": {"downloaded": 734003200, "download_rate": 306250,
               "uploaded": 104857600, "upload_rate": 100000},
    "seeding": {"downloaded": 52428800, "download_rate": 0, "uploaded": 8388608, "upload_rate": 0},
    "broadcast": {"downloaded": 0, "download_rate": 0, "uploaded": 0, "upload_rate": 0},
    "total": {"downloaded": 786432000, "download_rate": 306250,
              "uploaded": 113246208, "upload_rate": 100000}
  },
  "properties": {"revision": 0, "pending": {"reload": [], "restart": []}}
}
```

The counters above are examples; the config values are the defaults.

| Field | Meaning |
| --- | --- |
| `version` | Outpace version, as in `outpace --version`. |
| `build` | Target `os` and `arch`, whether it is a `debug` build, whether SRT support was compiled in, and the memory `allocator`. |
| `uptime_seconds` | Seconds since the HTTP API started. |
| `memory` | Allocator counters in bytes, as in `/debug/memstats`: `allocated`, `active`, `resident`, `retained` and `mapped` on `jemalloc`; only `allocator` on `mimalloc` and `system`. A counter that could not be read is `null`. |
| `networks` | Provider networks, as in `/networks`. |
| `sessions` | `active_sessions` (running streams), `viewers` (their subscribers), `occupied_sessions` and `max_sessions` (`null` is unlimited), as in `/streams`. |
| `features` | `true` when a feature is on and its routes or listeners are running. A dashboard can hide the section of any feature that is `false`. `hls_as_ts` needs compat on; `search`, `inbound`, `adopt_inbound`, `port_mapping` and `broadcast_catalog_register` are `false` in [private peer mode](Private-Peer-Mode). `port_mapping` is also `false` with the `none` backend. `broadcast_key_names` is `true` when key names are enabled globally or by any broadcast profile, and `false` in private peer mode. `timeshift` means HLS history is recorded; the compat timeshift routes additionally need compat on. |
| `config.listen` | HTTP, RTMP, SRT, peer and resolver relay addresses. SRT and the resolver relay are `null` when not configured; `peer` is `null` when inbound serving is off (`OUTPACE_ENABLE_INBOUND=0` or private peer mode). |
| `config.http`, `config.peers`, `config.cache`, `config.hls` | Host check, peer limits, port mapping, seed store and HLS limits. See [Configuration](Configuration) and [Environment Variables](Environment-Variables). |
| `config.proxy`, `config.srt`, `config.resolvers` | The proxy mode, SRT limits and resolver counts. |
| `*_set`, `*_count` | Whether a secret or a list is configured, never its contents. |
| `network.mode` | `public`, or `private` in [private peer mode](Private-Peer-Mode), where inbound serving, port mapping and the DHT all report disabled. |
| `network.inbound` | `{"enabled": false}` when inbound serving is off. Otherwise the `bound` listener address, whether its accept loop is `accepting`, whether the port is `advertised` (`false` while an [outbound proxy](Outbound-Proxy) carries traffic), `accepted_total` inbound connections since startup, `reachable` (at least one peer has dialled in; a reload that moves the listener or turns inbound back on starts this over), the public IP peers report seeing us at (`observed_ip`) and `cross_check` against the mapped external IP: `match`, `mismatch` (likely double NAT or CGNAT) or `skipped`. |
| `network.port_mapping` | `{"enabled": false, "state": "disabled"}` unless UPnP or NAT-PMP mapping runs. Otherwise the configured `backend`, the `state`, the `protocol` in use, `external_ip`, `external_port`, `lease_seconds`, `last_refresh_unix`, `expires_unix` and `last_error`. See [NAT and Port Mapping](NAT-and-Port-Mapping#checking-the-mapping-from-the-api). |
| `traffic` | Media moved since the engine started, split by kind (see [Traffic totals](#traffic-totals)). |
| `network.dht` | Mainline DHT activity: `enabled`, `disabled_reason` (`private` or `proxy`), `cached_nodes`, `bootstrap`, `lookups_started`, `lookups_in_flight` and the Unix times of the last answer (`last_response_unix`) and of the last answer that carried peers or a key-name record (`last_success_unix`), `null` until one arrives. See [NAT and Port Mapping](NAT-and-Port-Mapping#dht-state). |
| `properties` | (edge) The properties `revision` and the `pending` lists of [properties](Properties#reading-properties-over-http) waiting for a [reload](Properties#reloading) or a restart. `{"revision": 0, "pending": {"reload": [], "restart": []}}` at startup; every change raises the revision. |

In `network.inbound`, `observed_total` counts every address report the monitor has received.
`observed_agreeing` counts the reports still retained for `observed_ip`. If the monitor drops an
address from its bounded tally and later sees it again, its count starts over, but the total does
not. Do not read these two fields as an exact agreement ratio across all reports. This does not
affect `reachable`, which reports whether a peer has connected inbound.

#### Traffic totals

`traffic` has four objects with the same fields:

| Kind | `downloaded` | `uploaded` |
| --- | --- | --- |
| `played` | Media downloaded from the swarm by streams started for viewers. | Media those streams served to peers: reciprocal uploads to the peers they download from, plus inbound peers served from their seed store. |
| `seeding` | The same, for [support sources](#support-sources) running with no viewer. | The same, for those support sources. |
| `broadcast` | Media your producers pushed into [broadcasts](Broadcasting) (RTMP, SRT or a pull source). | Media served from your broadcasts to peers. |
| `total` | The sum of the three. | The sum of the three. |

- `downloaded` and `uploaded` are cumulative bytes since the engine started. They never go
  backwards: when a stream stops or a broadcast is deleted, what it moved stays in its kind's
  total. (edge) That includes a piece that was still being sent to an inbound peer when the
  stream stopped or the broadcast was deleted; those peers are disconnected then, unless a
  running stream still uses the same store (see
  [Seeding and Peers](Seeding-and-Peers#what-the-limits-dont-do)). They count live streams and
  broadcasts only, not VOD downloads.
- `download_rate` and `upload_rate` are bytes per second (not bits, unlike `download_bps` on
  the status route), measured by the engine between reads at least one second apart. A sooner
  read repeats the last rate, and every reader shares the same measurement, including the
  [event feed](Event-Feed#snapshot). They are `null` until the second read after startup.
- A support source counts as `seeding` while it has no viewer and as `played` while someone
  watches it. Bytes go to the kind the source has when the totals are next read, not when they
  moved: bytes moved before a viewer joined but not yet read count as `played`. Bytes already
  counted stay where they were. A stream that stops is counted one last time as the kind it ran
  as, so a support source released with no viewer stays `seeding`.
- When a broadcast is played on the same engine, the reciprocal uploads of that playback count
  as `played` and the inbound peers served from the broadcast count as `broadcast`, so nothing is
  counted twice.

The summary never contains a secret or a file path: no proxy URL or credentials, resolver or relay
tokens, SRT passphrase or its file, AceStream identity ids, support-source or broadcast-source
targets, private descriptor paths, peer allowlist entries, or data and cache directories. Those
appear only as `*_set` booleans or counts. The `network` object shows this engine's own addresses
(the listener, the mapped external address and the public IP peers report), but peer and DHT node
addresses only as counts, and port-mapping errors only as a short code.

### Prometheus metrics

Set `OUTPACE_METRICS=1` to serve `GET /metrics` in the Prometheus text format on the normal HTTP
bind. It is off by default. The endpoint has no authentication, so keep `OUTPACE_BIND` on a
trusted network or put it behind your reverse proxy.

At most two scrapes collect metrics at the same time, and each has two seconds to finish. A scrape
over either limit gets `503 Service Unavailable` with `Retry-After: 1` and an empty body, which
Prometheus records as a failed scrape (`up` is `0`) rather than partial values. A normal
`scrape_interval` from one or two Prometheus servers never hits these limits.

```yaml
scrape_configs:
  - job_name: outpace
    static_configs:
      - targets: ["outpace:6878"]
```

Labels never contain content ids, infohashes, stream or broadcast names. Per-stream values are
summed for each provider network, and HTTP series use the route template (for example
`/streams/{network}/{id}/status`), not the requested path.

| Metric | Type | Meaning |
| --- | --- | --- |
| `outpace_build_info{version}` | gauge | Always `1`, labelled with the running version. |
| `outpace_uptime_seconds` | gauge | Seconds since the HTTP server started. |
| `outpace_allocator_bytes{kind}` | gauge | jemalloc `allocated`, `active`, `resident`, `retained`, `mapped`. Absent on mimalloc and system-allocator builds. |
| `outpace_admission_occupied` | gauge | Admitted sources, including pending opens. |
| `outpace_admission_limit` | gauge | `OUTPACE_MAX_SESSIONS`. Absent when unlimited. |
| `outpace_sessions{network}` | gauge | Active stream sessions. |
| `outpace_subscribers{network}` | gauge | Clients attached to those sessions. |
| `outpace_peers{network}` | gauge | Connected swarm peers. |
| `outpace_peers_served{network}` | gauge | Distinct peers served at least one chunk. |
| `outpace_active_upstreams{network}` | gauge | Peers currently admitted as download upstreams. |
| `outpace_download_bytes_per_second{network}` | gauge | Download rate. |
| `outpace_upload_bytes_per_second{network}` | gauge | Upload rate. |
| `outpace_session_downloaded_bytes{network}` | gauge | Bytes downloaded by active sessions. |
| `outpace_session_uploaded_bytes{network}` | gauge | Bytes uploaded by active sessions. |
| `outpace_session_upstream_reconnects{network}` | gauge | Upstream reconnects in active sessions. |
| `outpace_session_stale_teardowns{network}` | gauge | Stale upstream teardowns in active sessions. |
| `outpace_session_skipped_evicted_gaps{network}` | gauge | Evicted gaps skipped in active sessions. |
| `outpace_session_signature_rejects{network}` | gauge | Chunks rejected for bad signatures in active sessions. |
| `outpace_http_requests_total{route,method,status}` | counter | HTTP requests that matched a route. Methods outside the standard set are reported as `other`. |
| `outpace_http_response_header_seconds_total{route,method,status}` | counter | Total time until response headers were sent. |

The `outpace_session_*` values only cover sessions that are still running, so they go down when a
stream stops. Treat them as gauges, not as process-lifetime counters. For streamed responses
(MPEG-TS, HLS segments) the HTTP timing stops at the response headers, not at the end of the
transfer. Divide it by `outpace_http_requests_total` for the mean.

### Session occupancy

With `OUTPACE_MAX_SESSIONS` set, stream status and `get_status` report `occupied_sessions` and
`max_sessions` (`null` when unlimited). Occupancy includes streams that are still starting, and
ones still cleaning up. A slot can stay busy briefly after a stream stops. When the cap is
reached, the log shows `[manager] session capacity reached: occupied=… max=…`, and new
streams get `503` with `Retry-After: 1`.

### Is the daemon idle?

Before a planned restart, check that `/streams` is empty, `/origin-hls/status` shows
`active_sessions: 0` and no broadcast is being fed. Relay viewers don't appear in `/streams`.

## Logs

Outpace logs to standard error, one event per line, prefixed with the UTC time of day and a
`[tag]`. See [Troubleshooting](Troubleshooting#reading-the-logs) for what the tags mean. With
Compose the logs are rotated (3 × 10 MB).

## Related pages

- [Deployment](Deployment)
- [Troubleshooting](Troubleshooting)
- [Seeding and Peers](Seeding-and-Peers)
