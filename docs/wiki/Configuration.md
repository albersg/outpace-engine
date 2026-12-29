# Configuration

Outpace is configured through `OUTPACE_*` environment variables and, from v1.6.0, through the
same settings as dotted [properties](Properties) in a TOML config file or `--set` on the command
line. This page lists every setting the daemon reads by topic: each **Setting** cell names the
variable and, under it, the property. The [Environment Variables](Environment-Variables) page
lists the same settings A to Z, and the [Property Reference](Property-Reference) lists every
property with its type, default and whether a change over HTTP applies at once, with a reload or
at the next start.

## How settings are applied

- **Precedence:** a change made over the HTTP API (`PATCH /properties`, see
  [Properties](Properties#changing-properties-over-http)) wins until the next start; then
  `--set` wins over your environment, the environment over the
  [config file](Properties#the-config-file), the config file over the container image's
  defaults file, and that over the built-in defaults. Each setting is decided on its own; see
  [Properties](Properties#where-a-value-comes-from). `outpace config show` prints where each
  value comes from.
- **Read at startup.** The config file, the environment and `--set` are read once; restart the
  daemon after changing them. (from v1.6.0) For the config file a
  [reload](Properties#reloading) can be enough: `POST /engine/reload` with `reread_file`, or
  `SIGHUP`, reads it again. With Docker Compose, recreate the container
  (`docker compose up -d --wait`); a plain `docker compose restart` keeps the old environment.
  (from v1.6.0) `PATCH /properties` changes some settings while the daemon runs (the `Host` check,
  media CORS, the compat, search, cast and metrics routes, managed HLS origins,
  `OUTPACE_MAX_SESSIONS`, the buffering, recovery, HLS, timeshift and audio settings of streams
  started afterwards, the inbound peer limits, the seed store bounds and reaper, the shared
  timeshift budget, the VOD disk reserve, the discovery and broadcast policy such as catalog
  hosts, resolvers and the non-global opt-ins, and `OUTPACE_SEED_DEBUG`).
  Changes to the listeners (the HTTP, RTMP, SRT, peer and relay addresses and their settings, and
  port mapping) and (from v1.6.0) the declared pull and support sources wait for
  [`POST /engine/reload`](Properties#reloading), and every other change for
  the next start. [Properties](Properties#what-takes-effect-at-once) lists them. The
  [Property Reference](Property-Reference) marks each property `now`, `reload` or `restart`.
  `POST /properties/save` writes those changes to the config file, so they apply after a
  restart too, unless an environment variable or `--set` still sets them: those win over the
  file at the next start, and the save response lists them under `shadowed`. See
  [Properties](Properties#changing-properties-over-http).
- **Strict validation.** A malformed value or an impossible combination stops the daemon before
  it opens any listener, with a message naming the setting. A typo never silently turns a
  feature off. The config file follows the same rules, and an unknown key in it is an error
  too. `outpace config check` runs this validation without starting anything.
- **Booleans** accept exactly `1`, `true`, `0` or `false`. Anything else, including an empty
  value, is an error.
- **"Exact `1`" switches.** Three security-sensitive switches
  (`OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE`, `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT`,
  `OUTPACE_TRACKER_ALLOW_NON_GLOBAL`) turn on only for the string `1`. Every other value,
  including `true`, leaves them off. "Exact `1`" in the tables below is this environment
  spelling; the same properties in the config file, `--set` and `PATCH /properties` take a
  boolean (`true` or `false`).
- **Units** are in the setting name: `_MS` is milliseconds, `_SECS`/`_SECONDS` is seconds and
  `_BYTES` is bytes. Byte values are plain integers: write `134217728`, not `128MiB`.
- **Addresses** are numeric socket addresses: `127.0.0.1:6878`, `0.0.0.0:8621`,
  `[::1]:6878`. Hostnames aren't accepted. The exceptions are the host in `OUTPACE_PROXY`,
  the entries in `OUTPACE_CATALOG_HOSTS` and the URLs in `OUTPACE_RESOLVERS`.

### Exposed defaults

These settings decide what the daemon exposes to the network. Change them deliberately.

| Setting | Default | Exposure |
| --- | --- | --- |
| `OUTPACE_BIND`<br>`http.bind` | `127.0.0.1:6878` (container image: `0.0.0.0:6878`) | HTTP API and playback. No authentication. |
| `OUTPACE_RTMP_BIND`<br>`broadcast.ingest.rtmp.bind` | `127.0.0.1:1935` (container image: `0.0.0.0:1935`) | RTMP broadcast ingest. Always listening. |
| `OUTPACE_SRT_BIND`<br>`broadcast.ingest.srt.bind` | unset (off) | Encrypted SRT ingest on UDP, in SRT-enabled builds only. |
| `OUTPACE_RESOLVER_BIND`<br>`relay.bind` | unset (off) | (from v1.5.0) The [resolver relay](Resolvers#running-a-relay): the open resolver API `/v1` on its own listener. Bearer tokens are required on any address other than loopback; without them the daemon refuses to start. Plain HTTP: add TLS with a reverse proxy. |
| `OUTPACE_PEER_LISTEN`<br>`peer.listen` | `0.0.0.0:8621` | Inbound peer port on **all interfaces**. Used when inbound serving is on. |
| `OUTPACE_ENABLE_INBOUND`<br>`peer.inbound.enabled` | `true` | Accept inbound peers and announce yourself to trackers and the DHT. |
| `OUTPACE_ENABLE_SEEDING`<br>`peer.seeding.enabled` | `true` | Upload to peers you connect to. |
| `OUTPACE_ENABLE_PORT_MAPPING`<br>`peer.port_mapping.enabled` | `false` | Ask your router (UPnP/NAT-PMP) to open the peer port. |
| `OUTPACE_ENABLE_CAST`<br>`cast.enabled` | `false` | Add `/cast/*` routes on `OUTPACE_BIND` that discover LAN renderers on request and start or stop playback on them. |
| `OUTPACE_ALLOWED_HOSTS`<br>`http.allowed_hosts` | unset | Extra `Host` names the HTTP API answers. Other public DNS names get `403`. See [Allowed host names](#allowed-host-names). |
| `OUTPACE_MEDIA_CORS_ORIGINS`<br>`http.media_cors_origins` | unset (off) | Lets pages from the listed origins read media (HLS, TS, VOD) cross-origin. Never JSON or control routes. See [Media CORS for direct video](#media-cors-for-direct-video). |
| `OUTPACE_DATA_DIR`<br>`engine.data_dir` | platform data dir + `outpace` | Node identity, broadcast signing keys and the key-name seed. |
| `OUTPACE_CACHE_DIR`<br>`store.cache.dir` | `<data dir>/cache` | Disk cache and recent peer hints. When disk caching is on, **wiped at startup** except for the hints. |

### Security notes

> **Warning:** the HTTP API has no authentication, and (from v1.6.0) anyone who can reach it can
> change settings with `PATCH /properties`. In this version that can turn off the `Host`
> check, change media CORS, the session cap, the direct TS startup timeout, which compat,
> search, cast and metrics routes are served, whether the origin-HLS relay accepts new
> requests, how new streams are buffered, packaged and converted, the inbound peer limits, and
> the memory and disk bounds of the seed store, timeshift history and VOD downloads (the full
> list is under [What takes effect at once](Properties#what-takes-effect-at-once)), probe
> whether local files exist, and run any local binary at once: turning audio conversion on with
> `stream.audio.ffmpeg_path` runs that program to check it. Changes to any other property are
> stored but not applied, until the caller saves them with `POST /properties/save`: the next
> start then applies them, which can mean changing where the engine writes. Keep `OUTPACE_BIND`
> on loopback, or put the API behind a reverse proxy with authentication, unless every host
> that can reach it is trusted. Web pages on other origins can't send these changes while the
> `Host` check is on. A DNS-rebinding page counts as the API's own origin, so the `Host` check
> is what stops it: with `http.allowed_hosts` set to `*`, `PATCH /properties` refuses every
> browser request (one with an `Origin` header) instead. The default `Host` check still answers
> single-label and local-suffix names such as `outpace.lan`, which a hostile local resolver can
> rebind to the engine like a public name, so on a network whose DNS you don't trust set
> `OUTPACE_HOST_CHECK=strict` (see [Strict mode](#strict-mode)). See
> [Properties](Properties#changing-properties-over-http) for the full list.

The image binds HTTP and RTMP to `0.0.0.0` *inside the container* so that published ports work.
It sets these in its image defaults file, so the environment or a config file on the data
volume can change them.
What reaches your network is decided by the `-p`/`ports:` mapping. See
[Deployment](Deployment#exposing-the-api-safely).

### Availability

The **Avail.** column shows where each setting is available:

- **all**: every release, v1.0.0 and later. Earlier 0.x tags were development builds and
  aren't supported; see [Releases and Versions](Releases-and-Versions).
- **1.1.0**, **1.2.0**, **1.3.0**, **1.4.0**, **1.5.0**, **1.6.0**: that release and later, also in
  `edge` and builds from `main`. Earlier releases ignore these variables.
- **srt build**: v1.0.0 and later, only in binaries built with the `srt` feature.
- **edge**: current `main` and the `edge` image, not yet in a numbered release.

## Network and listeners

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_BIND`<br>`http.bind` | `127.0.0.1:6878` | socket address | all | HTTP API, playback, HLS and ingest. Set `0.0.0.0:6878` to reach it from other machines, and protect it with a firewall or proxy first. Anyone who can reach it can see the IP address of every viewer in `/streams` (see [Playing Streams](Playing-Streams#who-is-watching)). [Casting](Casting) needs a LAN-reachable address here: on loopback, `play` fails with `409 loopback_bind`. |
| `OUTPACE_RTMP_BIND`<br>`broadcast.ingest.rtmp.bind` | `127.0.0.1:1935` | socket address | all | RTMP ingest for [broadcasting](Broadcasting). Use port `0` for a random local port if you never use RTMP. |
| `OUTPACE_RESOLVER_BIND`<br>`relay.bind` | unset (off) | socket address | 1.5.0 | The [resolver relay](#resolver-relay) listener. Off unless set. |
| `OUTPACE_PEER_LISTEN`<br>`peer.listen` | `0.0.0.0:8621` | socket address | all | TCP peer listener. Its port is also the port Outpace announces, so the external port of a manual port forward must match. With automatic mapping, Outpace announces the port the router assigned. See [NAT and Port Mapping](NAT-and-Port-Mapping). |
| `OUTPACE_ALLOWED_HOSTS`<br>`http.allowed_hosts` | unset | comma-separated host names, `*.suffix`, or `*` | 1.5.0 | Extra `Host` names the HTTP API answers, such as a reverse proxy's public name. See [Allowed host names](#allowed-host-names). |
| `OUTPACE_HOST_CHECK`<br>`http.host_check` | `default` | `default` or `strict` | 1.5.0 | `strict` stops answering single-label and local-suffix names that aren't in `OUTPACE_ALLOWED_HOSTS`. See [Allowed host names](#allowed-host-names). |
| `OUTPACE_MEDIA_CORS_ORIGINS`<br>`http.media_cors_origins` | unset (off) | comma-separated exact origins, `scheme://host[:port]` | 1.6.0 | Browser origins allowed to read the media routes cross-origin. See [Media CORS for direct video](#media-cors-for-direct-video). |

SRT listener settings are under [Broadcasting and ingest](#broadcasting-and-ingest).

### Allowed host names

The HTTP API checks each request's `Host` header to block
[DNS rebinding](https://en.wikipedia.org/wiki/DNS_rebinding). In that attack, a web page you
open points its own public name at `127.0.0.1` or at your server's LAN address. Your browser
then sends requests to Outpace with that page's name in `Host`, and it can read the answers. The
attacker needs a name in public DNS for this, so Outpace answers every `Host` that isn't one:

- IP addresses, IPv4 or IPv6, with or without a port;
- `localhost` and names ending in `.localhost`;
- single-label names such as a Docker service name (`outpace`) or a machine's LAN name;
- names ending in `.local`, `.lan`, `.internal`, `.home.arpa` or `.localdomain`;
- the names in `OUTPACE_ALLOWED_HOSTS`, plus the `--public-host` of
  [`outpace broadcast`](Command-Line#outpace-broadcast) (without its port).

Any other name gets `403 Forbidden` with a short plain-text body, on every route. The log shows
`[http] refused request with Host ...` for the first refusal, then the 2nd, 4th, 8th and so on.
A request without a `Host` header is allowed: browsers always send one.

If players or a reverse proxy reach Outpace by a public name, list it:

```dotenv
OUTPACE_ALLOWED_HOSTS=outpace.example.com,*.tail.example
```

- An entry is an exact host name. Case, a trailing dot and the request's port don't matter.
- `*.example.com` or `.example.com` matches any subdomain of `example.com`, but not
  `example.com` itself.
- Entries can't have a port or scheme, and there can be at most 64 of them. An invalid entry
  stops startup.
- `*` turns the check off. Only use it when something in front of Outpace already rejects
  unexpected `Host` values.

A reverse proxy that rewrites `Host` to the upstream address, such as nginx's default
`proxy_pass http://127.0.0.1:6878`, needs no entry. The proxy's public name does need one when
the proxy forwards it, as Caddy and Traefik do by default and nginx does with
`proxy_set_header Host $host`. See [Deployment](Deployment#behind-a-reverse-proxy).

#### Strict mode

Single-label names and the `.local`, `.lan`, `.internal`, `.home.arpa` and `.localdomain`
suffixes are safe only while your local DNS resolver is honest. A hostile network, such as
public Wi-Fi or a compromised router, can push a DHCP search domain that turns `outpace` into
a name it controls, or run the resolver itself and answer for those suffixes. It can then
rebind those names like any public one. `localhost` and `*.localhost` are not affected, because
browsers resolve them to loopback without asking DNS, and IP addresses can't be rebound.

On a laptop that joins untrusted networks, turn the implicit names off:

```dotenv
OUTPACE_HOST_CHECK=strict
```

Then only IP addresses, `localhost`, `*.localhost` and the `OUTPACE_ALLOWED_HOSTS` entries are
answered. List any LAN or Docker names you still use, for example
`OUTPACE_ALLOWED_HOSTS=outpace,nas.local`. The default value is `default`; any other value
stops startup.

### Media CORS for direct video

By default the HTTP API sends no CORS headers, so a web page from another origin can't read
Outpace's responses. A [dashboard](Dashboard#direct-video) that plays video straight from the
engine in the browser (hls.js) needs to read the HLS playlists and segments, so you can allow
its origin for the media routes only:

```dotenv
OUTPACE_MEDIA_CORS_ORIGINS=https://dash.example.com,http://192.168.1.10:8080
```

- Each entry is an exact origin: `http://` or `https://`, a host and an optional port, exactly
  as the browser shows it in the address bar, without a path or trailing `/`. Case and a
  default port (`:80` for http, `:443` for https) don't matter. There can be at most 16 entries.
  A host with non-ASCII letters must be written in its ASCII `xn--` form (the form the browser
  sends), not the Unicode name the address bar may show. A final DNS root dot
  (`https://dash.example.com.`) is kept and is a different origin from the name without it.
  IPv6 hosts go in brackets (`http://[2001:db8::1]:8080`). IPv4-mapped addresses such as
  `[::ffff:192.0.2.10]` are refused: a dashboard opened through one still has an IPv6 origin,
  so open the dashboard through the plain IPv4 address and list that origin
  (`http://192.0.2.10:8080`).
- Wildcards aren't accepted: `*`, `null`, `*.example.com` and entries with a path stop startup,
  like any other invalid entry. A wildcard would let every web page you open read media from an
  engine on your LAN or `localhost`, which the [allowed host names](#allowed-host-names) check
  doesn't stop because those pages use the engine's IP address.
- Only `GET` and `HEAD` of the media routes get CORS headers: `/streams/<network>/<id>`,
  `.ts` and `.m3u8`, `/streams/<network>/<id>/seg/...`, the `/vod/...` stream, manifest and
  segments, and the [managed HLS](Managed-HLS-Origins) `/origin-hls/<token>/...` playlists and
  segments. Error responses and redirects on those routes get them too, so the player can see
  the status. The exception is a `403` from the [allowed host names](#allowed-host-names) check,
  which runs first and carries no CORS headers, so the browser only sees a failed request; list
  the engine's public name in `OUTPACE_ALLOWED_HOSTS`. A preflight (`OPTIONS`) from a listed origin asking for `GET` or `HEAD` is
  answered with `204`, allowing only the `Range` request header.
- JSON routes (`/streams`, `/engine`, `.../status`, `.../peers`, ...), every route that changes
  state, `/origin-hls/<token>/cmd` and the [compatibility routes](Playing-Streams#acestream-compatible-api)
  (`/ace/*`, `/server/api`) never get CORS headers, even for a listed origin.
- For a listed origin the response carries `Access-Control-Allow-Origin` with that origin,
  `Vary: Origin` and `Access-Control-Expose-Headers: Content-Length, Content-Range,
  Accept-Ranges`. Credentials are never allowed. Requests from other origins, and requests
  without an `Origin` header (VLC, Kodi, curl), get the same response as with the setting
  unset, except that media `GET` and `HEAD` responses also carry `Vary: Origin` while the
  setting is on. That tells a caching reverse proxy to keep the copies with and without CORS
  headers apart, so it never serves the dashboard a copy without them.

This changes nothing else. A dashboard that reaches the engine by a public name still needs
that name in `OUTPACE_ALLOWED_HOSTS`, and the engine's HTTP listener (`OUTPACE_BIND`, or the
reverse proxy in front of it) must be reachable from the viewer's browser, not just from the
dashboard's server. A dashboard served over `https://` can't load
video from an `http://` engine (browsers block mixed content), so put the engine behind an
HTTPS reverse proxy in that case. Streams whose source is an external HLS origin redirect the
player to that origin unless [managed HLS](Managed-HLS-Origins) is on, and Outpace can't add
CORS headers to another server's responses.

## Playback and startup buffering

These control how long Outpace waits before sending the first media, and how it recovers when
peers stall. The defaults favour smooth playback over a fast start.

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_PREBUFFER_MS`<br>`stream.prebuffer.duration_ms` | `30000` | ms, `0` disables | all | Target amount of media to queue on the server before a live stream is released to viewers (direct TS and HLS alike). Measured on the media clock when possible, otherwise from the advertised bitrate. Lower it (for example `5000`) for faster starts; `0` sends media immediately. When the peers hold less live history than the target, playback starts as soon as everything up to the live edge has arrived, with that shorter lead. |
| `OUTPACE_PREBUFFER_BYTES`<br>`stream.prebuffer.max_bytes` | `134217728` (128 MiB) | bytes, at least `188` | all | Hard cap on the startup queue. Reaching it releases playback early. |
| `OUTPACE_PREBUFFER_TIMEOUT_MS`<br>`stream.prebuffer.timeout_ms` | `15000` | ms, at least `1` when prebuffering is on | all | Longest wait, counted from the **first media byte**, before releasing whatever is queued. A short live window degrades to a shorter buffer, not a failure. It is absolute: source gaps don't restart it. |
| `OUTPACE_PREFETCH_PIECES`<br>`stream.prefetch_pieces` | unset (automatic) | pieces | all | How far behind the live edge to start. When unset it is derived from the prebuffer target and the advertised bitrate, or 32 pieces if the bitrate is unknown. Leave unset unless you are debugging. |
| `OUTPACE_SKIP_REPEATS`<br>`stream.skip_repeats` | `true` | boolean | 1.6.0 | Leave out live video that the broadcaster sends a second time, which some do after their own source stalls. Only exact copies of video from the last 60 seconds are left out, also when they come with new timestamps. The copy no longer refills the player's buffer, so if the new video is late, the player pauses instead of showing the same scene again. `0` passes repeats on. See [The same scene plays twice](Troubleshooting#the-same-scene-plays-twice). |
| `OUTPACE_SESSION_BUFFER`<br>`stream.session_buffer` | `256` | messages, at least `1` and (from v1.6.0) at most `1048576` | all | Per-viewer fan-out queue depth. Lower it (for example `64`) on small devices. A viewer that falls this far behind skips ahead and sees a discontinuity. |

### Live recovery (advanced)

Leave these at their defaults unless you are diagnosing stalls with a maintainer. The defaults
have been tuned against real swarms.

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_REQUEST_TIMEOUT_MS`<br>`stream.recovery.request_timeout_ms` | `1500` | ms, at least 1, below the stale timeout | all | How long an outstanding piece can go without a chunk before it is retried. Silence is counted per piece: a new chunk of a piece keeps the peer that holds it from being asked again for that piece and for the pieces above it that it holds, for one request timeout after the chunk, so chunks must keep arriving within this timeout. A chunk does not protect the pieces below that chunk. Empty or incorrectly sized blocks do not count as progress. During a solo refetch, duplicate offsets do not extend the owner's silence timer. The final chunk can be shorter when it ends exactly at the piece boundary. A retry can still go to another eligible peer. Earlier pending retries take queue slots first, and a timed-out piece is retried with a peer that has not already gone silent on it when one has room; only when none has does the retry fall back to any peer that covers it, a silent one included. The next needed piece can get a backup request at half this timeout, or sooner when a backup peer has delivered quickly; (from v1.6.0) a second backup to another peer can follow one hedge delay later, before the timeout. These backups can go to any peer that does not hold the piece, including one recorded as silent for it. |
| `OUTPACE_STALE_UPSTREAM_TIMEOUT_MS`<br>`stream.recovery.stale_upstream_timeout_ms` | `12000` | ms, at least 1 | all | After first output, rebuild the peer pool after this long without progress. Output and new chunks from peers working on their assigned pieces count as progress. Before first output, a new chunk does not extend the first-output deadline. Don't lower it much: discovery needs this margin. |
| `OUTPACE_REQUEST_CHECK_INTERVAL_MS`<br>`stream.recovery.request_check_interval_ms` | `1000` | ms, at least 1, no more than the request timeout | all | How often to wake an idle pool to check outstanding requests. The pool also wakes for the next piece’s backup deadline. |
| `OUTPACE_MAX_ACTIVE_UPSTREAMS`<br>`stream.recovery.max_active_upstreams` | `4` | 1–256 | all | Peers one stream downloads from at the same time. From v1.5.0, a full pool can probe a candidate while keeping its current peers. A candidate that has unchoked Outpace can replace a lagging upstream if its fresher window covers the next piece. (from v1.6.0) An upstream that has neither unchoked Outpace nor delivered anything within 6 seconds can be replaced by a candidate whose window covers the next piece and reaches the admission floor, even if it is not fresher; when such a peer drops while another candidate is ready to dial, it is held back for up to 45 seconds (30 seconds after a swap), or less if nothing else is left to dial. If the next piece stays outstanding for two request timeouts without output, a fresher candidate can take over after delivering that piece. If all active windows have run out, a candidate can also resume just ahead of the cursor after delivering a complete piece. See [stalls and gaps](Troubleshooting#stalls-and-gaps-during-playback). |
| `OUTPACE_MAX_PARALLEL_CONNECT`<br>`stream.recovery.max_parallel_connect` | `12` | 1–1024 | all | Transport slots used to find upstreams, including pending dials and connections awaiting admission. A full-pool probe uses one of these slots. |
| `OUTPACE_MAX_PIECE_ADVANCE`<br>`stream.recovery.max_piece_advance` | `256` | 1–16384 | all | Pieces scheduled in one forward step. Also limits how far an exhausted pool can skip after receiving a complete piece during a probe. |
| `OUTPACE_MAX_REASM_PIECES_AHEAD`<br>`stream.recovery.max_reasm_pieces_ahead` | `512` | at least `OUTPACE_MAX_PIECE_ADVANCE`, at most 65536 | all | Pieces accepted ahead of the playback cursor. |

After a public stream has delivered media, a sole stale upstream can trigger a fresh discovery
pass during the rebuild once any earlier pass has finished and the upstream is the only known
candidate on retry cooldown. Another such pass requires new media output.

A public pool below `OUTPACE_MAX_ACTIVE_UPSTREAMS`, with no untouched candidate left to dial,
starts one background discovery pass to fill a spare slot. That pass uses the short background
target and DHT budget. Another pass waits until the stream has delivered more media. Private
peer mode does not search. A peer that drops partway through a pool that is already running
does not start this pass.

## HLS

See [HLS Output](HLS-Output) for how these interact.

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_HLS_SEGMENT_DURATION_MS`<br>`stream.hls.segment_duration_ms` | `5000` | ms, at least 1 | all | Target segment length. Segments normally cut at the next video keyframe, or at an AAC PES start for AAC-only streams. The packet ceiling can trigger an earlier access-point cut. |
| `OUTPACE_HLS_WINDOW_SEGMENTS`<br>`stream.hls.window_segments` | `8` | at least 1 | all | Segments kept in the live playlist. |
| `OUTPACE_HLS_STARTUP_SEGMENTS`<br>`stream.hls.startup_segments` | `6` | 0 to the window size (`0` acts as `1`) | all | Completed segments needed before the first playlist is returned. Lower it for faster HLS starts. |
| `OUTPACE_HLS_STARTUP_TIMEOUT_MS`<br>`stream.hls.startup_timeout_ms` | `45000` | ms, at least the segment duration | all | How long a playlist request waits for startup before returning `503`. Also the startup deadline for audio normalisation. |
| `OUTPACE_HLS_SEGMENT_PACKETS`<br>`stream.hls.segment_packets` | `65536` (about 12.3 MB) | at least 3 | all | Memory safety ceiling per segment, in 188-byte packets. See [HLS Output](HLS-Output#how-segments-are-made) for how the ceiling affects cuts. |

## Audio normalisation

Off by default. Turning either switch on requires FFmpeg; see
[HLS Output](HLS-Output#audio-normalisation).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_HLS_AUDIO_NORMALIZE`<br>`stream.audio.hls_normalize` | `false` | boolean | all | Convert AC-3 or MPEG audio to ADTS AAC for live HLS only. E-AC-3 and LATM-AAC are converted from v1.6.0. |
| `OUTPACE_LIVE_AUDIO_NORMALIZE`<br>`stream.audio.live_normalize` | `false` | boolean | all | Convert once per source, before TS, HLS and support fan-out. Takes over from the HLS-only switch when both are on. |
| `OUTPACE_FFMPEG_PATH`<br>`stream.audio.ffmpeg_path` | `ffmpeg` | path or name on `PATH` | all | The FFmpeg executable. Resolved and tested at startup, and (from v1.6.0) again by a `PATCH /properties` that turns a switch above on or changes the path while one is on. Only used when a switch above is on. |

## Timeshift

Off by default. See [Timeshift](Timeshift).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_HISTORY_SECONDS`<br>`stream.hls.history.max_seconds` | `0` (off) | 0–3600 seconds | all | How far back viewers can rewind. Any nonzero value turns timeshift on. |
| `OUTPACE_HISTORY_BYTES`<br>`stream.hls.history.max_bytes` | `134217728` (128 MiB) | bytes, 188 up to the platform pool limit | all | Memory budget per source. At 8 Mbit/s, 128 MiB is about two minutes. |
| `OUTPACE_HISTORY_TOTAL_BYTES`<br>`stream.hls.history.total_bytes` | `268435456` (256 MiB) | bytes, at least `OUTPACE_HISTORY_BYTES` | all | Memory budget shared by all sources and managed-origin viewers. |

## Managed HLS origins

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_MANAGED_HLS`<br>`stream.origin_hls.managed` | `false` | boolean | all | Serve descriptors that point at an HTTP(S) HLS origin through a local relay instead of redirecting the player to the origin. The daemon then fetches public origin URLs itself. See [Managed HLS Origins](Managed-HLS-Origins). |
| `OUTPACE_HLS_AS_TS`<br>`stream.origin_hls.as_ts` | `false` | boolean | 1.5.0 | Serve such origins from `/ace/getstream` as one MPEG-TS body, for clients that only accept TS. Only `getstream` changes; it takes precedence over the relay there. The daemon then fetches public origin URLs itself. See [HLS-as-TS output](Managed-HLS-Origins#hls-as-ts-output). |

## Casting

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_ENABLE_CAST`<br>`cast.enabled` | `false` | boolean | 1.2.0 | `1` or `true` adds the `/cast/*` routes for DLNA/UPnP media renderers. Discovery runs only when `GET /cast/targets` is called, and its result is cached for 60 seconds. `OUTPACE_BIND` must be reachable from the renderer. See [Casting](Casting). |

## Broadcasting and ingest

See [Broadcasting](Broadcasting).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_BROADCAST_OPTIONS`<br>`broadcast.options` | `{}` | JSON object, at most 64 names and 262144 bytes | all | Per-broadcast title, bitrate, piece size, quality and categories, applied when a broadcast identity is created. From v1.5.0, also `register`, which opts one broadcast into catalog registration when it is created or resumed (ignored in private peer mode). |
| `OUTPACE_BROADCAST_SOURCES`<br>`broadcast.sources` | `{}` | JSON object, at most 64 names and 256 KiB | all | HTTP(S) MPEG-TS sources to pull from and broadcast at startup. (from v1.6.0) A change applies with a [reload](Broadcasting#changing-declared-sources). URLs can contain tokens, so treat this as a secret. An explicitly empty value is an error. |
| `OUTPACE_BROADCAST_CATALOG_REGISTER`<br>`broadcast.catalog_register` | `false` | boolean | 1.3.0 | Register each public broadcast with the AceStream catalog, as the original engine does, so its catalog `acestream://` id plays on stock clients. Sends the transport descriptor to the catalog operator. Ignored in private peer mode. When off, broadcasts can still opt in one at a time (from v1.5.0): `outpace broadcast <name> --register`, `POST /broadcast/<name>/register` or a profile's `register` key. Turning the flag off doesn't clear such a saved choice. See [Broadcasting](Broadcasting#registering-with-the-acestream-catalog). |
| `OUTPACE_BROADCAST_KEY_NAMES`<br>`broadcast.key_names` | `false` | boolean | 1.5.0 | Give every broadcast a self-certifying `key:` name, published in the BitTorrent DHT and kept across restarts. The ed25519 seed is created as `key-name.ed25519` in the data directory (owner-only) on first use; an unreadable or world-readable seed stops startup. (from v1.6.0) Turned on over `PATCH /properties`, it loads the seed then. A seed it cannot load is logged as `[keyname] key names stay off` instead, and tried again at the next change to `broadcast.key_names` or `broadcast.options`. Ignored in private peer mode. When off, broadcasts can still opt in one at a time: `outpace broadcast <name> --key-name` or a profile's `key_name`/`key_label`. See [Broadcasting](Broadcasting#key-names). |
| `OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE`<br>`broadcast.sources_allow_non_global` | off | exact `1` | all | Let broadcast pull sources use private, loopback, CGNAT and IPv6 ULA addresses. Link-local and cloud-metadata addresses stay blocked. |
| `OUTPACE_TRACKERS`<br>`discovery.trackers` | built-in public tracker | comma-separated URLs, at most 64 kept | all | Trackers written into **new** broadcast descriptors and used for their announcements. When set, it fully replaces the default. Outpace itself only announces to lowercase `udp://` entries. Existing broadcasts keep the trackers they were created with. From v1.5.0 the entries are also asked, after the built-in tracker, when this daemon or `outpace play` resolves a content id through `OUTPACE_BEP9_CONTENT_ID_FALLBACK`. |
| `OUTPACE_SRT_BIND`<br>`broadcast.ingest.srt.bind` | unset (off) | numeric socket address | srt build | Turns on the SRT listener (UDP), for example `127.0.0.1:9000`. Starting a non-SRT build with this set fails. |
| `OUTPACE_SRT_PASSPHRASE_FILE`<br>`broadcast.ingest.srt.passphrase_file` | unset | absolute file path | srt build | Required with `OUTPACE_SRT_BIND`. The file holds a 10–79 byte passphrase, is owned by the daemon user, and has no group or other permissions. |
| `OUTPACE_SRT_LATENCY_MS`<br>`broadcast.ingest.srt.latency_ms` | `120` | 20–2000 | srt build | SRT receiver latency. |
| `OUTPACE_SRT_MAX_CONNECTIONS`<br>`broadcast.ingest.srt.max_connections` | `4` | 1–16 | srt build | Simultaneous SRT connections, including ones still connecting or closing. |

## Seeding and inbound peers

See [Seeding and Peers](Seeding-and-Peers).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_ENABLE_SEEDING`<br>`peer.seeding.enabled` | `true` | boolean | all | Answer piece requests from peers you downloaded from. |
| `OUTPACE_ENABLE_INBOUND`<br>`peer.inbound.enabled` | `true` | boolean | all | Run the peer listener on `OUTPACE_PEER_LISTEN`, serve inbound peers and announce to trackers and the DHT. Set both this and seeding to `0` for download-only. Defaults to off, and can't be `1`, with `OUTPACE_PROXY_MODE=on`. |
| `OUTPACE_ADOPT_INBOUND`<br>`peer.inbound.adopt` | `false` | boolean | 1.5.0 | Offer an inbound TCP peer to the live stream it asks for, as a download source, once that stream is sending media and when the peer's live window is at or past what the stream still needs. One per stream. Peers behind it, or that the stream doesn't take, are served as usual. Needs `OUTPACE_ENABLE_INBOUND`. See [inbound peers as download sources](Seeding-and-Peers#inbound-peers-as-download-sources). |
| `OUTPACE_MAX_INBOUND`<br>`peer.inbound.max_connections` | `64` | integer (`0` acts as `1`) | all | Inbound connections kept open in total, including ones still handshaking. Extra connections close at once. |
| `OUTPACE_MAX_INBOUND_PER_STREAM`<br>`peer.inbound.max_per_stream` | `16` | integer, `0` = no per-stream cap | all | Inbound connections admitted per stream. |
| `OUTPACE_MAX_UNCHOKED`<br>`peer.inbound.max_unchoked` | `8` | integer | all | Peers per stream allowed to download from you at once, plus one rotating "optimistic" slot. `0` still allows the optimistic slot. |
| `OUTPACE_SEED_TTL_SECS`<br>`store.seed.ttl_secs` | `300` | seconds, `0` disables | all | Safety net that removes a stream's seeding data when nothing owns it any more. Normal teardown doesn't wait for this. |

## Storage and cache

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_DATA_DIR`<br>`engine.data_dir` | platform data dir + `outpace` | directory | all | Identity, broadcast state and [last-known-good descriptors](#last-known-good-descriptors). Container: `/var/lib/outpace`. Keep it persistent and private. |
| `OUTPACE_CACHE_TYPE`<br>`store.cache.type` | `memory` | `memory` or `disk` | all | Where retained pieces for seeding are kept. `disk` saves RAM on small machines. |
| `OUTPACE_CACHE_DIR`<br>`store.cache.dir` | `<data dir>/cache` | directory | all | Disk cache root for `disk`, and recent peer hints with either type. With `disk`, wiped at startup except for the hints. It may be inside the data directory, but it must not be the data directory, contain it, or sit inside `<data dir>/descriptors`. A cache you kept under `descriptors/` must move elsewhere before you upgrade. |
| `OUTPACE_SEED_STORE_BYTES`<br>`store.seed.max_bytes` | `134217728` (128 MiB) | bytes | all | Ceiling on retained pieces **per stream** (not a total). In memory mode it is capped per platform (about 512 MiB on 32-bit, 8 GiB on 64-bit). It must hold at least one full piece of every broadcast you run. |
| `OUTPACE_SEED_RETENTION_SECS`<br>`store.seed.retention_secs` | `45` | seconds, `0` = byte cap only | all | For live streams, keep only about this many seconds of recent pieces, so memory follows the bitrate instead of filling the byte cap. VOD always uses the byte cap. |
| `OUTPACE_VOD_DISK_RESERVE_BYTES`<br>`store.vod_disk_reserve_bytes` | `268435456` (256 MiB) | bytes, `0` = 5% margin only | 1.2.0 | Free space a VOD download must leave on the cache filesystem with `disk`. See [VOD free-space check](#vod-free-space-check). |

### How the disk cache wipe works

Disk-cache contents are throwaway live data and are never reused after a restart. Only the
[recent peer hints](Troubleshooting#slow-startup) are kept, except in private peer mode. To avoid
deleting the wrong directory, Outpace only wipes a cache directory that is empty or contains a
regular file named `.outpace-cache`. It writes that file itself the first time it uses an empty
directory. If you point `OUTPACE_CACHE_DIR` at a non-empty directory without that file, startup
fails instead of deleting anything.

### VOD free-space check

With `OUTPACE_CACHE_TYPE=disk`, a VOD start first checks the free space on the filesystem that
holds `OUTPACE_CACHE_DIR`. The download needs the file's size from its descriptor, capped at
`OUTPACE_SEED_STORE_BYTES` (the store never keeps more than that), minus whatever the cache
already holds for the same file. A store that is already at that cap still needs room for one
more chunk, because a new chunk is written before an old piece is evicted; only a file that is
fully cached needs nothing. It must fit with a margin to spare: the larger of
`OUTPACE_VOD_DISK_RESERVE_BYTES` and 5% of the bytes needed. Otherwise the start is refused with
`507` and the `no_space` code ([error codes](Playing-Streams#native-error-responses)).

For one file of a multi-file torrent ([Multi-file VOD](Playing-Streams#multi-file-vod)), the
check uses the pieces covering that file, minus those already cached, and runs the first time
each file is selected instead of once for the whole torrent.

The check is one filesystem query per VOD start. It uses `statvfs` on Linux, Android, macOS
and the BSDs, and `GetDiskFreeSpaceExW` on Windows. Where free space can't be read, the start
is allowed. The memory cache and live streams skip it. If the disk fills during a download
anyway, the download stops and the next request for that VOD gets `no_space`; the request
after that runs the check again.

If a stream's cache directory can't be created later (for example after a permission change),
playback continues but that stream keeps no pieces for seeding. The log shows
`[cache] ERROR: disk store creation failure`.

## NAT and port mapping

See [NAT and Port Mapping](NAT-and-Port-Mapping).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_ENABLE_PORT_MAPPING`<br>`peer.port_mapping.enabled` | `false` | boolean | all | Ask the gateway to forward the peer port. Only works when Outpace owns the LAN address (bare metal or host networking), and only when inbound serving is on. Failure is logged and isn't fatal. Not allowed with `OUTPACE_PROXY_MODE=on`. |
| `OUTPACE_PORT_MAP_BACKEND`<br>`peer.port_mapping.backend` | `auto` | `auto`, `upnp`, `natpmp`, `none` | all | `auto` tries UPnP-IGD, then NAT-PMP. |
| `OUTPACE_PORT_MAP_EXTERNAL_PORT`<br>`peer.port_mapping.external_port` | same as the peer port | 1–65535 | all | External port to request. Leave unset so the announced port matches. |

## Outbound proxy

See [Outbound Proxy](Outbound-Proxy).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_PROXY`<br>`proxy.url` | unset | `socks5://[user:password@]host:port` (`socks5h://` also accepted) | 1.2.0 | SOCKS5 proxy for outgoing peer connections, UDP tracker announces and catalog/search requests. Catalog and search host names are resolved by the proxy; UDP tracker host names are still resolved locally. Never logged with its credentials. |
| `OUTPACE_PROXY_MODE`<br>`proxy.mode` | `off` | `off`, `on`, `fallback` | 1.2.0 | `on` proxies from the start and turns inbound serving and port mapping off (setting either to `1` is an error). `fallback` stays direct until a live start finds no peers, or none connects within 10 seconds, then proxies engine-wide until restart. `on` and `fallback` require `OUTPACE_PROXY`. |

While the proxy is active the DHT is off, the advertised listen port is `0` and there is no
self-announce. UDP trackers use SOCKS5 `UDP ASSOCIATE` and are turned off if the proxy refuses it.

## Private peers and descriptors

See [Private Peer Mode](Private-Peer-Mode).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_PRIVATE_PEERS`<br>`private.peers` | unset (public mode) | comma-separated `IPv4:port`, at most 256 entries and 8 KiB | all | Any value switches on outbound-only private mode: only these peers, no trackers, no DHT, no inbound. An empty value is an error. |
| `OUTPACE_PRIVATE_DESCRIPTORS`<br>`private.descriptors` | unset | JSON object `{"alias":"/abs/path"}`, at most 64 entries and 64 KiB | all | Local descriptor files playable as `local:<alias>`. Setting it without `OUTPACE_PRIVATE_PEERS` fails startup. |

## Discovery, trackers and resolution

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_ACE_PEERS`<br>`discovery.bootstrap_peers` | unset | comma-separated `IPv4:port` | all | Extra bootstrap peers tried on every live stream. In public mode malformed entries are skipped silently; in private mode they must be in the allowlist. For a content-id lookup through `OUTPACE_BEP9_CONTENT_ID_FALLBACK` they are not extra: when set, only they are asked, instead of trackers and the DHT. |
| `OUTPACE_CATALOG_HOSTS`<br>`discovery.catalog_hosts` | the built-in hosts | comma-separated `host[:port]`, at most 8 entries | 1.5.0 | Catalog endpoints tried in order for content-id and infohash lookups. See [Catalog hosts](#catalog-hosts). |
| `OUTPACE_RESOLVERS`<br>`discovery.resolvers` | unset | comma-separated entries, at most 4: `https://` URL (plain `http://` only to loopback) then optional `token-file=PATH`, `token-env=NAME`, `trust=acestream\|none`, `attesters=KEY[+KEY]`; or `file:///path` then optional `signer=KEY`, `trust=`, `attesters=` | 1.5.0 | Open resolvers you run or trust, asked for content ids and infohashes after the catalog, the first one second later and each next one a second after that, so a blocked catalog no longer fails the start. `file://` entries read a [bundle](Resolvers#bundles) in place; without `signer=` they default to `trust=none`. The project runs none and sends nothing unless you set this. Fails startup in private mode. See [Resolvers](Resolvers). |
| `OUTPACE_RESOLVER_ATTESTERS`<br>`discovery.resolver_attesters` | unset | comma-separated 64-hex ed25519 public keys | 1.5.0 | Attestation keys trusted for content-id answers from any configured resolver or [bundle](Resolvers#bundles), whatever its `trust=` or `attesters=`. Keys a resolver lists in its `/v1/info` are never trusted on their own. Unset, a `trust=none` resolver is asked for infohashes only. Needs `OUTPACE_RESOLVERS` or an imported bundle. |
| `OUTPACE_BEP9_CONTENT_ID_FALLBACK`<br>`discovery.bep9_content_id_fallback` | `false` | boolean | all | If the catalog can't resolve a content id, ask peers for its metadata. Needed to play an Outpace broadcast's `acestream://` link from a **different** daemon. Peers come from the built-in tracker, the `udp://` entries of `OUTPACE_TRACKERS` and the DHT, or only from `OUTPACE_ACE_PEERS` when that is set (only from the allowed peers in private mode). Up to four are tried at once. See [Broadcasting](Broadcasting#watching-a-broadcast). |
| `OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES`<br>`discovery.descriptor_fallback_entries` | `64` | integer `0`–`512`, `0` = off | 1.4.0 | How many content ids keep their last good catalog descriptor, so they still play while the catalog is unreachable. See [Last-known-good descriptors](#last-known-good-descriptors). |
| `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT`<br>`discovery.transport_allow_non_global` | off | exact `1` | all | Allow transport-file URLs on private, loopback or CGNAT hosts. Link-local, multicast and documentation ranges stay blocked. For self-hosted LAN swarms. |
| `OUTPACE_TRACKER_ALLOW_NON_GLOBAL`<br>`discovery.tracker_allow_non_global` | off | exact `1` | all | Allow announcing to trackers on private or local addresses, including `100.64.x.x` ones such as Tailscale's, and use the private or local peer addresses that trackers return (dropped otherwise). For self-hosted or offline swarms. Not needed behind a "fake IP" proxy: a tracker *name* that resolves to `198.18.0.0/15` is always accepted, but not a tracker URL or a returned peer with an address in that range. |

### Resolver relay

From v1.5.0, `outpace serve` can also answer the open resolver API for your other devices,
from its own sources: the catalog, `OUTPACE_RESOLVERS` and, for key names, the DHT. It also
accepts key names broadcasters publish to it. It is off unless
`OUTPACE_RESOLVER_BIND` is set. See [Running a relay](Resolvers#running-a-relay).

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_RESOLVER_BIND`<br>`relay.bind` | unset (off) | socket address | 1.5.0 | Where the relay listens, separately from `OUTPACE_BIND`. Any address other than loopback (including `0.0.0.0`) fails startup unless tokens are set. Setting any other `OUTPACE_RESOLVER_*` relay setting without it is an error. Fails startup in private mode. |
| `OUTPACE_RESOLVER_TOKENS`<br>`relay.tokens` | unset | comma-separated bearer tokens, 16–512 RFC 6750 characters each | 1.5.0 | Tokens the relay accepts as `Authorization: Bearer …`. Once any token is set, every lookup needs one, on loopback too. Give each user their own. At most 1024 in total. Never logged. |
| `OUTPACE_RESOLVER_TOKENS_FILE`<br>`relay.tokens_file` | unset | path | 1.5.0 | More tokens, one per line; blank lines and lines starting with `#` are skipped. Combined with `OUTPACE_RESOLVER_TOKENS`. (from v1.6.0) A regular file of at most 1 MiB; a pipe is refused. |
| `OUTPACE_RESOLVER_RATE`<br>`relay.rate_per_minute` | `120` | integer `32`–`100000` | 1.5.0 | Names per minute each token may look up, with bursts up to the same number. Each name in a batch counts, and each [published key name](Resolvers#publishing-to-a-relay) counts as 4. Without tokens, all callers share one allowance. Over the limit: `429` with `Retry-After`. |
| `OUTPACE_RESOLVER_CACHE_ENTRIES`<br>`relay.cache_entries` | `1024` | integer `0`–`16384`, `0` = off | 1.5.0 | Answers the relay keeps, in memory and in `<OUTPACE_DATA_DIR>/resolver-relay` (owner-only; memory only on Windows), also capped at 16 MiB. Served while fresh, and served stale only after their source fails. [Published key names](Resolvers#publishing-to-a-relay) are kept here too, at most until their pointer expires (they can be evicted earlier when the cache is full); with `0` the relay accepts none (`PUT` answers `501`). |
| `OUTPACE_RESOLVER_ATTESTATION_KEY_FILE`<br>`relay.attestation_key_file` | unset | path to a file holding a 64-hex ed25519 secret seed | 1.5.0 | Sign a 24-hour attestation onto every content-id answer the relay serves, and list the public key in `/v1/info`. Clients that trust the key (`OUTPACE_RESOLVER_ATTESTERS`) then accept the relay's answers even through relays they don't trust. On Unix, startup fails if the file is readable by everyone or writable by anyone but its owner; group-readable is fine (Kubernetes: `defaultMode: 0400`). Other platforms don't check the file's permissions: restrict it to the daemon's account. (from v1.6.0) A regular file of at most 1 MiB; a pipe is refused. |

### Last-known-good descriptors

Playing a content id normally needs an answer from the AceStream catalog. From v1.4.0, after every
successful lookup of a live content id, Outpace saves the descriptor (the swarm's infohash,
trackers, geometry, source key and title) in `<data dir>/descriptors/`. If the catalog can't be reached
later, for example because your network blocks its hosts or it is down after a restart, the
stream starts from the saved descriptor. The swarm's peers are often still reachable when the
catalog isn't.

- The saved copy is used **only** when the catalog can't be reached: a timeout, a refused or
  failed connection, or every catalog host answering with an error status such as `503`. A
  reply that rejects the id, including "not found", never falls back. (from v1.5.0) While the
  catalog is remembered as down, with [resolvers](Resolvers) or [bundles](Resolvers#bundles) configured, a fresh
  answer from one of them within 2 seconds wins over the
  saved copy; after that the saved copy is used and the resolvers are cancelled. Their
  "not found" doesn't withhold it.
- (from v1.5.0) A catalog retry that gets a definitive answer (the id is unknown, protected or not a
  swarm) ends that start with the catalog's answer instead of the saved copy.
- A fresh catalog answer always wins and replaces the saved copy, because live infohashes
  change.
- (from v1.6.0) `PATCH /properties` can change `discovery.descriptor_fallback_entries` while the daemon
  runs. A lower bound drops the oldest saved copies at once; `0` turns the fallback off
  (nothing is used or saved, and the saved copies wait on disk); a later non-zero value turns it
  back on.
- The first start that falls back still waits for every catalog host to fail. Hosts that
  refuse connections fail at once; hosts that drop packets take about 6 seconds with the
  built-in list (see [Catalog hosts](#catalog-hosts)).
- (from v1.5.0) After that, Outpace remembers the outage for **every** content id, not only the one
  that failed. A start whose id has a saved copy uses it at once, without asking the catalog.
  An id with no saved copy still asks the catalog and waits for its answer, so the outage
  never fails a start that the catalog could have resolved.
- While the outage is remembered, the catalog is retried 30 seconds after the outage, then
  every minute while it stays down. A retry is made only when a start uses a saved copy, so
  an idle daemon sends nothing. The start that triggers the retry waits for it for up to 1
  second: if the catalog has recovered, that start gets the fresh descriptor, and otherwise
  it uses its saved copy while the retry finishes in the background. A fresh answer also
  replaces the saved copy for later starts.
- So after the catalog recovers, starts of other ids with a saved copy may keep using that
  copy, without asking the catalog, for up to about a minute (until the next retry). While
  the catalog stays down, the start that triggers each retry takes up to 1 second longer.
- Any catalog answer, including a rejection, ends the outage. An outage that no lookup has
  confirmed for 10 minutes is forgotten, and the next start asks the catalog first again.
- Descriptors older than 30 days are dropped. When the store is full, the oldest descriptor
  is dropped first.
- Only live swarm descriptors are kept. HLS origin links are signed for each playback and
  are never saved, and VOD files aren't included.
- A descriptor served from the saved copy isn't used to make its infohash playable on its
  own (`ih:`). Only fresh catalog answers do that.
- (from v1.5.0) Each entry also keeps the catalog's original descriptor file when it is at most
  16 KiB, so [`outpace descriptors export`](Resolvers#making-one) can share it. Lookups never
  use it. Older versions treat a file with these entries as malformed and start a new one,
  so downgrading loses the saved descriptors once.
- The default of `64` covers a typical channel list in a few hundred KiB of disk. Each entry
  is limited to 8 KiB plus the kept descriptor file (stored as hex, at most 32 KiB), so the
  file stays under about 20 MiB even at the `512` maximum. Set `0` to turn the fallback off. Private peer mode never uses it. With
  `OUTPACE_BEP9_CONTENT_ID_FALLBACK` on, a saved descriptor is tried before asking peers.
- The file is private to the daemon user (`0600` in a `0700` directory). Outpace ignores it
  if it is malformed, a symlink, or readable by others. A malformed file is replaced after
  the next successful lookup. If another Outpace process (such as `outpace play`) holds the
  store, descriptors are kept in memory and the store is opened again on a later save. On Windows the descriptors are kept in memory only, so the
  fallback works only until the daemon restarts.

The log shows `[resolve] catalog unreachable; using the last-known-good descriptor stored
<N>m ago` each time a saved descriptor is used. `[resolve] catalog unavailable on every host`
marks the start of a remembered outage, and `[resolve] catalog reachable again` its end.

### Catalog hosts

Outpace looks up content IDs and infohashes in the signed AceStream catalog. By default,
it tries four built-in catalog hosts in a fixed order. If your network can't reach them, set
`OUTPACE_CATALOG_HOSTS` (from v1.5.0) to your own list, tried in the order given:

```dotenv
OUTPACE_CATALOG_HOSTS=catalog.example.net:80,192.0.2.10,[2001:db8::10]:8081
```

- Each entry is an ASCII DNS name, an IPv4 address or an IPv6 address, with an optional port.
  The default port is `8081`, as used by the built-in hosts. To specify an IPv6 port, enclose
  the address in brackets. For example, `2001:db8::10` uses `8081` and `[2001:db8::10]:8082`
  uses `8082`.
- Spaces around entries are ignored. An empty value, an empty entry, a malformed name or
  address, a port outside `1` to `65535`, or more than 8 entries fails startup. The error
  names the entry number and the rule it broke, not the value.
- The list **replaces** the built-in hosts rather than adding to them. To try your own host
  first and keep the built-in hosts as backups, list yours first and then the built-in ones:

  ```dotenv
  OUTPACE_CATALOG_HOSTS=catalog.example.net:80,5.252.161.191,77.120.105.88,64.227.119.64,163.172.187.185
  ```

- Every endpoint must serve the AceStream catalog protocol. For live lookups, Outpace checks
  each reply's signature, nonce and checksum, then decodes its descriptor. A malformed
  descriptor or a swarm descriptor with a different infohash from the one requested lets
  the next host start at once. Recognized HLS replies and protection refusals end the lookup
  and go through the usual playback policy. VOD and `/server/api` metadata inspection use
  the first authenticated reply and decode its descriptor after host selection.
- (from v1.5.0) A lookup asks the hosts in order without waiting for each one to give up. It asks
  the first host, then the next one 0.75 seconds later if no answer has arrived, and so on,
  keeping the earlier requests open. A refused connection or rejected reply lets the next
  host start at once. A healthy host answers in well under a second, so a
  reachable first host is normally the only one asked. A blocked host delays the next one by
  at most 0.75 seconds: the fifth host in a list starts at most 3 seconds after the first.
- (from v1.6.0) `PATCH /properties` can change `discovery.catalog_hosts` while the daemon runs: the
  next lookup uses the new list, and a lookup already running keeps the hosts it started with.
- Each host gets at most 4 seconds and the whole lookup at most 16 seconds. When every
  built-in host drops packets, the lookup gives up after about 6 seconds. Up to 8 hosts
  are asked at once, one request each. The `[catalog] lookup failed on every host:` log line
  gives the reason for each host asked, including those still waiting at the deadline, and
  the number of hosts never asked.
- Through [`OUTPACE_PROXY`](#outbound-proxy), or any other path where a healthy host takes
  longer than 0.75 seconds to answer, a lookup may also ask the second or third host before
  the first one answers. The first valid answer is used, and there is still at most one
  request per listed host.
- The system resolver resolves names, or the proxy resolves them while
  [`OUTPACE_PROXY`](#outbound-proxy) is in use. Resolved addresses share the host's timeout,
  so a slow connection attempt may use the time available to subsequent addresses.
- The daemon and `outpace play` both read the list, and their startup log shows the number
  of configured hosts. Private peer mode skips the list because it never contacts the catalog.
- A custom list applies to the whole process. Restart Outpace to change or remove it, or
  (from v1.6.0) change `discovery.catalog_hosts` with `PATCH /properties`
  ([Properties](Properties#what-takes-effect-at-once)). When embedding Outpace, later runtime
  instances share that list, even if created with the default configuration.
- Stream search and broadcast catalog registration use other services and ignore it.
- If every host fails, a readable HTTP `200` reply that fails catalog validation, an
  authenticated malformed descriptor or a mismatched swarm counts as a rejection. For a live
  content ID, an authenticated malformed descriptor takes precedence, evicts the
  [saved descriptor](#last-known-good-descriptors), and ends resolution with a descriptor error.

## Limits and admission

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_MAX_SESSIONS`<br>`engine.max_sessions` | `0` (unlimited) | non-negative integer | all | Cap on distinct sources (live streams, VOD files, support sources) the daemon runs at once. All viewers of one stream share one slot. New sources at the cap get `503` with `Retry-After: 1`; existing ones stay joinable. It doesn't cap viewers, memory or sockets. |

## Support sources

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_SUPPORT_SOURCES`<br>`support.sources` | unset (off) | JSON object `{"name":"selector"}`, at most 8 entries and 64 KiB | all | Live streams to keep running and seeding with no viewer. Requires inbound serving and seeding. (from v1.6.0) A change applies with a [reload](Support-Sources-and-Operations#changing-the-declarations). See [Support Sources and Operations](Support-Sources-and-Operations). |

## AceStream compatibility API

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_ACE_COMPAT`<br>`compat.enabled` | `true` | boolean | all | Serves `/ace/*`, `/server/api` and `/webui/api/service`. Set `0` or `false` to turn them off; they then return `404`. Required for [Timeshift](Timeshift) seeking. The default was `false` up to 1.2.1. |
| `OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS`<br>`compat.ts_startup_timeout_ms` | `0` | integer `0`–`600000` | 1.6.0 | An opt-in first-media deadline for direct Ace live TS GET requests. It starts after Outpace subscribes to the source. See [Direct TS startup](Playing-Streams#direct-ts-startup). |
| `OUTPACE_EXPERIMENTAL_ACE_COMPAT`<br>`compat.enabled` | unset | boolean | all | Deprecated old name. Read only when `OUTPACE_ACE_COMPAT` is unset. Set the alias to `0` or `false` to disable compatibility in that case. The canonical variable takes precedence. |

### AceStream search services

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_COMPAT_ACESTREAM_SERVICES`<br>`compat.search.enabled` | `false` | boolean | all | Enables `/search` and external index requests. Independent of `OUTPACE_ACE_COMPAT`; rejected in private peer mode. |

No operator API key is required. Search uses external plain HTTP services, exposing queries
and the server IP to the service and network observers. See [Stream Search](Stream-Search)
for limits and client integration. Existing
signed-catalog content-ID resolution and its defaults remain unchanged.

## AceStream identity

See [Engine Camouflage](Engine-Camouflage). Off by default: Outpace keeps its own labels.
Turn it on only when every value a peer, tracker, search host or catalog can observe should
match one official Linux engine profile. A bad value stops startup and names the variable.
Overrides are ignored while the switch is off.

| Setting | Default | Accepted values | Avail. | Notes |
| --- | --- | --- | --- | --- |
| `OUTPACE_ACESTREAM_IDENTITY`<br>`identity.acestream.enabled` | `false` | boolean | 1.1.0 | `1` or `true` installs the profile for the process. |
| `OUTPACE_ACESTREAM_IDENTITY_VERSION`<br>`identity.acestream.version` | `3.2.11` | `X.Y.Z` | 1.1.0 | Search, catalog, handshake and the default User-Agent use this version. The numeric code is `X*1000000 + Y*10000 + Z*100`. |
| `OUTPACE_ACESTREAM_IDENTITY_PLATFORM`<br>`identity.acestream.platform` | `linux` | `linux` | 1.1.0 | Any other value is rejected. |
| `OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID`<br>`identity.acestream.device_id` | random, persisted | 40 hex digits | 1.1.0 | Stable id for search and the UPnP label. Stored in the data directory when unset. |
| `OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY`<br>`identity.acestream.hardware_key` | derived from this host | 40 hex digits | 1.1.0 | Linux default comes from the machine's memory size. Hosts without `/proc/meminfo` must set it. |
| `OUTPACE_ACESTREAM_IDENTITY_ASN`<br>`identity.acestream.asn` | looked up | integer, optional `AS` prefix | 1.1.0 | Set both this and the country to skip the lookup. Setting only one is an error. |
| `OUTPACE_ACESTREAM_IDENTITY_COUNTRY`<br>`identity.acestream.country` | looked up | two letters | 1.1.0 | ISO 3166 alpha-2. Paired with the ASN. |
| `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT`<br>`identity.acestream.user_agent` | engine UA for the version | printable ASCII, at most 256 characters | 1.1.0 | Sent on every outbound HTTP request while camouflage is on; see [Engine Camouflage](Engine-Camouflage#user-agent). |

## Diagnostics

| Setting | Default | Notes |
| --- | --- | --- |
| `OUTPACE_METRICS`<br>`diagnostics.metrics.enabled` | `false` | `1` or `true` serves Prometheus text metrics at `GET /metrics` on the HTTP bind. See [Support sources and operations](Support-Sources-and-Operations#prometheus-metrics). |
| `OUTPACE_SEED_DEBUG`<br>`diagnostics.seed_debug` | unset | Any value logs every inbound seeding message (`[seed-session]` lines). Very verbose. Turn it on only while debugging. |

Variables named `OUTPACE_TEST_*`, `OUTPACE_DHT_COMPARE_*` or `OUTPACE_RUN_*`, and
`OUTPACE_CAST_LIVE`, belong to the test suite and do nothing in normal operation.

## Docker Compose variables

The repository's `compose.yml` also reads these. They configure Compose, not the daemon:

| Variable | Default | Meaning |
| --- | --- | --- |
| `OUTPACE_IMAGE` | `ghcr.io/outpace-stream/outpace-engine:latest` | Image to run. Pin a release tag. |
| `OUTPACE_HTTP_HOST` | `127.0.0.1` | Host address the HTTP port is published on. |
| `OUTPACE_HTTP_PORT` | `6878` | Host port for HTTP. |
| `OUTPACE_RTMP_HOST` | `127.0.0.1` | Host address the RTMP port is published on. |
| `OUTPACE_RTMP_PORT` | `1935` | Host port for RTMP. |

Compose only passes a fixed list of daemon settings from `.env` into the container:
`OUTPACE_BROADCAST_SOURCES`, `OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE`,
`OUTPACE_ENABLE_INBOUND`, `OUTPACE_ENABLE_SEEDING`, `OUTPACE_ENABLE_PORT_MAPPING`,
`OUTPACE_CACHE_TYPE`, `OUTPACE_CACHE_DIR`, `OUTPACE_SEED_STORE_BYTES`, `OUTPACE_ACE_COMPAT`,
`OUTPACE_COMPAT_ACESTREAM_SERVICES`, `OUTPACE_ALLOWED_HOSTS`, `OUTPACE_HOST_CHECK` and
`OUTPACE_MEDIA_CORS_ORIGINS`.
The bind addresses and data directory are fixed in the file. **Any other setting you put in
`.env` is ignored.** Add those to a `compose.override.yml`, or to a config file on the data
volume; see [Deployment](Deployment#passing-other-settings).
