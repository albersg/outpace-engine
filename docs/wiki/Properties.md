# Properties

(edge) Every Outpace setting is a **property** with a dotted name, such as
`stream.hls.window_segments`, grouped by the part of the engine it belongs to. Each property is
also an `OUTPACE_*` environment variable, which keeps working exactly as before. You can set
properties in these places:

- a **config file** in TOML;
- **environment variables** (`OUTPACE_*`);
- **`--set path=value`** on the command line;
- for container images and the Windows service, an **image defaults file** that the
  distribution ships;
- while the daemon runs, the **HTTP API** (`PATCH /properties`,
  [below](#changing-properties-over-http)).

The daemon reads the first four at startup. You can read every property over the HTTP API
([below](#reading-properties-over-http)) and change any of them there: some changes take effect
at once, changes to the listeners wait for a [reload](#reloading), and the others are kept and
wait for the next start. A restart drops changes made over
HTTP unless you save them to the config file with `POST /properties/save`
([below](#saving-to-the-config-file)).

## Where a value comes from

From lowest to highest precedence:

| Layer | Shown as | Where it comes from |
| --- | --- | --- |
| Built-in default | `default` | The engine itself. |
| Image defaults | `image` | The file named by `OUTPACE_DEFAULTS_FILE`. The container image ships one (see [Installation](Installation#container-image)), and the Windows service uses it for its data directory. |
| Config file | `file` | The engine config file, below. |
| Environment | `env:OUTPACE_X` | The `OUTPACE_*` variable for the property. |
| Command line | `cli` | `--set path=value`. |
| HTTP API | `api` | `PATCH /properties` since the daemon started. A restart drops it unless it was [saved](#saving-to-the-config-file). |

The highest layer that sets a property wins, and each property is decided on its own. So an
environment variable overrides the config file for that property only, and the file still
applies to every other property it sets.

Validation runs on the merged result, exactly as it always has for environment variables. A
value in the config file is checked by the same rules as its variable, and an invalid
combination stops startup before any listener opens. When the property at fault came from the
config file, the error says so, with the file and line:

```text
Error: "stream.hls.startup_segments (OUTPACE_HLS_STARTUP_SEGMENTS) must be <= stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS); stream.hls.window_segments is set in /etc/outpace/outpace.toml, line 2; stream.hls.startup_segments is set in /etc/outpace/outpace.toml, line 3"
```

Run `outpace config show` to see each property's value and the layer it comes from.

For the Windows service, its own data directory default (`%ProgramData%\outpace`) is an image
value, and an error caused by it says `engine.data_dir comes from the service default`.

## The config file

```toml
# ~/.config/outpace/outpace.toml

[http]
bind = "0.0.0.0:6878"
allowed_hosts = ["tv.example"]

[stream.hls]
window_segments = 10          # a longer playlist for the living-room box

[peer.inbound]
max_connections = 128

[broadcast.sources.sports]
url = "https://origin.example/live.ts"
```

### Which file

1. `--config PATH`, accepted by every command except `outpace service`;
2. else the `OUTPACE_CONFIG` environment variable;
3. else the platform default, `<config dir>/outpace/outpace.toml`:
   - Linux and the BSDs: `$XDG_CONFIG_HOME/outpace/outpace.toml`, or
     `~/.config/outpace/outpace.toml`;
   - macOS: `~/Library/Application Support/outpace/outpace.toml`;
   - Windows: `%APPDATA%\outpace\outpace.toml`, and for the
     [Windows service](Deployment#windows-service) `%ProgramData%\outpace\outpace.toml`.

The container image sets `OUTPACE_CONFIG=/var/lib/outpace/outpace.toml`, on the data volume.
The [OpenWrt service](OpenWrt-Router) sets it to `/etc/outpace/outpace.toml` (the UCI
`config_file` option, next to the data directory). The `.deb`/`.rpm` systemd service runs as
the `outpace` user, whose home is `/var/lib/outpace`, so its default is
`/var/lib/outpace/.config/outpace/outpace.toml`.

A missing file is not an error: it just sets nothing. The exception is the
[Windows service](Deployment#windows-service), which refuses to start when the file
`OUTPACE_CONFIG` names is missing. A file that exists but can't be read,
isn't valid UTF-8 or isn't valid TOML stops startup. `--no-config` reads no file at all, which
is handy for one-off `outpace play` runs and for tests.

### Format

- Property names map onto TOML tables and dotted keys. `[stream.hls]` followed by
  `window_segments = 10`, `stream.hls.window_segments = 10` and
  `stream = { hls = { window_segments = 10 } }` all mean the same thing.
- **Unknown keys are errors**, with the key and its line, so a typo never silently turns a
  feature off.
- **Types are strict.** Booleans are `true` or `false`; numbers are plain non-negative
  integers (`134217728`, not `"128MiB"`); addresses, paths, names and URLs are strings.
- **Units are in the name:** `_ms` is milliseconds, `_secs` and `max_seconds` are seconds,
  `_bytes` is bytes.
- **Lists** are arrays of strings, for example `allowed_hosts = ["a.example", "*.lan"]`. An
  entry can't contain a comma, because the variable form separates entries with commas. An
  empty list, `[]`, is an error ("empty list; remove the key to use the default"): leave the
  key out instead.
- **Maps** (`broadcast.sources`, `broadcast.options`, `private.descriptors`,
  `support.sources`) are tables whose keys are your names, written the same way as the JSON the
  variable takes:

  ```toml
  [broadcast.options.my-channel]
  title = "My channel"

  [private.descriptors]
  my-feed = "/srv/outpace/my-feed.acelive"
  ```

- The three "exact `1`" switches (`discovery.tracker_allow_non_global`,
  `discovery.transport_allow_non_global`, `broadcast.sources_allow_non_global`) and
  `diagnostics.seed_debug` are plain booleans in the file.
- To leave an optional property (such as `relay.bind`) unset, leave it out.

### Secrets in the file

Some properties are secrets: `proxy.url`, `relay.tokens`, `discovery.resolvers`,
`broadcast.sources`, `support.sources`, the [private peer mode](Private-Peer-Mode) settings
`private.peers` and `private.descriptors`, and the AceStream identity's `device_id`,
`hardware_key` and `user_agent`. The engine never prints their values, in `outpace config` or in
errors. On Linux, macOS and the BSDs, if the config file sets one and other users can read the
file, the daemon logs a `[props] WARNING` at startup and keeps running; make the file private
with `chmod 600`. Windows has no such warning: there the
[Windows service](Deployment#windows-service) refuses a config file that accounts other than
SYSTEM and Administrators can change, and you restrict reading with the file's access list.

## `--set`

`--set path=value` sets one property for this run, above the environment and the file. Repeat
it for several; a later one for the same property wins.

```bash
outpace serve --set stream.hls.window_segments=10 --set compat.enabled=false
outpace --no-config play --set stream.prebuffer.duration_ms=5000 acestream://0123456789abcdef0123456789abcdef01234567
```

Booleans take `true`, `false`, `1` or `0`. Every other value is written the way its environment
variable takes it: lists comma-separated, maps as JSON. A malformed `--set` is reported without
its value, which may be a secret: the error names at most the property.

## Checking the configuration

```bash
outpace config show                     # every property, its value and where it comes from
outpace config show --prefix stream.hls # only the properties under stream.hls
outpace config show --layers            # also every layer that sets each property
outpace config check                    # validate as serve would, then exit 0 or 1
outpace config schema --format markdown # the full property list (see Property-Reference)
```

`outpace config show` prints TOML, with the source as a comment. Every value it prints from the
config file, the environment or `--set` is valid in the config file: copy a line into the file
and it means the same thing. Environment values are shown as the engine reads them, so
`OUTPACE_ALLOWED_HOSTS=a.example,b.example` shows as `["a.example", "b.example"]`, a JSON map as
an inline table, and an exact-`1` switch as `true` only when it is `1`. Secrets show as `(set)`,
and a default the engine works out at startup is described in parentheses.

```text
# config file: /home/me/.config/outpace/outpace.toml
http.bind = "127.0.0.1:6878"  # default
stream.hls.window_segments = 12  # env:OUTPACE_HLS_WINDOW_SEGMENTS
#   default  8
#   file     10 (line 7)
#   env      12  (OUTPACE_HLS_WINDOW_SEGMENTS)
proxy.url = (set)  # file
```

These commands start nothing and use no network. See [Command Line](Command-Line#outpace-config)
for every option.

## Reading properties over HTTP

(edge) The daemon reports its properties on the normal HTTP API. Like every route,
these sit behind the [`Host` check](Configuration#allowed-host-names), and they never get the
cross-origin headers of `OUTPACE_MEDIA_CORS_ORIGINS`, so a web page on another origin can't read
them.

`GET /properties` shows every setting that isn't a secret to anyone who can reach the HTTP API,
including addresses, paths and host names from your configuration. Only the secrets listed
[above](#secrets-in-the-file) are hidden. Keep the API on a trusted network, as you would for
the rest of it (see [Configuration](Configuration#allowed-host-names)).

| Route | Returns |
| --- | --- |
| `GET /properties` | Every property: its value and the layer it comes from. |
| `GET /properties/<path>` | One property, such as `GET /properties/stream.hls.window_segments`. |
| `GET /properties/defaults` | The built-in default of every property, and the image default where the image defaults file sets one. |

```bash
curl 'http://127.0.0.1:6878/properties?prefix=stream.hls,proxy.url'
```

```json
{
  "revision": 0,
  "config_file": {"path": "/home/me/.config/outpace/outpace.toml", "exists": true, "changed_on_disk": false},
  "pending": {"reload": [], "restart": []},
  "properties": {
    "stream.hls.window_segments": {"value": 12, "source": "env:OUTPACE_HLS_WINDOW_SEGMENTS", "pending": null},
    "stream.hls.segment_duration_ms": {"value": 5000, "source": "default", "pending": null},
    "proxy.url": {"value": null, "set": true, "source": "file", "pending": null}
  }
}
```

- `source` is `default`, `image`, `file`, `env:OUTPACE_X` (the variable that set it, which can
  be a deprecated alias), `cli` (`--set`, and what `outpace broadcast` changes itself:
  `--public-host` adds to `http.allowed_hosts`, `peer.inbound.enabled` is always on, and
  `--key-name` or `--key-label` change `broadcast.options`) or `api` (`PATCH /properties`).
- An enum value is reported in its listed spelling: `OUTPACE_HOST_CHECK=STRICT` shows as
  `strict`, which is what the engine runs.
- `value` is in JSON: numbers, booleans, strings, arrays and objects. An unset optional
  property is `null`.
- **Secrets** (listed [above](#secrets-in-the-file)) are never returned: `value` is `null` and
  `set` says whether one is configured (an empty value, such as `OUTPACE_PROXY=`, is not set).
  `broadcast.sources`, `support.sources` and `private.descriptors` also list their `keys` (the
  names, not the URLs or paths). `private.peers` shows only whether it is set; `GET /network-policy` gives the number of
  allowed peers. The same applies everywhere below,
  including `GET /properties/defaults`, where a secret's `default` and `image` are
  `{"value": null, "set": ...}` objects instead of values.
- `config_file` is the file the daemon read, `null` with `--no-config`. `changed_on_disk` is
  `true` once the file's size or modification time differs from when the daemon read it: the
  running engine doesn't have those changes until you [reload with `reread_file`](#reloading)
  or restart it.
- `value` is the configured value. When the running engine still uses another one (a change
  that waits for a reload or a restart), the property's `pending` says so, with the running value as
  `effective` (see [below](#pending-changes)); otherwise `pending` is `null`.
- `revision` counts the changes since the daemon started (`0` before the first one): changes made
  over HTTP, saves that changed the config file, and each part of the engine a
  [reload](#reloading) replaced. The top-level `pending` lists name every property with a pending
  change, under what applies it: `reload` or `restart`.
- A property whose `source` is `api` also has `saved`: whether the config file holds that value
  (see [Saving to the config file](#saving-to-the-config-file)).

Query parameters:

- `prefix=stream.hls,peer.inbound`: only the properties under these prefixes. A prefix matches
  whole name segments, so `stream.hls` matches `stream.hls.window_segments` but not a
  `stream.hlsx`. Up to 16 prefixes, comma-separated or repeated. Works on `/properties` and
  `/properties/defaults`.
- `meta=true`: add each property's registry entry under `meta`: `type` (with the allowed
  `values` of an enum or the `items` of a list), `unit`, `default`, `env` and any deprecated
  `aliases`, `apply` (the planned class: `live`, `reload` or `restart`) with its `effect` or
  `reload_unit`, `applies` (what a change does in this version: `now` if it
  [takes effect at once](#what-takes-effect-at-once) unless it is
  [held](#pending-changes), `reload` if it waits for a [reload](#reloading), `restart` if it stays
  pending until the next start), `secret`, `local_access`, `api_writable`
  and `doc`. `outpace config schema` describes the same properties as a host-independent
  reference, so its output differs in places. Among the differences: it has no `api_writable`
  (every property is writable), it uses its own JSON layout (enum values and list items are part
  of `type`), it shows secret defaults, which HTTP metadata redacts, and it describes a default
  worked out at startup (such as `engine.data_dir`) where HTTP metadata gives this host's value.
  The [Property Reference](Property-Reference) is a summary of the schema (type, default,
  `applies`, planned apply, the `secret` and `local-access` flags and the description).
- `layers=true`: add `layers`, every layer that sets the property, lowest first, so the last one
  is the layer `source` names (an `api` value is last). A file value has its `line`. When both a variable and its
  deprecated alias are set, the alias comes first because the variable wins. This answers "why is my file setting ignored": a later layer shadows it.

```bash
curl 'http://127.0.0.1:6878/properties/stream.hls.window_segments?layers=true'
```

```json
{
  "revision": 0,
  "value": 12,
  "source": "env:OUTPACE_HLS_WINDOW_SEGMENTS",
  "pending": null,
  "layers": [
    {"source": "default", "value": 8},
    {"source": "file", "value": 10, "line": 7},
    {"source": "env:OUTPACE_HLS_WINDOW_SEGMENTS", "value": 12}
  ]
}
```

Errors are JSON, as on every native route, and never repeat a value:

| Status | Code | When |
| --- | --- | --- |
| `400` | `invalid_request` | An unknown query parameter, or `meta` or `layers` not `true`, `false`, `1` or `0`. |
| `400` | `too_many_prefixes` | More than 16 prefixes. |
| `404` | `unknown_property` | A path or prefix no property has. `errors` lists each one, in request order; something that doesn't look like a property name is listed as `{"code": "invalid_path"}` without repeating it. |

`GET /engine` also has a `properties` object with the same `revision` and `pending` lists (see
[Engine summary](Support-Sources-and-Operations#engine-summary)). Its `features` and `config`
objects follow changes that took effect.

## Changing properties over HTTP

> **Warning: anyone who can reach the HTTP API can reconfigure the engine.** There is no
> password or token. Keep `OUTPACE_BIND` on loopback, or put the API behind a reverse proxy
> with authentication, unless every host that can reach it is trusted.
>
> In this version a change reaches the running engine only for the properties listed under
> "What takes effect at once" below. Through them a caller can turn off the DNS-rebinding guard
> (`http.allowed_hosts` set to `*`, or `http.host_check`), add media CORS origins, lift or lower
> the session cap, change the direct TS startup timeout, switch the compat, search, cast
> and metrics routes and the origin-HLS relay on or off, change how new streams
> are buffered, recovered, packaged as HLS and converted, raise or lower the inbound peer limits,
> and change the seed store bounds, the HLS history budget and the VOD disk reserve (which can
> fill memory or the disk). They can also change discovery and broadcast policy at once:
>
> - let trackers, transport-file fetches and broadcast pull sources reach private, loopback and
>   link-local addresses (the `*_allow_non_global` properties), which turns the engine into a
>   client for hosts on its own network;
> - point content-id lookups at other catalog hosts (`discovery.catalog_hosts`) and resolvers
>   (`discovery.resolvers`), from the next lookup on. A `file:///` bundle is read from this host.
>   A resolver's `token-env=` and `token-file=` options make the engine send an environment
>   variable or a local file to the resolver's URL, so a value with one of them, set over HTTP,
>   waits for a restart ([below](#pending-changes));
> - register every public broadcast with the AceStream catalog (`broadcast.catalog_register`).
>
> **A caller can run any local binary as the engine's user, at once.** Audio conversion runs
> the program `stream.audio.ffmpeg_path` names. A request that turns conversion on
> (`stream.audio.hls_normalize` or `stream.audio.live_normalize`) or changes that path while it
> is on runs the program during the check, to make sure it is a working FFmpeg, before anything
> applies. This happens for a dry run and for a request that is then refused too, and every new
> stream runs it afterwards.
>
> **With a [reload](#reloading), a caller can move or open listeners at once.** A `PATCH` followed
> by `POST /engine/reload` can:
>
> - bind the HTTP API itself (`http.bind`) to every interface, which exposes all of the above to
>   the network, or to an address you can't reach. The same goes for RTMP ingest, which has no
>   password, and for the peer listener;
> - turn on port mapping, which opens the peer port on your router;
> - turn on the [resolver relay](Resolvers), SRT ingest or inbound peers, or turn them off;
> - (edge) start, change or stop [pull sources](Broadcasting#http-pull-sources) (`broadcast.sources`):
>   the engine fetches the URL a caller gives and broadcasts it under the name the caller chose.
>   With `broadcast.sources_allow_non_global` on, that URL can be a loopback or private address,
>   so the engine fetches from inside your network;
> - (edge) start, change or stop [support streams](Support-Sources-and-Operations)
>   (`support.sources`): the engine joins the swarms a caller names and keeps seeding them with
>   your bandwidth, with no viewer;
> - choose which local file the relay reads its tokens from (`relay.tokens_file`), which file it
>   signs with (`relay.attestation_key_file`) and which file holds the SRT passphrase
>   (`broadcast.ingest.srt.passphrase_file`). The contents are never shown, but a caller who can
>   write a file on this host, or knows what one contains, can make the engine accept it as a
>   credential. Pointing the attestation key at another 64-hex seed file, such as the
>   [broadcast key](Broadcasting#key-names), makes the relay sign with it and show its public key.
>
> `reread_file` applies whatever the config file says now, so anyone who can write that file can
> change the running engine too.
>
> Every other property, including `engine.data_dir` and `store.cache.dir`, is only stored and reported as pending: nothing applies it now, and a restart
> discards it unless it was saved.
>
> **Saving makes every change reach the engine at the next start.** `POST /properties/save`
> writes changes to the config file ([below](#saving-to-the-config-file)), so after a restart a
> caller's `engine.data_dir` or `store.cache.dir` becomes where the engine writes and wipes.
>
> Checking a request does touch this host. It runs the same file and directory checks as
> startup on the paths the request names (`*_file` properties, resolver `token-file=` and
> `file:///` bundles, `private.descriptors`), so even a dry run or a refused request can tell
> the caller whether a local file exists or is readable. These properties have
> `"local_access": true` in `GET /properties?meta=true`. Every change to one is logged as
> `[props] set <path> from api (local-access)`, and a dry run or refused request that checked one
> as `[props] dry run from api checked local-access <paths>` or
> `[props] refused write from api checked local-access <paths>`. The log names properties,
> never values.

(edge) `PATCH /properties` sets and unsets properties in the `api` layer, which wins over every
other layer, including the environment and `--set`, until the daemon restarts.

```bash
curl -X PATCH http://127.0.0.1:6878/properties \
  -H 'Content-Type: application/json' \
  -d '{"set": {"engine.max_sessions": 4, "http.bind": "0.0.0.0:6878"}, "unset": ["http.host_check"]}'
```

```json
{
  "revision": 3,
  "applied": [{"path": "engine.max_sessions", "apply": "live", "effect": "now"}],
  "pending": [{"path": "http.bind", "needs": "reload", "apply": "reload", "unit": "http"}],
  "unchanged": ["http.host_check"]
}
```

The body is a JSON object, at most 512 KiB, with any of these keys:

- `set`: property names and their new values, typed as in `GET /properties`: numbers,
  booleans, strings, arrays and objects. A string is never read as a number, and a list can't be
  empty (unset the property instead).
- `unset`: property names whose `api` value to remove, so the next layer applies again.
- `if_revision`: apply the change only if `revision` is still this number, else
  `409 revision_conflict` with the current `revision`. Use it when several clients write.
- `dry_run`: `true` to validate and report what would happen, without changing anything.

The whole request is checked first, by the same rules as at startup, on the configuration it
would produce. If anything is wrong, nothing changes. Otherwise all of it is applied together
and `revision` goes up by one. A value equal to the current one is listed under `unchanged`
and changes nothing; a secret is never reported as unchanged.

### What takes effect at once

These properties apply as soon as `PATCH` returns, unless the change is held (see
[Pending changes](#pending-changes): behind another pending change it depends on, or by an
embedder's private running configuration). They are the ones with `"applies": "now"` in
`GET /properties?meta=true` and `now` in the [Property Reference](Property-Reference), which adds
`(new …)` to those that reach only what starts afterwards:

| Property | Effect |
| --- | --- |
| `engine.max_sessions` | Admission of new sources. Lowering it below the running number stops none of them. |
| `http.allowed_hosts`, `http.host_check` | The `Host` check of the next request. |
| `http.media_cors_origins` | The media CORS headers of the next request. |
| `compat.enabled` | New AceStream-compatible playback (`/ace/getstream`, `/ace/manifest.m3u8`) and `/server/api`: off, they answer `404`. Playback, playlist, segment, stat and stop requests of a session started before keep working, so turning it off cuts no viewer. |
| `compat.ts_startup_timeout_ms` | Later direct TS requests. |
| `compat.search.enabled` | `GET /search` (never in private peer mode). |
| `cast.enabled` | The `/cast/*` routes. Off, they answer `404`, except `POST /cast/targets/{target}/stop`, so a cast that is already playing can still be stopped. |
| `diagnostics.metrics.enabled` | `GET /metrics` and request counting. Counts start again from where they stopped. |
| `stream.origin_hls.managed`, `stream.origin_hls.as_ts` | New origin resolutions and requests. Playback already started keeps going. |
| `stream.session_buffer`, `stream.prefetch_pieces`, `stream.skip_repeats`, `stream.prebuffer.*`, `stream.recovery.*` | Streams started afterwards. A running stream keeps the values it started with. |
| `stream.hls.segment_packets`, `segment_duration_ms` | Live HLS packagers started afterwards, and VODs opened afterwards. A running packager keeps its segment geometry. A VOD that is still open keeps the values it was opened with, also for files you select from it later. A VOD playlist keeps its segment size for as long as a player uses it, because its [segment URLs name that size](Playing-Streams#live-and-vod). |
| `stream.hls.window_segments`, `startup_segments`, `startup_timeout_ms` | Live HLS packagers started afterwards. The startup timeout also applies to later requests that wait for a packager. VOD does not use them. |
| `stream.hls.history.max_seconds`, `stream.hls.history.max_bytes` | Timeshift history of HLS packagers and origin-HLS relay playbacks started afterwards. The shared `stream.hls.history.total_bytes` applies to running sources too. |
| `stream.audio.hls_normalize`, `stream.audio.live_normalize`, `stream.audio.ffmpeg_path` | Streams started afterwards. Turning conversion on, or changing the path while it is on, runs the FFmpeg check first, so a path that is not a working FFmpeg is refused with `422 validation_failed` and nothing changes. A stream that was started with shared TS conversion keeps it, and its HLS is never converted a second time. |
| `stream.hls.history.total_bytes` | The next segment any HLS source keeps in its history. Lowering it drops nothing at once: each source sheds its own oldest history as it adds segments. |
| `peer.inbound.max_connections` | The next inbound connection. Lowering it closes none: new ones are refused until fewer are open. |
| `peer.inbound.max_per_stream` | The next inbound peer admitted to a stream. Peers already admitted stay. |
| `peer.inbound.max_unchoked` | The next rechoke of each served stream, within 10 seconds. |
| `store.seed.max_bytes` | Seed stores created afterwards, including those of broadcasts admitted later. Running streams and broadcasts keep their store's bounds. |
| `store.seed.retention_secs` | In-memory live stream stores created afterwards. Running streams keep their window. Broadcasts, VODs and disk stores have no age limit, only the byte cap. |
| `store.seed.ttl_secs` | The idle-entry reaper at once: its next sweep uses the new time. `0` pauses it, and a nonzero value starts it again. |
| `store.vod_disk_reserve_bytes` | The free-space check of the next VOD start, or of the next file started in a multi-file VOD. A file that already passed is not checked again while its VOD stays loaded. |
| `discovery.tracker_allow_non_global` | The next announce or lookup that resolves a tracker list. |
| `discovery.transport_allow_non_global` | The next transport-file fetch. |
| `discovery.catalog_hosts` | The next catalog lookup. A lookup already running keeps the hosts it started with. Never contacted in private peer mode. |
| `discovery.descriptor_fallback_entries` | The saved-descriptor store. A lower bound drops the oldest entries at once, in memory and on disk; `0` turns the store off (nothing is served or written, a remembered catalog outage is forgotten, and what it holds waits for a later resize); raising it from `0` turns it back on and writes the evictions it put off meanwhile. |
| `discovery.resolvers`, `discovery.resolver_attesters` | The next lookup during playback. The resolvers are rebuilt, so their caches and down-memory start empty, but the newest key-name pointer and attestation accepted for each name are remembered; a lookup already running keeps the old ones. A `discovery.resolvers` value with `token-file=` or `token-env=` set over HTTP [waits for a restart](#pending-changes). The [resolver relay](Resolvers) keeps the resolvers it has until a [reload](#reloading) replaces it for a `relay.*` change, or the next start. |
| `broadcast.sources_allow_non_global` | Source attachments and reconnects that start afterwards. (edge) Turning it off also ends a connected source's connection to an address it no longer allows. |
| `broadcast.options` | Identities admitted afterwards. A broadcast that already has an identity keeps the profile it was minted with, its [key label](Broadcasting#key-names) included: another broadcast whose new profile names a label that is still held by `key_label` gets `409 key_label_in_use` until the holder is deleted. |
| `broadcast.catalog_register` | Switching it on starts registering every announcing public broadcast that is not registered yet. Switching it off stops no registration already started, and a broadcast's own saved request still applies. Never in private peer mode. |
| `broadcast.key_names` | Identities admitted afterwards. Turning key names on (here or with a profile's `key_name`) loads or creates the broadcast key the first time (a key that can't be loaded is logged, key names stay off, and the next change to `broadcast.key_names` or `broadcast.options` tries again); a key name already published stays published. |
| `diagnostics.seed_debug` | Seeding sessions that start afterwards. |

### Pending changes

Every other property is accepted and kept, and the running engine goes on with its current
value. The response lists it under `pending`, where `needs` says what applies it:

- `reload`: the [next reload](#reloading). These are the listener properties and (edge) the
  declared sources `broadcast.sources` and `support.sources`, `"applies": "reload"` in
  `GET /properties?meta=true`. The entry also has `unit`, the part of the engine that is
  replaced.
- `restart`: the next start. The entry's `apply` is the property's planned class from the registry
  (`live`, `reload` or `restart`), which says how later versions will apply it, not how this one
  does.

In `GET /properties` the property has the same `pending` object plus `effective`, the value the
engine runs now (`null`, with `effective_set`, for a secret). `relay.tokens` set over HTTP is
pending until a reload even if it is the value already in use, so the answer never confirms a guess;
so are `broadcast.sources` and `support.sources` (edge).

A change can only take effect together with values it depends on. When the configuration the
engine would run with is invalid until a pending change also applies, the changes in the table
above are held too, with `blocked_by` naming the pending properties they wait for: each pending
property that makes the configuration valid when applied together with the held change. When
the held change needs several of them at once, `blocked_by` lists every other pending
property. When several changes from the table can't all apply together, they're tried one at
a time in the order of the table, and each one that still works is kept. So a change can be
held because of one listed above it, even though it would work on its own. Listener changes are
checked in the same way, one part of the engine at a time, against what the engine runs: if the
new relay settings can't run, a reload leaves the relay alone and still applies the others.

A change from the table can also be held when no other property is pending, because the running
configuration itself rules it out: an embedder's private peer mode holds `compat.search.enabled`.
Profiles whose default [key labels](Broadcasting#key-names) clash are held the same way when the
embedder turned key names on. Such an entry usually has no `blocked_by`, since there is no
pending property to name.
`blocked_by` is worked out from the configured values, not from an embedder's private
configuration, so in that case it can also name another pending property that is not the
actual cause.

A switch, number or text that only the embedder set (in its configuration, or process-wide
before it built the engine) reads back as the running value with source `default`. Setting a
property from the table explicitly replaces such a value at once, even with the built-in
default.

A `discovery.resolvers` value set over HTTP with a `token-file=` or `token-env=` option in any
entry is always held until a restart, and its pending entry has `"reason": "token_source"`.
Applied at once, it would let a caller send a local file, such as the
[broadcast key](Broadcasting#key-names), to a server of their choice. Saving it to the config
file doesn't apply it either, even if the `api` value is then unset: the engine uses it from the
next start. A value without those options applies at once, and so does unsetting the `api` value
to return to the resolvers the engine started with, tokens included. While a value is held, the
engine keeps using the resolvers it has.

A restart applies only what the config file, the environment and `--set` say. To keep a change
made over HTTP, save it to the config file (next section).

### Errors

Errors are JSON and never repeat a value:

| Status | Code | When |
| --- | --- | --- |
| `400` | `invalid_json`, `invalid_request` | The body isn't JSON, or isn't an object with the keys above, or names a property in both `set` and `unset`. |
| `403` | `cross_origin` | A web page on another origin sent it. |
| `403` | `host_guard_off` | A browser sent it (the request has an `Origin` header) while `http.allowed_hosts` contains `*`. Checked after `cross_origin`. |
| `404` | `unknown_property` | A name no property has; `errors` lists them. |
| `409` | `revision_conflict` | `if_revision` isn't the current revision. |
| `409` | `reload_in_progress` | A [reload](#reloading) is running. Try again when it has finished. |
| `413` | `body_too_large` | The body is over 512 KiB. |
| `415` | `unsupported_media_type` | The request has no `Content-Type: application/json`. |
| `422` | `validation_failed` | A wrong type or a rule broken; `errors` lists `{"path", "code", "message"}`, with `paths` when a rule involves several properties. |

`PATCH /properties` refuses a browser request whose `Origin` isn't the API's own address, and
it requires `Content-Type: application/json`, which a web page on another origin can only send
after a CORS check that the API never passes. A DNS-rebinding page is different: it points its
own host name at the engine, so the browser treats the API as the page's own origin and both
checks pass. Only the `Host` check stops it, because the request carries the attacker's host
name. So while `http.allowed_hosts` contains `*` (the `Host` check is off), `PATCH /properties`
refuses every request that has an `Origin` header with `403 host_guard_off`. Native clients
such as curl send no `Origin` and aren't affected. The default `Host` check answers
single-label and local-suffix names (`.local`, `.lan`, `.internal`, `.home.arpa`,
`.localdomain`) without an `http.allowed_hosts` entry, so a hostile local DNS resolver, such
as one on public Wi-Fi or a compromised router, can rebind a name like `outpace.lan` to the
engine and pass the `Host` check too. On a network whose DNS you don't trust, set
`http.host_check` to `strict` (`OUTPACE_HOST_CHECK=strict`, see
[Strict mode](Configuration#strict-mode)). None of this replaces the warning above: it only
stops web pages, not someone who can reach the API directly.

## Reloading

(edge) `POST /engine/reload` applies the changes that wait for a reload to the running engine: it
replaces the listeners whose settings changed and starts, changes or stops the declared sources,
and nothing else. Playback, broadcasts, the node
identity and the DHT keep running.

```bash
curl -X PATCH http://127.0.0.1:6878/properties \
  -H 'Content-Type: application/json' -d '{"set": {"http.bind": "127.0.0.1:7878"}}'
curl -X POST http://127.0.0.1:6878/engine/reload
```

```json
{
  "revision": 5,
  "applied": [],
  "reloaded": ["http"],
  "failed": [],
  "pending": {"reload": [], "restart": []}
}
```

The answer arrives on the connection that asked, after everything else has finished. From then on
the API is on the new address. With nothing to apply, the answer is `200` with empty lists.

The body is optional. With one, send `Content-Type: application/json`:

- `reread_file`: `true` to read the [config file](#which-file) again first, so you can edit it
  and apply it without a restart. Its listener changes are reloaded, changes to the properties
  that [take effect at once](#what-takes-effect-at-once) apply too and are listed under
  `applied`, and the rest become pending. Values set over HTTP, `--set` and the environment still
  win over the file. A file that is broken or gives an invalid configuration is refused with `422`
  and nothing changes, not even what was already pending.

| Part (`reloaded`) | Properties | What happens |
| --- | --- | --- |
| `relay` | `relay.*` | The [resolver relay](Resolvers) is replaced, after requests it is answering finish (a few seconds at most). It then uses the current `discovery.resolvers`. Its address stays open when only other settings change. |
| `support` | `support.sources` | (edge) [Support streams](Support-Sources-and-Operations#changing-the-declarations) whose name is new start, the ones removed stop, and a name whose selector changed restarts. The others keep running untouched. |
| `broadcast_sources` | `broadcast.sources` | (edge) [Pull sources](Broadcasting#changing-declared-sources) whose name is new are attached, the ones removed are detached, and a name whose settings changed is detached and attached again. The others keep running, with their viewers. A broadcast's identity is never deleted. |
| `srt` | `broadcast.ingest.srt.*` | SRT publishers are disconnected and have to reconnect. Their broadcasts keep their ids and continue when they do. |
| `rtmp` | `broadcast.ingest.rtmp.bind` | New publishers use the new address. Publishers already connected keep publishing. |
| `peer` | `peer.listen`, `peer.inbound.enabled`, `peer.port_mapping.*` | The inbound listener moves and the new port is announced and mapped. Peers that connected to the old address are dropped and can dial again; connections the engine opened, and playback, are unaffected. A port-mapping change alone replaces only the mapping. |
| `http` | `http.bind` | Always last. New connections go to the new address. Connections to the old one, streams included, keep running until they end. |

Every new address is opened before the old one closes. If that fails, the part keeps running as it
was, its changes stay pending, and the others still apply. The answer is then `500`:

```json
{
  "error": {"code": "reload_failed"},
  "revision": 5,
  "applied": [],
  "reloaded": ["relay"],
  "failed": [{"unit": "http", "code": "bind_failed", "kept": "previous"}],
  "pending": {"reload": ["http.bind"], "restart": []}
}
```

`code` is `bind_failed` (the address can't be opened; the log says why), `invalid_config` (the
settings, or a file they name, can't be used any more), `record_failed` (the new API address can't
be written to the data directory, where `outpace healthcheck` looks for it), `listen_failed` or
`start_failed` (the new listener opened but didn't start), `cleanup_failed` (SRT was turned off but
didn't confirm that it closed), or `shutting_down`. A declared source adds the codes of
[attaching a source](Broadcasting#managing-broadcasts), such as `producer_conflict` (another publisher has the
name), `source_conflict` (a source attached over the API, with other settings, has it) or
`key_label_in_use` (a new name's key label is taken). `kept` is
`previous` when the old listener or declarations still run, and `none` in the rare case that it is
gone: a `listen_failed` after changing SRT settings on the same address, or a relay that failed to
start. (edge) `partial` means some declared sources were applied and at least one wasn't; the log
names it. Fix the settings or put the old ones back, then reload again; a reload always tries a
stopped or partly applied part again, even if nothing is pending any more. `cleanup_failed` repeats until SRT is turned on again or
the engine restarts.

Things to know:

- **The same port on another interface can fail.** On Linux, `127.0.0.1:6878` to `0.0.0.0:6878`
  gives `bind_failed`, because the old address is still open while the new one is tried. Move to
  another port, or save the change and restart.
- **New contents of a key, tokens or passphrase file don't count as a change.** A reload replaces
  a part only when one of its properties changed. If you only edited the file that
  `relay.tokens_file`, `relay.attestation_key_file` or
  `broadcast.ingest.srt.passphrase_file` names, restart, or point the property at a file with
  another name and reload.
- **A cast that is playing** keeps its old URL. If the TV reconnects after `http.bind` moved, start
  the cast again.
- **One reload at a time.** While one runs, another reload, `PATCH` and save get
  `409 reload_in_progress`. A reload finishes even if the client that asked hangs up.

### Reloading with SIGHUP

On Linux, macOS and the BSDs, `SIGHUP` does the same as `POST /engine/reload` with `reread_file`:

```bash
kill -HUP "$(pidof outpace)"            # or: docker kill --signal=HUP outpace
```

The result is in the log, on lines that start with `[props]`. When the daemon runs in a terminal
and the terminal closes, that still ends it, unless its input, output and errors are all
redirected: then it reloads and goes on. Windows has no such signal; use the HTTP API.

### Reload errors

`POST /engine/reload` has the same protection against web pages as `PATCH`, and these errors:

| Status | Code | When |
| --- | --- | --- |
| `400` | `invalid_json`, `invalid_request` | The body isn't JSON, or isn't an object with only `reread_file` as `true` or `false`. |
| `403` | `cross_origin`, `host_guard_off` | As for [`PATCH`](#errors). |
| `409` | `reload_in_progress` | Another reload is running. |
| `413`, `415` | `body_too_large`, `unsupported_media_type` | As for [`PATCH`](#errors). |
| `422` | `config_file_invalid` | `reread_file`: the file can't be read or isn't a valid config file. The message gives the line, not the file's path. |
| `422` | `validation_failed` | `reread_file`: the file gives an invalid configuration; `errors` as for `PATCH`. |
| `500` | `reload_failed` | At least one part didn't reload, as above. |

## Saving to the config file

(edge) `POST /properties/save` writes changes made over HTTP to the
[config file](#which-file) the daemon read, so they also apply after a restart, unless the
environment or `--set` still sets them (the response lists those under `shadowed`, see below).
Saving changes nothing in the running engine: it applies nothing, and every property keeps its
running value. A property set over HTTP also keeps its `api` source; a property whose value
came only from the file, and that a save removes or a forced save finds changed, reports its new
source and a [pending](#pending-changes) change until a [reload](#reloading) (listener properties
only) or the restart.

```bash
curl -X POST http://127.0.0.1:6878/properties/save
```

```json
{
  "path": "/home/me/.config/outpace/outpace.toml",
  "revision": 4,
  "written": ["engine.max_sessions", "stream.hls.window_segments"],
  "removed": [],
  "skipped": [],
  "shadowed": [{"path": "stream.hls.window_segments", "by": "env:OUTPACE_HLS_WINDOW_SEGMENTS"}]
}
```

The body is optional. With one, send `Content-Type: application/json` and any of these keys:

- `mode`: `overrides` (the default) writes every `api` value the file doesn't hold yet.
  `effective` also writes the values that come from the environment, `--set` and the image
  defaults file, which turns a running setup into a config file. Defaults you never set are
  never written, so a later change of a built-in default still reaches you.
- `paths`: save only these properties or prefixes, such as `["stream.hls", "engine.max_sessions"]`.
- `remove`: property names to delete from the file. This is the only way a save deletes a key:
  `unset` in `PATCH` only drops the `api` value, and the file value it was overriding is kept.
  A removed property isn't also written, and its `api` value, if any, stays in effect until the
  restart. The running engine keeps the old value too, so it shows as
  [pending](#pending-changes).
- `force`: `true` to save even though the file changed on disk since the daemon read it (see
  below).

The response lists the properties `written` and `removed`. `skipped` lists properties left out,
with a `reason`, and `shadowed` lists written properties that the environment
(`env:OUTPACE_X`) or `--set` (`cli`) still overrides. While the daemon runs, the `api` value
wins, but after a restart the environment and `--set` win over the file again, so remove the
variable or flag to let the saved value apply. A property set over HTTP reads
`"saved": true` in `GET /properties` once the file holds its value, and a save in `overrides`
mode skips it until it changes again. The flag compares with the file as the daemon last read or
saved it, not with the disk: after you edit the file by hand it can still read `true` for a
value you removed, until a forced save, a reload with `reread_file` or a restart reads the file again (`config_file.changed_on_disk`
shows the edit). With nothing to write or remove, the file isn't touched.

How the file is written:

- **Comments and layout are kept.** An existing key is updated in place, with its comment. A
  new key goes at the end of the table for its group (`[stream.hls]`), and a missing table is
  added at the end of the file. A removed key takes its comments with it. A map value, such as
  `broadcast.sources`, is replaced as a whole.
- **The write is atomic.** The new content goes to a temporary file in the same directory,
  which is flushed to disk and then renamed over the old file, so a crash leaves either the old
  file or the new one. The engine needs write access to the directory, not only to the file. A
  file mounted on its own into a container (`-v ./outpace.toml:/var/lib/outpace/outpace.toml`)
  can't be replaced this way; mount its directory instead, as the image does with
  `/var/lib/outpace`. Missing directories are created, and on Linux, macOS and the BSDs the
  folder holding each new one is flushed too, so a crash can't lose them.
- **The file stays loadable.** A save that would make the file larger than 4 MiB, the most
  startup reads, answers `422 config_file_invalid` and writes nothing.
- **The file is private.** On Linux, macOS and the BSDs it is written with mode `0600`, and
  missing parent directories are created with mode `0700`. The
  [Windows service](Deployment#windows-service) writes it with the data directory's private
  access list (SYSTEM and Administrators full control, the service modify), which its next
  start accepts wherever `OUTPACE_CONFIG` points. Other Windows processes give it a protected
  access list that only its owner, SYSTEM and Administrators are on, whatever its folder grants.
- **A symbolic link stays a link.** The file it points to is updated. The Windows service never
  follows a link.
- **No config file, no save.** The first save creates a missing file, but with `--no-config`,
  or when no config file path could be chosen, there is nowhere to write: the save answers
  `409 config_file_disabled`. The daemon never chooses a path through the API.

Secrets follow stricter rules. A secret is written only when it was set over HTTP. A secret
from the environment, `--set` or the image defaults file is never copied into the file, in any
mode, and is listed in `skipped` with the reason `secret_from_env`, `secret_from_cli` or
`secret_from_image`. A secret set over HTTP reads `"saved": true` only for the value this daemon
saved: setting it again, even to the same value, clears it, so the flag never confirms a guess.

The engine refuses to save over changes it hasn't read. When it loads the file, it records the
file's content, and before saving it reads the file again. If you edited the file by hand since
then, the save answers `409 config_file_changed` and writes nothing. Restart the daemon to load
your edit, or send `"force": true`, which edits the file as it is now and keeps your changes.
The engine then holds what is in the file; changes it hasn't applied show as pending. A forced
save does this even with nothing to write: it checks the file as it would a saved one and, if
it is valid, takes it as read, so `GET /properties` shows its values and the next save isn't
refused. A secret set over HTTP is written again by a forced save even if this daemon saved it
before, since the file it saved it to was changed.

This check is not a lock. An edit that lands in the moment between the check and the rename is
replaced by the save: neither the rename on Linux, macOS and the BSDs nor the one on Windows can
be made conditional, and editors don't honor advisory locks (many save by renaming a new file
over the old one, too). Don't save over HTTP while you are editing the file by hand.

A save also refuses to write a file that wouldn't start: the saved file must give a valid
configuration both with the changes made over HTTP and on its own at the next start (file,
environment and `--set`). Otherwise it answers `422 validation_failed` and writes nothing.

Errors are JSON and never repeat a value:

| Status | Code | When |
| --- | --- | --- |
| `400`, `403`, `404`, `413`, `415` | | As for `PATCH /properties` [above](#errors). A body is optional here, but one without `Content-Type: application/json` is `415`. |
| `409` | `config_file_disabled` | The daemon runs without a config file. |
| `409` | `config_file_changed` | The file changed on disk since the daemon read it, and `force` isn't set. |
| `422` | `config_file_invalid` | With `force`, the file on disk is one startup would refuse; or the file isn't valid UTF-8, is over 4 MiB, or would be after the save. `message` says why. |
| `422` | `validation_failed` | The saved file would give an invalid configuration; `errors` as for `PATCH`. |
| `500` | `config_write_failed` | Writing failed, for example the directory isn't writable. The file is unchanged. |
| `500` | `config_sync_failed` | The new file is in place, but the directory couldn't be flushed to disk, so a crash could still bring the old one back. The save counts as done and the response has the usual fields; save again to retry: the next save flushes the directory even when it has nothing left to write. |

Each save that changes the file is logged as `[props] revision <n>: saved <path> (wrote ...;
removed ...; <n> shadowed by env or --set)`, naming properties, never values.

## Property names

`outpace config schema` lists every property with its variable, type, unit, default, `applies`,
planned `apply` class and flags, as JSON (the default) or as a Markdown table. The
[Property Reference](Property-Reference) page is that table. Each variable on the
[Environment Variables](Environment-Variables) page has a property; the scopes are:

| Scope | What it covers |
| --- | --- |
| `engine.*` | Data directory and session admission. |
| `http.*` | The HTTP API listener and its request guards. |
| `compat.*` | The AceStream-compatible HTTP subset and external search. |
| `identity.*` | [Engine camouflage](Engine-Camouflage). |
| `stream.*` | Playback: buffering, live recovery, HLS, timeshift, audio conversion, origin HLS. |
| `peer.*` | The peer listener, seeding, inbound peers and port mapping. |
| `store.*` | Seed stores, the disk cache and the VOD free-space reserve. |
| `discovery.*` | Trackers, bootstrap peers, catalog hosts, resolvers. |
| `relay.*` | The [resolver relay](Resolvers). |
| `broadcast.*` | Broadcast ingest, pull sources, profiles, catalog registration, key names. |
| `support.*` | [Support sources](Support-Sources-and-Operations). |
| `cast.*` | [Casting](Casting). |
| `proxy.*` | The [outbound proxy](Outbound-Proxy). |
| `private.*` | [Private peer mode](Private-Peer-Mode). |
| `diagnostics.*` | Metrics and debug logging. |

## Related pages

- [Configuration](Configuration)
- [Environment Variables](Environment-Variables)
- [Property Reference](Property-Reference)
- [Command Line](Command-Line)
- [Installation](Installation#container-image)
- [Deployment](Deployment)
