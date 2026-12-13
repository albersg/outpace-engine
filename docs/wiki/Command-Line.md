# Command Line

Outpace is one executable with a few commands. Daemon behaviour is configured with
[properties](Properties): a config file, `OUTPACE_*` environment variables, or `--set` for one
run. See [Configuration](Configuration) and the [A–Z list](Environment-Variables).

```text
outpace [serve]                         run the daemon (the default)
outpace play [--vod] [--peer IP:PORT]... <input>
outpace broadcast [--public-host HOST] <name>
outpace descriptors export [--out FILE] [--sign-key FILE]
outpace descriptors import [--signer KEY] [--trust acestream|none] [--force] <file>
outpace healthcheck [--addr IP:PORT] [--timeout SECONDS]
outpace config show [--prefix PATH]... [--layers]
outpace config check
outpace config schema [--format json|markdown]
outpace --version | --help | <command> --help
```

Every command except `outpace service` also takes the
[property source options](#property-source-options): `--config PATH`, `--no-config` and
`--set PATH=VALUE`.

## Property source options

(edge) These choose where [properties](Properties) come from. They are accepted before or after
any command, so `outpace --config f.toml serve` and `outpace serve --config f.toml` are the
same. `outpace service` rejects them with an error: the Service Control Manager starts the
service without arguments, so set `OUTPACE_CONFIG` in its `Environment` registry value instead
(see [Deployment](Deployment#windows-service)).

| Option | Meaning |
| --- | --- |
| `--config PATH` | Read this config file instead of `OUTPACE_CONFIG` or the platform default (`~/.config/outpace/outpace.toml` on Linux). A missing file sets nothing. |
| `--no-config` | Read no config file. Can't be combined with `--config`. |
| `--set PATH=VALUE` | Set one property for this run, above the environment and the config file. Repeat it for several; for the same property the last one wins. Booleans take `true`, `false`, `1` or `0`; other values are written as their variable takes them. |

`outpace --config f.toml` with no command runs `serve`, like plain `outpace`. See
[Properties](Properties#where-a-value-comes-from) for the precedence of the layers.

## `outpace serve`

Runs the daemon:

- the HTTP API on `http.bind` (`OUTPACE_BIND`);
- RTMP ingest on `broadcast.ingest.rtmp.bind` (`OUTPACE_RTMP_BIND`);
- SRT ingest, if configured and built in;
- the peer services that are enabled.

It takes only the [property source options](#property-source-options). Running `outpace` with
no command does the same. When a config file, a defaults file or `--set` is in use, it logs
them once at startup as a `[props] startup layers:` line.

At startup it prints, for example:

```text
outpace: RTMP ingest listening on rtmp://127.0.0.1:1935/live/<name>
outpace: listening on http://127.0.0.1:6878 networks=["ace"]
```

If any setting is invalid, it exits with an error before opening a listener. It stops cleanly
on `SIGTERM` or Ctrl+C; see [Deployment](Deployment#graceful-shutdown).

## `outpace play`

Plays one stream to **standard output** without starting the HTTP API. Progress and errors go
to standard error, so piping and redirecting are safe.

```bash
outpace play acestream://0123456789abcdef0123456789abcdef01234567 | mpv -
outpace play acestream://0123456789abcdef0123456789abcdef01234567 > live.ts
outpace play --vod acestream://0123456789abcdef0123456789abcdef01234567 > movie.mp4
```

| Flag | Meaning |
| --- | --- |
| `--vod` | Treat the input as a VOD. Every piece is checked against its hash before it is written, and the command exits when the file is complete. A multi-file torrent needs `index=<n>` in the URI; see [Multi-file VOD](Playing-Streams#multi-file-vod). |
| `--peer IP:PORT` | An extra IPv4 bootstrap peer. Repeat it for several. In [private mode](Private-Peer-Mode) it must be in the allowlist. |

### Accepted inputs

| Form | Meaning |
| --- | --- |
| `acestream://<content-id>` | A content id (40 hex characters). The only option accepted after `?` is `index`: `index=0` for live, or any zero-based file index with `--vod`. |
| `acestream:?content_id=<id>` | The same, in query form. |
| `acestream:?infohash=<hash>` | An infohash. It needs a verified descriptor from the catalog. |
| `acestream:?url=<encoded URL>` | A transport-file URL. Percent-encode its own query, e.g. `%26` for `&`. |
| `acestream:?magnet=<encoded magnet>` | A BitTorrent v1 magnet, reduced to its infohash. |
| `https://host/path.acelive?a=1&b=2` | A transport-file URL given directly. Use this form when the URL has its own `&` query. It can't carry a file index; for one file of a multi-file torrent use `acestream:?url=<encoded URL>&index=<n>`. |
| `magnet:?xt=urn:btih:<hash>` | A v1 magnet (40 hex or 32 base32 characters). `urn:btmh:` (v2) isn't supported. |
| `local:<alias>` | A local descriptor in [private peer mode](Private-Peer-Mode). |

Rules for these inputs:

- When an `acestream:?` link carries several selectors, the first present wins:
  `content_id`, then `infohash`, then `url`, then `magnet`.
- Transport-file URLs are fetched over HTTP(S) with a 1 MiB limit, no redirects, and a time
  limit. Private and loopback hosts are refused unless `OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT=1`.
- The `acestream://` link of a broadcast made by **another** Outpace daemon needs
  `OUTPACE_BEP9_CONTENT_ID_FALLBACK=1`, unless you play its catalog link instead (see
  [registering with the catalog](Broadcasting#registering-with-the-acestream-catalog)).

- `play` rejects duplicate query keys and the file-selection options `_idx` and `stream_id`.

### How `play` behaves

- It reads the same `OUTPACE_*` environment as `serve`: data directory and identity, buffering,
  recovery, seeding, private peers and the [outbound proxy](Outbound-Proxy). It never opens a
  listener, and never announces itself.
- It writes `outpace play: <input>` and the resolved id to standard error. Remove these lines
  before you share logs; see [Troubleshooting](Troubleshooting#reporting-a-bug).
- A live stream runs until you stop it (Ctrl+C) or the reader closes the pipe.
- It exits non-zero if the input can't be resolved or played.

## `outpace broadcast`

Creates the named [broadcast](Broadcasting), or resumes it, then runs the normal daemon so you
can feed it.

```bash
outpace broadcast my-channel
outpace broadcast my-channel --public-host stream.example.com
outpace broadcast my-channel --register
outpace broadcast my-channel --key-name
```

| Argument | Meaning |
| --- | --- |
| `<name>` | 1–64 ASCII letters, digits, `.`, `_` or `-`. Not `.` or `..`. |
| `--public-host HOST` | Host name or address used in the printed URLs. Defaults to the bind address. A host name is also added to the HTTP API's [allowed host names](Configuration#allowed-host-names) for this run. |
| `--register` | (from v1.5.0) Register this broadcast with the AceStream catalog so stock AceStream clients can play it. This publishes the descriptor (trackers, public key) to the catalog operator and **cannot be undone**. The choice is saved with the broadcast and kept on later runs without the flag; only deleting the broadcast clears it. See [Registering with the AceStream catalog](Broadcasting#registering-with-the-acestream-catalog). |
| `--key-name` | (from v1.5.0) Give this broadcast a [key name](Broadcasting#key-names), `key:<public key>/<label>`, published in the BitTorrent DHT and kept across restarts. The key is created in the data directory on first use. |
| `--key-label LABEL` | (from v1.5.0) The key name's label; implies `--key-name`. Defaults to the broadcast name in lowercase. An empty value gives the bare `key:<public key>`. |

On standard error it prints:

- the raw HTTP ingest URL, `http://<host>:<port>/broadcast/<name>`;
- the RTMP ingest URL, `rtmp://<host>:<port>/live/<name>`;
- when the broadcast already has a saved catalog id, first its catalog `acestream://` link,
  labelled as the link for stock AceStream clients;
- the broadcast's descriptor-hash `acestream://` link, labelled Outpace-only when a catalog
  link is also shown;
- when registration is on (through `--register`, a saved choice, a profile or
  `OUTPACE_BROADCAST_CATALOG_REGISTER=1`) but no catalog id is known yet, a note that the
  catalog link follows in the log once
  [registration](Broadcasting#registering-with-the-acestream-catalog) succeeds;
- with a [key name](Broadcasting#key-names), the `key:` name, an `outpace play` command for it
  and its native `/streams/ace/` URL.

The command:

- always turns inbound peer serving on, because a broadcast needs it;
- refuses to run in private peer mode, or with `OUTPACE_PROXY_MODE=on`
  (see [Outbound Proxy](Outbound-Proxy)), with or without `--register`;
- applies the name's profile from `OUTPACE_BROADCAST_OPTIONS`, if there is one.

## `outpace service` (Windows)

This command exists only in Windows builds:

| Command | What it does |
| --- | --- |
| `outpace service install` | Registers the automatic-start `outpace` service, running as its own `NT SERVICE\outpace` account, and creates its private data directory. It doesn't start the service. Needs an elevated prompt. |
| `outpace service uninstall` | Stops the service if it's running, then removes it. Needs an elevated prompt. |
| `outpace service run` | The entry point the Service Control Manager starts. Not for running by hand. |

None of them takes `--config`, `--no-config` or `--set`. See
[Deployment](Deployment#windows-service) for settings, the config file, data and logs.

## `outpace descriptors`

(from v1.5.0) Exports and imports descriptor [bundles](Resolvers#bundles), to share the channels one
machine can resolve with another whose network blocks the catalog.

```bash
outpace descriptors export --sign-key bundle.key --out channels.resolver-bundle
outpace descriptors import channels.resolver-bundle --signer <64-hex public key>
```

| Command and option | Meaning |
| --- | --- |
| `export` | Writes the saved catalog descriptors and the trusted imported bundles' entries as one bundle, to standard output by default. Prints a summary on standard error. |
| `export --out FILE` | Write to `FILE` instead, replaced in one step so a failed export leaves an earlier one intact. Mode `0600` on Linux and macOS; on Windows it takes the folder's permissions. Prints how long its content ids answer on their own. |
| `export --sign-key FILE` | Sign with the ed25519 seed in `FILE`: 32 raw bytes, or 64 hex characters. Prints the public key to give to importers. |
| `import FILE` | Checks the whole bundle and copies it into `<data dir>/bundles/` (at most 8). Stores nothing if any part fails. Importing the same file again replaces the earlier import. Restart `outpace serve` afterwards. |
| `import --signer KEY` | Require a valid signature by this 64-hex ed25519 public key, and trust the bundle for content ids. It replaces the same signer's earlier import. |
| `import --trust acestream\|none` | Whether the bundle vouches for content ids on its own. Defaults to `acestream` with `--signer` and `none` without it; an unsigned `--trust acestream` import warns that the file's maker decides what its content ids play. See [Resolvers](Resolvers#importing-one). |
| `import --force` | Import a bundle from the same signer even though it is older than the one already imported. |

Both read only the data directory (`engine.data_dir`, `OUTPACE_DATA_DIR`), and start nothing.
Errors exit with code 1 and name a line number, never an id.

## `outpace healthcheck`

Checks that a running daemon answers `/healthz`,
then exits `0` if it does and `1` if it doesn't. Use it for container and service health checks
on systems without `curl`, such as the minimal image.

```bash
outpace healthcheck                       # probes the address the daemon listens on
outpace healthcheck --addr 127.0.0.1:7000 --timeout 5
```

| Option | Meaning |
| --- | --- |
| `--addr IP:PORT` | The HTTP API to probe. (edge) Defaults to the address the daemon recorded in `http-addr` in its [data directory](Configuration), which follows a [reload](Properties#reloading) that moved it. Without that file, and before edge, it defaults to `http.bind` as the daemon would read it: from the image defaults file, the config file, `OUTPACE_BIND` and `--set`, in that order of precedence. A wildcard bind (`0.0.0.0` or `[::]`) is probed on loopback. |
| `--timeout SECONDS` | How long to wait for the connection and the response. Default `3`. |

Run it with the daemon's `OUTPACE_DATA_DIR` or config file, so it finds that data directory. If
another daemon used the directory last, pass `--addr`.

It reads the startup layers but validates only `http.bind`, and doesn't start anything. A
config file that can't be read or parsed makes it fail, as it makes the daemon fail.

## `outpace config`

(edge) Inspects the engine's [properties](Properties). These commands start nothing and use no
network.

```bash
outpace config show
outpace config show --prefix stream.hls --prefix http --layers
outpace --config /etc/outpace/outpace.toml config check
outpace config schema --format markdown
```

| Command and option | Meaning |
| --- | --- |
| `show` | Print every property's value in TOML form, with the layer it comes from as a comment: `default`, `image`, `file`, `env:OUTPACE_X` or `cli`. Secret values print as `(set)`. |
| `show --prefix PATH` | Only properties at or under `PATH`, on dotted-segment boundaries. Repeat it for several. An unknown prefix is an error. |
| `show --layers` | Under each property, list its built-in default and every layer that sets it, with the config file's line number. |
| `check` | Read the defaults file, the config file, the environment and `--set`, and validate them together exactly as `serve` would. Exits `0` and prints `outpace config: valid (...)`, or exits `1` with the error. It doesn't check what only happens at startup, such as whether a port is free or the disk cache directory is usable. |
| `schema` | Print the property registry: path, variable, type, unit, default, `applies` (how a change over HTTP applies in this version: `now`, `reload` or `restart`), the planned `apply` class (`live`, `reload` or `restart`), and the `secret` and `local_access` flags. The [Property Reference](Property-Reference) is its Markdown output. |
| `schema --format json\|markdown` | JSON (the default) or a Markdown table. `schema` reads no config file. |


## `--version` and `--help`

```bash
outpace --version      # e.g. "outpace 1.5.1"
outpace --help
outpace play --help
```

`edge` builds report the workspace version at their source commit, which can be the upcoming
release's; see
[Releases and Versions](Releases-and-Versions#which-version-am-i-running).

## In a container

The image's entry point is `outpace` and its default command is `serve`, so arguments go after
the image name. `config show` there reports the image's own binds and data directory as
`image`:

```bash
docker run --rm ghcr.io/outpace-stream/outpace-engine:1.5.1 --version
docker run --rm -v outpace-data:/var/lib/outpace ghcr.io/outpace-stream/outpace-engine:1.5.1 \
  play acestream://0123456789abcdef0123456789abcdef01234567 > live.ts
docker run -d -p 127.0.0.1:6878:6878 -p 127.0.0.1:1935:1935 -p 8621:8621/tcp \
  -v outpace-data:/var/lib/outpace ghcr.io/outpace-stream/outpace-engine:1.5.1 broadcast my-channel
docker run --rm -v outpace-data:/var/lib/outpace ghcr.io/outpace-stream/outpace-engine:edge config show
```

## Related pages

- [Getting Started](Getting-Started)
- [Playing Streams](Playing-Streams)
- [Environment Variables](Environment-Variables)
- [Properties](Properties)
