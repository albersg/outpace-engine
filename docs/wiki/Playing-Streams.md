# Playing Streams

Outpace has two HTTP interfaces for playback:

- the **native API** (`/streams/...`, `/vod/...`). It is always on, and it's the one to use for
  players, media servers and playlist tools;
- the **AceStream-compatible API** (`/ace/...`, `/server/api`). It is on by default, for apps and
  add-ons written for the original engine. Set `OUTPACE_ACE_COMPAT=0` to turn it off.

Both serve the same streams. A stream opened through one interface is shared with viewers on the
other.

Examples use `http://127.0.0.1:6878` and the placeholder id
`0123456789abcdef0123456789abcdef01234567`.

## What you can play

| Input | Native form | Notes |
| --- | --- | --- |
| Content id (40 hex characters) | `/streams/ace/<id>` or `/streams/ace/cid:<id>` | The daemon's own [broadcasts](Broadcasting#watching-a-broadcast) play directly from its store. For catalog ids, a live id that played before also starts from its [saved descriptor](Configuration#last-known-good-descriptors) when the catalog can't be reached. An entry that names the broadcaster's local engine plays the swarm it points to. See [Local engine aliases](Managed-HLS-Origins#local-engine-aliases). |
| Infohash | `/streams/ace/ih:<infohash>` | A swarm hash. The daemon's own broadcasts play directly from its store. For any other hash, the daemon uses a verified descriptor it already holds, or one returned by the catalog or an open resolver. An open resolver's answer is not stored in the catalog infohash index. Otherwise `422`. |
| Transport file (`.acelive` / `.torrent` URL) | via the compat `url=` selector or `outpace play <url>` | Fetched over HTTP(S) with a 1 MiB limit, no redirects, and private addresses refused. |
| Magnet (`magnet:?xt=urn:btih:...`) | via compat `magnet=` or `outpace play` | Reduced to its infohash, then treated like an infohash. BitTorrent v2 magnets aren't supported. |
| Local descriptor | `/streams/ace/local%3A<alias>` | [Private Peer Mode](Private-Peer-Mode) only. |
| Key name (`key:<public key>[/<label>]`) | `/streams/ace/key:<public key>~<label>` | (from v1.5.0) A name a broadcaster owns ([Key names](Broadcasting#key-names)). Resolved through the BitTorrent DHT and your [open resolvers](Resolvers#key-names), and checked against the owner's signature. Not in private peer mode. |

A bare 40-hex id on `/streams/ace/` always means a **content id**. Use `ih:<infohash>` for an
infohash; there is no silent fallback from one to the other.

Content ids are case-insensitive. Outpace lowercases them, and the bare and `cid:` forms share
one session.

A key name's `/` can't go into one URL path segment as is. Write it as `~`, or encode it as
`%2F`; both spellings, and an uppercase public key, play the same session, and status and
playlist URLs use the `~` form:

```text
/streams/ace/key:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef~my-channel
/streams/ace/key:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef%2Fmy-channel
```

In a query string (the compatibility API) the `/` can stay as it is. Labels are lowercase:
`key:…/My-Channel` is refused, not folded.

## Native live playback

| URL | Returns |
| --- | --- |
| `GET /streams/ace/<id>` | Continuous MPEG-TS (`video/mp2t`). Includes `Icy-Name` when the stream has a title. |
| `GET /streams/ace/<id>.ts` | The same, written explicitly. |
| `GET /streams/ace/<id>.m3u8` | A live HLS playlist. Segments are `/streams/ace/<id>/seg/<n>.ts`. See [HLS Output](HLS-Output). |

Opening any of these starts the stream, or joins it if it's already running. Every viewer of one
source shares a single download.

When playback starts with one usable peer, Outpace can prefetch from it while holding
output for up to one second. Connections already in progress can finish during that
time and confirm the live position or supply a fresher starting window.

Direct MPEG-TS, including [`/ace/getstream`](#acestream-compatible-api), starts with program
tables and a video access point for H.264, HEVC, and MPEG-2 video. When the program tables identify
an audio-only program, playback can start at the next audio packet that begins a PES. This also
applies when playback resumes after a transport discontinuity. If the gate reaches its
60,000-packet scan budget, it falls back to passing media through.

```bash
vlc "http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567"
mpv "http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567.m3u8"
ffmpeg -i "http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567" \
  -c copy -t 60 clip.ts
```

### Watching a stream's status

```bash
curl http://127.0.0.1:6878/streams
curl http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567/status
```

A status response looks like this:

```json
{
  "network": "ace",
  "id": "cid:0123456789abcdef0123456789abcdef01234567",
  "phase": "playing",
  "error": null,
  "reason": null,
  "idle_ms": 40,
  "stalled": false,
  "clients": 1,
  "client_list": [{"address": "192.168.1.20", "since": 1763100000, "output": "ts"}],
  "peers": 4,
  "bitrate": 2450000,
  "download_bps": 2450000,
  "upload_bps": 800000,
  "outputs": ["ts", "hls"],
  "buffer_ms": 6200,
  "uploaded": 1048576,
  "peers_served": 2,
  "recovery": {"upstream_reconnects": 0, "stale_teardowns": 0,
               "skipped_evicted_gaps": 0, "signature_rejects": 0, "active_upstreams": 4},
  "lag": {"head": 1206, "request_head": 1208, "cursor": 1203,
          "head_pieces": 3, "request_pieces": 5, "head_ms": 4500},
  "metadata": {"title": "My Channel", "bitrate": 2450000, "categories": ["other"]},
  "resolution": {"source": "catalog", "namespace": "acestream", "saved_age_s": null}
}
```

| Field | Meaning |
| --- | --- |
| `phase` | Where the stream is: `resolving`, `connecting`, `buffering`, `playing`, `failed` or `ended`. See below. |
| `error` | `{"code": ..., "message": ...}` when `phase` is `failed`, otherwise `null`. |
| `reason` | Why the stream ended (`stopped`, `idle` or `source_ended`) when `phase` is `ended`, otherwise `null`. See [After a stream ends](#after-a-stream-ends). |
| `idle_ms` | Milliseconds since the stream last sent out media, or `null` before the first media. It is updated at least every few hundred chunks, so during a fast burst it can lag by a fraction of a second. |
| `stalled` | `true` while `phase` is `playing` but no media has gone out for 10 seconds or more, for example because every upstream peer is gone. It turns `false` again when media resumes. |
| `clients` | Viewers of the stream: direct MPEG-TS players and compatibility HLS leases. Native HLS (`.m3u8`) viewers don't add to it. See [Who is watching](#who-is-watching). |
| `client_list` | One `{"address", "since", "output"}` entry per client, oldest first, at most 64. See [Who is watching](#who-is-watching). |
| `peers` | Connected upstream peers. |
| `bitrate` | Measured incoming media rate in bits per second, over about five seconds. |
| `download_bps`, `upload_bps` | Measured download and upload rates of the stream in bits per second, over the same five seconds. `download_bps` equals `bitrate`; `upload_bps` is what Outpace serves back to other peers. `0` in the short record replies. Available in `edge`. |
| `outputs` | How the stream is being watched right now, from `ts` (a direct MPEG-TS player), `hls` (native HLS fetched in the last 30 seconds, or a compatibility HLS lease on the live edge), `timeshift` (a compatibility HLS lease [replaying history](Timeshift)) and `cast` (a [cast](Casting) renderer). Empty when nothing is attached, for example a stream [started without a viewer](#starting-a-stream-without-a-viewer). VOD and HLS-as-TS playback are not live sessions and never appear. Available in `edge`. |
| `buffer_ms` | Media queued on the **server**. It isn't the player's buffer and can correctly be near zero. |
| `uploaded`, `peers_served` | What you have uploaded to other peers. |
| `recovery` | Counters for reconnects, pool rebuilds, skipped gaps and rejected pieces. Rising numbers mean a struggling swarm. |
| `lag` | How far behind the live edge the stream is, for live streams. `head_pieces` counts pieces between what Outpace needs next (`cursor`) and the live edge its peers agree on (`head`; before playback starts a single peer's claim can set it); `request_pieces` does the same for the furthest piece it may ask for (`request_head`). `head_ms` turns `head_pieces` into an estimated duration, or is `null` until one can be measured. `lag` is `null` until the stream has a live position. From v1.5.0. |
| `metadata` | Title, advertised bitrate (bits/s) and categories from the descriptor, or `null`, `null` and `[]`. |
| `resolution` | Where the stream's descriptor came from. `source` is `catalog` (the AceStream catalog, or descriptors it gave earlier), `peer` (the opt-in [raw-hash peer fallback](Configuration#discovery-trackers-and-resolution)), `resolver` (an [open resolver](Resolvers) you configured), `bundle` (a [bundle](Resolvers#bundles) you imported or listed), `broadcast` (your own broadcast), `local` (a `local:` descriptor) or `transport-url`. `namespace` is `acestream` for a content id, `btih` for an infohash, or `null`. `saved_age_s` is set when the catalog was unreachable and Outpace used the descriptor it saved for this id that many seconds ago; otherwise `null`. `resolution` is only in replies from a running session, where it is present from the start, also while the stream is still connecting or buffering. It is absent from the short record replies: while the stream resolves, while the start is still connecting before a session exists, after a failed start, and after the stream has [ended](#after-a-stream-ends). From v1.5.0. |
| `normalization` | Audio-conversion state when [live audio normalisation](HLS-Output#audio-normalisation) is on, otherwise `null`. |

#### Start phase

`phase` tells a player or app why a stream hasn't started yet, or whether it stopped:

| `phase` | Meaning |
| --- | --- |
| `resolving` | Resolving the id to its descriptor. |
| `connecting` | Descriptor known; looking for and connecting to peers. |
| `buffering` | Connected to peers; waiting for the first media. |
| `playing` | Media has started flowing out of the stream. `playing` stays set during a stall; check `stalled` and `idle_ms`. |
| `failed` | The start failed; `error` says why. A running stream also reports `failed` when [audio normalisation](HLS-Output#audio-normalisation) failed before any media went out, or once its source has ended after audio normalisation failed. |
| `ended` | The stream ended after it started; `reason` says why. See [After a stream ends](#after-a-stream-ends). |

The status route answers from the moment a playback URL is opened, before the stream exists.
While it is still `resolving` or `connecting` and no session exists yet, and for about 60 seconds after a start
`failed`, the response is a short record that carries only `network`, `id`, `phase`, `error`, `clients` (`0`),
`client_list` (`[]`) and `peers` (`0`):

```json
{
  "network": "ace",
  "id": "cid:0123456789abcdef0123456789abcdef01234567",
  "phase": "failed",
  "error": { "code": "no_peers", "message": "no peer is sharing this stream" },
  "clients": 0,
  "client_list": [],
  "peers": 0
}
```

Outpace remembers at most 64 such start attempts and ended streams in total. A new start of the
same stream replaces the old record. A start that is stopped or cancelled before the stream
exists leaves none.

#### After a stream ends

When a stream that has started stops, its status keeps answering for about 60 seconds with
the same short response, `"phase": "ended"` and a `reason`, before it returns `404`:

```json
{
  "network": "ace",
  "id": "cid:0123456789abcdef0123456789abcdef01234567",
  "phase": "ended",
  "error": null,
  "reason": "source_ended",
  "idle_ms": null,
  "stalled": false,
  "clients": 0,
  "client_list": [],
  "peers": 0
}
```

| `reason` | Meaning |
| --- | --- |
| `stopped` | Stopped with `DELETE /streams/<network>/<id>`. |
| `idle` | Torn down after its last viewer, HLS client and lease left, or a stream [started without a viewer](#starting-a-stream-without-a-viewer) that nobody joined. |
| `source_ended` | The source stopped producing media: the upstream ended, or Outpace gave up on it. Viewers that are still connected see the end of the stream. A running stream reports `ended` with this reason from the moment its source ends until it is torn down. |

If [audio normalisation](HLS-Output#audio-normalisation) had failed, the stream reports
`"phase": "failed"` with the `error` instead. A player that sees its stream end can read
`reason` to decide whether to reopen it (`idle`, `source_ended`) or not (`stopped`).

The status route never starts a stream. It returns `404` when the stream isn't running and
has no recent start attempt or end record. Use it (and `/streams`) for monitoring. **Don't poll a playback
URL as a health check**, because that starts or keeps alive a real stream.

### Who is watching

From v1.4.0, `GET /streams` and each stream's `/status` list the devices watching it in `client_list`,
next to the `clients` count:

```json
{"network": "ace", "id": "cid:0123456789abcdef0123456789abcdef01234567", "clients": 2,
 "client_list": [{"address": "192.168.1.20", "since": 1763100000},
                 {"address": "127.0.0.1", "since": 1763100042}]}
```

- `address` is the IP address the player connected from. Outpace doesn't read
  `X-Forwarded-For`: behind a reverse proxy, every viewer shows the proxy's address.
- `since` is when that viewer started, in Unix seconds.
- `output` is how that viewer watches: `ts`, `hls`, `timeshift` or `cast`, as in `outputs`
  above. A short-lived `hls` entry also appears while a native HLS stream starts. RTMP, SRT and
  broadcasts are not viewers of a stream and never appear here. Available in `edge`.
- A direct MPEG-TS player is one entry for as long as it stays connected. An
  `/ace/manifest.m3u8` HLS viewer is one entry for its playback lease, recorded from the
  request that opened it, and leaves when the lease is stopped, expires or
  [goes idle](#leases). A TV you [cast](Casting)
  to is listed under the TV's address. Native `.m3u8` viewers aren't listed.
- At most 64 entries are listed; `clients` stays exact beyond that.

Anyone who can reach the HTTP API can see these addresses. Keep `OUTPACE_BIND` on loopback or a
trusted network, as [Deployment](Deployment) recommends.

### Connected peers

`GET /streams/<network>/<id>/peers` lists the swarm peers a running live stream is connected
to, one row per peer. It's available in `edge`, not yet in a numbered release. It's a separate
route so that pollers of `/status` don't pay for it.
Like `/status`, it never starts a stream: it returns `404` when the stream isn't running and
has no recent start attempt, and an empty `peers` list while the stream is still starting.

```sh
curl http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567/peers
```

```json
{"network": "ace", "id": "cid:0123456789abcdef0123456789abcdef01234567",
 "peers": [{"address": "192.0.2.9:8621", "direction": "out", "source": "pex",
            "client": {"version": "3017100", "platform": "2"}, "distance_from_source": 2,
            "seeder": false, "am_choking": true, "am_interested": true,
            "peer_choking": false, "peer_interested": true,
            "window": {"min_piece": 1200, "max_piece": 1299}, "has_percent": 100.0,
            "download_rate": 81920, "upload_rate": 0, "downloaded": 4194304,
            "uploaded": 0, "connected_ms": 52000}]}
```

| Field | Meaning |
| --- | --- |
| `address` | The peer's IP and port. `null` in [private peer mode](Private-Peer-Mode), which never exposes peer endpoints. |
| `direction` | `out` when Outpace dialled the peer, `in` when the peer dialled Outpace and was adopted as a source (`OUTPACE_ADOPT_INBOUND`). |
| `source` | How the address was first learned: `discovery` (DHT, trackers or catalog; Outpace doesn't record which), `pex` (peer exchange), `source_announce` (announced as a source node by another peer), `warm_cache` (a peer that served this stream before), or `incoming`. `null` when Outpace has no record of it, for instance in the moment between a peer joining and its origin being recorded. |
| `client` | The AceStream `version` and `platform` codes from the peer's handshake, as decimal strings (a peer can send integers too large for a JavaScript number), or `null` when it sent none. |
| `distance_from_source` | Hops from the broadcaster in the peer's handshake (`0` is the broadcaster itself), or `null`. |
| `seeder` | `true` when the peer is the broadcaster (`distance_from_source` is `0`). A live stream has no complete copies, so this is the closest meaning. |
| `am_choking`, `am_interested` | Outpace's side: whether it still chokes the peer (it unchokes peers it serves back while seeding), and whether it asked for data (always `true` for a connected source). |
| `peer_choking`, `peer_interested` | The peer's side: whether it chokes Outpace, and whether it asked Outpace for data. |
| `window` | The range of pieces the peer advertises, kept current as the peer updates it: a full window update moves both ends, a live HAVE raises `max_piece`, and a trailing-edge frame raises `min_piece` as the peer drops old pieces. `max_piece` never moves back. |
| `has_percent` | Share of the piece range Outpace is requesting, from the next piece it outputs (`livepos.pos`) to its request head (`livepos.last`), that the peer advertises. Pieces Outpace already holds in that range still count. `null` until the stream has a position, and while the request head is behind the next piece to output. |
| `download_rate`, `upload_rate` | Bytes per second over the last few seconds, sampled once a second. A peer that just connected shows `0` until its second sample. |
| `downloaded`, `uploaded` | Piece-message payload bytes received from the peer, and written to it while seeding. |
| `connected_ms` | How long the connection has been open. |

The list covers the peers the stream downloads from. Peers that only download from Outpace
through the seeding listener are not listed; `peers_served` on `/status` counts reciprocal
serving only, as before.

(edge) Outpace only dials a `pex` or `source_announce` address from a peer at a public
address when that address is public too. A public peer can't point Outpace at loopback,
private, link-local, CGNAT or other special-purpose addresses. A peer on loopback or your
LAN can still refer other local addresses, so local and LAN setups keep working.

**Peer addresses are visible to anyone who can reach the API.** Keep `OUTPACE_BIND` on a
trusted interface (the default is loopback) if that matters to you.

### Piece window

`GET /streams/<network>/<id>/pieces` shows which pieces near the live edge a running live
stream holds, has requested, or still misses, as one character per piece. It's available in
`edge`, not yet in a numbered release. Like `/peers`, it's a separate route, it never starts a
stream, it returns `404` when the stream isn't running and has no recent start attempt, and it
returns `"window": null` while the stream is still starting. It contains no peer addresses.

```sh
curl http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567/pieces
```

```json
{"network": "ace", "id": "cid:0123456789abcdef0123456789abcdef01234567",
 "window": {"from": 1184, "to": 1215, "pos": 1200, "delivered": 1199, "head": 1214,
            "last": 1215, "live_first": 1100, "live_last": 1214, "truncated": false,
            "states": "pppppppppppppppphhhhhhrrhrrmrmmm",
            "counts": {"played": 16, "have": 7, "requested": 5, "evicted": 0, "missing": 4},
            "in_flight": [[1206, 1], [1207, 1], [1209, 2], [1210, 1], [1212, 1]],
            "age_ms": 40}}
```

| Field | Meaning |
| --- | --- |
| `from`, `to` | The first and last piece described by `states` (inclusive). `to` is the request head, or the playback cursor when that is further ahead, but at most 511 pieces past `pos`. At most 512 pieces are described. |
| `pos` | The next piece Outpace outputs, as `livepos.pos` on `/status`. Up to 16 pieces behind it are included for context, when the pieces ahead leave room. |
| `delivered` | The last piece handed to viewers, never ahead of `pos`, or `null` before the first output. |
| `head`, `last` | The corroborated live head, and the request head: the highest piece Outpace may request. |
| `live_first`, `live_last` | The range the unchoked peers advertise together, or `null` when none does. |
| `truncated` | `true` when the span from `pos` to the request head is longer than 512 pieces. The window stays anchored on `pos` and `to` stops 511 pieces past it, so the pieces between `to` and the request head are not described. With the default `OUTPACE_MAX_REASM_PIECES_AHEAD` of 512, Outpace holds no piece that far ahead, so a truncated window still shows every held and requested piece. |
| `states` | One character per piece from `from` to `to`: `p` played (behind `pos`), `h` held and waiting for output, `r` requested and not yet complete, `e` evicted (not held, not requested, and older than every unchoked peer's window, so no connected peer can serve it), `m` missing (not held and not requested yet). |
| `counts` | How many pieces of `states` are in each state. |
| `in_flight` | `[piece, peers]` for each requested piece: how many connected peers hold a request for it. `0` means the piece is selected but no connected peer holds it, a transient state. When a request times out, the stalled peer keeps counting until the piece arrives, so a piece re-requested from another peer shows `2`. |
| `age_ms` | How old the snapshot is. |

The snapshot is built by the stream's download loop only when someone asks for it, and is
reused for 250 ms, so the stream does no extra work while nobody polls this route. The loop
answers when it next publishes its statistics. When it doesn't answer within 250 ms, for example
while the session is quiet or stalled, or its peer pool isn't running because it is still
looking for peers or reconnecting, the request waits the full 250 ms and then returns the
previous snapshot with a larger `age_ms`, or `"window": null` when there was none yet. A source
that has no piece window at all returns `"window": null` at once.

### Stream log

`GET /streams/<network>/<id>/log` lists a stream's recent events: when it started and stopped
(and why), phase changes, stalls and recoveries, upstream reconnects, and peers joining and
dropping. It's available in `edge`, not yet in a numbered release. Like `/peers`, it's a
separate route, it never starts a stream, and it returns `404` when the stream isn't running and
has no recent start attempt. Entries are listed oldest first. Pass `?since=<seq>` with the
`last_seq` of your previous read to get only newer entries.

```sh
curl 'http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567/log?since=1796515100000041'
```

```json
{"network": "ace", "id": "cid:0123456789abcdef0123456789abcdef01234567",
 "capacity": 200, "running": true, "last_seq": 1796515100000044, "truncated": false,
 "entries": [
   {"seq": 1796515100000042, "at_ms": 1796515200000, "type": "stream_stalled", "idle_ms": 10400},
   {"seq": 1796515100000043, "at_ms": 1796515203000, "type": "stream_recovered"},
   {"seq": 1796515100000044, "at_ms": 1796515204000, "type": "peer_joined", "address": "192.0.2.7:8621"}]}
```

| Field | Meaning |
| --- | --- |
| `capacity` | How many entries one stream's log keeps (200): up to 150 stream events and, separately, up to 50 peer events, so a burst of peer churn never pushes out a stall or a phase change. The oldest entry of each kind is dropped first. |
| `running` | `true` while the stream's session runs; `false` for the log a stopped stream left. |
| `last_seq` | The newest entry's `seq` (`0` when there is none): pass it as `since` next time. Seqs count up from the time the engine started, in Unix microseconds, so after an engine restart every new `seq` is above every `seq` the previous run handed out, provided that the system clock was not set back in between and that the previous run logged fewer events than microseconds it ran (breaking this takes more than a million events a second). A `since` kept from before a restart is therefore below the whole new log, and you get all of it. A `since` above every `seq` the engine has handed out, as after a clock was set back, is read as `0`, with the same result. Seqs stay below 2^53, so JavaScript reads them exactly. |
| `truncated` | `true` when entries newer than `since` were already dropped by the cap, so the list has a gap. |
| `entries` | One object per event: `seq` (increasing across the whole engine, so it stays valid when a stream restarts), `at_ms` (Unix time in milliseconds), `type`, and that type's fields. |

The types and their fields are the [event feed](Event-Feed)'s: `stream_started`;
`stream_stopped` with `reason` (`stopped`, `idle`, `source_ended` or `failed`) and `error`;
`stream_phase` with `phase` and `previous`; `stream_stalled` with `idle_ms`;
`stream_recovered`; `upstream_reconnect` with `count` and `total`; `peer_joined` and
`peer_dropped` with `address` (`null` in [private peer mode](Private-Peer-Mode), as on
`/peers`); and `peers_changed` with the `joined` and `dropped` counts when more peers change at
once (more than 16 in one second).

A log is created when a stream's session starts and replaces the log of any earlier session of
the same stream. When the session stops, its log stays readable for 60 seconds and is then
freed; at most 16 stopped streams keep a log, the oldest is freed first. A start that fails before its session runs has no log; `/status`
reports its error. The log's retention is kept apart from the start record behind `/status`, so
for a moment around a stop or a restart the two can disagree: `/status` may already report a new
start while `/log` still serves the previous session's log, or the other way round. A stopped
stream's log stays readable for up to 60 seconds (within the 16-log cap) even when `/status` has
already forgotten the stream; `/log` answers `404` only when there is no log, no session and no recent start.

Every event is logged whether or not anyone is subscribed to the [event feed](Event-Feed).
Starts and stops are logged as they happen, and a stop first takes one last sample of the
session, so a peer drop just before the stop is not lost. A phase change just before the stop is
logged too, unless that last sample finds the session's statistics busy: it then compares no
phase, and the log keeps the phase it last recorded. The rest is found by
one engine task that, once a second, compares each running session with its previous sample: phase changes, a stall
(`stream_stalled` once a playing stream has produced no media for 10 seconds, so `idle_ms` is
at least 10000), a recovery, new upstream reconnects, and the peers that joined or dropped since,
including a peer that came and went within the second. The task runs only while at least one
stream runs and costs a few counter reads per stream per second.

### Starting a stream without a viewer

To start a stream before anyone plays it, for example to warm it up before you cast it or hand
its URL to a player, send a `POST` to its playback URL:

```bash
curl -X POST http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567
```

The route takes the same ids as playing the stream (a bare content id, `cid:`, `ih:`, `key:`,
with or without `.ts` or `.m3u8`) and answers within about half a second with the
[status](#watching-a-streams-status) body:

- `200` when the stream's session exists (it was already running, or it started that quickly);
  `phase` may still be `connecting` or `buffering` until media flows.
- `202` while the start is still resolving or connecting, before the session exists. Poll
  `/streams/<network>/<id>/status` to follow it.
- The same [error response](#native-error-responses) a player would get when the start fails
  quickly: `503` with `code` `capacity` when the [session cap](Configuration#limits-and-admission)
  is reached, `422` for protected or unresolvable content, `404` for an unknown network. A
  failure after the `202` shows up on the status route with `"phase": "failed"`.
- `409` with `{"error": {"code": "origin_hls"}}` when the id turns out to be an HLS origin
  rather than a swarm. Nothing is started: play it with `GET`, which redirects to the origin.

A started stream counts against the session cap like any other and does not show up as a viewer
(`clients` stays `0`). Outpace keeps it for **60 seconds** after it starts, or after the latest
`POST` for it, whichever is later. After that, the stream keeps running while a player, HLS
client or lease is attached, and stops once nobody is; a stream nobody joined stops when the
60 seconds are up and its status reports `"reason": "idle"`. Send the `POST` again to keep a
stream warm for longer; repeating it never starts a second copy, and a `POST` after the stream
was stopped starts it again.

A request from a web page on another site (an `Origin` header that doesn't match the `Host`)
is refused with `403` and `{"error": {"code": "cross_origin"}}`, so a page you happen to open
can't start streams on your engine. Clients such as curl, apps and the dashboard's proxy send no
`Origin` and are unaffected.

### Stopping a stream

Closing the player is enough. When no viewer, HLS client or lease is left, the stream is torn
down after a 30-second grace period, which lets a player reconnect without starting over.

To stop a stream immediately for **everyone** watching it:

```bash
curl -X DELETE http://127.0.0.1:6878/streams/ace/0123456789abcdef0123456789abcdef01234567
```

This returns `204`, or `404` if the stream wasn't running.

### Native error responses

| Status | Meaning |
| --- | --- |
| `400` | A malformed `cid:` or `ih:` selector. |
| `404` | Unknown network, invalid id, or a start that failed (see the `code`). For a segment: not produced yet, or already outside the window. |
| `422` | The input couldn't be turned into a playable descriptor, for example an infohash with no verified descriptor, or protected content. |
| `503` + `Retry-After: 1` | HLS not ready within the startup timeout, the [session cap](Configuration#limits-and-admission) reached, or audio conversion temporarily unavailable. |
| `507` | A VOD that doesn't fit on the cache disk (code `no_space`). |

When a stream can't be **started**, the playback routes (`/streams/<network>/<id>`, `.ts`,
`.m3u8`) and the VOD routes (`/vod/...`) answer with `Content-Type: application/json` and a
stable error code:

```json
{ "error": { "code": "unresolvable", "message": "..." } }
```

The same `error` object appears on the status route while `phase` is `failed`, but only for
live starts on a known network. A VOD failure or an unknown network leaves no start record, so
the status route answers `404`: read the `error` from the start response itself. Key off
`code`; `message` is human-readable text and can change.

| `code` | Status | Meaning |
| --- | --- | --- |
| `not_found` | `404` | Unknown network, or the start was refused. |
| `no_peers` | `404` (`502` for VOD) | Nobody is sharing the stream right now: no metadata peer answered, or initial discovery found no peer. |
| `network` | `404` (`502` for VOD); `422` for an `ih:` infohash | The catalog couldn't be reached, and no [saved descriptor](Configuration#last-known-good-descriptors) could stand in. Check the network, VPN and firewall. |
| `unresolvable` | `422` (`502` for public VOD) | The id has no verified descriptor. `message` explains why and what to try instead. |
| `protected` | `422` | Encrypted or invalid-protection content, which Outpace doesn't play. |
| `capacity` | `503` + `Retry-After: 1` (`404` when the catalog resolver is saturated) | The [session cap](Configuration#limits-and-admission), the catalog resolver or audio conversion is at capacity. Retry later. |
| `no_space` | `507` | VOD only, with the disk cache: the file doesn't fit in the free space on the cache disk, or the disk filled during the download. `message` gives the required and available sizes. See [VOD free-space check](Configuration#vod-free-space-check). |
| `internal` | `404` (`502` for VOD; see below for audio normalisation) | Any other failure. The daemon log shows how far the start got. |

The VOD routes also refuse a file selector (see [Multi-file VOD](#multi-file-vod)) or a segment
size with the same JSON body and one of these codes:

| `code` | Status | Meaning |
| --- | --- | --- |
| `file_index_required` | `400` | The content is a multi-file torrent and the request has no `index`. |
| `invalid_file_index` | `400` | `index` isn't one plain non-negative decimal number, or appears twice. |
| `file_index_out_of_range` | `404` | `index` is past the last file (a single-file VOD has only file `0`). |
| `padding_file` | `404` | `index` names a padding entry, which isn't content. |
| `invalid_segment_packets` | `400` | `segment_packets` in a segment URL isn't one plain decimal number that `stream.hls.segment_packets` could hold (at least `3`), or appears twice. |

When [live audio normalisation](HLS-Output#audio-normalisation) fails before a continuous
MPEG-TS stream (`/streams/<network>/<id>` or `.ts`) is ready, so before any response headers are
sent, the response uses the same JSON body: `capacity` with `503` + `Retry-After: 1` when audio
conversion is at capacity, otherwise `internal` with:

- `422`: the audio can't be converted.
- `504`: conversion didn't become ready within the startup timeout, or its output stalled.
- `410`: the stream itself was stopped or cancelled while the request waited.
- `502`: conversion failed, or stopped or closed on its own before it was ready.

A failure after that point ends the `200` response body early instead.

The [compatibility API](#acestream-compatible-api) keeps its own error format.

## Live and VOD

Most AceStream content is **live**: a continuous signed stream with no fixed length. Outpace
follows the live edge and keeps only a short window.

**VOD** content is a file with a fixed length and per-piece hashes. Outpace verifies
every piece before sending it:

| URL | Returns |
| --- | --- |
| `GET /vod/ace/cid:<id>` | The whole file, with `Content-Length` and `Accept-Ranges: bytes`. Single byte ranges (`206`) work, so players can seek. An unsatisfiable range gives `416`. |
| `GET /vod/ace/cid:<id>/manifest.m3u8` | A static HLS playlist for the file. |
| `GET /vod/ace/cid:<id>/seg/<n>.ts` | One verified HLS segment. The playlist lists these as relative `./seg/<n>.ts?segment_packets=<p>` URLs. |

Each route also takes `?index=<n>` to pick one file of a multi-file torrent; see
[Multi-file VOD](#multi-file-vod).

`segment_packets` in a segment URL is the segment size, in 188-byte TS packets, that the playlist
was made with. A player that started before
[`stream.hls.segment_packets`](Properties#what-takes-effect-at-once) changed therefore keeps
getting the segments its playlist lists, even after a long pause. Use the URLs as the
playlist gives them. A segment URL without the parameter still works: it uses the size the VOD was
opened with, or the current one if the VOD was opened again since.

For a VOD using automatic peer discovery, Outpace reuses discovered peers across range reads.
If they cannot supply a piece during playback or a seek, Outpace looks for peers once more and
tries to resume from that piece. Verified pieces stay in the cache.

A paused VOD response still allows another request to read cached bytes or fetch a disjoint
range. Requests for the same in-progress pieces share the download.

```bash
mpv "http://127.0.0.1:6878/vod/ace/cid:0123456789abcdef0123456789abcdef01234567"
outpace play --vod acestream://0123456789abcdef0123456789abcdef01234567 > movie.mp4
```

With `OUTPACE_CACHE_TYPE=disk`, a VOD start checks the free space on the cache disk first and
answers `507` with the `no_space` code if the file won't fit (see
[VOD free-space check](Configuration#vod-free-space-check)):

```json
{ "error": { "code": "no_space", "message": "not enough free disk space: 356 MiB required, 300 MiB available" } }
```

If the disk fills during a download anyway, the response ends early and the next request for
that VOD gets the same `507` `no_space` error. The memory cache writes nothing to disk and skips
the check.

VOD isn't available through the compatibility API.

### Multi-file VOD

A torrent metainfo descriptor (exported metainfo or the original disk envelope) can list
several files. The native VOD routes and `outpace play --vod` play **one selected file** of it,
named by `index`: the zero-based position in the descriptor's raw `info.files` list, counting
padding entries. A multi-file torrent is never served as one combined file, so a request
without `index` gets `400` `file_index_required`.

```bash
curl -o episode.mkv "http://127.0.0.1:6878/vod/ace/cid:0123456789abcdef0123456789abcdef01234567?index=2"
mpv "http://127.0.0.1:6878/vod/ace/cid:0123456789abcdef0123456789abcdef01234567/manifest.m3u8?index=2"
```

- Lengths, `206` ranges and `416` are relative to the selected file. Its HLS playlist carries
  the same `index=<n>` into every segment URL.
- Only the pieces covering the requested bytes are downloaded and verified. A piece shared by
  two neighbouring files is downloaded once and reused from the cache. A range that needs to
  download pieces can delay later requests for other files in the same torrent.
- [Private Peer Mode](Private-Peer-Mode) accepts single-file VOD descriptors for local aliases.
- A single-file VOD keeps working without `index`; `index=0` names its only file.
- Padding entries and indexes past the end are refused. A zero-length file answers like any
  empty VOD: an empty `200` and a playlist with no segments.
- With the disk cache, the [free-space check](Configuration#vod-free-space-check) runs for the
  selected file, not for the whole torrent.
- The compatibility API, `get_media_files` and live playback don't select files. They keep
  refusing a non-default index and don't report multi-file sizes.
- The original engine reported the same raw file indexes for synthetic torrent metadata.
  Multi-file playback interoperability with it remains unverified.

VOD HLS segments use byte-based cuts and approximate durations. They are not keyframe-aligned,
and PCR-based media-time seeking (#128) remains conditional on a demonstrated player failure.
Byte-range seeking in the direct `/vod` file response is a separate supported feature; it does
not establish precise HLS seeking. See [Releases and Versions](Releases-and-Versions#deferred-scope).

## Command-line playback

`outpace play` streams to standard output without a server. Progress and errors go to standard
error, so piping is safe:

```bash
outpace play acestream://0123456789abcdef0123456789abcdef01234567 | vlc -
outpace play "acestream:?content_id=0123456789abcdef0123456789abcdef01234567" > live.ts
outpace play https://example.com/channel.acelive | mpv -
outpace play --peer 192.0.2.10:8621 acestream://0123456789abcdef0123456789abcdef01234567 > live.ts
outpace play key:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/my-channel | mpv -
```

- `--vod` downloads and verifies a VOD file. Add `index=<n>` to the URI for one file of a
  multi-file torrent.
- `--peer IP:PORT` adds a bootstrap peer. You can repeat it.
- A `key:` name is looked up in the DHT (and your open resolvers); with `--peer`, the
  descriptor is fetched from those peers.
- Infohash and magnet inputs need a verified descriptor from the catalog. A one-shot process
  has no local history, so they fail if the catalog can't help.

## AceStream-compatible API

It is on by default. Turn it off with `OUTPACE_ACE_COMPAT=0` and restart (from edge,
`PATCH /properties` with `compat.enabled` switches it without a restart; see
[Properties](Properties#changing-properties-over-http)). With it off, `/ace/getstream`,
`/ace/manifest.m3u8`, `/server/api` and `/webui/api/service` return `404`, so no session can start. A session
started before it was turned off over `PATCH` keeps playing.

### Direct playback

```text
http://127.0.0.1:6878/ace/getstream?id=0123456789abcdef0123456789abcdef01234567
http://127.0.0.1:6878/ace/manifest.m3u8?id=0123456789abcdef0123456789abcdef01234567
```

- `getstream` without `format` (or with `format=`) returns MPEG-TS directly.
- `manifest.m3u8` redirects (`302`) to a stable, tokenised HLS playlist.

Selectors are tried in this order: `content_id`, `infohash`, `id` (an alias for `content_id`),
`url`, `magnet`. A [key name](#what-you-can-play) is accepted in `content_id`, `infohash` or `id`
(from v1.5.0), and takes precedence there. URL-encode `url=` and `magnet=` values.

### Direct TS startup

Set `OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS` to make a direct `GET /ace/getstream` for raw swarm TS
wait until the viewer's first output chunk is ready before sending `200`. The timer starts
after Outpace opens or joins the stream. If the timeout expires or the source ends before it
emits a chunk, Outpace returns `503` with `Retry-After: 1`. Stopping the session during the wait
returns `410`. Other viewers keep their subscriptions if this request times out.

The default of `0` sends headers as soon as the subscription opens. Choose a timeout shorter
than your client's or reverse proxy's response-header timeout, allowing time for descriptor
resolution and peer discovery before the subscription opens. The option applies to direct
GET playback of raw live TS. HEAD, JSON leases, HLS, and audio-normalized streams use their
existing startup behavior.

### Audio language

From v1.4.0, both routes accept `preferred_audio_language=<code>`, a three-letter ISO 639-2 code
such as `rus` (case-insensitive). An invalid value is ignored.

- **MPEG-TS** (`getstream`, including the `playback_url` of a `format=json` session) still sends
  every audio track. Outpace moves the matching track to the front of the stream's track list
  for that viewer only, so players that start the first audio track, such as VLC and mpv, start
  that one. You can still switch tracks in the player. Without a match nothing changes.
- **HLS** (`manifest.m3u8`) can only pick among the tracks HLS would play. If the stream has
  AAC audio, only an AAC track in that language replaces the default first AAC track: with
  English AAC and Russian AC-3, `rus` still plays English. If the stream has no AAC, a matching
  track is played on its own, and without a match every track passes through as before. See
  [HLS Output](HLS-Output#choosing-an-audio-language) for the rules and limits.
- Viewers asking for different languages share one download.
- With [audio normalisation](HLS-Output#audio-normalisation) on, the converted track wins and
  the parameter is ignored (for MPEG-TS, only with `OUTPACE_LIVE_AUDIO_NORMALIZE`).

### JSON sessions

Many apps ask for `format=json`, then use the URLs they get back:

```bash
curl "http://127.0.0.1:6878/ace/getstream?content_id=0123456789abcdef0123456789abcdef01234567&format=json"
```

```json
{"response": {
   "playback_url": "http://127.0.0.1:6878/ace/r/.../...",
   "stat_url": "http://127.0.0.1:6878/ace/stat/.../...",
   "command_url": "http://127.0.0.1:6878/ace/cmd/.../...",
   "infohash": "...", "playback_session_id": "...",
   "is_live": 1, "is_encrypted": 0, "metadata": {...}},
 "error": null}
```

- Open `playback_url` to play. Read `stat_url` for statistics: `speed_down` and `speed_up` are
  in KiB/s.
- Stop with `command_url?method=stop`.
- Always check **both** the HTTP status and the JSON `error` field. Most errors come back as HTTP
  `200` with `response: null`.
- If opening `playback_url` fails, the response is plain text (for example `502` with
  `stream start failed`). Send `Accept: application/json` to get the cause as JSON instead, with
  the same status code:

  ```json
  {"error": {"code": "no_peers", "message": "no peer is sharing this stream", "category": "NoPeers"}}
  ```

  `code` is one of the [native error codes](#native-error-responses). `category` is the
  compatibility layer's own, finer name for the failure (such as `Backend`, `NoPeers`, `Network`,
  `ResolverBusy`, `Unresolvable` or `CapacityExhausted`). A `503` keeps `Retry-After: 1`.
- Treat the returned URLs as opaque. Don't build URLs from `infohash` or `playback_session_id`.
- A TS `format=json` request doesn't start the stream by itself. Opening `playback_url` starts
  it, and so does the first read of `stat_url`. `status` is `prebuf` while the stream starts and
  `dl` once it runs, so apps that wait for `dl` before opening `playback_url` work. If the stream
  turns out to be an HLS origin, `stat_url` reports `dl` and `playback_url` redirects to it. If the
  start fails, `stat_url` answers with `response: null` and an `error`, and later reads don't try
  again: make a new `format=json` request to retry. The hold that
  reading `stat_url` places on the stream ends when you open `playback_url` (from then on your
  playback keeps the stream running), when you stop it with `command_url`, when the session expires
  or is evicted, or when nothing reads `stat_url` for 60 seconds. Only in that last case does
  reading `stat_url` again start the stream again; once playback has opened, it doesn't. When the
  hold ends and nobody else is watching, the stream stops after the usual idle delay. An HLS `format=json` request starts the stream straight away.

### Control API

`/server/api?method=...` and `/webui/api/service?method=...` answer
`{"result": ..., "error": ...}`:

| Method | Returns |
| --- | --- |
| `get_version` | Outpace's version (not an AceStream engine version). |
| `get_status` | `dl` when any stream is active, otherwise `idle`, plus session counts. |
| `get_network_connection_status` | Registered networks. Not a real connectivity test. |
| `analyze_content` | Whether an id is live and whether it's encrypted, without joining the swarm. |
| `get_content_id` | Echoes the content id you passed. It can't look one up from an infohash. |
| `get_media_files` | One synthetic file entry. Live entries report `mime: video/mp2t`. |

### Leases

Each `format=json` or HLS request creates a **lease**:

- A lease expires **six hours** after it is created. Using it doesn't extend it.
- From v1.5.1, an HLS lease (from `/ace/manifest.m3u8`) also ends after **60 seconds** with no request for
  its playlist or segments, no read of its `stat_url`, no `timeshift_status`, `timeshift_seek` or
  `timeshift_live` command, and no playlist request still being answered. Players reload the
  playlist every few seconds, so this only ends a lease whose player has stopped or stayed
  paused, which most players do without calling `method=stop`. After that, its playlist and
  segment URLs answer `404`, and its `stat_url` and `command_url` answer `200` with
  `"error": "invalid or expired playback session"`. Request `/ace/manifest.m3u8` again to
  resume. An app that pauses for longer can keep its lease by reading `stat_url`.
- At most 4096 leases are kept; the oldest go first.
- `method=stop` ends that lease only. Other viewers keep playing.
- Leases live in memory, so a restart invalidates them. The app has to request new URLs.

Once no lease or viewer holds a stream, it is torn down after the usual 30-second grace period.

### What the compatibility API doesn't do

There is no premium or encrypted content, no accounts, no web UI (a separate
[Dashboard](Dashboard) is upcoming) or remote control, no general channel lists or EPG, no file
selection beyond the single file (`_idx=0`), no seeking in the original engine's sense, and no VOD. Outpace adds its own [timeshift](Timeshift) commands
instead.

[Stream-name search](Stream-Search) is a separate, default-off AceStream services adapter. Enabling `OUTPACE_ACE_COMPAT` alone does not add search, and
`get_content_id` still does not convert an infohash to a content ID. Select results using
explicit `/streams/ace/ih:<infohash>` or compatibility `infohash=` playback selectors.

### Behind a proxy

The compatibility API builds returned URLs from `http://` plus the request's `Host` header. It
ignores `X-Forwarded-*` and `Forwarded`, and it never returns HTTPS. If clients reach Outpace
through TLS termination or a sub-path, the returned URLs won't work. See
[Deployment](Deployment#behind-a-reverse-proxy).

## Known clients

| Client | How it connects | Status |
| --- | --- | --- |
| VLC | Native URL or `/ace/getstream?id=` | Used in the documented examples. |
| mpv, ffmpeg, ffplay | Native TS or HLS URL | Plain HTTP TS/HLS consumers. Expected to work, but not separately tested. |
| [Jellyfin](Jellyfin) | Native URL in an M3U tuner playlist | Tested with Jellyfin 12.4 and Outpace 1.3.0: TS and HLS channels play. Prefer TS. |
| [Dispatcharr](Dispatcharr) | Native URL as a stream or in an M3U account | Tested with Dispatcharr 0.34.1 and Outpace 1.3.0: TS and HLS play through its proxy with the Proxy and FFmpeg profiles. |
| acexy | Compat JSON handshake, `playback_url`, stop command | Covered by local compatibility tests. |
| Acestream-Manager | Compat health check, stats, TS/HLS proxy | Covered by local compatibility tests (search excluded). |
| Apps built on the public AceStream Android SDK | Compat `/ace/*` and `/server/api` | SDK request quirks are handled: duplicated selectors, `stream_id=-1`, `api_version=2`. |
| [Outpace for Android](Android-App) | Native URLs, `/status`, `/streams` | The companion app; hands the native URL to the player you pick. |
| [Kodi](Kodi) with PVR IPTV Simple Client, or a direct URL | Native TS or HLS URL, or `/ace/getstream?id=` | Tested with Kodi 21.2 (headless) and Outpace 1.3.0: plays. |
| [Kodi](Kodi) with the Horus add-on | Compat `format=json` handshake and `stat_url` | Tested in Kodi with Horus 1.3.2 and Outpace 1.3.0, which played only a running stream. Cold starts now work: the first `stat_url` read starts the stream (checked with Horus's client code, not yet in Kodi). |
| Other Kodi add-ons using `/ace/getstream` | Compat API | Not tested. |

"Tested" means the client was run against a local Outpace build with live public streams;
the linked page says exactly what was checked. "Covered by local tests" means the client's
requests were reproduced offline. It doesn't
guarantee playback quality with every stream. For a playlist entry, prefer the plain native
URL; it needs no handshake.

## Related pages

- [HLS Output](HLS-Output): segment and startup settings, audio, end of stream.
- [Timeshift](Timeshift): rewinding compatibility HLS viewers.
- [Managed HLS Origins](Managed-HLS-Origins): descriptors that point at an HLS server.
- [Troubleshooting](Troubleshooting): slow starts, stalls and errors.
