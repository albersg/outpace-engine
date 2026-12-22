# Seeding and Peers

AceStream is peer-to-peer: everyone watching a stream also helps distribute it. By default
Outpace behaves like the original engine and is a full participant. It downloads from peers,
uploads to them, accepts inbound connections and announces itself.

## The three modes

| Mode | `OUTPACE_ENABLE_INBOUND` | `OUTPACE_ENABLE_SEEDING` | What happens |
| --- | --- | --- | --- |
| **Full participant** (default) | `1` | `1` | Listens on TCP 8621, accepts inbound peers, uploads to them and to the peers you download from, and announces to trackers and the DHT. |
| **Leecher with reciprocal upload** | `0` | `1` | No listener and no announcements. You still upload to peers you connected to. |
| **Pure leecher** | `0` | `0` | Download only. No listener, no announcements, no upload. |

To switch to pure leecher mode:

```bash
export OUTPACE_ENABLE_INBOUND=0
export OUTPACE_ENABLE_SEEDING=0
outpace serve
```

With Docker, pass `-e OUTPACE_ENABLE_INBOUND=0 -e OUTPACE_ENABLE_SEEDING=0`. The provided Compose
file reads both from `.env`.

With seeding on, Outpace tells the peers you download a live stream from about each new piece
once it is verified and stored, the same way the original engine does. Those peers then
request pieces from you on the same connection, so you upload to them as well as download.
This upload has no bandwidth cap and is not limited by `OUTPACE_MAX_UNCHOKED`, so on a busy
stream it can reach hundreds of kB/s. Your own downloads keep priority: when a peer asks for
more than your upload can keep up with, Outpace skips some of its requests rather than delay
the pieces it needs from that peer. `OUTPACE_ENABLE_SEEDING=0` disables it: no
announcements are sent and nothing is uploaded.

Why stay a full participant:

- streams you watch get healthier, which benefits everyone;
- [broadcasts](Broadcasting) and [support sources](Support-Sources-and-Operations) need it.

Why you might not:

- upload bandwidth or data caps;
- policy reasons;
- a network that can't accept inbound connections anyway (see
  [NAT and Port Mapping](NAT-and-Port-Mapping)).

An active [outbound proxy](Outbound-Proxy) also stops inbound serving from being advertised:
with `OUTPACE_PROXY_MODE=on` Outpace runs as a leecher with reciprocal upload, and after a
`fallback` switch it stops announcing itself.

Playback works in every mode.

## The peer port

- `OUTPACE_PEER_LISTEN` (default `0.0.0.0:8621`) is a **TCP** listener on all interfaces.
- Outpace announces this same port to trackers and the DHT, and peer handshakes advertise it
  as well, so whatever forwards traffic to it must use the same external port.
- There is **no UDP listener**. DHT and tracker traffic use outbound UDP from random ports, so
  allow outbound UDP and its replies, but don't forward UDP 8621.
- Outpace doesn't implement the legacy port 62062 protocol.
- The listener only runs while inbound serving is on.

## What gets seeded

Outpace keeps recently downloaded pieces of each stream so it can serve them to peers:

| Setting | Default | Effect |
| --- | --- | --- |
| `OUTPACE_CACHE_TYPE` | `memory` | Keep pieces in RAM, or on disk with `disk`. |
| `OUTPACE_SEED_RETENTION_SECS` | `45` | Live streams keep about this many seconds of pieces. Memory then follows the bitrate instead of filling the byte cap. `0` = byte cap only. |
| `OUTPACE_SEED_STORE_BYTES` | 128 MiB | Hard ceiling **per stream**. VOD always uses this cap. |
| `OUTPACE_SEED_TTL_SECS` | `300` | Safety net that frees a stream's store if nothing owns it any more. |

A stream's store is released when the stream is torn down, about 30 seconds after its last
viewer leaves.

(edge) `store.seed.max_bytes` changed with `PATCH /properties` applies to stores created afterwards
(streams and broadcasts that start later). `store.seed.retention_secs` applies to in-memory live
stream stores created afterwards; broadcasts, VODs and disk stores have no age limit.
`store.seed.ttl_secs` applies at the reaper's next sweep, and `0` pauses it. See
[What takes effect at once](Properties#what-takes-effect-at-once).

### Memory or disk

- **Memory** is fast and simple. The per-stream cost is roughly bitrate × 45 seconds: around
  30 MB for a 5 Mbit/s stream.
- **Disk** spills pieces to `OUTPACE_CACHE_DIR`, which helps on small devices. The cache is
  temporary: it is wiped at startup, and each stream's directory is removed at teardown. See
  [Configuration](Configuration#how-the-disk-cache-wipe-works) for the safety rules.

### Process memory after playback

On Linux, Outpace returns freed memory to the system in the background, so resident memory drops
back after a stream ends. On macOS memory is released more lazily. Steady growth while streams
are running is mostly the per-stream seeding store and buffers, which are bounded by the
settings above.

## Inbound limits

Each limit is checked when a peer connects:

| Setting | Default | Meaning |
| --- | --- | --- |
| `OUTPACE_MAX_INBOUND` | `64` | Total inbound connections, including ones still handshaking. Extra connections are closed at once. `0` acts as `1`. |
| `OUTPACE_MAX_INBOUND_PER_STREAM` | `16` | Connections admitted per stream. At the default, a stream's 17th connection is closed before the handshake. `0` removes the per-stream limit (the global limit still applies). |
| `OUTPACE_MAX_UNCHOKED` | `8` | How many peers per stream may download from you at once. |

(edge) The three limits (`peer.inbound.max_connections`, `peer.inbound.max_per_stream` and
`peer.inbound.max_unchoked`) can be changed with `PATCH /properties` while the daemon runs. A
connection limit applies to the next connection and never closes one already open; a new
unchoke count applies at each stream's next rechoke, within about 10 seconds.

After the handshake, an inbound serving connection closes after about 150 seconds without a
complete message from the peer, releasing its per-stream and global slots. Requests and control
messages such as keep-alives restart this interval. For a request, the interval starts after the
server finishes handling it.

### Unchoke slots

Among the peers that want data from a stream, Outpace lets the first `OUTPACE_MAX_UNCHOKED`
download, plus one rotating "optimistic" slot that moves to another peer about every 10
seconds. That gives newcomers a chance. With `0`, only the optimistic slot is used. Metadata
requests (peers asking for the descriptor) don't need a slot.

### What the limits don't do

- There is no bandwidth limit or fair-share guarantee. Use your OS or router to shape upload
  traffic.
- Peers that only ask for metadata still count against the per-stream limit, and half-open
  handshakes count against the global limit.
- Upload to the peers **you** connected to (reciprocal seeding) isn't counted against these
  inbound limits.
- An inbound peer that a live stream [adopts as a download source](#inbound-peers-as-download-sources)
  leaves these limits and takes one of that stream's `OUTPACE_MAX_ACTIVE_UPSTREAMS` slots instead.
- (edge) When a stream stops, the inbound peers it was serving are disconnected before they are
  sent any more pieces; a piece already being sent still finishes. A protocol message already
  queued (a handshake or an availability update) can still go out first. They stay connected while
  another running stream uses the same store, such as a second spelling of the same id. Before
  edge, connected peers could keep reading the pieces they already had access to until they
  disconnected.

## Inbound peers as download sources

By default Outpace only *serves* the peers that connect to it, and downloads only from peers it
dialled itself. With `OUTPACE_ADOPT_INBOUND=1` (off by default) a live stream can also download
from peers that dialled in, which matters when many peers sit behind NAT and can't be dialled.
Only TCP connections are considered; peers that connect over uTP are always served as usual.

A live stream accepts an inbound peer only once it has started sending media to its viewers,
and holds at most one adopted inbound peer at a time. While a stream is still starting, no
inbound peer can move where it starts or confirm its start: only peers Outpace dialled can.

When a peer connects for such a stream:

1. Outpace reads the live window the peer advertises in its handshake, waiting up to a second.
   This wait happens only while the stream would take a peer, so a peer that waits for
   Outpace's handshake before sending its own gets its answer up to a second later then.
2. If the stream has a free upstream slot (`OUTPACE_MAX_ACTIVE_UPSTREAMS`), no inbound peer yet,
   no upstream from the same IP address, and the peer's newest piece is at or past the stream's
   **floor**, the peer is offered to the stream. The floor is the oldest newest-piece the stream
   still accepts from any upstream: the piece it needs next, or the live edge once it has
   caught up.
3. The stream applies its usual checks. If it takes the peer, the peer becomes an upstream
   like any other. With seeding on, Outpace also tells it about each new piece and answers
   its requests on the same connection, as for every peer it downloads from.

A peer behind the floor, one the stream turns down before answering it, one whose window
doesn't arrive in time, and every peer while no live stream for that infohash would take one,
is served exactly as without the setting. At most one peer per stream waits to be taken at a
time, and a stream that doesn't take a peer within a second hands it back for serving.

Once the stream has answered a peer with its own handshake, the peer is an upstream from then
on, and is not handed back for serving. When the stream drops it, or turns it down after that
point because the live edge moved on while the handshake was being sent, the connection closes
like that of any other upstream. An adopted inbound peer never keeps a stream going on its
own: when it is the last upstream left, Outpace closes it and looks for peers it can dial, as it
does when no upstream is left.

After a stream drops or closes an adopted inbound peer, that IP address is not adopted again
for two minutes. Its next connections during that time are served exactly as without the
setting, so a peer that only came to download is not cut off on every reconnect. Outpace
remembers up to eight such addresses at a time.

The live edge Outpace follows needs two upstreams to agree once media is playing, so a single
adopted inbound peer cannot move it on its own. Private peer mode streams never adopt inbound
peers.

The decisions are logged:

```text
[inbound] <peer>: offered to live pool (window max=1209 floor=1205)
[inbound] <peer>: window max=1100 below pool floor 1205; serving
[inbound] <peer>: recently dropped by a live pool; serving
[inbound] <peer>: not adopted; serving
[ace] <peer>: inbound peer no longer eligible after activation; closing
[ace] <peer>: adopted inbound peer is the last upstream; closing it
```

## Checking that peers can reach you

Every two minutes, Outpace logs whether peers can reach it:

```text
[reachability] externally reachable: yes (2 inbound peer(s), ...)
[reachability] externally reachable: no (0 inbound peer(s) ...)
```

If you see "no" for more than 10 minutes, a hint follows that names the advertised port. See
[NAT and Port Mapping](NAT-and-Port-Mapping) and
[Troubleshooting](Troubleshooting#no-inbound-peers).

## Related pages

- [NAT and Port Mapping](NAT-and-Port-Mapping)
- [Private Peer Mode](Private-Peer-Mode): restrict peers to an allowlist.
- [Configuration](Configuration#seeding-and-inbound-peers)
