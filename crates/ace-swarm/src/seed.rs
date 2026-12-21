//! Serving peers: a pure unchoke policy (`Choker`) and the `SeederSession` serve loop.
pub(crate) mod protocol;
#[cfg(test)]
mod protocol_tests;
#[cfg(test)]
mod test_support;
use crate::store::PieceStore;
use ace_peer::session::PeerSession;
use ace_peer::Result;
use ace_wire::bencode::Bencode;
use ace_wire::extended::{ExtendedHandshake, LivePosition, OutgoingExtendedHandshake};
use ace_wire::identity::Identity;
use ace_wire::live_codec::{live_bitfield, live_have, live_trailing_edge_frame};
use ace_wire::message::PeerMessage;
use protocol::{prepare_reply, ServeProfile};
use std::collections::HashMap as StdHashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::sync::Mutex;

/// Detailed per-session seeding logs (`diagnostics.seed_debug`, `OUTPACE_SEED_DEBUG`). Off
/// until the engine installs its property; each seeding session reads it once as it starts.
static SEED_DEBUG: AtomicBool = AtomicBool::new(false);

/// Turn detailed seeding logs on or off for seeding sessions that start afterwards.
pub fn set_seed_debug(enabled: bool) {
    SEED_DEBUG.store(enabled, Ordering::Relaxed);
}

/// Whether detailed seeding logs are on now.
pub fn seed_debug() -> bool {
    SEED_DEBUG.load(Ordering::Relaxed)
}

/// How often a serve loop re-checks the shared store for newly completed pieces to advertise as
/// id=4 live-HAVEs. Live pieces complete on the order of ~1 s apart, so a sub-second poll keeps a
/// connected consumer's request frontier advancing without meaningful latency; each check is a
/// cheap locked `have_pieces()` read.
const LIVE_EDGE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

/// Allow the usual two-minute BitTorrent keep-alive interval plus scheduling slack.
const INBOUND_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(150);

pub struct SeederSession;

impl SeederSession {
    /// Serve one already-connected peer from `store`/`metadata`: send our signed extended handshake
    /// advertising the store's current live window (`mi`) — **required** before a real leech
    /// client (including our own `AceProvider`, which waits for this as the peer's first
    /// message) will proceed at all — then advertise held pieces with Acestream's live
    /// bitfield, then answer each available Acestream chunk-request (id=6
    /// `[stream u32][piece u32][chunk u16]`) with a `Piece` built from the store. Requests for
    /// unavailable chunks are left unanswered, matching the legacy engine's retry behavior.
    /// Unchoking is
    /// gated by `coordinator` when `Some` — the peer is unchoked/choked as the coordinator's
    /// `max_unchoked` policy flips its watch, so a choked peer's chunk-requests are dropped
    /// (`Unknown { id: 6, .. }` requires `unchoked`). When `coordinator` is `None`, falls back to
    /// legacy behavior: unchoke inline on the peer's first `Interested` and never choke again.
    /// `piece_header` is the fallback 8-byte per-piece timestamp header used only when the store
    /// has no header for that piece (note 33). Returns on close.
    ///
    /// With a coordinator, the connection is tracked for
    /// [`ServeCoordinator::served_peers`] (address, client, interest, choke state and sent media
    /// bytes). Reciprocal serving in `live_session` shares reply preparation but retains its own
    /// connection loops and counters.
    #[allow(clippy::too_many_arguments)]
    pub async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
        session: &mut PeerSession<S>,
        store: Option<Arc<Mutex<PieceStore>>>,
        metadata: Option<Arc<Vec<u8>>>,
        piece_header: [u8; 8],
        identity: &Identity,
        peer_ip: [u8; 4],
        coordinator: Option<Arc<ServeCoordinator>>,
    ) -> Result<()> {
        Self::serve_with_start(
            session,
            store,
            metadata,
            None,
            piece_header,
            identity,
            peer_ip,
            coordinator,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn serve_with_start<S: AsyncRead + AsyncWrite + Unpin>(
        session: &mut PeerSession<S>,
        store: Option<Arc<Mutex<PieceStore>>>,
        metadata: Option<Arc<Vec<u8>>>,
        broadcast_start: Option<u64>,
        piece_header: [u8; 8],
        identity: &Identity,
        peer_ip: [u8; 4],
        coordinator: Option<Arc<ServeCoordinator>>,
    ) -> Result<()> {
        let debug = seed_debug();
        // Advertise our identity + current live window using the profile observed from an
        // official local source node (note 32). SeederSession backs the standalone inbound
        // listener (S2) today; S1's reciprocal path retains its own connection loop.
        let complete_window = if let Some(store) = &store {
            let pieces = store.lock().await.have_pieces();
            piece_window(&pieces)
        } else {
            None
        };
        // A resumed broadcaster can tell peers where to start while its store is empty.
        // Availability still comes from the bitfield and subsequent HAVEs.
        let window = complete_window.or(broadcast_start.map(|start| (start, start)));
        let (min, max) = window.unwrap_or((0, 0));
        if debug {
            crate::alog!(
                "[seed-session] peer={}.{}.{}.{} advertise window min={min} max={max} position={max} distance=-1",
                peer_ip[0], peer_ip[1], peer_ip[2], peer_ip[3]
            );
        }
        let hs = OutgoingExtendedHandshake {
            ace_metadata_version: 1,
            ut_metadata_id: 2,
            mi: Some(LivePosition {
                min_piece: min as i64,
                max_piece: max as i64,
                position: max as i64,
                distance_from_source: -1,
            }),
            node: crate::engine_profile::node_fields(),
            peer_ip: Some(peer_ip),
            metadata_size: metadata.as_ref().map(|m| m.len() as i64),
        };
        session
            .send_signed_extended_handshake(&hs, identity)
            .await?;

        // Coordinator-gated (S2 multi-peer) unchoke, or legacy inline unchoke when absent.
        let mut coord_rx = coordinator.as_ref().map(|c| c.join());
        let peer_id = coord_rx.as_ref().map(|(id, _)| *id);
        // Deregister on every exit path (error, close, drop).
        struct LeaveGuard(Option<(Arc<ServeCoordinator>, u64)>);
        impl Drop for LeaveGuard {
            fn drop(&mut self) {
                if let Some((c, id)) = self.0.take() {
                    c.leave(id);
                }
            }
        }
        let _leave = LeaveGuard(match (&coordinator, peer_id) {
            (Some(c), Some(id)) => Some((c.clone(), id)),
            _ => None,
        });
        // Sent media bytes, for the coordinator's served-peer list: one relaxed add per reply.
        let uploaded = match (&coordinator, peer_id) {
            (Some(c), Some(id)) => Some(c.track(id, peer_ip)),
            _ => None,
        };
        let mut unchoked = false;
        let mut advertised_bitfields = false;
        // BEP-10 ids are directional: requests arrive on the id 2 we advertised, but replies go
        // out on the id the peer advertised for `ut_metadata`. A later handshake that omits the
        // mapping keeps the current one; an explicit 0 disables it.
        let mut peer_ut_metadata_id: Option<u8> = None;
        let mut advertised_window = AdvertisedWindow {
            min: window.map(|(min, _)| min),
            // The bitfield seeds the highest complete piece we advertised. A handshake
            // with only a starting cursor must leave room for that piece's first HAVE.
            max: None,
        };
        // Poll the shared store for pieces that complete after connect: the serve loop is otherwise
        // purely reactive to inbound frames, so without this a growing broadcast/reseed store would
        // never be advertised past the connect-time window.
        let mut live_edge_poll = tokio::time::interval(LIVE_EDGE_POLL_INTERVAL);
        live_edge_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Persist across reads cancelled by the poll or a coordinator change. Start the window
        // on the first tick after bootstrap or message handling, keeping clock reads off the
        // request path.
        let mut idle_deadline = None;
        loop {
            let msg = if let Some((_, rx)) = coord_rx.as_mut() {
                tokio::select! {
                    m = session.read_message() => Some(m?),
                    _ = live_edge_poll.tick() => None,
                    changed = rx.changed() => {
                        // Sender dropped (entry/coordinator gone) → end the session cleanly.
                        if changed.is_err() {
                            return Ok(());
                        }
                        let want = *rx.borrow();
                        if want != unchoked {
                            unchoked = want;
                            session
                                .send(&if want { PeerMessage::Unchoke } else { PeerMessage::Choke })
                                .await?;
                            if debug {
                                crate::alog!(
                                    "[seed-session] -> {}",
                                    if want { "Unchoke" } else { "Choke" }
                                );
                            }
                        }
                        continue;
                    }
                }
            } else {
                tokio::select! {
                    m = session.read_message() => Some(m?),
                    _ = live_edge_poll.tick() => None,
                }
            };
            let Some(msg) = msg else {
                let now = tokio::time::Instant::now();
                if now >= *idle_deadline.get_or_insert_with(|| now + INBOUND_IDLE_TIMEOUT) {
                    return Ok(());
                }
                advance_live_edge(
                    session,
                    &store,
                    advertised_bitfields,
                    &mut advertised_window,
                    debug,
                )
                .await?;
                continue;
            };
            idle_deadline = None;
            // A closed coordinator (its last seed lease dropped) ends the session before any
            // further reply; `select!` may pick a ready message over the closed watch.
            if coord_rx
                .as_ref()
                .is_some_and(|(_, rx)| rx.has_changed().is_err())
            {
                return Ok(());
            }
            if debug {
                crate::alog!("[seed-session] <- {}", seed_message_summary(&msg));
            }
            match msg {
                PeerMessage::Extended { ext_id: 0, payload } => {
                    let handshake = ExtendedHandshake::parse(&payload).ok();
                    if let Some(id) = handshake.as_ref().and_then(|eh| eh.ut_metadata_id()) {
                        peer_ut_metadata_id = u8::try_from(id).ok().filter(|&id| id != 0);
                    }
                    if let (Some(eh), Some(c), Some(id)) = (&handshake, &coordinator, peer_id) {
                        c.set_client(
                            id,
                            crate::live_session::PeerClient {
                                version: eh.raw.get(b"v").and_then(Bencode::as_int),
                                platform: eh.raw.get(b"platform").and_then(Bencode::as_int),
                            },
                        );
                    }
                    if !advertised_bitfields {
                        if let Some(store) = &store {
                            // Seed the live edge from the very snapshot the bitfield advertises,
                            // so a piece that completes between here and the first poll still
                            // gets a HAVE.
                            if let Some((min, max)) =
                                advertise_live_bitfields(session, store, debug).await?
                            {
                                advertised_window.max = Some(max);
                                advertised_window.advance_min(session, min, debug).await?;
                            }
                        }
                        advertised_bitfields = true;
                    }
                }
                PeerMessage::Extended { ext_id: 2, payload } => {
                    if let (Some(metadata), Some(reply_id)) = (&metadata, peer_ut_metadata_id) {
                        if let Some(ace_wire::ut_metadata::MetadataMessage::Request { piece }) =
                            ace_wire::ut_metadata::MetadataMessage::parse(&payload)
                        {
                            // A negative or out-of-range index is not a request for piece 0.
                            let Some(start) = usize::try_from(piece)
                                .ok()
                                .and_then(|i| {
                                    i.checked_mul(ace_wire::ut_metadata::METADATA_BLOCK_LEN)
                                })
                                .filter(|&start| start < metadata.len())
                            else {
                                continue;
                            };
                            let end = start
                                + (metadata.len() - start)
                                    .min(ace_wire::ut_metadata::METADATA_BLOCK_LEN);
                            let payload = ace_wire::ut_metadata::data_piece(
                                piece,
                                metadata.len() as i64,
                                &metadata[start..end],
                            );
                            session
                                .send(&PeerMessage::Extended {
                                    ext_id: reply_id,
                                    payload,
                                })
                                .await?;
                        }
                    }
                }
                PeerMessage::Interested => match (&coordinator, peer_id) {
                    (Some(c), Some(id)) => c.set_interested(id, true),
                    _ => {
                        if !unchoked {
                            session.send(&PeerMessage::Unchoke).await?;
                            unchoked = true;
                            if debug {
                                crate::alog!("[seed-session] -> Unchoke");
                            }
                        }
                    }
                },
                PeerMessage::NotInterested => {
                    if let (Some(c), Some(id)) = (&coordinator, peer_id) {
                        c.set_interested(id, false);
                    }
                }
                request @ (PeerMessage::Unknown { id: 6, .. } | PeerMessage::Request { .. })
                    if unchoked =>
                {
                    if let Some(reply) = prepare_reply(
                        &request,
                        store.as_ref(),
                        ServeProfile::Inbound {
                            fallback_header: piece_header,
                        },
                    )
                    .await
                    {
                        // The lease may have dropped while the reply was prepared (the store
                        // lock or a disk read): send nothing once the coordinator closed.
                        if coord_rx
                            .as_ref()
                            .is_some_and(|(_, rx)| rx.has_changed().is_err())
                        {
                            return Ok(());
                        }
                        session.send(&reply.message).await?;
                        if let Some(uploaded) = &uploaded {
                            uploaded.fetch_add(reply.media_bytes as u64, Ordering::Relaxed);
                        }
                        if debug && matches!(request, PeerMessage::Unknown { id: 6, .. }) {
                            if let PeerMessage::Piece {
                                index: stream,
                                begin: piece,
                                block,
                            } = &reply.message
                            {
                                let chunk = u16::from_be_bytes([block[8], block[9]]);
                                crate::alog!(
                                    "[seed-session] -> Piece stream={stream} piece={piece} chunk={chunk} bytes={}",
                                    reply.media_bytes
                                );
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

/// Advertise every complete piece held right now with Acestream's live bitfield (id=5).
/// Returns the bounds of that snapshot so subsequent updates can pick up where it left off.
async fn advertise_live_bitfields<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    store: &Arc<Mutex<PieceStore>>,
    debug: bool,
) -> Result<Option<(u64, u64)>> {
    let pieces = store.lock().await.have_pieces();
    if debug && !pieces.is_empty() {
        crate::alog!(
            "[seed-session] -> live Bitfield for {} complete piece(s)",
            pieces.len()
        );
    }
    let window = piece_window(&pieces);
    let mut ranges = pieces.into_iter().peekable();
    while let Some(first) = ranges.next() {
        let mut last = first;
        while matches!(ranges.peek(), Some(next) if *next == last + 1) {
            last = ranges.next().expect("peeked");
        }
        let count = (last - first + 1).min(u32::MAX as u64) as u32;
        session.send(&live_bitfield(first as u32, count)).await?;
    }
    Ok(window)
}

struct AdvertisedWindow {
    min: Option<u64>,
    max: Option<u64>,
}

impl AdvertisedWindow {
    async fn advance_min<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        session: &mut PeerSession<S>,
        min: u64,
        debug: bool,
    ) -> Result<()> {
        if let Some(previous) = self.min {
            if min <= previous {
                return Ok(());
            }
            if let Some(frame) = live_trailing_edge_frame(min) {
                session.send_frame(&frame).await?;
                if debug {
                    crate::alog!("[seed-session] -> live trailing edge min={min}");
                }
            }
        }
        self.min = Some(min);
        Ok(())
    }
}

/// Send id=4 live HAVEs for newly completed pieces beyond the advertised head and id=10 when
/// the oldest complete piece moves forward. Both edges come from the same store snapshot.
async fn advance_live_edge<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    store: &Option<Arc<Mutex<PieceStore>>>,
    advertised: bool,
    advertised_window: &mut AdvertisedWindow,
    debug: bool,
) -> Result<()> {
    let Some(store) = store else { return Ok(()) };
    if !advertised {
        return Ok(());
    }
    let pieces = store.lock().await.have_pieces();
    let min = pieces.first().copied();
    for piece in pieces {
        if advertised_window.max.is_none_or(|max| piece > max) {
            session.send(&live_have(piece as u32)).await?;
            advertised_window.max = Some(piece);
            if debug {
                crate::alog!("[seed-session] -> live HAVE piece={piece}");
            }
        }
    }
    if let Some(min) = min {
        advertised_window.advance_min(session, min, debug).await?;
    }
    Ok(())
}

fn piece_window(pieces: &[u64]) -> Option<(u64, u64)> {
    Some((*pieces.first()?, *pieces.last()?))
}

fn seed_message_summary(msg: &PeerMessage) -> String {
    match msg {
        PeerMessage::KeepAlive => "KeepAlive".to_string(),
        PeerMessage::Choke => "Choke".to_string(),
        PeerMessage::Unchoke => "Unchoke".to_string(),
        PeerMessage::Interested => "Interested".to_string(),
        PeerMessage::NotInterested => "NotInterested".to_string(),
        PeerMessage::Have(piece) => format!("Have piece={piece}"),
        PeerMessage::Bitfield(bytes) => format!("Bitfield bytes={}", bytes.len()),
        PeerMessage::Request {
            index,
            begin,
            length,
        } => {
            format!("BT Request index={index} begin={begin} length={length}")
        }
        PeerMessage::Piece {
            index,
            begin,
            block,
        } => {
            format!("Piece index={index} begin={begin} bytes={}", block.len())
        }
        PeerMessage::Cancel {
            index,
            begin,
            length,
        } => {
            format!("Cancel index={index} begin={begin} length={length}")
        }
        PeerMessage::Extended { ext_id, payload } if *ext_id == 0 => {
            match ExtendedHandshake::parse(payload) {
                Ok(eh) => format!("ExtendedHandshake {}", extended_summary(&eh)),
                Err(_) => format!("ExtendedHandshake bytes={} parse=err", payload.len()),
            }
        }
        PeerMessage::Extended { ext_id, payload } => {
            format!(
                "Extended ext_id={ext_id} bytes={} head={}",
                payload.len(),
                hex_preview(payload)
            )
        }
        PeerMessage::Unknown { id: 6, payload } if payload.len() >= 10 => {
            let stream = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            let piece = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
            let chunk = u16::from_be_bytes([payload[8], payload[9]]);
            format!(
                "ACE Request stream={stream} piece={piece} chunk={chunk} bytes={}",
                payload.len()
            )
        }
        PeerMessage::Unknown { id, payload } => {
            format!(
                "Unknown id={id} bytes={} head={}",
                payload.len(),
                hex_preview(payload)
            )
        }
    }
}

fn extended_summary(eh: &ExtendedHandshake) -> String {
    let top = |k: &[u8]| eh.raw.get(k).and_then(Bencode::as_int);
    let mi = eh.raw.get(b"mi");
    let mi_int = |k: &[u8]| mi.and_then(|m| m.get(k)).and_then(Bencode::as_int);
    format!(
        "bytes ace_metadata={:?} ut_metadata={:?} ts={:?} p={:?} mi[min={:?} max={:?} pos={:?} dist={:?}]",
        eh.ace_metadata_version,
        eh.ut_metadata_id(),
        top(b"ts"),
        top(b"p"),
        mi_int(b"min_piece"),
        mi_int(b"max_piece"),
        mi_int(b"position"),
        mi_int(b"distance_from_source"),
    )
}

fn hex_preview(bytes: &[u8]) -> String {
    hex::encode(&bytes[..bytes.len().min(256)])
}

/// Decides which interested peers to unchoke. Live-appropriate: unchoke up to `max_unchoked`
/// interested peers (stable order) plus one rotating "optimistic" peer so newcomers get a turn.
///
/// S2: invoked by the multi-peer [`ServeCoordinator`] on every recompute. The S1 reciprocal path
/// serves a single peer and unchokes it inline, so it does not use this policy.
pub struct Choker {
    /// Read with a `Relaxed` load at each choice, so a shared limit applies at the next one.
    max_unchoked: Arc<AtomicUsize>,
}

impl Choker {
    pub fn new(max_unchoked: usize) -> Self {
        Self::shared(Arc::new(AtomicUsize::new(max_unchoked)))
    }

    /// A choker reading a limit that its owner can change (see `listen::InboundLimits`).
    pub fn shared(max_unchoked: Arc<AtomicUsize>) -> Self {
        Choker { max_unchoked }
    }

    /// Peers to unchoke now. `interested` is the current interested set (caller-stable order);
    /// `tick` rotates the optimistic slot over time.
    pub fn choose(&self, interested: &[u64], tick: u64) -> Vec<u64> {
        let max_unchoked = self.max_unchoked.load(Ordering::Relaxed);
        let mut out: Vec<u64> = interested.iter().take(max_unchoked).copied().collect();
        let rest = &interested[out.len()..];
        if !rest.is_empty() {
            out.push(rest[(tick as usize) % rest.len()]);
        }
        out
    }
}

/// Per-exact-key multi-peer serve coordinator. For I interested peers, [`Choker`] selects
/// min(I, max_unchoked + 1) desired unchokes in interest-entry order, including a rotating tail
/// peer. Each connection observes a `watch<bool>` and sends Choke/Unchoke when it flips;
/// asynchronous observation and writes mean this is not an instantaneous wire-visible bound.
/// Metadata replies bypass this gate. Recompute runs on interest change, leave, and rechoke tick.
///
/// [`close`](Self::close) ends serving from the coordinator's key: it is called when the last
/// seed lease on the key drops, and each connection stops before its next reply.
pub struct ServeCoordinator {
    choker: Choker,
    next_id: AtomicU64,
    state: StdMutex<CoordState>,
}

#[derive(Default)]
struct CoordState {
    /// Interested peers in interest-entry order — the order `Choker::choose` consumes.
    interested: Vec<u64>,
    /// Per-peer unchoke signal sender.
    senders: StdHashMap<u64, watch::Sender<bool>>,
    /// What each connection reports through [`ServeCoordinator::served_peers`]; one entry per
    /// registered connection, so it is bounded by inbound admission like `senders`.
    records: StdHashMap<u64, ServedRecord>,
    /// Media bytes sent to connections that have left, so the coordinator's total survives
    /// churn (see [`ServeCoordinator::uploaded_total`]).
    retired: u64,
    tick: u64,
    /// Set by [`ServeCoordinator::close`]; no connection joins or is unchoked afterwards.
    closed: bool,
}

struct ServedRecord {
    ip: [u8; 4],
    connected_at: std::time::Instant,
    client: crate::live_session::PeerClient,
    /// Media bytes sent to the peer, added by its serve loop without taking the state lock.
    uploaded: Arc<AtomicU64>,
    /// Samples of `uploaded`, for the connection's upload rate.
    meter: crate::traffic::RateMeter,
}

/// One connection served from a [`ServeCoordinator`]'s key, as read by
/// [`ServeCoordinator::served_peers`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServedPeer {
    /// The peer's IPv4 address; `None` for IPv6 peers, which the listener does not record.
    pub ip: Option<[u8; 4]>,
    /// When the connection was tracked: a time basis shared by every coordinator, unlike
    /// `connected_for`, which each read measures against its own clock reading.
    pub connected_at: std::time::Instant,
    pub connected_for: std::time::Duration,
    pub client: crate::live_session::PeerClient,
    pub interested: bool,
    pub unchoked: bool,
    /// Media bytes sent so far.
    pub uploaded: u64,
    /// Bytes per second between the last two samples, which are reads at least a second apart;
    /// `None` until the second one.
    pub upload_rate: Option<u64>,
}

impl ServeCoordinator {
    pub fn new(max_unchoked: usize) -> Arc<Self> {
        Self::with_choker(Choker::new(max_unchoked))
    }

    /// A coordinator whose unchoke count follows `max_unchoked`; a change applies at its next
    /// recompute (an interest change, a leave or the periodic rechoke).
    pub fn with_max_unchoked(max_unchoked: Arc<AtomicUsize>) -> Arc<Self> {
        Self::with_choker(Choker::shared(max_unchoked))
    }

    fn with_choker(choker: Choker) -> Arc<Self> {
        Arc::new(ServeCoordinator {
            choker,
            next_id: AtomicU64::new(1),
            state: StdMutex::new(CoordState::default()),
        })
    }

    /// Register a connection. Returns its peer id and a receiver that reports its unchoke state
    /// (starts choked). Call [`leave`](Self::leave) when the connection ends. On a closed
    /// coordinator the receiver's sender is already gone, so the connection ends at once.
    pub fn join(&self) -> (u64, watch::Receiver<bool>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = watch::channel(false);
        let mut st = self.state.lock().unwrap();
        if !st.closed {
            st.senders.insert(id, tx);
        }
        (id, rx)
    }

    /// Stop serving from this coordinator's key (#759): drop every connection's unchoke
    /// sender, which ends its serve loop before its next reply, and refuse later joins. A
    /// reply already being written still finishes and is counted in
    /// [`uploaded_total`](Self::uploaded_total). Idempotent.
    pub fn close(&self) {
        let senders = {
            let mut st = self.state.lock().unwrap();
            st.closed = true;
            st.interested.clear();
            std::mem::take(&mut st.senders)
        };
        drop(senders);
    }

    /// Whether [`close`](Self::close) was called and every connection has left, so
    /// [`uploaded_total`](Self::uploaded_total) can no longer grow.
    pub fn is_finished(&self) -> bool {
        let st = self.state.lock().unwrap();
        st.closed && st.senders.is_empty() && st.records.is_empty()
    }

    /// Record what [`served_peers`](Self::served_peers) reports for a joined connection, and
    /// return the counter its serve loop adds sent media bytes to. A peer id that has already
    /// left is not recorded.
    pub fn track(&self, peer: u64, ip: [u8; 4]) -> Arc<AtomicU64> {
        let uploaded = Arc::new(AtomicU64::new(0));
        let mut st = self.state.lock().unwrap();
        if st.senders.contains_key(&peer) {
            let now = std::time::Instant::now();
            st.records.insert(
                peer,
                ServedRecord {
                    ip,
                    connected_at: now,
                    client: Default::default(),
                    uploaded: uploaded.clone(),
                    meter: crate::traffic::RateMeter::new(),
                },
            );
        }
        uploaded
    }

    /// Record the client fields of a tracked peer's extended handshake. A field a later
    /// handshake omits keeps its earlier value.
    pub fn set_client(&self, peer: u64, client: crate::live_session::PeerClient) {
        if let Some(record) = self.state.lock().unwrap().records.get_mut(&peer) {
            if client.version.is_some() {
                record.client.version = client.version;
            }
            if client.platform.is_some() {
                record.client.platform = client.platform;
            }
        }
    }

    /// The tracked connections, oldest first. The first read takes each one's baseline sample;
    /// a read at least a second after the last sample measures the upload rate since it and
    /// takes a new sample, and a sooner read repeats the last rate.
    pub fn served_peers(&self) -> Vec<ServedPeer> {
        let now = std::time::Instant::now();
        let mut st = self.state.lock().unwrap();
        let CoordState {
            interested,
            senders,
            records,
            ..
        } = &mut *st;
        let mut peers: Vec<(u64, ServedPeer)> = records
            .iter_mut()
            .map(|(id, record)| {
                let uploaded = record.uploaded.load(Ordering::Relaxed);
                let upload_rate = record.meter.read(now, uploaded);
                let peer = ServedPeer {
                    ip: (record.ip != [0, 0, 0, 0]).then_some(record.ip),
                    connected_at: record.connected_at,
                    connected_for: now.saturating_duration_since(record.connected_at),
                    client: record.client,
                    interested: interested.contains(id),
                    unchoked: senders.get(id).is_some_and(|tx| *tx.borrow()),
                    uploaded,
                    upload_rate,
                };
                (*id, peer)
            })
            .collect();
        // Ids are handed out in join order.
        peers.sort_by_key(|(id, _)| *id);
        peers.into_iter().map(|(_, peer)| peer).collect()
    }

    /// How many connections are tracked, without measuring rates.
    pub fn served_count(&self) -> usize {
        self.state.lock().unwrap().records.len()
    }

    /// Media bytes sent from this coordinator's key since it was created: connections that have
    /// left plus the ones still connected.
    pub fn uploaded_total(&self) -> u64 {
        let st = self.state.lock().unwrap();
        st.records.values().fold(st.retired, |total, record| {
            total.saturating_add(record.uploaded.load(Ordering::Relaxed))
        })
    }

    /// Report a peer's interest. Recomputes the unchoked set.
    pub fn set_interested(&self, peer: u64, interested: bool) {
        {
            let mut st = self.state.lock().unwrap();
            let present = st.interested.iter().position(|&p| p == peer);
            match (interested, present) {
                (true, None) => st.interested.push(peer),
                (false, Some(i)) => {
                    st.interested.remove(i);
                }
                _ => {}
            }
        }
        self.recompute();
    }

    /// Deregister a connection (also drops it from the interested set). Recomputes.
    pub fn leave(&self, peer: u64) {
        {
            let mut st = self.state.lock().unwrap();
            st.senders.remove(&peer);
            if let Some(record) = st.records.remove(&peer) {
                let sent = record.uploaded.load(Ordering::Relaxed);
                st.retired = st.retired.saturating_add(sent);
            }
            if let Some(i) = st.interested.iter().position(|&p| p == peer) {
                st.interested.remove(i);
            }
        }
        self.recompute();
    }

    /// Advance the optimistic-unchoke rotation and recompute. Called periodically by the listener's
    /// rechoke ticker (via `SeedRegistry::rechoke_all`).
    pub fn rechoke(&self) {
        self.state.lock().unwrap().tick += 1;
        self.recompute();
    }

    /// Apply the choker and flip each peer's watch to its desired state. `watch::send` only wakes
    /// receivers when the value actually changes, so unchanged peers cost nothing.
    fn recompute(&self) {
        let st = self.state.lock().unwrap();
        let chosen = self.choker.choose(&st.interested, st.tick);
        for (id, tx) in st.senders.iter() {
            let want = chosen.contains(id);
            if *tx.borrow() != want {
                let _ = tx.send(want);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::ServeDuplex;
    use super::*;

    #[tokio::test]
    async fn contract_producer_completed_store_drives_actual_bitfield_have_and_reply_profiles() {
        use crate::seed::protocol::{prepare_reply, ServeProfile};
        use ace_wire::reassembly::PieceReassembler;
        for disk in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let backend = if disk {
                crate::store::BackendKind::Disk {
                    dir: dir.path().join("cache"),
                }
            } else {
                crate::store::BackendKind::Memory
            };
            let store = Arc::new(Mutex::new(
                PieceStore::with_backend(8, 4, 64, backend).unwrap(),
            ));
            let mut producer = PieceReassembler::new(8, 7);
            producer.add_live_chunk(7, 0, 4, [2; 8], b"part").unwrap();
            assert!(producer.completed_live_piece(7).is_none());
            producer.add_live_chunk(8, 0, 4, [3; 8], b"abcd").unwrap();
            producer.add_live_chunk(8, 1, 4, [3; 8], b"efgh").unwrap();
            let complete = producer.completed_live_piece(8).unwrap();
            PieceStore::shared_put_complete_piece(&store, 8, complete.header, complete.wire)
                .await
                .unwrap();
            assert!(producer.take_ready().is_empty());
            let (client, serve) = ServeDuplex::live(store.clone()).open();
            let task = tokio::spawn(serve);
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                let mut peer = PeerSession::new(client);
                peer.read_message().await.unwrap();
                peer.send(&PeerMessage::Extended {
                    ext_id: 0,
                    payload: b"d1:md11:ut_metadatai2eee".to_vec(),
                })
                .await
                .unwrap();
                let bootstrap = loop {
                    let msg = peer.read_message().await.unwrap();
                    if matches!(msg, PeerMessage::Bitfield(_)) {
                        break msg;
                    }
                };
                producer.add_live_chunk(9, 1, 4, [4; 8], b"mnop").unwrap();
                producer.add_live_chunk(9, 0, 4, [4; 8], b"ijkl").unwrap();
                let complete = producer.completed_live_piece(9).unwrap();
                PieceStore::shared_put_complete_piece(&store, 9, complete.header, complete.wire)
                    .await
                    .unwrap();
                let have = loop {
                    let msg = peer.read_message().await.unwrap();
                    if matches!(msg, PeerMessage::Unknown { id: 4, .. }) {
                        break msg;
                    }
                };
                (bootstrap, have)
            })
            .await;
            task.abort();
            let _ = task.await;
            let (bootstrap, have) = result.expect("bounded actual seeder advertisements");
            assert_eq!(bootstrap, ace_wire::live_codec::live_bitfield(8, 1));
            assert_eq!(have, ace_wire::live_codec::live_have(9));
            for profile in [
                ServeProfile::Inbound {
                    fallback_header: [9; 8],
                },
                ServeProfile::Reciprocal,
            ] {
                assert!(prepare_reply(
                    &ace_wire::live_codec::chunk_request(7, 0),
                    Some(&store),
                    profile
                )
                .await
                .is_none());
                let reply = prepare_reply(
                    &ace_wire::live_codec::chunk_request(8, 1),
                    Some(&store),
                    profile,
                )
                .await
                .unwrap();
                let chunk = ace_wire::live_codec::LiveChunk::from_message(&reply.message).unwrap();
                assert_eq!(chunk.data, b"efgh");
                assert_eq!(chunk.piece_header, [3; 8]);
            }
        }
    }

    #[tokio::test]
    async fn contract_rsa_producer_reject_retry_drives_actual_bitfield_have_and_replies() {
        use crate::seed::protocol::{prepare_reply, ServeProfile};
        use ace_wire::reassembly::PieceReassembler;
        let auth = ace_wire::live_auth::LiveSourceAuth::generate();
        let mut wire = vec![0x42; 128 - auth.signature_len()];
        wire.extend(auth.sign(&wire));
        let mut corrupt = wire.clone();
        corrupt[0] ^= 1;
        for disk in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let backend = if disk {
                crate::store::BackendKind::Disk {
                    dir: dir.path().join("cache"),
                }
            } else {
                crate::store::BackendKind::Memory
            };
            let store = Arc::new(Mutex::new(
                PieceStore::with_backend(128, 64, 512, backend).unwrap(),
            ));
            let mut producer = PieceReassembler::new(128, 7).with_source_pubkey(auth.pubkey_der());
            producer
                .add_live_chunk(7, 0, 64, [2; 8], &corrupt[..64])
                .unwrap();
            assert!(matches!(
                producer.add_live_chunk(7, 1, 64, [2; 8], &corrupt[64..]),
                Err(ace_wire::WireError::SignatureRejected)
            ));
            assert!(producer.completed_live_piece(7).is_none());
            producer
                .add_live_chunk(8, 0, 64, [3; 8], &wire[..64])
                .unwrap();
            producer
                .add_live_chunk(8, 1, 64, [3; 8], &wire[64..])
                .unwrap();
            let complete = producer.completed_live_piece(8).unwrap();
            assert_eq!(
                complete.acceptance,
                ace_wire::reassembly::LiveAcceptance::SourceVerified
            );
            PieceStore::shared_put_complete_piece(&store, 8, complete.header, complete.wire)
                .await
                .unwrap();
            assert!(producer.take_ready().is_empty());
            let (client, serve) = ServeDuplex::live(store.clone()).open();
            let task = tokio::spawn(serve);
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                let mut peer = PeerSession::new(client);
                peer.read_message().await.unwrap();
                peer.send(&PeerMessage::Extended {
                    ext_id: 0,
                    payload: b"d1:md11:ut_metadatai2eee".to_vec(),
                })
                .await
                .unwrap();
                let bootstrap = loop {
                    let msg = peer.read_message().await.unwrap();
                    if matches!(msg, PeerMessage::Bitfield(_)) {
                        break msg;
                    }
                };
                producer
                    .add_live_chunk(9, 1, 64, [4; 8], &wire[64..])
                    .unwrap();
                producer
                    .add_live_chunk(9, 0, 64, [4; 8], &wire[..64])
                    .unwrap();
                let complete = producer.completed_live_piece(9).unwrap();
                PieceStore::shared_put_complete_piece(&store, 9, complete.header, complete.wire)
                    .await
                    .unwrap();
                let have = loop {
                    let msg = peer.read_message().await.unwrap();
                    if matches!(msg, PeerMessage::Unknown { id: 4, .. }) {
                        break msg;
                    }
                };
                (bootstrap, have)
            })
            .await;
            task.abort();
            let _ = task.await;
            let (bootstrap, have) = result.expect("bounded actual seeder advertisements");
            assert_eq!(bootstrap, ace_wire::live_codec::live_bitfield(8, 1));
            assert_eq!(have, ace_wire::live_codec::live_have(9));
            for profile in [
                ServeProfile::Inbound {
                    fallback_header: [9; 8],
                },
                ServeProfile::Reciprocal,
            ] {
                assert!(prepare_reply(
                    &ace_wire::live_codec::chunk_request(7, 0),
                    Some(&store),
                    profile
                )
                .await
                .is_none());
                let reply = prepare_reply(
                    &ace_wire::live_codec::chunk_request(8, 1),
                    Some(&store),
                    profile,
                )
                .await
                .unwrap();
                let chunk = ace_wire::live_codec::LiveChunk::from_message(&reply.message).unwrap();
                assert_eq!(chunk.data, wire[64..]);
                assert_eq!(chunk.piece_header, [3; 8]);
            }
            producer
                .add_live_chunk(7, 1, 64, [5; 8], &wire[64..])
                .unwrap();
            producer
                .add_live_chunk(7, 0, 64, [5; 8], &wire[..64])
                .unwrap();
            let retry = producer.completed_live_piece(7).unwrap();
            assert_eq!(
                retry.acceptance,
                ace_wire::reassembly::LiveAcceptance::SourceVerified
            );
            PieceStore::shared_put_complete_piece(&store, 7, retry.header, retry.wire)
                .await
                .unwrap();
            assert!(store.lock().await.has_piece(7));
        }
    }

    #[test]
    fn unchokes_up_to_max_plus_one_optimistic() {
        let c = Choker::new(2);
        // first 2 always unchoked; the 3rd slot rotates through the remainder by tick.
        assert_eq!(c.choose(&[10, 20, 30, 40], 0), vec![10, 20, 30]);
        assert_eq!(c.choose(&[10, 20, 30, 40], 1), vec![10, 20, 40]);
        assert_eq!(c.choose(&[10, 20, 30, 40], 2), vec![10, 20, 30]); // wraps
    }

    #[test]
    fn fewer_interested_than_max_unchokes_all() {
        let c = Choker::new(4);
        assert_eq!(c.choose(&[10, 20], 0), vec![10, 20]);
        assert_eq!(c.choose(&[], 0), Vec::<u64>::new());
    }

    #[test]
    fn coordinator_never_unchokes_more_than_max_plus_optimistic() {
        let coord = ServeCoordinator::new(2);
        let mut rxs = Vec::new();
        let mut ids = Vec::new();
        for _ in 0..5 {
            let (id, rx) = coord.join();
            ids.push(id);
            rxs.push(rx);
        }
        for id in &ids {
            coord.set_interested(*id, true);
        }
        let unchoked = rxs.iter().filter(|rx| *rx.borrow()).count();
        assert!(
            unchoked <= 3,
            "max_unchoked(2) + 1 optimistic = 3, got {unchoked}"
        );
        assert!(
            unchoked >= 2,
            "should unchoke up to the cap when enough are interested"
        );
    }

    #[test]
    fn coordinator_unchokes_a_single_interested_peer() {
        let coord = ServeCoordinator::new(4);
        let (id, rx) = coord.join();
        assert!(!*rx.borrow(), "not unchoked before Interested");
        coord.set_interested(id, true);
        assert!(*rx.borrow(), "unchoked after Interested when under the cap");
    }

    #[test]
    fn coordinator_reports_tracked_peers_with_interest_choke_and_uploads() {
        // max_unchoked = 0: only the single optimistic slot, so of two interested peers one
        // stays choked.
        let coord = ServeCoordinator::new(0);
        let (a, _rx_a) = coord.join();
        let (b, _rx_b) = coord.join();
        let (untracked, _rx_u) = coord.join();
        let uploaded_a = coord.track(a, [192, 0, 2, 7]);
        coord.track(b, [0, 0, 0, 0]);
        coord.set_client(
            a,
            crate::live_session::PeerClient {
                version: Some(3_020_000),
                platform: Some(2),
            },
        );
        coord.set_interested(a, true);
        coord.set_interested(b, true);
        coord.set_interested(untracked, true);
        uploaded_a.fetch_add(4096, Ordering::Relaxed);
        assert_eq!(
            coord.served_count(),
            2,
            "only tracked connections are reported"
        );

        let peers = coord.served_peers();
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0].ip, Some([192, 0, 2, 7]));
        assert_eq!(peers[0].client.version, Some(3_020_000));
        assert_eq!(peers[0].uploaded, 4096);
        assert!(peers[0].interested && peers[0].unchoked);
        assert_eq!(
            peers[0].upload_rate, None,
            "the first read only takes a baseline"
        );
        // The IPv6 placeholder is reported as unknown.
        assert_eq!(peers[1].ip, None);
        assert!(peers[1].interested && !peers[1].unchoked);

        coord.leave(a);
        assert_eq!(coord.served_count(), 1, "leaving drops the record");
        // A peer id that already left is not recorded again.
        coord.track(a, [192, 0, 2, 7]);
        assert_eq!(coord.served_count(), 1);
    }

    #[test]
    fn served_upload_rate_is_measured_between_reads_a_second_apart() {
        let coord = ServeCoordinator::new(4);
        let (id, _rx) = coord.join();
        let uploaded = coord.track(id, [192, 0, 2, 1]);
        // Bytes sent before the first read are not part of any rate.
        uploaded.fetch_add(1_000_000, Ordering::Relaxed);
        assert_eq!(coord.served_peers()[0].upload_rate, None, "baseline read");
        {
            // Pretend the baseline was taken 2 s ago.
            let mut st = coord.state.lock().unwrap();
            let record = st.records.get_mut(&id).unwrap();
            record.meter.backdate(std::time::Duration::from_secs(2));
        }
        uploaded.fetch_add(10_000, Ordering::Relaxed);
        let rate = coord.served_peers()[0].upload_rate.unwrap();
        assert!(
            (4_900..=5_000).contains(&rate),
            "about 10 000 B over 2 s, got {rate}"
        );
        // A read right after keeps the last rate.
        assert_eq!(coord.served_peers()[0].upload_rate, Some(rate));
    }

    #[test]
    fn uploaded_total_keeps_bytes_of_connections_that_left() {
        let coord = ServeCoordinator::new(4);
        let (a, _rx_a) = coord.join();
        let (b, _rx_b) = coord.join();
        coord
            .track(a, [192, 0, 2, 1])
            .fetch_add(3_000, Ordering::Relaxed);
        coord
            .track(b, [192, 0, 2, 2])
            .fetch_add(500, Ordering::Relaxed);
        assert_eq!(coord.uploaded_total(), 3_500);
        coord.leave(a);
        assert_eq!(
            coord.uploaded_total(),
            3_500,
            "a's bytes are retired, not lost"
        );
        coord.leave(b);
        assert_eq!(coord.served_count(), 0);
        assert_eq!(coord.uploaded_total(), 3_500);
    }

    #[test]
    fn a_later_handshake_without_client_fields_keeps_them() {
        let coord = ServeCoordinator::new(4);
        let (id, _rx) = coord.join();
        coord.track(id, [192, 0, 2, 1]);
        coord.set_client(
            id,
            crate::live_session::PeerClient {
                version: Some(3_020_000),
                platform: Some(2),
            },
        );
        coord.set_client(
            id,
            crate::live_session::PeerClient {
                version: None,
                platform: Some(3),
            },
        );
        let client = coord.served_peers()[0].client;
        assert_eq!(client.version, Some(3_020_000));
        assert_eq!(client.platform, Some(3));
    }

    #[test]
    fn coordinator_rechokes_when_a_peer_leaves() {
        // max_unchoked = 1 with three interested peers: `a` takes the guaranteed slot; the single
        // optimistic slot at tick 0 goes to the first of the remainder (`b`), so `c` is CHOKED.
        let coord = ServeCoordinator::new(1);
        let (a, rx_a) = coord.join();
        let (b, _rx_b) = coord.join();
        let (c, rx_c) = coord.join();
        coord.set_interested(a, true);
        coord.set_interested(b, true);
        coord.set_interested(c, true);
        assert!(*rx_a.borrow(), "first-come peer holds the guaranteed slot");
        assert!(
            !*rx_c.borrow(),
            "third peer is choked (past max + optimistic)"
        );
        // When `a` leaves, the guaranteed slot frees up and `c` must get unchoked.
        coord.leave(a);
        assert!(
            *rx_c.borrow(),
            "a genuinely-choked peer becomes unchoked after another leaves"
        );
    }

    #[test]
    fn a_closed_coordinator_refuses_joins_and_finishes_when_its_last_peer_leaves() {
        let coord = ServeCoordinator::new(4);
        let (a, rx_a) = coord.join();
        let sent = coord.track(a, [192, 0, 2, 1]);
        coord.set_interested(a, true);
        assert!(*rx_a.borrow());
        sent.fetch_add(100, Ordering::Relaxed);
        assert!(!coord.is_finished(), "open");

        coord.close();
        assert!(
            rx_a.has_changed().is_err(),
            "the connection's watch is closed"
        );
        let (late, rx_late) = coord.join();
        assert!(rx_late.has_changed().is_err(), "a later join ends at once");
        coord
            .track(late, [192, 0, 2, 2])
            .fetch_add(1, Ordering::Relaxed);
        coord.set_interested(late, true);
        assert_eq!(coord.served_count(), 1, "the late join is not tracked");
        // A reply already being written lands after the close and is still counted.
        sent.fetch_add(50, Ordering::Relaxed);
        assert!(!coord.is_finished(), "`a` has not left yet");
        coord.leave(late);
        coord.leave(a);
        assert!(coord.is_finished());
        assert_eq!(coord.uploaded_total(), 150);
    }

    #[test]
    fn coordinator_tracks_exact_desired_set_and_interest_order() {
        fn desired(rxs: &[watch::Receiver<bool>]) -> Vec<usize> {
            rxs.iter()
                .enumerate()
                .filter_map(|(index, rx)| (*rx.borrow()).then_some(index))
                .collect()
        }

        let coord = ServeCoordinator::new(2);
        let mut rxs = Vec::new();
        let mut ids = Vec::new();
        for _ in 0..5 {
            let (id, rx) = coord.join();
            ids.push(id);
            rxs.push(rx);
        }
        assert_eq!(desired(&rxs), Vec::<usize>::new());

        for id in &ids {
            coord.set_interested(*id, true);
        }
        assert_eq!(desired(&rxs), vec![0, 1, 2]);

        // Repeating Interested must not duplicate the id or change the desired order.
        coord.set_interested(ids[0], true);
        assert_eq!(desired(&rxs), vec![0, 1, 2]);

        coord.rechoke();
        assert_eq!(desired(&rxs), vec![0, 1, 3]);

        // NotInterested frees the guaranteed slot and removes the peer from the ordered set.
        coord.set_interested(ids[1], false);
        assert_eq!(desired(&rxs), vec![0, 2, 4]);

        coord.leave(ids[0]);
        assert!(
            rxs[2..].iter().all(|rx| *rx.borrow()),
            "leaving interested peers must promote the remaining interested set"
        );
    }

    #[test]
    fn coordinator_zero_limit_keeps_one_optimistic_and_rotates_tail() {
        fn desired(rxs: &[watch::Receiver<bool>]) -> Vec<usize> {
            rxs.iter()
                .enumerate()
                .filter_map(|(index, rx)| (*rx.borrow()).then_some(index))
                .collect()
        }

        let coord = ServeCoordinator::new(0);
        let mut rxs = Vec::new();
        let mut ids = Vec::new();
        for _ in 0..3 {
            let (id, rx) = coord.join();
            ids.push(id);
            rxs.push(rx);
        }
        for id in &ids {
            coord.set_interested(*id, true);
        }
        assert_eq!(desired(&rxs), vec![0]);
        coord.rechoke();
        assert_eq!(desired(&rxs), vec![1]);
        coord.rechoke();
        assert_eq!(desired(&rxs), vec![2]);
        coord.rechoke();
        assert_eq!(desired(&rxs), vec![0]);
    }

    #[test]
    fn independent_coordinators_keep_exact_key_membership_separate() {
        let first = ServeCoordinator::new(1);
        let second = ServeCoordinator::new(1);
        let (first_id, first_rx) = first.join();
        let (second_id, second_rx) = second.join();

        first.set_interested(first_id, true);
        assert!(*first_rx.borrow());
        assert!(!*second_rx.borrow());

        second.set_interested(second_id, true);
        assert!(*first_rx.borrow());
        assert!(*second_rx.borrow());
        first.leave(first_id);
        assert!(*second_rx.borrow());
    }

    #[test]
    fn debug_summary_keeps_full_short_unknown_payload() {
        let payload = (0u8..20).collect::<Vec<_>>();
        let summary = seed_message_summary(&PeerMessage::Unknown { id: 11, payload });

        assert!(
            summary.contains("head=000102030405060708090a0b0c0d0e0f10111213"),
            "short diagnostics should include enough payload to decode id=11 stats: {summary}"
        );
    }

    use crate::store::PieceStore;
    use ace_peer::session::PeerSession;
    use ace_wire::extended::ExtendedHandshake;
    use ace_wire::live_codec::{chunk_request, LiveChunk};
    use ace_wire::message::PeerMessage;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Mutex;

    #[tokio::test]
    async fn serves_ut_metadata_piece_when_metadata_is_registered() {
        use ace_wire::ut_metadata::{request_piece, MetadataMessage};

        let metadata = Arc::new(b"AceStreamTransport-metadata".to_vec());
        let (client, serve) = ServeDuplex {
            capacity: 4096,
            store: None,
            metadata: Some(metadata),
            identity: ace_wire::identity::Identity::from_seed([7u8; 32]),
            peer_ip: [127, 0, 0, 1],
            coordinator: None,
            broadcast_start: None,
        }
        .open();
        let mut client_session = PeerSession::new(client);

        let server_task = tokio::spawn(serve);

        let msg = client_session.read_message().await.unwrap();
        let PeerMessage::Extended { ext_id: 0, payload } = msg else {
            panic!("expected extended handshake");
        };
        let parsed = ExtendedHandshake::parse(&payload).unwrap();
        assert_eq!(parsed.metadata_size(), Some(27));

        // Before the client advertises a `ut_metadata` id there is nowhere to reply.
        client_session
            .send(&PeerMessage::Extended {
                ext_id: 2,
                payload: request_piece(0),
            })
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), client_session.read_message())
                .await
                .is_err(),
            "no reply without a peer ut_metadata mapping"
        );

        // BEP-10 ids are directional: the client listens on 7, so replies must use 7.
        client_session
            .send(&PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:md11:ut_metadatai7eee".to_vec(),
            })
            .await
            .unwrap();
        // A negative index is ignored rather than served as piece 0.
        for piece in [-1, 0] {
            client_session
                .send(&PeerMessage::Extended {
                    ext_id: 2,
                    payload: request_piece(piece),
                })
                .await
                .unwrap();
        }
        let msg = client_session.read_message().await.unwrap();
        let PeerMessage::Extended { ext_id: 7, payload } = msg else {
            panic!("expected ut_metadata data on the client's id, got {msg:?}");
        };
        match MetadataMessage::parse(&payload).unwrap() {
            MetadataMessage::Data {
                piece,
                total_size,
                data,
            } => {
                assert_eq!(piece, 0);
                assert_eq!(total_size, Some(27));
                assert_eq!(data, b"AceStreamTransport-metadata");
            }
            other => panic!("expected data, got {other:?}"),
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(150), client_session.read_message())
                .await
                .is_err(),
            "exactly one reply: the negative index was dropped"
        );

        drop(client_session);
        let _ = server_task.await;
    }

    #[tokio::test]
    async fn serve_advertises_complete_piece_window_in_extended_handshake() {
        let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1024)));
        store.lock().await.put_chunk(5, 0, &[5, 5, 5, 5]);
        store.lock().await.put_chunk(5, 1, &[5, 5, 5, 5]);
        store.lock().await.put_chunk(6, 0, &[6, 6, 6, 6]); // partial head, not available.

        let (client, serve) = ServeDuplex::live(store.clone()).open();
        let serve_task = tokio::spawn(serve);

        let mut peer = PeerSession::new(client).with_timeout(Duration::from_millis(30));
        let PeerMessage::Extended { ext_id: 0, payload } = peer.read_message().await.unwrap()
        else {
            panic!("expected signed extended handshake");
        };
        let handshake = ExtendedHandshake::parse(&payload).unwrap();
        let mi = handshake.raw.get(b"mi").expect("mi");

        assert_eq!(mi.get(b"min_piece").and_then(Bencode::as_int), Some(5));
        assert_eq!(mi.get(b"max_piece").and_then(Bencode::as_int), Some(5));
        assert_eq!(
            mi.get(b"download_window_end").and_then(Bencode::as_int),
            Some(5),
            "mi must not move the live end onto a partial head piece"
        );

        serve_task.abort();
    }

    #[tokio::test]
    async fn serve_advertises_official_source_window_in_extended_handshake() {
        let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1024)));
        for piece in 20..=25 {
            store.lock().await.put_chunk(piece, 0, &[piece as u8; 4]);
            store.lock().await.put_chunk(piece, 1, &[piece as u8; 4]);
        }

        let (client, serve) = ServeDuplex::live(store.clone()).open();
        let serve_task = tokio::spawn(serve);

        let mut peer = PeerSession::new(client).with_timeout(Duration::from_millis(30));
        let PeerMessage::Extended { ext_id: 0, payload } = peer.read_message().await.unwrap()
        else {
            panic!("expected signed extended handshake");
        };
        let handshake = ExtendedHandshake::parse(&payload).unwrap();
        let mi = handshake.raw.get(b"mi").expect("mi");

        assert_eq!(mi.get(b"min_piece").and_then(Bencode::as_int), Some(20));
        assert_eq!(mi.get(b"max_piece").and_then(Bencode::as_int), Some(25));
        assert_eq!(
            mi.get(b"position").and_then(Bencode::as_int),
            Some(25),
            "official source nodes advertise their current position at max_piece"
        );
        assert_eq!(
            mi.get(b"distance_from_source").and_then(Bencode::as_int),
            Some(-1)
        );
        assert_eq!(mi.get(b"is_accessible").and_then(Bencode::as_int), Some(0));
        assert_eq!(
            mi.get(b"download_window_end").and_then(Bencode::as_int),
            Some(25),
            "official source nodes advertise download_window_end at max_piece"
        );
        assert_eq!(mi.get(b"lsp").and_then(Bencode::as_int), Some(25));
        assert_eq!(
            handshake.raw.get(b"lsp").and_then(Bencode::as_int),
            Some(25)
        );
        assert!(
            handshake.raw.get(b"node_state").is_some(),
            "official source-node handshakes include node_state"
        );
        assert_eq!(
            mi.get(b"live_window_size").and_then(Bencode::as_int),
            Some(115)
        );
        assert_eq!(
            mi.get(b"ping_from_source").and_then(Bencode::as_int),
            Some(-1)
        );

        serve_task.abort();
    }

    #[tokio::test]
    async fn serve_advertises_live_bitfield_before_peer_is_interested() {
        let store = Arc::new(Mutex::new(PieceStore::new(4, 4, 1024)));
        store.lock().await.put_chunk(5, 0, &[9, 9, 9, 9]);

        let (client, serve) = ServeDuplex::live(store.clone()).open();
        let serve_task = tokio::spawn(serve);

        let mut peer = PeerSession::new(client).with_timeout(Duration::from_millis(30));
        assert!(
            matches!(
                peer.read_message().await.unwrap(),
                PeerMessage::Extended { ext_id: 0, .. }
            ),
            "the signed extended handshake is still the first seeder message"
        );
        assert!(
            peer.read_message().await.is_err(),
            "seeder must wait for the peer's extended handshake before sending availability"
        );
        peer.send(&PeerMessage::Extended {
            ext_id: 0,
            payload: b"d1:md11:ut_metadatai2eee".to_vec(),
        })
        .await
        .unwrap();
        assert_eq!(
            peer.read_message().await.unwrap(),
            PeerMessage::Bitfield(vec![0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 1, 0x80]),
            "official leechers expect Acestream's live bitfield before they express interest"
        );
        assert!(
            peer.read_message().await.is_err(),
            "seeder must not send standard BT Have advertisements before the peer expresses interest"
        );

        peer.send(&PeerMessage::Interested).await.unwrap();
        assert_eq!(
            peer.read_message().await.unwrap(),
            PeerMessage::Unchoke,
            "interested peer should be unchoked"
        );
        assert!(
            peer.read_message().await.is_err(),
            "live availability is already carried by id=5; standard BT Have bursts make the official engine disconnect"
        );
        serve_task.abort();
    }

    #[tokio::test]
    async fn coordinator_gated_serve_unchokes_only_when_chosen() {
        use tokio::time::timeout;

        let store = Arc::new(Mutex::new(PieceStore::new(4, 4, 1024)));
        store.lock().await.put_chunk(5, 0, &[9, 9, 9, 9]);

        let coord = ServeCoordinator::new(1);
        let (client, serve) = ServeDuplex {
            peer_ip: [0, 0, 0, 0],
            coordinator: Some(coord),
            ..ServeDuplex::live(store)
        }
        .open();
        let mut client_session = PeerSession::new(client);

        let srv = tokio::spawn(serve);

        // Signed extended handshake first, as always.
        let msg = timeout(Duration::from_millis(500), client_session.read_message())
            .await
            .expect("timed out waiting for extended handshake")
            .unwrap();
        assert!(matches!(msg, PeerMessage::Extended { ext_id: 0, .. }));

        // The peer's own extended handshake triggers the live-bitfield advertisement.
        client_session
            .send(&PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:md11:ut_metadatai2eee".to_vec(),
            })
            .await
            .unwrap();
        let msg = timeout(Duration::from_millis(500), client_session.read_message())
            .await
            .expect("timed out waiting for bitfield")
            .unwrap();
        assert!(matches!(msg, PeerMessage::Bitfield(_)));

        client_session.send(&PeerMessage::Interested).await.unwrap();
        let msg = timeout(Duration::from_millis(500), client_session.read_message())
            .await
            .expect("timed out waiting for Unchoke")
            .unwrap();
        assert_eq!(
            msg,
            PeerMessage::Unchoke,
            "the lone interested peer, chosen by the coordinator under max_unchoked=1, must be unchoked"
        );

        srv.abort();
    }

    #[tokio::test]
    async fn coordinator_gated_serve_keeps_a_non_chosen_peer_choked() {
        use tokio::time::timeout;

        // max_unchoked = 0: no guaranteed slot; `Choker::choose` fills only the single rotating
        // optimistic slot, which at tick 0 goes to the FIRST interested peer. Peer A becomes
        // interested first (and is fully driven to its Unchoke before B even sends Interested), so
        // A deterministically holds the optimistic slot and B must stay choked over the real wire.
        let coord = ServeCoordinator::new(0);

        // Spin up one serve session and drive its client past the handshake to the point where the
        // next message the seeder would send is the Choke/Unchoke reaction to interest. Returns the
        // client session with A/B's own extended handshake already exchanged and bitfield consumed.
        async fn drive_to_interest_ready(
            coord: Arc<ServeCoordinator>,
        ) -> (
            PeerSession<tokio::io::DuplexStream>,
            tokio::task::JoinHandle<Result<()>>,
        ) {
            let store = Arc::new(Mutex::new(PieceStore::new(4, 4, 1024)));
            store.lock().await.put_chunk(5, 0, &[9, 9, 9, 9]);
            let (client, serve) = ServeDuplex {
                peer_ip: [0, 0, 0, 0],
                coordinator: Some(coord),
                ..ServeDuplex::live(store)
            }
            .open();
            let mut client_session = PeerSession::new(client);

            let srv = tokio::spawn(serve);

            let msg = timeout(Duration::from_millis(500), client_session.read_message())
                .await
                .expect("timed out waiting for extended handshake")
                .unwrap();
            assert!(matches!(msg, PeerMessage::Extended { ext_id: 0, .. }));
            client_session
                .send(&PeerMessage::Extended {
                    ext_id: 0,
                    payload: b"d1:md11:ut_metadatai2eee".to_vec(),
                })
                .await
                .unwrap();
            let msg = timeout(Duration::from_millis(500), client_session.read_message())
                .await
                .expect("timed out waiting for bitfield")
                .unwrap();
            assert!(matches!(msg, PeerMessage::Bitfield(_)));

            (client_session, srv)
        }

        // Bring A fully up and INTERESTED first, and confirm it is unchoked — so A deterministically
        // occupies the sole optimistic slot before B expresses any interest.
        let (mut a, srv_a) = drive_to_interest_ready(coord.clone()).await;
        a.send(&PeerMessage::Interested).await.unwrap();
        let msg = timeout(Duration::from_millis(500), a.read_message())
            .await
            .expect("timed out waiting for peer A's Unchoke")
            .unwrap();
        assert_eq!(
            msg,
            PeerMessage::Unchoke,
            "peer A holds the single optimistic slot and must be unchoked"
        );

        // Now bring B up and interested. With A already in the optimistic slot, B is beyond capacity
        // and must NOT be unchoked — assert no Unchoke arrives within a generous window.
        let (mut b, srv_b) = drive_to_interest_ready(coord.clone()).await;
        b.send(&PeerMessage::Interested).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
        loop {
            match timeout(deadline - tokio::time::Instant::now(), b.read_message()).await {
                Err(_) => break, // window elapsed with no Unchoke — the choked peer stayed choked.
                Ok(Ok(PeerMessage::Unchoke)) => {
                    panic!("peer B is beyond capacity (max_unchoked=0) and must stay choked");
                }
                Ok(Ok(_)) => continue, // ignore any other frame the seeder may emit
                Ok(Err(_)) => break,   // stream closed — also no Unchoke observed.
            }
        }

        srv_a.abort();
        srv_b.abort();
    }

    #[tokio::test]
    async fn serves_a_requested_chunk_from_the_store() {
        // Store holds piece 5, chunk 0 = [9,9,9,9] (geometry: 4-byte chunks, 1 chunk/piece).
        let store = Arc::new(Mutex::new(PieceStore::new(4, 4, 1024)));
        store.lock().await.put_chunk(5, 0, &[9, 9, 9, 9]);

        let (client, serve) = ServeDuplex::live(store).open();

        // The "peer": expresses interest, requests (piece 5, chunk 0), reads back the Piece.
        let peer = tokio::spawn(async move {
            let mut p = PeerSession::new(client);
            p.send(&PeerMessage::Interested).await.unwrap();
            p.send(&chunk_request(5, 0)).await.unwrap();
            loop {
                match p.read_message().await.unwrap() {
                    m @ PeerMessage::Piece { .. } => {
                        return LiveChunk::from_message(&m).unwrap();
                    }
                    _ => continue, // skip Unchoke / advertisements
                }
            }
        });

        // Our seeder serves the peer until it closes.
        // Run the serve loop in the background; it exits on its own once the peer drops `client`.
        let serve_task = tokio::spawn(serve);
        let got = peer.await.unwrap();
        assert_eq!(
            got,
            LiveChunk {
                piece: 5,
                piece_header: [0u8; 8],
                chunk: 0,
                data: vec![9, 9, 9, 9]
            }
        );
        serve_task.abort(); // stop the loop if it hasn't already returned
    }

    #[tokio::test]
    async fn ignores_a_missing_chunk_request_and_keeps_serving() {
        let store = Arc::new(Mutex::new(PieceStore::new(4, 4, 1024)));
        store.lock().await.put_chunk(5, 0, &[9, 9, 9, 9]);

        let (client, serve) = ServeDuplex::live(store).open();
        let peer = tokio::spawn(async move {
            let mut p = PeerSession::new(client);
            p.send(&PeerMessage::Interested).await.unwrap();
            p.send(&chunk_request(6, 0)).await.unwrap();
            let quiet_until = tokio::time::Instant::now() + Duration::from_millis(100);
            loop {
                match tokio::time::timeout_at(quiet_until, p.read_message()).await {
                    Ok(Ok(PeerMessage::Unknown { id: 16, .. })) => {
                        panic!("missing live chunks must not emit the incompatible id=16 message")
                    }
                    Ok(Ok(_)) => continue,
                    Ok(Err(err)) => panic!("peer connection closed after missing request: {err:?}"),
                    Err(_) => break,
                }
            }

            p.send(&chunk_request(5, 0)).await.unwrap();
            loop {
                match tokio::time::timeout(Duration::from_millis(500), p.read_message()).await {
                    Ok(Ok(message @ PeerMessage::Piece { .. })) => {
                        return LiveChunk::from_message(&message).unwrap();
                    }
                    Ok(Ok(PeerMessage::Unknown { id: 16, .. })) => {
                        panic!("missing live chunks must not emit the incompatible id=16 message")
                    }
                    Ok(Ok(_)) => continue,
                    Ok(Err(err)) => panic!("peer read failed before available chunk: {err:?}"),
                    Err(_) => panic!("timed out waiting for available chunk"),
                }
            }
        });

        let serve_task = tokio::spawn(serve);

        let chunk = peer.await.unwrap();
        assert_eq!(
            chunk,
            LiveChunk {
                piece: 5,
                piece_header: [0; 8],
                chunk: 0,
                data: vec![9, 9, 9, 9],
            },
            "the session must remain usable after an unavailable chunk request"
        );
        serve_task.abort();
    }

    #[tokio::test]
    async fn serves_the_piece_specific_header_from_the_store() {
        let store = Arc::new(Mutex::new(PieceStore::new(4, 4, 1024)));
        let header = [0x41, 0xda, 0x91, 0x52, 0x26, 0x34, 0xc2, 0xee];
        store
            .lock()
            .await
            .put_chunk_with_header(5, 0, header, &[9, 9, 9, 9]);

        let (client, serve) = ServeDuplex::live(store).open();
        let peer = tokio::spawn(async move {
            let mut p = PeerSession::new(client);
            p.send(&PeerMessage::Interested).await.unwrap();
            p.send(&chunk_request(5, 0)).await.unwrap();
            loop {
                match p.read_message().await.unwrap() {
                    m @ PeerMessage::Piece { .. } => {
                        return LiveChunk::from_message(&m).unwrap();
                    }
                    _ => continue,
                }
            }
        });

        let serve_task = tokio::spawn(serve);
        let got = peer.await.unwrap();

        assert_eq!(got.piece_header, header);
        serve_task.abort();
    }

    #[tokio::test]
    async fn serve_advertises_the_advancing_live_edge_via_id4_have() {
        // Read the next id=4 live-HAVE, skipping any other frame the seeder may emit.
        async fn next_live_have(peer: &mut PeerSession<tokio::io::DuplexStream>) -> u32 {
            loop {
                match tokio::time::timeout(Duration::from_secs(2), peer.read_message()).await {
                    Ok(Ok(PeerMessage::Unknown { id: 4, payload })) => {
                        assert_eq!(payload.len(), 8, "id=4 live-HAVE is 8 bytes");
                        assert_eq!(
                            &payload[0..4],
                            &[0, 0, 0, 0],
                            "id=4 live-HAVE carries stream index 0"
                        );
                        return u32::from_be_bytes([
                            payload[4], payload[5], payload[6], payload[7],
                        ]);
                    }
                    Ok(Ok(_)) => continue,
                    Ok(Err(err)) => panic!("peer read failed before id=4: {err:?}"),
                    Err(_) => panic!("timed out waiting for an id=4 live-HAVE"),
                }
            }
        }

        // Store starts with a connect-time window of complete pieces 20..=25 (2 chunks each).
        let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1 << 20)));
        for piece in 20..=25u64 {
            store.lock().await.put_chunk(piece, 0, &[piece as u8; 4]);
            store.lock().await.put_chunk(piece, 1, &[piece as u8; 4]);
        }

        let (client, serve) = ServeDuplex::live(store.clone()).open();
        let serve_task = tokio::spawn(serve);

        let mut peer = PeerSession::new(client);
        // Signed extended handshake, then bootstrap the live bitfield with our own handshake.
        assert!(matches!(
            peer.read_message().await.unwrap(),
            PeerMessage::Extended { ext_id: 0, .. }
        ));
        peer.send(&PeerMessage::Extended {
            ext_id: 0,
            payload: b"d1:md11:ut_metadatai2eee".to_vec(),
        })
        .await
        .unwrap();
        assert!(matches!(
            peer.read_message().await.unwrap(),
            PeerMessage::Bitfield(_)
        ));

        // A piece completing after connect must be advertised as an id=4 live-HAVE — one per new
        // piece, in order, and never for a piece already covered by the connect-time bitfield.
        store.lock().await.put_chunk(26, 0, &[26u8; 4]);
        store.lock().await.put_chunk(26, 1, &[26u8; 4]);
        assert_eq!(
            next_live_have(&mut peer).await,
            26,
            "the first HAVE advances past the connect-time window (25), it does not re-advertise it"
        );

        store.lock().await.put_chunk(27, 0, &[27u8; 4]);
        store.lock().await.put_chunk(27, 1, &[27u8; 4]);
        assert_eq!(next_live_have(&mut peer).await, 27);

        // A partial piece (only one of two chunks) is not complete, so it must not be advertised;
        // the next complete piece (29) is the next HAVE, proving 26/27 were not re-sent either.
        store.lock().await.put_chunk(28, 0, &[28u8; 4]);
        store.lock().await.put_chunk(29, 0, &[29u8; 4]);
        store.lock().await.put_chunk(29, 1, &[29u8; 4]);
        assert_eq!(
            next_live_have(&mut peer).await,
            29,
            "an incomplete piece (28) is skipped and completed pieces are never re-advertised"
        );

        serve_task.abort();
    }
}

#[cfg(test)]
mod session_bench;
#[cfg(test)]
mod session_tests;
