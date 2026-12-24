//! Piece-request scheduling across a pool of peers (pure, no I/O).
//!
//! The async peer loop (connect → signed handshake → read/write) lives in `live_session`;
//! this is the decision core it consults: *given the pieces we still need and what each
//! peer offers, which `(peer, piece)` requests should we issue right now?* It enforces a
//! per-peer in-flight cap, never double-requests a piece, only targets pieces inside a
//! peer's advertised live window, and skips choked peers. Pairs with
//! [`ace_wire::live::LivePicker`] / [`ace_wire::reassembly::PieceReassembler`].

use ace_wire::extended::LivePosition;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::time::Duration;

const NEAR_CURSOR_PIECES: u64 = 3;
const UNKNOWN_DELIVERY_MS: u16 = 400;

/// A peer as the scheduler sees it this tick.
#[derive(Debug, Clone, Copy)]
pub struct PeerView {
    /// Local handle the driver uses to address this peer.
    pub id: u64,
    /// Lowest piece index this peer advertises (live window `min_piece`).
    pub min_piece: u64,
    /// Highest piece index this peer advertises (live window `max_piece`).
    pub max_piece: u64,
    /// Whether the peer has unchoked us (we may only request when true).
    pub unchoked: bool,
    /// Requests already outstanding to this peer.
    pub in_flight: usize,
}

struct AssignmentCapacity {
    id: u64,
    min_piece: u64,
    max_piece: u64,
    spare: usize,
    slots: usize,
    delivery_ms: u16,
}

/// Tracks outstanding piece requests and assigns new ones across peers.
pub struct Scheduler {
    max_in_flight: usize,
    requested: BTreeSet<u64>,
    /// Completed pieces the reassembler holds at or beyond `next_needed` until output
    /// drains past them: during startup corroboration (#521) and whenever a piece lands
    /// ahead of a still-missing cursor piece (#597). They must not be requested again
    /// meanwhile. Bounded by the request window (`head - next_needed`); pruned with
    /// `requested`. A sorted `Vec` rather than a set: completions arrive almost in order,
    /// so inserts are appends, it is usually tiny, and it keeps its capacity, so steady
    /// state never allocates.
    completed: Vec<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerAssignment {
    pub peer_id: u64,
    pub piece: u64,
}

/// Request timeouts in a row without a new chunk after which a peer counts as unresponsive.
pub(crate) const UNANSWERED_TIMEOUT_LIMIT: u32 = 3;

#[derive(Debug, Clone)]
struct ActivePeer {
    /// The peer's host. Every connection to one host shares a single trusted-head vote
    /// (#598), whatever port it uses.
    host: Ipv4Addr,
    observed_bounds: Option<(u64, u64)>,
    min_piece: u64,
    max_piece: u64,
    unchoked: bool,
    ever_unchoked: bool,
    in_flight: BTreeSet<u64>,
    delivery_ms: u16,
}

impl ActivePeer {
    fn has_request_room(&self, piece: u64, max_in_flight: usize) -> bool {
        self.unchoked
            && self.min_piece <= piece
            && piece <= self.max_piece
            && self.in_flight.len() < max_in_flight
    }
}

/// Pure active-peer state paired with [`Scheduler`]. It tracks each peer's current
/// advertised window, choke state, and pieces assigned to that peer, while the scheduler
/// keeps global "already requested" ownership.
#[derive(Debug, Default, Clone)]
pub struct ActivePeers {
    peers: BTreeMap<u64, ActivePeer>,
    /// The two highest advertised edges from two distinct hosts, highest first. Each
    /// host votes once, with the highest edge among its connections (#598), so a second
    /// port on one host cannot corroborate its own claim. Kept incrementally so a HAVE
    /// stays O(1); rebuilt only when a host's best connection leaves or its edge shrinks.
    top_edges: [Option<HostEdge>; 2],
    /// `(piece, silent peer)` pairs for requests that timed out, sorted. The next
    /// assignment places such a piece on another covering peer first. Usually empty;
    /// bounded by the request window and pruned as the cursor moves.
    reissued: Vec<(u64, u64)>,
    /// Peers that left request timeouts unanswered: how many in a row, and when the last one
    /// counted. Usually empty, which keeps [`note_answered`](Self::note_answered) cheap.
    unanswered: BTreeMap<u64, (u32, std::time::Instant)>,
}

/// One host's trusted-head vote: its highest advertised edge and the connection holding it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HostEdge {
    host: Ipv4Addr,
    id: u64,
    edge: u64,
}

impl ActivePeers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, id: u64, addr: SocketAddrV4, window: LivePosition) {
        let edge = window.max_piece.max(0) as u64;
        // Peers are IPv4-only today; IPv6 support would need `to_canonical()` here so an
        // IPv4-mapped address keys the same host.
        let host = *addr.ip();
        let replaced = self.peers.insert(
            id,
            ActivePeer {
                host,
                observed_bounds: u64::try_from(window.min_piece)
                    .ok()
                    .zip(u64::try_from(window.max_piece).ok())
                    .filter(|(min, max)| min <= max),
                min_piece: window.min_piece.max(0) as u64,
                max_piece: window.max_piece.max(0) as u64,
                unchoked: false,
                ever_unchoked: false,
                in_flight: BTreeSet::new(),
                delivery_ms: 0,
            },
        );
        self.unanswered.remove(&id);
        if replaced.is_some() && self.holds_top_edge(id) {
            // A re-registered id may have moved host; recompute rather than patch.
            self.rebuild_top_edges();
        } else {
            self.note_edge(HostEdge { host, id, edge });
        }
    }

    /// One clean, unhedged completion of a whole piece. Equal-sized live pieces make
    /// request-to-completion time a useful proxy for both latency and delivery rate.
    pub(crate) fn note_delivery(&mut self, id: u64, piece: u64, elapsed: Duration) {
        // A timed-out owner may still have a copy in flight after reassignment.
        // Its late reply cannot be timed against the replacement's request.
        if self
            .peers
            .iter()
            .any(|(&other, peer)| other != id && peer.in_flight.contains(&piece))
        {
            return;
        }
        if let Some(peer) = self.peers.get_mut(&id) {
            if peer.in_flight.contains(&piece) {
                let sample = elapsed.as_millis().clamp(25, 2_000) as u16;
                peer.delivery_ms = if peer.delivery_ms == 0 {
                    sample
                } else {
                    (peer.delivery_ms * 3 + sample) / 4
                };
            }
        }
    }

    /// Keep the half-timeout for an unmeasured pool. When a measured backup is fast
    /// relative to the timeout budget or the current owner, allow it to cover a late
    /// request after an adaptive grace period.
    pub(crate) fn hedge_delay(
        &self,
        piece: u64,
        scheduler: &Scheduler,
        timeout: Duration,
    ) -> Duration {
        let half = timeout / 2;
        let mut primary = None::<u16>;
        let mut backup = u16::MAX;
        for peer in self.peers.values() {
            if peer.in_flight.contains(&piece) {
                if peer.delivery_ms != 0 {
                    primary =
                        Some(primary.map_or(peer.delivery_ms, |cur| cur.min(peer.delivery_ms)));
                }
            } else if peer.delivery_ms != 0 && peer.has_request_room(piece, scheduler.max_in_flight)
            {
                backup = backup.min(peer.delivery_ms);
            }
        }
        let Some(primary) = primary else {
            return half;
        };
        if backup == u16::MAX {
            return half;
        }
        // Give a normally quick owner twice its observed delivery time (at least 250 ms).
        // Scale the backup threshold with `timeout` rather than a fixed LAN constant so
        // higher-RTT paths still hedge early when a backup can finish well inside the
        // remaining timeout, while avoiding early hedges onto sluggish backups behind a
        // fast primary.
        let grace = Duration::from_millis(primary.min(backup).max(125) as u64 * 2);
        let backup_time = Duration::from_millis(backup as u64);
        let worth_hedging = backup_time < half
            && (backup_time <= timeout / 4
                || backup_time <= Duration::from_millis(primary as u64 * 2));
        if worth_hedging && grace.saturating_add(backup_time) <= timeout {
            half.min(grace)
        } else {
            half
        }
    }

    /// Record whether peer `id` has unchoked us. Returns whether that changed.
    pub fn set_unchoked(&mut self, id: u64, unchoked: bool) -> bool {
        if let Some(peer) = self.peers.get_mut(&id) {
            let changed = peer.unchoked != unchoked;
            peer.unchoked = unchoked;
            if unchoked {
                peer.ever_unchoked = true;
            }
            changed
        } else {
            false
        }
    }

    pub fn update_window(&mut self, id: u64, min_piece: u64, max_piece: u64) {
        if let Some(peer) = self.peers.get_mut(&id) {
            peer.min_piece = min_piece;
            peer.max_piece = max_piece.max(min_piece);
            let vote = HostEdge {
                host: peer.host,
                id,
                edge: peer.max_piece,
            };
            self.note_edge(vote);
        }
    }

    /// The highest and second-highest advertised window edges across active hosts, or
    /// `None` with no peers. Each host contributes one edge, the highest among its
    /// connections (#598), so the second value always comes from a different host.
    pub fn top_two_edges(&self) -> Option<(u64, Option<u64>)> {
        let [first, second] = self.top_edges;
        first.map(|first| (first.edge, second.map(|second| second.edge)))
    }

    fn holds_top_edge(&self, id: u64) -> bool {
        self.top_edges.iter().flatten().any(|vote| vote.id == id)
    }

    /// Fold one connection's new edge into the per-host top two.
    ///
    /// Branch order follows the HAVE hot path (#598): the connection already holding a
    /// slot (a rising best connection) is checked by id first, then the top host, and
    /// only then the second slot, so the common case touches one or two slots.
    fn note_edge(&mut self, vote: HostEdge) {
        let [first, second] = &mut self.top_edges;
        let Some(high) = first else {
            *first = Some(vote);
            return;
        };
        if high.id == vote.id {
            // The top host's best connection moved. A slot's id keeps its host: a
            // re-registration of a slot holder rebuilds instead (see `insert`).
            if vote.edge < high.edge {
                return self.rebuild_top_edges();
            }
            high.edge = vote.edge;
            return;
        }
        if let Some(low) = second {
            if low.id == vote.id {
                if vote.edge < low.edge {
                    return self.rebuild_top_edges();
                }
                low.edge = vote.edge;
                if low.edge > high.edge {
                    std::mem::swap(high, low);
                }
                return;
            }
        }
        // `vote` holds no slot, so it can only raise its host's vote.
        if high.host == vote.host {
            if vote.edge > high.edge {
                *high = vote;
            }
        } else if vote.edge > high.edge {
            // A new top host. The old top becomes second, replacing either the old
            // second or this host's own weaker vote there.
            *second = Some(*high);
            *high = vote;
        } else if second.is_none_or(|low| vote.edge > low.edge) {
            // At most the second edge: a new or raised second vote, whether or not the
            // second slot already belonged to this host.
            *second = Some(vote);
        }
    }

    fn order(top: &mut [Option<HostEdge>; 2]) {
        if let [Some(high), Some(low)] = *top {
            if low.edge > high.edge {
                top.swap(0, 1);
            }
        }
    }

    /// Offer a vote from a host that is not in `top`.
    fn offer(top: &mut [Option<HostEdge>; 2], vote: HostEdge) {
        match *top {
            [None, _] => top[0] = Some(vote),
            [Some(high), _] if vote.edge > high.edge => {
                top[1] = top[0];
                top[0] = Some(vote);
            }
            [_, None] => top[1] = Some(vote),
            [_, Some(low)] if vote.edge > low.edge => top[1] = Some(vote),
            _ => {}
        }
    }

    /// Recompute the per-host top two in one pass without allocating. A host's running
    /// maximum only grows during the scan, and a host outside the top two stays below
    /// the second edge, so merging connections into the two held slots is exact.
    fn rebuild_top_edges(&mut self) {
        let mut top: [Option<HostEdge>; 2] = [None, None];
        for (&id, peer) in &self.peers {
            let vote = HostEdge {
                host: peer.host,
                id,
                edge: peer.max_piece,
            };
            let slot = top
                .iter()
                .position(|held| held.is_some_and(|held| held.host == vote.host));
            match slot {
                Some(slot) => {
                    if top[slot].is_some_and(|held| vote.edge > held.edge) {
                        top[slot] = Some(vote);
                        Self::order(&mut top);
                    }
                }
                None => Self::offer(&mut top, vote),
            }
        }
        self.top_edges = top;
    }

    pub fn assign(
        &mut self,
        scheduler: &mut Scheduler,
        next_needed: u64,
        head: u64,
    ) -> Vec<PeerAssignment> {
        self.assign_inner(scheduler, next_needed, head, None)
    }

    /// Admit only requests that fit the peer's currently available command slots.
    pub(crate) fn assign_with_queue_slots(
        &mut self,
        scheduler: &mut Scheduler,
        next_needed: u64,
        head: u64,
        queue_slots: &BTreeMap<u64, usize>,
    ) -> Vec<PeerAssignment> {
        self.assign_inner(scheduler, next_needed, head, Some(queue_slots))
    }

    fn assign_inner(
        &mut self,
        scheduler: &mut Scheduler,
        next_needed: u64,
        head: u64,
        queue_slots: Option<&BTreeMap<u64, usize>>,
    ) -> Vec<PeerAssignment> {
        if self.reissued.is_empty() {
            self.assign_plain(scheduler, next_needed, head, queue_slots)
        } else {
            self.assign_reissued(scheduler, next_needed, head, queue_slots)
        }
    }

    fn assign_plain(
        &mut self,
        scheduler: &mut Scheduler,
        next_needed: u64,
        head: u64,
        queue_slots: Option<&BTreeMap<u64, usize>>,
    ) -> Vec<PeerAssignment> {
        let views = self.peers.iter().map(|(&id, peer)| {
            (
                PeerView {
                    id,
                    min_piece: peer.min_piece,
                    max_piece: peer.max_piece,
                    unchoked: peer.unchoked,
                    in_flight: peer.in_flight.len(),
                },
                peer.delivery_ms,
            )
        });
        let assigned = scheduler.assign_inner::<true>(next_needed, head, views, queue_slots);
        let mut out = Vec::with_capacity(assigned.len());
        for (peer_id, piece) in assigned {
            if let Some(peer) = self.peers.get_mut(&peer_id) {
                peer.in_flight.insert(piece);
                out.push(PeerAssignment { peer_id, piece });
            } else {
                scheduler.on_drop(piece);
            }
        }
        out
    }

    /// Give each reissued piece to the best covering peer that has not gone silent on it,
    /// using the scheduler's delivery, capacity and window preferences.
    /// A piece with no such peer is left to the scheduler, which may ask a silent peer
    /// again as a last resort. Only runs while a timed-out piece is pending, so it is
    /// kept out of line; it copies the queue credits only when it places a piece.
    #[cold]
    #[inline(never)]
    fn assign_reissued(
        &mut self,
        scheduler: &mut Scheduler,
        next_needed: u64,
        head: u64,
        queue_slots: Option<&BTreeMap<u64, usize>>,
    ) -> Vec<PeerAssignment> {
        let passed = self.reissued.partition_point(|&(p, _)| p < next_needed);
        self.reissued.drain(..passed);
        let mut out = Vec::new();
        let mut credited: Option<BTreeMap<u64, usize>> = None;
        let mut at = 0;
        while at < self.reissued.len() {
            let piece = self.reissued[at].0;
            let end = at + self.reissued[at..].partition_point(|&(p, _)| p == piece);
            let placeable = piece <= head
                && !scheduler.requested.contains(&piece)
                && scheduler.completed.binary_search(&piece).is_err();
            let silent = &self.reissued[at..end];
            let slots = credited.as_ref().or(queue_slots);
            let best = self
                .peers
                .iter()
                .filter(|&(id, peer)| {
                    placeable
                        && peer.unchoked
                        && peer.min_piece <= piece
                        && piece <= peer.max_piece
                        && peer.in_flight.len() < scheduler.max_in_flight
                        && !silent.iter().any(|&(_, quiet)| quiet == *id)
                        && slots.is_none_or(|slots| slots.get(id).is_some_and(|&n| n > 0))
                })
                .min_by_key(|&(&id, peer)| {
                    (
                        reissue_rank(peer, peer.in_flight.len(), piece - next_needed, head),
                        std::cmp::Reverse(id),
                    )
                })
                .map(|(&id, _)| id);
            let Some(id) = best else {
                at = end;
                continue;
            };
            if let Some(peer) = self.peers.get_mut(&id) {
                peer.in_flight.insert(piece);
            }
            scheduler.requested.insert(piece);
            if let Some(slots) = queue_slots {
                let credits = credited.get_or_insert_with(|| slots.clone());
                if let Some(n) = credits.get_mut(&id) {
                    *n -= 1;
                }
            }
            out.push(PeerAssignment { peer_id: id, piece });
            // Placed: a later timeout records whichever peers hold it then.
            self.reissued.drain(at..end);
        }
        let rest = self.assign_plain(
            scheduler,
            next_needed,
            head,
            credited.as_ref().or(queue_slots),
        );
        if out.is_empty() {
            return rest;
        }
        out.extend(rest);
        out
    }

    /// Release only this peer's selected request when it was not enqueued.
    pub(crate) fn cancel_assignment(&mut self, id: u64, piece: u64) {
        if let Some(peer) = self.peers.get_mut(&id) {
            peer.in_flight.remove(&piece);
        }
    }

    /// Take every piece this peer was asked for. The caller decides which of them
    /// return to the free set.
    pub(crate) fn drain_in_flight(&mut self, id: u64) -> Vec<u64> {
        let Some(peer) = self.peers.get_mut(&id) else {
            return Vec::new();
        };
        if peer.in_flight.is_empty() {
            return Vec::new();
        }
        std::mem::take(&mut peer.in_flight).into_iter().collect()
    }

    pub(crate) fn has_in_flight(&self, id: u64, piece: u64) -> bool {
        self.peers
            .get(&id)
            .is_some_and(|peer| peer.in_flight.contains(&piece))
    }

    /// Whether any peer still holds an outstanding request for `piece`.
    pub(crate) fn piece_in_flight(&self, piece: u64) -> bool {
        self.peers
            .values()
            .any(|peer| peer.in_flight.contains(&piece))
    }

    /// Find a backup for a piece with exactly one outstanding request. Select
    /// among covering peers with free in-flight and command slots in one scan.
    #[cfg(test)]
    pub(crate) fn backup_peer(
        &self,
        piece: u64,
        scheduler: &Scheduler,
        head: u64,
        has_queue_room: impl Fn(u64) -> bool,
    ) -> Option<u64> {
        self.backup_peer_inner(piece, scheduler, head, true, has_queue_room)
    }

    /// Find a distinct backup peer for a cursor hedge even when a prior hedge already
    /// added a second holder. Every peer currently holding `piece` is skipped.
    pub(crate) fn hedge_backup_peer(
        &self,
        piece: u64,
        scheduler: &Scheduler,
        head: u64,
        has_queue_room: impl Fn(u64) -> bool,
    ) -> Option<u64> {
        self.backup_peer_inner(piece, scheduler, head, false, has_queue_room)
    }

    fn backup_peer_inner(
        &self,
        piece: u64,
        scheduler: &Scheduler,
        head: u64,
        single_owner_only: bool,
        has_queue_room: impl Fn(u64) -> bool,
    ) -> Option<u64> {
        if !scheduler.is_requested(piece) {
            return None;
        }
        let mut has_owner = false;
        let mut best = None;
        for (&id, peer) in &self.peers {
            if peer.in_flight.contains(&piece) {
                if single_owner_only && has_owner {
                    return None;
                }
                has_owner = true;
            } else if peer.has_request_room(piece, scheduler.max_in_flight) && has_queue_room(id) {
                // Prefer expected delivery, then available capacity and the earlier window end.
                let rank = (
                    delivery_cost(peer.delivery_ms, peer.in_flight.len(), 0),
                    peer.in_flight.len(),
                    peer.max_piece.min(head),
                    std::cmp::Reverse(id),
                );
                if best.is_none_or(|current| rank < current) {
                    best = Some(rank);
                }
            }
        }
        best.filter(|_| has_owner).map(|(_, _, _, id)| id.0)
    }

    /// Older retries without a live request still compete for slots before plain assignment.
    pub(crate) fn pending_retries<'a>(
        &'a self,
        scheduler: &'a Scheduler,
        next_needed: u64,
    ) -> impl Iterator<Item = u64> + 'a {
        self.reissued
            .chunk_by(|a, b| a.0 == b.0)
            .map(|group| group[0].0)
            .filter(move |&piece| {
                piece >= next_needed
                    && !scheduler.is_requested(piece)
                    && !scheduler.is_completed(piece)
            })
    }

    /// The peer that [`assign_reissued`](Self::assign_reissued) would place `piece` with if it
    /// timed out now, so a check made before the retry sees what the retry will do. Every peer
    /// holding the piece is passed over, and the peers are ranked as the retry ranks them, by
    /// the piece's distance from `next_needed`. For one piece of a batch, `reserved` is how many
    /// backups the batch already gave each peer, which take an in-flight slot and a command
    /// slot each, so `has_queue_room` is also told how many of the peer's command slots are
    /// spoken for.
    pub(crate) fn backup_peer_reserving(
        &self,
        piece: u64,
        scheduler: &Scheduler,
        next_needed: u64,
        head: u64,
        reserved: &BTreeMap<u64, usize>,
        has_queue_room: impl Fn(u64, usize) -> bool,
    ) -> Option<u64> {
        // Plain fallback can give a piece back to one holder without clearing the
        // earlier exclusions. Only timeout placement observes them, not cursor hedges.
        self.best_backup(
            piece,
            scheduler,
            next_needed,
            head,
            reserved,
            |id, taken| {
                self.reissued.binary_search(&(piece, id)).is_err() && has_queue_room(id, taken)
            },
        )
    }

    fn best_backup(
        &self,
        piece: u64,
        scheduler: &Scheduler,
        next_needed: u64,
        head: u64,
        reserved: &BTreeMap<u64, usize>,
        has_queue_room: impl Fn(u64, usize) -> bool,
    ) -> Option<u64> {
        if piece > head {
            return None;
        }
        let taken = |id: u64| reserved.get(&id).copied().unwrap_or(0);
        let distance = piece.saturating_sub(next_needed);
        let mut best = None;
        for (&id, peer) in &self.peers {
            if !peer.in_flight.contains(&piece)
                && peer.has_request_room(piece, scheduler.max_in_flight.saturating_sub(taken(id)))
                && has_queue_room(id, taken(id))
            {
                let rank = (
                    reissue_rank(peer, peer.in_flight.len() + taken(id), distance, head),
                    std::cmp::Reverse(id),
                );
                if best.is_none_or(|current| rank < current) {
                    best = Some(rank);
                }
            }
        }
        best.map(|(_, id)| id.0)
    }

    /// Whether [`claim`](Self::claim) would give `piece` to `id` with `taken` of its in-flight
    /// slots already spoken for. Read-only, for predicting a placement.
    pub(crate) fn can_claim(
        &self,
        id: u64,
        piece: u64,
        scheduler: &Scheduler,
        taken: usize,
    ) -> bool {
        !scheduler.is_completed(piece)
            && self.peers.get(&id).is_some_and(|peer| {
                peer.has_request_room(piece, scheduler.max_in_flight.saturating_sub(taken))
                    && !peer.in_flight.contains(&piece)
            })
    }

    /// Give `piece` to `id` when that peer can request it and has a free slot.
    /// Records the scheduler request.
    pub(crate) fn claim(&mut self, id: u64, piece: u64, scheduler: &mut Scheduler) -> bool {
        if scheduler.is_completed(piece) {
            return false;
        }
        let Some(peer) = self.peers.get_mut(&id) else {
            return false;
        };
        if !peer.has_request_room(piece, scheduler.max_in_flight) || peer.in_flight.contains(&piece)
        {
            return false;
        }
        peer.in_flight.insert(piece);
        scheduler.hold_request(piece);
        true
    }

    pub fn remove(&mut self, id: u64) -> Vec<u64> {
        let Some(peer) = self.peers.remove(&id) else {
            return Vec::new();
        };
        self.unanswered.remove(&id);
        if self.holds_top_edge(id) {
            self.rebuild_top_edges();
        }
        peer.in_flight.into_iter().collect()
    }

    pub fn in_flight_count(&self, id: u64) -> usize {
        self.peers
            .get(&id)
            .map(|peer| peer.in_flight.len())
            .unwrap_or(0)
    }

    /// Whether peer `id` has unchoked us.
    pub fn is_unchoked(&self, id: u64) -> bool {
        self.peers.get(&id).is_some_and(|peer| peer.unchoked)
    }

    /// Whether peer `id` has ever unchoked us during this admission.
    pub fn ever_unchoked(&self, id: u64) -> bool {
        self.peers.get(&id).is_some_and(|peer| peer.ever_unchoked)
    }

    /// A piece finished: clear it from every peer's in-flight set (it may be tracked against
    /// more than one peer after a timeout re-request). Keeps a slow peer's slot occupied until
    /// the piece it was asked for actually lands, so [`assign`](Self::assign) keeps steering
    /// new work to faster peers.
    pub fn complete_everywhere(&mut self, piece: u64) {
        self.release_everywhere(piece);
        if !self.reissued.is_empty() {
            self.forget_reissued(piece);
        }
    }

    /// Clear `piece` from every peer's in-flight set but keep the record of peers that
    /// went silent on it, so a retry released for lack of capacity still avoids them.
    pub fn release_everywhere(&mut self, piece: u64) {
        for peer in self.peers.values_mut() {
            peer.in_flight.remove(&piece);
        }
    }

    #[cold]
    #[inline(never)]
    fn forget_reissued(&mut self, piece: u64) {
        let start = self.reissued.partition_point(|&(p, _)| p < piece);
        let end = self.reissued.partition_point(|&(p, _)| p <= piece);
        self.reissued.drain(start..end);
    }

    /// The requests for `due` timed out at `now`. Count it against each peer that holds one of
    /// them, once however many it holds and at most once per `timeout`, unless `delivering`
    /// says that the peer is still sending. Decides only which peer to replace first: request
    /// placement does not read it.
    pub(crate) fn note_timeout(
        &mut self,
        due: &[u64],
        now: std::time::Instant,
        timeout: std::time::Duration,
        delivering: impl Fn(u64) -> bool,
    ) {
        for (&id, peer) in &self.peers {
            if !due.iter().any(|piece| peer.in_flight.contains(piece)) {
                continue;
            }
            if delivering(id) {
                self.unanswered.remove(&id);
                continue;
            }
            match self.unanswered.entry(id) {
                Entry::Vacant(entry) => {
                    entry.insert((1, now));
                }
                Entry::Occupied(mut entry) => {
                    let (count, last) = entry.get_mut();
                    if now.saturating_duration_since(*last) >= timeout {
                        *count = count.saturating_add(1);
                        *last = now;
                    }
                }
            }
        }
    }

    /// Peer `id` sent bytes that we did not have, so it does serve us.
    pub(crate) fn note_answered(&mut self, id: u64) {
        if !self.unanswered.is_empty() {
            self.unanswered.remove(&id);
        }
    }

    /// Request timeouts in a row that peer `id` left unanswered.
    pub(crate) fn unanswered_timeouts(&self, id: u64) -> u32 {
        self.unanswered.get(&id).map_or(0, |&(count, _)| count)
    }

    /// A request for `piece` timed out: requeue it, and prefer a covering peer other than
    /// the one still holding its stale slot. Without this, a peer that advertises a piece
    /// but never sends it can win every retry on spare capacity and wedge the cursor.
    pub fn reissue(&mut self, scheduler: &mut Scheduler, piece: u64) {
        scheduler.on_drop(piece);
        for (&id, peer) in &self.peers {
            if peer.in_flight.contains(&piece) {
                if let Err(at) = self.reissued.binary_search(&(piece, id)) {
                    self.reissued.insert(at, (piece, id));
                }
            }
        }
    }

    /// Drop in-flight bookkeeping for pieces below `floor` from every peer — call after the
    /// playback cursor jumps forward (a skip past an evicted gap) so stale slots don't wrongly
    /// suppress a peer's capacity forever.
    pub fn prune_below(&mut self, floor: u64) {
        for peer in self.peers.values_mut() {
            peer.in_flight.retain(|&p| p >= floor);
        }
        let passed = self.reissued.partition_point(|&(p, _)| p < floor);
        self.reissued.drain(..passed);
    }

    /// How many peers hold an in-flight request for `piece`. O(peers); for read-time
    /// snapshots only (#705), never the request path.
    pub fn in_flight_peers(&self, piece: u64) -> u32 {
        self.peers
            .values()
            .filter(|peer| peer.in_flight.contains(&piece))
            .count() as u32
    }

    /// Whether any unchoked peer's advertised window currently covers `piece` (can serve it).
    pub fn any_unchoked_covers(&self, piece: u64) -> bool {
        self.peers
            .values()
            .any(|p| p.unchoked && p.min_piece <= piece && piece <= p.max_piece)
    }

    /// Record window observations independently of scheduler coverage and inferred heads.
    pub fn observe_window(&mut self, id: u64, bounds: Option<(u64, u64)>) {
        if let Some(peer) = self.peers.get_mut(&id) {
            peer.observed_bounds = bounds.filter(|(min, max)| min <= max);
        }
    }

    /// Latest complete window advertised by this peer.
    pub(crate) fn observed_window(&self, id: u64) -> Option<(u64, u64)> {
        self.peers.get(&id)?.observed_bounds
    }

    /// Bounds advertised by currently unchoked peers; invalid signed windows stay unknown.
    pub fn coverage_bounds(&self) -> Option<(u64, u64)> {
        self.peers
            .values()
            .filter(|peer| peer.unchoked)
            .filter_map(|peer| peer.observed_bounds)
            .reduce(|(a, b), (c, d)| (a.min(c), b.max(d)))
    }

    /// The lowest piece index any unchoked peer can currently serve (min of their windows), or
    /// `None` if no peer is unchoked — the skip target when the needed piece has been evicted
    /// from every window.
    pub fn lowest_covered_piece(&self) -> Option<u64> {
        self.peers
            .values()
            .filter(|p| p.unchoked)
            .map(|p| p.min_piece)
            .min()
    }
}

/// How well `peer` suits a piece placed again, lowest first: expected delivery, then how many
/// requests it already has (`occupied`), then the earlier window end. One ranking for the
/// placement and for the check that predicts it, so the two cannot choose differently.
fn reissue_rank(
    peer: &ActivePeer,
    occupied: usize,
    distance: u64,
    head: u64,
) -> (usize, usize, u64) {
    (
        delivery_cost(peer.delivery_ms, occupied, distance),
        occupied,
        peer.max_piece.min(head),
    )
}

fn delivery_cost(delivery_ms: u16, occupied: usize, distance: u64) -> usize {
    if distance >= NEAR_CURSOR_PIECES {
        return 0;
    }
    let estimate = if delivery_ms == 0 {
        UNKNOWN_DELIVERY_MS
    } else {
        delivery_ms
    };
    usize::from(estimate) * (occupied.min(7) + 1)
}

impl Scheduler {
    /// `max_in_flight` is the per-peer cap on outstanding requests.
    pub fn new(max_in_flight: usize) -> Self {
        Scheduler {
            max_in_flight: max_in_flight.max(1),
            requested: BTreeSet::new(),
            completed: Vec::new(),
        }
    }

    /// Decide requests to issue this tick. Considers pieces in `[next_needed, head]` (the
    /// part of the live window we still want, lowest-first for in-order playback) and
    /// assigns each not-yet-requested piece to an unchoked peer that covers it and still
    /// has spare in-flight capacity. Returns `(peer_id, piece)` pairs and records them as
    /// in-flight.
    pub fn assign(&mut self, next_needed: u64, head: u64, peers: &[PeerView]) -> Vec<(u64, u64)> {
        self.assign_inner::<false>(
            next_needed,
            head,
            peers.iter().copied().map(|peer| (peer, 0)),
            None,
        )
    }

    /// Queue credits constrain admission; reserved pieces do not consume its bounded scan.
    #[cfg(test)]
    pub(crate) fn assign_with_queue_slots(
        &mut self,
        next_needed: u64,
        head: u64,
        peers: &[PeerView],
        queue_slots: &BTreeMap<u64, usize>,
    ) -> Vec<(u64, u64)> {
        self.assign_inner::<false>(
            next_needed,
            head,
            peers.iter().copied().map(|peer| (peer, 0)),
            Some(queue_slots),
        )
    }

    fn assign_inner<const WEIGHTED: bool>(
        &mut self,
        next_needed: u64,
        head: u64,
        peers: impl Iterator<Item = (PeerView, u16)>,
        queue_slots: Option<&BTreeMap<u64, usize>>,
    ) -> Vec<(u64, u64)> {
        // Drop bookkeeping for pieces we've moved past.
        self.requested.retain(|&p| p >= next_needed);
        // Usually output has drained past every remembered piece: clear without a search.
        if self
            .completed
            .last()
            .is_some_and(|&last| last < next_needed)
        {
            self.completed.clear();
        } else if self
            .completed
            .first()
            .is_some_and(|&first| first < next_needed)
        {
            let passed = self.completed.partition_point(|&p| p < next_needed);
            self.completed.drain(..passed);
        }

        // At the live edge many turns have no new piece. Prune above, then
        // avoid building the capacity table until there is something to assign.
        if next_needed > head {
            return Vec::new();
        }

        // Remaining capacity per peer for this tick (only unchoked peers can serve).
        let mut cap: Vec<_> = peers
            .filter(|(p, _)| p.unchoked)
            .map(|(p, delivery)| {
                let spare = self.max_in_flight.saturating_sub(p.in_flight);
                let slots = match queue_slots {
                    Some(slots) => slots.get(&p.id).copied().unwrap_or(0),
                    None => spare,
                };
                AssignmentCapacity {
                    id: p.id,
                    min_piece: p.min_piece,
                    max_piece: p.max_piece,
                    spare,
                    slots,
                    delivery_ms: delivery,
                }
            })
            .collect();

        // Keep the original remaining-spare scan for unconstrained calls. Credited
        // turns must also pass reservations made on earlier worker turns, without
        // letting an untrusted head or reserved piece extend the scan indefinitely.
        let total_spare: u64 = cap.iter().map(|peer| peer.spare as u64).sum();
        let scan_slots = if queue_slots.is_some() {
            // The original empty-batch policy horizon, independent of queue slots.
            cap.iter().fold(0_u64, |total, _| {
                total.saturating_add(self.max_in_flight as u64)
            })
        } else {
            total_spare
        };
        let scan_ceiling = head.min(next_needed.saturating_add(scan_slots));
        let mut ceiling = head.min(next_needed.saturating_add(total_spare));

        let mut out = Vec::new();
        let mut piece = next_needed;
        while piece <= ceiling {
            if self.requested.contains(&piece)
                || (!self.completed.is_empty() && self.completed.binary_search(&piece).is_ok())
            {
                // A prior admission used policy capacity, not a new scan position.
                // For unconstrained calls scan_ceiling equals the original ceiling.
                ceiling = ceiling.saturating_add(1).min(scan_ceiling);
            } else {
                // Near the cursor, favor expected delivery time accounting for queued
                // work. Spare capacity spreads the remaining load. Earliest window end
                // breaks ties so narrower peers contribute while they still cover a piece.
                let horizon = ceiling;
                let distance = piece - next_needed;
                if let Some(slot) = cap
                    .iter_mut()
                    .filter(|peer| {
                        peer.spare > 0
                            && peer.slots > 0
                            && peer.min_piece <= piece
                            && piece <= peer.max_piece
                    })
                    .max_by_key(|peer| {
                        let time = if WEIGHTED {
                            delivery_cost(
                                peer.delivery_ms,
                                self.max_in_flight - peer.spare,
                                distance,
                            )
                        } else {
                            0
                        };
                        (
                            std::cmp::Reverse(time),
                            peer.spare,
                            std::cmp::Reverse(peer.max_piece.min(horizon)),
                        )
                    })
                {
                    out.push((slot.id, piece));
                    slot.spare -= 1;
                    slot.slots -= 1;
                    self.requested.insert(piece);
                }
            }
            // A window ending at u64::MAX must end the scan, not overflow or wrap.
            let Some(next) = piece.checked_add(1) else {
                break;
            };
            piece = next;
        }
        out
    }

    /// A request finished without the reassembler holding the piece: free its slot and
    /// leave the piece requestable.
    pub fn on_complete(&mut self, piece: u64) {
        self.requested.remove(&piece);
    }

    /// A request completed and the reassembler holds the piece until output drains past
    /// it (#521, #597): remember it rather than re-request it on a later turn.
    pub fn on_complete_held(&mut self, piece: u64) {
        self.requested.remove(&piece);
        // Completions arrive almost in order: the common case is an append.
        if self.completed.last().is_none_or(|&last| last < piece) {
            self.completed.push(piece);
        } else if let Err(at) = self.completed.binary_search(&piece) {
            self.completed.insert(at, piece);
        }
    }

    /// A request failed / the peer dropped: requeue the piece for reassignment.
    pub fn on_drop(&mut self, piece: u64) {
        self.requested.remove(&piece);
        if let Ok(at) = self.completed.binary_search(&piece) {
            self.completed.remove(at);
        }
    }

    /// Keep `piece` out of the free set without assigning a peer.
    pub(crate) fn hold_request(&mut self, piece: u64) {
        self.requested.insert(piece);
    }

    pub(crate) fn is_completed(&self, piece: u64) -> bool {
        !self.completed.is_empty() && self.completed.binary_search(&piece).is_ok()
    }

    /// Every outstanding request was tied to a peer that dropped. Requeue all pieces so
    /// another peer can be assigned from the same playback cursor.
    pub fn clear_in_flight(&mut self) {
        self.requested.clear();
    }

    /// Whether `piece` is outstanding (for read-time snapshots).
    pub fn is_requested(&self, piece: u64) -> bool {
        self.requested.contains(&piece)
    }

    /// Pieces currently outstanding (for tests / metrics).
    pub fn in_flight_count(&self) -> usize {
        self.requested.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(id: u64, min: u64, max: u64, unchoked: bool, in_flight: usize) -> PeerView {
        PeerView {
            id,
            min_piece: min,
            max_piece: max,
            unchoked,
            in_flight,
        }
    }

    #[test]
    fn measured_delivery_wins_urgent_pieces_without_stranding_narrow_peers() {
        let peers = [(peer(1, 0, 3, true, 0), 800), (peer(2, 0, 10, true, 0), 80)];
        let assigned = Scheduler::new(4).assign_inner::<true>(0, 10, peers.into_iter(), None);
        assert_eq!(assigned[0], (2, 0));
        assert!(assigned.iter().any(|&(id, _)| id == 1));
    }

    /// Bounded synthetic measurement of the steady-state scheduling turn: assign up to the
    /// head, complete every assignment, and drain the cursor past them (as output does).
    /// Run with `cargo test --release --locked -p ace-swarm scheduler_assignment_measurement
    /// -- --ignored --nocapture`.
    #[test]
    #[ignore = "bounded synthetic measurement; run in release with --ignored --nocapture"]
    fn scheduler_assignment_measurement() {
        use std::hint::black_box;
        use std::time::Instant;
        const TURNS: u64 = 2_000_000;
        const RUNS: usize = 7;
        let peers: Vec<PeerView> = (1..=4)
            .map(|id| peer(id, 0, u64::MAX / 2, true, 0))
            .collect();
        let mut per_turn = Vec::with_capacity(RUNS);
        let mut assigned_total = 0usize;
        for _ in 0..RUNS {
            let mut s = Scheduler::new(256);
            let (mut next, mut head) = (0u64, 8u64);
            let start = Instant::now();
            for turn in 0..TURNS {
                let got = s.assign(black_box(next), black_box(head), black_box(&peers));
                assigned_total += got.len();
                let mut drained = next;
                for &(_, piece) in &got {
                    // The production completion path for an assembled piece (#597).
                    s.on_complete_held(piece);
                    drained = drained.max(piece + 1);
                }
                next = drained;
                // About one new live piece per two turns.
                head += turn & 1;
            }
            per_turn.push(start.elapsed().as_nanos() as f64 / TURNS as f64);
        }
        per_turn.sort_by(f64::total_cmp);
        eprintln!(
            "scheduler_assignment_measurement: turns={TURNS} runs={RUNS} ns/turn min={:.1} median={:.1} max={:.1} assigned={}",
            per_turn[0],
            per_turn[RUNS / 2],
            per_turn[RUNS - 1],
            black_box(assigned_total)
        );
    }

    /// Bounded synthetic measurement of completions ahead of a stalled cursor (#597): the
    /// cursor piece is held back for `STALL` turns while later pieces complete, then
    /// output drains past every consecutive completed piece. Reports the turn cost and
    /// the pieces assigned again after they completed (wasted downloads) for the plain
    /// completion path and the held path production uses. Run with `cargo test --release
    /// --locked -p ace-swarm scheduler_stalled_cursor_measurement -- --ignored --nocapture`.
    #[test]
    #[ignore = "bounded synthetic measurement; run in release with --ignored --nocapture"]
    fn scheduler_stalled_cursor_measurement() {
        use std::hint::black_box;
        use std::time::Instant;
        const TURNS: u64 = 200_000;
        const RUNS: usize = 7;
        const STALL: u64 = 16;
        let peers: Vec<PeerView> = (1..=4)
            .map(|id| peer(id, 0, u64::MAX / 2, true, 0))
            .collect();
        type Complete = fn(&mut Scheduler, u64);
        let modes: [(&str, Complete); 2] = [
            ("plain", Scheduler::on_complete),
            ("held", Scheduler::on_complete_held),
        ];
        for (name, complete) in modes {
            let mut per_turn = Vec::with_capacity(RUNS);
            let (mut assigned, mut wasted) = (0u64, 0u64);
            for _ in 0..RUNS {
                let mut s = Scheduler::new(256);
                // Completed pieces at or past the cursor, as the reassembler holds them.
                let mut done = std::collections::VecDeque::<bool>::new();
                let (mut next, mut head, mut stalled) = (0u64, 64u64, 0u64);
                let start = Instant::now();
                for turn in 0..TURNS {
                    for (_, piece) in s.assign(black_box(next), black_box(head), &peers) {
                        assigned += 1;
                        let slot = (piece - next) as usize;
                        if done.len() <= slot {
                            done.resize(slot + 1, false);
                        }
                        if done[slot] {
                            wasted += 1;
                        }
                        if piece == next {
                            // The cursor piece arrives only after the stall.
                            continue;
                        }
                        done[slot] = true;
                        complete(&mut s, piece);
                    }
                    stalled += 1;
                    if stalled >= STALL {
                        stalled = 0;
                        // The cursor piece lands; output drains every consecutive piece.
                        complete(&mut s, next);
                        if done.is_empty() {
                            done.push_back(true);
                        }
                        done[0] = true;
                        while done.front() == Some(&true) {
                            done.pop_front();
                            next += 1;
                        }
                    }
                    head += turn & 1;
                }
                per_turn.push(start.elapsed().as_nanos() as f64 / TURNS as f64);
            }
            per_turn.sort_by(f64::total_cmp);
            eprintln!(
                "scheduler_stalled_cursor_measurement: mode={name} turns={TURNS} runs={RUNS} stall={STALL} ns/turn min={:.1} median={:.1} max={:.1} assigned={assigned} wasted={wasted} wasted_pct={:.1}",
                per_turn[0],
                per_turn[RUNS / 2],
                per_turn[RUNS - 1],
                100.0 * wasted as f64 / assigned.max(1) as f64
            );
        }
    }

    /// Bounded synthetic measurement of one HAVE turn on the active-peer set (#560): a
    /// window update, the trusted-head edge query, and assignment, at the default and at
    /// the maximum active-upstream count, plus a #598 case with two connections per host
    /// and an occasional shrink (one in 64 turns) that forces a rebuild. Run with `cargo
    /// test --release --locked -p ace-swarm live_head_have_measurement -- --ignored
    /// --nocapture`.
    #[test]
    #[ignore = "bounded synthetic measurement; run in release with --ignored --nocapture"]
    fn live_head_have_measurement() {
        use std::hint::black_box;
        use std::time::Instant;
        const TURNS: u64 = 200_000;
        const RUNS: usize = 9;
        // (peers, connections per host, shrink every n turns; 0 = never)
        for (peer_count, per_host, shrink_every) in [(4u64, 1u64, 0u64), (256, 1, 0), (8, 2, 64)] {
            let mut per_turn = Vec::with_capacity(RUNS);
            let mut sink = 0u64;
            for _ in 0..RUNS {
                let mut peers = ActivePeers::new();
                for id in 1..=peer_count {
                    let host = id.div_ceil(per_host) as u32;
                    peers.insert(id, host_addr(host, 6000 + id as u16), win(0, 8));
                    peers.set_unchoked(id, true);
                }
                let mut scheduler = Scheduler::new(256);
                let mut next = 0u64;
                let start = Instant::now();
                for turn in 0..TURNS {
                    let edge = 8 + turn;
                    let id = black_box(1 + turn % peer_count);
                    let shrink = shrink_every != 0 && turn % shrink_every == shrink_every - 1;
                    let advertised = if shrink { edge / 2 } else { edge };
                    peers.update_window(id, 0, advertised);
                    if let Some((first, second)) = peers.top_two_edges() {
                        sink = sink.wrapping_add(first ^ second.unwrap_or(0));
                    }
                    for got in peers.assign(&mut scheduler, next, edge) {
                        scheduler.on_complete(got.piece);
                        peers.complete_everywhere(got.piece);
                        next = next.max(got.piece + 1);
                    }
                }
                per_turn.push(start.elapsed().as_nanos() as f64 / TURNS as f64);
            }
            per_turn.sort_by(f64::total_cmp);
            eprintln!(
                "live_head_have_measurement: peers={peer_count} per_host={per_host} shrink_every={shrink_every} turns={TURNS} runs={RUNS} ns/turn min={:.1} median={:.1} max={:.1} sink={}",
                per_turn[0],
                per_turn[RUNS / 2],
                per_turn[RUNS - 1],
                black_box(sink)
            );
        }
    }

    #[test]
    fn equal_capacity_uses_the_narrow_window_before_stranding_its_slot() {
        for max_in_flight in [1, 2] {
            for next_needed in [0, u64::MAX - 2] {
                let head = next_needed + max_in_flight;
                let narrow = peer(1, next_needed, next_needed, true, 0);
                let broad = peer(2, next_needed, head, true, 0);
                for views in [[narrow, broad], [broad, narrow]] {
                    let mut scheduler = Scheduler::new(max_in_flight as usize);
                    let got = scheduler.assign(next_needed, head, &views);
                    // Only the broad peer serves the later pieces; giving it the cursor
                    // would leave the narrow peer's usable slot idle this pass.
                    let expected: Vec<_> = std::iter::once((1, next_needed))
                        .chain((next_needed + 1..=head).map(|piece| (2, piece)))
                        .collect();
                    assert_eq!(got, expected);
                    assert_eq!(scheduler.in_flight_count(), expected.len());
                }
            }
        }
    }

    #[test]
    fn narrower_window_does_not_override_spare_capacity_or_equal_window_ties() {
        let mut scheduler = Scheduler::new(2);
        assert_eq!(
            scheduler.assign(0, 0, &[peer(1, 0, 0, true, 1), peer(2, 0, 9, true, 0)]),
            vec![(2, 0)]
        );

        // Exact ties keep the existing last-view preference.
        for views in [
            [peer(1, 0, 9, true, 0), peer(2, 0, 9, true, 0)],
            [peer(2, 0, 9, true, 0), peer(1, 0, 9, true, 0)],
        ] {
            let mut scheduler = Scheduler::new(1);
            assert_eq!(scheduler.assign(0, 0, &views), vec![(views[1].id, 0)]);
        }

        // Window differences beyond this pass's ceiling are irrelevant to it.
        for views in [
            [peer(1, 0, 2, true, 0), peer(2, 0, u64::MAX, true, 0)],
            [peer(2, 0, u64::MAX, true, 0), peer(1, 0, 2, true, 0)],
        ] {
            let mut scheduler = Scheduler::new(1);
            let assigned = scheduler.assign(0, u64::MAX, &views);
            assert_eq!(assigned, vec![(views[1].id, 0), (views[0].id, 1)]);
        }
    }

    #[test]
    fn window_tie_break_respects_queue_slots() {
        // A narrow peer without a queue credit cannot take the cursor; the broad one does.
        let mut scheduler = Scheduler::new(1);
        let slots = BTreeMap::from([(1, 0), (2, 1)]);
        assert_eq!(
            scheduler.assign_with_queue_slots(
                0,
                1,
                &[peer(1, 0, 0, true, 0), peer(2, 0, 1, true, 0)],
                &slots
            ),
            vec![(2, 0)]
        );
    }

    #[test]
    fn assigns_up_to_in_flight_cap_for_one_peer() {
        let mut s = Scheduler::new(3);
        let got = s.assign(0, 100, &[peer(1, 0, 100, true, 0)]);
        assert_eq!(got, vec![(1, 0), (1, 1), (1, 2)]); // capped at 3
    }

    #[test]
    fn skips_choked_peers() {
        let mut s = Scheduler::new(5);
        assert!(s.assign(0, 10, &[peer(1, 0, 10, false, 0)]).is_empty());
    }

    #[test]
    fn does_not_schedule_beyond_a_bounded_window_ahead_of_the_cursor() {
        // A hostile peer can advertise an implausibly large head while only actually covering
        // a far-away piece. The scheduler must bound its scan to a window ahead of the cursor
        // rather than iterating toward the advertised head, so nothing is assigned this tick.
        let mut s = Scheduler::new(4);
        let far = peer(1, 100_000, 100_000, true, 0);
        assert!(s.assign(0, 200_000, &[far]).is_empty());
    }

    #[test]
    fn a_huge_head_stays_bounded_and_returns_promptly() {
        // With an absurd head (e.g. a Have(u32::MAX)-driven jump), scheduling must still only
        // consider a bounded batch — never spin over billions of piece indices.
        let mut s = Scheduler::new(4);
        let p = peer(1, 0, u64::MAX, true, 0);
        let got = s.assign(0, u64::MAX, &[p]);
        assert_eq!(got, vec![(1, 0), (1, 1), (1, 2), (1, 3)]);
    }

    #[test]
    fn respects_peer_window() {
        let mut s = Scheduler::new(10);
        // Peer only covers [5,7]; we need from 0.
        let got = s.assign(0, 20, &[peer(1, 5, 7, true, 0)]);
        assert_eq!(got, vec![(1, 5), (1, 6), (1, 7)]);
    }

    #[test]
    fn never_double_requests_a_piece() {
        let mut s = Scheduler::new(2);
        let first = s.assign(0, 100, &[peer(1, 0, 100, true, 0)]);
        assert_eq!(first, vec![(1, 0), (1, 1)]);
        // Same pieces still in flight (peer reports in_flight=2): nothing new for piece 0/1.
        let second = s.assign(0, 100, &[peer(1, 0, 100, true, 2)]);
        assert!(second.is_empty());
    }

    #[test]
    fn distributes_across_peers_by_spare_capacity() {
        let mut s = Scheduler::new(2);
        // p1 already has 1 in flight (1 spare); p2 idle (2 spare). p2 should get the first.
        let got = s.assign(
            0,
            100,
            &[peer(1, 0, 100, true, 1), peer(2, 0, 100, true, 0)],
        );
        // 3 total spare slots → 3 assignments for pieces 0,1,2
        assert_eq!(got.len(), 3);
        let pieces: Vec<u64> = got.iter().map(|(_, pc)| *pc).collect();
        assert_eq!(pieces, vec![0, 1, 2]);
        // p2 (more spare) takes the first piece.
        assert_eq!(got[0].0, 2);
    }

    #[test]
    fn on_drop_requeues_and_on_complete_frees() {
        let mut s = Scheduler::new(1);
        assert_eq!(s.assign(0, 10, &[peer(1, 0, 10, true, 0)]), vec![(1, 0)]);
        assert_eq!(s.in_flight_count(), 1);
        // Dropped → can be reassigned (peer now idle again).
        s.on_drop(0);
        assert_eq!(s.assign(0, 10, &[peer(1, 0, 10, true, 0)]), vec![(1, 0)]);
        // Completed → advancing next_needed past it, no re-request.
        s.on_complete(0);
        let next = s.assign(1, 10, &[peer(1, 0, 10, true, 0)]);
        assert_eq!(next, vec![(1, 1)]);
    }

    #[test]
    fn withheld_completion_ahead_of_cursor_is_not_requested_again() {
        // #521: while the startup decision withholds output, a completed piece stays at
        // or beyond next_needed. It must not be requested again.
        let mut s = Scheduler::new(1);
        let peers = [peer(1, 0, 10, true, 0)];
        assert_eq!(s.assign(0, 10, &peers), vec![(1, 0)]);
        s.on_complete_held(0);
        assert_eq!(s.assign(0, 10, &peers), vec![(1, 1)]);
        assert_eq!(s.in_flight_count(), 1, "completed pieces are not in flight");
        // A completed piece later rejected or lost is dropped and becomes requestable.
        s.on_complete_held(1);
        s.on_drop(0);
        assert_eq!(s.assign(0, 10, &peers), vec![(1, 0)]);
        // Once the cursor passes completed pieces, their bookkeeping is pruned.
        s.on_complete_held(0);
        assert_eq!(s.assign(2, 10, &peers), vec![(1, 2)]);
        assert!(s.completed.is_empty());
        // Retained completions survive clearing in-flight work on reconnect.
        s.on_complete_held(2);
        s.clear_in_flight();
        assert_eq!(s.assign(2, 10, &peers), vec![(1, 3)]);
    }

    #[test]
    fn held_completions_out_of_order_stay_sorted_and_deduplicated() {
        // #597: completions arrive mostly in order, sometimes out of order or repeated.
        let mut s = Scheduler::new(1);
        for piece in [3, 5, 4, 5, 1, 3] {
            s.on_complete_held(piece);
        }
        assert_eq!(s.completed, vec![1, 3, 4, 5]);
        s.on_drop(4);
        assert_eq!(s.completed, vec![1, 3, 5]);
        let peers = [peer(1, 0, 10, true, 0)];
        assert_eq!(s.assign(2, 10, &peers), vec![(1, 2)]);
        assert_eq!(s.completed, vec![3, 5], "pruned below the cursor");
    }

    #[test]
    fn clear_in_flight_requeues_every_outstanding_piece_after_peer_drop() {
        let mut s = Scheduler::new(3);
        assert_eq!(
            s.assign(0, 10, &[peer(1, 0, 10, true, 0)]),
            vec![(1, 0), (1, 1), (1, 2)]
        );
        assert_eq!(s.in_flight_count(), 3);

        s.clear_in_flight();

        assert_eq!(s.in_flight_count(), 0);
        assert_eq!(
            s.assign(0, 10, &[peer(2, 0, 10, true, 0)]),
            vec![(2, 0), (2, 1), (2, 2)]
        );
    }

    fn addr() -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)
    }

    /// A synthetic private-range address; `host` picks the host, `port` the connection.
    fn host_addr(host: u32, port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::from(0x0a00_0000 | host), port)
    }

    fn win(min: i64, max: i64) -> LivePosition {
        LivePosition {
            min_piece: min,
            max_piece: max,
            position: -1,
            distance_from_source: 1,
        }
    }

    /// Active peers `1..=windows.len()` at `addr()`, inserted in order and then all unchoked.
    fn unchoked_peers(windows: &[(i64, i64)]) -> ActivePeers {
        let mut active = ActivePeers::new();
        for (id, &(min, max)) in (1..).zip(windows) {
            active.insert(id, addr(), win(min, max));
        }
        for id in 1..=windows.len() as u64 {
            active.set_unchoked(id, true);
        }
        active
    }

    #[test]
    fn timeout_rerequest_prefers_a_different_peer_via_spare_capacity() {
        // Peer 1 was asked for piece 5 but never delivered (still in-flight). On re-request,
        // the scheduler must NOT pick peer 1 again while idle peer 2 also covers the piece.
        let mut ap = unchoked_peers(&[(0, 100)]);
        let mut s = Scheduler::new(4);
        // Only peer 1 is present, so it gets piece 5.
        let first = ap.assign(&mut s, 5, 5);
        assert_eq!(
            first,
            vec![PeerAssignment {
                peer_id: 1,
                piece: 5
            }]
        );
        // A second, idle peer joins that also covers the piece.
        ap.insert(2, addr(), win(0, 100));
        ap.set_unchoked(2, true);
        // Piece 5 timed out: requeue globally but keep peer 1's slot occupied.
        s.on_drop(5);
        // Re-assign: peer 1 still shows piece 5 in-flight (less spare) -> peer 2 gets it.
        let retry = ap.assign(&mut s, 5, 5);
        assert_eq!(
            retry,
            vec![PeerAssignment {
                peer_id: 2,
                piece: 5
            }]
        );
        // When it finally lands, both peers' slots for piece 5 clear.
        ap.complete_everywhere(5);
        assert_eq!(ap.in_flight_count(1), 0);
        assert_eq!(ap.in_flight_count(2), 0);
    }

    #[test]
    fn lowest_covered_and_coverage_reflect_unchoked_windows() {
        let mut ap = ActivePeers::new();
        ap.insert(1, addr(), win(50, 100));
        ap.insert(2, addr(), win(80, 130));
        assert!(!ap.any_unchoked_covers(90)); // nobody unchoked yet
        assert_eq!(ap.lowest_covered_piece(), None);
        ap.set_unchoked(2, true);
        assert!(ap.any_unchoked_covers(90)); // peer 2 covers 90
        assert!(!ap.any_unchoked_covers(60)); // 60 only in peer 1's window, still choked
        assert_eq!(ap.lowest_covered_piece(), Some(80));
        ap.set_unchoked(1, true);
        assert_eq!(ap.lowest_covered_piece(), Some(50));
    }

    #[test]
    fn prune_below_clears_stale_slots_after_a_skip() {
        let mut ap = unchoked_peers(&[(0, 100)]);
        let mut s = Scheduler::new(4);
        ap.assign(&mut s, 0, 3); // pieces 0..=3 in flight on peer 1
        assert_eq!(ap.in_flight_count(1), 4);
        ap.prune_below(2); // cursor skipped to 2
        assert_eq!(ap.in_flight_count(1), 2); // only 2,3 remain
    }

    #[test]
    fn drops_bookkeeping_below_next_needed() {
        let mut s = Scheduler::new(5);
        s.assign(0, 4, &[peer(1, 0, 4, true, 0)]); // requests 0..=4
        assert_eq!(s.in_flight_count(), 5);
        // Window advanced to 3 (live edge moved); stale entries pruned.
        s.assign(3, 4, &[peer(1, 0, 4, true, 5)]);
        assert_eq!(s.in_flight_count(), 2); // only 3,4 remain
    }

    #[test]
    fn queue_credit_assignment_preserves_unconstrained_order_and_spare_ranking() {
        let peers = [peer(1, 0, 3, true, 0), peer(2, 0, 3, true, 0)];
        let expected = vec![(2, 0), (1, 1), (2, 2), (1, 3)];
        let mut unrestricted = Scheduler::new(2);
        assert_eq!(unrestricted.assign(0, 3, &peers), expected);

        let mut fully_credited = Scheduler::new(2);
        assert_eq!(
            fully_credited
                .assign_with_queue_slots(0, 3, &peers, &BTreeMap::from([(1, 2), (2, 2)]),),
            expected,
            "unconstrained admission must keep the existing sequence"
        );

        let mut mixed = Scheduler::new(3);
        let got = mixed.assign_with_queue_slots(
            0,
            5,
            &[
                peer(1, 0, 5, true, 2), // policy spare 1
                peer(2, 0, 5, true, 0), // policy spare 3
                peer(3, 0, 5, true, 0), // policy spare 3, wins tie by existing order
            ],
            &BTreeMap::from([(1, 1), (2, 1), (3, 1)]),
        );
        assert_eq!(got, vec![(3, 0), (2, 1), (1, 2)]);
    }

    #[test]
    fn queue_slots_and_policy_spare_are_independent_caps() {
        let peers = [peer(1, 0, 10, true, 0)];
        let mut policy_limited = Scheduler::new(2);
        assert_eq!(
            policy_limited.assign_with_queue_slots(0, 10, &peers, &BTreeMap::from([(1, 8)])),
            vec![(1, 0), (1, 1)],
            "extra queue slots cannot exceed the existing per-peer policy cap"
        );

        let mut queue_limited = Scheduler::new(8);
        assert_eq!(
            queue_limited.assign_with_queue_slots(0, 10, &peers, &BTreeMap::from([(1, 1)])),
            vec![(1, 0)],
            "one command credit admits one RequestPiece"
        );
    }

    #[test]
    fn zero_credit_does_not_shorten_policy_scan_before_a_later_peer() {
        let mut scheduler = Scheduler::new(4);
        let got = scheduler.assign_with_queue_slots(
            10,
            14,
            &[peer(1, 10, 11, true, 0), peer(2, 14, 14, true, 0)],
            &BTreeMap::from([(1, 0), (2, 1)]),
        );
        assert_eq!(got, vec![(2, 14)]);
        assert_eq!(scheduler.in_flight_count(), 1);
    }

    #[test]
    fn missing_zero_choked_and_out_of_window_peers_receive_no_credit_assignment() {
        let peers = [peer(1, 0, 5, true, 0), peer(2, 3, 3, false, 0)];
        let mut missing = Scheduler::new(2);
        assert!(missing
            .assign_with_queue_slots(0, 5, &peers, &BTreeMap::new())
            .is_empty());
        assert_eq!(missing.in_flight_count(), 0);

        let mut zero = Scheduler::new(2);
        assert!(zero
            .assign_with_queue_slots(0, 5, &peers, &BTreeMap::from([(1, 0), (2, 1)]),)
            .is_empty());
        assert_eq!(zero.in_flight_count(), 0);

        let mut filtered = Scheduler::new(2);
        assert_eq!(
            filtered.assign_with_queue_slots(0, 5, &peers, &BTreeMap::from([(1, 2), (2, 2)]),),
            vec![(1, 0), (1, 1)],
            "choked and out-of-window pieces remain ineligible"
        );
    }

    #[test]
    fn active_peer_credit_selection_owns_only_eligible_assignments() {
        let mut active = unchoked_peers(&[(10, 11), (14, 14)]);
        let mut scheduler = Scheduler::new(4);

        let got = active.assign_with_queue_slots(
            &mut scheduler,
            10,
            14,
            &BTreeMap::from([(1, 0), (2, 1)]),
        );

        assert_eq!(
            got,
            vec![PeerAssignment {
                peer_id: 2,
                piece: 14
            }]
        );
        assert_eq!(active.in_flight_count(1), 0);
        assert_eq!(active.in_flight_count(2), 1);
        assert_eq!(scheduler.in_flight_count(), 1);
    }

    #[test]
    fn a_batch_backup_spends_the_in_flight_room_of_its_peer() {
        // Peer 1 holds piece 10 alone; peer 2 covers it but takes two requests.
        let mut active = unchoked_peers(&[(10, 12), (10, 12)]);
        let mut scheduler = Scheduler::new(2);
        assert!(active.claim(1, 10, &mut scheduler));
        let backup = |active: &ActivePeers, taken: usize| {
            active.backup_peer_reserving(
                10,
                &scheduler,
                10,
                12,
                &BTreeMap::from([(2, taken)]),
                |_, _| true,
            )
        };
        assert_eq!(backup(&active, 0), Some(2));
        assert_eq!(backup(&active, 1), Some(2));
        assert_eq!(backup(&active, 2), None, "both of its slots are spoken for");
        assert_eq!(
            active.backup_peer(10, &scheduler, 12, |_| true),
            Some(2),
            "without a batch the answer is as before"
        );
    }

    /// Peer 1 holds the piece. Peer 2 is measured faster and has one more request in flight;
    /// peer 3 has none and delivers at the default estimate.
    fn fast_busy_and_idle_backups(piece: u64) -> (ActivePeers, Scheduler) {
        let mut active = unchoked_peers(&[(0, 20), (0, 20), (0, 20)]);
        let mut scheduler = Scheduler::new(4);
        assert!(active.claim(1, piece, &mut scheduler));
        assert!(active.claim(2, 19, &mut scheduler));
        active.note_delivery(2, 19, Duration::from_millis(100));
        (active, scheduler)
    }

    #[test]
    fn a_backup_is_ranked_by_the_distance_the_placement_uses() {
        let backup = |piece: u64, next_needed: u64| {
            let (active, scheduler) = fast_busy_and_idle_backups(piece);
            active.backup_peer_reserving(
                piece,
                &scheduler,
                next_needed,
                20,
                &BTreeMap::new(),
                |_, _| true,
            )
        };
        // Within three pieces of the cursor delivery speed counts: the faster peer 2.
        assert_eq!(backup(1, 0), Some(2));
        // From three pieces on the placement ignores it and takes the less loaded peer 3.
        assert_eq!(backup(3, 0), Some(3));
        assert_eq!(backup(13, 10), Some(3));

        // And that is where the retry puts the piece.
        let (mut active, mut scheduler) = fast_busy_and_idle_backups(3);
        active.reissue(&mut scheduler, 3);
        let placed = active.assign_with_queue_slots(
            &mut scheduler,
            0,
            3,
            &BTreeMap::from([(1, 4), (2, 4), (3, 4)]),
        );
        assert!(
            placed.contains(&PeerAssignment {
                peer_id: 3,
                piece: 3
            }),
            "{placed:?}"
        );
    }

    #[test]
    fn a_piece_with_two_holders_has_a_backup_that_no_hedge_looks_for() {
        let mut active = unchoked_peers(&[(0, 12), (0, 12), (0, 12)]);
        let mut scheduler = Scheduler::new(4);
        assert!(active.claim(1, 10, &mut scheduler));
        assert!(active.claim(2, 10, &mut scheduler));
        // The retry would place it with peer 3, the only peer that does not hold it.
        assert_eq!(
            active.backup_peer_reserving(10, &scheduler, 10, 12, &BTreeMap::new(), |_, _| true),
            Some(3)
        );
        assert_eq!(
            active.backup_peer_reserving(
                10,
                &scheduler,
                10,
                12,
                &BTreeMap::from([(3, 1)]),
                |_, taken| taken < 1
            ),
            None,
            "its one command slot is spoken for"
        );
        // A hedge is for a piece with exactly one outstanding request.
        assert_eq!(active.backup_peer(10, &scheduler, 12, |_| true), None);
    }

    #[test]
    fn a_timed_out_piece_is_reissued_to_another_covering_peer() {
        // Peer 1's narrow window wins piece 10 on the tie-break; peer 2 takes 11 and 12.
        let mut active = unchoked_peers(&[(0, 10), (0, 12)]);
        let mut scheduler = Scheduler::new(4);
        let first = active.assign(&mut scheduler, 10, 12);
        assert!(first.contains(&PeerAssignment {
            peer_id: 1,
            piece: 10
        }));
        assert_eq!(active.in_flight_count(2), 2);

        // Peer 1 never sends piece 10. It still has more spare slots than peer 2, but
        // the retry must not go back to it while peer 2 covers the piece.
        active.reissue(&mut scheduler, 10);
        assert_eq!(
            active.assign(&mut scheduler, 10, 12),
            vec![PeerAssignment {
                peer_id: 2,
                piece: 10
            }]
        );

        // With no other covering peer, the silent one is still the last resort.
        active.remove(2);
        active.reissue(&mut scheduler, 10);
        assert_eq!(
            active.assign(&mut scheduler, 10, 12),
            vec![PeerAssignment {
                peer_id: 1,
                piece: 10
            }]
        );
        active.complete_everywhere(10);
        assert!(active.reissued.is_empty());
    }

    #[test]
    fn a_released_retry_still_avoids_the_silent_peer() {
        let mut active = unchoked_peers(&[(0, 10), (0, 12)]);
        let mut scheduler = Scheduler::new(1);
        let first = active.assign(&mut scheduler, 10, 12);
        assert_eq!(
            first,
            vec![
                PeerAssignment {
                    peer_id: 1,
                    piece: 10
                },
                PeerAssignment {
                    peer_id: 2,
                    piece: 11
                }
            ]
        );

        // Piece 10 times out while peer 2 is full, so nothing can take it and the pool
        // releases the stale slot. Peer 2 then frees up: the retry must go to peer 2,
        // although the released silent peer 1 now ties with it on capacity.
        active.reissue(&mut scheduler, 10);
        assert!(active.assign(&mut scheduler, 10, 12).is_empty());
        active.release_everywhere(10);
        scheduler.on_complete(11);
        active.complete_everywhere(11);
        assert_eq!(
            active.assign(&mut scheduler, 10, 12),
            vec![PeerAssignment {
                peer_id: 2,
                piece: 10
            }]
        );
    }

    #[test]
    fn cancelling_an_unsent_retry_releases_only_the_new_peer_slot() {
        let mut active = unchoked_peers(&[(0, 0), (0, 0)]);
        let mut scheduler = Scheduler::new(1);

        let first = active.assign(&mut scheduler, 0, 0);
        assert_eq!(first.len(), 1);
        let original_peer = first[0].peer_id;
        scheduler.on_drop(first[0].piece);
        let retry = active.assign(&mut scheduler, 0, 0);
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].piece, first[0].piece);
        assert_ne!(retry[0].peer_id, original_peer);
        assert_eq!(active.in_flight_count(original_peer), 1);
        assert_eq!(active.in_flight_count(retry[0].peer_id), 1);

        active.cancel_assignment(retry[0].peer_id, retry[0].piece);
        scheduler.on_drop(retry[0].piece);

        assert_eq!(active.in_flight_count(original_peer), 1);
        assert_eq!(active.in_flight_count(retry[0].peer_id), 0);
        assert_eq!(scheduler.in_flight_count(), 0);
    }

    #[test]
    fn credited_turns_replenish_only_reserved_holes_within_the_empty_policy_horizon() {
        let mut scheduler = Scheduler::new(4);
        let slots = BTreeMap::from([(1, 1)]);
        let mut admitted = Vec::new();

        for expected_piece in 0..4 {
            let got = scheduler.assign_with_queue_slots(
                0,
                10_000,
                &[peer(1, 0, 10_000, true, expected_piece as usize)],
                &slots,
            );
            assert_eq!(got, vec![(1, expected_piece)]);
            admitted.extend(got);
        }

        assert_eq!(admitted, (0..4).map(|piece| (1, piece)).collect::<Vec<_>>());
        assert_eq!(scheduler.in_flight_count(), 4);
        assert!(scheduler
            .assign_with_queue_slots(0, 10_000, &[peer(1, 0, 10_000, true, 4)], &slots,)
            .is_empty());
    }

    /// The per-host top two by full scan: each host's highest edge, two highest hosts.
    fn scanned_top_two(peers: &ActivePeers) -> Option<(u64, Option<u64>)> {
        let mut best: BTreeMap<Ipv4Addr, u64> = BTreeMap::new();
        for peer in peers.peers.values() {
            let edge = best.entry(peer.host).or_default();
            *edge = (*edge).max(peer.max_piece);
        }
        let mut edges: Vec<u64> = best.into_values().collect();
        edges.sort_unstable_by(|a, b| b.cmp(a));
        edges.first().map(|&first| (first, edges.get(1).copied()))
    }

    /// Every held vote is a live connection's current edge on its own host, and the two
    /// slots name distinct hosts, highest first.
    fn assert_top_edges_consistent(peers: &ActivePeers) {
        for vote in peers.top_edges.iter().flatten() {
            let peer = peers.peers.get(&vote.id).expect("held vote is a live peer");
            assert_eq!((peer.host, peer.max_piece), (vote.host, vote.edge));
        }
        match peers.top_edges {
            [Some(high), Some(low)] => {
                assert_ne!(high.host, low.host);
                assert!(high.edge >= low.edge);
            }
            [None, Some(_)] => panic!("second slot held without a first"),
            _ => {}
        }
    }

    #[test]
    fn incremental_top_two_edges_match_a_full_scan() {
        // Deterministic xorshift walks over inserts (including re-registrations on another
        // host), raises, shrinks and removals, with several connections per host (#598).
        for seed in [
            0x9e37_79b9_7f4a_7c15u64,
            0x0123_4567_89ab_cdef,
            0xdead_beef_cafe_f00d,
            0x5555_aaaa_3333_cccc,
            1,
        ] {
            let mut state = seed;
            let mut rand = move |bound: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state % bound
            };
            let mut peers = ActivePeers::new();
            for _ in 0..50_000 {
                let id = rand(12);
                match rand(6) {
                    0 => {
                        let addr = host_addr(rand(4) as u32, 6000 + rand(3) as u16);
                        peers.insert(id, addr, win(0, rand(64) as i64));
                    }
                    1 => {
                        peers.remove(id);
                    }
                    2 => peers.update_window(id, 0, rand(64)),
                    _ => {
                        let edge = peers.peers.get(&id).map_or(0, |peer| peer.max_piece);
                        peers.update_window(id, 0, edge + rand(4));
                    }
                }
                assert_eq!(
                    peers.top_two_edges(),
                    scanned_top_two(&peers),
                    "seed {seed:#x}"
                );
                assert_top_edges_consistent(&peers);
            }
        }
    }

    #[test]
    fn top_two_edges_tracks_the_two_highest_windows_including_ties() {
        let mut peers = ActivePeers::new();
        assert_eq!(peers.top_two_edges(), None);
        peers.insert(1, host_addr(1, 6000), win(0, 50));
        assert_eq!(peers.top_two_edges(), Some((50, None)));
        peers.insert(2, host_addr(2, 6000), win(0, 90));
        peers.insert(3, host_addr(3, 6000), win(0, 70));
        assert_eq!(peers.top_two_edges(), Some((90, Some(70))));
        peers.update_window(1, 0, 90);
        assert_eq!(peers.top_two_edges(), Some((90, Some(90))));
        peers.remove(2);
        assert_eq!(peers.top_two_edges(), Some((90, Some(70))));
    }

    /// #598: a second port on one host (a PEX-advertised candidate, or two outbound
    /// candidates on one host) cannot supply the corroborating second edge.
    #[test]
    fn connections_from_one_host_share_one_edge_vote() {
        let mut peers = ActivePeers::new();
        peers.insert(1, host_addr(1, 6000), win(0, 100));
        peers.insert(2, host_addr(2, 6000), win(0, 100));
        // The first host dials in on another port and both its connections run ahead.
        peers.insert(3, host_addr(1, 7000), win(0, 900));
        assert_eq!(peers.top_two_edges(), Some((900, Some(100))));
        peers.update_window(1, 0, 950);
        assert_eq!(peers.top_two_edges(), Some((950, Some(100))));

        // The host's weaker connection changing does not move its vote.
        peers.update_window(3, 0, 400);
        assert_eq!(peers.top_two_edges(), Some((950, Some(100))));
        // When its best connection shrinks or leaves, the host's other connection votes.
        peers.remove(1);
        assert_eq!(peers.top_two_edges(), Some((400, Some(100))));

        // A lone host, however many sockets it holds, is one vote.
        let mut lone = ActivePeers::new();
        lone.insert(1, host_addr(9, 6000), win(0, 100));
        lone.insert(2, host_addr(9, 6001), win(0, 500));
        assert_eq!(lone.top_two_edges(), Some((500, None)));
        // A re-registered id that moved host is recounted on its new host.
        lone.insert(2, host_addr(8, 6000), win(0, 500));
        assert_eq!(lone.top_two_edges(), Some((500, Some(100))));
    }

    #[test]
    fn hedge_delay_adapts_above_200ms_and_rejects_sluggish_backups() {
        let timeout = Duration::from_millis(1_500);
        let half = timeout / 2;
        let setup = |primary_ms: u64, backup_ms: u64| {
            let mut ap = unchoked_peers(&[(0, 10), (0, 10)]);
            let mut s = Scheduler::new(4);
            assert!(ap.claim(1, 5, &mut s));
            assert!(ap.claim(1, 1, &mut s));
            assert!(ap.claim(2, 2, &mut s));
            ap.note_delivery(1, 1, Duration::from_millis(primary_ms));
            ap.note_delivery(2, 2, Duration::from_millis(backup_ms));
            (ap, s)
        };

        // Fast LAN keeps the 250 ms floor.
        let (ap, s) = setup(80, 80);
        assert_eq!(ap.hedge_delay(5, &s, timeout), Duration::from_millis(250));

        // Moderate/high-RTT measured peers (e.g. 250 ms WAN/VPN) hedge at 2 * delivery
        // instead of falling back to half-timeout (750 ms).
        let (ap, s) = setup(250, 250);
        assert_eq!(ap.hedge_delay(5, &s, timeout), Duration::from_millis(500));

        let (ap, s) = setup(350, 350);
        assert_eq!(ap.hedge_delay(5, &s, timeout), Duration::from_millis(700));

        // Fast backup covers a slow primary.
        let (ap, s) = setup(1_000, 250);
        assert_eq!(ap.hedge_delay(5, &s, timeout), Duration::from_millis(500));

        // Sluggish backup behind a fast primary stays on half-timeout.
        let (ap, s) = setup(100, 600);
        assert_eq!(ap.hedge_delay(5, &s, timeout), half);

        // Shorter custom timeouts scale relative to timeout instead of a 200 ms constant.
        let (ap, s) = setup(100, 200);
        assert_eq!(
            ap.hedge_delay(5, &s, Duration::from_millis(600)),
            Duration::from_millis(250)
        );
    }

    #[test]
    fn hedge_backup_peer_selects_distinct_peer_after_first_hedge() {
        let mut ap = unchoked_peers(&[(0, 10), (0, 10), (0, 10)]);
        let mut s = Scheduler::new(4);
        assert!(ap.claim(1, 5, &mut s));
        assert!(ap.claim(2, 5, &mut s));
        assert_eq!(ap.backup_peer(5, &s, 10, |_| true), None);
        assert_eq!(ap.hedge_backup_peer(5, &s, 10, |_| true), Some(3));
        assert!(ap.claim(3, 5, &mut s));
        assert_eq!(ap.hedge_backup_peer(5, &s, 10, |_| true), None);
    }
}
