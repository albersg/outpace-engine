use super::*;

/// How many `(piece, peer)` chunk times are kept: about one piece per admitted peer. Past it the
/// oldest is forgotten, which at worst asks a piece again as before.
const CHUNK_CLOCKS: usize = 64;
/// The fewest of the newest chunk times a chunk looks through for its own entry; a pool with
/// more admitted peers searches one per peer, up to the whole list.
const CHUNK_CLOCK_SEARCH: usize = 8;

#[derive(Clone, Copy)]
pub(crate) struct ResumeCursor {
    next_needed: u64,
    head: u64,
}

impl ResumeCursor {
    #[cfg(test)]
    pub(crate) fn new(next_needed: u64, head: u64) -> Self {
        Self { next_needed, head }
    }

    /// Whether a peer advertising `window` can still serve the piece we need next.
    ///
    /// A window that already covers the piece trivially can. The subtle case is the live edge:
    /// once we are caught up, `next_needed` is the piece *after* the newest one the source has
    /// produced, so no peer in the swarm can advertise it yet. Requiring coverage there rejects
    /// every peer at once and leaves the pool reconnecting into "no usable upstreams" until some
    /// advertisement drifts forward — a multi-second output gap on a stream that was healthy.
    /// A peer that is current with the live edge is precisely the one to wait on: it delivers the
    /// piece via a live HAVE as soon as the source produces it. A peer whose window ends short of
    /// the edge is genuinely behind and still rejected.
    pub(crate) fn window_can_resume(&self, window: &WireLivePosition) -> bool {
        let needed = i64::try_from(self.next_needed).unwrap_or(i64::MAX);
        if window.max_piece >= needed {
            return true;
        }
        let head = i64::try_from(self.head).unwrap_or(i64::MAX);
        needed > head && window.max_piece >= head
    }

    /// The lowest window `max_piece` [`Self::window_can_resume`] accepts: exactly its edge,
    /// `min(next_needed, head)`. A peer whose window ends below it can only download from us.
    pub(super) fn floor(&self) -> u64 {
        self.next_needed.min(self.head)
    }
}

/// First piece to request given a peer window and a configured prefetch depth.
pub(super) fn prefetch_start(min_piece: u64, max_piece: u64, prefetch: u64) -> u64 {
    max_piece.saturating_sub(prefetch).max(min_piece)
}

impl Continuity {
    pub(super) fn advance_stats(&mut self, enabled: bool, bitrate: Option<u64>) -> (usize, usize) {
        if enabled {
            self.stats_scan.advance(&self.reasm, bitrate)
        } else {
            (0, 0)
        }
    }

    pub(super) fn stats_pending(&self, enabled: bool) -> bool {
        enabled && self.stats_scan.pending()
    }

    pub(super) fn invalidate_stats(&mut self) {
        self.stats_scan = pool_support::BufferScan::new();
        if let Some(observer) = &self.observer {
            let bounds = self.active_peers.coverage_bounds();
            observer.publish_position(
                Some(LivePosition {
                    pos: Some(self.reasm.next_needed()),
                    delivered: self.delivered_cursor(),
                    last: Some(self.request_head()),
                    head: Some(self.trusted_head()),
                    live_first: bounds.map(|b| b.0),
                    live_last: bounds.map(|b| b.1),
                    buffer_pieces: 0,
                    buffer_complete: false,
                }),
                0,
            );
        }
    }

    /// The bounded piece window around the live edge (#705). Snapshot path only: called
    /// when a reader asked for it, never per piece or per chunk.
    pub(super) fn piece_window_snapshot(&self) -> PieceWindow {
        piece_window::build(
            piece_window::WindowInputs {
                pos: self.reasm.next_needed(),
                delivered: self.delivered_cursor(),
                head: self.trusted_head(),
                last: self.request_head(),
                coverage: self.active_peers.coverage_bounds(),
            },
            |piece| self.reasm.ready_piece(piece).is_some(),
            |piece| self.scheduler.is_requested(piece),
            |piece| self.active_peers.in_flight_peers(piece),
        )
    }

    /// Published delivery cursor, never ahead of the reassembler cursor.
    pub(super) fn delivered_cursor(&self) -> Option<u64> {
        self.delivered
            .map(|piece| piece.min(self.reasm.next_needed()))
    }

    /// Advance the delivery cursor once the staged piece has no output left to send.
    pub(super) fn note_output_sent(&mut self) {
        if self.pending_output.is_empty() {
            if let Some(piece) = self.output_piece.take() {
                self.delivered = Some(piece.saturating_add(1));
            }
        }
    }

    pub(super) fn playback_hold(&self) -> bool {
        self.output_ceiling.is_some() || self.publication_hold()
    }

    pub(super) fn has_delivery_work(&self) -> bool {
        self.output_ceiling.is_some()
            || !self.pending_output.is_empty()
            || self.reasm.ready_chunks().next().is_some()
    }

    pub(super) fn output_demand(&self) -> bool {
        !self.pending_output.is_empty()
            || (self.startup_deadline.is_none()
                && !self.publication_hold()
                && self.reasm.ready_chunks().next().is_some())
    }

    pub(super) fn publication_hold(&self) -> bool {
        self.publication.values().any(|status| match status {
            PublicationStatus::Needed => true,
            PublicationStatus::Terminal(result) => {
                let _ = result;
                false
            }
        })
    }

    pub(super) fn recovery_event(&self, event: RecoveryEvent) {
        if let Some(observer) = &self.observer {
            observer.recovery_event(event);
        }
    }

    pub(super) fn publish_upstreams(&self) {
        if let Some(observer) = &self.observer {
            observer.active_upstreams(self.admitted_upstreams);
        }
    }

    /// The very first peer connection for this stream: bootstrap from its window.
    pub(super) fn fresh(
        info: &StreamInfo,
        min_piece: u64,
        max_piece: u64,
        prefetch: u64,
        live_recovery: LiveRecoveryConfig,
    ) -> (Continuity, u64) {
        let start = prefetch_start(min_piece, max_piece, prefetch);
        // Strip the per-piece signature tail from the emitted media stream, and — when the
        // resolved transport gave us the source's `pubkey` — verify each piece's in-band RSA
        // signature before its bytes can be served (issue #10). A descriptor without a
        // parseable pubkey yields `sig_len == 0` and an empty `source_pubkey`, so nothing is
        // stripped or verified.
        let reasm = PieceReassembler::new(info.piece_length, start)
            .with_piece_trailer(info.sig_len as u64)
            .with_source_pubkey(info.source_pubkey.clone())
            .with_max_pieces_ahead(live_recovery.max_reasm_pieces_ahead);
        let now = Instant::now();
        let output_clock = OutputBudgetClock::new(now);
        (
            Continuity {
                workers: WorkerOwnership::new(
                    live_recovery
                        .max_active_upstreams
                        .saturating_add(live_recovery.max_parallel_connect)
                        .clamp(
                            1,
                            MAX_LIVE_RECOVERY_ACTIVE_UPSTREAMS + MAX_LIVE_RECOVERY_PARALLEL_CONNECT,
                        ),
                ),
                pending_output: Default::default(),
                pending_credit: Default::default(),
                output_piece: None,
                delivered: None,
                resync_credit: CreditTrack::default(),
                repeat_credit: CreditTrack::default(),
                output_ceiling: None,
                last_progress: output_clock.now(now),
                last_chunk: None,
                first_output: FirstOutput::AwaitCorroboration,
                output_clock,
                stats_scan: pool_support::BufferScan::new(),
                publication: BTreeMap::new(),
                observer: None,
                peer_table: None,
                piece_window: None,
                has_admitted_pool: false,
                reconnect_pool: false,
                admitted_upstreams: 0,
                live_recovery,
                reasm,
                resync: ace_media::mpegts::TsResync::new(),
                repeats: None,
                output_gate: ace_media::mpegts::KeyframeGate::new_passthrough(),
                interrupted_gate: None,
                transport_recovery: None,
                discontinuity_pending: false,
                scheduler: Scheduler::new(live_recovery.max_piece_advance as usize),
                active_peers: ActivePeers::new(),
                received_chunks: BTreeMap::new(),
                piece_producers: BTreeMap::new(),
                solo: Default::default(),
                #[cfg(test)]
                contribution_observer: None,
                requested_at: HashMap::new(),
                chunk_at: std::collections::VecDeque::with_capacity(CHUNK_CLOCKS),
                solo_high_water: BTreeMap::new(),
                hedged_cursor: None,
                cursor_hedges: 0,
                cursor_hedge_at: None,
                next_needed_since: EffectiveInstant(now),
                head: max_piece,
                advertised_head: max_piece,
                received_edge: max_piece,
                startup_deadline: None,
                startup_prefetch: false,
                request_floor: Arc::new(AtomicU64::new(start)),
                prefetch,
                emitted: 0,
                refresh_backoff: Default::default(),
                next_log: 1 << 20,
                authenticated_logged: false,
                resync_log: LogLimit::default(),
                resume_log: LogLimit::default(),
                repeat_log: LogLimit::default(),
            },
            start,
        )
    }

    /// A reconnect to a new peer after losing the previous one: keep going from where we
    /// left off rather than restarting near the new peer's head (which would duplicate
    /// already-served pieces into the broadcast). Only skips forward — an unavoidable,
    /// logged gap — if the new peer's window has already evicted the piece we still needed
    /// (we were disconnected longer than the live window covers). Returns the piece index
    /// to advertise as our position in the outgoing handshake.
    #[cfg(test)]
    pub(super) fn resume(&mut self, addr: SocketAddrV4, min_piece: u64, max_piece: u64) -> u64 {
        self.resume_with_policy(
            addr,
            min_piece,
            max_piece,
            &crate::peer_policy::PeerPolicy::default(),
        )
    }

    pub(super) fn resume_with_policy(
        &mut self,
        addr: SocketAddrV4,
        min_piece: u64,
        max_piece: u64,
        policy: &crate::peer_policy::PeerPolicy,
    ) -> u64 {
        // The new primary becomes the sole active peer, so its claim is a lone vote.
        self.advertised_head = self.advertised_head.max(max_piece);
        self.advance_trusted_head(max_piece, None);
        self.scheduler.clear_in_flight();
        self.active_peers = ActivePeers::new();
        self.chunk_at.clear();
        self.solo_high_water.clear();
        self.received_chunks.clear();
        // Peer ids restart with each pool, so no solo owner survives; its partial goes too.
        for piece in self.solo.release_all() {
            self.restart_solo_piece(piece);
        }
        // Retained partial and authenticated ahead pieces keep their producer evidence.
        if !self.has_delivery_work() {
            self.requested_at.clear();
            self.next_needed_since = self.output_clock.now(Instant::now());
        }
        let next = self.reasm.next_needed();
        let resume = if self.playback_hold() {
            next
        } else {
            next.max(min_piece)
        };
        if resume > next {
            crate::alog!(
                "[ace] {addr}: reconnect gap — peer's window already evicted pieces {next}..{}; skipping ahead",
                resume - 1, addr = policy.log_endpoint(addr)
            );
            self.recovery_event(RecoveryEvent::SkippedEvictedGap);
            self.reasm.skip_to(resume);
            self.invalidate_stats();
            self.publication.retain(|&piece, _| piece >= resume);
            self.arm_output_gate();
        }
        self.piece_producers.retain(|&piece, _| piece >= resume);
        self.solo.prune_below(resume);
        resume
    }

    /// Highest piece any request may target; each peer's own window still bounds it.
    pub(super) fn request_head(&self) -> u64 {
        self.head.max(self.advertised_head)
    }

    /// The trusted head, never behind a piece playback has already passed. Positions we
    /// advertise and resume decisions use this, since requests may run ahead of `head`.
    pub(super) fn trusted_head(&self) -> u64 {
        self.head.max(self.reasm.next_needed().saturating_sub(1))
    }

    /// A candidate's claim before it is admitted. It always widens the request bound.
    /// Before the first byte it also moves the trusted head, as the startup policy
    /// (#170, #521) lets a fresher window win; afterwards it waits to be corroborated.
    pub(super) fn note_candidate_claim(&mut self, claim: u64) {
        self.advertised_head = self.advertised_head.max(claim);
        if self.emitted == 0 {
            self.head = self.head.max(claim);
        }
    }

    /// Advance the trusted head from the active peers' advertised edges (#560).
    ///
    /// Once media has been emitted, two or more hosts trust the second-highest edge, so
    /// a lone outlier cannot move playback. Each host votes once, however many
    /// connections it holds (#598); "host" is the IP alone, so peers behind one public
    /// address (CGNAT, a NAT'd LAN, several engines on 127.0.0.1) also share one vote.
    /// That errs conservative: such a group falls back to the single-host cap below.
    /// A single host is the only evidence there is
    /// and is trusted, but only up to one request horizon beyond the highest piece
    /// actually received, however many claims it sends. Requests still follow its full
    /// claim, so received pieces keep lifting the cap behind an honest peer (and
    /// [`skip_evicted_gap`](Self::skip_evicted_gap) still follows a lone peer whose
    /// window has moved on). Before the first byte, the startup corroboration policy
    /// (#170, #521) governs instead: nothing has played yet, and a fresher independent
    /// window is exactly the evidence that a provisional first window is stale.
    ///
    /// The head never moves backward, and a peer's vote leaves with it from
    /// [`ActivePeers`]. One pass over the bounded active set, without allocation.
    pub(super) fn refresh_trusted_head(&mut self) {
        if let Some((highest, second)) = self.active_peers.top_two_edges() {
            self.advance_trusted_head(highest, second);
        }
    }

    fn advance_trusted_head(&mut self, highest: u64, second: Option<u64>) {
        let candidate = match second {
            _ if self.emitted == 0 => highest,
            Some(second) => second,
            None => within_received(
                highest,
                self.received_edge,
                self.live_recovery.max_piece_advance,
            ),
        };
        self.head = self.head.max(candidate);
    }

    /// Highest piece actually received (or the startup head, before any).
    pub(super) fn received_edge(&self) -> u64 {
        self.received_edge
    }

    pub(super) fn resume_cursor(&self) -> ResumeCursor {
        ResumeCursor {
            next_needed: self.reasm.next_needed(),
            head: self.trusted_head(),
        }
    }

    pub(super) fn window_can_resume(&self, window: &WireLivePosition) -> bool {
        self.resume_cursor().window_can_resume(window)
    }

    /// See [`ResumeCursor::floor`]; published for inbound adoption (#589).
    pub(super) fn resume_floor(&self) -> u64 {
        self.resume_cursor().floor()
    }

    /// Rejected bytes cannot complete a request. Forget the partial chunk count and all
    /// outstanding copies, including requests assigned before a retransmission to another peer.
    pub(super) fn release_rejected_piece(&mut self, piece: u64) {
        self.reasm.discard_partial(piece);
        self.received_chunks.remove(&piece);
        self.piece_producers.remove(&piece);
        self.scheduler.on_drop(piece);
        self.active_peers.complete_everywhere(piece);
        self.requested_at.remove(&piece);
    }

    /// Whether every accepted block of `piece`, plus the block from `addr` that just
    /// completed it, came from `addr`. Call before the piece's bookkeeping is released.
    pub(super) fn single_source(&self, piece: u64, addr: SocketAddrV4) -> bool {
        self.piece_producers
            .get(&piece)
            .is_none_or(|producer| *producer == Some(addr))
    }

    /// A solo piece lost its owner: forget that owner's partial bytes so the next peer
    /// fetches every chunk itself, and requeue it. Peer slots are left to the caller,
    /// so a silent owner's held slot steers the retry to another peer.
    pub(super) fn restart_solo_piece(&mut self, piece: u64) {
        let next_needed = self.reasm.next_needed();
        self.solo_high_water.retain(|&p, _| p >= next_needed);
        let held = self.reasm.partial_blocks(piece);
        if held > 0 {
            let high = self.solo_high_water.entry(piece).or_insert(0);
            *high = (*high).max(held);
        }
        self.reasm.discard_partial(piece);
        self.received_chunks.remove(&piece);
        self.piece_producers.remove(&piece);
        self.scheduler.on_drop(piece);
        self.requested_at.remove(&piece);
    }

    /// Owned solo pieces whose owner has sent nothing for the solo silence timeout,
    /// restarted for another peer. Empty, without allocating, on the normal path.
    pub(super) fn release_silent_solo(&mut self, now: EffectiveInstant) -> Vec<u64> {
        if self.solo.is_empty() {
            return Vec::new();
        }
        self.solo.prune_below(self.reasm.next_needed());
        let silent = self
            .solo
            .release_silent(now, self.live_recovery.solo_silence_timeout());
        for &piece in &silent {
            self.restart_solo_piece(piece);
        }
        silent
    }

    /// A completed piece waits in the reassembler until output drains to it: while the
    /// startup decision withholds output (#521), and after startup whenever it lands ahead
    /// of a still-missing cursor piece or before output takes it (#597). The scheduler
    /// remembers it meanwhile so it is never downloaded again; the memory is pruned as
    /// the cursor passes it. Only a piece the reassembler actually holds is remembered: a
    /// receipt count that reached the chunk total without assembling the piece must stay
    /// requestable. Callers pass `held` because they already know it: the publication
    /// path only completes a piece the reassembler holds, so the hot path pays no lookup.
    pub(super) fn complete_scheduled(&mut self, piece: u64, held: bool) {
        self.received_edge = self.received_edge.max(piece);
        if held {
            self.scheduler.on_complete_held(piece);
        } else {
            self.scheduler.on_complete(piece);
        }
    }

    pub(super) fn note_chunk(&mut self, piece: u64, chunk: u16, chunks_per_piece: u16) -> bool {
        let chunks_per_piece = chunks_per_piece.max(1) as usize;
        let chunks = self.received_chunks.entry(piece).or_default();
        chunks.insert(chunk);
        if chunks.len() >= chunks_per_piece {
            self.received_chunks.remove(&piece);
            // Cold path (once per piece, usually the #521 not-assembled case): check here.
            let held = self.reasm.ready_piece(piece).is_some();
            self.complete_scheduled(piece, held);
            // The piece may have been re-requested from more than one peer (retransmission);
            // clear it from every peer's slot and stop its retransmit timer.
            self.active_peers.complete_everywhere(piece);
            self.requested_at.remove(&piece);
            true
        } else {
            false
        }
    }

    /// Pieces prefetched during corroboration may predate a head learned while their
    /// cache publication was still pending (which defers the floor). Every output path
    /// re-applies the floor before a prefetched start's first byte, so a stale
    /// provisional window never plays (#170, #521). The check stays armed until a media
    /// byte is actually emitted: an output step that produced no segments must not
    /// disarm it.
    pub(super) fn settle_prefetch_floor(&mut self) {
        if self.emitted > 0 {
            self.startup_prefetch = false;
        }
        if self.startup_prefetch && self.output_ceiling.is_none() {
            self.skip_far_behind_live(self.output_clock.now(Instant::now()));
        }
    }

    /// Maximum backup requests sent for a single cursor piece before waiting for timeout.
    pub(super) const MAX_CURSOR_HEDGES: u8 = 2;

    /// Return `(piece, started, hedge_base)` when the cursor is eligible for another hedge.
    /// The first hedge waits from `started`; a follow-up hedge waits one `hedge_delay` from
    /// the later of the previous hedge and `started`.
    pub(super) fn cursor_hedge_request(&self) -> Option<(u64, EffectiveInstant, EffectiveInstant)> {
        let piece = self.reasm.next_needed();
        if !self.solo.is_empty() && self.solo.owned(piece) {
            return None;
        }
        let started = *self.requested_at.get(&piece)?;
        if self.hedged_cursor == Some(piece) {
            if self.cursor_hedges >= Self::MAX_CURSOR_HEDGES {
                return None;
            }
            let base = self.cursor_hedge_at.map_or(started, |at| at.max(started));
            Some((piece, started, base))
        } else {
            Some((piece, started, started))
        }
    }

    /// Wake at the hedge deadline even when no peer is sending. After the deadline
    /// the regular wake or a peer event can retry admission if no slot was free.
    pub(super) fn cursor_hedge_wait(&self, now: Instant) -> Option<Duration> {
        let (piece, started, hedge_base) = self.cursor_hedge_request()?;
        let timeout = self.live_recovery.request_timeout();
        let deadline = hedge_base
            + self
                .active_peers
                .hedge_delay(piece, &self.scheduler, timeout);
        if deadline >= started + timeout {
            return None;
        }
        let remaining = deadline.duration_since(self.output_clock.now(now));
        (!remaining.is_zero() && !self.playback_hold()).then_some(remaining)
    }

    /// A new chunk of `piece` came from `peer_id`. That peer is delivering `piece` and works
    /// through what it has queued behind it, so `piece` and the pieces above it that the peer
    /// holds are not asked of it again for one more request timeout, and the pool is not
    /// stale. A piece below `piece` that the peer holds gets nothing from this chunk: a peer
    /// that keeps sending other pieces may never send it. Output alone no longer decides either.
    pub(super) fn note_peer_chunk(&mut self, peer_id: u64, piece: u64, now: EffectiveInstant) {
        // The piece being received is nearly always the newest entry, and otherwise one of the
        // few that the other admitted peers are sending: a peer sends its pieces one after
        // another, so about one entry per admitted peer is active at once. Only that many of
        // the newest are searched, so a chunk costs a few comparisons. A renewed entry moves
        // to the back, so the list stays in order of last chunk and a full list forgets the
        // entry quiet longest. Only more interleaved pieces than that leave an older copy of
        // an entry behind, which takes a place in the list until it is forgotten.
        if let Some(newest) = self
            .chunk_at
            .back_mut()
            .filter(|newest| newest.0 == piece && newest.1 == peer_id)
        {
            newest.2 = now;
        } else {
            let is_entry =
                |entry: &(u64, u64, EffectiveInstant)| entry.0 == piece && entry.1 == peer_id;
            let older = self
                .chunk_at
                .iter()
                .rev()
                .take(CHUNK_CLOCK_SEARCH)
                .position(is_entry)
                .or_else(|| {
                    // Only a pool of more peers than that looks further.
                    let width = self.live_recovery.max_active_upstreams.min(CHUNK_CLOCKS);
                    (width > CHUNK_CLOCK_SEARCH)
                        .then(|| {
                            self.chunk_at
                                .iter()
                                .rev()
                                .take(width)
                                .skip(CHUNK_CLOCK_SEARCH)
                                .position(is_entry)
                                .map(|at| at + CHUNK_CLOCK_SEARCH)
                        })
                        .flatten()
                });
            if let Some(back) = older {
                let at = self.chunk_at.len() - 1 - back;
                self.chunk_at.remove(at);
            } else if self.chunk_at.len() >= CHUNK_CLOCKS {
                self.chunk_at.pop_front();
            }
            self.chunk_at.push_back((piece, peer_id, now));
        }
        // A restarted solo piece's new owner first sends again what an earlier owner sent.
        let replay = !self.solo_high_water.is_empty()
            && self.solo_high_water.get(&piece).is_some_and(|&high| {
                // A piece the chunk completed holds no partial: that is progress.
                let held = self.reasm.partial_blocks(piece);
                held != 0 && held <= high
            });
        if !replay {
            self.last_chunk = Some(now);
        }
    }

    /// Whether a peer that holds `piece` delivered a chunk of `piece`, or of a lower piece,
    /// within the request timeout.
    fn piece_is_arriving(&self, piece: u64, now: EffectiveInstant) -> bool {
        let timeout = self.live_recovery.request_timeout();
        self.chunk_at.iter().any(|&(received, id, at)| {
            received <= piece
                && now.duration_since(at) < timeout
                && self.active_peers.has_in_flight(id, piece)
        })
    }

    /// Count the timed-out requests for `due` against the peers that hold them, except a peer
    /// that sent a new chunk of any piece it was asked for within the request timeout.
    pub(super) fn note_request_timeout(&mut self, due: &[u64], now: EffectiveInstant) {
        let timeout = self.live_recovery.request_timeout();
        let chunk_at = &self.chunk_at;
        self.active_peers
            .note_timeout(due, now.0, timeout, |peer_id| {
                chunk_at
                    .iter()
                    .any(|&(_, id, at)| id == peer_id && now.duration_since(at) < timeout)
            });
    }

    /// A due piece whose holder is still delivering chunks is slow, not silent: asking that peer
    /// again for the whole piece only repeats the transfer (#824). Leave such a piece alone,
    /// unless another peer can take it, which keeps the cross-peer retry. `queue_room` is how
    /// many more requests a peer can be sent. The scheduler places the due pieces lowest
    /// first, and each placement uses one slot of its peer, so the pieces are taken in that
    /// order, each given the peer the scheduler would choose for its distance from the
    /// cursor, and a peer's room is spent across the whole batch: a piece no other peer has
    /// room for stays with its holder, and the scheduler's last-resort request to the holder
    /// does not come.
    pub(super) fn leave_arriving_pieces(
        &self,
        due: &mut Vec<u64>,
        now: EffectiveInstant,
        queue_room: impl Fn(u64) -> usize,
    ) {
        if self.chunk_at.is_empty() || !due.iter().any(|&piece| self.piece_is_arriving(piece, now))
        {
            return;
        }
        let head = self.request_head();
        let next_needed = self.reasm.next_needed();
        due.sort_unstable();
        let mut reserved = BTreeMap::new();
        // A parked solo piece is placed with its owner before any retry, so its slot is spoken
        // for first, with the same checks that placement makes.
        if !self.solo.is_empty() {
            for (piece, owner) in self.solo.owned_peers() {
                if piece < next_needed || piece > head {
                    continue;
                }
                let taken = reserved.get(&owner).copied().unwrap_or(0);
                if queue_room(owner) > taken
                    && self
                        .active_peers
                        .can_claim(owner, piece, &self.scheduler, taken)
                {
                    reserved.insert(owner, taken + 1);
                }
            }
        }
        let mut pending = self
            .active_peers
            .pending_retries(&self.scheduler, next_needed)
            .peekable();
        let mut reserve = |piece| {
            let backup = self.active_peers.backup_peer_reserving(
                piece,
                &self.scheduler,
                next_needed,
                head,
                &reserved,
                |id, taken| queue_room(id) > taken,
            );
            if let Some(id) = backup {
                *reserved.entry(id).or_insert(0) += 1;
            }
            backup.is_some()
        };
        due.retain(|&piece| {
            // Merge the two sorted streams without allocating a second batch. An
            // older retry has no timer, but still gets first choice of backup slots.
            // A due piece that is also a pending retry (its holder left after a
            // retry) takes one slot, not two.
            let mut pending_retry = false;
            while let Some(earlier) = pending.next_if(|&p| p <= piece) {
                if earlier == piece {
                    pending_retry = true;
                } else {
                    reserve(earlier);
                }
            }
            // A due piece nobody holds and no retry remembers is placed by plain
            // assignment after every retry, so it takes no retry's slot.
            if !pending_retry && self.active_peers.in_flight_peers(piece) == 0 {
                return true;
            }
            reserve(piece) || !self.piece_is_arriving(piece, now)
        });
    }

    /// Pieces still outstanding past the configured request timeout — candidates to re-request.
    /// Also prunes timer bookkeeping for pieces the cursor has already advanced past.
    pub(super) fn timed_out_requests(&mut self, now: EffectiveInstant) -> Vec<u64> {
        let next = self.reasm.next_needed();
        self.requested_at.retain(|&p, _| p >= next);
        let timeout = self.live_recovery.request_timeout();
        let due: Vec<u64> = self
            .requested_at
            .iter()
            .filter(|(_, &at)| now.duration_since(at) >= timeout)
            .map(|(&p, _)| p)
            .filter(|&p| self.solo.is_empty() || !self.solo.owned(p))
            .collect();
        // This runs on every turn of the pool, but only a due piece reads the chunk times, and
        // each read checks the age itself. Pruning the list only when a piece is due keeps it
        // off the hot path.
        if !due.is_empty() {
            self.chunk_at
                .retain(|&(_, _, at)| now.duration_since(at) < timeout);
        }
        due
    }

    /// If the cursor has been stuck past the configured request timeout on a piece no unchoked
    /// upstream can still serve (evicted from every window), skip forward to the lowest piece some peer
    /// does have. Returns the skip target if it skipped. This is the mid-session analogue of
    /// [`resume`](Self::resume)'s reconnect-gap skip — recovering without a full teardown.
    pub(super) fn skip_evicted_gap(&mut self, now: EffectiveInstant) -> Option<u64> {
        if self.playback_hold() {
            return None;
        }
        let next = self.reasm.next_needed();
        if now.duration_since(self.next_needed_since) < self.live_recovery.request_timeout()
            || self.active_peers.any_unchoked_covers(next)
        {
            return None;
        }
        let floor = self.active_peers.lowest_covered_piece()?;
        if floor <= next {
            return None;
        }
        self.skip_evicted_gap_to(floor, now);
        Some(floor)
    }

    pub(super) fn skip_evicted_gap_to(&mut self, floor: u64, now: EffectiveInstant) {
        self.recovery_event(RecoveryEvent::SkippedEvictedGap);
        // Workers may still hold queued whole-piece requests below the new cursor; stop
        // their remaining chunks, as a live-head skip does.
        self.request_floor.fetch_max(floor, Ordering::Relaxed);
        self.reasm.skip_to(floor);
        self.invalidate_stats();
        self.publication.retain(|&piece, _| piece >= floor);
        self.arm_output_gate();
        self.active_peers.prune_below(floor);
        self.requested_at.retain(|&p, _| p >= floor);
        self.received_chunks.retain(|&p, _| p >= floor);
        self.solo_high_water.retain(|&p, _| p >= floor);
        self.piece_producers.retain(|&p, _| p >= floor);
        self.solo.prune_below(floor);
        self.next_needed_since = now;
    }

    /// Enforce the configured live cushion immediately, before requests or publication.
    /// This also drops stale partial/completed pieces and releases their peer slots when
    /// a newly learned head outruns the cursor. Once output exists, a forward skip uses
    /// the same fresh discontinuity gate as an unknown whole-piece loss (issue #169).
    /// Provisional startup positioning has no previously published stream to interrupt.
    pub(super) fn skip_far_behind_live(&mut self, now: EffectiveInstant) -> Option<u64> {
        if self.playback_hold() {
            return None;
        }
        self.request_floor
            .fetch_max(self.head.saturating_sub(self.prefetch), Ordering::Relaxed);
        let next = self.reasm.next_needed();
        if self.head.saturating_sub(next) <= self.prefetch {
            return None;
        }
        let target = self.head.saturating_sub(self.prefetch);
        self.reasm.skip_to(target);
        self.invalidate_stats();
        self.publication.retain(|&piece, _| piece >= target);
        if self.emitted > 0 {
            self.arm_output_gate();
        } else {
            // No published stream exists to mark discontinuous at provisional startup.
            self.reset_alignment();
        }
        self.active_peers.prune_below(target);
        self.requested_at.retain(|&p, _| p >= target);
        self.received_chunks.retain(|&p, _| p >= target);
        self.solo_high_water.retain(|&p, _| p >= target);
        self.piece_producers.retain(|&p, _| p >= target);
        self.solo.prune_below(target);
        self.next_needed_since = now;
        Some(target)
    }

    pub(super) fn arm_output_gate(&mut self) {
        if let Some(recovery) = self.transport_recovery.take() {
            crate::alog!(
                "[mpegts] transport recovery superseded by piece skip: discarded_bytes={} withheld_bytes={} duration_ms={} loss_events={}",
                recovery.discarded_bytes,
                recovery.withheld_bytes,
                recovery.started.elapsed().as_millis(),
                recovery.loss_events
            );
        }
        let gate = std::mem::replace(
            &mut self.output_gate,
            ace_media::mpegts::KeyframeGate::new(),
        );
        if gate.is_locked() {
            self.interrupted_gate = self
                .repeats
                .is_some()
                .then_some((gate, self.discontinuity_pending));
        } else if !self.repeats.as_ref().is_some_and(|r| r.interrupted()) {
            // Video that never got out has passed the filter since.
            self.interrupted_gate = None;
        }
        self.reset_alignment();
        self.discontinuity_pending = true;
    }

    /// Leave out what the emitter sends again (#826).
    pub(super) fn skip_repeats(&mut self) {
        let timeout = self.live_recovery.stale_upstream_timeout();
        self.repeats = Some(ace_media::repeat::RepeatFilter::with_stale_timeout(timeout));
    }

    /// Drop partial packets and held media: the next piece does not follow the last one.
    fn reset_alignment(&mut self) {
        self.resync = ace_media::mpegts::TsResync::new();
        self.resync_credit = CreditTrack::default();
        if let Some(repeats) = &mut self.repeats {
            repeats.reset();
        }
        self.repeat_credit = CreditTrack::default();
    }

    fn filter_output_after_discontinuity(
        &mut self,
        aligned: &[u8],
        spans: &[(std::ops::Range<usize>, Arc<OutputCredit>)],
    ) -> Option<LiveOutput> {
        let output = self.output_gate.push_report(aligned);
        if let Some(recovery) = &mut self.transport_recovery {
            recovery.withheld_bytes += output.withheld_bytes;
        }
        if let Some(reason) = output.resumed {
            self.interrupted_gate = None;
            if let Some(recovery) = self.transport_recovery.take() {
                if let Some(suppressed) = self.resume_log.admit(Instant::now()) {
                    crate::alog!(
                        "[mpegts] transport recovery resumed: reason={reason:?} discarded_bytes={} withheld_bytes={} duration_ms={} loss_events={} suppressed={suppressed}",
                        recovery.discarded_bytes,
                        recovery.withheld_bytes,
                        recovery.started.elapsed().as_millis(),
                        recovery.loss_events
                    );
                }
            }
        }
        if !output.bytes.is_empty() {
            let mut credits = Vec::new();
            let mut at = 0;
            for range in &output.forwarded {
                while at < spans.len() && spans[at].0.end <= range.start {
                    at += 1;
                }
                let mut j = at;
                while j < spans.len() && spans[j].0.start < range.end {
                    if !credits.iter().any(|old| Arc::ptr_eq(old, &spans[j].1)) {
                        credits.push(spans[j].1.clone());
                    }
                    j += 1;
                }
            }
            self.pending_credit.push_back(credits);
        }
        (!output.bytes.is_empty()).then(|| LiveOutput {
            bytes: Bytes::from(output.bytes),
            discontinuity: self.take_discontinuity(),
        })
    }

    #[cfg(test)]
    pub(super) fn resync_output(&mut self, bytes: &[u8]) -> Vec<LiveOutput> {
        let output = self.resync_output_credited(bytes, None);
        self.pending_credit.clear();
        output
    }

    pub(super) fn resync_output_credited(
        &mut self,
        bytes: &[u8],
        credit: Option<Arc<OutputCredit>>,
    ) -> Vec<LiveOutput> {
        self.resync_credit.add(bytes.len(), credit);
        let report = self.resync.push_report(bytes);
        let spans = self.resync_credit.settle(&report.selected, report.consumed);
        let mut start = 0;
        let (bytes, mut boundaries, spans) = match &mut self.repeats {
            None => (report.bytes, report.boundaries, spans),
            Some(repeats) => {
                self.repeat_credit.add_spans(report.bytes.len(), spans);
                let output = repeats.push(report, Instant::now());
                for repeat in &output.skipped {
                    if let Some(suppressed) = self.repeat_log.admit(Instant::now()) {
                        crate::alog!(
                            "[ace] left out a repeat by the emitter: back_ms={} frames={} suppressed={suppressed}",
                            repeat.duration.as_millis(),
                            repeat.frames
                        );
                    }
                }
                let spans = self.repeat_credit.settle(&output.selected, output.consumed);
                let gate = output.rejoined.and_then(|_| self.interrupted_gate.take());
                if let Some((at, gate)) = output.rejoined.zip(gate) {
                    // What came between the piece skip and the copy belongs to the copy.
                    (self.output_gate, self.discontinuity_pending) = gate;
                    self.transport_recovery = None;
                    start = at;
                }
                (output.bytes, output.boundaries, spans)
            }
        };
        boundaries.retain(|boundary| start == 0 || boundary.output_offset > start);
        let mut chunks = Vec::new();
        let mut emitted = self.emitted;
        for boundary in boundaries {
            if let Some(prefix) = self.filter_output_after_discontinuity(
                &bytes[start..boundary.output_offset],
                &slice_credit(&spans, start..boundary.output_offset),
            ) {
                emitted += prefix.bytes.len() as u64;
                chunks.push(prefix);
            }
            self.output_gate.rearm_for_discontinuity();
            self.discontinuity_pending = true;
            start = boundary.output_offset;
            if boundary.discarded_bytes == 0 {
                // Media goes on elsewhere after a repeat; no bytes were lost.
                continue;
            }
            if let Some(suppressed) = self.resync_log.admit(Instant::now()) {
                crate::alog!(
                    "[mpegts] transport resync discarded boundary bytes: discarded_bytes={} batch_aligned_offset={} stream_output_offset={} suppressed={suppressed}",
                    boundary.discarded_bytes,
                    boundary.output_offset,
                    emitted
                );
            }
            let recovery = self
                .transport_recovery
                .get_or_insert_with(|| TransportRecovery {
                    started: Instant::now(),
                    discarded_bytes: 0,
                    withheld_bytes: 0,
                    loss_events: 0,
                });
            recovery.discarded_bytes += boundary.discarded_bytes;
            recovery.loss_events += 1;
        }
        if let Some(suffix) = self.filter_output_after_discontinuity(
            &bytes[start..],
            &slice_credit(&spans, start..bytes.len()),
        ) {
            chunks.push(suffix);
        }
        chunks
    }

    pub(super) fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity_pending)
    }

    #[cfg(test)]
    pub(super) fn output_gate_armed(&self) -> bool {
        !self.output_gate.is_locked()
    }

    pub(super) fn register_active_peer(
        &mut self,
        id: u64,
        addr: SocketAddrV4,
        window: WireLivePosition,
    ) {
        // An admitted peer's claim bounds requests at once; the trusted head waits for
        // corroboration in `refresh_trusted_head` (#560).
        self.advertised_head = self.advertised_head.max(window.max_piece.max(0) as u64);
        self.active_peers.insert(id, addr, window);
    }

    pub(super) fn set_peer_unchoked(&mut self, id: u64, unchoked: bool) -> bool {
        self.active_peers.set_unchoked(id, unchoked)
    }

    /// `peer_id` sent Choke and will drop the requests it has not answered (#764).
    ///
    /// Pieces only that peer held return to the free set, so another unchoked peer can
    /// take them without waiting out the request timeout. A piece still held by someone
    /// else, and a stale slot on a former #561 owner, stay with the peer who has them.
    /// A piece this peer owns for a solo refetch stays reserved for that peer: handing
    /// it to a second peer would mix bytes or hedge the refetch. Returns whether any
    /// request slot was cleared, so the caller can schedule immediately.
    pub(super) fn release_choked_requests(&mut self, peer_id: u64, addr: SocketAddrV4) -> bool {
        let pieces = self.active_peers.drain_in_flight(peer_id);
        if pieces.is_empty() {
            return false;
        }
        let solo = !self.solo.is_empty();
        for piece in pieces {
            let owned_here = solo && self.solo.owned_by(piece, peer_id, addr);
            let owned_elsewhere = solo && self.solo.owned(piece) && !owned_here;
            if owned_elsewhere || self.active_peers.piece_in_flight(piece) {
                continue;
            }
            self.requested_at.remove(&piece);
            if owned_here {
                // Stay in `scheduler.requested` with no in-flight holder. The owner
                // can be asked again after Unchoke; nobody else can take the piece.
                continue;
            }
            self.scheduler.on_drop(piece);
        }
        true
    }

    pub(super) fn update_peer_window(&mut self, id: u64, min_piece: u64, max_piece: u64) {
        self.active_peers.update_window(id, min_piece, max_piece);
    }
}

type CreditSpan = (std::ops::Range<usize>, Arc<OutputCredit>);

/// Which producer each undecided byte of a filtering stage came from.
#[derive(Default)]
pub(super) struct CreditTrack {
    pub(super) spans: Vec<CreditSpan>,
    /// Undecided bytes, credited or not.
    len: usize,
}

impl CreditTrack {
    fn add(&mut self, len: usize, credit: Option<Arc<OutputCredit>>) {
        if let Some(credit) = credit.filter(|_| len > 0) {
            self.spans.push((self.len..self.len + len, credit));
        }
        self.len += len;
    }

    fn add_spans(&mut self, len: usize, spans: Vec<CreditSpan>) {
        let base = self.len;
        self.spans.extend(
            spans
                .into_iter()
                .map(|(range, credit)| (base + range.start..base + range.end, credit)),
        );
        self.len += len;
    }

    /// The credit of the `selected` ranges, positioned in their concatenation. Drops what
    /// belongs to the `consumed` prefix.
    fn settle(&mut self, selected: &[std::ops::Range<usize>], consumed: usize) -> Vec<CreditSpan> {
        let mut spans = Vec::new();
        let mut at = 0;
        let mut offset = 0;
        for range in selected {
            while at < self.spans.len() && self.spans[at].0.end <= range.start {
                at += 1;
            }
            let mut j = at;
            while j < self.spans.len() && self.spans[j].0.start < range.end {
                let (source, credit) = &self.spans[j];
                let start = source.start.max(range.start);
                let end = source.end.min(range.end);
                spans.push((
                    offset + start - range.start..offset + end - range.start,
                    credit.clone(),
                ));
                j += 1;
            }
            offset += range.len();
        }
        self.spans.retain_mut(|(range, _)| {
            if range.end <= consumed {
                return false;
            }
            *range = range.start.saturating_sub(consumed)..range.end - consumed;
            true
        });
        self.len -= consumed;
        spans
    }
}

fn slice_credit(
    spans: &[(std::ops::Range<usize>, Arc<OutputCredit>)],
    range: std::ops::Range<usize>,
) -> Vec<(std::ops::Range<usize>, Arc<OutputCredit>)> {
    let first = spans.partition_point(|(source, _)| source.end <= range.start);
    let last = spans.partition_point(|(source, _)| source.start < range.end);
    spans[first..last]
        .iter()
        .filter_map(|(source, credit)| {
            let start = source.start.max(range.start);
            let end = source.end.min(range.end);
            (start < end).then(|| (start - range.start..end - range.start, credit.clone()))
        })
        .collect()
}

/// `head`, believed at most `horizon` pieces past `received_edge`, the highest piece
/// actually received. Pieces past the real live edge do not exist yet, so no claim,
/// however many hosts repeat it, lifts this bound faster than real pieces arrive. The
/// single-host trusted head uses one request horizon; the lagging-upstream decision uses
/// no horizon at all (#606).
pub(super) fn within_received(head: u64, received_edge: u64, horizon: u64) -> u64 {
    head.min(received_edge.saturating_add(horizon))
}

const RECOVERY_LOG_INTERVAL: Duration = Duration::from_secs(1);

/// Writes at most one line per [`RECOVERY_LOG_INTERVAL`] about one kind of event. A line
/// describes its own event only, and says how many before it were left out: figures added up
/// across events would be reported with whichever one comes next, perhaps hours later.
#[derive(Default)]
pub(super) struct LogLimit {
    last: Option<Instant>,
    suppressed: u64,
}
impl LogLimit {
    /// How many events were left out since the last line, if this one gets a line.
    fn admit(&mut self, now: Instant) -> Option<u64> {
        if self
            .last
            .is_some_and(|last| now.saturating_duration_since(last) < RECOVERY_LOG_INTERVAL)
        {
            self.suppressed += 1;
            return None;
        }
        self.last = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

#[cfg(test)]
mod log_limit_tests {
    use super::*;

    #[test]
    fn one_line_per_interval_says_how_many_were_left_out() {
        let mut limit = LogLimit::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        assert_eq!(limit.admit(at(0)), Some(0));
        for ms in 1..=5 {
            assert_eq!(limit.admit(at(ms)), None);
        }
        assert_eq!(limit.admit(at(999)), None);
        assert_eq!(limit.admit(at(1_000)), Some(6));
        assert_eq!(limit.admit(at(60_000)), Some(0), "reported once");
    }
}

#[cfg(test)]
mod resume_floor_tests {
    use super::*;

    fn window(max_piece: i64) -> WireLivePosition {
        WireLivePosition {
            min_piece: 0,
            max_piece,
            position: -1,
            distance_from_source: 1,
        }
    }

    /// Inbound adoption keeps a peer below the floor with the seeder, so the floor must be
    /// exactly the edge the pool's own stale-window check applies: accepted at the floor,
    /// rejected one piece below it.
    #[test]
    fn floor_is_the_exact_edge_of_window_can_resume() {
        // Behind the head, at the head, caught up past the head, and the very first piece.
        for (next_needed, head) in [(100, 120), (120, 120), (121, 120), (0, 0), (5, 3)] {
            let cursor = ResumeCursor { next_needed, head };
            let floor = cursor.floor() as i64;
            assert!(
                cursor.window_can_resume(&window(floor)),
                "accepted at the floor: next_needed={next_needed} head={head}"
            );
            assert!(
                !cursor.window_can_resume(&window(floor - 1)),
                "rejected below the floor: next_needed={next_needed} head={head}"
            );
            assert!(cursor.window_can_resume(&window(floor + 1000)));
        }
    }
}
