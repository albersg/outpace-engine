use super::*;

pub(super) fn record_pool_losses(
    candidates: &mut SessionCandidates,
    loss_count: &mut usize,
    addrs: impl IntoIterator<Item = SocketAddrV4>,
) {
    for addr in addrs {
        candidates.failed(addr, Instant::now());
        *loss_count = loss_count.saturating_add(1);
    }
}

/// Apply new bounds monotonically. An advancing peer can supply new pieces even when
/// another peer already advertised a higher shared head.
pub(super) fn update_runtime_window(
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
    peer_id: u64,
    min_piece: u64,
    max_piece: u64,
) -> bool {
    let Some(peer) = peers.get_mut(&peer_id) else {
        return false;
    };
    let min_piece = peer.min_piece.max(min_piece);
    let max_piece = peer.max_piece.max(max_piece).max(min_piece);
    let new_requests_possible = max_piece > peer.max_piece || max_piece > continuity.request_head();
    continuity.advertised_head = continuity.advertised_head.max(max_piece);
    if min_piece != peer.min_piece || max_piece != peer.max_piece {
        peer.min_piece = min_piece;
        peer.max_piece = max_piece;
        continuity.update_peer_window(peer_id, min_piece, max_piece);
        continuity.refresh_trusted_head();
    }
    new_requests_possible
}

/// How [`send_peer_command`] disposed of a message.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PeerSend {
    /// Queued for the peer worker to write.
    Queued,
    /// The command queue was full, so the message was dropped and the peer kept. Only
    /// best-effort replies go through here (reciprocal chunks, Unchoke), and a peer that
    /// really stops reading is lost by the worker's own write timeout.
    Dropped,
    /// The worker is gone and has been aborted. This is a marker, not an accounted
    /// loss: the generation stays current until its closed-peer event reaches terminal
    /// handling, which records the loss exactly once.
    Lost(SocketAddrV4),
    /// No such peer.
    Absent,
}

pub(super) async fn send_peer_command(
    peer_id: u64,
    msg: PeerMessage,
    peers: &mut BTreeMap<u64, PeerRuntime>,
    _continuity: &mut Continuity,
) -> PeerSend {
    let Some(peer) = peers.get(&peer_id) else {
        return PeerSend::Absent;
    };
    match peer.commands.try_send(PeerCommand::Send(msg)) {
        Ok(()) => PeerSend::Queued,
        Err(mpsc::error::TrySendError::Full(_)) => PeerSend::Dropped,
        Err(mpsc::error::TrySendError::Closed(_)) => {
            peer.worker.abort();
            PeerSend::Lost(peer.addr)
        }
    }
}

/// How many commands a peer's queue may already hold for a reciprocal reply to still be
/// queued (#570). The queue is shared with our own `RequestPiece` commands, and request
/// admission only uses its free slots. Without a limit, a peer that requests from us
/// faster than our uplink drains could fill the queue with replies and leave admission
/// no slot to request the live head from it. A quarter of the queue (16 of 64) keeps at
/// least three quarters for requests, and bounds what a new request waits behind at 16
/// chunks (256 KiB at 16 KiB chunks). The kernel send buffer keeps the socket busy past
/// that, so a deeper reply backlog would add little upload.
///
/// The peer worker also stops reading its socket while it writes a command, so a slow
/// uplink delays what the peer sends us too. That predates #570; this limit bounds it to
/// the time the uplink takes to drain at most 16 replies. Removing it fully would need
/// split read and write halves or a separate priority channel for requests.
fn reply_backlog_limit(max_capacity: usize) -> usize {
    (max_capacity / 4).max(1)
}

/// Whether a reciprocal reply to this peer still fits under [`reply_backlog_limit`].
/// A closed queue answers true so the send reports the closed worker.
pub(super) fn has_reply_room(peer: &PeerRuntime) -> bool {
    let max = peer.commands.max_capacity();
    peer.commands.is_closed()
        || max.saturating_sub(peer.commands.capacity()) < reply_backlog_limit(max)
}

/// [`send_peer_command`] for a reciprocal reply: past [`reply_backlog_limit`] the reply
/// is [`PeerSend::Dropped`] like a full queue, keeping the rest of the queue for our
/// requests to that peer.
pub(super) async fn send_peer_reply(
    peer_id: u64,
    msg: PeerMessage,
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
) -> PeerSend {
    match peers.get(&peer_id) {
        None => PeerSend::Absent,
        Some(peer) if !has_reply_room(peer) => PeerSend::Dropped,
        Some(_) => send_peer_command(peer_id, msg, peers, continuity).await,
    }
}

#[cfg(test)]
pub(super) fn spawn_learned_connects(
    candidates: &mut SessionCandidates,
    peers: &BTreeMap<u64, PeerRuntime>,
    infohash: [u8; 20],
    max_parallel: usize,
    tx: &mpsc::Sender<PoolRefill>,
    tasks: &mut tokio::task::JoinSet<(SocketAddrV4, Option<PeerConnectFailure>, bool)>,
    pending: &mut HashSet<SocketAddrV4>,
) {
    spawn_candidate_connects(CandidateConnectInputs {
        held: None,
        candidates,
        peers,
        infohash,
        max_parallel,
        tx,
        tasks,
        pending,
        include_discovered: false,
    });
}

pub(super) fn finish_candidate_connect(
    (addr, failure, queued): (SocketAddrV4, Option<PeerConnectFailure>, bool),
    pending: &mut HashSet<SocketAddrV4>,
    candidates: &mut SessionCandidates,
) -> bool {
    if !queued {
        pending.remove(&addr);
    }
    if let Some(failure) = failure {
        candidates.explored(failure.addr);
        candidates.failed(failure.addr, Instant::now());
        return true;
    }
    false
}

pub(super) struct CandidateConnectInputs<'a> {
    pub(super) held: Option<SocketAddrV4>,
    pub(super) candidates: &'a mut SessionCandidates,
    pub(super) peers: &'a BTreeMap<u64, PeerRuntime>,
    pub(super) infohash: [u8; 20],
    pub(super) max_parallel: usize,
    pub(super) tx: &'a mpsc::Sender<PoolRefill>,
    pub(super) tasks:
        &'a mut tokio::task::JoinSet<(SocketAddrV4, Option<PeerConnectFailure>, bool)>,
    pub(super) pending: &'a mut HashSet<SocketAddrV4>,
    pub(super) include_discovered: bool,
}

pub(super) fn spawn_candidate_connects(mut inputs: CandidateConnectInputs<'_>) {
    let (sources, pex) = inputs.candidates.learned_counts();
    if !inputs.include_discovered && sources + pex == 0 {
        return;
    }
    let active: HashSet<SocketAddrV4> = inputs
        .peers
        .values()
        .map(|peer| peer.addr)
        .chain(inputs.held)
        .collect();
    let now = Instant::now();
    let include_discovered = inputs.include_discovered;
    let list = |candidates: &SessionCandidates| {
        if include_discovered {
            candidates.eligible(now)
        } else {
            candidates.eligible_learned(now)
        }
    };
    let mut eligible = list(inputs.candidates);
    // A choked peer's cooldown assumed another candidate to dial. If that one is gone too,
    // dial the choked peer again rather than leave the pool waiting.
    if inputs.pending.is_empty()
        && inputs.tasks.is_empty()
        && eligible.iter().all(|addr| active.contains(addr))
        && inputs.candidates.release_choked_holds(now)
    {
        eligible = list(inputs.candidates);
    }
    let cohort = inputs
        .candidates
        .exploration_cohort(now, &active, inputs.pending);
    for addr in eligible {
        if Some(inputs.candidates.explorations(addr)) != cohort {
            continue;
        }
        if inputs.tasks.len() >= inputs.max_parallel || inputs.pending.len() >= inputs.max_parallel
        {
            break;
        }
        spawn_candidate_connect(&mut inputs, addr);
    }
}

/// Reserve a slot from the shared connection allowance before a dial starts.
pub(super) fn reserve_candidate_connect(
    inputs: &mut CandidateConnectInputs<'_>,
    addr: SocketAddrV4,
) -> bool {
    if inputs.tasks.len() >= inputs.max_parallel
        || inputs.pending.len() >= inputs.max_parallel
        || inputs.held == Some(addr)
        || inputs.peers.values().any(|peer| peer.addr == addr)
        || !inputs.pending.insert(addr)
    {
        return false;
    }
    inputs
        .candidates
        .attempting(addr, Instant::now() + CONNECT_TIMEOUT);
    true
}

pub(super) fn spawn_candidate_connect(
    inputs: &mut CandidateConnectInputs<'_>,
    addr: SocketAddrV4,
) -> bool {
    if !reserve_candidate_connect(inputs, addr) {
        return false;
    }
    let discovered = inputs.candidates.kind(addr) == CandidateKind::Discovered;
    let tx = inputs.tx.clone();
    let policy = inputs.candidates.policy().clone();
    let infohash = inputs.infohash;
    inputs.tasks.spawn(async move {
        let (failure, queued) = match connect_upstream_with_policy(addr, infohash, policy).await {
            PeerConnectAttempt::Connected(upstream, _) => {
                let received_at = Instant::now();
                let receipt = if discovered {
                    PoolRefill::ReservedDiscovered(upstream, received_at)
                } else {
                    PoolRefill::Learned(upstream, received_at)
                };
                (None, tx.try_send(receipt).is_ok())
            }
            PeerConnectAttempt::Failed(failure) => (Some(failure), false),
        };
        // Successful queued peers remain pending until activation/rejection; neither
        // cooldown expiry nor gossip can race an older cohort into their capacity.
        (addr, failure, queued)
    });
    true
}

// Drain any gossip that was still running when the media pool was selected.
pub(super) async fn harvest_stale_gossip(
    tasks: &mut tokio::task::JoinSet<SessionCandidates>,
    candidates: &mut SessionCandidates,
) {
    while let Some(joined) = tasks.join_next().await {
        if let Ok(learned) = joined {
            candidates.learn_gossip(learned);
        }
    }
}

pub(super) type GossipJob =
    std::pin::Pin<Box<dyn std::future::Future<Output = SessionCandidates> + Send>>;

// Owns the socket and signed bytes, never candidate or actor state. The deadline
// includes the handshake write. The job never requests media.
#[cfg(test)]
pub(super) fn stale_gossip_job(
    upstream: ConnectedUpstream,
    identity: &Identity,
    deadline: tokio::time::Instant,
) -> GossipJob {
    stale_gossip_job_with_policy(upstream, identity, deadline, &Default::default())
}
pub(super) fn stale_gossip_job_with_policy(
    mut upstream: ConnectedUpstream,
    identity: &Identity,
    deadline: tokio::time::Instant,
    policy: &crate::peer_policy::PeerPolicy,
) -> GossipJob {
    let hs = OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: 2,
        mi: None,
        node: policy.node_fields(),
        peer_ip: Some(upstream.addr.ip().octets()),
        metadata_size: None,
    };
    let handshake = PeerMessage::Extended {
        ext_id: 0,
        payload: hs.sign_and_encode(identity),
    };
    let sender = upstream.addr;
    Box::pin(async move {
        let mut learned = SessionCandidates::default();
        let _ = tokio::time::timeout_at(deadline, async {
            if upstream.session.send(&handshake).await.is_err() {
                return;
            }
            for _ in 0..32 {
                match upstream.session.read_message().await {
                    Ok(PeerMessage::Unknown { id: 12, payload }) => {
                        for addr in ace_wire::peer_exchange::parse_peer_exchange(&payload) {
                            if referral_allowed(sender, addr) {
                                learned.learn(addr, CandidateKind::Pex);
                            }
                        }
                    }
                    Ok(PeerMessage::Unknown { id: 36, payload }) => {
                        if let Some(addr) = ace_wire::peer_exchange::parse_peer_announce(&payload) {
                            if referral_allowed(sender, addr) {
                                learned.learn(addr, CandidateKind::Source);
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(_) => return,
                }
            }
        })
        .await;
        learned
    })
}

/// A #561 piece whose owner is not currently fetching it. Ask that owner again
/// once they are unchoked; otherwise keep the piece reserved so the scheduler
/// cannot hedge it onto a second peer (#764).
fn reissue_solo_to_owner(
    continuity: &mut Continuity,
    queue_slots: &mut BTreeMap<u64, usize>,
    head: u64,
) -> Vec<crate::scheduler::PeerAssignment> {
    let next = continuity.reasm.next_needed();
    let owned = continuity.solo.owned_peers();
    let mut out = Vec::new();
    for (piece, owner) in owned {
        if piece < next || piece > head || continuity.scheduler.is_completed(piece) {
            continue;
        }
        if continuity.active_peers.has_in_flight(owner, piece) {
            continue;
        }
        let room = queue_slots.get(&owner).is_some_and(|slots| *slots > 0);
        if room
            && continuity
                .active_peers
                .claim(owner, piece, &mut continuity.scheduler)
        {
            if let Some(slots) = queue_slots.get_mut(&owner) {
                *slots -= 1;
            }
            out.push(crate::scheduler::PeerAssignment {
                peer_id: owner,
                piece,
            });
        } else if !continuity.scheduler.is_requested(piece) {
            continuity.scheduler.hold_request(piece);
        }
    }
    out
}

pub(super) async fn advance_pool_requests(
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
    chunks_per_piece: u16,
) -> Vec<SocketAddrV4> {
    advance_with_slots(peers, continuity, chunks_per_piece, None)
}

fn command_slots(peers: &BTreeMap<u64, PeerRuntime>) -> BTreeMap<u64, usize> {
    peers
        .iter()
        .map(|(&id, peer)| {
            let slots = if peer.commands.is_closed() {
                0
            } else {
                peer.commands.capacity()
            };
            (id, slots)
        })
        .collect()
}

fn advance_with_slots(
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
    chunks_per_piece: u16,
    slots: Option<BTreeMap<u64, usize>>,
) -> Vec<SocketAddrV4> {
    if continuity.playback_hold() {
        return Vec::new();
    }
    // Requests proceed during the initial corroboration interval (#521): only output
    // waits for the decision. A newer window later raises the floor and drops these.
    continuity.skip_far_behind_live(continuity.output_clock.now(Instant::now()));
    // Only this actor produces commands; workers can only release these slots.
    // Keep snapshot, selection and enqueue free of awaits.
    let mut queue_slots = slots.unwrap_or_else(|| command_slots(peers));
    let request_head = continuity.request_head();
    let next_needed = continuity.reasm.next_needed();
    // The tracker is empty on the normal path, so scheduling stays the single assign
    // below. A parked #561 piece is reissued only to its owner, once that owner is
    // unchoked (#764).
    let assignments = if continuity.solo.is_empty() {
        continuity.active_peers.assign_with_queue_slots(
            &mut continuity.scheduler,
            next_needed,
            request_head,
            &queue_slots,
        )
    } else {
        let mut issued = reissue_solo_to_owner(continuity, &mut queue_slots, request_head);
        issued.extend(continuity.active_peers.assign_with_queue_slots(
            &mut continuity.scheduler,
            next_needed,
            request_head,
            &queue_slots,
        ));
        issued
    };
    let now = continuity.output_clock.now(Instant::now());
    let mut failed = HashSet::new();
    for assignment in assignments {
        let admitted = if failed.contains(&assignment.peer_id) {
            None
        } else if let Some(peer) = peers.get(&assignment.peer_id) {
            if peer
                .commands
                .try_send(PeerCommand::RequestPiece {
                    piece: assignment.piece,
                    chunks_per_piece,
                })
                .is_err()
            {
                // Retain this generation for its queued reliable events.
                peer.worker.abort();
                failed.insert(assignment.peer_id);
                None
            } else {
                Some(peer.addr)
            }
        } else {
            None
        };
        if let Some(addr) = admitted {
            continuity
                .requested_at
                .entry(assignment.piece)
                .or_insert(now);
            // A solo piece (#561) belongs to the peer that was just asked for all of it.
            if !continuity.solo.is_empty()
                && continuity
                    .solo
                    .assign(assignment.piece, assignment.peer_id, addr, now)
            {
                continuity.reasm.discard_partial(assignment.piece);
                continuity.received_chunks.remove(&assignment.piece);
                continuity.piece_producers.remove(&assignment.piece);
            }
        } else {
            // Undo only the unsent selection, not old admitted work or B's slots.
            continuity
                .active_peers
                .cancel_assignment(assignment.peer_id, assignment.piece);
            continuity.scheduler.on_drop(assignment.piece);
            // The unsent request must not free a #561 piece for a second peer.
            if !continuity.solo.is_empty() && continuity.solo.owned(assignment.piece) {
                continuity.scheduler.hold_request(assignment.piece);
            }
        }
    }
    // Loss accounting/removal belongs to the pool's terminal event branch.
    Vec::new()
}

/// Poll one FIFO event, or synthesize Lost after a finished worker's prefix.
pub(super) fn poll_closed_peer_event(
    peers: &BTreeMap<u64, PeerRuntime>,
    events: &mut mpsc::Receiver<PeerEvent>,
    pending: &mut BTreeMap<u64, (SocketAddrV4, usize)>,
) -> Option<PeerEvent> {
    pending.retain(|id, (addr, _)| peers.get(id).is_some_and(|peer| peer.addr == *addr));
    for (&id, peer) in peers {
        if peer.commands.is_closed() && peer.worker.is_finished() {
            // No more events can be sent by this worker. Its queued tail is
            // within at most the channel capacity, even with concurrent senders.
            pending
                .entry(id)
                .or_insert((peer.addr, events.max_capacity()));
        }
    }
    // Fully free capacity also excludes reserved, not-yet-published messages.
    let drained = events.capacity() == events.max_capacity();
    if let Some(event) = pending.iter().find_map(|(&peer_id, &(addr, remaining))| {
        (remaining == 0 || drained).then_some(PeerEvent::Lost {
            peer_id,
            addr,
            reason: PeerLossReason::WorkerClosed,
        })
    }) {
        return Some(event);
    }
    if pending.is_empty() {
        return None;
    }
    // Service the queued prefix before unrelated wakes can prolong retention.
    let Ok(event) = events.try_recv() else {
        return None;
    };
    for (_, remaining) in pending.values_mut() {
        *remaining = remaining.saturating_sub(1);
    }
    Some(event)
}

/// Record a peer's advertised `mi` window for live statistics and return its validated bounds
/// when the payload carries both.
pub(super) fn observe_live_window(
    c: &mut Continuity,
    peer: u64,
    payload: &[u8],
) -> Option<(u64, u64)> {
    let Ok((root, _)) = ace_wire::bencode::Bencode::parse_prefix(payload) else {
        return None;
    };
    let dict = if root.get(b"max_piece").is_some() {
        &root
    } else {
        root.get(b"mi")?
    };
    let value = |key: &[u8]| {
        dict.get(key)
            .and_then(ace_wire::bencode::Bencode::as_int)
            .and_then(|value| u64::try_from(value).ok())
    };
    let bounds = value(b"min_piece")
        .zip(value(b"max_piece"))
        .filter(|&(min, max)| min <= max && max <= u64::from(u32::MAX));
    c.active_peers.observe_window(peer, bounds);
    bounds
}

#[cfg(test)]
pub(super) fn ready_buffer_snapshot(continuity: &Continuity, bitrate: Option<u64>) -> (u64, u64) {
    let mut clock = ace_media::mpegts::SelectedPcrClock::new();
    let mut bytes = 0_u64;
    let mut pieces = 0_u64;
    for chunk in continuity.reasm.ready_chunks() {
        pieces += 1;
        bytes = bytes.saturating_add(chunk.len() as u64);
        for packet in chunk.as_chunks::<{ ace_media::mpegts::TS_PACKET_LEN }>().0 {
            clock.observe(ace_media::mpegts::ts_timing(packet));
        }
    }
    let duration = clock
        .elapsed()
        .filter(|duration| !duration.is_zero())
        .or_else(|| {
            bitrate
                .filter(|rate| *rate > 0)
                .map(|rate| Duration::from_secs_f64(bytes as f64 / rate as f64))
        })
        .unwrap_or_default();
    (duration.as_millis().min(u64::MAX as u128) as u64, pieces)
}

pub(super) fn publish_live_stats(
    c: &Continuity,
    metrics: Option<&Arc<dyn LiveObserver>>,
    info: &StreamInfo,
) {
    let Some(metrics) = metrics else {
        return;
    };
    let _ = info;
    let result = c.stats_scan.result(c.reasm.next_needed());
    let (buffer_ms, buffer_pieces) = result.unwrap_or_default();
    let bounds = c.active_peers.coverage_bounds();
    metrics.publish_position(
        Some(LivePosition {
            pos: Some(c.reasm.next_needed()),
            delivered: c.delivered_cursor(),
            last: Some(c.request_head()),
            head: Some(c.trusted_head()),
            live_first: bounds.map(|(first, _)| first),
            live_last: bounds.map(|(_, last)| last),
            buffer_pieces,
            buffer_complete: result.is_some(),
        }),
        buffer_ms,
    );
    if let Some(cell) = &c.piece_window {
        cell.publish_if_wanted(|| c.piece_window_snapshot());
    }
}

#[cfg(test)]
pub(super) fn take_ready_with_stats(
    c: &mut Continuity,
    metrics: Option<&Arc<dyn LiveObserver>>,
    info: &StreamInfo,
) -> Vec<u8> {
    publish_live_stats(c, metrics, info);
    if c.publication_hold() {
        return Vec::new();
    }
    let before = c.reasm.next_needed();
    let ready = c.reasm.take_ready();
    if before != c.reasm.next_needed() {
        c.invalidate_stats();
    }
    let next = c.reasm.next_needed();
    c.publication.retain(|&piece, _| piece >= next);
    if let Some(metrics) = metrics {
        metrics.received_bytes(ready.len() as u64);
    }
    publish_live_stats(c, metrics, info);
    ready
}

/// How many more request commands peer `id` can take: none when it is gone or closed.
fn queue_room(peers: &BTreeMap<u64, PeerRuntime>, id: u64) -> usize {
    peers
        .get(&id)
        .filter(|peer| !peer.commands.is_closed())
        .map_or(0, |peer| peer.commands.capacity())
}

/// Spend a spare request slot on the cursor without restarting its timeout, up to
/// [`Continuity::MAX_CURSOR_HEDGES`] distinct backups spaced by `hedge_delay`.
fn hedge_cursor_request(
    peers: &BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
    chunks_per_piece: u16,
    now: EffectiveInstant,
) {
    if peers.len() < 2 {
        return;
    }
    let Some((piece, started, hedge_base)) = continuity.cursor_hedge_request() else {
        return;
    };
    let timeout = continuity.live_recovery.request_timeout();
    if now.duration_since(started) >= timeout
        || now.duration_since(hedge_base)
            < continuity
                .active_peers
                .hedge_delay(piece, &continuity.scheduler, timeout)
    {
        return;
    }
    let Some(id) = continuity.active_peers.hedge_backup_peer(
        piece,
        &continuity.scheduler,
        continuity.request_head(),
        |id| queue_room(peers, id) > 0,
    ) else {
        return;
    };
    if !continuity
        .active_peers
        .claim(id, piece, &mut continuity.scheduler)
    {
        return;
    }
    if peers[&id]
        .commands
        .try_send(PeerCommand::RequestPiece {
            piece,
            chunks_per_piece,
        })
        .is_ok()
    {
        if continuity.hedged_cursor == Some(piece) {
            continuity.cursor_hedges = continuity.cursor_hedges.saturating_add(1);
        } else {
            continuity.hedged_cursor = Some(piece);
            continuity.cursor_hedges = 1;
        }
        continuity.cursor_hedge_at = Some(now);
    } else {
        continuity.active_peers.cancel_assignment(id, piece);
    }
}

/// Periodic self-heal for the request pipeline (runs on each pool loop tick): requeue any
/// piece outstanding past the configured request timeout and skip a piece evicted from every
/// upstream window, then re-issue requests. A timed-out piece is only requeued in the *scheduler* (its
/// original peer keeps the in-flight slot), so [`ActivePeers::assign`] steers the retry to a
/// peer with more spare capacity — i.e. a different, faster one when available. If no retry
/// was assigned, release the old slots for that piece so full capacity cannot prevent retrying.
/// Returns any peers dropped while re-issuing requests.
pub(super) async fn retransmit_stalled_requests(
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
    chunks_per_piece: u16,
    now: Instant,
) -> Vec<SocketAddrV4> {
    if continuity.playback_hold() {
        return Vec::new();
    }
    let mut changed = false;
    let now = continuity.output_clock.now(now);
    let head = continuity.head;
    if let Some(target) = continuity.skip_far_behind_live(now) {
        crate::alog!(
            "[ace] cursor fell too far behind live edge {head}; re-syncing forward to piece {target}"
        );
        changed = true;
    }
    if let Some(floor) = continuity.skip_evicted_gap(now) {
        crate::alog!(
            "[ace] next needed piece evicted from all upstream windows; skipping ahead to {floor}"
        );
        changed = true;
    }
    hedge_cursor_request(peers, continuity, chunks_per_piece, now);
    // Expiring parked owners must not reserve a backup slot in this sweep.
    let silent = continuity.release_silent_solo(now);
    if !silent.is_empty() {
        crate::alog!(
            "[ace] handing over {} solo piece(s) whose peer stayed silent > {:?} (from {})",
            silent.len(),
            continuity.live_recovery.solo_silence_timeout(),
            continuity.reasm.next_needed()
        );
        changed = true;
    }
    let mut timed_out = continuity.timed_out_requests(now);
    // A worker can drain its queue between prediction and placement. Use one
    // snapshot for both, taken lazily so idle sweeps allocate nothing.
    let slots = std::cell::OnceCell::new();
    continuity.leave_arriving_pieces(&mut timed_out, now, |id| {
        slots
            .get_or_init(|| command_slots(peers))
            .get(&id)
            .copied()
            .unwrap_or(0)
    });
    if !timed_out.is_empty() {
        let request_timeout = continuity.live_recovery.request_timeout();
        crate::alog!(
            "[ace] re-requesting {} piece(s) outstanding > {:?} (from {})",
            timed_out.len(),
            request_timeout,
            continuity.reasm.next_needed()
        );
        continuity.note_request_timeout(&timed_out, now);
        for &piece in &timed_out {
            continuity
                .active_peers
                .reissue(&mut continuity.scheduler, piece);
            continuity.requested_at.remove(&piece);
        }
        changed = true;
    }
    if changed {
        let mut lost = advance_with_slots(peers, continuity, chunks_per_piece, slots.into_inner());
        let mut released = false;
        for piece in timed_out.into_iter().chain(silent) {
            if !continuity.requested_at.contains_key(&piece) {
                continuity.active_peers.release_everywhere(piece);
                released = true;
            }
        }
        if released {
            lost.extend(advance_pool_requests(peers, continuity, chunks_per_piece).await);
        }
        lost
    } else {
        Vec::new()
    }
}

/// Shared terminal path, after the generation's queued reliable events are handled.
#[cfg(test)]
#[allow(clippy::too_many_arguments)] // terminal pool path already threads the shared state
pub(super) async fn handle_pool_peer_loss(
    peer_id: u64,
    reason: PeerLossReason,
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
    chunks_per_piece: u16,
    candidates: &mut SessionCandidates,
    loss_count: &mut usize,
    peer_count: &AtomicU32,
) -> bool {
    handle_pool_peer_loss_with(
        peer_id,
        reason,
        peers,
        continuity,
        chunks_per_piece,
        candidates,
        loss_count,
        peer_count,
        |_| false,
    )
    .await
}

/// [`handle_pool_peer_loss`] for a pool that also holds endpoints refill will not dial yet:
/// `unavailable` names them (an activation's socket, admissions still deferred), so they do
/// not count as a ready alternative when deciding a choked peer's cooldown.
#[allow(clippy::too_many_arguments)] // terminal pool path already threads the shared state
pub(super) async fn handle_pool_peer_loss_with(
    peer_id: u64,
    reason: PeerLossReason,
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
    chunks_per_piece: u16,
    candidates: &mut SessionCandidates,
    loss_count: &mut usize,
    peer_count: &AtomicU32,
    unavailable: impl Fn(SocketAddrV4) -> bool,
) -> bool {
    let lost_producer = peers.get(&peer_id).is_some_and(|peer| peer.produced_output);
    let choked_zero_output = !lost_producer
        && peers.contains_key(&peer_id)
        && !continuity.active_peers.ever_unchoked(peer_id);
    if let Some(lost) = drop_peer_runtime(peer_id, peers, continuity) {
        crate::alog!(
            "[ace] {lost}: upstream peer lost ({reason})",
            lost = candidates.policy().log_endpoint(lost),
            reason = reason
        );
        if choked_zero_output {
            let now = Instant::now();
            let active = |addr| unavailable(addr) || peers.values().any(|peer| peer.addr == addr);
            if candidates.has_ready_alternative(lost, now, active) {
                candidates.cool_down_choked(lost, now + reconnect::CHOKED_DROP_COOLDOWN);
            }
        }
        record_pool_losses(candidates, loss_count, [lost]);
        let newly_lost = advance_pool_requests(peers, continuity, chunks_per_piece).await;
        record_pool_losses(candidates, loss_count, newly_lost);
        peer_count.store(peers.len() as u32, Ordering::Relaxed);
    }
    if lost_producer && !peers.values().any(|peer| peer.produced_output) {
        let cursor = continuity.reasm.next_needed();
        let stale_sources: Vec<_> = peers
            .iter()
            .filter_map(|(&id, peer)| {
                (peer.max_piece < cursor && candidates.kind(peer.addr) == CandidateKind::Source)
                    .then_some(id)
            })
            .collect();
        for id in stale_sources {
            if let Some(source) = drop_peer_runtime(id, peers, continuity) {
                // This transport still works but its old window cannot cover
                // the cursor. Refresh current source priority after the last
                // producer is lost; retain all usable fallback transports.
                candidates.refresh_stale_transport(source, Instant::now());
                crate::alog!("[ace] refreshing stale source window after producer loss");
            }
        }
        peer_count.store(peers.len() as u32, Ordering::Relaxed);
    }
    peers.is_empty()
}

pub(super) fn drop_peer_runtime(
    peer_id: u64,
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
) -> Option<SocketAddrV4> {
    let addr = retire_peer_runtime(peer_id, peers, continuity)?;
    continuity.admitted_upstreams = peers.len() as u32;
    continuity.publish_upstreams();
    Some(addr)
}

/// Remove an incumbent without publishing a transient vacancy during an in-turn swap.
pub(super) fn retire_peer_runtime(
    peer_id: u64,
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
) -> Option<SocketAddrV4> {
    let peer = peers.remove(&peer_id)?;
    for piece in continuity.active_peers.remove(peer_id) {
        // A former owner's held slot must not requeue a solo piece another peer now
        // owns (#561): reassignment would displace that owner and discard its bytes.
        if !continuity.solo.is_empty()
            && continuity.solo.owned(piece)
            && !continuity.solo.owned_by(piece, peer_id, peer.addr)
        {
            continue;
        }
        if continuity.hedged_cursor == Some(piece) {
            if continuity.active_peers.piece_in_flight(piece) {
                continue;
            }
            // The last holder left, so the replacement starts a fresh request timeout.
            // An unhedged piece keeps the deadline it already had.
            continuity.requested_at.remove(&piece);
        }
        continuity.scheduler.on_drop(piece);
    }
    if !continuity.solo.is_empty() {
        for piece in continuity.solo.release_peer(peer_id) {
            continuity.restart_solo_piece(piece);
        }
    }
    let addr = peer.addr;
    continuity.workers.retire(peer_id, peer);
    Some(addr)
}

pub(super) async fn shutdown_current_workers(
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
) {
    shutdown_peer_runtimes(peers).await;
    continuity.workers.release_joined_current();
}

pub(super) async fn shutdown_peer_pool(
    peers: &mut BTreeMap<u64, PeerRuntime>,
    continuity: &mut Continuity,
) {
    shutdown_current_workers(peers, continuity).await;
    continuity.workers.finish_retired().await;
}

pub(super) async fn shutdown_peer_runtimes(peers: &mut BTreeMap<u64, PeerRuntime>) {
    let mut stopped = std::mem::take(peers);
    // Cancel every worker before waiting for any one of them. Retain each handle
    // until Tokio has completed destruction of that worker's owned IO and state.
    for peer in stopped.values() {
        let _ = peer.commands.try_send(PeerCommand::Stop);
        peer.worker.abort();
    }
    for peer in stopped.values_mut() {
        let _ = (&mut peer.worker).await;
    }
}

/// Scalar continuation: no media ownership or packet event list.
pub(super) struct BufferScan {
    anchor: Option<u64>,
    index: u64,
    offset: usize,
    bytes: u64,
    pieces: u64,
    clock: ace_media::mpegts::SelectedPcrClock,
    complete: Option<(u64, u64)>,
}
impl BufferScan {
    pub(super) fn new() -> Self {
        Self {
            anchor: None,
            index: 0,
            offset: 0,
            bytes: 0,
            pieces: 0,
            clock: ace_media::mpegts::SelectedPcrClock::new(),
            complete: None,
        }
    }
    pub(super) fn result(&self, cursor: u64) -> Option<(u64, u64)> {
        (self.anchor == Some(cursor))
            .then_some(self.complete)
            .flatten()
    }
    pub(super) fn pending(&self) -> bool {
        self.complete.is_none()
    }
    /// Called exactly once per actor loop, never by publication/extraction callbacks.
    pub(super) fn advance(
        &mut self,
        reasm: &PieceReassembler,
        bitrate: Option<u64>,
    ) -> (usize, usize) {
        let cursor = reasm.next_needed();
        if self.anchor != Some(cursor) {
            *self = Self::new();
            self.anchor = Some(cursor);
            self.index = cursor;
        }
        let (mut packets, mut transitions) = (0, 0);
        while self.complete.is_none() && packets < 2048 && transitions < 64 {
            // Match ready_chunks: an unadvanceable endpoint is not ready.
            let Some(bytes) = self
                .index
                .checked_add(1)
                .and_then(|_| reasm.ready_piece(self.index))
            else {
                let duration = self
                    .clock
                    .elapsed()
                    .filter(|d| !d.is_zero())
                    .or_else(|| {
                        bitrate
                            .filter(|r| *r > 0)
                            .map(|r| Duration::from_secs_f64(self.bytes as f64 / r as f64))
                    })
                    .unwrap_or_default();
                self.complete = Some((
                    duration.as_millis().min(u64::MAX as u128) as u64,
                    self.pieces,
                ));
                break;
            };
            if self.offset == 0 {
                self.bytes = self.bytes.saturating_add(bytes.len() as u64);
                self.pieces += 1;
            }
            while self.offset + 188 <= bytes.len() && packets < 2048 {
                let packet = (&bytes[self.offset..self.offset + 188]).try_into().unwrap();
                self.clock.observe(ace_media::mpegts::ts_timing(packet));
                self.offset += 188;
                packets += 1;
            }
            if self.offset + 188 > bytes.len() {
                transitions += 1;
                self.offset = 0;
                self.index = self.index.checked_add(1).expect("checked before lookup");
            }
        }
        (packets, transitions)
    }
}

#[cfg(test)]
mod bounded_stats_tests {
    use super::*;
    #[test]
    fn bounded_stats_packets_resume_without_recount_and_cursor_reset() {
        let mut reasm = PieceReassembler::new(188 * 5000 + 7, 0);
        reasm.add_block(0, 0, &vec![0; 188 * 5000 + 7]).unwrap();
        let mut scan = BufferScan::new();
        assert_eq!(scan.advance(&reasm, Some(1000)), (2048, 0));
        assert_eq!(scan.advance(&reasm, Some(1000)), (2048, 0));
        assert_eq!(scan.advance(&reasm, Some(1000)), (904, 1));
        assert_eq!(scan.result(0), Some((940007, 1)));
        assert_eq!(scan.advance(&reasm, Some(1000)), (0, 0));
        reasm.skip_to(1);
        assert_eq!(scan.result(1), None);
        assert_eq!(scan.advance(&reasm, None), (0, 0));
        assert_eq!(scan.result(1), Some((0, 0)));
    }
    #[test]
    fn bounded_stats_empty_and_tiny_pieces_spend_transitions() {
        for trailer in [0, 1] {
            let mut reasm = PieceReassembler::new(1, 0).with_piece_trailer(trailer);
            for i in 0..130 {
                reasm.add_block(i, 0, &[0]).unwrap();
            }
            let mut scan = BufferScan::new();
            assert_eq!(scan.advance(&reasm, Some(1)), (0, 64));
            assert!(scan.pending());
            assert_eq!(scan.advance(&reasm, Some(1)), (0, 64));
            assert_eq!(scan.advance(&reasm, Some(1)), (0, 2));
            assert_eq!(scan.result(0), Some(((1 - trailer) * 130000, 130)));
        }
    }
}
