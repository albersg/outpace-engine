pub(super) mod activation;
pub(super) mod actor;
use super::*;
use crate::seed::protocol::{prepare_reply, ServeProfile};
use actor::PoolActor;

// Task-local scope keeps parallel actors and activation attempts isolated. These
// witnesses only observe polling; they never suspend or replace a transport.
#[cfg(test)]
pub(super) struct ActivationProbe {
    pub candidate: std::cell::RefCell<Option<ConnectedUpstream>>,
    pub addr: SocketAddrV4,
    pub pending: Arc<tokio::sync::Notify>,
}
#[cfg(test)]
tokio::task_local! {
    pub(super) static ACTIVATION_PROBE: ActivationProbe;
}

/// An inbound receipt also carries its way back to the listener (#589).
fn receive_pool_refill(
    refill: PoolRefill,
    learned_pending: &mut HashSet<SocketAddrV4>,
    _candidates: &mut SessionCandidates,
) -> Option<(ConnectedUpstream, Option<inbound::InboundReturn>)> {
    match refill {
        PoolRefill::Learned(upstream, _) | PoolRefill::ReservedDiscovered(upstream, _) => {
            learned_pending
                .remove(&upstream.addr)
                .then_some((upstream, None))
        }
        PoolRefill::Inbound(offer) => offer.claim().map(|(upstream, back)| (upstream, Some(back))),
    }
}

pub(super) struct ActivationInputs<'a> {
    pub(super) peer_id: u64,
    pub(super) upstream: ConnectedUpstream,
    pub(super) start: u64,
    pub(super) identity: &'a Identity,
    pub(super) continuity: &'a mut Continuity,
    pub(super) event_tx: &'a mpsc::Sender<PeerEvent>,
    pub(super) reachability: Option<&'a MonitorReceiver>,
    pub(super) replacing: Option<(&'a mut BTreeMap<u64, PeerRuntime>, u64)>,
}

#[cfg(test)]
pub(super) async fn activate_upstream_peer(
    inputs: ActivationInputs<'_>,
) -> Result<(PeerRuntime, Option<SocketAddrV4>), SocketAddrV4> {
    activate_upstream_peer_with_policy(inputs, &Default::default()).await
}
pub(super) async fn activate_upstream_peer_with_policy(
    inputs: ActivationInputs<'_>,
    policy: &crate::peer_policy::PeerPolicy,
) -> Result<(PeerRuntime, Option<SocketAddrV4>), SocketAddrV4> {
    let ActivationInputs {
        peer_id,
        upstream,
        start,
        identity,
        continuity,
        event_tx,
        reachability,
        replacing,
    } = inputs;
    let activation::Prepared {
        upstream, permit, ..
    } = activation::prepare_with_policy(
        activation::Start {
            cursor: start,
            head: continuity.trusted_head(),
        },
        upstream,
        identity,
        reachability,
        policy,
        continuity.workers.admission(),
    )
    .await?;
    Ok(commit_upstream_peer(
        ActivationInputs {
            peer_id,
            upstream,
            start,
            identity,
            continuity,
            event_tx,
            reachability,
            replacing,
        },
        permit,
        None,
    ))
}

fn commit_upstream_peer(
    inputs: ActivationInputs<'_>,
    permit: WorkerPermit,
    proven_head: Option<u64>,
) -> (PeerRuntime, Option<SocketAddrV4>) {
    let ActivationInputs {
        peer_id,
        upstream,
        continuity,
        event_tx,
        replacing,
        ..
    } = inputs;
    continuity.workers.register(peer_id, permit);
    let peer_min = upstream.window.min_piece.max(0) as u64;
    let peer_max = upstream.window.max_piece.max(0) as u64;
    // Only successful writes consume the old provisional transport. A failed candidate
    // leaves its runtime, gossip reader, and request slots intact.
    let replaced =
        replacing.and_then(|(peers, id)| pool_support::retire_peer_runtime(id, peers, continuity));
    continuity.register_active_peer(peer_id, upstream.addr, upstream.window);
    let prior_head = continuity.head;
    continuity.refresh_trusted_head();
    if let Some(proven_head) = proven_head {
        // Keep the advertised window for scheduling. Admission alone must not
        // advance playback past the piece that justified this replacement.
        continuity.head = continuity.head.min(prior_head.max(proven_head));
    }
    continuity.set_peer_unchoked(peer_id, upstream.unchoked);
    if continuity.reconnect_pool {
        continuity.recovery_event(RecoveryEvent::UpstreamReconnect);
    }
    continuity.has_admitted_pool = true;
    if replaced.is_none() {
        continuity.admitted_upstreams += 1;
    }
    continuity.publish_upstreams();
    let stats = match &continuity.peer_table {
        Some(table) => table.register(PeerFacts {
            addr: upstream.addr,
            client: upstream.client,
            distance_from_source: upstream.window.distance_from_source,
            min_piece: peer_min,
            max_piece: peer_max,
            peer_unchoked: upstream.unchoked,
        }),
        None => PeerStatsEntry::default(),
    };
    let (command_tx, command_rx) = mpsc::channel(64);
    #[cfg(test)]
    let lifetime = worker_ownership::lifetime_probe::capture();
    let worker_future = peer_worker_with_stats(
        peer_id,
        upstream.addr,
        upstream.session,
        command_rx,
        event_tx.clone(),
        continuity.request_floor.clone(),
        stats.stats().clone(),
    );
    #[cfg(test)]
    let worker = tokio::spawn(async move {
        let _lifetime = lifetime;
        worker_future.await;
    });
    #[cfg(not(test))]
    let worker = tokio::spawn(worker_future);
    (
        PeerRuntime {
            addr: upstream.addr,
            min_piece: peer_min,
            max_piece: peer_max,
            // Tracks our outgoing reciprocal Unchoke, independently of the peer's incoming state.
            unchoked_peer: false,
            produced_output: false,
            seen_ids: HashSet::new(),
            stats,
            commands: command_tx,
            worker,
        },
        replaced,
    )
}

pub(super) fn recovery_channel_capacities(
    live_recovery: LiveRecoveryConfig,
) -> Result<(usize, usize), String> {
    live_recovery.validate()?;
    let event_capacity = live_recovery
        .max_active_upstreams
        .checked_mul(32)
        .ok_or_else(|| {
            "OUTPACE_MAX_ACTIVE_UPSTREAMS event channel capacity overflowed".to_string()
        })?;
    Ok((event_capacity, live_recovery.max_active_upstreams))
}

/// Test fixture for driving [`follow_peer_pool_with_discovery`]: the stream
/// inputs every test supplies, plus defaults (fresh counters and identity, no
/// continuity, no refill peers, discovery that finds nothing, empty candidates,
/// no reachability monitor) that a test overrides explicitly when it observes
/// or seeds them.
#[cfg(test)]
pub(super) struct FollowPoolFixture<'a> {
    info: &'a StreamInfo,
    chunks_per_piece: u16,
    tx: &'a mpsc::Sender<LiveOutput>,
    seed: &'a SeedConfig,
    store: &'a Arc<tokio::sync::Mutex<PieceStore>>,
    identity: Option<&'a Identity>,
    downloaded: Option<&'a Arc<AtomicU64>>,
    uploaded: Option<&'a Arc<AtomicU64>>,
    peers_served: Option<&'a Arc<AtomicU32>>,
    continuity: Option<&'a mut Option<Continuity>>,
    refill_candidates: Vec<SocketAddrV4>,
    known_refill_peers: Vec<SocketAddrV4>,
    discovery: PeerDiscovery,
    candidates: Option<&'a mut SessionCandidates>,
    peer_count: Option<&'a Arc<AtomicU32>>,
    reachability: Option<&'a MonitorReceiver>,
    underfilled_discovery_output: Option<&'a mut Option<u64>>,
}

#[cfg(test)]
impl<'a> FollowPoolFixture<'a> {
    pub(super) fn new(
        info: &'a StreamInfo,
        chunks_per_piece: u16,
        tx: &'a mpsc::Sender<LiveOutput>,
        seed: &'a SeedConfig,
        store: &'a Arc<tokio::sync::Mutex<PieceStore>>,
    ) -> Self {
        Self {
            info,
            chunks_per_piece,
            tx,
            seed,
            store,
            identity: None,
            downloaded: None,
            uploaded: None,
            peers_served: None,
            continuity: None,
            refill_candidates: Vec::new(),
            known_refill_peers: Vec::new(),
            discovery: super::completed_discovery(|_| Box::pin(async { vec![] })),
            candidates: None,
            peer_count: None,
            reachability: None,
            underfilled_discovery_output: None,
        }
    }

    pub(super) fn identity(mut self, identity: &'a Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    pub(super) fn downloaded(mut self, downloaded: &'a Arc<AtomicU64>) -> Self {
        self.downloaded = Some(downloaded);
        self
    }

    pub(super) fn uploaded(mut self, uploaded: &'a Arc<AtomicU64>) -> Self {
        self.uploaded = Some(uploaded);
        self
    }

    pub(super) fn peers_served(mut self, peers_served: &'a Arc<AtomicU32>) -> Self {
        self.peers_served = Some(peers_served);
        self
    }

    pub(super) fn continuity(mut self, continuity: &'a mut Option<Continuity>) -> Self {
        self.continuity = Some(continuity);
        self
    }

    pub(super) fn refill_candidates(mut self, refill_candidates: Vec<SocketAddrV4>) -> Self {
        self.refill_candidates = refill_candidates;
        self
    }

    pub(super) fn known_refill_peers(mut self, known_refill_peers: Vec<SocketAddrV4>) -> Self {
        self.known_refill_peers = known_refill_peers;
        self
    }

    pub(super) fn discovery(mut self, discovery: PeerDiscovery) -> Self {
        self.discovery = discovery;
        self
    }

    pub(super) fn candidates(mut self, candidates: &'a mut SessionCandidates) -> Self {
        self.candidates = Some(candidates);
        self
    }

    pub(super) fn peer_count(mut self, peer_count: &'a Arc<AtomicU32>) -> Self {
        self.peer_count = Some(peer_count);
        self
    }

    pub(super) fn reachability(mut self, reachability: &'a MonitorReceiver) -> Self {
        self.reachability = Some(reachability);
        self
    }

    pub(super) fn underfilled_discovery_output(mut self, slot: &'a mut Option<u64>) -> Self {
        self.underfilled_discovery_output = Some(slot);
        self
    }

    /// Follows `upstreams` with this fixture's inputs and no discovery run.
    pub(super) async fn run(mut self, upstreams: Vec<ConnectedUpstream>) -> FollowEnd {
        let mut fallback_underfilled = None;
        let identity = Identity::generate();
        let downloaded = Arc::new(AtomicU64::new(0));
        let uploaded = Arc::new(AtomicU64::new(0));
        let peers_served = Arc::new(AtomicU32::new(0));
        let mut continuity = None;
        let mut candidates = SessionCandidates::default();
        let peer_count = Arc::new(AtomicU32::new(0));
        follow_peer_pool_with_discovery(
            upstreams,
            PoolContext {
                info: self.info,
                identity: self.identity.unwrap_or(&identity),
                chunks_per_piece: self.chunks_per_piece,
                tx: self.tx,
                downloaded: self.downloaded.unwrap_or(&downloaded),
                uploaded: self.uploaded.unwrap_or(&uploaded),
                peers_served: self.peers_served.unwrap_or(&peers_served),
                seed: self.seed,
                store: self.store,
                continuity: self.continuity.unwrap_or(&mut continuity),
                initial_connects: None,
                refill_candidates: self.refill_candidates,
                known_refill_peers: self.known_refill_peers,
                discovery: self.discovery,
                candidates: self.candidates.unwrap_or(&mut candidates),
                peer_count: self.peer_count.unwrap_or(&peer_count),
                reachability: self.reachability,
                discovery_run: &mut None,
                underfilled_discovery_output: self
                    .underfilled_discovery_output
                    .take()
                    .unwrap_or(&mut fallback_underfilled),
            },
        )
        .await
    }
}

pub(super) struct PoolContext<'a> {
    pub(super) info: &'a StreamInfo,
    pub(super) identity: &'a Identity,
    pub(super) chunks_per_piece: u16,
    pub(super) tx: &'a mpsc::Sender<LiveOutput>,
    pub(super) downloaded: &'a Arc<AtomicU64>,
    pub(super) uploaded: &'a Arc<AtomicU64>,
    pub(super) peers_served: &'a Arc<AtomicU32>,
    pub(super) seed: &'a SeedConfig,
    pub(super) store: &'a Arc<tokio::sync::Mutex<PieceStore>>,
    pub(super) continuity: &'a mut Option<Continuity>,
    pub(super) initial_connects: Option<InitialConnects>,
    pub(super) refill_candidates: Vec<SocketAddrV4>,
    pub(super) known_refill_peers: Vec<SocketAddrV4>,
    pub(super) discovery: PeerDiscovery,
    pub(super) candidates: &'a mut SessionCandidates,
    pub(super) peer_count: &'a Arc<AtomicU32>,
    pub(super) reachability: Option<&'a MonitorReceiver>,
    pub(super) discovery_run: &'a mut Option<DiscoveryRun>,
    /// Output already covered by an under-filled discovery pass. `None` means this
    /// session has not started one. Another pass waits for media past this value, so a
    /// rebuild that delivers nothing does not search again.
    pub(super) underfilled_discovery_output: &'a mut Option<u64>,
}

/// Whether an under-filled pool may start its one background discovery pass.
/// The first pass is allowed before any media. A later pass waits until output
/// has moved past the pass already started.
pub(super) fn underfilled_discovery_due(output: u64, last: Option<u64>) -> bool {
    last.is_none_or(|seen| output > seen)
}

fn has_untouched_candidate(
    candidates: &SessionCandidates,
    peers: &BTreeMap<u64, PeerRuntime>,
) -> bool {
    let now = Instant::now();
    candidates
        .eligible(now)
        .iter()
        .any(|addr| peers.values().all(|peer| peer.addr != *addr))
}

pub(super) async fn follow_peer_pool_with_discovery(
    upstreams: Vec<ConnectedUpstream>,
    context: PoolContext<'_>,
) -> FollowEnd {
    let PoolContext {
        info,
        identity,
        chunks_per_piece,
        tx,
        downloaded,
        uploaded,
        peers_served,
        seed,
        store,
        continuity,
        mut initial_connects,
        refill_candidates,
        known_refill_peers,
        discovery,
        candidates,
        peer_count,
        reachability,
        discovery_run,
        underfilled_discovery_output,
    } = context;
    let _stats_guard = LiveStatsGuard(seed.metrics.clone());
    // Custom/internal entries must obey the same existing live geometry limits.
    if info.piece_length == 0
        || info.piece_length > crate::resolve::MAX_PIECE_LENGTH
        || info.chunk_length == 0
        || !info.piece_length.is_multiple_of(info.chunk_length)
        || info.piece_length / info.chunk_length > u16::MAX as u64
        || usize::try_from(info.piece_length).is_err()
        || u32::try_from(info.chunk_length).is_err()
        || u64::from(chunks_per_piece) != info.piece_length / info.chunk_length
    {
        crate::alog!("[ace] invalid live pool piece geometry");
        if let Some(connects) = &mut initial_connects {
            connects.tasks.shutdown().await;
        }
        return FollowEnd::ConsumerGone;
    }
    debug_assert!(!upstreams.is_empty());
    let lone_fresh = continuity.is_none() && upstreams.len() == 1;
    let primary = upstreams[0].window;
    let primary_addr = upstreams[0].addr;
    let min_piece = primary.min_piece.max(0) as u64;
    let max_piece = primary.max_piece.max(0) as u64;
    let start = match continuity {
        None => {
            let (c, start) = Continuity::fresh(
                info,
                min_piece,
                max_piece,
                seed.prefetch_pieces,
                seed.live_recovery,
            );
            let mut c = c;
            if seed.skip_repeats {
                c.skip_repeats();
            }
            c.observer = seed.metrics.clone();
            c.peer_table = seed.metrics.as_ref().and_then(|m| m.peer_table());
            c.piece_window = seed.metrics.as_ref().and_then(|m| m.piece_window());
            if let Some(table) = &c.peer_table {
                table.set_redacted(seed.peer_policy.is_private());
            }
            *continuity = Some(c);
            crate::alog!(
                "[ace] {primary_addr}: window min={min_piece} max={max_piece} -> start={start} head={max_piece}", primary_addr = seed.peer_policy.log_endpoint(primary_addr));
            start
        }
        Some(c) => {
            c.observer = seed.metrics.clone();
            c.reconnect_pool = c.has_admitted_pool;
            c.admitted_upstreams = 0;
            let start = c.resume_with_policy(primary_addr, min_piece, max_piece, &seed.peer_policy);
            crate::alog!(
                "[ace] {primary_addr}: reconnected; window min={min_piece} max={max_piece} -> resuming from {start} head={}",
                c.head, primary_addr = seed.peer_policy.log_endpoint(primary_addr));
            start
        }
    };
    let continuity = continuity.as_mut().expect("initialized just above");
    let live_recovery = continuity.live_recovery;
    if lone_fresh {
        continuity.startup_deadline = Some(Instant::now() + LIVE_START_CORROBORATION);
        continuity.startup_prefetch = true;
        crate::alog!(
            "[ace] live start: prefetching but withholding output for independent window evidence (up to 1000 ms)"
        );
    }
    let (event_capacity, refill_capacity) = match recovery_channel_capacities(live_recovery) {
        Ok(capacities) => capacities,
        Err(err) => {
            crate::alog!("[ace] invalid live recovery configuration: {err}");
            if let Some(connects) = &mut initial_connects {
                connects.tasks.shutdown().await;
            }
            return FollowEnd::ConsumerGone;
        }
    };
    let (event_tx, event_rx) = mpsc::channel(event_capacity);
    let (refill_tx, refill_rx) = mpsc::channel(refill_capacity);
    // A live-held clone of the refill sender so peers learned from `id=12` peer-exchange
    // gossip can be connected and fed into the same pool-add path (keeps `refill_rx` open
    // even after the background refill task finishes).
    let pex_tx = refill_tx.clone();
    // Inbound adoption (#589) feeds the same refill path, so admission and slot limits apply.
    let inbound = if seed.peer_policy.is_private() {
        None
    } else {
        seed.registry.inbound_ports().register(
            info.infohash,
            refill_tx.clone(),
            continuity.resume_floor(),
        )
    };
    let inbound = inbound::PoolInbound::new(inbound);
    let learned_connects: tokio::task::JoinSet<(SocketAddrV4, Option<PeerConnectFailure>, bool)> =
        tokio::task::JoinSet::new();
    // The original dials reserve the same slots as pending and queued refills.
    let learned_pending = initial_connects
        .iter()
        .flat_map(|connects| connects.pending.values().map(|&(addr, _)| addr))
        .collect::<HashSet<_>>();
    if !seed.peer_policy.is_private() && discovery_run.is_none() && !refill_candidates.is_empty() {
        *discovery_run = Some(DiscoveryRun::start(
            &discovery,
            background_discovery_options(),
        ));
    }
    for addr in refill_candidates {
        candidates.learn(addr, CandidateKind::Discovered);
    }
    let _ = known_refill_peers; // Knowledge already lives in the session candidate store.
                                // No detached discovery/refill producer: the session owns its stream and this pool owns
                                // one capped transport set, including queued reservations of every provenance.
    drop(refill_tx);
    let mut peers: BTreeMap<u64, PeerRuntime> = BTreeMap::new();
    let mut loss_count = 0usize;
    let mut next_peer_id = 1u64;

    for upstream in upstreams {
        let peer_id = next_peer_id;
        next_peer_id += 1;
        let activated = tokio::select! {
            biased;
            _ = tx.closed() => {
                if let Some(connects) = &mut initial_connects {
                    connects.tasks.shutdown().await;
                }
                pool_support::shutdown_peer_pool(&mut peers, continuity).await;
                return FollowEnd::ConsumerGone;
            }
            result = activate_upstream_peer_with_policy(
            ActivationInputs {
                peer_id,
                upstream,
                start,
                identity,
                continuity,
                event_tx: &event_tx,
                reachability,
                replacing: None,
            },
            &seed.peer_policy,
            ) => result,
        };
        match activated {
            Ok((runtime, _)) => {
                runtime.stats.stats().set_origin(
                    PeerDirection::Outbound,
                    candidates.peer_source(runtime.addr),
                );
                candidates.admitted(runtime.addr);
                peers.insert(peer_id, runtime);
            }
            Err(addr) => {
                candidates.explored(addr);
                record_pool_losses(candidates, &mut loss_count, [addr]);
            }
        }
    }
    if !peers.is_empty() {
        // Retained early Unchokes need the same scheduling trigger as active peer events.
        let newly_lost = advance_pool_requests(&mut peers, continuity, chunks_per_piece).await;
        record_pool_losses(candidates, &mut loss_count, newly_lost);
    }
    if peers.is_empty() && initial_connects.is_none() && !continuity.has_delivery_work() {
        return FollowEnd::PeerLost(loss_count);
    }
    // One background pass when this pool is below its cap and every known candidate
    // is active or cooling. The first pass may start before any media. A rebuild
    // starts another only after output moves past the pass already recorded, so a
    // pool that keeps dropping without delivering does not search on every rebuild.
    // The run keeps the short background budget.
    let output = continuity.emitted;
    if !peers.is_empty()
        && !seed.peer_policy.is_private()
        && discovery_run.is_none()
        && peers.len() < seed.live_recovery.max_active_upstreams
        && !has_untouched_candidate(candidates, &peers)
        && underfilled_discovery_due(output, *underfilled_discovery_output)
    {
        *underfilled_discovery_output = Some(output);
        let options = background_discovery_options();
        crate::alog!(
            "[ace] underfilled-pool discovery: active={} cap={} target={} dht_budget={:?}",
            peers.len(),
            seed.live_recovery.max_active_upstreams,
            options.peer_target,
            options.dht_budget
        );
        *discovery_run = Some(DiscoveryRun::start(&discovery, options));
    }
    peer_count.store(peers.len() as u32, Ordering::Relaxed);

    // One opportunity per pool after activation/scheduling and corroboration release.
    let refill_closed = false;
    let observed_capacity = (peers.len(), learned_pending.len());
    let observed_retry = Instant::now();
    let closed_peer_events = BTreeMap::new();
    PoolActor {
        output_reservation: None,
        activation: None,
        reciprocal: Default::default(),
        refresh: actor::refresh::UpstreamRefresh::resuming(
            Instant::now(),
            continuity.refresh_backoff,
        ),
        publication: None,
        gossip: None,
        closed_peer_events,
        observed_retry,
        observed_capacity,
        refill_closed,
        next_peer_id,
        loss_count,
        peers,
        initial_connects,
        deferred_initial: Vec::new(),
        learned_pending,
        learned_connects,
        inbound,
        pex_tx,
        refill_rx,
        event_rx,
        event_tx,
        _stats_guard,
        live_recovery,
        info,
        identity,
        chunks_per_piece,
        tx,
        downloaded,
        uploaded,
        peers_served,
        seed,
        store,
        candidates,
        peer_count,
        reachability,
        discovery_run,
        continuity,
    }
    .run()
    .await
}

#[cfg(test)]
mod underfilled_discovery_tests {
    use super::underfilled_discovery_due;

    #[test]
    fn another_pass_waits_for_new_output() {
        assert!(underfilled_discovery_due(0, None));
        assert!(!underfilled_discovery_due(0, Some(0)));
        assert!(!underfilled_discovery_due(3, Some(3)));
        assert!(underfilled_discovery_due(4, Some(3)));
    }
}
