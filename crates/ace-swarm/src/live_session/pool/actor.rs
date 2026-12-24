use super::*;
use crate::live_session::support::read_trailing_edge;
#[cfg(test)]
mod activation_tests;
#[cfg(test)]
mod choke_tests;
#[cfg(test)]
mod delivery_tests;
#[cfg(test)]
mod drain_tests;
#[cfg(test)]
mod inbound_tests;
#[cfg(test)]
mod ineligible_tests;
#[cfg(test)]
mod live_have_tests;
#[cfg(test)]
mod live_head_tests;
#[cfg(test)]
mod output_bench;
#[cfg(test)]
mod output_schedules;
mod probe;
#[cfg(test)]
mod progress_tests;
mod publication;
mod reciprocal;
#[cfg(test)]
mod referral_tests;
pub(in crate::live_session) mod refresh;
#[cfg(test)]
mod refresh_tests;
#[cfg(test)]
mod repeat_tests;
#[cfg(all(test, target_os = "linux"))]
mod scheduling_bench;
#[cfg(test)]
mod test_harness;
use publication::PublicationOperation;

type OutputReservation = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>,
            > + Send,
    >,
>;

type ConnectCompletion =
    Option<Result<(SocketAddrV4, Option<PeerConnectFailure>, bool), tokio::task::JoinError>>;

enum PieceOutcome {
    Skip,
    Progress { activity: bool, output: bool },
}

enum WakeOutcome {
    Peer(PeerEvent),
    Continue,
    End(FollowEnd),
}

/// Drop a refill the pool does not take. A declined inbound peer goes back to the listener
/// task, which serves it with the seeder (#589); any other transport just closes.
fn decline(inbound: Option<inbound::InboundReturn>, upstream: ConnectedUpstream) -> WakeOutcome {
    if let Some(back) = inbound {
        back.decline(upstream);
    }
    WakeOutcome::Continue
}

async fn next_refill(
    rx: &mut mpsc::Receiver<PoolRefill>,
    initial_connects: Option<&mut InitialConnects>,
    admit_refill: bool,
) -> PoolWake {
    if let Some(connects) = initial_connects.filter(|connects| !connects.tasks.is_empty()) {
        if admit_refill {
            tokio::select! {
                biased;
                Some(joined) = connects.tasks.join_next_with_id() => PoolWake::InitialConnect(joined),
                refill = rx.recv() => PoolWake::Refill(refill),
            }
        } else {
            match connects.tasks.join_next_with_id().await {
                Some(joined) => PoolWake::InitialConnect(joined),
                None => std::future::pending().await,
            }
        }
    } else {
        PoolWake::Refill(rx.recv().await)
    }
}

// Fields owning resources follow the original locals' reverse declaration order.
// In particular peers retire before connect tasks, channel endpoints, then stats.
pub(super) struct PoolActor<'a> {
    pub(super) output_reservation: Option<OutputReservation>,
    pub(super) activation: Option<activation::Activation>,
    pub(super) reciprocal: reciprocal::Reciprocal,
    /// Lagging-upstream replacement state (#601).
    pub(super) refresh: refresh::UpstreamRefresh,
    pub(super) publication: Option<PublicationOperation>,
    pub(super) closed_peer_events: BTreeMap<u64, (SocketAddrV4, usize)>,
    pub(super) observed_retry: Instant,
    pub(super) observed_capacity: (usize, usize),
    pub(super) refill_closed: bool,
    pub(super) next_peer_id: u64,
    pub(super) loss_count: usize,
    pub(super) peers: BTreeMap<u64, PeerRuntime>,
    // Drops after peer workers and before connection tasks and channel endpoints.
    pub(super) gossip: Option<pool_support::GossipJob>,
    pub(super) initial_connects: Option<InitialConnects>,
    /// Initial dials that finished while gossip or activation held the refill gate.
    pub(super) deferred_initial: Vec<PoolRefill>,
    pub(super) learned_pending: HashSet<SocketAddrV4>,
    pub(super) learned_connects:
        tokio::task::JoinSet<(SocketAddrV4, Option<PeerConnectFailure>, bool)>,
    /// Inbound adoption (#589): registration and the adopted peer, if any.
    pub(super) inbound: inbound::PoolInbound,
    pub(super) pex_tx: mpsc::Sender<PoolRefill>,
    pub(super) refill_rx: mpsc::Receiver<PoolRefill>,
    pub(super) event_rx: mpsc::Receiver<PeerEvent>,
    pub(super) event_tx: mpsc::Sender<PeerEvent>,
    pub(super) _stats_guard: LiveStatsGuard,
    pub(super) live_recovery: LiveRecoveryConfig,
    pub(super) info: &'a StreamInfo,
    pub(super) identity: &'a Identity,
    pub(super) chunks_per_piece: u16,
    pub(super) tx: &'a mpsc::Sender<LiveOutput>,
    pub(super) downloaded: &'a Arc<AtomicU64>,
    pub(super) uploaded: &'a Arc<AtomicU64>,
    pub(super) peers_served: &'a Arc<AtomicU32>,
    pub(super) seed: &'a SeedConfig,
    pub(super) store: &'a Arc<tokio::sync::Mutex<PieceStore>>,
    pub(super) candidates: &'a mut SessionCandidates,
    pub(super) peer_count: &'a Arc<AtomicU32>,
    pub(super) reachability: Option<&'a MonitorReceiver>,
    pub(super) discovery_run: &'a mut Option<DiscoveryRun>,
    pub(super) continuity: &'a mut Continuity,
}

impl PoolActor<'_> {
    pub(super) async fn run(mut self) -> FollowEnd {
        let result = catch_owned_panic(self.run_inner()).await;
        // Keep the probe's pacing through a rebuild; its socket and permit belong here.
        self.end_probe(Instant::now(), refresh::ProbeOutcome::Abandoned);
        self.continuity.refresh_backoff = self.refresh.backoff();
        self.activation.take();
        self.gossip.take();
        self.learned_connects.abort_all();
        self.stop_initial_connects().await;
        pool_support::shutdown_peer_pool(&mut self.peers, self.continuity).await;
        while self.learned_connects.join_next().await.is_some() {}
        match result {
            Ok(end) => end,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    async fn run_inner(&mut self) -> FollowEnd {
        #[cfg(test)]
        if worker_ownership::lifetime_probe::PANIC_POOL
            .try_with(|_| ())
            .is_ok()
        {
            panic!("synthetic admitted pool failure");
        }
        #[cfg(test)]
        let _ = ACTIVATION_PROBE.try_with(|probe| {
            if let Some(candidate) = probe.candidate.borrow_mut().take() {
                self.learned_pending.insert(candidate.addr);
                self.pex_tx
                    .try_send(PoolRefill::ReservedDiscovered(candidate, Instant::now()))
                    .unwrap();
            }
        });
        self.maybe_refill(false);
        // Start progress/retry clocks after initial refill, as in the adapter before extraction.
        if !self.continuity.has_delivery_work() {
            self.continuity.last_progress = self.continuity.output_clock.now(Instant::now());
            self.continuity.first_output = if self.continuity.emitted > 0 {
                FirstOutput::Done
            } else {
                FirstOutput::AwaitCorroboration
            };
        }
        self.continuity.output_budget(Instant::now());
        self.observed_capacity = (self.peers.len(), self.learned_pending.len());
        self.observed_retry = Instant::now();
        loop {
            #[cfg(test)]
            output_schedules::turn();
            let worker_cleanup_completed = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(self.continuity.workers.poll_retired(cx).is_ready())
            })
            .await;
            if self.tx.is_closed() {
                return FollowEnd::ConsumerGone;
            }
            #[cfg(test)]
            {
                self.reciprocal.turn += 1;
            }
            self.cancel_probe_for_vacancy();
            let completed =
                std::future::poll_fn(|cx| std::task::Poll::Ready(self.poll_activation(cx))).await;
            if let Some(result) = completed {
                self.finish_activation(result).await;
            }
            self.start_reciprocal();
            let reciprocal_ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(match reciprocal::poll_job(&mut self.reciprocal, cx) {
                    std::task::Poll::Ready(result) => Some(result),
                    std::task::Poll::Pending => None,
                })
            })
            .await;
            let reciprocal_completed = reciprocal_ready.is_some();
            if let Some((id, reply)) = reciprocal_ready {
                #[cfg(test)]
                self.reciprocal.observe(1);
                self.finish_reciprocal(id, reply).await;
            }
            self.start_publication();
            let ready =
                std::future::poll_fn(|cx| std::task::Poll::Ready(self.poll_publication(cx))).await;
            if ready {
                self.start_publication();
            }
            self.start_output();
            let output_ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(poll_output(&mut self.output_reservation, cx))
            })
            .await;
            let output_completed = output_ready.is_some();
            if let Some(result) = output_ready {
                if let Some(end) = self.finish_output(result) {
                    return end;
                }
                tokio::task::yield_now().await;
            }
            let mut released_failed_slot = false;
            while let Some(Ok(result)) = self.learned_connects.try_join_next() {
                released_failed_slot |=
                    finish_candidate_connect(result, &mut self.learned_pending, self.candidates);
            }
            let capacity_released = self.peers.len() < self.observed_capacity.0
                || self.learned_pending.len() < self.observed_capacity.1;
            if released_failed_slot || capacity_released {
                self.maybe_refill(false);
            }
            self.observed_capacity = (self.peers.len(), self.learned_pending.len());
            self.collect_finished_initial_dials().await;
            self.admit_deferred_initial().await;
            let now = Instant::now();
            let _stats_work = self
                .continuity
                .advance_stats(self.seed.metrics.is_some(), self.info.metadata.bitrate);
            #[cfg(test)]
            output_schedules::stats(_stats_work);
            publish_live_stats(self.continuity, self.seed.metrics.as_ref(), self.info);
            if self
                .continuity
                .startup_deadline
                .is_some_and(|deadline| now >= deadline)
            {
                self.continuity.startup_deadline = None;
                self.continuity.output_budget(Instant::now());
                self.continuity.last_progress = self.continuity.output_clock.now(now);
                crate::alog!(
                    "[ace] live start: corroboration deadline reached; using best known window without freshness proof"
                );
                let lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, lost);
                // Pieces prefetched during the decision are ready now; start output
                // here rather than waiting a request-check interval for a peer event.
                self.start_output();
            }
            // Re-evaluate the budget after startup scheduling.
            let now = Instant::now();
            let budget = self.continuity.output_budget(now);
            if budget == OutputBudget::Expired {
                let stalled = self.peers.values().map(|p| p.addr).collect::<Vec<_>>();
                crate::alog!(
                    "[ace] upstream pool stale — no live progress for {:?}; reconnecting {} peer(s)",
                    self.live_recovery.stale_upstream_timeout(),
                    stalled.len()
                );
                pool_support::shutdown_current_workers(&mut self.peers, self.continuity).await;
                self.continuity.recovery_event(RecoveryEvent::StaleTeardown);
                return FollowEnd::PoolStale {
                    stalled,
                    lost: self.loss_count,
                };
            }
            // Begin or advance a bounded probe while retaining the lagging upstream.
            self.replace_lagging_upstream(now);
            // Self-heal a single stuck piece well before the whole-pool stale timeout: re-request
            // pieces outstanding past the request timeout (to a faster peer where possible) and
            // skip a piece evicted from every upstream window.
            let newly_lost = retransmit_stalled_requests(
                &mut self.peers,
                self.continuity,
                self.chunks_per_piece,
                now,
            )
            .await;
            record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            // Workers can drain command slots without an incoming event or a
            // retransmit change. Reconsider deferred requests on every timed turn.
            let newly_lost =
                advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                    .await;
            record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            self.release_departed_inbound();
            self.retire_lone_inbound();
            if self.initial_connects.is_some() && self.continuity.startup_deadline.is_none() {
                self.stop_initial_connects().await;
                self.maybe_refill(false);
            }
            if self.peers.is_empty() && !self.has_work_without_peers() {
                return FollowEnd::PeerLost(self.loss_count);
            }
            self.peer_count
                .store(self.peers.len() as u32, Ordering::Relaxed);
            if let Some(registration) = &self.inbound.registration {
                registration.publish(self.continuity.resume_floor(), self.inbound_room());
            }

            // Wake at least every configured request-check interval for credit
            // admission and retransmit checks, even while no peer sends anything.
            let mut wait = self.live_recovery.request_check_interval();
            if self.peers.len() > 1 {
                wait = wait.min(self.continuity.cursor_hedge_wait(now).unwrap_or(wait));
            }
            if let OutputBudget::Remaining(remaining) = budget {
                wait = wait.min(remaining);
            }
            if let Some(deadline) = self.continuity.startup_deadline {
                wait = wait.min(deadline.saturating_duration_since(now));
            }
            if let Some(probe) = &self.refresh.probe {
                wait = wait.min(probe.deadline.saturating_duration_since(now));
            }
            let retry_deadline = if (self.peers.len() < self.live_recovery.max_active_upstreams
                || self.continuity.startup_deadline.is_some())
                && self.learned_pending.len()
                    + usize::from(self.gossip.is_some())
                    + usize::from(self.activation.is_some())
                    < self.live_recovery.max_parallel_connect
                && self.learned_connects.len() < self.live_recovery.max_parallel_connect
            {
                let active = self
                    .peers
                    .values()
                    .map(|peer| peer.addr)
                    .chain(self.activation.as_ref().map(|job| job.addr))
                    .collect();
                self.candidates.retry_deadline_after(
                    self.observed_retry,
                    &active,
                    &self.learned_pending,
                )
            } else {
                None
            };
            if self.tx.is_closed() {
                return FollowEnd::ConsumerGone;
            }
            let probing_dial = self
                .refresh
                .probe
                .as_ref()
                .is_some_and(|probe| probe.dial.is_some());
            let pending_event = poll_closed_peer_event(
                &self.peers,
                &mut self.event_rx,
                &mut self.closed_peer_events,
            );
            let event_was_polled = pending_event.is_some();
            let admit_refill = self.can_receive_refill();
            let poll_held_initial = !admit_refill
                && (self.gossip.is_some() || self.activation.is_some())
                && self
                    .initial_connects
                    .as_ref()
                    .is_some_and(|connects| !connects.tasks.is_empty());
            let event = match pending_event {
            Some(event) => PoolWake::Peer(Some(event)),
            None if reciprocal_completed => PoolWake::Reciprocal(None),
            None if ready => PoolWake::Publication(None),
            None if output_completed => PoolWake::Stats,
            None => match tokio::time::timeout(wait, async {
                tokio::select! {
                    result = std::future::poll_fn(|cx| poll_output(&mut self.output_reservation, cx).map_or(std::task::Poll::Pending, std::task::Poll::Ready)), if !output_completed && self.output_reservation.is_some() => PoolWake::Output(result),
                    _ = tokio::task::yield_now(), if self.continuity.stats_pending(self.seed.metrics.is_some()) => PoolWake::Stats,
                    result = std::future::poll_fn(|cx| {
                        let result = reciprocal::poll_job(&mut self.reciprocal, cx);
                        #[cfg(test)]
                        if result.is_pending() && self.reciprocal.job.is_some() { self.reciprocal.observe(3); }
                        result
                    }), if !reciprocal_completed => PoolWake::Reciprocal(Some(result)),
                    result = std::future::poll_fn(|cx| self.activation.as_mut().expect("enabled activation").write.as_mut().poll(cx)), if self.activation.is_some() => PoolWake::Activation(result),
                    _ = self.tx.closed() => PoolWake::ConsumerGone,
                    event = std::future::poll_fn(|cx| {
                        if !worker_cleanup_completed && self.continuity.workers.poll_retired(cx).is_ready() {
                            return std::task::Poll::Ready(PoolWake::WorkerCleanup);
                        }
                        let before = self.publication.as_ref().map(publication::PublicationOperation::piece);
                        if publication::poll_operation(&mut self.publication, self.continuity, self.store, cx) {
                            return std::task::Poll::Ready(PoolWake::Publication(publication::stored_piece(before, &self.publication, self.continuity)));
                        }
                        std::task::Poll::Pending
                    }), if self.publication.is_some() || (!worker_cleanup_completed && self.continuity.workers.has_retired()) => event,
                    learned = async { self.gossip.as_mut().expect("enabled gossip").await }, if self.gossip.is_some() => PoolWake::Gossip(learned),
                    event = self.event_rx.recv(), if !self.peers.is_empty() => PoolWake::Peer(event),
                    result = async {
                        self.refresh.probe.as_mut().and_then(|probe| probe.dial.as_mut())
                            .expect("enabled probe dial").future.as_mut().await
                    }, if probing_dial => PoolWake::ProbeCompletion(result),
                    result=self.learned_connects.join_next(), if !self.learned_connects.is_empty()=>PoolWake::ConnectCompletion(result),
                    _ = async {
                        tokio::time::sleep_until(retry_deadline.expect("enabled retry deadline").into()).await;
                    }, if retry_deadline.is_some() => PoolWake::CandidateRetry,
                    peer=next_discovery_peer(self.discovery_run), if self.discovery_run.is_some()=>PoolWake::Discovery(peer),
                    refill = next_refill(&mut self.refill_rx, self.initial_connects.as_mut(), admit_refill), if admit_refill || poll_held_initial => refill,
                }
            })
            .await
            {
                Ok(event) => event,
                Err(_) => continue, // sweep tick: re-check stale budget and retransmit
            },
        };
            if !event_was_polled && matches!(&event, PoolWake::Peer(Some(_))) {
                for (_, remaining) in self.closed_peer_events.values_mut() {
                    *remaining = remaining.saturating_sub(1);
                }
            }

            let event = match self.on_wake(event).await {
                WakeOutcome::Peer(event) => event,
                WakeOutcome::Continue => continue,
                WakeOutcome::End(end) => return end,
            };

            if let Some(end) = self.on_peer_event(event).await {
                return end;
            }
        }
    }

    fn has_work_without_peers(&self) -> bool {
        self.continuity.has_delivery_work()
            || self.activation.is_some()
            || !self.deferred_initial.is_empty()
            || self
                .initial_connects
                .as_ref()
                .is_some_and(|connects| !connects.tasks.is_empty())
    }

    /// Take initial dials that have already finished. Callers observe them before the
    /// startup deadline is cleared, so a dial that connected during the window is not
    /// dropped when the set is shut down.
    async fn collect_finished_initial_dials(&mut self) {
        loop {
            let joined = self
                .initial_connects
                .as_mut()
                .and_then(|connects| connects.tasks.try_join_next_with_id());
            let Some(joined) = joined else {
                break;
            };
            self.on_initial_connect(joined).await;
        }
    }

    async fn admit_deferred_initial(&mut self) {
        let pending = std::mem::take(&mut self.deferred_initial);
        let mut waiting = Vec::new();
        for refill in pending {
            if self.activation.is_some() || self.gossip.is_some() {
                waiting.push(refill);
                continue;
            }
            self.on_refill(refill).await;
        }
        if !waiting.is_empty() {
            waiting.append(&mut self.deferred_initial);
            self.deferred_initial = waiting;
        }
    }

    async fn stop_initial_connects(&mut self) {
        if let Some(mut connects) = self.initial_connects.take() {
            connects.tasks.shutdown().await;
            for (addr, _) in connects.pending.into_values() {
                self.learned_pending.remove(&addr);
            }
        }
    }

    /// The adopted inbound peer's id, while it is still an active upstream.
    fn adopted_inbound(&self) -> Option<u64> {
        self.inbound
            .adopted
            .map(|(id, _)| id)
            .filter(|id| self.peers.contains_key(id))
    }

    /// Whether this pool takes an inbound peer now (#589). Only after output exists: before
    /// the first byte a fresher window moves the head and counts as start corroboration
    /// (#170, #521), which an unsolicited peer must never do. Then only while no inbound peer
    /// is adopted, nothing is being activated, and a slot is free, so an inbound peer never
    /// displaces an upstream we dialled.
    fn inbound_room(&self) -> bool {
        self.continuity.emitted > 0
            && self.continuity.startup_deadline.is_none()
            && self.activation.is_none()
            && self.adopted_inbound().is_none()
            && self.peers.len() < self.live_recovery.max_active_upstreams
    }

    /// Start the cooldown of an adopted inbound peer the pool dropped (stale, lost or
    /// replaced) since the last turn.
    fn release_departed_inbound(&mut self) {
        if self.inbound.adopted.is_some() && self.adopted_inbound().is_none() {
            self.inbound.release();
        }
    }

    /// An adopted inbound peer never keeps a pool going on its own: alone it is the only
    /// evidence of the live edge, which a peer that chose to dial us must not be. Close it,
    /// so the pool reconnects through discovery as it would with no peers.
    fn retire_lone_inbound(&mut self) {
        let Some(id) = self.adopted_inbound() else {
            return;
        };
        if self.peers.len() > 1 {
            return;
        }
        if let Some(addr) = drop_peer_runtime(id, &mut self.peers, self.continuity) {
            crate::alog!(
                "[ace] {}: adopted inbound peer is the last upstream; closing it",
                self.seed.peer_policy.log_endpoint(addr)
            );
        }
        self.inbound.release();
    }

    // Retry wakes and rejected/stale refill receipts deliberately bypass active capacity.
    fn maybe_refill(&mut self, exceptional: bool) {
        if self.peers.len() < self.live_recovery.max_active_upstreams
            || self.continuity.startup_deadline.is_some()
            || (exceptional && self.refresh.probe.is_none())
        {
            spawn_candidate_connects(self.connect_inputs());
        }
    }

    fn connect_inputs(&mut self) -> CandidateConnectInputs<'_> {
        CandidateConnectInputs {
            held: self.activation.as_ref().map(|job| job.addr),
            candidates: self.candidates,
            peers: &self.peers,
            infohash: self.info.infohash,
            // A held gossip or activation socket still consumes a transport slot.
            max_parallel: self.live_recovery.max_parallel_connect.saturating_sub(
                usize::from(self.gossip.is_some()) + usize::from(self.activation.is_some()),
            ),
            tx: &self.pex_tx,
            tasks: &mut self.learned_connects,
            pending: &mut self.learned_pending,
            include_discovered: true,
        }
    }

    async fn on_wake(&mut self, event: PoolWake) -> WakeOutcome {
        match event {
            PoolWake::Output(result) => {
                if let Some(end) = self.finish_output(result) {
                    return WakeOutcome::End(end);
                }
                tokio::task::yield_now().await;
                WakeOutcome::Continue
            }
            PoolWake::Activation(result) => {
                self.finish_activation(result).await;
                WakeOutcome::Continue
            }
            PoolWake::Reciprocal(result) => {
                if let Some((id, reply)) = result {
                    #[cfg(test)]
                    self.reciprocal.observe(2);
                    self.finish_reciprocal(id, reply).await;
                }
                WakeOutcome::Continue
            }
            PoolWake::Gossip(learned) => {
                self.gossip = None;
                for (addr, kind) in learned.into_learned() {
                    self.candidates.learn(addr, kind);
                }
                self.admit_deferred_initial().await;
                self.maybe_refill(true);
                WakeOutcome::Continue
            }
            PoolWake::Stats | PoolWake::WorkerCleanup => WakeOutcome::Continue,
            PoolWake::Publication(stored) => {
                if let Some(piece) = stored {
                    #[cfg(test)]
                    self.reciprocal
                        .record_announce(reciprocal::AnnouncePath::Select);
                    self.announce_live_have(piece);
                }
                self.start_publication();
                WakeOutcome::Continue
            }
            PoolWake::ConsumerGone => WakeOutcome::End(FollowEnd::ConsumerGone),
            PoolWake::CandidateRetry => self.on_candidate_retry(),
            PoolWake::ConnectCompletion(result) => self.on_connect_completion(result),
            PoolWake::InitialConnect(result) => self.on_initial_connect(result).await,
            PoolWake::ProbeCompletion(result) => {
                self.finish_probe_dial(result);
                WakeOutcome::Continue
            }
            PoolWake::Discovery(peer) => self.on_discovery(peer),
            PoolWake::Peer(Some(event)) if event.is_current(&self.peers) => {
                WakeOutcome::Peer(event)
            }
            PoolWake::Peer(Some(_)) => WakeOutcome::Continue,
            PoolWake::Peer(None) => {
                pool_support::shutdown_current_workers(&mut self.peers, self.continuity).await;
                if self.has_work_without_peers() {
                    WakeOutcome::Continue
                } else {
                    WakeOutcome::End(FollowEnd::PeerLost(self.loss_count))
                }
            }
            PoolWake::Refill(Some(upstream)) => self.on_refill(upstream).await,
            PoolWake::Refill(None) => {
                self.refill_closed = true;
                WakeOutcome::Continue
            }
        }
    }

    fn on_candidate_retry(&mut self) -> WakeOutcome {
        self.observed_retry = Instant::now();
        self.maybe_refill(true);
        WakeOutcome::Continue
    }

    fn on_connect_completion(&mut self, result: ConnectCompletion) -> WakeOutcome {
        if let Some(Ok(result)) = result {
            if finish_candidate_connect(result, &mut self.learned_pending, self.candidates) {
                self.maybe_refill(false);
            }
        }
        WakeOutcome::Continue
    }

    async fn on_initial_connect(&mut self, result: InitialConnectCompletion) -> WakeOutcome {
        let id = match &result {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let (addr, retry_at) = self
            .initial_connects
            .as_mut()
            .and_then(|connects| connects.pending.remove(&id))
            .expect("each initial dial owns a reserved refill slot");
        let failure = match result {
            Ok((_, PeerConnectAttempt::Connected(upstream, _))) => {
                let now = Instant::now();
                // The deadline is cleared only after finished dials have been collected.
                // A dial that connected during the window stays eligible on that turn.
                if self.continuity.startup_deadline.is_none() {
                    self.learned_pending.remove(&addr);
                    return WakeOutcome::Continue;
                }
                self.candidates.attempting(addr, retry_at);
                let refill = if self.candidates.kind(addr) == CandidateKind::Discovered {
                    PoolRefill::ReservedDiscovered(upstream, now)
                } else {
                    PoolRefill::Learned(upstream, now)
                };
                if self.activation.is_some() || self.gossip.is_some() {
                    self.deferred_initial.push(refill);
                    return WakeOutcome::Continue;
                }
                return self.on_refill(refill).await;
            }
            Ok((_, PeerConnectAttempt::Failed(failure))) => Some(failure),
            Err(_) => None,
        };
        finish_candidate_connect(
            (addr, failure, false),
            &mut self.learned_pending,
            self.candidates,
        );
        self.maybe_refill(false);
        WakeOutcome::Continue
    }

    fn on_discovery(&mut self, peer: Option<SocketAddrV4>) -> WakeOutcome {
        if let Some(peer) = peer {
            self.candidates.learn(peer, CandidateKind::Discovered);
        }
        self.maybe_refill(false);
        WakeOutcome::Continue
    }

    async fn on_refill(&mut self, upstream: PoolRefill) -> WakeOutcome {
        let received_at = match &upstream {
            PoolRefill::ReservedDiscovered(_, at) | PoolRefill::Learned(_, at) => Some(*at),
            PoolRefill::Inbound(_) => None,
        };
        let Some((upstream, inbound)) =
            receive_pool_refill(upstream, &mut self.learned_pending, self.candidates)
        else {
            // An offer the listener already took back used no refill opportunity of ours.
            if received_at.is_some() {
                self.maybe_refill(true);
            }
            return WakeOutcome::Continue;
        };
        if self.refresh.probe.is_some()
            && self.peers.len() >= self.live_recovery.max_active_upstreams
        {
            if let Some(received_at) = received_at {
                self.on_probe_receipt(upstream, received_at, false);
                return WakeOutcome::Continue;
            }
            return decline(inbound, upstream);
        }
        // An inbound peer's source port is ephemeral: never learn it as a dial candidate.
        if inbound.is_none() {
            self.candidates
                .learn(upstream.addr, CandidateKind::Discovered);
        } else if !self.candidates.policy().permits(upstream.addr)
            || !self.inbound_room()
            || self
                .inbound
                .registration
                .as_ref()
                .is_some_and(|registration| registration.cooling(*upstream.addr.ip()))
            // One host, one pool connection: a second socket from a peer's address could
            // otherwise add a vote for its own claimed edge (#560).
            || self
                .peers
                .values()
                .any(|p| p.addr.ip() == upstream.addr.ip())
        {
            // The listener's hint was stale; nothing has been written to the peer yet.
            return decline(inbound, upstream);
        }
        if self.peers.values().any(|p| p.addr == upstream.addr) {
            return decline(inbound, upstream);
        }
        if !self.continuity.window_can_resume(&upstream.window) {
            if inbound.is_some() {
                // The floor moved after the listener checked it. The peer dialled us to
                // download, so the seeder serves it rather than the connection closing (#571).
                crate::alog!(
                    "[ace] {}: inbound window max={} now below pool floor {}; returning to seeder",
                    self.seed.peer_policy.log_endpoint(upstream.addr),
                    upstream.window.max_piece,
                    self.continuity.resume_floor()
                );
                return decline(inbound, upstream);
            }
            crate::alog!(
                "[ace] {}: background refill stale window min={} max={} cannot cover next needed piece {}; dropping",
                self.seed.peer_policy.log_endpoint(upstream.addr),
                upstream.window.min_piece,
                upstream.window.max_piece,
                self.continuity.reasm.next_needed()
            );
            self.candidates.explored(upstream.addr);
            self.candidates.failed(upstream.addr, Instant::now());
            let now = Instant::now();
            let output_remaining = match self.continuity.output_budget(now) {
                OutputBudget::Remaining(remaining) => Some(remaining),
                OutputBudget::Expired => Some(Duration::ZERO),
                OutputBudget::Suspended => None,
            };
            let gossip_budget = self
                .continuity
                .startup_deadline
                .map(|deadline| deadline.saturating_duration_since(now))
                .or(output_remaining)
                .unwrap_or(STALE_GOSSIP_BUDGET)
                .min(STALE_GOSSIP_BUDGET);
            debug_assert!(self.gossip.is_none());
            self.gossip = Some(pool_support::stale_gossip_job_with_policy(
                upstream,
                self.identity,
                tokio::time::Instant::now() + gossip_budget,
                self.candidates.policy(),
            ));
            return WakeOutcome::Continue;
        }
        let active = self.peers.values().map(|peer| peer.addr).collect();
        if self
            .candidates
            .exploration_cohort(Instant::now(), &active, &self.learned_pending)
            .is_some_and(|cohort| self.candidates.explorations(upstream.addr) > cohort)
        {
            // Preserve the opportunity of a less-explored peer still connecting
            // or queued. Dropping this older transport consumes no new opportunity.
            return decline(inbound, upstream);
        }
        // Only a peer we dialled is independent evidence of the live edge.
        let corroborates = inbound.is_none()
            && self.continuity.startup_deadline.is_some()
            && upstream.window.max_piece.max(0) as u64 >= self.continuity.request_head();
        if corroborates
            && self.peers.len() >= self.live_recovery.max_active_upstreams
            && upstream.window.max_piece.max(0) as u64 == self.continuity.request_head()
        {
            // Independent matching evidence is enough to start. Keep the sole
            // healthy provisional transport rather than churn it for capacity.
            self.continuity.startup_deadline = None;
            self.continuity.output_budget(Instant::now());
            self.continuity.last_progress = self.continuity.output_clock.now(Instant::now());
            crate::alog!(
                "[ace] live start: matching independent window confirmed; retaining current upstream"
            );
            let lost =
                advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                    .await;
            record_pool_losses(self.candidates, &mut self.loss_count, lost);
            return WakeOutcome::Continue;
        }
        let replacement = if self.peers.len() >= self.live_recovery.max_active_upstreams {
            if !corroborates {
                return decline(inbound, upstream);
            }
            self.peers
                .iter()
                .min_by_key(|(_, peer)| peer.max_piece)
                .map(|(&id, _)| id)
        } else {
            None
        };
        if inbound.is_none() {
            self.candidates
                .learn(upstream.addr, CandidateKind::Discovered);
        }
        let peer_id = self.next_peer_id;
        self.next_peer_id += 1;
        // Once output exists, the claim joins the trusted head only after admission,
        // alongside the other peers' edges (#560). An inbound claim never moves anything
        // before then: its only vote is the one it casts once admitted.
        if inbound.is_none() {
            self.continuity
                .note_candidate_claim(upstream.window.max_piece.max(0) as u64);
            self.continuity
                .skip_far_behind_live(self.continuity.output_clock.now(Instant::now()));
        }
        // The activation writes our handshake: from here the listener lets go of an inbound
        // peer, and any later decline closes it.
        let is_inbound = inbound.is_some();
        drop(inbound);
        self.activation = Some(activation::Activation {
            addr: upstream.addr,
            peer_id,
            replacement,
            probe: false,
            inbound: is_inbound,
            write: activation::prepare_with_policy(
                activation::Start {
                    cursor: self.continuity.reasm.next_needed(),
                    head: self.continuity.trusted_head(),
                },
                upstream,
                self.identity,
                self.reachability,
                self.candidates.policy(),
                self.continuity.workers.admission(),
            ),
        });
        WakeOutcome::Continue
    }

    fn poll_activation(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> Option<activation::WriteResult> {
        match self.activation.as_mut()?.write.as_mut().poll(cx) {
            std::task::Poll::Ready(result) => Some(result),
            std::task::Poll::Pending => None,
        }
    }

    async fn finish_activation(&mut self, result: activation::WriteResult) {
        let job = self.activation.take().expect("completed activation");
        if self.tx.is_closed() {
            return;
        }
        if job.probe {
            self.finish_probe_activation(job, result).await;
            self.admit_deferred_initial().await;
            return;
        }
        let peer_id = job.peer_id;
        let replacement = job.replacement;
        let inbound = job.inbound;
        let now = Instant::now();
        // A declined inbound peer has our handshake already, so it is closed, not served.
        let mut declined = None;
        let result = result.map(
            |activation::Prepared {
                 upstream, permit, ..
             }| {
                let active = self.peers.values().map(|peer| peer.addr).collect();
                let corroborates = !inbound
                    && self.continuity.startup_deadline.is_some()
                    && upstream.window.max_piece.max(0) as u64 >= self.continuity.request_head();
                let eligible = self.continuity.window_can_resume(&upstream.window)
                    && !self.peers.values().any(|peer| peer.addr == upstream.addr)
                    && !self
                        .candidates
                        .exploration_cohort(Instant::now(), &active, &self.learned_pending)
                        .is_some_and(|cohort| self.candidates.explorations(upstream.addr) > cohort);
                if !eligible {
                    declined = Some(upstream.addr);
                    return None;
                }
                let candidate_max = upstream.window.max_piece.max(0) as u64;
                let full = self.peers.len() == self.live_recovery.max_active_upstreams;
                if full
                    && corroborates
                    && candidate_max == self.continuity.request_head()
                    && replacement
                        .and_then(|id| self.peers.get(&id))
                        .is_some_and(|peer| peer.max_piece == candidate_max)
                {
                    // The provisional caught up while writes were Pending. Preserve
                    // the existing matching-window corroboration/retention policy.
                    self.continuity.startup_deadline = None;
                    self.continuity.output_budget(Instant::now());
                    self.continuity.last_progress =
                        self.continuity.output_clock.now(Instant::now());
                    declined = Some(upstream.addr);
                    return None;
                }
                let valid = match replacement {
                    None => self.peers.len() < self.live_recovery.max_active_upstreams,
                    Some(id) => {
                        full && corroborates
                            && self
                                .peers
                                .get(&id)
                                .is_some_and(|peer| peer.max_piece < candidate_max)
                    }
                };
                if !valid {
                    declined = Some(upstream.addr);
                    return None;
                }
                let runtime = commit_upstream_peer(
                    ActivationInputs {
                        peer_id,
                        upstream,
                        start: 0,
                        identity: self.identity,
                        continuity: self.continuity,
                        event_tx: &self.event_tx,
                        reachability: self.reachability,
                        replacing: replacement.map(|id| (&mut self.peers, id)),
                    },
                    permit,
                    None,
                );
                Some((runtime, corroborates))
            },
        );
        if let (true, Some(addr)) = (inbound, declined) {
            crate::alog!(
                "[ace] {}: inbound peer no longer eligible after activation; closing",
                self.seed.peer_policy.log_endpoint(addr)
            );
        }
        match result {
            Ok(Some(((runtime, replaced), corroborates))) => {
                let addr = runtime.addr;

                if let Some(replaced) = replaced {
                    // Already admitted once: no extra exploration or physical-loss
                    // event for retiring a provisional, nonproducing transport.
                    self.candidates.failed(replaced, Instant::now());
                }
                if corroborates {
                    self.continuity.startup_deadline = None;
                    self.continuity.output_budget(Instant::now());
                    self.continuity.last_progress =
                        self.continuity.output_clock.now(Instant::now());
                    crate::alog!(
                        "[ace] live start: independent upstream window confirmed; starting at best known head"
                    );
                }
                self.candidates.admitted(runtime.addr);
                crate::alog!(
                    "[ace] {addr}: added to active upstream pool ({} peer(s))",
                    self.peers.len() + 1,
                    addr = self.seed.peer_policy.log_endpoint(addr)
                );
                if inbound {
                    self.inbound.adopted = Some((peer_id, addr));
                    self.inbound.last_addr = Some(addr);
                    runtime
                        .stats
                        .stats()
                        .set_origin(PeerDirection::Inbound, PeerSource::Incoming);
                } else {
                    runtime
                        .stats
                        .stats()
                        .set_origin(PeerDirection::Outbound, self.candidates.peer_source(addr));
                }
                self.peers.insert(peer_id, runtime);
                self.refresh
                    .note_admitted(peer_id, now, |id| self.peers.contains_key(&id));
                self.peer_count
                    .store(self.peers.len() as u32, Ordering::Relaxed);
                let newly_lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            }
            Ok(None) => (),
            Err(addr) => {
                self.candidates.explored(addr);
                record_pool_losses(self.candidates, &mut self.loss_count, [addr]);
            }
        }
        // Reservation consumption may have been observed on an earlier busy
        // turn. Completion itself releases the held transport slot.
        self.maybe_refill(false);
        self.admit_deferred_initial().await;
    }

    async fn on_peer_event(&mut self, event: PeerEvent) -> Option<FollowEnd> {
        let (peer_id, addr, msg) = match event {
            PeerEvent::Lost {
                peer_id, reason, ..
            } => {
                let held = self.activation.as_ref().map(|job| job.addr);
                let deferred = &self.learned_pending;
                if handle_pool_peer_loss_with(
                    peer_id,
                    reason,
                    &mut self.peers,
                    self.continuity,
                    self.chunks_per_piece,
                    self.candidates,
                    &mut self.loss_count,
                    self.peer_count,
                    |addr| held == Some(addr) || deferred.contains(&addr),
                )
                .await
                    && !self.has_work_without_peers()
                {
                    return Some(FollowEnd::PeerLost(self.loss_count));
                }
                return None;
            }
            PeerEvent::Message { peer_id, addr, msg } => (peer_id, addr, msg),
        };

        self.on_message(peer_id, addr, msg).await
    }

    async fn on_interested(&mut self, peer_id: u64) {
        let should_unchoke = if self.seed.enabled {
            self.peers
                .get_mut(&peer_id)
                .map(|peer| {
                    let first = !peer.unchoked_peer;
                    peer.unchoked_peer = true;
                    peer.stats.stats().set_am_unchoked(true);
                    first
                })
                .unwrap_or(false)
        } else {
            false
        };
        // A full queue drops the Unchoke; forget it so their next Interested
        // retries. A closed worker's loss is accounted by its terminal event.
        if should_unchoke
            && send_peer_command(
                peer_id,
                PeerMessage::Unchoke,
                &mut self.peers,
                self.continuity,
            )
            .await
                == PeerSend::Dropped
        {
            if let Some(peer) = self.peers.get_mut(&peer_id) {
                peer.unchoked_peer = false;
                peer.stats.stats().set_am_unchoked(false);
            }
        }
    }

    /// Update one pool peer's statistics (#700), if it is still in the pool.
    pub(super) fn peer_stat(&self, peer_id: u64, update: impl FnOnce(&PeerStats)) {
        if let Some(peer) = self.peers.get(&peer_id) {
            update(peer.stats.stats());
        }
    }

    fn on_peer_exchange(&mut self, addr: SocketAddrV4, payload: &[u8]) {
        let advertised = ace_wire::peer_exchange::parse_peer_exchange_detailed(payload);
        let ranked = ace_wire::peer_exchange::rank_by_window_coverage(
            &advertised,
            self.continuity.reasm.next_needed(),
        );
        let mut learned = false;
        for candidate in ranked {
            if referral_allowed(addr, candidate) {
                learned |= self.candidates.learn(candidate, CandidateKind::Pex);
            }
        }
        if learned {
            self.maybe_refill(false);
        }
    }

    fn on_source_announce(&mut self, addr: SocketAddrV4, payload: &[u8]) {
        if let Some(source) = ace_wire::peer_exchange::parse_peer_announce(payload) {
            if !referral_allowed(addr, source) {
                return;
            }
            if self.candidates.learn(source, CandidateKind::Source) {
                crate::alog!(
                    "[ace] source-node announce from {addr}: retained {source}",
                    addr = self.seed.peer_policy.log_endpoint(addr),
                    source = self.seed.peer_policy.log_endpoint(source)
                );
                self.maybe_refill(false);
            }
        }
    }

    async fn on_runtime_window(&mut self, peer_id: u64, min_piece: u64, max_piece: u64) -> bool {
        // Only a higher head can make new pieces requestable. The periodic eviction
        // check sees lower-bound changes immediately through ActivePeers.
        if !update_runtime_window(
            &mut self.peers,
            self.continuity,
            peer_id,
            min_piece,
            max_piece,
        ) {
            return false;
        }
        let newly_lost =
            advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece).await;
        record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
        true
    }

    async fn on_message(
        &mut self,
        peer_id: u64,
        addr: SocketAddrV4,
        msg: PeerMessage,
    ) -> Option<FollowEnd> {
        let mut made_activity = false;
        let mut made_output = false;
        let bounds = match &msg {
            PeerMessage::Unknown { id: 10, .. } => None,
            PeerMessage::Extended { payload, .. } | PeerMessage::Unknown { payload, .. } => {
                observe_live_window(self.continuity, peer_id, payload)
            }
            _ => None,
        };
        if let Some((min, max)) = bounds {
            // A full advertised window (#700); HAVE-only advances are counted by the worker.
            self.peer_stat(peer_id, |stats| stats.set_window(min, max));
        }
        match msg {
            PeerMessage::Unchoke => {
                // Repeating it changes nothing: the requests went out when it first came.
                if self.continuity.set_peer_unchoked(peer_id, true) {
                    crate::alog!(
                        "[ace] {addr}: UNCHOKE -> scheduling from piece {} toward head {}",
                        self.continuity.reasm.next_needed(),
                        self.continuity.request_head(),
                        addr = self.seed.peer_policy.log_endpoint(addr)
                    );
                    let newly_lost = advance_pool_requests(
                        &mut self.peers,
                        self.continuity,
                        self.chunks_per_piece,
                    )
                    .await;
                    record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
                    made_activity = true;
                }
            }
            PeerMessage::Choke => {
                // Queued requests are dropped. Free pieces this peer alone held so
                // another unchoked peer can fetch them now, not at the request
                // timeout (#764). A #561 solo piece stays reserved for its owner.
                self.continuity.set_peer_unchoked(peer_id, false);
                if self.continuity.release_choked_requests(peer_id, addr) {
                    crate::alog!(
                        "[ace] {addr}: CHOKE -> rescheduling in-flight pieces from {}",
                        self.continuity.reasm.next_needed(),
                        addr = self.seed.peer_policy.log_endpoint(addr)
                    );
                    let newly_lost = advance_pool_requests(
                        &mut self.peers,
                        self.continuity,
                        self.chunks_per_piece,
                    )
                    .await;
                    record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
                }
            }
            PeerMessage::Have(p) => {
                let old_head = self.continuity.request_head();
                update_runtime_window(&mut self.peers, self.continuity, peer_id, 0, u64::from(p));
                made_activity |= self.continuity.request_head() > old_head;
                let newly_lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            }
            m @ PeerMessage::Piece { .. } => match self.on_piece(peer_id, addr, m).await {
                PieceOutcome::Skip => return None,
                PieceOutcome::Progress { activity, output } => {
                    made_activity = activity;
                    made_output = output;
                }
            },
            PeerMessage::Interested => self.on_interested(peer_id).await,
            PeerMessage::Unknown { id: 6, payload } if self.seed.enabled => {
                self.queue_reciprocal(peer_id, &payload);
            }
            PeerMessage::Unknown { id: 4, ref payload } if payload.len() == 8 => {
                let piece = u64::from(u32::from_be_bytes([
                    payload[4], payload[5], payload[6], payload[7],
                ]));
                made_activity = self.on_runtime_window(peer_id, 0, piece).await;
            }
            PeerMessage::Unknown {
                id: 10,
                ref payload,
            } => {
                if let Some(min_piece) = read_trailing_edge(payload) {
                    made_activity = self.on_runtime_window(peer_id, min_piece, min_piece).await;
                }
            }
            PeerMessage::Unknown {
                id: 12,
                ref payload,
            } => self.on_peer_exchange(addr, payload),
            PeerMessage::Unknown {
                id: 36,
                ref payload,
            } => self.on_source_announce(addr, payload),
            // Peer telemetry we don't act on: id=11 bencode stats, id=13 keepalive, id=34
            // counter. Explicit no-ops so they don't spam the "unhandled msg" log.
            PeerMessage::Unknown {
                id: 11 | 13 | 34, ..
            } => {}
            PeerMessage::Extended { ref payload, .. }
            | PeerMessage::Unknown { ref payload, .. } => {
                if let Some(max_piece) = bounds
                    .map(|(_, max)| max)
                    .or_else(|| read_window_max(payload))
                {
                    let old_head = self.continuity.request_head();
                    let min_piece = bounds.map_or(0, |(min, _)| min);
                    if let PeerMessage::Unknown { id, .. } = msg {
                        if max_piece > old_head {
                            crate::alog!(
                                "[ace] {addr}: live window update (msg id={id}) head {old_head} -> {max_piece}",
                                addr = self.seed.peer_policy.log_endpoint(addr)
                            );
                        }
                    }
                    made_activity = self.on_runtime_window(peer_id, min_piece, max_piece).await;
                } else if let PeerMessage::Unknown { id, .. } = msg {
                    let should_log = self
                        .peers
                        .get_mut(&peer_id)
                        .map(|peer| peer.seen_ids.insert(id))
                        .unwrap_or(false);
                    if should_log {
                        crate::alog!(
                            "[ace] {addr}: unhandled msg id={id} ({} bytes) {}",
                            payload.len(),
                            self.seed.peer_policy.log_payload(payload),
                            addr = self.seed.peer_policy.log_endpoint(addr)
                        );
                    }
                }
            }
            _ => {}
        }
        if self.peers.is_empty() && !self.has_work_without_peers() {
            return Some(FollowEnd::PeerLost(self.loss_count));
        }
        if should_refresh_stale_deadline(self.continuity.emitted, made_output, made_activity) {
            self.continuity.last_progress = self.continuity.output_clock.now(Instant::now());
        }
        if made_output {
            if let Some(peer) = self.peers.get_mut(&peer_id) {
                peer.produced_output = true;
            }
            self.candidates.productive(addr);
            // Contiguous output means the playback cursor advanced: reset the per-piece
            // eviction-skip timer so it only fires when the cursor is genuinely stuck.
            self.continuity.next_needed_since = self.continuity.output_clock.now(Instant::now());
        }
        None
    }
    async fn on_piece(&mut self, peer_id: u64, addr: SocketAddrV4, m: PeerMessage) -> PieceOutcome {
        let mut made_activity = false;
        let made_output = false;

        if let Some(lc) = LiveChunk::borrow_from_message(&m) {
            let received_at = self.continuity.output_clock.now(Instant::now());
            self.continuity.skip_far_behind_live(received_at);
            let piece = lc.piece as u64;
            if self
                .continuity
                .output_ceiling
                .is_some_and(|ceiling| piece >= ceiling)
                || piece < self.continuity.reasm.next_needed()
            {
                return PieceOutcome::Skip;
            }
            // A piece refetched alone after a signature failure (#561) takes chunks only
            // from its owner, so a second failure is attributable to that peer.
            if !self.continuity.solo.is_empty()
                && !self.continuity.solo.accepts(piece, peer_id, addr)
            {
                return PieceOutcome::Skip;
            }
            let outcome = match self.continuity.reasm.add_live_chunk_with_progress(
                piece,
                lc.chunk,
                self.info.chunk_length,
                lc.piece_header,
                lc.data,
            ) {
                Ok(outcome) => outcome,
                Err(e) => {
                    let signature_rejected = e == ace_wire::WireError::SignatureRejected;
                    if signature_rejected {
                        self.continuity
                            .recovery_event(RecoveryEvent::SignatureReject);
                    }
                    // A malformed block, or a completed piece whose live-source signature
                    // didn't verify (#10): drop it rather than emit unauthenticated bytes.
                    // The piece stays incomplete, so it's re-requested from the pool.
                    crate::alog!(
                        "[ace] {addr}: dropped piece {piece} block: {e:?}",
                        addr = self.seed.peer_policy.log_endpoint(addr)
                    );
                    // A block refused before it wrote anything (a bad offset or length) leaves
                    // the piece as it was. Its offsets are what tells a new chunk from a repeat,
                    // so keep them: dropping them would make the same valid prefix new again
                    // after every bad block. The outstanding request stays and times out as
                    // usual. A piece whose assembly failed no longer holds a partial and is
                    // released below.
                    if !signature_rejected && self.continuity.reasm.has_partial(piece) {
                        return PieceOutcome::Skip;
                    }
                    // Read the evidence before the piece's bookkeeping is released.
                    let solo_owner = signature_rejected
                        && !self.continuity.solo.is_empty()
                        && self.continuity.solo.owned_by(piece, peer_id, addr);
                    let single_source =
                        signature_rejected && self.continuity.single_source(piece, addr);
                    self.continuity.release_rejected_piece(piece);
                    if signature_rejected {
                        self.attribute_signature_failure(
                            peer_id,
                            addr,
                            piece,
                            solo_owner,
                            single_source,
                        )
                        .await;
                    }
                    let newly_lost = advance_pool_requests(
                        &mut self.peers,
                        self.continuity,
                        self.chunks_per_piece,
                    )
                    .await;
                    record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
                    return PieceOutcome::Skip;
                }
            };
            if outcome.completed {
                if !self.continuity.solo.is_empty() {
                    self.continuity.solo.complete(piece);
                }
                if !self.continuity.stats_scan.pending() {
                    self.continuity.invalidate_stats();
                }
                if let Some(done) = self.continuity.reasm.completed_live_piece(piece) {
                    if matches!(
                        done.acceptance,
                        ace_wire::reassembly::LiveAcceptance::SourceVerified
                            | ace_wire::reassembly::LiveAcceptance::UnsignedAssemblyAccepted
                    ) {
                        if self.continuity.hedged_cursor != Some(piece)
                            && self.continuity.single_source(piece, addr)
                        {
                            if let Some(&started) = self.continuity.requested_at.get(&piece) {
                                self.continuity.active_peers.note_delivery(
                                    peer_id,
                                    piece,
                                    received_at.duration_since(started),
                                );
                            }
                        }
                        self.continuity
                            .publication
                            .entry(piece)
                            .or_insert(PublicationStatus::Needed);
                    }
                }
            }
            if outcome.contributed {
                // Only an offset the piece did not hold before is progress: a repeat adds no
                // bytes, and the chunk-count bookkeeping below is cleared as it fills.
                if outcome.fresh {
                    // Such bytes show that the peer serves us, even if a choke or a timeout
                    // has taken the request back since.
                    self.continuity.active_peers.note_answered(peer_id);
                    // Late or unsolicited bytes may still help assembly, but only
                    // a holder can demonstrate progress on an outstanding request.
                    if self.continuity.active_peers.has_in_flight(peer_id, piece) {
                        self.continuity.note_peer_chunk(peer_id, piece, received_at);
                    }
                    if !self.continuity.solo.is_empty() {
                        self.continuity.solo.touch(piece, received_at);
                    }
                }
                self.continuity
                    .piece_producers
                    .entry(piece)
                    .and_modify(|producer| {
                        if *producer != Some(addr) {
                            *producer = None;
                        }
                    })
                    .or_insert(Some(addr));
            }
            // Request receipt/activity accounting is independent of durable byte
            // provenance; retain its existing behavior for completed-piece no-ops.
            if outcome.contributed && !outcome.completed {
                self.continuity
                    .note_chunk(piece, lc.chunk, self.chunks_per_piece);
            } else if self.continuity.reasm.ready_piece(piece).is_some() {
                // Every held piece completes in the scheduler, including one that is not
                // eligible for publication (#602): publication rejects that one on its own,
                // and a held piece must never be downloaded again.
                self.continuity.received_chunks.remove(&piece);
                self.continuity.complete_scheduled(piece, true);
                self.continuity.active_peers.complete_everywhere(piece);
                self.continuity.requested_at.remove(&piece);
            }
            made_activity = true;
            #[cfg(test)]
            if let Some(observer) = &self.continuity.contribution_observer {
                let _ = observer.send((piece, addr));
            }
            self.start_publication();
            let newly_lost =
                advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                    .await;
            record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
        }
        PieceOutcome::Progress {
            activity: made_activity,
            output: made_output,
        }
    }
    /// A completed piece failed its source signature (#561). The piece goes solo, so
    /// the next peer fetches all of it alone. Only a failed solo fetch proves its owner
    /// bad: that peer is disconnected and kept out of selection. A first failure, from
    /// one peer or several, penalises nobody, so a lone transiently wrong upstream is
    /// retried rather than banned.
    async fn attribute_signature_failure(
        &mut self,
        peer_id: u64,
        addr: SocketAddrV4,
        piece: u64,
        solo_owner: bool,
        single_source: bool,
    ) {
        let log_addr = self.seed.peer_policy.log_endpoint(addr);
        if !self.continuity.solo.mark(piece) {
            crate::alog!("[ace] piece {piece}: solo refetch tracker full; retrying from the pool");
        }
        if !solo_owner {
            if single_source {
                crate::alog!(
                    "[ace] {log_addr}: piece {piece} failed source signature; penalising none on a first failure, refetching from one peer"
                );
            } else {
                crate::alog!(
                    "[ace] piece {piece}: failed source signature with blocks from several peers; penalising none, refetching from one peer"
                );
            }
            return;
        }
        crate::alog!(
            "[ace] {log_addr}: solo fetch of piece {piece} failed source signature; disconnecting and avoiding it for {:?}",
            reconnect::REJECTED_PEER_COOLDOWN
        );
        // The ordinary loss path also refreshes stale source transports when the
        // last producer goes; an empty pool ends after this message is handled.
        let held = self.activation.as_ref().map(|job| job.addr);
        let deferred = &self.learned_pending;
        handle_pool_peer_loss_with(
            peer_id,
            PeerLossReason::SignatureRejected,
            &mut self.peers,
            self.continuity,
            self.chunks_per_piece,
            self.candidates,
            &mut self.loss_count,
            self.peer_count,
            |addr| held == Some(addr) || deferred.contains(&addr),
        )
        .await;
        self.candidates.rejected(addr, Instant::now());
    }

    fn start_output(&mut self) {
        if self.output_reservation.is_none() {
            self.continuity.settle_prefetch_floor();
        }
        if self.output_reservation.is_none() && self.continuity.output_demand() {
            self.continuity.output_ceiling.get_or_insert_with(|| {
                self.continuity
                    .reasm
                    .next_needed()
                    .saturating_add(self.live_recovery.max_reasm_pieces_ahead)
            });
            self.continuity.output_clock.begin(Instant::now());
            self.output_reservation = Some(Box::pin(self.tx.clone().reserve_owned()));
        }
    }

    fn finish_output(
        &mut self,
        result: Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>,
    ) -> Option<FollowEnd> {
        finish_output_step(
            OutputContext {
                continuity: self.continuity,
                candidates: self.candidates,
                peers: &mut self.peers,
                info: self.info,
                seed: self.seed,
                downloaded: self.downloaded,
                tx: self.tx,
                adopted_inbound: self.inbound.last_addr,
            },
            result,
        )
    }
}

fn poll_output(
    reservation: &mut Option<OutputReservation>,
    cx: &mut std::task::Context<'_>,
) -> Option<Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>> {
    let future = reservation.as_mut()?;
    match future.as_mut().poll(cx) {
        std::task::Poll::Pending => {
            #[cfg(test)]
            output_schedules::pending();
            #[cfg(test)]
            let _ = crate::live_session::tests::output_progress::OUTPUT_SEND_PENDING
                .try_with(|seen| seen.notify_one());
            None
        }
        std::task::Poll::Ready(result) => {
            *reservation = None;
            Some(result)
        }
    }
}

struct OutputContext<'a> {
    continuity: &'a mut Continuity,
    candidates: &'a mut SessionCandidates,
    peers: &'a mut BTreeMap<u64, PeerRuntime>,
    info: &'a StreamInfo,
    seed: &'a SeedConfig,
    downloaded: &'a Arc<AtomicU64>,
    tx: &'a mpsc::Sender<LiveOutput>,
    /// The latest adopted inbound peer's ephemeral address, kept out of the warm-peer cache.
    adopted_inbound: Option<SocketAddrV4>,
}

fn finish_output_step(
    context: OutputContext<'_>,
    result: Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>,
) -> Option<FollowEnd> {
    let OutputContext {
        continuity,
        candidates,
        peers,
        info,
        seed,
        downloaded,
        tx,
        adopted_inbound,
    } = context;
    let Ok(permit) = result else {
        return Some(FollowEnd::ConsumerGone);
    };
    if tx.is_closed() {
        return Some(FollowEnd::ConsumerGone);
    }
    if continuity.pending_output.is_empty() {
        if !continuity.output_demand() {
            continuity.output_ceiling = None;
            continuity.output_clock.end(Instant::now());
            return None;
        }
        let piece = continuity.reasm.take_ready_piece()?;
        // Another upstream may have completed this piece while a retry is still queued.
        // Stop obsolete chunk requests for everything now behind the cursor.
        continuity
            .request_floor
            .fetch_max(continuity.reasm.next_needed(), Ordering::Relaxed);
        #[cfg(test)]
        output_schedules::prepare();
        continuity.publication.remove(&piece.index);
        let credit = continuity
            .piece_producers
            .remove(&piece.index)
            .flatten()
            .map(|producer| {
                Arc::new(OutputCredit {
                    producer,
                    kind: candidates.kind(producer),
                    inbound: adopted_inbound == Some(producer),
                    credited: std::sync::atomic::AtomicBool::new(false),
                })
            });
        continuity.invalidate_stats();
        if let Some(metrics) = &seed.metrics {
            metrics.received_bytes(piece.bytes.len() as u64);
        }
        #[cfg(test)]
        let preparation_start = Instant::now();
        let segments = continuity.resync_output_credited(&piece.bytes, credit);
        #[cfg(test)]
        output_schedules::prepared_in(preparation_start.elapsed());
        continuity.pending_output.extend(segments);
        continuity.output_piece = Some(piece.index);
        #[cfg(test)]
        output_schedules::retained(continuity);
        if continuity.pending_output.is_empty() {
            // Nothing of this piece is left to send.
            continuity.note_output_sent();
            if continuity.repeats.as_ref().is_some_and(|r| r.skipping()) {
                // The upstreams delivered; the emitter only sent again what already played.
                let now = continuity.output_clock.now(Instant::now());
                continuity.last_progress = now;
                continuity.next_needed_since = now;
            }
            continuity.output_ceiling = None;
            continuity.output_clock.end(Instant::now());
            return None;
        }
    }
    if let Some(output) = continuity.pending_output.pop_front() {
        let len = output.bytes.len() as u64;
        drop(permit.send(output));
        continuity.note_output_sent();
        #[cfg(test)]
        output_schedules::enqueue();
        for credit in continuity.pending_credit.pop_front().unwrap_or_default() {
            if !credit.credited.swap(true, Ordering::Relaxed) {
                candidates.productive(credit.producer);
                for peer in peers
                    .values_mut()
                    .filter(|peer| peer.addr == credit.producer)
                {
                    peer.produced_output = true;
                }
                if info.sig_len > 0
                    && !credit.inbound
                    && ace_wire::live_auth::signature_len_from_pubkey_der(&info.source_pubkey)
                        == Some(info.sig_len)
                {
                    seed.warm_peers
                        .record_productive(info.infohash, credit.producer, credit.kind);
                }
            }
        }
        if !continuity.authenticated_logged
            && info.sig_len > 0
            && ace_wire::live_auth::signature_len_from_pubkey_der(&info.source_pubkey)
                == Some(info.sig_len)
        {
            continuity.authenticated_logged = true;
            crate::alog!("[ace] discovery stage=authenticated-contiguous");
        }
        if continuity.emitted == 0 {
            crate::alog!("[ace] discovery stage=first-source-output");
        }
        continuity.first_output = FirstOutput::Done;
        continuity.emitted += len;
        if continuity.emitted >= continuity.next_log {
            crate::alog!(
                "[ace] served {} MiB (head={}, next piece needed={})",
                continuity.emitted >> 20,
                continuity.head,
                continuity.reasm.next_needed()
            );
            continuity.next_log = continuity.emitted + (4 << 20);
        }
        downloaded.fetch_add(len, Ordering::Relaxed);
        continuity.last_progress = continuity.output_clock.now(Instant::now());
        continuity.next_needed_since = continuity.output_clock.now(Instant::now());
    }
    if continuity.pending_output.is_empty() && continuity.reasm.ready_chunks().next().is_none() {
        continuity.output_ceiling = None;
        continuity.output_clock.end(Instant::now());
    }
    None
}

/// Drain only already accepted work, before discovery or any resume mutation.
pub(in crate::live_session) async fn drain_retained(
    c: &mut Continuity,
    candidates: &mut SessionCandidates,
    info: &StreamInfo,
    seed: &SeedConfig,
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    downloaded: &Arc<AtomicU64>,
    tx: &mpsc::Sender<LiveOutput>,
) -> bool {
    let mut reservation = None;
    let mut publication = None;
    let mut peers = BTreeMap::new();
    while c.has_delivery_work() {
        if tx.is_closed() {
            return false;
        }
        if c.startup_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            c.startup_deadline = None;
        }
        c.output_budget(Instant::now());
        c.advance_stats(seed.metrics.is_some(), info.metadata.bitrate);
        publish_live_stats(c, seed.metrics.as_ref(), info);
        if reservation.is_none() {
            c.settle_prefetch_floor();
            if !c.has_delivery_work() {
                break;
            }
        }
        publication::start_operation(&mut publication, c, store);
        if reservation.is_none() && c.output_demand() {
            c.output_ceiling.get_or_insert(
                c.reasm
                    .next_needed()
                    .saturating_add(c.live_recovery.max_reasm_pieces_ahead),
            );
            c.output_clock.begin(Instant::now());
            reservation = Some(Box::pin(tx.clone().reserve_owned()) as OutputReservation);
        }
        let corroboration = c.startup_deadline;
        let stats_pending = c.stats_pending(seed.metrics.is_some());
        tokio::select! {
            _ = tx.closed() => return false,
            _ = tokio::task::yield_now(), if stats_pending => {},
            _ = async {
                if let Some(deadline) = corroboration {
                    tokio::time::sleep(deadline.saturating_duration_since(Instant::now())).await;
                } else { std::future::pending::<()>().await; }
            } => {},
            result = std::future::poll_fn(|cx| {
                if publication::poll_operation(&mut publication, c, store, cx) {
                    return std::task::Poll::Ready(None);
                }
                match poll_output(&mut reservation, cx) {
                    Some(result) => std::task::Poll::Ready(Some(result)),
                    None => std::task::Poll::Pending,
                }
            }) => {
                if let Some(result) = result {
                    if finish_output_step(OutputContext { continuity: c, candidates, peers: &mut peers, info, seed, downloaded, tx, adopted_inbound: None }, result).is_some() { return false; }
                }
            }
        }
        tokio::task::yield_now().await;
    }
    // The last send above ran after this turn's publication: publish the final delivery
    // cursor now, since the reconnect wait that follows publishes nothing.
    publish_live_stats(c, seed.metrics.as_ref(), info);
    true
}
