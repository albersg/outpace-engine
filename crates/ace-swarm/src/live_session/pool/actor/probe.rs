use super::*;
use refresh::{covers_for_swap, stalled_victim, Freshness, ProbeOutcome, UpstreamView};
use std::{future::Future, pin::Pin};

pub(super) type DialResult = Result<ConnectedUpstream, SocketAddrV4>;

pub(super) struct Dial {
    pub(super) addr: SocketAddrV4,
    pub(super) future: Pin<Box<dyn Future<Output = DialResult> + Send>>,
}

impl PoolActor<'_> {
    pub(super) fn can_receive_refill(&self) -> bool {
        self.activation.is_none()
            && self.gossip.is_none()
            && !self.refill_closed
            && (self.peers.len() < self.live_recovery.max_active_upstreams
                || self.continuity.startup_deadline.is_some()
                || self
                    .refresh
                    .probe
                    .as_ref()
                    .is_some_and(|probe| probe.dial.is_none()))
    }

    /// The next outbound receipt can be used as a probe, even if ordinary refill reserved
    /// the only transport slot before the pool filled. Otherwise dial one at a time
    /// through the ordinary connector and connection allowance.
    pub(super) fn replace_lagging_upstream(&mut self, now: Instant) {
        if let Some(probe) = &self.refresh.probe {
            if now >= probe.deadline {
                self.end_probe(now, ProbeOutcome::Exhausted);
                return;
            }
        }
        let max = self.live_recovery.max_active_upstreams;
        if max < 2
            || self.peers.len() != max
            || self.continuity.emitted == 0
            || self.continuity.startup_deadline.is_some()
            || self.activation.is_some()
            || self.gossip.is_some()
            || self.refill_closed
        {
            return;
        }

        if let Some(probe) = &self.refresh.probe {
            if probe.dial.is_some() {
                return;
            }
            if probe.exhausted(now) {
                self.end_probe(now, ProbeOutcome::Exhausted);
            } else if self.learned_pending.is_empty() {
                let fresh = Freshness::of(self.continuity);
                if self
                    .victim_max(now, fresh, probe.victim, probe.stalled_pool)
                    .is_none()
                {
                    self.end_probe(now, ProbeOutcome::Abandoned);
                    return;
                }
                let candidate = self.next_probe_candidate(now, probe.started);
                if let Some(addr) = candidate {
                    self.dial_probe(addr, now);
                } else {
                    self.end_probe(now, ProbeOutcome::Exhausted);
                }
            }
            return;
        }

        if !self.refresh.check_due(now) {
            return;
        }
        let fresh = Freshness::of(self.continuity);
        let stalled_pool = self.pool_delivery_stalled(now, fresh.next_needed);
        if !self.refresh.due(
            now,
            self.live_recovery.request_check_interval(),
            stalled_pool,
        ) {
            return;
        }
        let views: Vec<_> = self
            .peers
            .iter()
            .map(|(&id, peer)| self.upstream_view(id, peer))
            .collect();
        let victim = if stalled_pool {
            stalled_victim(&views, self.adopted_inbound())
        } else {
            self.refresh.lagging_victim(now, fresh, &views)
        };
        let Some(victim) = victim else {
            return;
        };
        if self.victim_max(now, fresh, victim, stalled_pool).is_none() {
            return;
        }
        if !self.learned_pending.is_empty() {
            self.refresh.start_probe(now, victim, stalled_pool);
        } else if let Some(addr) = self.next_probe_candidate(now, now) {
            self.refresh.start_probe(now, victim, stalled_pool);
            self.dial_probe(addr, now);
        }
    }

    fn next_probe_candidate(&self, now: Instant, since: Instant) -> Option<SocketAddrV4> {
        self.candidates
            .next_probe(now, since, |addr| self.independent_candidate(addr))
    }

    fn dial_probe(&mut self, addr: SocketAddrV4, now: Instant) {
        if pool_support::reserve_candidate_connect(&mut self.connect_inputs(), addr) {
            let probe = self.refresh.probe.as_mut().expect("probe started");
            let infohash = self.info.infohash;
            let policy = self.candidates.policy().clone();
            probe.attempts += 1;
            probe.dial = Some(Dial {
                addr,
                future: Box::pin(async move {
                    match connect_upstream_with_policy(addr, infohash, policy).await {
                        PeerConnectAttempt::Connected(upstream, _) => Ok(upstream),
                        PeerConnectAttempt::Failed(failure) => Err(failure.addr),
                    }
                }),
            });
            self.candidates.mark_probed(addr, now);
        }
    }

    pub(super) fn finish_probe_dial(&mut self, result: DialResult) {
        let dial = self
            .refresh
            .probe
            .as_mut()
            .and_then(|probe| probe.dial.take())
            .expect("completed probe dial");
        self.learned_pending.remove(&dial.addr);
        match result {
            Ok(upstream) => self.on_probe_receipt(upstream, Instant::now(), true),
            Err(addr) => {
                self.candidates.explored(addr);
                self.candidates.failed(addr, Instant::now());
            }
        }
    }

    fn independent_candidate(&self, addr: SocketAddrV4) -> bool {
        self.peers.values().all(|peer| peer.addr.ip() != addr.ip())
    }

    fn upstream_view(&self, id: u64, peer: &PeerRuntime) -> UpstreamView {
        UpstreamView {
            id,
            min_piece: peer.min_piece,
            max_piece: peer.max_piece,
            in_flight: self.continuity.active_peers.in_flight_count(id),
            unchoked: self.continuity.active_peers.is_unchoked(id),
            ever_unchoked: self.continuity.active_peers.ever_unchoked(id) || peer.produced_output,
            produced_output: peer.produced_output,
            unanswered_timeouts: self.continuity.active_peers.consecutive_timeouts(id),
        }
    }

    fn pool_delivery_stalled(&self, now: Instant, cursor: u64) -> bool {
        if self.continuity.playback_hold() {
            return false;
        }
        let now = self.continuity.output_clock.now(now);
        let timeout = self.live_recovery.request_timeout();
        let cursor_age = now.duration_since(self.continuity.next_needed_since);
        if cursor_age < timeout {
            return false;
        }
        let delivery_timeout = timeout.saturating_mul(2);
        self.windows_exhausted(cursor)
            || (cursor_age >= delivery_timeout
                && now.duration_since(self.continuity.last_progress) >= delivery_timeout
                && self.continuity.requested_at.contains_key(&cursor))
    }

    fn windows_exhausted(&self, cursor: u64) -> bool {
        self.peers.values().all(|peer| peer.max_piece < cursor)
    }

    fn victim_max(
        &self,
        now: Instant,
        freshness: Freshness,
        id: u64,
        stalled_pool: bool,
    ) -> Option<u64> {
        // IDs are generations, so a reconnect at this address cannot become the victim
        // of a probe authorized against a previous transport.
        let incumbent = self.peers.get(&id)?;
        if self.peers.iter().any(|(id, peer)| {
            peer.worker.is_finished()
                || peer.commands.is_closed()
                || self.closed_peer_events.contains_key(id)
        }) {
            return None;
        }
        let inbound = self.adopted_inbound();
        // Keep at least one of the incumbent pool's outbound peers. An adopted inbound
        // peer is closed once it becomes the last upstream.
        if !self
            .peers
            .keys()
            .any(|&other| other != id && Some(other) != inbound)
        {
            return None;
        }
        if stalled_pool {
            return self
                .pool_delivery_stalled(now, freshness.next_needed)
                .then_some(incumbent.max_piece);
        }
        if !self
            .refresh
            .victim_lags(now, freshness, &self.upstream_view(id, incumbent))
        {
            return None;
        }
        self.peers
            .iter()
            .any(|(&other, peer)| {
                peer.addr.ip() != incumbent.addr.ip()
                    && self
                        .continuity
                        .active_peers
                        .observed_window(other)
                        .is_some_and(|(min, _)| {
                            let mut view = self.upstream_view(other, peer);
                            // Binary HAVEs extend runtime coverage without another full
                            // myinfo. The last observed minimum can still rule out the cursor.
                            view.min_piece = view.min_piece.max(min);
                            view.covers(freshness)
                        })
            })
            .then_some(incumbent.max_piece)
    }

    pub(super) fn cancel_probe_for_vacancy(&mut self) {
        if self.refresh.probe.is_some()
            && self.peers.len() < self.live_recovery.max_active_upstreams
        {
            self.end_probe(Instant::now(), ProbeOutcome::Abandoned);
            self.maybe_refill(false);
        }
    }

    pub(super) fn end_probe(&mut self, now: Instant, outcome: ProbeOutcome) {
        if self.activation.as_ref().is_some_and(|job| job.probe) {
            let job = self.activation.take().expect("probe activation");
            self.candidates.refresh_stale_transport(job.addr, now);
        }
        if let Some(dial) = self
            .refresh
            .probe
            .as_mut()
            .and_then(|probe| probe.dial.take())
        {
            self.learned_pending.remove(&dial.addr);
            self.candidates.refresh_stale_transport(dial.addr, now);
        }
        self.refresh.finish_probe(now, outcome);
    }

    pub(super) fn on_probe_receipt(
        &mut self,
        upstream: ConnectedUpstream,
        received_at: Instant,
        counted: bool,
    ) {
        let now = Instant::now();
        let probe = self.refresh.probe.as_mut().expect("probe receipt");
        if now >= probe.deadline || (!counted && probe.exhausted(now)) {
            self.candidates.refresh_stale_transport(upstream.addr, now);
            return;
        }
        if !counted {
            probe.attempts += 1;
        }
        let victim = probe.victim;
        let stalled_pool = probe.stalled_pool;
        let deadline = probe
            .deadline
            .min(now + refresh::PROBE_CONTROL_BUDGET)
            .min(received_at + refresh::PROBE_ROUND_BUDGET);
        self.candidates.mark_probed(upstream.addr, now);
        if now.saturating_duration_since(received_at) >= refresh::PROBE_ROUND_BUDGET
            || !self.candidates.policy().permits(upstream.addr)
            || !self.independent_candidate(upstream.addr)
        {
            self.candidates.refresh_stale_transport(upstream.addr, now);
            return;
        }
        let freshness = Freshness::of(self.continuity);
        let Some(victim_max) = self.victim_max(now, freshness, victim, stalled_pool) else {
            self.candidates.refresh_stale_transport(upstream.addr, now);
            self.end_probe(now, ProbeOutcome::Abandoned);
            return;
        };
        let can_skip = stalled_pool && self.windows_exhausted(freshness.next_needed);
        let victim_choked = !can_skip
            && self
                .peers
                .get(&victim)
                .is_some_and(|peer| self.upstream_view(victim, peer).is_choked_zero_output());
        if !stalled_pool {
            self.refresh
                .probe
                .as_mut()
                .expect("probe receipt")
                .note_window(
                    (upstream.window.max_piece.max(0) as u64) < freshness.eviction_floor(),
                );
        }
        let swap_ok = if victim_choked {
            refresh::covers_for_choked_swap(freshness, &upstream.window)
        } else {
            covers_for_swap(freshness, victim_max, &upstream.window, can_skip)
        };
        if !swap_ok {
            self.candidates.refresh_stale_transport(upstream.addr, now);
            return;
        }

        let addr = upstream.addr;
        let peer_id = self.next_peer_id;
        self.next_peer_id += 1;
        let write = activation::prepare_with_policy(
            activation::Start {
                cursor: freshness.next_needed,
                head: self.continuity.trusted_head(),
            },
            upstream,
            self.identity,
            self.reachability,
            self.candidates.policy(),
            self.continuity.workers.admission(),
        );
        self.activation = Some(activation::Activation {
            addr,
            peer_id,
            replacement: Some(victim),
            probe: true,
            inbound: false,
            write: activation::await_probe(
                write,
                addr,
                deadline,
                stalled_pool.then(|| activation::ProbeDelivery {
                    cursor: freshness.next_needed,
                    max_forward: if can_skip {
                        self.live_recovery.max_piece_advance
                    } else {
                        0
                    },
                    info: self.info.clone(),
                    chunks_per_piece: self.chunks_per_piece,
                }),
            ),
        });
    }

    pub(super) async fn finish_probe_activation(
        &mut self,
        job: activation::Activation,
        result: activation::WriteResult,
    ) {
        let now = Instant::now();
        self.candidates.refresh_stale_transport(job.addr, now);
        let Ok(activation::Prepared {
            upstream,
            permit,
            deferred,
        }) = result
        else {
            return;
        };
        let Some(probe) = &self.refresh.probe else {
            return;
        };
        let victim = probe.victim;
        let stalled_pool = probe.stalled_pool;
        let freshness = Freshness::of(self.continuity);
        if self.peers.len() != self.live_recovery.max_active_upstreams
            || self.continuity.startup_deadline.is_some()
            || self.continuity.output_budget(now) == OutputBudget::Expired
            || job.replacement != Some(victim)
        {
            self.end_probe(now, ProbeOutcome::Abandoned);
            return;
        }
        if now >= probe.deadline
            || job.addr != upstream.addr
            || !upstream.unchoked
            || !self.candidates.policy().permits(upstream.addr)
            || !self.independent_candidate(upstream.addr)
        {
            return;
        }
        let Some(victim_max) = self.victim_max(now, freshness, victim, stalled_pool) else {
            self.end_probe(now, ProbeOutcome::Abandoned);
            return;
        };
        let can_skip = stalled_pool && self.windows_exhausted(freshness.next_needed);
        let victim_choked = !can_skip
            && self
                .peers
                .get(&victim)
                .is_some_and(|peer| self.upstream_view(victim, peer).is_choked_zero_output());
        let swap_ok = if victim_choked {
            refresh::covers_for_choked_swap(freshness, &upstream.window)
        } else {
            covers_for_swap(freshness, victim_max, &upstream.window, can_skip)
        };
        if !swap_ok {
            return;
        }

        let recovery_piece = if stalled_pool {
            let target = freshness.next_needed.max(upstream.window.min_piece as u64);
            if self.continuity.solo.owned(target)
                || !deferred.iter().any(|message| {
                    LiveChunk::borrow_from_message(message)
                        .is_some_and(|chunk| u64::from(chunk.piece) == target)
                })
            {
                return;
            }
            Some(target)
        } else {
            None
        };

        // Preparation holds the real WorkerOwnership permit. Retire the incumbent and
        // register the same candidate socket in this turn, with no intermediate counts.
        let (runtime, replaced) = commit_upstream_peer(
            ActivationInputs {
                peer_id: job.peer_id,
                upstream,
                start: 0,
                identity: self.identity,
                continuity: self.continuity,
                event_tx: &self.event_tx,
                reachability: self.reachability,
                replacing: Some((&mut self.peers, victim)),
            },
            permit,
            recovery_piece,
        );
        let addr = replaced.expect("probe victim rechecked in this turn");
        if victim_choked {
            // Its window was not behind: it only never served. Refill may lift the hold
            // if every other candidate is gone, so it stays a fallback.
            self.candidates
                .cool_down_choked(addr, now + refresh::LAGGING_PEER_COOLDOWN);
        } else {
            self.candidates
                .cool_down(addr, now + refresh::LAGGING_PEER_COOLDOWN);
        }
        self.candidates.admitted(runtime.addr);
        runtime.stats.stats().set_origin(
            PeerDirection::Outbound,
            self.candidates.peer_source(runtime.addr),
        );
        let replacement_max = runtime.max_piece;
        self.peers.insert(job.peer_id, runtime);
        self.refresh
            .note_admitted(job.peer_id, now, |id| self.peers.contains_key(&id));
        self.refresh.finish_probe(now, ProbeOutcome::Swapped);
        if let Some(piece) = recovery_piece {
            if piece > freshness.next_needed {
                self.continuity
                    .skip_evicted_gap_to(piece, self.continuity.output_clock.now(now));
            }
            // The probe supplied a complete piece on one socket. Clear any unsolicited
            // partial chunks for it before replaying the verified sequence.
            self.continuity.release_rejected_piece(piece);
            self.continuity.solo.assign(
                piece,
                job.peer_id,
                job.addr,
                self.continuity.output_clock.now(now),
            );
            self.continuity.scheduler.hold_request(piece);
        }
        // Replay reciprocal/discovery messages and the piece received by a stalled
        // pool's probe. The piece follows the normal reassembly and publication path.
        for message in deferred {
            match message {
                PeerMessage::Interested => {
                    // The worker never saw this pre-admission frame.
                    self.peer_stat(job.peer_id, |stats| stats.observe_received(&message));
                    self.on_interested(job.peer_id).await
                }
                PeerMessage::Unknown { id: 12, payload } => {
                    self.on_peer_exchange(job.addr, &payload)
                }
                PeerMessage::Unknown { id: 36, payload } => {
                    self.on_source_announce(job.addr, &payload)
                }
                message if recovery_piece.is_some() => {
                    self.on_piece(job.peer_id, job.addr, message).await;
                }
                _ => unreachable!("only reciprocal and discovery messages are deferred"),
            }
        }
        crate::alog!(
            "[ace] {}: lagging upstream window max={victim_max} (next needed {}, corroborated head {}); replaced after unchoked probe with window max={replacement_max}",
            self.seed.peer_policy.log_endpoint(addr),
            freshness.next_needed,
            freshness.head,
        );
        let lost =
            advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece).await;
        record_pool_losses(self.candidates, &mut self.loss_count, lost);
    }
}
