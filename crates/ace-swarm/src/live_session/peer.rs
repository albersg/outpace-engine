use super::connect_diagnostics::BasicReplyCause;
use super::continuity::ResumeCursor;
use super::*;

pub(super) fn prefer_window(candidate: &WireLivePosition, current: &WireLivePosition) -> bool {
    let score = |w: &WireLivePosition| (w.max_piece, w.position, -w.distance_from_source);
    score(candidate) > score(current)
}

#[cfg(test)]
pub(super) async fn peer_worker<S>(
    peer_id: u64,
    addr: SocketAddrV4,
    session: PeerSession<S>,
    commands: mpsc::Receiver<PeerCommand>,
    events: mpsc::Sender<PeerEvent>,
    request_floor: Arc<AtomicU64>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let stats = PeerStatsEntry::default().stats().clone();
    peer_worker_with_stats(
        peer_id,
        addr,
        session,
        commands,
        events,
        request_floor,
        stats,
    )
    .await;
}

const PEER_IDLE_TIMEOUT: Duration = Duration::from_secs(150);

pub(super) async fn peer_worker_with_stats<S>(
    peer_id: u64,
    addr: SocketAddrV4,
    mut session: PeerSession<S>,
    mut commands: mpsc::Receiver<PeerCommand>,
    events: mpsc::Sender<PeerEvent>,
    request_floor: Arc<AtomicU64>,
    stats: Arc<PeerStats>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let idle = tokio::time::sleep(PEER_IDLE_TIMEOUT);
    tokio::pin!(idle);
    loop {
        tokio::select! {
            _ = &mut idle => {
                let _ = events.send(PeerEvent::Lost {
                    peer_id,
                    addr,
                    reason: PeerLossReason::Read(PeerLossCause::Timeout),
                }).await;
                return;
            }
            command = commands.recv() => {
                match command {
                    Some(PeerCommand::RequestPiece { piece, chunks_per_piece }) => {
                        for chunk in 0..chunks_per_piece {
                            if piece < request_floor.load(Ordering::Relaxed) {
                                break;
                            }
                            if let Err(error) = session.send(&chunk_request(piece as u32, chunk)).await {
                                let reason = PeerLossReason::write(&error);
                                let _ = events.send(PeerEvent::Lost { peer_id, addr, reason }).await;
                                return;
                            }
                        }
                    }
                    Some(PeerCommand::Send(msg)) => {
                        if let Err(error) = session.send(&msg).await {
                            let reason = PeerLossReason::write(&error);
                            let _ = events.send(PeerEvent::Lost { peer_id, addr, reason }).await;
                            return;
                        }
                        stats.observe_sent(&msg);
                    }
                    Some(PeerCommand::LiveHave(piece)) => {
                        let frame = ace_wire::live_codec::live_have_frame(piece);
                        if let Err(error) = session.send_frame(&frame).await {
                            let reason = PeerLossReason::write(&error);
                            let _ = events.send(PeerEvent::Lost { peer_id, addr, reason }).await;
                            return;
                        }
                    }
                    Some(PeerCommand::Stop) | None => return,
                }
            }
            message = session.read_message() => {
                match message {
                    Ok(msg) => {
                        idle.as_mut().reset(tokio::time::Instant::now() + PEER_IDLE_TIMEOUT);
                        // Relaxed atomics on this peer's own entry: no lookup, lock or
                        // allocation, and no work for the single pool actor.
                        stats.observe_received(&msg);
                        if events.send(PeerEvent::Message { peer_id, addr, msg }).await.is_err() {
                            return;
                        }
                    }
                    Err(error) => {
                        let reason = PeerLossReason::read(&error);
                        let _ = events.send(PeerEvent::Lost { peer_id, addr, reason }).await;
                        return;
                    }
                }
            }
        }
    }
}

// Bound the entire handshake/window exchange, not just TCP establishment: a silent
// preferred source must not monopolize a reconnect batch for the peer I/O timeout.
#[cfg(test)]
pub(super) async fn connect_upstream(addr: SocketAddrV4, infohash: [u8; 20]) -> PeerConnectAttempt {
    connect_upstream_with_policy(addr, infohash, crate::peer_policy::PeerPolicy::default()).await
}

pub(super) async fn connect_upstream_with_policy(
    addr: SocketAddrV4,
    infohash: [u8; 20],
    policy: crate::peer_policy::PeerPolicy,
) -> PeerConnectAttempt {
    let mut progress = PeerConnectProgress::new();
    let result = match tokio::time::timeout(
        CONNECT_TIMEOUT,
        connect_upstream_inner(addr, infohash, &mut progress, &policy),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            progress.reply_timeout();
            Err(PeerConnectStage::TotalTimeout)
        }
    };
    let timing = progress.finish();
    let outcome = match &result {
        Ok(_) => "connected",
        Err(PeerConnectStage::PolicyDenied) => "policy_denied",
        Err(PeerConnectStage::Tcp) => "tcp",
        Err(PeerConnectStage::Handshake) => "handshake",
        Err(PeerConnectStage::Window) => "window",
        Err(PeerConnectStage::TotalTimeout) => "total_timeout",
    };
    crate::alog!(
        "[ace] upstream attempt: result={outcome} {}",
        timing.summary()
    );
    match result {
        Ok(upstream) => PeerConnectAttempt::Connected(upstream, timing),
        Err(stage) => PeerConnectAttempt::Failed(PeerConnectFailure {
            addr,
            stage,
            timing,
        }),
    }
}

async fn connect_upstream_inner(
    addr: SocketAddrV4,
    infohash: [u8; 20],
    progress: &mut PeerConnectProgress,
    policy: &crate::peer_policy::PeerPolicy,
) -> Result<ConnectedUpstream, PeerConnectStage> {
    crate::alog!("[ace] discovery stage=tcp-attempt");
    let mut session = match tokio::time::timeout(
        CONNECT_TIMEOUT,
        policy.dial_with(addr, crate::proxy::connect_peer),
    )
    .await
    {
        Ok(Ok(session)) => session,
        Ok(Err(crate::peer_policy::PeerDialError::Denied)) => {
            return Err(PeerConnectStage::PolicyDenied)
        }
        Ok(Err(crate::peer_policy::PeerDialError::Transport(_))) | Err(_) => {
            return Err(PeerConnectStage::Tcp);
        }
    };
    progress.advance(ConnectPhase::HandshakeSend);
    crate::alog!("[ace] discovery stage=tcp-connected");
    match session
        .perform_handshake_with_progress_observer(infohash, random_peer_id(), |event| {
            progress.observe_handshake(event);
        })
        .await
    {
        Ok(_) => progress.finish_handshake(BasicReplyCause::Valid),
        Err(error) => {
            progress.finish_handshake(BasicReplyCause::from_error(&error));
            return Err(PeerConnectStage::Handshake);
        }
    }
    progress.advance(ConnectPhase::Window);
    crate::alog!("[ace] discovery stage=bt-handshake");
    let Some((window, yourip, unchoked, client)) = read_peer_window(&mut session).await else {
        return Err(PeerConnectStage::Window);
    };
    // Connection history for `OUTPACE_PROXY_MODE=fallback`; a no-op otherwise.
    crate::proxy::note_live_peer_connected(&infohash);
    Ok(ConnectedUpstream {
        session,
        addr,
        window,
        unchoked,
        yourip,
        client,
    })
}

pub(super) fn pool_refill_candidates(
    peers: &[SocketAddrV4],
    active: &HashSet<SocketAddrV4>,
) -> Vec<SocketAddrV4> {
    peers
        .iter()
        .copied()
        .filter(|addr| !active.contains(addr))
        .collect()
}

pub(super) fn background_discovery_options() -> DiscoveryOptions {
    DiscoveryOptions {
        peer_target: BACKGROUND_DISCOVERY_PEER_TARGET,
        dht_budget: BACKGROUND_DISCOVERY_BUDGET,
    }
}

pub(super) struct InitialConnects {
    pub(super) tasks: tokio::task::JoinSet<PeerConnectAttempt>,
    pub(super) pending: HashMap<tokio::task::Id, (SocketAddrV4, Instant)>,
}

/// Remember addresses `learn` adds. Peers already in the table, including ones
/// whose cooldown expires during this round, stay out of `dialable`.
fn admit_new_referrals(
    candidates: &mut SessionCandidates,
    dialable: &mut HashSet<SocketAddrV4>,
    learn: impl FnOnce(&mut SessionCandidates),
) {
    let known: HashSet<SocketAddrV4> = candidates.all().into_iter().collect();
    learn(candidates);
    for addr in candidates.all() {
        if !known.contains(&addr) {
            dialable.insert(addr);
        }
    }
}

/// Connect eligible peers concurrently, admitting discovery updates into spare slots.
/// Finish an exploration cohort before retrying more explored peers, so fast but
/// unproductive sources cannot repeatedly cancel an untouched alternative. Each address
/// is attempted at most once per round; failed attempts retain their normal cooldown.
#[cfg(test)]
pub(super) async fn connect_pool(
    infohash: [u8; 20],
    candidates: &mut SessionCandidates,
    live_recovery: LiveRecoveryConfig,
    discovery: &mut Option<DiscoveryRun>,
    resume: Option<ResumeCursor>,
) -> Vec<ConnectedUpstream> {
    let identity = resume.map(|_| Identity::generate());
    connect_pool_with_cancel(
        infohash,
        candidates,
        live_recovery,
        discovery,
        resume.zip(identity.as_ref()),
        None,
    )
    .await
    .0
}

pub(super) async fn connect_pool_with_cancel(
    infohash: [u8; 20],
    candidates: &mut SessionCandidates,
    live_recovery: LiveRecoveryConfig,
    discovery: &mut Option<DiscoveryRun>,
    reconnect: Option<(ResumeCursor, &Identity)>,
    output: Option<&mpsc::Sender<LiveOutput>>,
) -> (Vec<ConnectedUpstream>, Option<InitialConnects>) {
    let can_corroborate = reconnect.is_none() && output.is_some();
    let consumer_closed = || async {
        match output {
            Some(output) => output.closed().await,
            None => std::future::pending().await,
        }
    };
    let mut attempted = HashSet::new();
    let mut stats = PeerConnectStats::default();
    // Cooled peers that become eligible while a stale socket is read stay out of
    // this round, so the session can rediscover before retrying them. Referrals
    // learned during the round are dialed here, before that rediscovery.
    let mut dialable: HashSet<SocketAddrV4> =
        candidates.eligible(Instant::now()).into_iter().collect();
    loop {
        if output.is_some_and(mpsc::Sender::is_closed) {
            return (Vec::new(), None);
        }
        admit_new_referrals(candidates, &mut dialable, |candidates| {
            drain_discovery(discovery, candidates);
        });
        let Some(cohort) = candidates
            .eligible(Instant::now())
            .into_iter()
            .find(|addr| dialable.contains(addr) && !attempted.contains(addr))
            .map(|addr| candidates.explorations(addr))
        else {
            break;
        };
        let mut set = tokio::task::JoinSet::new();
        let mut pending = HashMap::new();
        let mut gossip: Option<tokio::task::JoinSet<SessionCandidates>> = None;
        let mut connected: Vec<ConnectedUpstream> = Vec::new();
        let mut deadline = None;
        let mut canceled = false;
        loop {
            admit_new_referrals(candidates, &mut dialable, |candidates| {
                drain_discovery(discovery, candidates);
            });
            // New referrals may join this cohort. Already pending attempts keep
            // their slot and are never restarted by a discovery update. A peer
            // that was already known but cooling is left for the next round.
            // Within one exploration count, sources are dialed first. A source
            // does not skip a less-explored peer: that is what lets a fast
            // unproductive source starve an untouched alternative.
            let mut wave: Vec<SocketAddrV4> = candidates
                .eligible(Instant::now())
                .into_iter()
                .filter(|addr| dialable.contains(addr))
                .collect();
            wave.sort_by_key(|addr| {
                (
                    match candidates.kind(*addr) {
                        CandidateKind::Source => 0u8,
                        CandidateKind::Pex => 1,
                        CandidateKind::Discovered => 2,
                    },
                    candidates.explorations(*addr),
                )
            });
            for addr in wave {
                // A stale read keeps its own budget and does not occupy a dial slot,
                // so the next peer in this cohort is not stuck behind that read.
                if set.len() + connected.len() >= live_recovery.max_parallel_connect {
                    break;
                }
                if candidates.explorations(addr) <= cohort && attempted.insert(addr) {
                    let attempt =
                        connect_upstream_with_policy(addr, infohash, candidates.policy().clone());
                    #[cfg(test)]
                    let lifetime = worker_ownership::lifetime_probe::capture_connect();
                    #[cfg(test)]
                    let task = set.spawn(async move {
                        let _lifetime = lifetime;
                        attempt.await
                    });
                    #[cfg(not(test))]
                    let task = set.spawn(attempt);
                    if can_corroborate {
                        pending.insert(task.id(), (addr, Instant::now() + CONNECT_TIMEOUT));
                    }
                }
            }
            let harvesting = gossip.as_ref().is_some_and(|jobs| !jobs.is_empty());
            if connected.len() >= live_recovery.max_active_upstreams
                || (set.is_empty() && !harvesting)
            {
                break;
            }
            tokio::select! {
                _ = consumer_closed() => { canceled = true; break; },
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => break,
                peer = next_discovery_peer(discovery), if discovery.is_some() => {
                    if let Some(peer) = peer {
                        admit_new_referrals(candidates, &mut dialable, |candidates| {
                            candidates.learn(peer, CandidateKind::Discovered);
                        });
                    }
                }
                learned = async { gossip.as_mut().expect("enabled gossip").join_next().await }, if harvesting => {
                    if let Some(Ok(learned)) = learned {
                        admit_new_referrals(candidates, &mut dialable, |candidates| {
                            candidates.learn_gossip(learned);
                        });
                    }
                }
                joined = set.join_next_with_id(), if !set.is_empty() => {
                    match joined {
                        Some(Ok((id, PeerConnectAttempt::Connected(candidate, timing)))) => {
                            pending.remove(&id);
                            stats.record_connected(timing);
                            if let Some((cursor, identity)) = reconnect.filter(|(cursor, _)| {
                                !cursor.window_can_resume(&candidate.window)
                            }) {
                                crate::alog!(
                                    "[ace] {}: advertised window min={} max={} below resume floor {}; harvesting gossip only",
                                    candidates.policy().log_endpoint(candidate.addr),
                                    candidate.window.min_piece,
                                    candidate.window.max_piece,
                                    cursor.floor()
                                );
                                candidates.explored(candidate.addr);
                                candidates.failed(candidate.addr, Instant::now());
                                // Keep this socket within the transport budget, outside the
                                // media set and its selection deadline.
                                gossip.get_or_insert_with(tokio::task::JoinSet::new).spawn(stale_gossip_job_with_policy(
                                    candidate,
                                    identity,
                                    tokio::time::Instant::now() + STALE_GOSSIP_BUDGET,
                                    candidates.policy(),
                                ));
                                continue;
                            }
                            connected.push(candidate);
                            deadline.get_or_insert_with(|| {
                                tokio::time::Instant::now() + UPSTREAM_SELECTION_GRACE
                            });
                        }
                        Some(Ok((id, PeerConnectAttempt::Failed(failure)))) => {
                            pending.remove(&id);
                            candidates.explored(failure.addr);
                            candidates.failed(failure.addr, Instant::now());
                            stats.record_failure(failure);
                        }
                        Some(Err(error)) => {
                            pending.remove(&error.id());
                            stats.record_task_failure();
                        }
                        None => break,
                    }
                }
            }
        }
        let initial_connects = if can_corroborate
            && !canceled
            && connected.len() == 1
            && !set.is_empty()
            && output.is_some_and(|tx| !tx.is_closed())
        {
            Some(InitialConnects {
                tasks: set,
                pending,
            })
        } else {
            // Join unused attempts before returning or starting another cohort.
            set.shutdown().await;
            None
        };
        if canceled {
            if let Some(jobs) = &mut gossip {
                jobs.shutdown().await;
            }
            return (Vec::new(), None);
        }
        if connected.is_empty() {
            if let Some(jobs) = &mut gossip {
                tokio::select! {
                    _ = consumer_closed() => {
                        jobs.shutdown().await;
                        return (Vec::new(), None);
                    }
                    _ = harvest_stale_gossip(jobs, candidates) => {}
                }
            }
            continue;
        }
        if let Some(jobs) = &mut gossip {
            tokio::select! {
                _ = consumer_closed() => {
                    jobs.shutdown().await;
                    return (Vec::new(), None);
                }
                _ = harvest_stale_gossip(jobs, candidates) => {}
            }
        }
        connected.sort_by(|a, b| {
            if prefer_window(&a.window, &b.window) {
                std::cmp::Ordering::Less
            } else if prefer_window(&b.window, &a.window) {
                std::cmp::Ordering::Greater
            } else {
                a.addr.cmp(&b.addr)
            }
        });
        connected.truncate(live_recovery.max_active_upstreams);
        if stats.has_observations() {
            crate::alog!("[ace] initial upstream selection: {}", stats.summary());
        }
        return (connected, initial_connects);
    }
    if stats.has_observations() {
        crate::alog!("[ace] no usable upstreams: {}", stats.summary());
    }
    (Vec::new(), None)
}

#[cfg(test)]
mod idle_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn silent_peer_times_out_despite_outgoing_live_have() {
        let (client, server) = tokio::io::duplex(4096);
        let _server = server;
        let session = PeerSession::new(client);
        let (commands, rx) = mpsc::channel(16);
        let (events, mut event_rx) = mpsc::channel(16);
        let floor = Arc::new(AtomicU64::new(0));
        let addr: SocketAddrV4 = "127.0.0.1:1".parse().unwrap();
        let worker = tokio::spawn(peer_worker(1, addr, session, rx, events, floor));

        let mut lost = None;
        for _ in 0..160 {
            let _ = commands.send(PeerCommand::LiveHave(1)).await;
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if let Ok(event) = event_rx.try_recv() {
                lost = Some(event);
                break;
            }
        }
        drop(commands);
        worker.abort();
        let _ = worker.await;
        assert!(
            matches!(
                lost,
                Some(PeerEvent::Lost {
                    reason: PeerLossReason::Read(PeerLossCause::Timeout),
                    ..
                })
            ),
            "expected idle timeout despite outgoing LiveHave, got {lost:?}"
        );
    }
}
