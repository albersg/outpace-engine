//! Production live follower: [`follow_live`] accepts [`LiveSessionInputs`] and emits
//! authenticated, contiguous media as [`LiveOutput`], including discontinuity markers.
mod worker_ownership;
use worker_ownership::{WorkerAdmission, WorkerOwnership, WorkerPermit};
mod output_clock;
use output_clock::{EffectiveInstant, FirstOutput, OutputBudget, OutputBudgetClock};
mod observation;
mod options;
mod peer_stats;
mod piece_window;
#[cfg(any(test, feature = "test-support"))]
pub use peer_stats::SyntheticPeer;
pub use peer_stats::{
    PeerChange, PeerChanges, PeerClient, PeerDirection, PeerSnapshot, PeerSource, PeerTable,
    PEER_JOURNAL_CAPACITY,
};
use peer_stats::{PeerFacts, PeerStats, PeerStatsEntry};
pub use piece_window::{
    PieceCounts, PieceState, PieceWindow, PieceWindowCell, PIECE_WINDOW_MAX, PIECE_WINDOW_TRAIL,
};

#[cfg(test)]
pub(crate) use continuity::ResumeCursor;
pub use observation::{LiveCounters, LiveObserver, LivePosition, RecoveryEvent};
pub use options::{
    LiveRecoveryOptions, MAX_LIVE_RECOVERY_ACTIVE_UPSTREAMS, MAX_LIVE_RECOVERY_PARALLEL_CONNECT,
    MAX_LIVE_RECOVERY_PIECE_ADVANCE, MAX_LIVE_RECOVERY_REASM_PIECES_AHEAD,
};

/// Contiguous authenticated media with an optional gap immediately before it.
pub struct LiveOutput {
    pub bytes: bytes::Bytes,
    pub discontinuity: bool,
}

/// Engine-configured store construction, including cache backend and fallback policy.
pub type StoreFactory = std::sync::Arc<dyn Fn([u8; 20]) -> crate::store::PieceStore + Send + Sync>;

use crate::discover::{DiscoveryOptions, MAX_DISCOVERY_PEERS};
use crate::listen::SeedRegistry;
use crate::reachability::MonitorReceiver;
#[cfg(test)]
use crate::scheduler::PeerAssignment;
use crate::scheduler::{ActivePeers, Scheduler};
use crate::store::PieceStore;
use crate::types::StreamInfo;
#[cfg(test)]
use crate::types::StreamMetadata;
use ace_peer::session::PeerSession;
#[cfg(test)]
use ace_wire::extended::NodeFields;
use ace_wire::extended::{
    ExtendedHandshake, LivePosition as WireLivePosition, OutgoingExtendedHandshake,
};
use ace_wire::handshake::random_peer_id;
use ace_wire::identity::Identity;
use ace_wire::live::LiveWindow;
use ace_wire::live_codec::LiveChunk;
#[cfg(test)]
use ace_wire::live_codec::{build_piece, chunk_request};
use ace_wire::message::PeerMessage;
use ace_wire::reassembly::PieceReassembler;
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::net::{IpAddr, SocketAddrV4};

use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Maximum time to read referrals from a stale socket.
const STALE_GOSSIP_BUDGET: Duration = Duration::from_millis(750);

struct OwnedTask(tokio::task::JoinHandle<()>);
impl Drop for OwnedTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

mod discovery;
pub use discovery::{DiscoveryRun, PeerDiscovery};

#[cfg(test)]
fn completed_discovery<F, Fut>(factory: F) -> PeerDiscovery
where
    F: Fn(DiscoveryOptions) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Vec<SocketAddrV4>> + Send + 'static,
{
    Arc::new(move |options, sender| {
        let future = factory(options);
        Box::pin(async move {
            for peer in future.await {
                if sender.send(peer).await.is_err() {
                    return;
                }
            }
        })
    })
}

fn drain_discovery(run: &mut Option<DiscoveryRun>, candidates: &mut SessionCandidates) {
    let Some(discovery) = run.as_mut() else {
        return;
    };
    loop {
        match discovery.receiver.try_recv() {
            Ok(peer) => {
                candidates.learn(peer, CandidateKind::Discovered);
            }
            Err(mpsc::error::TryRecvError::Empty) => return,
            // The terminal async poll owns the worker join; a closed channel alone
            // does not mean that the producer's resources have been destroyed.
            Err(mpsc::error::TryRecvError::Disconnected) => return,
        }
    }
}
async fn next_discovery_peer(run: &mut Option<DiscoveryRun>) -> Option<SocketAddrV4> {
    let Some(discovery) = run.as_mut() else {
        return std::future::pending().await;
    };
    let peer = discovery.next_candidate().await;
    if peer.is_none() {
        *run = None;
    }
    peer
}

/// Briefly collect other near-complete candidates after the first live handshake.
const UPSTREAM_SELECTION_GRACE: Duration = Duration::from_millis(250);
/// Process gossip and prefetch while withholding output from an uncorroborated first window.
const LIVE_START_CORROBORATION: Duration = Duration::from_secs(1);

const BACKGROUND_DISCOVERY_BUDGET: Duration = Duration::from_secs(8);
const BACKGROUND_DISCOVERY_PEER_TARGET: usize = 64;

/// Storage, recovery and optional observations for one production session.
#[derive(Clone)]
pub struct LiveSeedOptions {
    pub peer_policy: crate::peer_policy::PeerPolicy,
    pub metrics: Option<Arc<dyn LiveObserver>>,
    pub registry: SeedRegistry,
    pub store_factory: StoreFactory,
    pub enabled: bool,
    pub prefetch_pieces: u64,
    /// Leave out stretches the emitter sent before (#826).
    pub skip_repeats: bool,
    pub live_recovery: LiveRecoveryOptions,
    pub warm_peers: WarmPeerCache,
}
type SeedConfig = LiveSeedOptions;
type LiveRecoveryConfig = LiveRecoveryOptions;

mod connect_diagnostics;
use connect_diagnostics::{ConnectPhase, PeerConnectProgress, PeerConnectStats, PeerConnectTiming};

mod peer;
#[cfg(test)]
use peer::prefer_window;
use peer::{
    background_discovery_options, connect_pool_with_cancel, connect_upstream_with_policy,
    peer_worker_with_stats, pool_refill_candidates, InitialConnects,
};
#[cfg(test)]
use peer::{connect_pool, connect_upstream, peer_worker};
mod continuity;
#[cfg(test)]
use continuity::prefetch_start;
mod pool;
use pool::follow_peer_pool_with_discovery;
#[cfg(test)]
use pool::FollowPoolFixture;
#[cfg(test)]
use pool::{activate_upstream_peer, recovery_channel_capacities, ActivationInputs};
mod pool_support;
#[cfg(test)]
use pool_support::spawn_learned_connects;
use pool_support::*;
use pool_support::{
    advance_pool_requests, drop_peer_runtime, finish_candidate_connect, harvest_stale_gossip,
    observe_live_window, publish_live_stats, retransmit_stalled_requests, spawn_candidate_connects,
};
#[cfg(test)]
use pool_support::{ready_buffer_snapshot, shutdown_peer_runtimes};
mod support;
#[cfg(test)]
use support::{
    advance_head_from_window, pool_progress_budget, schedule_piece_assignments,
    stale_upstream_budget,
};
use support::{
    parse_peer_window, read_peer_window, read_window_max, should_refresh_stale_deadline,
};
pub(crate) mod inbound;

mod reconnect;
mod solo;
use reconnect::{referral_allowed, CandidateKind, SessionCandidates};
pub(crate) mod warm_peers;
pub use warm_peers::{restore_hints, saved_hints, WarmPeerCache};
pub(super) struct ConnectedUpstream {
    pub(super) session: PeerSession<TcpStream>,
    pub(super) addr: SocketAddrV4,
    pub(super) window: WireLivePosition,
    /// Latest Choke/Unchoke state consumed before the initial window on this connection.
    pub(super) unchoked: bool,
    /// The public IP this peer echoed to us in `yourip`, if any — harvested for reachability
    /// observability (issue #22) when this upstream is activated.
    pub(super) yourip: Option<IpAddr>,
    /// Client fields of the peer's extended handshake, for per-peer statistics (#700).
    pub(super) client: PeerClient,
}

pub(super) enum PeerConnectAttempt {
    Connected(ConnectedUpstream, PeerConnectTiming),
    Failed(PeerConnectFailure),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PeerConnectFailure {
    pub(super) addr: SocketAddrV4,
    pub(super) stage: PeerConnectStage,
    pub(super) timing: PeerConnectTiming,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerConnectStage {
    PolicyDenied,
    Tcp,
    Handshake,
    Window,
    TotalTimeout,
}

#[derive(Debug)]
pub(super) enum PeerCommand {
    RequestPiece {
        piece: u64,
        chunks_per_piece: u16,
    },
    /// Request only the still-missing chunks of a partially received piece (retries and
    /// cursor hedges), avoiding redundant re-download of chunks already in `PieceReassembler`.
    RequestChunks {
        piece: u64,
        chunks: Vec<u16>,
    },
    Send(PeerMessage),
    /// Announce a newly stored live piece (Acestream id=4), encoded by the worker on the
    /// stack so the per-peer fan-out allocates nothing.
    LiveHave(u32),
    Stop,
}

/// Classification of the `PeerError` that ended a peer session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerLossCause {
    Closed,
    Timeout,
    Io(std::io::ErrorKind),
    Wire,
    Protocol,
    InfohashMismatch,
}

impl PeerLossCause {
    fn of(error: &ace_peer::PeerError) -> Self {
        match error {
            ace_peer::PeerError::Closed => Self::Closed,
            ace_peer::PeerError::Timeout => Self::Timeout,
            ace_peer::PeerError::Io(error) => Self::Io(error.kind()),
            ace_peer::PeerError::Wire(_) => Self::Wire,
            ace_peer::PeerError::Protocol(_) => Self::Protocol,
            ace_peer::PeerError::InfohashMismatch => Self::InfohashMismatch,
        }
    }
}

impl std::fmt::Display for PeerLossCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("closed"),
            Self::Timeout => f.write_str("timeout"),
            Self::Io(kind) => write!(f, "io({kind:?})"),
            Self::Wire => f.write_str("wire"),
            Self::Protocol => f.write_str("protocol"),
            Self::InfohashMismatch => f.write_str("infohash_mismatch"),
        }
    }
}

/// Why a peer session ended: the failing phase plus the error classification, or a
/// loss synthesized from a worker that exited or was aborted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerLossReason {
    Read(PeerLossCause),
    Write(PeerLossCause),
    WorkerClosed,
    /// The pool disconnected a peer itself after a failed source-signature fetch.
    SignatureRejected,
}

impl PeerLossReason {
    pub(super) fn read(error: &ace_peer::PeerError) -> Self {
        Self::Read(PeerLossCause::of(error))
    }

    pub(super) fn write(error: &ace_peer::PeerError) -> Self {
        Self::Write(PeerLossCause::of(error))
    }
}

impl std::fmt::Display for PeerLossReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(cause) => write!(f, "read/{cause}"),
            Self::Write(cause) => write!(f, "write/{cause}"),
            Self::WorkerClosed => f.write_str("worker_closed"),
            Self::SignatureRejected => f.write_str("signature_rejected"),
        }
    }
}

#[derive(Debug)]
pub(super) enum PeerEvent {
    Message {
        peer_id: u64,
        addr: SocketAddrV4,
        msg: PeerMessage,
    },
    Lost {
        peer_id: u64,
        addr: SocketAddrV4,
        reason: PeerLossReason,
    },
}

impl PeerEvent {
    pub(super) fn is_current(&self, peers: &BTreeMap<u64, PeerRuntime>) -> bool {
        let (peer_id, addr) = match self {
            Self::Message { peer_id, addr, .. } | Self::Lost { peer_id, addr, .. } => {
                (peer_id, addr)
            }
        };
        peers.get(peer_id).is_some_and(|peer| peer.addr == *addr)
    }
}

pub(super) struct PeerRuntime {
    pub(super) addr: SocketAddrV4,
    pub(super) min_piece: u64,
    pub(super) max_piece: u64,
    pub(super) unchoked_peer: bool,
    pub(super) produced_output: bool,
    pub(super) seen_ids: HashSet<u8>,
    /// Per-peer statistics; dropping the runtime removes the peer from its table (#700).
    pub(super) stats: PeerStatsEntry,
    pub(super) commands: mpsc::Sender<PeerCommand>,
    pub(super) worker: tokio::task::JoinHandle<()>,
}

struct SessionPeerCount(Arc<AtomicU32>);
impl Drop for SessionPeerCount {
    fn drop(&mut self) {
        self.0.store(0, Ordering::Relaxed);
    }
}

impl Drop for PeerRuntime {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

/// Follow the live edge from a peer, pushing contiguous TS. Races a fresh connection on
/// peer loss and refreshes discovery when the current peer set is exhausted; ends when the
/// consumer drops.
/// Inputs owned by one production follower session.
pub struct LiveSessionInputs {
    pub info: StreamInfo,
    pub peers: Vec<SocketAddrV4>,
    pub identity: Arc<Identity>,
    pub output: mpsc::Sender<LiveOutput>,
    pub counters: LiveCounters,
    pub seed: LiveSeedOptions,
    pub discovery: PeerDiscovery,
    pub reachability: Option<MonitorReceiver>,
    pub initial_run: Option<DiscoveryRun>,
}

/// Follow authenticated live media, owning discovery, upstream workers and the producer lease.
pub async fn follow_live(session: LiveSessionInputs) {
    follow_live_session_with_run(session).await;
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) async fn follow_live_session(
    info: StreamInfo,
    peers: Vec<SocketAddrV4>,
    identity: Arc<Identity>,
    tx: mpsc::Sender<LiveOutput>,
    peer_count: Arc<AtomicU32>,
    downloaded: Arc<AtomicU64>,
    uploaded: Arc<AtomicU64>,
    peers_served: Arc<AtomicU32>,
    seed: SeedConfig,
    discovery: PeerDiscovery,
    reachability: Option<MonitorReceiver>,
) {
    follow_live_session_with_run(LiveSessionInputs {
        info,
        peers,
        identity,
        output: tx,
        counters: LiveCounters {
            peers: peer_count,
            downloaded,
            uploaded,
            peers_served,
        },
        seed,
        discovery,
        reachability,
        initial_run: None,
    })
    .await;
}

// Catch a polling panic while its enclosing owner still retains descendant handles.
// No new task, allocation or dependency is needed for this unwind boundary.
async fn catch_owned_panic<F: Future>(
    future: F,
) -> Result<F::Output, Box<dyn std::any::Any + Send>> {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(std::task::Poll::Ready(result)) => std::task::Poll::Ready(Ok(result)),
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Err(panic) => std::task::Poll::Ready(Err(panic)),
        }
    })
    .await
}

async fn follow_live_session_with_run(mut session: LiveSessionInputs) {
    let mut discovery = session.initial_run.take();
    let result = catch_owned_panic(follow_live_session_inner(session, &mut discovery)).await;
    if let Some(run) = discovery.as_mut() {
        run.shutdown().await;
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

async fn follow_live_session_inner(
    session: LiveSessionInputs,
    rediscovery: &mut Option<DiscoveryRun>,
) {
    let LiveSessionInputs {
        info,
        peers,
        identity,
        output: tx,
        counters,
        seed,
        discovery,
        reachability,
        initial_run: _,
    } = session;
    let LiveCounters {
        peers: peer_count,
        downloaded,
        uploaded,
        peers_served,
    } = counters;
    let mut seed = seed;
    let (peers, reachability) = if seed.peer_policy.is_private() {
        // No inherited public discovery/cache may influence this private session.
        // The provider must also avoid constructing public work before this entrypoint.
        if let Some(run) = rediscovery.as_mut() {
            run.shutdown().await;
        }
        rediscovery.take();
        seed.warm_peers = WarmPeerCache::memory();
        (seed.peer_policy.endpoints(), None)
    } else {
        (peers, reachability)
    };
    let _stats_guard = LiveStatsGuard(seed.metrics.clone());
    let _peer_count_guard = SessionPeerCount(peer_count.clone());
    let _warm_flush = WarmFlush(seed.warm_peers.clone());
    let chunks_per_piece = info.chunks_per_piece();
    let mut candidates = SessionCandidates::with_policy(seed.peer_policy.clone());
    for addr in peers {
        candidates.learn(addr, CandidateKind::Discovered);
    }
    for (addr, kind) in seed.warm_peers.hints(&info.infohash) {
        candidates.learn_warm(addr, kind);
    }
    let mut continuity: Option<Continuity> = None;
    let mut last_sparse_rediscovery_output = 0;
    let mut last_underfilled_discovery_output = None;
    // One owned discovery attempt can finish while learned candidates are retried.
    // Acquire the leech producer lease once for the whole session. `store` is created here and
    // reused across every reconnect (preserving buffered pieces, exactly like the old idempotent
    // `get_or_create`); `seed_lease` lives for the entire `follow_live` body and drops on return
    // (including any early return), evicting the registry entry once no producer holds it.
    let store_factory = &seed.store_factory;
    let (store, seed_lease) = seed
        .registry
        .lease_store(info.infohash, || store_factory(info.infohash));
    if let (Some(metrics), Some(slot)) = (&seed.metrics, seed_lease.slots().first()) {
        metrics.seed_leased(slot.clone());
    }
    loop {
        if tx.is_closed() {
            return;
        }
        if let Some(c) = &mut continuity {
            if !pool::actor::drain_retained(
                c,
                &mut candidates,
                &info,
                &seed,
                &store,
                &downloaded,
                &tx,
            )
            .await
            {
                return;
            }
        }
        drain_discovery(rediscovery, &mut candidates);
        candidates.shorten_backoffs(Instant::now());
        // With no pool left, a choked peer's cooldown has no alternative to wait for once
        // nothing else is ready to dial: lift it, as refill does inside a pool.
        if candidates.eligible(Instant::now()).is_empty() {
            candidates.release_choked_holds(Instant::now());
        }
        let ready = candidates.eligible(Instant::now());
        let known_before_round: HashSet<SocketAddrV4> = candidates.all().into_iter().collect();
        let (sources, pex) = candidates.learned_counts();
        crate::alog!(
            "[ace] reconnect candidates: eligible={} learned_source={sources} learned_pex={pex}",
            ready.len()
        );
        let reconnect = continuity
            .as_ref()
            .map(|c| (c.resume_cursor(), identity.as_ref()));
        let (upstreams, mut initial_connects) = connect_pool_with_cancel(
            info.infohash,
            &mut candidates,
            seed.live_recovery,
            rediscovery,
            reconnect,
            Some(&tx),
        )
        .await;
        if tx.is_closed() {
            if let Some(connects) = &mut initial_connects {
                connects.tasks.shutdown().await;
            }
            return;
        }
        if upstreams.is_empty() {
            peer_count.store(0, Ordering::Relaxed);
            // A referral learned during this round can be dialed before rediscovery.
            // A peer that was already known, and only left cooldown while a stale
            // socket was read, stays on the rediscovery path.
            let newly_ready = candidates.eligible(Instant::now());
            if newly_ready
                .iter()
                .any(|addr| !known_before_round.contains(addr))
            {
                continue;
            }
            // A failed round leaves its candidates backing off; a choked peer's hold must not
            // outlast them when it is all that is left.
            if newly_ready.is_empty() {
                candidates.release_choked_holds(Instant::now());
            }
            candidates.shorten_backoffs(Instant::now());
            let delay = candidates
                .retry_delay(Instant::now())
                .max(Duration::from_millis(50));
            if ready.is_empty() && !candidates.all().is_empty() {
                // Keep cooling histories; a genuinely new batch can wake the retry earlier.
                tokio::select! {
                    _=tx.closed()=>return,
                    _=tokio::time::sleep(delay)=>{},
                    peer=next_discovery_peer(rediscovery), if rediscovery.is_some()=> {
                        if let Some(peer)=peer {candidates.learn(peer,CandidateKind::Discovered);}
                    }
                }
                continue;
            }
            if rediscovery.is_none() && !seed.peer_policy.is_private() {
                let options = if candidates.learned_counts() == (0, 0) {
                    background_discovery_options()
                } else {
                    DiscoveryOptions::default()
                };
                crate::alog!(
                    "[ace] failed-round rediscovery: target={} dht_budget={:?}",
                    options.peer_target,
                    options.dht_budget
                );
                *rediscovery = Some(DiscoveryRun::start(&discovery, options));
            }
            tokio::select! {
                _=tx.closed()=>return,
                _=tokio::time::sleep(delay)=>{},
                peer=next_discovery_peer(rediscovery)=> {
                    if let Some(peer)=peer {candidates.learn(peer,CandidateKind::Discovered);}
                }
            }
            continue;
        }
        let windows = upstreams
            .iter()
            .map(|u| {
                format!(
                    "{}:{}..{}",
                    seed.peer_policy.log_endpoint(u.addr),
                    u.window.min_piece,
                    u.window.max_piece
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let active_addrs: HashSet<SocketAddrV4> = upstreams.iter().map(|u| u.addr).collect();
        let refill_cohort =
            candidates.exploration_cohort(Instant::now(), &active_addrs, &HashSet::new());
        let refill_candidates = pool_refill_candidates(
            &candidates
                .eligible_discovered(Instant::now())
                .into_iter()
                .filter(|addr| Some(candidates.explorations(*addr)) == refill_cohort)
                .collect::<Vec<_>>(),
            &active_addrs,
        );
        let known_refill_peers = candidates.all();
        crate::alog!(
            "[ace] connected + handshaked upstream pool ({} peer(s)): {windows}",
            upstreams.len()
        );
        peer_count.store(upstreams.len() as u32, Ordering::Relaxed);
        // The pool owns cancellation and joins. Dropping it from an outer select
        // would bypass its asynchronous worker finalization.
        let end = follow_peer_pool_with_discovery(
            upstreams,
            pool::PoolContext {
                info: &info,
                identity: &identity,
                chunks_per_piece,
                tx: &tx,
                downloaded: &downloaded,
                uploaded: &uploaded,
                peers_served: &peers_served,
                seed: &seed,
                store: &store,
                continuity: &mut continuity,
                initial_connects,
                refill_candidates,
                known_refill_peers,
                discovery: discovery.clone(),
                candidates: &mut candidates,
                peer_count: &peer_count,
                reachability: reachability.as_ref(),
                discovery_run: rediscovery,
                underfilled_discovery_output: &mut last_underfilled_discovery_output,
            },
        )
        .await;
        match end {
            FollowEnd::ConsumerGone => return,
            FollowEnd::PeerLost(lost) => {
                peer_count.store(0, Ordering::Relaxed);
                crate::alog!(
                    "[ace] rebuilding upstream pool: reason=PeerLost lost={lost} learned_source={} learned_pex={}",
                    candidates.learned_counts().0,
                    candidates.learned_counts().1
                );
            }
            FollowEnd::PoolStale { stalled, lost } => {
                peer_count.store(0, Ordering::Relaxed);
                for &addr in &stalled {
                    candidates.failed(addr, Instant::now());
                }
                crate::alog!(
                    "[ace] rebuilding upstream pool: reason=PoolStale lost={lost} learned_source={} learned_pex={}",
                    candidates.learned_counts().0,
                    candidates.learned_counts().1
                );
                let output = continuity.as_ref().map_or(0, |c| c.emitted);
                // The only known peer can keep reconnecting with a valid window
                // while withholding the next piece. Let discovery wake its cooldown
                // wait once per outage. Known alternatives use the usual retry path.
                if output > last_sparse_rediscovery_output
                    && rediscovery.is_none()
                    && !seed.peer_policy.is_private()
                    && !tx.is_closed()
                    && matches!(stalled.as_slice(), [addr] if candidates.is_only_cooling(*addr, Instant::now()))
                {
                    last_sparse_rediscovery_output = output;
                    let options = background_discovery_options();
                    crate::alog!(
                        "[ace] sole-upstream rediscovery: target={} dht_budget={:?}",
                        options.peer_target,
                        options.dht_budget
                    );
                    *rediscovery = Some(DiscoveryRun::start(&discovery, options));
                }
            }
        }
    }
}

pub(super) enum FollowEnd {
    ConsumerGone,
    PeerLost(usize),
    /// Connected peers stopped producing contiguous output past the stale timeout.
    /// Both these peers and genuine drops retain session candidates with bounded cooldowns;
    /// reconnect still uses Continuity::resume/skip_to to recover an evicted gap.
    PoolStale {
        stalled: Vec<SocketAddrV4>,
        lost: usize,
    },
}

/// Piece-continuity state that must survive a peer reconnect within one `follow_live`
/// session. Recreating it fresh per connection (the pre-fix behavior) either re-emitted
/// pieces already served into the live broadcast — a duplicate splice — or left the
/// reassembler waiting forever for a piece the new peer's window had already evicted, since
/// `PieceReassembler` only ever emits strictly contiguously from its cursor. Real swarm
/// connections drop and reconnect routinely, so this was a guaranteed visible stutter on
/// every hop, not an edge case. See `docs/protocol/notes/23-reconnect-continuity.md`.
struct WarmFlush(WarmPeerCache);
impl Drop for WarmFlush {
    fn drop(&mut self) {
        self.0.request_flush();
    }
}

#[derive(Clone, Copy)]
enum PublicationStatus {
    Needed,
    Terminal(Result<crate::store::CompletePut, ()>),
}
pub(super) struct Continuity {
    workers: WorkerOwnership,
    pending_output: std::collections::VecDeque<LiveOutput>,
    pending_credit: std::collections::VecDeque<Vec<Arc<OutputCredit>>>,
    /// Piece whose prepared segments `pending_output` holds; set when a piece is taken.
    output_piece: Option<u64>,
    /// Delivery cursor: every piece before it has had all of its output sent to the
    /// source channel. Lags `reasm.next_needed()` while output is still in the actor.
    delivered: Option<u64>,
    resync_credit: continuity::CreditTrack,
    repeat_credit: continuity::CreditTrack,
    output_ceiling: Option<u64>,
    output_clock: OutputBudgetClock,
    first_output: FirstOutput,
    last_progress: EffectiveInstant,
    /// When the pool last accepted a new chunk of media (`None` before the first). It keeps the
    /// stale clock from rebuilding a pool whose new chunks arrive within the stale timeout;
    /// output alone refreshes `last_progress`, which other decisions read.
    last_chunk: Option<EffectiveInstant>,
    stats_scan: pool_support::BufferScan,
    publication: BTreeMap<u64, PublicationStatus>,
    observer: Option<Arc<dyn LiveObserver>>,
    /// Where admitted pool peers list their statistics (#700); `None` when nobody reads them.
    peer_table: Option<PeerTable>,
    /// Where the piece window is published when a reader asks for it (#705).
    piece_window: Option<PieceWindowCell>,
    has_admitted_pool: bool,
    reconnect_pool: bool,
    admitted_upstreams: u32,
    pub(super) live_recovery: LiveRecoveryConfig,
    pub(super) chunks_per_piece: u16,
    /// Pieces requested again for their missing chunks only. The time from that request to
    /// completion says nothing about how fast a peer delivers a whole piece.
    resumed_pieces: HashSet<u64>,
    pub(super) reasm: PieceReassembler,
    pub(super) resync: ace_media::mpegts::TsResync,
    /// Leaves out what the emitter sends again (#826); `None` passes it on.
    pub(super) repeats: Option<ace_media::repeat::RepeatFilter>,
    output_gate: ace_media::mpegts::KeyframeGate,
    /// The open gate, and its unreported discontinuity, from before a piece skip. It comes
    /// back if an emitter's repeat leads to where the output stopped.
    interrupted_gate: Option<(ace_media::mpegts::KeyframeGate, bool)>,
    pub(super) transport_recovery: Option<TransportRecovery>,
    discontinuity_pending: bool,
    pub(super) scheduler: Scheduler,
    pub(super) active_peers: ActivePeers,
    pub(super) received_chunks: BTreeMap<u64, HashSet<u16>>,
    /// None marks mixed producers; entries share the bounded reassembly accept window.
    pub(super) piece_producers: BTreeMap<u64, Option<SocketAddrV4>>,
    /// Pieces that failed source verification and must be refetched from one peer (#561).
    pub(super) solo: solo::SoloPieces,
    #[cfg(test)]
    pub(super) contribution_observer: Option<mpsc::UnboundedSender<(u64, SocketAddrV4)>>,
    /// When each still-outstanding piece was (re-)requested — drives per-piece retransmission
    /// independent of the whole-pool stale timer.
    requested_at: HashMap<u64, EffectiveInstant>,
    /// When a peer last delivered a new chunk of a piece, as `(piece, peer, time)`, newest last.
    /// A chunk of piece Y from a peer shows that peer is working through Y and what it has
    /// queued behind it, so those pieces are not asked of it again for one request timeout
    /// (#824). Capped, and pruned of entries older than the request timeout on every timeout
    /// sweep. An entry outlives the cursor passing its piece: the pieces queued behind it are
    /// still on their way.
    chunk_at: std::collections::VecDeque<(u64, u64, EffectiveInstant)>,
    /// For each solo piece restarted after its owner went silent or left, the most distinct
    /// chunks any owner had delivered before its bytes were discarded. The next owner sends
    /// that prefix again; until it goes past this mark its chunks are not new progress for
    /// the stale clock, so repeated handovers cannot keep a stuck pool alive. Pruned with
    /// the cursor and cleared with the pool.
    solo_high_water: BTreeMap<u64, usize>,
    /// The cursor piece currently being hedged and how many backups were sent for it.
    /// It is not cleared: playback only moves forward, so the next cursor is another piece.
    hedged_cursor: Option<u64>,
    cursor_hedges: u8,
    cursor_hedge_at: Option<EffectiveInstant>,
    /// When the playback cursor (`reasm.next_needed()`) last advanced. If it stays put past the
    /// configured request timeout and no upstream window still covers it, the piece was evicted
    /// and we skip forward rather than freeze.
    next_needed_since: EffectiveInstant,
    /// Trusted live head: the edge used to place, skip and resume playback and to
    /// advertise our position. It only moves forward, and only as far as corroborated
    /// evidence allows (see [`Continuity::refresh_trusted_head`]), so one peer's claim
    /// cannot move playback to pieces nobody else holds (#560).
    pub(super) head: u64,
    /// Highest live head any peer has claimed. It only bounds requests, which is safe
    /// because each peer is only asked for pieces inside its own advertised window.
    pub(super) advertised_head: u64,
    /// Highest piece actually received. A lone peer moves the trusted head at most one
    /// request horizon beyond it, so repeated claims cannot ratchet the head (#560).
    received_edge: u64,
    /// Only a fresh lone-window pool delays media; reconnect continuity stays authoritative.
    startup_deadline: Option<Instant>,
    /// Pieces may have been prefetched during the startup decision (#521). Until the
    /// first byte is published, re-apply the live floor even to pieces whose cache
    /// publication was pending, so an uncorroborated stale window never plays (#170).
    startup_prefetch: bool,
    /// Workers discard queued stale chunk writes after new live-head evidence.
    pub(super) request_floor: Arc<AtomicU64>,
    /// Pieces behind the live edge to leave as a cushion when re-syncing forward to live.
    pub(super) prefetch: u64,
    pub(super) emitted: u64,
    /// Lagging-upstream replacement pacing, kept across pool rebuilds (#601).
    pub(super) refresh_backoff: pool::actor::refresh::RefreshBackoff,
    next_log: u64,
    authenticated_logged: bool,
    resync_log: continuity::LogLimit,
    resume_log: continuity::LogLimit,
    repeat_log: continuity::LogLimit,
}

pub(super) struct OutputCredit {
    producer: SocketAddrV4,
    kind: CandidateKind,
    /// Produced by an adopted inbound peer, whose ephemeral address is never a warm-peer hint.
    inbound: bool,
    credited: std::sync::atomic::AtomicBool,
}

pub(super) struct TransportRecovery {
    started: Instant,
    pub(super) discarded_bytes: usize,
    pub(super) withheld_bytes: usize,
    loss_events: usize,
}

// Each typed receipt owns its endpoint reservation, including queued discovered transports.
pub(super) enum PoolRefill {
    ReservedDiscovered(ConnectedUpstream, Instant),
    Learned(ConnectedUpstream, Instant),
    /// A peer that dialled us, offered by the listener (#589). It holds no reservation.
    Inbound(inbound::InboundOffer),
}

type CandidateConnectCompletion = (SocketAddrV4, Option<PeerConnectFailure>, bool);
type InitialConnectCompletion =
    Result<(tokio::task::Id, PeerConnectAttempt), tokio::task::JoinError>;

enum PoolWake {
    Output(Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>),
    Stats,
    Activation(pool::activation::WriteResult),
    WorkerCleanup,
    Reciprocal(Option<(u64, Option<crate::seed::protocol::PreparedReply>)>),
    /// A publication step finished; carries the piece it made servable, if any.
    Publication(Option<u64>),
    Gossip(SessionCandidates),
    ConsumerGone,
    Peer(Option<PeerEvent>),
    Refill(Option<PoolRefill>),
    Discovery(Option<SocketAddrV4>),
    InitialConnect(InitialConnectCompletion),
    ConnectCompletion(Option<Result<CandidateConnectCompletion, tokio::task::JoinError>>),
    ProbeCompletion(Result<ConnectedUpstream, SocketAddrV4>),
    CandidateRetry,
}

pub(super) struct LiveStatsGuard(pub(super) Option<Arc<dyn LiveObserver>>);
impl Drop for LiveStatsGuard {
    fn drop(&mut self) {
        if let Some(metrics) = &self.0 {
            metrics.active_upstreams(0);
            metrics.clear_active_coverage();
        }
    }
}

#[cfg(test)]
const PREFETCH_PIECES: u64 = 8;
#[cfg(test)]
mod live_start_tests;
#[cfg(test)]
mod reconnect_tests;
#[cfg(test)]
mod resync_tests;
#[cfg(test)]
mod stats_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod ts_test_packets;
#[cfg(test)]
fn test_store_factory(bytes: u64, retention: Option<Duration>) -> StoreFactory {
    Arc::new(move |_| {
        let store = PieceStore::new(752, 752, bytes);
        match retention {
            Some(window) => store.with_retention(window),
            None => store,
        }
    })
}
#[cfg(test)]
struct TestObserver {
    received: Arc<AtomicU64>,
    downloaded: Arc<AtomicU64>,
    position: std::sync::Mutex<(Option<LivePosition>, u64)>,
    recovery_events: std::sync::Mutex<Vec<RecoveryEvent>>,
    active_upstreams: AtomicU32,
}
#[cfg(test)]
struct TestSnapshot {
    downloaded: u64,
    livepos: Option<LivePosition>,
    buffer_ms: u64,
    recovery_events: Vec<RecoveryEvent>,
    active_upstreams: u32,
}
#[cfg(test)]
impl TestObserver {
    fn new(
        downloaded: Arc<AtomicU64>,
        received: Arc<AtomicU64>,
        _: Arc<AtomicU64>,
        _: Arc<AtomicU32>,
        _: Arc<AtomicU32>,
    ) -> Arc<Self> {
        Arc::new(Self {
            received,
            downloaded,
            position: std::sync::Mutex::new((None, 0)),
            recovery_events: std::sync::Mutex::new(Vec::new()),
            active_upstreams: AtomicU32::new(0),
        })
    }
    fn snapshot(&self) -> TestSnapshot {
        let position = self.position.lock().unwrap();
        TestSnapshot {
            downloaded: self.downloaded.load(Ordering::Relaxed),
            livepos: position.0.clone(),
            buffer_ms: position.1,
            recovery_events: self.recovery_events.lock().unwrap().clone(),
            active_upstreams: self.active_upstreams.load(Ordering::Relaxed),
        }
    }
}
#[cfg(test)]
impl LiveObserver for TestObserver {
    fn received_bytes(&self, count: u64) {
        self.received.fetch_add(count, Ordering::Relaxed);
    }
    fn publish_position(&self, position: Option<LivePosition>, buffer_ms: u64) {
        *self.position.lock().unwrap() = (position, buffer_ms);
    }
    fn clear_active_coverage(&self) {
        let mut position = self.position.lock().unwrap();
        if let Some(p) = &mut position.0 {
            p.live_first = None;
            p.live_last = None;
            p.buffer_pieces = 0;
            p.buffer_complete = false;
        }
        position.1 = 0;
    }

    fn recovery_event(&self, event: RecoveryEvent) {
        self.recovery_events.lock().unwrap().push(event);
    }

    fn active_upstreams(&self, count: u32) {
        self.active_upstreams.store(count, Ordering::Relaxed);
    }
}
