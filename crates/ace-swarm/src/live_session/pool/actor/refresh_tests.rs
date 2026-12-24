//! Issue #601: a full pool replaces lagging upstreams with fresher ones, with bounded churn.
use super::refresh::*;
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;

const PREFETCH: u64 = 20;

fn freshness(next_needed: u64, head: u64) -> Freshness {
    Freshness { next_needed, head }
}

fn view(id: u64, max_piece: u64) -> UpstreamView {
    UpstreamView {
        id,
        min_piece: 0,
        max_piece,
        in_flight: 0,
        unchoked: true,
        ever_unchoked: true,
        produced_output: true,
        unanswered_timeouts: 0,
    }
}

fn choking(view: UpstreamView) -> UpstreamView {
    UpstreamView {
        unchoked: false,
        ever_unchoked: false,
        ..view
    }
}

#[test]
fn the_admission_floor_is_stricter_than_the_eviction_floor_and_never_above_the_head() {
    for head in [0u64, 1, 5, 20, 100, 1000] {
        for behind in [0, 1, 4, 5, 9, 10, 20, 40] {
            let next_needed = (head + 1).saturating_sub(behind);
            let f = freshness(next_needed, head);
            assert!(
                f.admission_floor() >= f.eviction_floor(),
                "hysteresis: {f:?}"
            );
            assert!(
                f.admission_floor() <= head,
                "a peer at the head is admitted: {f:?}"
            );
        }
    }
    // Cursor far behind the head: the cursor lead decides.
    let f = freshness(80, 100);
    assert_eq!((f.eviction_floor(), f.admission_floor()), (85, 90));
    // Caught up: the gap to the corroborated head decides.
    let f = freshness(101, 100);
    assert_eq!((f.eviction_floor(), f.admission_floor()), (96, 99));
}

#[test]
fn the_victim_is_the_most_lagging_upstream_past_its_tenure_with_a_fresh_peer_covering() {
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    let peers = [view(1, 100), view(2, 84), view(3, 82), view(4, 86)];
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(3));

    // Within its tenure a peer is left alone; the next lagging one is chosen instead.
    refresh.note_admitted(3, base + Duration::from_secs(5), |_| true);
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(2));

    // No peer that is not lagging covers the cursor: keep everyone.
    let mut refresh = UpstreamRefresh::starting(base);
    let uncovered = [
        UpstreamView {
            min_piece: 81,
            ..view(1, 100)
        },
        view(2, 84),
    ];
    assert_eq!(refresh.lagging_victim(now, f, &uncovered), None);

    // Nobody is lagging.
    assert_eq!(
        refresh.lagging_victim(now, f, &[view(1, 100), view(2, 85)]),
        None
    );
}

#[test]
fn only_an_unchoked_productive_fresh_upstream_covers_a_replacement() {
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    // The fresh windows choke us: the lagging upstream at 82 is our only working source
    // of the cursor and stays.
    let peers = [
        choking(view(1, 100)),
        choking(view(2, 100)),
        choking(view(3, 84)),
        view(4, 82),
    ];
    assert_eq!(refresh.lagging_victim(now, f, &peers), None);
    // A fresh window nobody has delivered from does not count either.
    let unproven = UpstreamView {
        produced_output: false,
        ..view(1, 100)
    };
    assert_eq!(
        refresh.lagging_victim(now, f, &[unproven, view(2, 100), view(3, 84)]),
        Some(3),
        "the other fresh upstream is proven"
    );
    assert_eq!(
        refresh.lagging_victim(now, f, &[unproven, view(3, 84)]),
        None
    );
}

#[test]
fn a_lagging_upstream_that_chokes_us_or_is_idle_goes_first() {
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    let busy = |id, max| UpstreamView {
        in_flight: 2,
        ..view(id, max)
    };
    // The oldest window is still delivering; the choking one goes instead.
    let peers = [view(1, 100), busy(2, 82), choking(busy(3, 84))];
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(3));
    // Unchoked: an idle laggard goes before a busy one with an older window.
    let peers = [view(1, 100), busy(2, 82), view(3, 84)];
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(3));
}

#[test]
fn failed_probe_rounds_stretch_the_pacing_and_a_swap_resets_it() {
    let base = Instant::now();
    let mut refresh = UpstreamRefresh::starting(base);
    let first = base + MIN_UPSTREAM_TENURE;
    let check = Duration::from_secs(1);
    assert!(refresh.due(first, check, false));
    refresh.start_probe(first, 4, false);
    refresh.probe.as_mut().unwrap().note_window(true);
    refresh.finish_probe(first, ProbeOutcome::Exhausted);
    assert_eq!(refresh.interval(), EVICTION_INTERVAL * 2);
    assert!(!refresh.due(first + EVICTION_INTERVAL, check, false));

    let second = first + refresh.interval();
    assert!(refresh.due(second, check, false));
    refresh.start_probe(second, 4, false);
    refresh.probe.as_mut().unwrap().note_window(true);
    refresh.finish_probe(second, ProbeOutcome::Exhausted);
    assert_eq!(refresh.interval(), Duration::from_secs(640));
    let third = second + refresh.interval();
    let mut refresh = UpstreamRefresh::resuming(second, refresh.backoff());
    assert!(!refresh.due(third - check, check, false));
    assert!(refresh.due(third, check, false));
    refresh.start_probe(third, 4, false);
    refresh.finish_probe(third, ProbeOutcome::Swapped);
    assert_eq!(refresh.interval(), EVICTION_INTERVAL);
    assert_eq!(refresh.evictions, 1);
    assert!(!refresh.due(third + check, check, false));
}

#[test]
fn abandoning_a_partially_sampled_round_keeps_the_lagging_only_streak() {
    let now = Instant::now();
    let mut refresh = UpstreamRefresh::starting(now);
    refresh.start_probe(now, 4, false);
    refresh.probe.as_mut().unwrap().note_window(true);
    refresh.finish_probe(now, ProbeOutcome::Exhausted);
    let next = now + refresh.interval();
    refresh.start_probe(next, 4, false);
    refresh.probe.as_mut().unwrap().note_window(true);
    refresh.finish_probe(next, ProbeOutcome::Abandoned);
    assert_eq!(refresh.interval(), EVICTION_INTERVAL * 4);
    let last = next + refresh.interval();
    refresh.start_probe(last, 4, false);
    refresh.probe.as_mut().unwrap().note_window(true);
    refresh.finish_probe(last, ProbeOutcome::Exhausted);
    assert_eq!(refresh.interval(), Duration::from_secs(640));
}

#[test]
fn stalled_pool_probes_are_paced_independently_of_normal_failures() {
    let base = Instant::now();
    let check = Duration::from_secs(1);
    let mut refresh = UpstreamRefresh::starting(base);
    refresh.start_probe(base, 4, false);
    refresh.finish_probe(base, ProbeOutcome::Exhausted);
    assert!(!refresh.due(base, check, false));

    let now = base + check;
    assert!(refresh.due(now, check, true));
    refresh.start_probe(now, 4, true);
    refresh.finish_probe(now, ProbeOutcome::Exhausted);
    assert!(!refresh.due(now + check, check, true));
    assert!(refresh.due(now + EVICTION_INTERVAL, check, true));
}

#[test]
fn a_swap_requires_coverage_and_a_window_beyond_the_hysteresis_floor() {
    let f = freshness(80, 100);
    assert!(!covers_for_swap(f, 82, &window(81, 100), false));
    assert!(!covers_for_swap(f, 82, &window(0, 89), false));
    assert!(!covers_for_swap(f, 90, &window(0, 90), false));
    assert!(covers_for_swap(f, 82, &window(80, 90), false));
    // A window that has only the last piece played may resume at the live edge after a
    // loss, but a voluntary swap always requires availability of the next piece.
    assert!(!covers_for_swap(
        freshness(101, 100),
        99,
        &window(0, 100),
        false
    ));
}

#[test]
fn colluding_hosts_cannot_lift_the_eviction_head_past_the_pieces_we_received() {
    // Two hosts corroborate a head of 1000, but the highest piece anyone delivered is 100:
    // an upstream ending at 100 is not lagging, whatever they claim.
    let f = Freshness::new(98, 1000, 100);
    assert_eq!(f.head, 100);
    assert_eq!(f.eviction_floor(), 96, "{f:?}");
    assert!(
        f.admission_floor() <= 100,
        "a peer at the real edge is admitted: {f:?}"
    );
    // An honest head at or below what we received is used as is.
    assert_eq!(Freshness::new(80, 100, 100).head, 100);
    assert_eq!(Freshness::new(80, 100, 120).head, 100);
    assert_eq!(Freshness::new(80, 100, 90).head, 90);
    // Never behind the piece before the cursor.
    assert_eq!(Freshness::new(200, 100, 50).head, 199);
}

#[derive(Clone, Copy)]
struct SimPeer {
    lag: u64,
    rate: u64,
    chokes: bool,
}

const FRESH: SimPeer = SimPeer {
    lag: 0,
    rate: 250,
    chokes: false,
};
const LAGGING: SimPeer = SimPeer {
    lag: 19,
    rate: 100,
    chokes: false,
};
/// A fresh window that never unchokes us.
const CHOKER: SimPeer = SimPeer {
    chokes: true,
    ..FRESH
};
const SIM_MAX_ACTIVE: usize = 4;
const SIM_PARALLEL: usize = 4;
const EDGE_RATE: u64 = 750;

#[derive(Debug, Default)]
struct Sim {
    evictions: usize,
    dials: usize,
    seconds_short: u64,
    last_eviction_at: Option<u64>,
    min_pool: usize,
    /// The longest run of seconds the pool was short of its maximum.
    longest_short: u64,
    /// Seconds a pool window covered the cursor but none of an upstream that unchoked us.
    uncovered: u64,
    /// Replacements after the first two minutes.
    late_evictions: usize,
    final_gap: u64,
    max_gap: u64,
}

fn sim_addr(candidate: usize) -> SocketAddrV4 {
    SocketAddrV4::new(
        std::net::Ipv4Addr::new(192, 0, 2, candidate as u8 + 1),
        7000,
    )
}

struct SimSlot {
    peer: usize,
    id: u64,
    produced: bool,
}

fn simulate(swarm: &[SimPeer], initial: &[usize], replace: bool, secs: u64) -> Sim {
    let base = Instant::now();
    let mut refresh = UpstreamRefresh::starting(base);
    let mut edge: u64 = 1_000_000;
    let mut cursor = edge - PREFETCH * 1000;
    let mut head = edge / 1000;
    let mut received = head;
    let mut pool: Vec<SimSlot> = initial
        .iter()
        .map(|&peer| SimSlot {
            peer,
            id: peer as u64,
            produced: false,
        })
        .collect();
    let mut next_id = swarm.len() as u64;
    let mut candidates = SessionCandidates::default();
    for candidate in 0..swarm.len() {
        candidates.learn(sim_addr(candidate), CandidateKind::Pex);
    }
    let mut short = 0;
    let mut sim = Sim {
        min_pool: usize::MAX,
        ..Default::default()
    };
    for t in 1..=secs {
        let now = base + Duration::from_secs(t);
        edge += EDGE_RATE;
        let edge_piece = edge / 1000;
        let max_of = |p: usize| edge_piece.saturating_sub(swarm[p].lag);
        let next = cursor / 1000;
        if t > 5
            && pool.iter().any(|s| max_of(s.peer) >= next)
            && !pool
                .iter()
                .any(|s| !swarm[s.peer].chokes && max_of(s.peer) >= next)
        {
            sim.uncovered += 1;
        }
        let mut served = 0;
        for slot in &mut pool {
            if !swarm[slot.peer].chokes && max_of(slot.peer) >= next {
                served += swarm[slot.peer].rate;
                slot.produced = true;
                received = received.max(max_of(slot.peer));
            }
        }
        let cap = pool.iter().map(|s| max_of(s.peer)).max().unwrap_or(0) + 1;
        cursor = (cursor + served).min(cap * 1000).max(cursor);
        let mut edges: Vec<u64> = pool.iter().map(|s| max_of(s.peer)).collect();
        edges.sort_unstable();
        if edges.len() >= 2 {
            head = head.max(edges[edges.len() - 2]);
        }
        let next = cursor / 1000;
        let f = Freshness::new(next, head, received);
        if replace {
            let views: Vec<_> = pool
                .iter()
                .map(|s| UpstreamView {
                    unchoked: !swarm[s.peer].chokes,
                    ever_unchoked: !swarm[s.peer].chokes || s.produced,
                    produced_output: s.produced,
                    ..view(s.id, max_of(s.peer))
                })
                .collect();
            if refresh.probe.is_none() && refresh.due(now, Duration::from_secs(1), false) {
                if let Some(victim) = refresh.lagging_victim(now, f, &views) {
                    refresh.start_probe(now, victim, false);
                }
            }
            // With short synthetic RTTs, four candidates can finish in a one-second tick.
            // There is still only one attempt at a time and the actor's round limit applies.
            for _ in 0..SIM_PARALLEL {
                let Some(probe) = &mut refresh.probe else {
                    break;
                };
                if probe.exhausted(now) {
                    refresh.finish_probe(now, ProbeOutcome::Exhausted);
                    break;
                }
                let Some(candidate) = candidates.next_probe(now, probe.started, |addr| {
                    pool.iter().all(|slot| sim_addr(slot.peer) != addr)
                }) else {
                    refresh.finish_probe(now, ProbeOutcome::Exhausted);
                    break;
                };
                let candidate_index = usize::from(candidate.ip().octets()[3] - 1);
                let victim = pool.iter().position(|s| s.id == probe.victim).unwrap();
                if !views
                    .iter()
                    .any(|peer| peer.id != probe.victim && peer.covers(f))
                    || !views
                        .iter()
                        .any(|peer| peer.id == probe.victim && peer.max_piece < f.eviction_floor())
                {
                    refresh.finish_probe(now, ProbeOutcome::Exhausted);
                    break;
                }
                probe.attempts += 1;
                sim.dials += 1;
                candidates.mark_probed(candidate, now);
                let max = max_of(candidate_index);
                probe.note_window(max < f.eviction_floor());
                if !swarm[candidate_index].chokes
                    && covers_for_swap(f, max_of(pool[victim].peer), &window(0, max), false)
                {
                    let incumbent = &mut pool[victim];
                    candidates.cool_down(sim_addr(incumbent.peer), now + LAGGING_PEER_COOLDOWN);
                    *incumbent = SimSlot {
                        peer: candidate_index,
                        id: next_id,
                        produced: false,
                    };
                    refresh.note_admitted(next_id, now, |id| pool.iter().any(|s| s.id == id));
                    refresh.finish_probe(now, ProbeOutcome::Swapped);
                    sim.evictions += 1;
                    sim.late_evictions += usize::from(t > 120);
                    sim.last_eviction_at = Some(t);
                    next_id += 1;
                }
            }
        }
        let gap = edge_piece.saturating_sub(cursor / 1000);
        sim.max_gap = sim.max_gap.max(gap);
        sim.final_gap = gap;
        if t > 5 {
            sim.min_pool = sim.min_pool.min(pool.len());
            short = if pool.len() < SIM_MAX_ACTIVE {
                sim.seconds_short += 1;
                short + 1
            } else {
                0
            };
            sim.longest_short = sim.longest_short.max(short);
        }
    }
    sim
}

/// Two fresh and two lagging upstreams, with fresh and lagging candidates interleaved.
fn mixed_swarm() -> Vec<SimPeer> {
    let mut swarm = vec![FRESH, FRESH, LAGGING, LAGGING];
    for i in 0..24 {
        swarm.push(if i % 6 == 5 { FRESH } else { LAGGING });
    }
    swarm
}

#[test]
#[ignore = "comparison of deterministic synthetic pool workloads"]
fn full_pool_refresh_schedules() {
    let mixed = mixed_swarm();
    let steady = SimPeer { rate: 275, ..FRESH };
    let mut none = vec![steady, steady, LAGGING, LAGGING];
    none.extend(std::iter::repeat_n(LAGGING, 24));
    for (name, swarm, secs) in [("mixed", mixed, 600), ("no-fresher", none, 3600)] {
        let report = simulate(&swarm, &[0, 1, 2, 3], true, secs);
        eprintln!("{name} ({secs}s): {report:?}");
    }
}

#[test]
fn with_fresher_peers_available_the_cursor_keeps_up_with_the_live_edge() {
    let swarm = mixed_swarm();
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    // Without replacement the pool keeps delivering 0.70 pieces/s against a 0.75 edge.
    assert!(
        before.final_gap > PREFETCH + 20,
        "the old policy falls behind: {before:?}"
    );
    assert_eq!(before.evictions, 0);
    // With it, both lagging upstreams are replaced by fresh ones and the cursor catches up.
    assert!(after.final_gap <= 2, "the cursor keeps up: {after:?}");
    assert!(after.max_gap <= PREFETCH + 2, "{after:?}");
    assert_eq!(after.evictions, 2, "{after:?}");
    assert!(after.last_eviction_at.is_some_and(|t| t <= 60), "{after:?}");
    assert_eq!(after.min_pool, SIM_MAX_ACTIVE, "{after:?}");
    assert_eq!(after.uncovered, 0, "{after:?}");
}

#[test]
fn no_fresher_windows_keep_every_slot_and_back_off_candidate_dials() {
    let steady = SimPeer { rate: 275, ..FRESH };
    let mut swarm = vec![steady, steady, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(LAGGING, 24));
    let result = simulate(&swarm, &[0, 1, 2, 3], true, 3600);
    assert_eq!(result.evictions, 0, "{result:?}");
    assert_eq!(result.seconds_short, 0, "{result:?}");
    assert_eq!(result.final_gap, PREFETCH, "{result:?}");
    assert!(result.dials > 0 && result.dials <= 96, "{result:?}");
}

#[test]
fn fresh_windows_that_choke_us_never_get_our_working_upstreams_replaced() {
    // The fresh windows set the corroborated head but never unchoke us: the lagging
    // upstreams are all that serves the cursor, fast enough to hold it just behind their
    // windows, so they stay lagging. None is replaced for the choking windows.
    const HOLDING: SimPeer = SimPeer {
        lag: 19,
        rate: 375,
        chokes: false,
    };
    let mut swarm = vec![CHOKER, CHOKER, HOLDING, HOLDING];
    swarm.extend(std::iter::repeat_n(LAGGING, 24));
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    assert_eq!(after.evictions, 0, "{after:?}");
    assert_eq!(after.uncovered, before.uncovered, "{after:?}");
    assert_eq!(after.final_gap, before.final_gap, "{after:?}");
}

#[test]
fn one_fresh_upstream_alone_never_marks_the_others_lagging() {
    // A single fresh window is one peer's claim: the corroborated head stays with the
    // second-highest edge, so nobody is replaced on its word (#560).
    let mut swarm = vec![FRESH, LAGGING, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(FRESH, 8));
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    assert_eq!(after.evictions, 0, "{after:?}");
}

// --- Actor level -----------------------------------------------------------------------

fn info() -> StreamInfo {
    StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 2,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    }
}

fn window(min_piece: u64, max_piece: u64) -> WireLivePosition {
    WireLivePosition {
        min_piece: min_piece as i64,
        max_piece: max_piece as i64,
        position: -1,
        distance_from_source: 1,
    }
}

fn addr(id: u16) -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, id as u8), 7000)
}

struct Fixture {
    info: StreamInfo,
    identity: Identity,
    policy: LiveRecoveryConfig,
    seed: SeedConfig,
    store: Arc<tokio::sync::Mutex<PieceStore>>,
    tx: mpsc::Sender<LiveOutput>,
    _output: mpsc::Receiver<LiveOutput>,
    counters: TestCounters,
    continuity: Continuity,
    candidates: SessionCandidates,
    discovery: Option<DiscoveryRun>,
    windows: Vec<(u64, u64)>,
    /// Upstreams that have not produced output yet.
    unproductive: Vec<u64>,
}

impl Fixture {
    /// A pool after output, cursor at `cursor`, with one upstream per `(min, max)` window
    /// (ids from 1), and a default `max_active_upstreams` of 4.
    fn new(head: u64, cursor: u64, windows: &[(u64, u64)]) -> Self {
        Self::with_info(head, cursor, windows, info())
    }

    fn with_info(head: u64, cursor: u64, windows: &[(u64, u64)], info: StreamInfo) -> Self {
        let policy = LiveRecoveryConfig::default();
        let (piece_length, chunk_length) = (info.piece_length, info.chunk_length);
        let (mut continuity, start) = Continuity::fresh(&info, 0, head, PREFETCH, policy);
        assert!(cursor >= start);
        continuity.reasm.skip_to(cursor);
        continuity.emitted = 1;
        continuity.admitted_upstreams = windows.len() as u32;
        continuity.first_output = FirstOutput::Done;
        for (i, &(min, max)) in windows.iter().enumerate() {
            let id = i as u64 + 1;
            continuity.register_active_peer(id, addr(id as u16), window(min, max));
            continuity.set_peer_unchoked(id, true);
        }
        continuity.refresh_trusted_head();
        let (tx, output) = mpsc::channel(1);
        Self {
            seed: SeedConfig {
                peer_policy: Default::default(),
                metrics: None,
                registry: SeedRegistry::new(),
                store_factory: Arc::new(move |_| PieceStore::new(piece_length, chunk_length, 4096)),
                enabled: false,
                prefetch_pieces: PREFETCH,
                skip_repeats: true,
                live_recovery: policy,
                warm_peers: WarmPeerCache::memory(),
            },
            store: Arc::new(tokio::sync::Mutex::new(PieceStore::new(
                piece_length,
                chunk_length,
                4096,
            ))),
            info,
            identity: Identity::generate(),
            policy,
            tx,
            _output: output,
            counters: TestCounters::default(),
            continuity,
            candidates: SessionCandidates::default(),
            discovery: None,
            windows: windows.to_vec(),
            unproductive: Vec::new(),
        }
    }

    /// These upstreams have not unchoked us.
    fn choke(&mut self, ids: &[u64]) {
        for &id in ids {
            self.continuity.set_peer_unchoked(id, false);
        }
    }

    /// The actor, its upstreams admitted `tenure` ago.
    fn actor(&mut self, tenure: Duration) -> PoolActor<'_> {
        let peers = self
            .windows
            .iter()
            .enumerate()
            .map(|(i, &(min, max))| {
                let id = i as u64 + 1;
                let (commands, receiver) = mpsc::channel(64);
                let peer = PeerRuntime {
                    addr: addr(id as u16),
                    min_piece: min,
                    max_piece: max,
                    unchoked_peer: false,
                    produced_output: !self.unproductive.contains(&id),
                    seen_ids: HashSet::new(),
                    stats: Default::default(),
                    commands,
                    worker: tokio::spawn(async move {
                        let _receiver = receiver;
                        std::future::pending::<()>().await;
                    }),
                };
                (id, peer)
            })
            .collect::<BTreeMap<_, _>>();
        let refresh =
            UpstreamRefresh::resuming(Instant::now() - tenure, self.continuity.refresh_backoff);
        let channels = TestChannels::new();
        let deps = TestDeps {
            info: &self.info,
            identity: &self.identity,
            seed: &self.seed,
            store: &self.store,
            tx: &self.tx,
            counters: &self.counters,
            candidates: &mut self.candidates,
            discovery_run: &mut self.discovery,
            continuity: &mut self.continuity,
        };
        PoolActor {
            refresh,
            observed_capacity: (peers.len(), 0),
            refill_closed: false,
            live_recovery: self.policy,
            ..PoolActor::for_test(deps, channels, peers)
        }
    }
}

const CANDIDATE: SocketAddrV4 = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 1, 1), 7000);

/// A dialled candidate at `max_piece`, delivered to the actor as background refill. The
/// remote end is returned so an activation can complete.
async fn refill(actor: &mut PoolActor<'_>, candidate: SocketAddrV4, max_piece: u64) -> TcpStream {
    refill_window(actor, candidate, window(0, max_piece), Instant::now()).await
}

async fn refill_window(
    actor: &mut PoolActor<'_>,
    candidate: SocketAddrV4,
    window: WireLivePosition,
    received_at: Instant,
) -> TcpStream {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ours = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (remote, _) = listener.accept().await.unwrap();
    actor.candidates.learn(candidate, CandidateKind::Pex);
    actor.learned_pending.insert(candidate);
    let upstream = ConnectedUpstream {
        session: PeerSession::new(ours),
        addr: candidate,
        window,
        unchoked: false,
        yourip: None,
        client: Default::default(),
    };
    assert!(matches!(
        actor
            .on_refill(PoolRefill::Learned(upstream, received_at))
            .await,
        WakeOutcome::Continue
    ));
    remote
}

/// Complete the pending activation.
async fn finish(actor: &mut PoolActor<'_>) {
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        actor
            .activation
            .as_mut()
            .expect("activation started")
            .write
            .as_mut(),
    )
    .await
    .expect("activation write");
    actor.finish_activation(result).await;
}

const LAGGARD: SocketAddrV4 = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 1, 2), 7000);

#[tokio::test]
async fn full_pool_keeps_incumbent_while_it_probes_an_available_candidate() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.policy.max_parallel_connect = 1;
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    let now = Instant::now();
    actor.replace_lagging_upstream(now);
    assert!(
        actor.peers.contains_key(&4),
        "dialing must keep the incumbent"
    );
    assert_eq!(actor.peers.len(), 4);
    assert_eq!(actor.refresh.evictions, 0);
    assert_eq!(actor.learned_pending.len(), 1);
    actor.learned_connects.shutdown().await;
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn full_pool_with_one_transport_slot_uses_the_already_reserved_outbound_receipt() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.policy.max_parallel_connect = 1;
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.learned_pending.insert(CANDIDATE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    assert!(
        actor.learned_connects.is_empty(),
        "the pending receipt owns the only slot"
    );
    assert!(actor.can_receive_refill());
    let remote = refill(&mut actor, CANDIDATE, 98).await;
    assert!(
        actor.activation.is_some(),
        "the full pool should take its queued receipt"
    );
    assert_eq!(actor.continuity.request_head(), 100);
    let mut remote = PeerSession::new(remote);
    remote.send(&PeerMessage::Unchoke).await.unwrap();
    finish(&mut actor).await;
    assert_eq!(actor.peers.len(), 4);
    assert!(!actor.peers.contains_key(&4));
    assert!(actor.peers.values().any(|peer| peer.addr == CANDIDATE));
    assert_eq!(actor.refresh.evictions, 1);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn exhausted_pool_probes_past_cursor_but_keeps_peers_until_delivery() {
    let mut f = Fixture::new(100, 101, &[(0, 100); 4]);
    f.seed.enabled = true;
    assert!(f.continuity.solo.mark(104));
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    let now = Instant::now();
    actor.continuity.next_needed_since = actor
        .continuity
        .output_clock
        .now(now - actor.live_recovery.request_timeout());
    reserve_probe(&mut actor, CANDIDATE);
    let remote = refill_window(&mut actor, CANDIDATE, window(104, 120), now).await;
    let mut remote = PeerSession::new(remote);
    remote.send(&PeerMessage::Unchoke).await.unwrap();
    let job = actor
        .activation
        .as_mut()
        .expect("proof requested on the probe socket");
    assert!(
        tokio::time::timeout(Duration::from_millis(25), job.write.as_mut())
            .await
            .is_err(),
        "an advertised window and Unchoke alone do not finish the probe"
    );
    assert!(actor.refresh.probe.as_ref().unwrap().stalled_pool);
    assert_eq!(actor.peers.len(), 4);
    assert_eq!(actor.continuity.reasm.next_needed(), 101);
    assert_eq!(actor.refresh.evictions, 0);
    let serve = async {
        let chunks = [(0, b"ab"), (1, b"cd")];
        for (chunk, data) in chunks {
            loop {
                let message = remote.read_message().await.unwrap();
                if matches!(message, PeerMessage::Unknown { id: 6, .. }) {
                    assert_eq!(message, chunk_request(104, chunk));
                    break;
                }
            }
            if chunk == 1 {
                remote.send(&PeerMessage::Interested).await.unwrap();
            }
            remote
                .send(&ace_wire::live_codec::build_piece(
                    0, 104, chunk, [0; 8], data,
                ))
                .await
                .unwrap();
        }
    };
    tokio::join!(finish(&mut actor), serve);
    assert_eq!(actor.peers.len(), 4);
    assert_eq!(actor.continuity.reasm.next_needed(), 104);
    assert_eq!(
        actor.continuity.reasm.ready_piece(104),
        Some(b"abcd".as_slice())
    );
    assert!(actor
        .peers
        .values()
        .any(|peer| peer.addr == CANDIDATE && peer.unchoked_peer));
    assert_eq!(actor.refresh.evictions, 1);
    pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
}

#[tokio::test]
async fn proof_followed_by_buffered_choke_keeps_the_incumbents() {
    assert_failed_proof_keeps_incumbents(&[], true).await;
}

#[tokio::test]
async fn proof_rejects_control_frames_beyond_probe_budgets() {
    assert_failed_proof_keeps_incumbents(&[16 * 1024], false).await;
    assert_failed_proof_keeps_incumbents(&[8 * 1024; 9], false).await;
}

async fn assert_failed_proof_keeps_incumbents(control_sizes: &[usize], choke: bool) {
    let mut f = Fixture::new(100, 101, &[(0, 100); 4]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    let now = Instant::now();
    actor.continuity.next_needed_since = actor
        .continuity
        .output_clock
        .now(now - actor.live_recovery.request_timeout());
    reserve_probe(&mut actor, CANDIDATE);
    let mut remote =
        PeerSession::new(refill_window(&mut actor, CANDIDATE, window(104, 120), now).await);
    remote.send(&PeerMessage::Unchoke).await.unwrap();
    let serve = async {
        while remote.read_message().await.unwrap() != chunk_request(104, 1) {}
        let mut frames = ace_wire::live_codec::build_piece(0, 104, 0, [0; 8], b"ab").encode();
        frames.extend(ace_wire::live_codec::build_piece(0, 104, 1, [0; 8], b"cd").encode());
        if choke {
            frames.extend(PeerMessage::Choke.encode());
        }
        let mut controls = Vec::new();
        for &size in control_sizes {
            controls.extend(
                PeerMessage::Unknown {
                    id: 36,
                    payload: vec![0; size],
                }
                .encode(),
            );
        }
        controls.extend(frames);
        let frames = controls;
        remote.send_frame(&frames).await.unwrap();
    };
    tokio::join!(finish(&mut actor), serve);
    assert_eq!(actor.peers.len(), 4);
    assert_eq!(actor.refresh.evictions, 0);
    assert_eq!(actor.continuity.reasm.next_needed(), 101);
    pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
}

const LAGGING_POOL: [(u64, u64); 4] = [(0, 100), (0, 100), (0, 84), (0, 82)];

/// Start with an ordinary reservation already charged to the only transport slot.
fn reserve_probe(actor: &mut PoolActor<'_>, candidate: SocketAddrV4) {
    actor.candidates.learn(candidate, CandidateKind::Pex);
    actor.learned_pending.insert(candidate);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.can_receive_refill());
}

#[tokio::test]
async fn probe_checks_buffered_and_split_chokes_before_replacing_an_upstream() {
    use tokio::io::AsyncWriteExt;

    let mut f = Fixture::new(100, 80, &LAGGING_POOL);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    reserve_probe(&mut actor, CANDIDATE);
    let mut remote = refill(&mut actor, CANDIDATE, 98).await;
    let progress = actor.continuity.last_progress;
    let choke = PeerMessage::Choke.encode();
    let mut incoming = PeerMessage::Unchoke.encode();
    incoming.extend(PeerMessage::Have(100_000).encode());
    incoming.extend(&choke[..3]);
    remote.write_all(&incoming).await.unwrap();
    let ready = std::future::poll_fn(|cx| std::task::Poll::Ready(actor.poll_activation(cx))).await;
    assert!(ready.is_none());
    remote.write_all(&choke[3..]).await.unwrap();
    let job = actor.activation.as_mut().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), job.write.as_mut())
            .await
            .is_err()
    );
    assert_eq!(actor.peers.len(), 4);
    assert_eq!(actor.continuity.trusted_head(), 100);
    assert_eq!(actor.continuity.request_head(), 100);
    assert_eq!(actor.continuity.last_progress, progress);

    remote
        .write_all(&PeerMessage::Unchoke.encode())
        .await
        .unwrap();
    finish(&mut actor).await;
    assert!(!actor.peers.contains_key(&4));
    assert_eq!(actor.refresh.evictions, 1);
    assert_eq!(actor.continuity.request_head(), 100);
    assert_eq!(actor.continuity.last_progress, progress);
    pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
}

#[tokio::test]
async fn probe_rechecks_the_current_cursor_cover_victim_and_effective_stale_budget() {
    for changed in [
        "cursor",
        "cover",
        "quiet-cover",
        "coverage-floor",
        "victim",
        "terminal-worker",
        "deadline",
    ] {
        let mut f = Fixture::new(100, 80, &LAGGING_POOL);
        let mut actor = f.actor(MIN_UPSTREAM_TENURE);
        reserve_probe(&mut actor, CANDIDATE);
        let mut remote = PeerSession::new(refill(&mut actor, CANDIDATE, 98).await);
        assert!(actor.activation.is_some());
        match changed {
            "cursor" => actor.continuity.reasm.skip_to(99),
            "cover" => {
                actor.continuity.set_peer_unchoked(1, false);
                actor.continuity.set_peer_unchoked(2, false);
            }
            "quiet-cover" => {
                let Continuity {
                    active_peers,
                    scheduler,
                    ..
                } = &mut *actor.continuity;
                assert!(active_peers.claim(1, 80, scheduler));
                assert!(active_peers.claim(2, 81, scheduler));
                let timeout = Duration::from_secs(1);
                for round in 0..crate::scheduler::UNANSWERED_TIMEOUT_LIMIT {
                    let at = Instant::now() + timeout * round;
                    active_peers.note_timeout(&[80, 81], at, timeout, |_| false);
                }
            }
            "coverage-floor" => {
                for id in [1, 2] {
                    actor
                        .continuity
                        .active_peers
                        .observe_window(id, Some((81, 100)));
                }
            }
            "victim" => actor.peers.get_mut(&4).unwrap().max_piece = 100,
            "terminal-worker" => {
                let worker = &mut actor.peers.get_mut(&3).unwrap().worker;
                worker.abort();
                tokio::time::timeout(Duration::from_secs(1), async {
                    while !worker.is_finished() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("terminal worker");
            }

            "deadline" => {
                let elapsed = actor.live_recovery.stale_upstream_timeout();
                actor.continuity.last_progress =
                    actor.continuity.output_clock.now(Instant::now() - elapsed);
            }
            _ => unreachable!(),
        }
        remote.send(&PeerMessage::Unchoke).await.unwrap();
        finish(&mut actor).await;
        assert!(actor.peers.contains_key(&4), "{changed}");
        assert_eq!(actor.peers.len(), 4, "{changed}");
        assert_eq!(actor.refresh.evictions, 0, "{changed}");
        pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
    }
}

#[tokio::test]
async fn binary_have_advances_cover_while_complete_myinfo_can_move_it_past_the_cursor() {
    for cover_moved in [false, true] {
        let mut f = Fixture::new(100, 80, &[(0, 79), (0, 79), (0, 84), (0, 82)]);
        let mut actor = f.actor(MIN_UPSTREAM_TENURE);
        for id in [1, 2] {
            actor
                .on_message(id, addr(id as u16), ace_wire::live_codec::live_have(100))
                .await;
            assert_eq!(actor.peers[&id].max_piece, 100);
            assert_eq!(
                actor.continuity.active_peers.observed_window(id),
                Some((0, 79))
            );
        }
        reserve_probe(&mut actor, CANDIDATE);
        let mut remote = PeerSession::new(refill(&mut actor, CANDIDATE, 98).await);
        assert!(actor.activation.is_some());
        if cover_moved {
            for id in [1, 2] {
                actor
                    .on_message(
                        id,
                        addr(id as u16),
                        PeerMessage::Extended {
                            ext_id: 1,
                            payload: b"d9:max_piecei100e9:min_piecei81ee".to_vec(),
                        },
                    )
                    .await;
                assert_eq!(
                    actor.continuity.active_peers.observed_window(id),
                    Some((81, 100))
                );
            }
        }
        assert_eq!(actor.continuity.reasm.next_needed(), 80);
        remote.send(&PeerMessage::Unchoke).await.unwrap();
        finish(&mut actor).await;
        assert_eq!(actor.peers.contains_key(&4), cover_moved);
        assert_eq!(actor.refresh.evictions, usize::from(!cover_moved));
        pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
    }
}

#[tokio::test]
async fn a_full_pool_probe_rejects_a_window_with_no_coverage_and_an_old_receipt() {
    let mut f = Fixture::new(100, 80, &LAGGING_POOL);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    reserve_probe(&mut actor, CANDIDATE);
    let _ahead = refill_window(&mut actor, LAGGARD, window(81, 100), Instant::now()).await;
    assert!(actor.activation.is_none());
    assert!(actor.peers.contains_key(&4));

    let _old = refill_window(
        &mut actor,
        CANDIDATE,
        window(0, 98),
        Instant::now() - PROBE_ROUND_BUDGET,
    )
    .await;
    assert!(actor.activation.is_none());
    assert!(actor.peers.contains_key(&4));
    pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
}

#[tokio::test]
async fn probe_times_out_even_with_suspended_output_or_a_saturated_worker_limit() {
    for saturated_workers in [false, true] {
        let mut f = Fixture::new(100, 80, &LAGGING_POOL);
        f.policy.max_parallel_connect = 1;
        f.continuity.workers = WorkerOwnership::new(1);
        let admission = f.continuity.workers.admission();
        let held = if saturated_workers {
            Some(admission.acquire().await)
        } else {
            None
        };
        let mut actor = f.actor(MIN_UPSTREAM_TENURE);
        let suspend = Instant::now();
        actor.continuity.output_clock.begin(suspend);
        reserve_probe(&mut actor, CANDIDATE);
        actor.refresh.probe.as_mut().unwrap().deadline = suspend + Duration::from_millis(150);
        let _remote = refill(&mut actor, CANDIDATE, 98).await;
        assert!(actor.activation.is_some());
        finish(&mut actor).await;
        assert_eq!(
            actor.continuity.output_budget(Instant::now()),
            OutputBudget::Suspended
        );
        assert!(actor.peers.contains_key(&4));
        assert_eq!(actor.refresh.evictions, 0);
        actor.replace_lagging_upstream(Instant::now());
        assert!(actor.refresh.probe.is_none());
        drop(held);
        let permit = tokio::time::timeout(
            Duration::from_secs(1),
            actor.continuity.workers.admission().acquire(),
        )
        .await
        .expect("timed-out preparation returned the slot");
        drop(permit);
        pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
    }
}

#[tokio::test]
async fn expiring_a_round_releases_its_owned_dial_reservation_at_full_capacity() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(candidate) = listener.local_addr().unwrap() else {
        unreachable!();
    };
    let mut f = Fixture::new(100, 80, &LAGGING_POOL);
    f.policy.max_parallel_connect = 1;
    f.candidates.learn(candidate, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    let now = Instant::now();
    actor.replace_lagging_upstream(now);
    assert!(actor.learned_pending.contains(&candidate));
    let mut remote = tokio::time::timeout(Duration::from_secs(2), async {
        let dial = actor.refresh.probe.as_mut().unwrap().dial.as_mut().unwrap();
        let server = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = PeerSession::new(stream);
            peer.accept_handshake([0; 20], |_| true).await.unwrap();
            peer
        };
        tokio::select! {
            result = dial.future.as_mut() => panic!("dial completed before the window: {}", result.is_ok()),
            remote = server => remote,
        }
    }).await.expect("dial is awaiting a window");
    remote
        .send_extended_handshake(&candidate_handshake(window(0, 98)))
        .await
        .unwrap();

    // The full actor resumes at the round deadline, with a successful window waiting
    // on the socket. Since the dial has no producer outside the round, it can't queue
    // a receipt before or after this expiry is processed.
    actor.replace_lagging_upstream(now + PROBE_ROUND_BUDGET);
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    assert!(
        actor.learned_pending.is_empty(),
        "the expired round has no dial reservation"
    );
    assert!(
        actor.refill_rx.is_empty(),
        "there is no orphaned queued receipt"
    );
    tokio::time::timeout(Duration::from_secs(1), async {
        while remote.read_message().await.is_ok() {}
    })
    .await
    .expect("round expiry closes the dial socket");
    actor.continuity.set_peer_unchoked(1, false);
    actor.continuity.set_peer_unchoked(2, false);
    actor.replace_lagging_upstream(now + Duration::from_secs(60));
    assert!(actor.refresh.probe.is_none());
    assert!(!actor.can_receive_refill());
    assert!(actor.learned_pending.is_empty());
    assert!(actor.refill_rx.is_empty());
    pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
}

#[tokio::test]
async fn active_probe_releases_its_socket_and_transport_slot_when_a_vacancy_opens() {
    let mut f = Fixture::new(100, 80, &LAGGING_POOL);
    f.policy.max_parallel_connect = 1;
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    reserve_probe(&mut actor, CANDIDATE);
    let mut remote = PeerSession::new(refill(&mut actor, CANDIDATE, 98).await);
    let pending =
        std::future::poll_fn(|cx| std::task::Poll::Ready(actor.poll_activation(cx))).await;
    assert!(pending.is_none(), "candidate is waiting for Unchoke");
    drop_peer_runtime(3, &mut actor.peers, actor.continuity);
    actor.cancel_probe_for_vacancy();
    assert!(actor.refresh.probe.is_none());
    assert!(actor.can_receive_refill());
    assert!(actor.activation.is_none());
    assert!(actor.peers.contains_key(&4));
    assert_eq!(
        actor.learned_pending.len(),
        1,
        "ordinary refill owns the opened slot"
    );

    tokio::time::timeout(Duration::from_secs(1), async {
        while remote.read_message().await.is_ok() {}
    })
    .await
    .expect("cancelled probe closes the socket");
    actor.learned_connects.shutdown().await;
    pool_support::shutdown_peer_pool(&mut actor.peers, actor.continuity).await;
}

fn candidate_handshake(window: WireLivePosition) -> OutgoingExtendedHandshake {
    OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: 2,
        mi: Some(window),
        node: Default::default(),
        peer_ip: None,
        metadata_size: None,
    }
}

#[tokio::test]
async fn pool_actor_uses_the_same_socket_and_publishes_only_full_capacity() {
    for queued in [true, false] {
        assert_actor_probe(queued).await;
    }
}

async fn assert_actor_probe(queued: bool) {
    use std::sync::Mutex;

    #[derive(Default)]
    struct Observed(Mutex<Vec<u32>>);
    impl LiveObserver for Observed {
        fn active_upstreams(&self, count: u32) {
            self.0.lock().unwrap().push(count);
        }
        fn received_bytes(&self, _: u64) {}
        fn publish_position(&self, _: Option<LivePosition>, _: u64) {}
        fn clear_active_coverage(&self) {}
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(candidate) = listener.local_addr().unwrap() else {
        unreachable!();
    };
    let mut f = Fixture::new(100, 80, &LAGGING_POOL);
    f.policy.max_parallel_connect = 1;
    f.seed.enabled = true;
    let counts = Arc::new(Observed::default());
    f.continuity.observer = Some(counts.clone());
    f.candidates.learn(candidate, CandidateKind::Pex);
    f.candidates.learn(addr(4), CandidateKind::Pex);
    let output = std::mem::replace(&mut f._output, mpsc::channel(1).1);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    if queued {
        assert!(pool_support::spawn_candidate_connect(
            &mut actor.connect_inputs(),
            candidate
        ));
    }
    let live_count = actor.peer_count.clone();

    let server = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = PeerSession::new(stream);
        peer.accept_handshake([0; 20], |_| true).await.unwrap();
        peer.send_extended_handshake(&candidate_handshake(window(0, 120)))
            .await
            .unwrap();
        assert!(matches!(
            peer.read_message().await.unwrap(),
            PeerMessage::Extended { ext_id: 0, .. }
        ));
        assert_eq!(peer.read_message().await.unwrap(), PeerMessage::Interested);
        assert_eq!(live_count.load(Ordering::Relaxed), 4);
        assert!(counts.0.lock().unwrap().is_empty());
        peer.send(&PeerMessage::Interested).await.unwrap();
        peer.send(&PeerMessage::Unchoke).await.unwrap();
        let mut requested = false;
        let mut reciprocal = false;
        while !(requested && reciprocal) {
            match peer.read_message().await.unwrap() {
                PeerMessage::Unknown { id: 6, .. } => requested = true,
                PeerMessage::Unchoke => reciprocal = true,
                _ => (),
            }
        }
        assert_eq!(live_count.load(Ordering::Relaxed), 4);
        assert_eq!(*counts.0.lock().unwrap(), [4]);
        drop(output);
        peer
    };
    let (end, _peer) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(actor.run(), server)
    })
    .await
    .expect("real worker requests on the original probe socket");
    assert!(matches!(end, FollowEnd::ConsumerGone));
    let (_, retry_at) = f.candidates.failure_snapshot(addr(4)).unwrap();
    assert!(retry_at > Instant::now() + LAGGING_PEER_COOLDOWN - Duration::from_secs(3));
}

#[tokio::test]
async fn ordinary_refill_admits_a_lagging_peer_that_can_resume() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84)]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    let _remote = refill(&mut actor, LAGGARD, 82).await;
    assert!(actor.activation.is_some());
    finish(&mut actor).await;
    assert_eq!(actor.peers.len(), 4);
    assert!(actor.peers.values().any(|peer| peer.addr == LAGGARD));
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn replacement_needs_tenure_output_a_fresh_cover_and_somewhere_to_go() {
    let lagging = [(0, 100), (0, 100), (0, 84), (0, 82)];
    // No candidate to take the slot.
    let mut f = Fixture::new(100, 80, &lagging);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Within the minimum tenure.
    let mut f = Fixture::new(100, 80, &lagging);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(Duration::from_secs(1));
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Before the first output.
    let mut f = Fixture::new(100, 80, &lagging);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.continuity.emitted = 0;
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // The fresh upstreams do not cover the cursor.
    let mut f = Fixture::new(100, 80, &[(90, 100), (90, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // The pool has a free slot: refill handles it.
    let mut f = Fixture::new(100, 80, &lagging[..3]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 3);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_lagging_upstream_stays_while_only_choking_or_unproven_peers_cover_the_cursor() {
    let windows = [(0, 100), (0, 100), (0, 84), (0, 82)];
    // The fresh windows choke us: upstream 4 is our only unchoked source of the cursor.
    let mut f = Fixture::new(100, 80, &windows);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.choke(&[1, 2, 3]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    assert!(actor
        .continuity
        .active_peers
        .any_unchoked_covers(actor.continuity.reasm.next_needed()));
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Unchoked, but nothing delivered from them yet.
    let mut f = Fixture::new(100, 80, &windows);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.unproductive = vec![1, 2];
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // One working fresh cover: a choking laggard goes before an older working one.
    let mut f = Fixture::new(100, 80, &windows);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.choke(&[2, 3]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(
        actor.refresh.probe.as_ref().map(|probe| probe.victim),
        Some(3)
    );
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn the_last_outbound_upstream_stays_when_only_an_adopted_inbound_peer_covers() {
    // Two slots: upstream 1 is fresh but an adopted inbound peer, upstream 2 lags. Alone,
    // the inbound peer would be closed on the same turn and the pool would end.
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 82)]);
    f.policy.max_active_upstreams = 2;
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 100);
    actor.inbound.adopted = Some((1, addr(1)));
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 2);
    assert_eq!(actor.refresh.evictions, 0);

    // With an outbound cover the laggard is eligible for a probe.
    actor.inbound.adopted = None;
    actor.refresh = UpstreamRefresh::starting(Instant::now() - MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(
        actor.refresh.probe.as_ref().map(|probe| probe.victim),
        Some(2)
    );
    assert_eq!(actor.peers.len(), 2);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn trailing_edge_updates_steer_cursor_requests_and_allow_an_evicted_gap_skip() {
    let mut f = Fixture::new(100, 99, &[(80, 100), (80, 100), (80, 100)]);
    f.choke(&[3]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    let mut requests = [1, 2].map(|id| {
        let (commands, requests) = mpsc::channel(64);
        actor.peers.get_mut(&id).unwrap().commands = commands;
        requests
    });
    let trailing_edge = |next: u32| PeerMessage::Unknown {
        id: 10,
        payload: [[0; 4], next.to_be_bytes()].concat(),
    };

    actor.on_message(1, addr(1), trailing_edge(102)).await;
    assert_eq!(
        (actor.peers[&1].min_piece, actor.peers[&1].max_piece),
        (101, 101)
    );
    assert_eq!(actor.continuity.trusted_head(), 100);
    actor.on_message(1, addr(1), trailing_edge(100)).await;
    actor
        .on_message(
            2,
            addr(2),
            PeerMessage::Unknown {
                id: 10,
                payload: 102_u32.to_be_bytes().to_vec(),
            },
        )
        .await;
    assert_eq!(actor.peers[&1].min_piece, 101);
    assert_eq!(actor.peers[&2].min_piece, 80);

    advance_pool_requests(&mut actor.peers, actor.continuity, actor.chunks_per_piece).await;
    let take_pieces = |rx: &mut mpsc::Receiver<PeerCommand>| {
        std::iter::from_fn(|| rx.try_recv().ok())
            .filter_map(|command| match command {
                PeerCommand::RequestPiece { piece, .. } => Some(piece),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(take_pieces(&mut requests[0]), [101]);
    assert!(take_pieces(&mut requests[1]).contains(&99));

    let since = actor.continuity.next_needed_since;
    let timed_out = since + actor.live_recovery.request_timeout();
    assert_eq!(actor.continuity.skip_evicted_gap(timed_out), None);
    for (payload, min_piece) in [
        (b"d2:mid9:max_piecei100e9:min_piecei101eee".as_slice(), 80),
        (b"d2:mid9:max_piecei100e9:min_piecei100eee".as_slice(), 100),
        (b"d2:mid9:max_piecei100e9:min_piecei90eee".as_slice(), 100),
    ] {
        actor
            .on_message(
                2,
                addr(2),
                PeerMessage::Extended {
                    ext_id: 0,
                    payload: payload.to_vec(),
                },
            )
            .await;
        assert_eq!(
            (actor.peers[&2].min_piece, actor.peers[&2].max_piece),
            (min_piece, 100)
        );
    }
    assert_eq!(actor.continuity.skip_evicted_gap(since), None);
    assert_eq!(actor.continuity.skip_evicted_gap(timed_out), Some(100));
    assert_eq!(actor.continuity.reasm.next_needed(), 100);
    assert_eq!(actor.peers.len(), 3);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn one_peer_claiming_a_far_head_cannot_get_the_others_replaced() {
    // The far claim is the highest edge; the corroborated head is the second-highest, so
    // the honest upstreams at 100 are not lagging (#560).
    let mut f = Fixture::new(100, 100, &[(0, 1_000_000), (0, 100), (0, 100), (0, 99)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 100);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn two_colluding_hosts_cannot_get_upstreams_at_the_real_edge_replaced() {
    // Two hosts on different IPs deliver real pieces (they cover the cursor, unchoked and
    // productive) but advertise an edge of 1000, so they corroborate each other. The
    // highest piece anyone delivered is 100: the honest upstreams at 100 are at the real
    // edge and stay (#606).
    let mut f = Fixture::new(100, 100, &[(0, 1000), (0, 1000), (0, 100), (0, 100)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 1000, "corroborated");
    assert_eq!(actor.continuity.received_edge(), 100);
    actor.replace_lagging_upstream(Instant::now());
    assert!(actor.refresh.probe.is_none());
    assert_eq!(actor.peers.len(), 4);
    assert_eq!(actor.refresh.evictions, 0);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // An upstream truly behind what we received is still eligible.
    let mut f = Fixture::new(100, 92, &[(0, 1000), (0, 1000), (0, 100), (0, 94)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(
        actor.refresh.probe.as_ref().map(|probe| probe.victim),
        Some(4)
    );
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[test]
#[ignore = "bounded synthetic measurement; run in release with --ignored --nocapture"]
fn upstream_refresh_measurement() {
    use std::hint::black_box;
    const ITERS: u32 = 200_000;
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let check = Duration::from_secs(1);
    for peers in [4usize, 16, 256] {
        // Every other upstream lags, so the scan finds a victim and checks the cover.
        let views: Vec<_> = (0..peers)
            .map(|i| view(i as u64, if i % 2 == 0 { 100 } else { 82 }))
            .collect();
        for trial in 0..=5 {
            let mut refresh = UpstreamRefresh::starting(base);
            let start = Instant::now();
            for _ in 0..ITERS {
                black_box(refresh.lagging_victim(
                    black_box(now),
                    black_box(freshness(80, 100)),
                    black_box(&views),
                ));
            }
            let scan = start.elapsed().as_nanos() as f64 / f64::from(ITERS);
            // The per-turn cost on a full pool between scans: inspect round state and due.
            let mut refresh = UpstreamRefresh::starting(base);
            refresh.due(now, Duration::from_secs(3600), false);
            let start = Instant::now();
            for _ in 0..ITERS {
                if refresh
                    .probe
                    .as_ref()
                    .is_some_and(|probe| black_box(now) >= probe.deadline)
                {
                    refresh.finish_probe(black_box(now), ProbeOutcome::Exhausted);
                }
                black_box(refresh.due(black_box(now), check, false));
            }
            let idle = start.elapsed().as_nanos() as f64 / f64::from(ITERS);
            if trial > 0 {
                eprintln!(
                    "upstream_refresh peers={peers} trial={trial}: scan {scan:.1} ns/decision, idle {idle:.2} ns/turn"
                );
            }
        }
    }
}

#[tokio::test]
async fn silent_covering_pool_recovers_before_teardown() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(candidate) = listener.local_addr().unwrap() else {
        unreachable!();
    };
    let payload: Vec<u8> = (0..4)
        .flat_map(|cc| {
            let mut packet = [0x55; 188];
            packet[..4].copy_from_slice(&[0x47, 0x01, 0x00, 0x10 | cc]);
            packet
        })
        .collect();
    let mut f = Fixture::with_info(
        100,
        98,
        &[(0, 100), (0, 100), (0, 100), (0, 1000)],
        StreamInfo {
            piece_length: payload.len() as u64,
            chunk_length: (payload.len() / 2) as u64,
            ..info()
        },
    );
    f.policy.request_timeout_ms = 100;
    f.policy.request_check_interval_ms = 10;
    f.policy.stale_upstream_timeout_ms = 3000;
    f.continuity.live_recovery = f.policy;
    f.candidates.learn(candidate, CandidateKind::Pex);
    let output = std::mem::replace(&mut f._output, mpsc::channel(1).1);
    let actor = f.actor(MIN_UPSTREAM_TENURE);
    let peer_count = actor.peer_count.clone();
    let server = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = PeerSession::new(stream);
        peer.accept_handshake([0; 20], |_| true).await.unwrap();
        peer.send_extended_handshake(&candidate_handshake(window(0, 1001)))
            .await
            .unwrap();
        peer.send(&PeerMessage::Unchoke).await.unwrap();
        assert_eq!(peer_count.load(Ordering::Relaxed), 4);
        for (chunk, data) in (0u16..).zip(payload.chunks_exact(payload.len() / 2)) {
            loop {
                let message = peer.read_message().await.unwrap();
                if matches!(message, PeerMessage::Unknown { id: 6, .. }) {
                    assert_eq!(message, chunk_request(98, chunk));
                    break;
                }
            }
            peer.send(&ace_wire::live_codec::build_piece(
                0, 98, chunk, [0; 8], data,
            ))
            .await
            .unwrap();
        }
        peer
    };
    let mut run = std::pin::pin!(actor.run());
    let _peer = tokio::select! {
        _ = &mut run => panic!("pool ended before candidate proof"),
        peer = server => peer,
        _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("no candidate probe before teardown"),
    };
    let mut output = output;
    let receive_piece = async {
        let media = output.recv().await.expect("candidate restored output");
        assert!(!media.discontinuity);
        assert!(!media.bytes.is_empty());
        assert!(payload.starts_with(&media.bytes));
    };
    tokio::select! {
        _ = &mut run => panic!("pool ended before cursor publication"),
        () = receive_piece => {}
        _ = tokio::time::sleep(Duration::from_secs(1)) => panic!("candidate proof did not restore output"),
    }
    drop(output);
    assert!(matches!(run.await, FollowEnd::ConsumerGone));
}

#[test]
fn persistent_choked_zero_output_peer_is_replaced_after_grace_when_covered() {
    let base = Instant::now();
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    let choked = UpstreamView {
        id: 2,
        min_piece: 0,
        max_piece: 100,
        in_flight: 0,
        unchoked: false,
        ever_unchoked: false,
        produced_output: false,
        unanswered_timeouts: 0,
    };
    let peers = [view(1, 100), choked];

    // Before grace: never evict a freshly admitted choked peer.
    let before_grace = base + CHOKED_REPLACE_GRACE - Duration::from_millis(1);
    assert_eq!(refresh.lagging_victim(before_grace, f, &peers), None);
    assert!(!refresh.victim_lags(before_grace, f, &choked));

    // At grace: select the persistent choked zero-output peer even though max_piece == head.
    let at_grace = base + CHOKED_REPLACE_GRACE;
    assert_eq!(refresh.lagging_victim(at_grace, f, &peers), Some(2));
    assert!(refresh.victim_lags(at_grace, f, &choked));

    let unresponsive = UpstreamView {
        unanswered_timeouts: crate::scheduler::UNANSWERED_TIMEOUT_LIMIT,
        ..view(2, 10_000)
    };
    let mixed = [view(1, 100), unresponsive];
    assert_eq!(refresh.lagging_victim(before_grace, f, &mixed), None);
    assert_eq!(refresh.lagging_victim(at_grace, f, &mixed), Some(2));
    assert_eq!(stalled_victim(&mixed, None), Some(2));
    // It goes before a peer that never unchoked us: that one holds none of our requests.
    let never_unchoked = UpstreamView { id: 3, ..choked };
    let both = [view(1, 100), never_unchoked, unresponsive];
    assert_eq!(refresh.lagging_victim(at_grace, f, &both), Some(2));
    assert_eq!(stalled_victim(&both, None), Some(2));
    // When every peer went quiet, for example with the network down, none covers for a swap.
    let quiet = UpstreamView {
        unanswered_timeouts: crate::scheduler::UNANSWERED_TIMEOUT_LIMIT,
        ..view(1, 100)
    };
    assert_eq!(
        refresh.lagging_victim(at_grace, f, &[quiet, unresponsive]),
        None
    );
    // One timeout fewer is an ordinary slow moment of a peer at the live edge.
    let slow = UpstreamView {
        unanswered_timeouts: crate::scheduler::UNANSWERED_TIMEOUT_LIMIT - 1,
        ..unresponsive
    };
    assert_eq!(
        refresh.lagging_victim(at_grace, f, &[view(1, 100), slow]),
        None
    );

    // Swap eligibility accepts a fresh covering peer matching the choked peer's advertised head.
    assert!(!covers_for_swap(f, 100, &window(0, 100), false));
    assert!(covers_for_choked_swap(f, &window(0, 100)));
    assert!(!covers_for_choked_swap(f, &window(81, 100)));
    assert!(!covers_for_choked_swap(f, &window(0, 89)));

    // Without a producing peer covering the cursor, keep the choked peer.
    let uncovered = [choking(view(1, 100)), choked];
    assert_eq!(refresh.lagging_victim(at_grace, f, &uncovered), None);

    // A peer that was previously unchoked (temporarily re-choked) is not treated as choked zero-output.
    let rechoked = UpstreamView {
        ever_unchoked: true,
        ..choked
    };
    assert_eq!(
        refresh.lagging_victim(at_grace, f, &[view(1, 100), rechoked]),
        None
    );
}

#[tokio::test]
async fn stalled_pool_probe_replaces_choked_zero_output_victim_at_same_max_but_rejects_ever_unchoked(
) {
    async fn setup_stalled_actor(victim_ever_unchoked: bool) -> (Fixture, Instant, u64) {
        let mut f = Fixture::new(100, 80, &[(0, 100); 4]);
        f.unproductive = vec![1];
        // Re-register victim 1 without calling set_peer_unchoked(1, true).
        f.continuity
            .register_active_peer(1, addr(1), window(0, 100));
        if victim_ever_unchoked {
            f.continuity.set_peer_unchoked(1, true);
            f.continuity.set_peer_unchoked(1, false);
        }
        let now = Instant::now();
        let timeout = f.policy.request_timeout();
        f.continuity.next_needed_since = f.continuity.output_clock.now(now - timeout * 2);
        f.continuity.last_progress = f.continuity.output_clock.now(now - timeout * 2);
        f.continuity
            .requested_at
            .insert(80, f.continuity.output_clock.now(now - timeout * 2));
        (f, now, 1)
    }

    async fn make_probe_upstream(
        candidate: SocketAddrV4,
        max_piece: u64,
    ) -> (ConnectedUpstream, TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ours = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (remote, _) = listener.accept().await.unwrap();
        (
            ConnectedUpstream {
                session: PeerSession::new(ours),
                addr: candidate,
                window: window(0, max_piece),
                unchoked: false,
                yourip: None,
                client: Default::default(),
            },
            remote,
        )
    }

    // (a) Under stalled_pool && !can_skip, a choked zero-output victim (ever_unchoked == false,
    // !produced_output, past CHOKED_REPLACE_GRACE) is swapped out at max_piece == victim_max.
    let (mut f, now, victim) = setup_stalled_actor(false).await;
    let mut actor = f.actor(CHOKED_REPLACE_GRACE);
    assert!(!actor.continuity.active_peers.ever_unchoked(victim));
    actor.refresh.start_probe(now, victim, true);
    actor.candidates.learn(CANDIDATE, CandidateKind::Pex);
    actor.candidates.learn(addr(1), CandidateKind::Pex);
    let (upstream, remote) = make_probe_upstream(CANDIDATE, 100).await;
    actor.on_probe_receipt(upstream, now, true);
    assert!(
        actor.activation.is_some(),
        "stalled_pool && !can_skip must accept replacement at same max_piece for choked zero-output victim"
    );
    let mut remote = PeerSession::new(remote);
    remote.send(&PeerMessage::Unchoke).await.unwrap();
    let serve = async {
        for (chunk, data) in [(0u16, b"ab"), (1u16, b"cd")] {
            loop {
                let message = remote.read_message().await.unwrap();
                if matches!(message, PeerMessage::Unknown { id: 6, .. }) {
                    assert_eq!(message, chunk_request(80, chunk));
                    break;
                }
            }
            remote
                .send(&ace_wire::live_codec::build_piece(
                    0, 80, chunk, [0; 8], data,
                ))
                .await
                .unwrap();
        }
    };
    tokio::join!(finish(&mut actor), serve);
    assert_eq!(actor.peers.len(), 4);
    assert!(!actor.peers.contains_key(&victim));
    assert!(actor.peers.values().any(|peer| peer.addr == CANDIDATE));
    // Its window was not behind, so its hold stays a fallback that refill can lift.
    assert!(
        actor.candidates.release_choked_holds(Instant::now()),
        "the retired choked victim gets a releasable hold"
    );
    assert_eq!(actor.refresh.evictions, 1);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // (b) Once the victim has ever unchoked (even if now re-choked), the same replacement at
    // max_piece == victim_max is rejected.
    let (mut f, now, victim) = setup_stalled_actor(true).await;
    let mut actor = f.actor(CHOKED_REPLACE_GRACE);
    assert!(actor.continuity.active_peers.ever_unchoked(victim));
    actor.refresh.start_probe(now, victim, true);
    actor.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let (upstream, _remote) = make_probe_upstream(CANDIDATE, 100).await;
    actor.on_probe_receipt(upstream, now, true);
    assert!(
        actor.refresh.probe.is_some(),
        "probe must not be abandoned; victim_max must confirm stalled_pool"
    );
    assert!(
        actor.activation.is_none(),
        "ever_unchoked victim must reject replacement at same max_piece"
    );
    shutdown_peer_runtimes(&mut actor.peers).await;
}
