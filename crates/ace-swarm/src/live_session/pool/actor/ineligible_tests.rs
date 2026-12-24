//! Issue #602: a piece the reassembler completes but cannot publish (its chunks disagree
//! on the live header, so it is not eligible) must still be completed in the scheduler.
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;

struct Run {
    /// Pieces outstanding in the scheduler once piece 1 has completed.
    in_flight: usize,
    /// Whether piece 1 still has a retransmit timer.
    retransmit_armed: bool,
    /// Whether the reassembler holds piece 1 for output.
    held: bool,
    /// Whether piece 1 is eligible for publication.
    eligible: bool,
    /// Whether piece 1 was queued for publication.
    publication_needed: bool,
    /// Pieces requested again after piece 1 completed.
    re_requested: Vec<u64>,
}

const ADDR: SocketAddrV4 = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1);

/// A steady-state pool with one unchoked peer (id 1) advertising pieces 0 and 1; `f`
/// gets the actor and that peer's command queue.
async fn with_actor<R>(
    f: impl AsyncFnOnce(&mut PoolActor<'_>, &mut mpsc::Receiver<PeerCommand>) -> R,
) -> R {
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096)));
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 2,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let identity = Identity::generate();
    let policy = LiveRecoveryConfig::default();
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: true,
        prefetch_pieces: 0,
        skip_repeats: true,
        live_recovery: policy,
        warm_peers: WarmPeerCache::memory(),
    };
    let (tx, _output) = mpsc::channel(8);
    let counters = TestCounters::default();
    let (mut continuity, _) = Continuity::fresh(&info, 0, 1, 1, policy);
    assert!(continuity.startup_deadline.is_none(), "steady state");
    assert_eq!(continuity.reasm.next_needed(), 0);
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let channels = TestChannels::new();
    let addr = ADDR;
    let (commands, mut requests) = mpsc::channel(64);
    let peer = PeerRuntime {
        addr,
        min_piece: 0,
        max_piece: 1,
        unchoked_peer: false,
        produced_output: false,
        seen_ids: HashSet::new(),
        stats: Default::default(),
        commands,
        worker: tokio::spawn(std::future::pending::<()>()),
    };
    continuity.register_active_peer(
        1,
        addr,
        WireLivePosition {
            min_piece: 0,
            max_piece: 1,
            position: 0,
            distance_from_source: 1,
        },
    );
    continuity.set_peer_unchoked(1, true);
    let deps = TestDeps {
        info: &info,
        identity: &identity,
        seed: &seed,
        store: &store,
        tx: &tx,
        counters: &counters,
        candidates: &mut candidates,
        discovery_run: &mut discovery,
        continuity: &mut continuity,
    };
    let mut actor = PoolActor::for_test(deps, channels, BTreeMap::from([(1, peer)]));
    let result = f(&mut actor, &mut requests).await;
    shutdown_peer_runtimes(&mut actor.peers).await;
    result
}

/// A live chunk of `piece` as the wire carries it: the piece index rides in `begin`.
fn chunk_message(piece: u32, chunk: u16, header: [u8; 8]) -> PeerMessage {
    let mut block = header.to_vec();
    block.extend(chunk.to_be_bytes());
    block.extend([chunk as u8; 2]);
    PeerMessage::Piece {
        index: 0,
        begin: piece,
        block,
    }
}

/// One peer is asked for pieces 0 and 1. Piece 1 arrives whole while the cursor piece 0
/// is still missing, its second chunk carrying `second_header`.
async fn complete_piece_one(second_header: [u8; 8]) -> Run {
    with_actor(async |actor, requests| {
        advance_pool_requests(&mut actor.peers, actor.continuity, 2).await;
        let mut first = Vec::new();
        while let Ok(PeerCommand::RequestPiece { piece, .. }) = requests.try_recv() {
            first.push(piece);
        }
        assert_eq!(first, vec![0, 1]);
        for (chunk, header) in [(0u16, [0; 8]), (1, second_header)] {
            actor
                .on_message(1, ADDR, chunk_message(1, chunk, header))
                .await;
        }
        complete_piece_one_report(actor, requests).await
    })
    .await
}

async fn complete_piece_one_report(
    actor: &mut PoolActor<'_>,
    requests: &mut mpsc::Receiver<PeerCommand>,
) -> Run {
    let in_flight = actor.continuity.scheduler.in_flight_count();
    let retransmit_armed = actor.continuity.requested_at.contains_key(&1);
    let c = &*actor.continuity;
    let (held, eligible, publication_needed) = (
        c.reasm.ready_piece(1).is_some(),
        c.reasm.completed_live_piece(1).is_some(),
        c.publication.contains_key(&1),
    );
    // Run the retransmit tick well past the request timeout: an outstanding piece 1
    // would be requested again.
    let later = Instant::now() + Duration::from_secs(3600);
    retransmit_stalled_requests(&mut actor.peers, actor.continuity, 2, later).await;
    let mut re_requested = Vec::new();
    while let Ok(command) = requests.try_recv() {
        if let PeerCommand::RequestPiece { piece, .. } = command {
            re_requested.push(piece);
        }
    }
    Run {
        in_flight,
        retransmit_armed,
        held,
        eligible,
        publication_needed,
        re_requested,
    }
}

#[tokio::test]
async fn held_piece_ineligible_for_publication_is_not_requested_again() {
    let run = complete_piece_one([1; 8]).await;
    assert!(run.held, "the reassembler holds the piece for playback");
    assert!(!run.eligible, "mismatched headers make it ineligible");
    assert!(!run.publication_needed, "publication still rejects it");
    assert!(!run.retransmit_armed, "its retransmit timer must stop");
    assert_eq!(run.in_flight, 1, "only the cursor piece stays requested");
    assert!(
        !run.re_requested.contains(&1),
        "a held piece must not be downloaded again: {:?}",
        run.re_requested
    );
}

#[tokio::test]
async fn held_eligible_piece_is_published_and_not_requested_again() {
    let run = complete_piece_one([0; 8]).await;
    assert!(run.held);
    assert!(run.eligible);
    assert!(run.publication_needed);
    assert!(!run.retransmit_armed);
    assert_eq!(run.in_flight, 1);
    assert!(!run.re_requested.contains(&1), "{:?}", run.re_requested);
}

/// Bounded synthetic benchmark of the pool's per-chunk receive path (#602): each piece
/// arrives as two live chunks plus a duplicate of its last chunk (the retransmit case),
/// through `on_message`, and output then drains it. The completing chunk and the
/// duplicate take the scheduler-completion branch this issue changed.
#[tokio::test]
#[ignore = "bounded synthetic pool chunk receive benchmark; run explicitly in release mode"]
async fn pool_chunk_receive_measurement() {
    const PIECES: u32 = 200_000;
    let messages: Vec<_> = (0..PIECES)
        .flat_map(|piece| {
            [
                chunk_message(piece, 0, [0; 8]),
                chunk_message(piece, 1, [0; 8]),
                chunk_message(piece, 1, [0; 8]),
            ]
        })
        .collect();
    for trial in 0..=5 {
        let messages = messages.clone();
        let elapsed = with_actor(async |actor, requests| {
            let start = Instant::now();
            for (i, m) in messages.into_iter().enumerate() {
                actor.on_message(1, ADDR, m).await;
                if i % 3 == 2 {
                    std::hint::black_box(actor.continuity.reasm.take_ready_piece());
                    actor.publication = None;
                    actor.continuity.publication.clear();
                    while requests.try_recv().is_ok() {}
                }
            }
            let elapsed = start.elapsed();
            assert_eq!(actor.continuity.reasm.next_needed(), u64::from(PIECES));
            elapsed
        })
        .await;
        if trial > 0 {
            eprintln!(
                "trial={trial} pieces={PIECES} chunks={} ns_per_chunk={:.1}",
                PIECES * 3,
                elapsed.as_nanos() as f64 / (PIECES as f64 * 3.0)
            );
        }
    }
}

#[tokio::test]
async fn repeated_unchokes_log_only_on_state_change() {
    if std::env::var_os("OUTPACE_S6_UNCHOKE_CHILD").is_some() {
        with_actor(async |actor, _requests| {
            for _ in 0..2 {
                actor.on_message(1, ADDR, PeerMessage::Choke).await;
                for _ in 0..500 {
                    actor.on_message(1, ADDR, PeerMessage::Unchoke).await;
                }
            }
        })
        .await;
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .env("OUTPACE_S6_UNCHOKE_CHILD", "1")
        .args([
            "--exact",
            "live_session::pool::actor::ineligible_tests::repeated_unchokes_log_only_on_state_change",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let count = stderr
        .lines()
        .filter(|line| line.contains("UNCHOKE -> scheduling"))
        .count();
    assert_eq!(count, 2, "one line for each time the peer unchoked us");
}
