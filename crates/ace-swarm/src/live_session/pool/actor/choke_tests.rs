//! Issue #764: a live `Choke` releases pieces that peer alone held, so another
//! unchoked peer can fetch them without waiting out the request timeout. A #561
//! solo piece stays with its owner.
use super::super::super::EffectiveInstant;
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;

const PIECE: u64 = 0;

fn addr(host: u8) -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, host), 1)
}

fn window() -> WireLivePosition {
    WireLivePosition {
        min_piece: 0,
        max_piece: 0,
        position: 0,
        distance_from_source: 1,
    }
}

fn peer(host: u8) -> (PeerRuntime, mpsc::Receiver<PeerCommand>) {
    let (commands, requests) = mpsc::channel(64);
    (
        PeerRuntime {
            addr: addr(host),
            min_piece: 0,
            max_piece: 0,
            unchoked_peer: false,
            produced_output: false,
            seen_ids: HashSet::new(),
            stats: Default::default(),
            commands,
            worker: tokio::spawn(std::future::pending()),
        },
        requests,
    )
}

fn take_requests(requests: &mut mpsc::Receiver<PeerCommand>) -> Vec<u64> {
    let mut pieces = Vec::new();
    while let Ok(command) = requests.try_recv() {
        match command {
            PeerCommand::RequestPiece { piece, .. } => pieces.push(piece),
            other => panic!("unexpected command: {other:?}"),
        }
    }
    pieces
}

/// `peers` unchoked peers, ids `1..=peers`, each advertising only piece 0.
async fn with_peers<R>(
    peers: u64,
    f: impl AsyncFnOnce(&mut PoolActor<'_>, &mut [mpsc::Receiver<PeerCommand>]) -> R,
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
    assert_eq!(
        policy.request_timeout(),
        Duration::from_millis(1500),
        "the request timeout stays the engine default"
    );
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
    let (mut continuity, _) = Continuity::fresh(&info, 0, 0, 0, policy);
    assert!(continuity.startup_deadline.is_none(), "steady state");
    assert_eq!(continuity.reasm.next_needed(), PIECE);
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let channels = TestChannels::new();
    let mut runtimes = BTreeMap::new();
    let mut requests = Vec::new();
    for id in 1..=peers {
        let (runtime, request_rx) = peer(id as u8);
        let endpoint = runtime.addr;
        continuity.register_active_peer(id, endpoint, window());
        runtimes.insert(id, runtime);
        requests.push(request_rx);
    }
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
    let mut actor = PoolActor::for_test(deps, channels, runtimes);
    let result = f(&mut actor, &mut requests).await;
    shutdown_peer_runtimes(&mut actor.peers).await;
    result
}

#[tokio::test]
async fn choke_reassigns_an_ordinary_piece_to_another_unchoked_peer() {
    with_peers(2, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (owner, other) = (&mut first[0], &mut rest[0]);
        actor.on_message(1, addr(1), PeerMessage::Unchoke).await;
        assert_eq!(take_requests(owner), vec![PIECE]);
        actor.on_message(2, addr(2), PeerMessage::Unchoke).await;
        assert!(
            take_requests(other).is_empty(),
            "the piece is already requested from peer 1"
        );

        let started = Instant::now();
        actor.on_message(1, addr(1), PeerMessage::Choke).await;
        assert!(
            started.elapsed() < actor.continuity.live_recovery.request_timeout(),
            "reassignment must not wait out the request timeout"
        );
        assert_eq!(actor.continuity.active_peers.in_flight_count(1), 0);
        assert_eq!(take_requests(owner), Vec::<u64>::new());
        assert_eq!(take_requests(other), vec![PIECE]);
        assert!(actor.continuity.requested_at.contains_key(&PIECE));
        assert_eq!(actor.continuity.scheduler.in_flight_count(), 1);
        assert_eq!(actor.loss_count, 0);
    })
    .await;
}

#[tokio::test]
async fn choke_then_unchoke_reissues_the_piece_to_the_same_peer() {
    with_peers(1, async |actor, requests| {
        let owner = &mut requests[0];
        actor.on_message(1, addr(1), PeerMessage::Choke).await;
        assert!(
            take_requests(owner).is_empty(),
            "a choke with nothing in flight schedules nothing"
        );
        actor.on_message(1, addr(1), PeerMessage::Unchoke).await;
        assert_eq!(take_requests(owner), vec![PIECE]);
        actor.continuity.reasm.add_block(PIECE, 0, &[1, 2]).unwrap();

        actor.on_message(1, addr(1), PeerMessage::Choke).await;
        assert_eq!(actor.continuity.active_peers.in_flight_count(1), 0);
        assert!(!actor.continuity.requested_at.contains_key(&PIECE));
        assert_eq!(actor.continuity.scheduler.in_flight_count(), 0);
        assert!(take_requests(owner).is_empty());

        actor.on_message(1, addr(1), PeerMessage::Unchoke).await;
        assert_eq!(take_requests(owner), vec![PIECE]);
        actor.continuity.reasm.add_block(PIECE, 2, &[3, 4]).unwrap();
        assert_eq!(
            actor.continuity.reasm.ready_piece(PIECE),
            Some(&[1, 2, 3, 4][..]),
            "bytes already received from this peer survive the choke"
        );
    })
    .await;
}

#[tokio::test]
async fn choke_keeps_a_solo_piece_with_its_owner() {
    with_peers(2, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (owner, other) = (&mut first[0], &mut rest[0]);
        actor.on_message(1, addr(1), PeerMessage::Unchoke).await;
        assert_eq!(take_requests(owner), vec![PIECE]);
        actor.on_message(2, addr(2), PeerMessage::Unchoke).await;
        assert!(take_requests(other).is_empty());

        let now = EffectiveInstant(Instant::now());
        assert!(actor.continuity.solo.mark(PIECE));
        assert!(!actor.continuity.solo.assign(PIECE, 1, addr(1), now));
        assert!(actor.continuity.solo.owned_by(PIECE, 1, addr(1)));
        actor.continuity.reasm.add_block(PIECE, 0, &[1, 2]).unwrap();

        actor.on_message(1, addr(1), PeerMessage::Choke).await;
        assert_eq!(actor.continuity.active_peers.in_flight_count(1), 0);
        assert_eq!(actor.continuity.active_peers.in_flight_count(2), 0);
        assert!(actor.continuity.scheduler.is_requested(PIECE));
        assert!(!actor.continuity.requested_at.contains_key(&PIECE));
        assert!(
            take_requests(other).is_empty(),
            "a solo piece must not move to a second peer on choke"
        );
        advance_pool_requests(&mut actor.peers, actor.continuity, 2).await;
        assert!(
            take_requests(other).is_empty(),
            "a later scheduling tick must still leave the solo piece with its owner"
        );
        assert!(actor.continuity.reasm.ready_piece(PIECE).is_none());

        actor.on_message(1, addr(1), PeerMessage::Unchoke).await;
        assert_eq!(take_requests(owner), vec![PIECE]);
        assert!(take_requests(other).is_empty());
        assert!(actor.continuity.solo.owned_by(PIECE, 1, addr(1)));
        actor.continuity.reasm.add_block(PIECE, 2, &[3, 4]).unwrap();
        assert_eq!(
            actor.continuity.reasm.ready_piece(PIECE),
            Some(&[1, 2, 3, 4][..]),
            "the owner's partial bytes are not discarded or mixed"
        );
        assert_eq!(actor.loss_count, 0);
    })
    .await;
}
