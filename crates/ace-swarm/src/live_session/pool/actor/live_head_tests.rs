//! Issue #560: one peer's live-head claim must not move playback by itself.
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;

fn runtime(host: u32, id: u16, max_piece: u64) -> (PeerRuntime, mpsc::Receiver<PeerCommand>) {
    let (commands, rx) = mpsc::channel(64);
    let worker = tokio::spawn(std::future::pending::<()>());
    (
        PeerRuntime {
            addr: SocketAddrV4::new(std::net::Ipv4Addr::from(0x0a00_0000 | host), id),
            min_piece: 0,
            max_piece,
            unchoked_peer: false,
            produced_output: false,
            seen_ids: HashSet::new(),
            stats: Default::default(),
            commands,
            worker,
        },
        rx,
    )
}

struct Outcome {
    cursor: u64,
    trusted_head: u64,
    request_head: u64,
    honest_window_resumes: bool,
    honest_requests: Vec<u64>,
}

/// Every peer is honest at `honest_max` except the last one, which then claims `claim`
/// in a single HAVE. Returns where playback and the honest peer's requests end up.
async fn bogus_have(peer_count: u16, honest_max: u64, claim: u32) -> Outcome {
    let hosts: Vec<u32> = (1..=u32::from(peer_count)).collect();
    bogus_haves(&hosts, 1, honest_max, claim).await
}

/// One peer per entry of `hosts` (the host each connects from), all honest at
/// `honest_max`; the last `liars` then each claim `claim` in a HAVE.
async fn bogus_haves(hosts: &[u32], liars: usize, honest_max: u64, claim: u32) -> Outcome {
    let peer_count = hosts.len() as u16;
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
    let prefetch = 4;
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: false,
        prefetch_pieces: prefetch,
        skip_repeats: true,
        live_recovery: policy,
        warm_peers: WarmPeerCache::memory(),
    };
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096)));
    let (tx, _output) = mpsc::channel(1);
    let counters = TestCounters::default();
    let (mut continuity, start) = Continuity::fresh(&info, 0, honest_max, prefetch, policy);
    assert_eq!(start, honest_max - prefetch);
    // Output is already flowing; startup corroboration (#170, #521) is over.
    continuity.emitted = 1;
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let channels = TestChannels::new();
    let window = WireLivePosition {
        min_piece: 0,
        max_piece: honest_max as i64,
        position: 0,
        distance_from_source: 1,
    };
    let mut peers = BTreeMap::new();
    let mut receivers = BTreeMap::new();
    for (id, &host) in (1..=peer_count).zip(hosts) {
        let (peer, commands) = runtime(host, id, honest_max);
        continuity.register_active_peer(id as u64, peer.addr, window);
        continuity.set_peer_unchoked(id as u64, true);
        peers.insert(id as u64, peer);
        receivers.insert(id as u64, commands);
    }
    let liars: Vec<(u64, SocketAddrV4)> = (peer_count as usize - liars + 1..=peer_count as usize)
        .map(|id| (id as u64, peers[&(id as u64)].addr))
        .collect();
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
    let mut actor = PoolActor::for_test(deps, channels, peers);

    for (liar, liar_addr) in liars {
        actor
            .on_message(liar, liar_addr, PeerMessage::Have(claim))
            .await;
    }

    let mut honest_requests = Vec::new();
    while let Ok(command) = receivers.get_mut(&1).unwrap().try_recv() {
        if let PeerCommand::RequestPiece { piece, .. } = command {
            honest_requests.push(piece);
        }
    }
    let outcome = Outcome {
        cursor: actor.continuity.reasm.next_needed(),
        trusted_head: actor.continuity.head,
        request_head: actor.continuity.request_head(),
        honest_window_resumes: actor.continuity.window_can_resume(&window),
        honest_requests,
    };
    shutdown_peer_runtimes(&mut actor.peers).await;
    outcome
}

#[tokio::test]
async fn one_peer_claiming_a_far_head_does_not_move_playback_off_the_honest_peers() {
    let outcome = bogus_have(2, 100, 1_000_000).await;
    assert_eq!(
        outcome.cursor, 96,
        "an uncorroborated head must not skip playback past pieces the honest peer holds"
    );
    assert_eq!(outcome.trusted_head, 100);
    assert!(
        outcome.honest_window_resumes,
        "the honest peer's window must still be able to serve the cursor"
    );
    assert!(
        !outcome.honest_requests.is_empty()
            && outcome
                .honest_requests
                .iter()
                .all(|piece| (96..=100).contains(piece)),
        "the honest peer keeps serving the cursor: {:?}",
        outcome.honest_requests
    );
    // The liar may still be asked for pieces inside its own claimed window.
    assert_eq!(outcome.request_head, 1_000_000);
}

#[tokio::test]
async fn a_lone_peer_moves_the_trusted_head_by_at_most_one_request_horizon() {
    let outcome = bogus_have(1, 100, 1_000_000).await;
    let step = LiveRecoveryConfig::default().max_piece_advance;
    assert_eq!(outcome.trusted_head, 100 + step);
    assert_eq!(outcome.cursor, 100 + step - 4);
    assert_eq!(outcome.request_head, 1_000_000);
}

#[tokio::test]
async fn a_lone_peer_advancing_normally_is_trusted_in_full() {
    let outcome = bogus_have(1, 100, 101).await;
    assert_eq!(outcome.trusted_head, 101);
    assert_eq!(outcome.cursor, 97);
}

/// #598: two connections to one host (a second port learned through peer exchange, or
/// two outbound candidates on one host) are one vote, so they cannot corroborate each
/// other's far claim and skip playback past the honest host.
#[tokio::test]
async fn two_connections_from_one_host_cannot_corroborate_a_far_head() {
    let outcome = bogus_haves(&[1, 2, 2], 2, 100, 1_000_000).await;
    assert_eq!(outcome.trusted_head, 100);
    assert_eq!(
        outcome.cursor, 96,
        "one host's two sockets must not skip playback past the honest host"
    );
    assert!(outcome.honest_window_resumes);

    // Two distinct hosts agreeing is corroboration, as before.
    let outcome = bogus_haves(&[1, 2, 3], 2, 100, 101).await;
    assert_eq!(outcome.trusted_head, 101);
}
