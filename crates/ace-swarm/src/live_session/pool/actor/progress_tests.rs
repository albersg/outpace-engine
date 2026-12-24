//! Issue #824: a peer that keeps delivering chunks is slow, not silent. A chunk of piece Y
//! keeps Y and the pieces above Y that the peer holds from being requested from it again every
//! request timeout, and keeps the pool it feeds from going stale. A piece below Y gets nothing
//! from it. A silent peer's pieces still move on, the next needed piece still gets its
//! backup request (#787), and a #561 solo piece is attributed to its owner alone.
use super::super::super::EffectiveInstant;
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;

/// Pieces 0 to 2, four chunks each.
const LAST_PIECE: u64 = 2;
const CHUNKS: u16 = 4;

fn addr(host: u8) -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, host), 1)
}

fn peer(host: u8, max_piece: u64, queue: usize) -> (PeerRuntime, mpsc::Receiver<PeerCommand>) {
    let (commands, requests) = mpsc::channel(queue);
    (
        PeerRuntime {
            addr: addr(host),
            min_piece: 0,
            max_piece,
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
    pieces.sort();
    pieces
}

fn chunk_message(piece: u32, chunk: u16) -> PeerMessage {
    let mut block = [0u8; 8].to_vec();
    block.extend(chunk.to_be_bytes());
    block.extend([chunk as u8; 2]);
    PeerMessage::Piece {
        index: 0,
        begin: piece,
        block,
    }
}

/// A truncated chunk with one byte where the pool expects two.
fn short_chunk_message(piece: u32, chunk: u16) -> PeerMessage {
    let mut block = [0u8; 8].to_vec();
    block.extend(chunk.to_be_bytes());
    block.push(chunk as u8);
    PeerMessage::Piece {
        index: 0,
        begin: piece,
        block,
    }
}

fn has_chunk(continuity: &Continuity, piece: u64, peer: u64) -> bool {
    continuity
        .chunk_at
        .iter()
        .any(|entry| entry.0 == piece && entry.1 == peer)
}

fn ago(continuity: &Continuity, age: Duration) -> EffectiveInstant {
    continuity.output_clock.now(
        Instant::now()
            .checked_sub(age)
            .expect("monotonic clock older than the offset"),
    )
}

/// `peers` peers, ids `1..=peers`, each advertising pieces `0..=max_piece` and unchoked.
async fn with_peers<R>(
    peers: u64,
    max_piece: u64,
    f: impl AsyncFnOnce(&mut PoolActor<'_>, &mut [mpsc::Receiver<PeerCommand>]) -> R,
) -> R {
    with_queues(peers, max_piece, 64, f).await
}

/// [`with_peers`] with `queue` command slots per peer.
async fn with_queues<R>(
    peers: u64,
    max_piece: u64,
    queue: usize,
    f: impl AsyncFnOnce(&mut PoolActor<'_>, &mut [mpsc::Receiver<PeerCommand>]) -> R,
) -> R {
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(8, 2, 4096)));
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 8,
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
    let (mut continuity, _) = Continuity::fresh(&info, 0, max_piece, max_piece, policy);
    assert!(continuity.startup_deadline.is_none(), "steady state");
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let mut runtimes = BTreeMap::new();
    let mut requests = Vec::new();
    for id in 1..=peers {
        let (runtime, request_rx) = peer(id as u8, max_piece, queue);
        continuity.register_active_peer(
            id,
            runtime.addr,
            WireLivePosition {
                min_piece: 0,
                max_piece: max_piece as i64,
                position: 0,
                distance_from_source: 1,
            },
        );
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
    let mut actor = PoolActor {
        chunks_per_piece: CHUNKS,
        ..PoolActor::for_test(deps, TestChannels::new(), runtimes)
    };
    for id in 1..=peers {
        actor
            .on_message(id, addr(id as u8), PeerMessage::Unchoke)
            .await;
    }
    let result = f(&mut actor, &mut requests).await;
    shutdown_peer_runtimes(&mut actor.peers).await;
    result
}

/// Every request of the pool made `age` old: a piece the clock would long have given up on.
fn age_requests(continuity: &mut Continuity, age: Duration) -> EffectiveInstant {
    let old = ago(continuity, age);
    for at in continuity.requested_at.values_mut() {
        *at = old;
    }
    old
}

#[tokio::test]
async fn a_slow_sole_peer_that_delivers_is_not_asked_again_for_its_pieces() {
    with_peers(1, LAST_PIECE, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1, 2]);
        let old = age_requests(actor.continuity, Duration::from_secs(10));

        // Chunk 0 of piece 0 arrives: the peer is working through its queue.
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        let when = Instant::now() + Duration::from_secs(1);
        let lost =
            retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert!(lost.is_empty());
        assert!(
            take_requests(&mut requests[0]).is_empty(),
            "no whole-piece re-request while the peer delivers"
        );
        assert!(
            [0, 1, 2]
                .iter()
                .all(|piece| actor.continuity.requested_at[piece] == old),
            "the assignment time is kept: the hedge and the delivery rate read it"
        );
        assert_eq!(actor.continuity.active_peers.in_flight_count(1), 3);
        assert_eq!(actor.continuity.scheduler.in_flight_count(), 3);

        // Every further chunk keeps it going: the clock is silence, not age.
        actor.on_message(1, addr(1), chunk_message(1, 0)).await;
        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert!(take_requests(&mut requests[0]).is_empty());
    })
    .await;
}

#[tokio::test]
async fn a_sole_peer_that_goes_silent_is_asked_again_after_the_request_timeout() {
    with_peers(1, LAST_PIECE, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1, 2]);
        age_requests(actor.continuity, Duration::from_secs(10));
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        // The request timeout is 1.5 s: after 2 s without a chunk the peer is silent.
        let when = Instant::now() + Duration::from_secs(2);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        let again = take_requests(&mut requests[0]);
        assert!(
            again.contains(&1) && again.contains(&2),
            "the pieces it never started come again: {again:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn without_any_chunk_the_pieces_are_asked_again_as_before() {
    with_peers(1, LAST_PIECE, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1, 2]);
        age_requests(actor.continuity, Duration::from_secs(10));
        let when = Instant::now();
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1, 2]);
    })
    .await;
}

/// Peer 1 is unchoked first and takes the whole window; peer 2 can take pieces but holds none.
#[tokio::test]
async fn a_delivering_peers_pieces_go_to_another_peer_once_and_are_not_asked_again() {
    with_peers(2, LAST_PIECE, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (slow, other) = (&mut first[0], &mut rest[0]);
        assert_eq!(take_requests(slow), vec![0, 1, 2]);
        assert!(take_requests(other).is_empty());
        age_requests(actor.continuity, Duration::from_secs(10));

        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert_eq!(
            take_requests(other),
            vec![0, 1, 2],
            "another peer can take them: the cross-peer retry stays"
        );
        assert!(
            take_requests(slow).is_empty(),
            "the peer that delivers is not asked for them again"
        );

        // Both peers hold every piece now. The slow one is still delivering.
        actor.on_message(1, addr(1), chunk_message(1, 0)).await;
        age_requests(actor.continuity, Duration::from_secs(10));
        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert!(take_requests(slow).is_empty());
        assert!(
            take_requests(other).is_empty(),
            "nothing is asked of anyone again while a holder delivers"
        );
    })
    .await;
}

#[tokio::test]
async fn a_silent_peers_pieces_go_to_another_peer_and_are_asked_again_while_it_stays_silent() {
    with_peers(2, LAST_PIECE, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (silent, other) = (&mut first[0], &mut rest[0]);
        assert_eq!(take_requests(silent), vec![0, 1, 2]);
        age_requests(actor.continuity, Duration::from_secs(10));

        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert_eq!(take_requests(other), vec![0, 1, 2]);
        assert!(take_requests(silent).is_empty());

        age_requests(actor.continuity, Duration::from_secs(10));
        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        let again = [take_requests(silent), take_requests(other)].concat();
        assert!(
            !again.is_empty(),
            "nobody delivered: the pieces are asked again"
        );
    })
    .await;
}

#[tokio::test]
async fn the_next_needed_piece_still_gets_its_backup_from_a_delivering_peer() {
    with_peers(2, 0, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (owner, backup) = (&mut first[0], &mut rest[0]);
        assert_eq!(take_requests(owner), vec![0], "peer 1 holds the cursor");
        assert!(take_requests(backup).is_empty());
        // 0.8 s old: past the half-timeout hedge, before the request timeout.
        age_requests(actor.continuity, Duration::from_millis(800));
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;

        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, Instant::now())
            .await;
        assert_eq!(take_requests(backup), vec![0], "the backup request (#787)");
        assert!(take_requests(owner).is_empty());
        assert_eq!(actor.continuity.hedged_cursor, Some(0));
    })
    .await;
}

#[tokio::test]
async fn a_chunk_does_not_move_the_request_time_the_delivery_rate_is_measured_from() {
    with_peers(1, LAST_PIECE, async |actor, _requests| {
        let old = age_requests(actor.continuity, Duration::from_secs(1));
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        assert_eq!(actor.continuity.requested_at[&0], old);
        for chunk in 1..CHUNKS {
            actor.on_message(1, addr(1), chunk_message(0, chunk)).await;
        }
        assert!(
            !actor.continuity.requested_at.contains_key(&0),
            "a whole piece ends its clock"
        );
        assert_eq!(actor.continuity.requested_at[&1], old);
    })
    .await;
}

#[tokio::test]
async fn a_chunk_of_a_piece_already_held_does_not_count_as_delivery() {
    with_peers(2, LAST_PIECE, async |actor, _requests| {
        // Piece 1 arrives whole from peer 1; peer 2 then repeats a chunk of it.
        for chunk in 0..CHUNKS {
            actor.on_message(1, addr(1), chunk_message(1, chunk)).await;
        }
        actor.continuity.chunk_at.clear();
        let before = actor.continuity.last_chunk;
        actor.on_message(2, addr(2), chunk_message(1, 1)).await;
        assert!(actor.continuity.chunk_at.is_empty());
        assert_eq!(actor.continuity.last_chunk, before);
    })
    .await;
}

#[tokio::test]
async fn a_repeated_chunk_of_an_unfinished_piece_does_not_count_as_delivery() {
    with_peers(1, LAST_PIECE, async |actor, _requests| {
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        assert!(has_chunk(actor.continuity, 0, 1));
        actor.continuity.chunk_at.clear();
        actor.continuity.last_chunk = Some(ago(actor.continuity, Duration::from_secs(5)));
        let before = actor.continuity.last_chunk;

        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        assert!(actor.continuity.chunk_at.is_empty(), "the same chunk again");
        assert_eq!(actor.continuity.last_chunk, before);

        actor.on_message(1, addr(1), chunk_message(0, 1)).await;
        assert!(has_chunk(actor.continuity, 0, 1), "a new one");
        assert!(actor.continuity.last_chunk > before);
    })
    .await;
}

/// A peer holds pieces 0, 1 and 2 and keeps sending piece 1. Piece 2 is queued behind it and
/// is on its way; piece 0 is not: the peer may never send it.
#[tokio::test]
async fn a_chunk_protects_its_piece_and_those_queued_above_it_but_not_those_below() {
    with_peers(1, LAST_PIECE, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1, 2]);
        age_requests(actor.continuity, Duration::from_secs(10));
        actor.on_message(1, addr(1), chunk_message(1, 0)).await;

        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert_eq!(
            take_requests(&mut requests[0]),
            vec![0],
            "only the piece below the one being sent is asked again"
        );

        // More of piece 1 does not change that for piece 0, and piece 2 stays protected.
        age_requests(actor.continuity, Duration::from_secs(10));
        actor.on_message(1, addr(1), chunk_message(1, 1)).await;
        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert_eq!(take_requests(&mut requests[0]), vec![0]);

        // A chunk of piece 0 itself protects all three again.
        age_requests(actor.continuity, Duration::from_secs(10));
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert!(take_requests(&mut requests[0]).is_empty());
    })
    .await;
}

#[tokio::test]
async fn a_chunk_keeps_a_receiving_pool_from_going_stale() {
    with_peers(1, LAST_PIECE, async |actor, _requests| {
        let c = &mut *actor.continuity;
        c.emitted = 1;
        c.first_output = FirstOutput::Done;
        c.last_progress = ago(c, Duration::from_secs(11));
        c.last_chunk = None;
        match c.output_budget(Instant::now()) {
            OutputBudget::Remaining(left) => assert!(left < Duration::from_millis(1_500)),
            other => panic!("the pool is about to go stale: {other:?}"),
        }

        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        match actor.continuity.output_budget(Instant::now()) {
            OutputBudget::Remaining(left) => assert!(
                left > Duration::from_millis(11_500),
                "a chunk restarts the stale clock: {left:?}"
            ),
            other => panic!("the pool is receiving: {other:?}"),
        }
        assert!(
            actor.continuity.last_progress < ago(actor.continuity, Duration::from_secs(10)),
            "only output moves the clock other decisions read"
        );
    })
    .await;
}

#[tokio::test]
async fn a_pool_that_receives_nothing_still_goes_stale() {
    with_peers(1, LAST_PIECE, async |actor, _requests| {
        let c = &mut *actor.continuity;
        c.emitted = 1;
        c.first_output = FirstOutput::Done;
        c.last_progress = ago(c, Duration::from_secs(13));
        c.last_chunk = Some(ago(c, Duration::from_secs(13)));
        assert_eq!(c.output_budget(Instant::now()), OutputBudget::Expired);
    })
    .await;
}

#[tokio::test]
async fn only_the_owner_of_a_solo_piece_counts_as_delivering_it() {
    with_peers(2, 0, async |actor, _requests| {
        let now = actor.continuity.output_clock.now(Instant::now());
        assert!(actor.continuity.solo.mark(0));
        assert!(!actor.continuity.solo.assign(0, 1, addr(1), now));

        actor.on_message(2, addr(2), chunk_message(0, 0)).await;
        assert!(
            actor.continuity.chunk_at.is_empty(),
            "a chunk of a solo piece from another peer is dropped, not counted"
        );
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        assert!(has_chunk(actor.continuity, 0, 1));
        assert!(!has_chunk(actor.continuity, 0, 2));
    })
    .await;
}

/// Peer 1 holds pieces 0 to 2 and delivers piece 0; peer 2 has room for one more request only.
/// One of the three due pieces can go to peer 2; the other two must not come back to peer 1.
#[tokio::test]
async fn backup_room_is_counted_once_for_all_the_due_pieces() {
    with_queues(2, LAST_PIECE, 3, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (slow, other) = (&mut first[0], &mut rest[0]);
        assert_eq!(take_requests(slow), vec![0, 1, 2]);
        // Two commands already queued for peer 2 (pieces far above the window): one slot is left.
        for piece in [100, 101] {
            actor.peers[&2]
                .commands
                .try_send(PeerCommand::RequestPiece {
                    piece,
                    chunks_per_piece: CHUNKS,
                })
                .unwrap();
        }
        age_requests(actor.continuity, Duration::from_secs(10));
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;

        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        let backups: Vec<u64> = take_requests(other)
            .into_iter()
            .filter(|piece| *piece < 100)
            .collect();
        assert_eq!(backups, vec![0], "the one free slot takes the lowest piece");
        assert!(
            take_requests(slow).is_empty(),
            "the pieces no backup took stay protected, not asked of the peer that delivers"
        );
    })
    .await;
}

/// The peer completes piece 0 while 1 and 2 wait behind it, and output moves the cursor on
/// before the next sweep: the chunk still shows the peer is working through its queue.
#[tokio::test]
async fn a_chunk_still_protects_the_pieces_above_it_after_the_cursor_passes_its_piece() {
    with_peers(1, LAST_PIECE, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1, 2]);
        age_requests(actor.continuity, Duration::from_secs(10));
        for chunk in 0..CHUNKS {
            actor.on_message(1, addr(1), chunk_message(0, chunk)).await;
        }
        // Output takes the piece; nothing is left to publish, so the pool is not on hold.
        assert!(actor.continuity.reasm.take_ready_piece().is_some());
        actor.publication = None;
        actor.continuity.publication.clear();
        assert_eq!(actor.continuity.reasm.next_needed(), 1);

        let when = Instant::now() + Duration::from_secs(1);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert!(
            take_requests(&mut requests[0]).is_empty(),
            "pieces 1 and 2 are on their way within one request timeout of the last chunk"
        );

        // Once the request timeout has passed without another chunk they are asked again.
        let when = Instant::now() + Duration::from_secs(2);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert_eq!(take_requests(&mut requests[0]), vec![1, 2]);
    })
    .await;
}

/// Four one-byte chunks never fill the piece. Sent over and over they are the same bytes
/// again, however many times the pool's chunk bookkeeping is cleared.
#[tokio::test]
async fn short_chunks_sent_again_and_again_do_not_keep_the_pool_from_going_stale() {
    with_peers(1, LAST_PIECE, async |actor, _requests| {
        for chunk in 0..CHUNKS {
            actor
                .on_message(1, addr(1), short_chunk_message(0, chunk))
                .await;
        }
        assert!(
            actor.continuity.reasm.ready_piece(0).is_none(),
            "four bytes of eight"
        );
        assert!(!has_chunk(actor.continuity, 0, 1));
        actor.continuity.chunk_at.clear();
        actor.continuity.last_chunk = Some(ago(actor.continuity, Duration::from_secs(5)));
        let before = actor.continuity.last_chunk;

        for _ in 0..3 {
            for chunk in 0..CHUNKS {
                actor
                    .on_message(1, addr(1), short_chunk_message(0, chunk))
                    .await;
            }
        }
        assert!(actor.continuity.chunk_at.is_empty());
        assert_eq!(actor.continuity.last_chunk, before);
    })
    .await;
}

/// A block the reassembler refuses before it writes anything (here chunk 4 of a 4-chunk piece)
/// changes nothing in the piece. Alternating it with the same valid prefix is the same bytes
/// again: it must not look new each time and keep a pool that has stopped producing from going
/// stale.
#[tokio::test]
async fn a_valid_prefix_replayed_between_invalid_blocks_does_not_keep_the_pool_from_going_stale() {
    with_peers(1, LAST_PIECE, async |actor, _requests| {
        let c = &mut *actor.continuity;
        c.emitted = 1;
        c.first_output = FirstOutput::Done;
        c.last_progress = ago(c, Duration::from_secs(13));
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        assert!(has_chunk(actor.continuity, 0, 1), "the first prefix is new");

        // Nothing else new for 13 s: the stale clock is out.
        actor.continuity.chunk_at.clear();
        actor.continuity.last_chunk = Some(ago(actor.continuity, Duration::from_secs(13)));
        let before = actor.continuity.last_chunk;

        for _ in 0..3 {
            actor.on_message(1, addr(1), chunk_message(0, CHUNKS)).await;
            actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        }
        assert!(actor.continuity.chunk_at.is_empty());
        assert_eq!(actor.continuity.last_chunk, before);
        assert_eq!(
            actor.continuity.output_budget(Instant::now()),
            OutputBudget::Expired,
            "recovery still happens"
        );
    })
    .await;
}

/// The refused block did not touch the piece, so the piece keeps what it held: the rest of
/// the piece still completes it, from the same peer, without asking again for the prefix.
#[tokio::test]
async fn an_invalid_block_leaves_the_bytes_the_piece_already_holds() {
    with_peers(1, LAST_PIECE, async |actor, _requests| {
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        actor.on_message(1, addr(1), chunk_message(0, CHUNKS)).await;
        for chunk in 1..CHUNKS {
            actor.on_message(1, addr(1), chunk_message(0, chunk)).await;
        }
        assert!(
            actor.continuity.reasm.ready_piece(0).is_some(),
            "chunks 1 to 3 completed the piece with chunk 0 kept"
        );
    })
    .await;
}

/// Leave `id` exactly one free command slot of its `queue`: requests for pieces far above the
/// window fill the rest.
fn leave_one_slot(actor: &PoolActor<'_>, id: u64, queue: u64) {
    for piece in 100..100 + queue - 1 {
        actor.peers[&id]
            .commands
            .try_send(PeerCommand::RequestPiece {
                piece,
                chunks_per_piece: CHUNKS,
            })
            .unwrap();
    }
}

/// What a peer was asked for in the window, without the filler requests of `leave_one_slot`.
fn window_requests(requests: &mut mpsc::Receiver<PeerCommand>) -> Vec<u64> {
    take_requests(requests)
        .into_iter()
        .filter(|piece| *piece < 100)
        .collect()
}

/// Peer 1 holds pieces 0 to 4 and delivers; pieces 3 and 4 are due, four and three pieces ahead
/// of the cursor. Peer 2 is the faster one (one measured delivery) with one request already in
/// flight and covers only piece 3; peer 3 has nothing in flight and covers both. Each can take one
/// more request. From three pieces ahead the scheduler ignores delivery speed, so it places piece
/// 3 with peer 3, the less loaded one, and peer 3's only slot is gone for piece 4: that piece
/// stays with its holder, which is not asked for it a second time.
#[tokio::test]
async fn backups_are_reserved_where_the_pieces_are_placed() {
    with_queues(3, 4, 6, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (holder, rest) = (&mut first[0], rest);
        assert_eq!(take_requests(holder), vec![0, 1, 2, 3, 4]);
        let c = &mut *actor.continuity;
        c.update_peer_window(2, 0, 10);
        assert!(c.active_peers.claim(2, 10, &mut c.scheduler));
        c.active_peers
            .note_delivery(2, 10, Duration::from_millis(100));
        c.update_peer_window(2, 0, 3);
        for id in [2, 3] {
            leave_one_slot(actor, id, 6);
        }
        let old = ago(actor.continuity, Duration::from_secs(10));
        for piece in [3, 4] {
            actor.continuity.requested_at.insert(piece, old);
        }
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;

        let when = Instant::now() + Duration::from_millis(500);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert!(
            take_requests(holder).is_empty(),
            "the holder is not asked again for piece 4"
        );
        assert_eq!(window_requests(&mut rest[0]), Vec::<u64>::new(), "peer 2");
        assert_eq!(window_requests(&mut rest[1]), vec![3], "peer 3");
    })
    .await;
}

/// Piece 1 has two holders, peers 1 and 2, and no chunk of it or below arrives; piece 2 is held
/// by peer 1, which delivers it. Peer 3 can take one request. The scheduler gives it piece 1,
/// which only peer 3 can take, so there is none left for piece 2: it stays with peer 1.
#[tokio::test]
async fn a_piece_with_two_holders_spends_the_backup_room_it_will_take() {
    with_queues(3, LAST_PIECE, 3, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let holder = &mut first[0];
        assert_eq!(take_requests(holder), vec![0, 1, 2]);
        let c = &mut *actor.continuity;
        c.update_peer_window(2, 1, 1);
        assert!(c.active_peers.claim(2, 1, &mut c.scheduler));
        leave_one_slot(actor, 3, 3);
        let old = ago(actor.continuity, Duration::from_secs(10));
        for piece in [1, 2] {
            actor.continuity.requested_at.insert(piece, old);
        }
        actor.on_message(1, addr(1), chunk_message(2, 0)).await;

        let when = Instant::now() + Duration::from_millis(500);
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, when).await;
        assert!(
            take_requests(holder).is_empty(),
            "the holder is not asked again for piece 2"
        );
        assert_eq!(window_requests(&mut rest[0]), Vec::<u64>::new(), "peer 2");
        assert_eq!(window_requests(&mut rest[1]), vec![1], "peer 3");
    })
    .await;
}

#[tokio::test]
async fn a_full_retry_finishes_after_a_short_chunk_and_a_refused_block() {
    with_peers(2, LAST_PIECE, async |actor, _requests| {
        actor
            .on_message(1, addr(1), short_chunk_message(0, 0))
            .await;
        actor.on_message(1, addr(1), chunk_message(0, CHUNKS)).await;
        for chunk in 0..CHUNKS {
            actor.on_message(2, addr(2), chunk_message(0, chunk)).await;
        }
        assert!(actor.continuity.reasm.ready_piece(0).is_some());
    })
    .await;
}

#[tokio::test]
async fn unassigned_chunks_do_not_renew_recovery_clocks() {
    with_peers(2, 0, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0]);
        actor.on_message(2, addr(2), chunk_message(0, 0)).await;
        assert!(actor.continuity.reasm.has_partial(0));
        assert!(actor.continuity.last_chunk.is_none());
        assert!(actor.continuity.chunk_at.is_empty());
    })
    .await;
}

#[tokio::test]
async fn a_duplicate_cannot_extend_solo_ownership() {
    with_peers(1, 0, async |actor, _requests| {
        let old = ago(actor.continuity, Duration::from_secs(10));
        assert!(actor.continuity.solo.mark(0));
        actor.continuity.solo.assign(0, 1, addr(1), old);
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        let now = actor.continuity.output_clock.now(Instant::now());
        assert!(actor.continuity.release_silent_solo(now).is_empty());
        actor.continuity.solo.touch(0, old);
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        let now = actor.continuity.output_clock.now(Instant::now());
        assert_eq!(actor.continuity.release_silent_solo(now), vec![0]);
    })
    .await;
}

#[tokio::test]
async fn an_expiring_parked_solo_does_not_reserve_the_only_backup_slot() {
    with_queues(2, 1, 2, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1]);
        actor.on_message(1, addr(1), chunk_message(1, 0)).await;
        let c = &mut *actor.continuity;
        let old = age_requests(c, Duration::from_secs(10));
        c.active_peers.release_everywhere(0);
        assert!(c.solo.mark(0));
        c.solo.assign(0, 2, addr(2), old);
        actor.peers[&2]
            .commands
            .try_send(PeerCommand::RequestPiece {
                piece: 100,
                chunks_per_piece: CHUNKS,
            })
            .unwrap();
        retransmit_stalled_requests(&mut actor.peers, c, CHUNKS, Instant::now()).await;
        assert_eq!(take_requests(&mut requests[1]), vec![1, 100]);
    })
    .await;
}

/// Runs one retransmit sweep `at` after `start`.
async fn sweep(actor: &mut PoolActor<'_>, start: Instant, at: Duration) {
    retransmit_stalled_requests(&mut actor.peers, actor.continuity, CHUNKS, start + at).await;
}

#[tokio::test]
async fn a_peer_is_unresponsive_only_after_silence_through_several_timeouts() {
    with_peers(1, LAST_PIECE, async |actor, requests| {
        assert_eq!(take_requests(&mut requests[0]), vec![0, 1, 2]);
        let unanswered =
            |actor: &PoolActor<'_>| actor.continuity.active_peers.unanswered_timeouts(1);
        let timeout = actor.live_recovery.request_timeout();
        let start = Instant::now();
        age_requests(actor.continuity, Duration::from_secs(10));

        // Three pieces come due together: that is one timeout, not three.
        sweep(actor, start, Duration::ZERO).await;
        assert_eq!(unanswered(actor), 1);
        // The next sweeps run before another whole timeout has passed.
        age_requests(actor.continuity, Duration::from_secs(10));
        sweep(actor, start, timeout / 2).await;
        assert_eq!(unanswered(actor), 1);
        for (round, expected) in [(1, 2), (2, 3)] {
            age_requests(actor.continuity, Duration::from_secs(10));
            sweep(actor, start, timeout * round).await;
            assert_eq!(unanswered(actor), expected);
        }
        // Throughout, the only source was asked again for all it was asked before.
        assert_eq!(actor.continuity.active_peers.in_flight_count(1), 3);

        // A choke takes the requests back, but a new chunk of them still shows that it serves.
        actor.on_message(1, addr(1), PeerMessage::Choke).await;
        assert_eq!(actor.continuity.active_peers.in_flight_count(1), 0);
        assert_eq!(unanswered(actor), 3);
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        assert_eq!(unanswered(actor), 0);

        // The same chunk again brings nothing new, so it does not clear a later timeout.
        actor.on_message(1, addr(1), PeerMessage::Unchoke).await;
        age_requests(actor.continuity, Duration::from_secs(10));
        sweep(actor, start, timeout * 4).await;
        assert_eq!(unanswered(actor), 1);
        actor.on_message(1, addr(1), chunk_message(0, 0)).await;
        assert_eq!(unanswered(actor), 1);
        actor.on_message(1, addr(1), chunk_message(0, 1)).await;
        assert_eq!(unanswered(actor), 0);
    })
    .await;
}

#[tokio::test]
async fn a_slow_peer_that_still_delivers_is_never_unresponsive() {
    // Peer 2 can take what peer 1 is slow with, so the pieces of peer 1 do time out.
    with_peers(2, LAST_PIECE, async |actor, _requests| {
        let slow = (1..=2)
            .find(|&id| actor.continuity.active_peers.has_in_flight(id, 0))
            .unwrap();
        for chunk in 0..2u8 {
            let piece = u32::from(chunk);
            if !actor
                .continuity
                .active_peers
                .has_in_flight(slow, u64::from(piece))
            {
                continue;
            }
            age_requests(actor.continuity, Duration::from_secs(10));
            actor
                .on_message(slow, addr(slow as u8), chunk_message(piece, 0))
                .await;
            sweep(actor, Instant::now(), Duration::ZERO).await;
            assert_eq!(
                actor.continuity.active_peers.unanswered_timeouts(slow),
                0,
                "its chunk is newer than the timeout"
            );
        }
    })
    .await;
}
