//! Issue #570: a piece the pool stores is announced to its peers as a live HAVE.
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;

fn runtime(id: u16, capacity: usize) -> (PeerRuntime, mpsc::Receiver<PeerCommand>) {
    let (commands, rx) = mpsc::channel(capacity);
    let worker = tokio::spawn(std::future::pending::<()>());
    (
        PeerRuntime {
            addr: SocketAddrV4::new([127, 0, 0, 1].into(), id),
            min_piece: 0,
            max_piece: 4,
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
    /// Live HAVEs each peer received, by peer id.
    haves: BTreeMap<u64, Vec<u32>>,
    stored: bool,
    /// Whether the peer whose command queue was full is still running.
    full_peer_alive: bool,
    /// Media bytes counted as uploaded after a reciprocal reply to peers 2 and 3.
    uploaded: u64,
}

/// Peer 1 delivers piece 0, peer 2 is idle, and peer 3's command queue is full.
/// Then each piece in `later` is announced directly, as a later publication would, and a
/// reciprocal reply finishes for peer 2 (5 media bytes) and for the full peer 3 (7).
async fn deliver_piece(seeding: bool, later: &[u64]) -> Outcome {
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
        enabled: seeding,
        prefetch_pieces: 0,
        skip_repeats: true,
        live_recovery: policy,
        warm_peers: WarmPeerCache::memory(),
    };
    let (tx, _output) = mpsc::channel(8);
    let counters = TestCounters::default();
    let (mut continuity, _) = Continuity::fresh(&info, 0, 0, 0, policy);
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let channels = TestChannels::new();
    let window = WireLivePosition {
        min_piece: 0,
        max_piece: 4,
        position: 0,
        distance_from_source: 1,
    };
    let mut peers = BTreeMap::new();
    let mut receivers = BTreeMap::new();
    for (id, capacity) in [(1, 64), (2, 64), (3, 1)] {
        let (peer, commands) = runtime(id, capacity);
        continuity.register_active_peer(id as u64, peer.addr, window);
        peers.insert(id as u64, peer);
        receivers.insert(id as u64, commands);
    }
    peers[&3].commands.try_send(PeerCommand::Stop).unwrap();
    let producer = peers[&1].addr;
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

    for chunk in 0u16..2 {
        let mut block = vec![0; 8];
        block.extend(chunk.to_be_bytes());
        block.extend([chunk as u8; 2]);
        actor
            .on_message(
                1,
                producer,
                PeerMessage::Piece {
                    index: 0,
                    begin: 0,
                    block,
                },
            )
            .await;
    }
    while actor.publication.is_some() {
        std::future::poll_fn(|cx| {
            if actor.poll_publication(cx) {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }
    for &piece in later {
        actor.announce_live_have(piece);
    }
    for (id, media_bytes) in [(2, 5), (3, 7)] {
        let reply = crate::seed::protocol::PreparedReply {
            message: PeerMessage::KeepAlive,
            media_bytes,
        };
        actor.finish_reciprocal(id, Some(reply)).await;
    }
    tokio::task::yield_now().await;
    let full_peer_alive = !actor.peers[&3].worker.is_finished();
    let mut haves = BTreeMap::new();
    for (id, rx) in &mut receivers {
        let mut got = Vec::new();
        while let Ok(command) = rx.try_recv() {
            if let PeerCommand::LiveHave(piece) = command {
                got.push(piece);
            }
        }
        haves.insert(*id, got);
    }
    let stored = store.lock().await.has_piece(0);
    shutdown_peer_runtimes(&mut actor.peers).await;
    Outcome {
        haves,
        stored,
        full_peer_alive,
        uploaded: counters.uploaded.load(Ordering::Relaxed),
    }
}

#[tokio::test]
async fn a_stored_piece_is_announced_to_every_pool_peer_without_aborting_a_full_one() {
    let outcome = deliver_piece(true, &[]).await;
    assert!(outcome.stored);
    assert_eq!(outcome.haves[&1], vec![0], "the producer hears it too");
    assert_eq!(outcome.haves[&2], vec![0]);
    assert!(outcome.haves[&3].is_empty(), "a full queue skips the HAVE");
    assert!(
        outcome.full_peer_alive,
        "a full queue must not abort the peer"
    );
}

/// Announcing makes pool peers request from us, so a reciprocal reply can now meet a
/// download peer's full command queue. The reply is dropped and not counted as uploaded,
/// and the peer keeps downloading for us.
#[tokio::test]
async fn a_reciprocal_reply_into_a_full_queue_is_dropped_and_keeps_the_peer() {
    let outcome = deliver_piece(true, &[]).await;
    assert!(
        outcome.full_peer_alive,
        "a full queue must not abort the peer"
    );
    assert_eq!(
        outcome.uploaded, 5,
        "only the queued reply counts as uploaded"
    );
}

#[tokio::test]
async fn without_seeding_the_pool_announces_nothing() {
    let outcome = deliver_piece(false, &[3]).await;
    assert!(outcome.stored);
    assert!(outcome.haves.values().all(Vec::is_empty));
}

#[tokio::test]
async fn announcements_only_advance_the_head() {
    let outcome = deliver_piece(true, &[0, 3, 2, 3, 5]).await;
    assert_eq!(outcome.haves[&1], vec![0, 3, 5]);
    assert_eq!(outcome.haves[&2], vec![0, 3, 5]);
}

/// Bounded synthetic benchmark of the #570 fan-out: one stored piece announced to a full
/// complement of pool peers, then each peer worker's frame build. Compared against sending
/// an owned `live_have` message, which allocates its payload and its encoding per peer.
#[test]
#[ignore = "bounded synthetic live HAVE fan-out benchmark; run explicitly in release mode"]
fn live_have_fanout_measurement() {
    use std::hint::black_box;
    const PEERS: u16 = 16;
    const PIECES: u32 = 200_000;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let _guard = runtime.enter();
    let mut peers = Vec::new();
    for id in 1..=PEERS {
        peers.push(self::runtime(id, 64));
    }
    for trial in 0..=5 {
        let start = Instant::now();
        for piece in 0..PIECES {
            for (peer, _) in &peers {
                let _ = peer.commands.try_send(PeerCommand::LiveHave(piece));
            }
            for (_, rx) in &mut peers {
                if let Ok(PeerCommand::LiveHave(piece)) = rx.try_recv() {
                    black_box(ace_wire::live_codec::live_have_frame(piece));
                }
            }
        }
        let frame = start.elapsed();
        let start = Instant::now();
        for piece in 0..PIECES {
            for (peer, _) in &peers {
                let _ = peer
                    .commands
                    .try_send(PeerCommand::Send(ace_wire::live_codec::live_have(piece)));
            }
            for (_, rx) in &mut peers {
                if let Ok(PeerCommand::Send(msg)) = rx.try_recv() {
                    black_box(msg.encode());
                }
            }
        }
        let owned = start.elapsed();
        if trial > 0 {
            let per = |d: Duration| d.as_nanos() as f64 / (PIECES as f64 * PEERS as f64);
            eprintln!(
                "trial={trial} peers={PEERS} pieces={PIECES} frame_ns_per_peer={:.1} owned_message_ns_per_peer={:.1}",
                per(frame),
                per(owned)
            );
        }
    }
    for (peer, _) in &peers {
        peer.worker.abort();
    }
}

/// End to end through `run()`, with a disk store whose publication completes
/// asynchronously. Either of the run loop's publication polls (the inline one or the
/// select wake) may finish it, and both announce; scheduling decides which one runs here.
#[tokio::test]
async fn the_run_loop_announces_a_piece_stored_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(tokio::sync::Mutex::new(
        PieceStore::new_disk(4, 2, 4096, dir.path().join("cache")).unwrap(),
    ));
    let (haves, announces) = run_loop_haves(&store, false).await;
    assert_eq!(haves, vec![0]);
    assert_eq!(
        announces.len(),
        1,
        "exactly one path announced: {announces:?}"
    );
    assert!(store.lock().await.has_piece(0));
}

/// The store lock is held while `run()` takes the piece, so its inline publication poll
/// stays pending and the loop parks in `select!`. Releasing the lock then wakes only the
/// `select!` publication branch, which must announce the piece itself.
#[tokio::test]
async fn the_select_wake_announces_a_piece_published_while_the_loop_is_parked() {
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096)));
    let (haves, announces) = run_loop_haves(&store, true).await;
    assert_eq!(haves, vec![0]);
    assert_eq!(announces, vec![super::reciprocal::AnnouncePath::Select]);
    assert!(store.lock().await.has_piece(0));
}

/// Runs the pool with one peer delivering piece 0 and returns every live HAVE that peer
/// is sent, pumping a while after the first so a duplicate would show, and every call of
/// the run loop's announcement paths. A second path firing for the same piece is deduped
/// before it sends, so only the second list shows it. With `hold`, the store lock is held
/// until the loop has gone idle.
async fn run_loop_haves(
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    hold: bool,
) -> (Vec<u32>, Vec<super::reciprocal::AnnouncePath>) {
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
    let (tx, mut output) = mpsc::channel(8);
    let counters = TestCounters::default();
    let (mut continuity, _) = Continuity::fresh(&info, 0, 0, 0, policy);
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let channels = TestChannels::new();
    let event_tx = channels.event_tx.clone();
    let (peer, mut commands) = runtime(1, 64);
    let addr = peer.addr;
    continuity.register_active_peer(
        1,
        addr,
        WireLivePosition {
            min_piece: 0,
            max_piece: 4,
            position: 0,
            distance_from_source: 1,
        },
    );
    let deps = TestDeps {
        info: &info,
        identity: &identity,
        seed: &seed,
        store,
        tx: &tx,
        counters: &counters,
        candidates: &mut candidates,
        discovery_run: &mut discovery,
        continuity: &mut continuity,
    };
    let mut actor = PoolActor::for_test(deps, channels, BTreeMap::from([(1, peer)]));
    for chunk in 0u16..2 {
        let mut block = vec![0; 8];
        block.extend(chunk.to_be_bytes());
        block.extend([chunk as u8; 2]);
        event_tx
            .send(PeerEvent::Message {
                peer_id: 1,
                addr,
                msg: PeerMessage::Piece {
                    index: 0,
                    begin: 0,
                    block,
                },
            })
            .await
            .unwrap();
    }
    let announces = Arc::new(std::sync::Mutex::new(Vec::new()));
    actor.reciprocal.announces = Some(Arc::clone(&announces));
    let held = if hold {
        Some(Arc::clone(store).lock_owned().await)
    } else {
        None
    };
    let mut run = Box::pin(actor.run());
    let mut haves = Vec::new();
    if let Some(held) = held {
        for _ in 0..256 {
            tokio::select! {
                biased;
                _ = &mut run => panic!("the pool ended while the store was held"),
                _ = tokio::task::yield_now() => {}
            }
            while output.try_recv().is_ok() {}
        }
        while let Ok(command) = commands.try_recv() {
            if let PeerCommand::LiveHave(piece) = command {
                haves.push(piece);
            }
        }
        assert!(haves.is_empty(), "nothing is announced before it is stored");
        drop(held);
    }
    let first = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                _ = &mut run => break None,
                _ = output.recv() => {}
                command = commands.recv() => {
                    if let Some(PeerCommand::LiveHave(piece)) = command {
                        break Some(piece);
                    }
                }
            }
        }
    })
    .await
    .ok()
    .flatten();
    haves.extend(first);
    if first.is_some() {
        for _ in 0..256 {
            tokio::select! {
                biased;
                _ = &mut run => break,
                _ = tokio::task::yield_now() => {}
            }
            while output.try_recv().is_ok() {}
            while let Ok(command) = commands.try_recv() {
                if let PeerCommand::LiveHave(piece) = command {
                    haves.push(piece);
                }
            }
        }
    }
    output.close();
    drop(run);
    let announces = announces.lock().unwrap().clone();
    (haves, announces)
}
