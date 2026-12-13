//! End to end through the listener and a running pool (#589): a peer that dials us with a
//! window at or above the pool's floor becomes an upstream; one below the floor is served by
//! the seeder exactly as without adoption.
use super::*;
use crate::listen::{InboundPolicy, PeerListener};

struct Harness {
    listen: std::net::SocketAddr,
    peer_count: Arc<AtomicU32>,
    registry: SeedRegistry,
    _source: tokio::task::JoinHandle<()>,
    /// Make the source announce a new piece with a HAVE.
    source_have: mpsc::UnboundedSender<u32>,
    _rx: mpsc::Receiver<LiveOutput>,
    pool: tokio::task::JoinHandle<FollowEnd>,
    listener: tokio::task::JoinHandle<()>,
}

const CHUNKS: u16 = 2;

/// Four continuous TS packets: one piece of the harness stream.
fn ts_piece() -> Vec<u8> {
    (0..4)
        .flat_map(|cc| {
            let mut packet = vec![0x55; 188];
            packet[..4].copy_from_slice(&[0x47, 0x01, 0x00, 0x10 | cc]);
            packet
        })
        .collect()
}

fn ts_info() -> StreamInfo {
    let len = ts_piece().len() as u64;
    StreamInfo {
        piece_length: len,
        chunk_length: len / CHUNKS as u64,
        ..info()
    }
}

/// A pool following one source at window 7..7 (so its floor is 7) that has already emitted
/// piece 7, plus a listener on the same registry with adoption enabled. Adoption only opens
/// once a pool has output, so the harness waits for it.
async fn start() -> Harness {
    let info = ts_info();
    let registry = SeedRegistry::new();
    registry.enable_inbound_adoption();
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(
        info.piece_length,
        info.chunk_length,
        4096,
    )));
    registry.register(info.infohash, store.clone());

    let accept = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_client = TcpStream::connect(accept.local_addr().unwrap())
        .await
        .unwrap();
    // The source is another host as far as the pool knows: inbound peers here all dial from
    // loopback, and the pool keeps one connection per host.
    let source_addr = SocketAddrV4::new([10, 9, 9, 9].into(), 7000);
    let (source_server, _) = accept.accept().await.unwrap();
    // The source answers every chunk request from the same piece of TS, and announces the
    // pieces the test hands it.
    let (source_have, mut haves) = mpsc::unbounded_channel::<u32>();
    let source = tokio::spawn(async move {
        let mut session = PeerSession::new(source_server);
        let piece = ts_piece();
        let chunk_len = piece.len() / CHUNKS as usize;
        loop {
            let msg = tokio::select! {
                msg = session.read_message() => match msg {
                    Ok(msg) => msg,
                    Err(_) => return,
                },
                Some(have) = haves.recv() => {
                    if session.send(&PeerMessage::Have(have)).await.is_err() {
                        return;
                    }
                    continue;
                }
            };
            if let PeerMessage::Unknown { id: 6, payload } = msg {
                let index = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                let chunk = u16::from_be_bytes(payload[8..10].try_into().unwrap());
                let begin = chunk as usize * chunk_len;
                let data = &piece[begin..begin + chunk_len];
                if session
                    .send(&build_piece(0, index, chunk, [0; 8], data))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    });
    let seed = LiveSeedOptions {
        peer_policy: Default::default(),
        metrics: None,
        registry: registry.clone(),
        store_factory: test_store_factory(4096, None),
        enabled: true,
        prefetch_pieces: 0,
        skip_repeats: true,
        live_recovery: default_live_recovery(),
        warm_peers: WarmPeerCache::memory(),
    };
    let peer_count = Arc::new(AtomicU32::new(0));
    let (tx, mut rx) = mpsc::channel(1);
    let pool = tokio::spawn({
        let peer_count = peer_count.clone();
        async move {
            let mut continuity = None;
            let mut candidates = SessionCandidates::default();
            FollowPoolFixture::new(&info, CHUNKS, &tx, &seed, &store)
                .continuity(&mut continuity)
                .candidates(&mut candidates)
                .peer_count(&peer_count)
                .run(vec![ConnectedUpstream {
                    session: PeerSession::new(source_client),
                    addr: source_addr,
                    window: live_pos(7, 7),
                    unchoked: true,
                    yourip: None,
                    client: Default::default(),
                }])
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("the pool emits the source's piece")
        .expect("output");

    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = socket.local_addr().unwrap();
    let listener = tokio::spawn(PeerListener::serve_with_policy(
        socket,
        registry.clone(),
        *b"R30------listenerid0",
        [0; 8],
        InboundPolicy {
            max_inbound: 8,
            max_per_stream: 8,
            max_unchoked: 8,
        }
        .admission(),
        Arc::new(Identity::generate()),
        None,
    ));
    let h = Harness {
        listen,
        peer_count,
        registry,
        _source: source,
        source_have,
        _rx: rx,
        pool,
        listener,
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !h.registry.inbound_ports().has_room(&ts_info().infohash) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pool publishes a free slot once it has output");
    h
}

/// Dial the listener as a peer advertising `max_piece`, and return the first frames it sends.
async fn dial(listen: std::net::SocketAddr, max_piece: i64) -> PeerSession<TcpStream> {
    let stream = TcpStream::connect(listen).await.unwrap();
    let mut peer = PeerSession::new(stream).with_timeout(Duration::from_secs(3));
    peer.perform_handshake(info().infohash, *b"R30------inboundpeer")
        .await
        .unwrap();
    peer.send_extended_handshake(&OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: 2,
        mi: Some(win(0, max_piece)),
        node: NodeFields::default(),
        peer_ip: None,
        metadata_size: None,
    })
    .await
    .unwrap();
    peer
}

/// `distance_from_source` in the first extended handshake the peer receives: 1 from the
/// pool's client handshake, -1 from the seeder's. (Once the pool has emitted piece 7 its
/// client window reads 8..7, cursor past head, so it is read raw rather than validated.)
async fn their_distance(peer: &mut PeerSession<TcpStream>) -> i64 {
    loop {
        if let PeerMessage::Extended { ext_id: 0, payload } = peer.read_message().await.unwrap() {
            let eh = ExtendedHandshake::parse(&payload).unwrap();
            let mi = eh.raw.get(b"mi").expect("a live window");
            return mi
                .get(b"distance_from_source")
                .and_then(|v| v.as_int())
                .expect("distance_from_source");
        }
    }
}

#[tokio::test]
async fn inbound_peers_join_the_pool_above_its_floor_and_stay_with_the_seeder_below_it() {
    let h = start().await;

    // Below the floor: the seeder answers with its own window (distance -1) and the pool
    // never sees the peer.
    let mut behind = dial(h.listen, 3).await;
    assert_eq!(
        their_distance(&mut behind).await,
        -1,
        "the seeder's handshake"
    );

    // At the floor and ahead: the pool's client handshake (distance 1) and Interested.
    let mut ahead = dial(h.listen, 9).await;
    assert_eq!(their_distance(&mut ahead).await, 1, "the pool's handshake");
    assert_eq!(ahead.read_message().await.unwrap(), PeerMessage::Interested);
    tokio::time::timeout(Duration::from_secs(5), async {
        while h.peer_count.load(Ordering::Relaxed) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the adopted peer becomes an active upstream");

    // The pool holds one inbound peer at most: the next one ahead of the floor, from the
    // same host, is served by the seeder.
    assert!(!h.registry.inbound_ports().has_room(&info().infohash));
    let mut second = dial(h.listen, 9).await;
    assert_eq!(their_distance(&mut second).await, -1);
    assert_eq!(h.peer_count.load(Ordering::Relaxed), 2);

    // The peer below the floor is still being served on its connection.
    behind.send(&PeerMessage::Interested).await.unwrap();
    // It may first announce the piece it holds.
    while behind.read_message().await.unwrap() != PeerMessage::Unchoke {}

    h.pool.abort();
    h.listener.abort();
}

#[tokio::test]
async fn a_peer_the_pool_finds_stale_goes_back_to_the_seeder_intact() {
    let h = start().await;
    let ih = info().infohash;
    // An accepted connection whose peer advertises a window behind the pool's cursor, offered
    // as if the floor had moved after the listener's check.
    let accept = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut remote = PeerSession::new(
        TcpStream::connect(accept.local_addr().unwrap())
            .await
            .unwrap(),
    );
    let (ours, _) = accept.accept().await.unwrap();
    remote
        .send_extended_handshake(&OutgoingExtendedHandshake {
            ace_metadata_version: 1,
            ut_metadata_id: 2,
            mi: Some(win(0, 3)),
            node: NodeFields::default(),
            peer_ip: None,
            metadata_size: None,
        })
        .await
        .unwrap();
    let mut back = tokio::time::timeout(
        Duration::from_secs(5),
        inbound::offer_past_the_floor_check(
            h.registry.inbound_ports(),
            &ih,
            PeerSession::new(ours),
        ),
    )
    .await
    .expect("the pool decides promptly")
    .expect("declined, not closed");
    let PeerMessage::Extended { ext_id: 0, payload } = back.read_message().await.unwrap() else {
        panic!("the seeder must still see the peer's extended handshake");
    };
    assert_eq!(parse_peer_window(&payload).unwrap().0.max_piece, 3);
    assert_eq!(h.peer_count.load(Ordering::Relaxed), 1);
    h.pool.abort();
    h.listener.abort();
}

/// After #570, an adopted inbound peer is a pool peer like any other: it hears the pool's live
/// HAVEs for pieces stored after it joined, and gets the reciprocal Unchoke on Interested.
#[tokio::test]
async fn an_adopted_inbound_peer_gets_live_haves_and_the_reciprocal_unchoke() {
    let h = start().await;
    // At the floor (7): it cannot be asked for piece 8, so the source serves it.
    let mut adopted = dial(h.listen, 7).await;
    assert_eq!(
        their_distance(&mut adopted).await,
        1,
        "the pool's handshake"
    );
    assert_eq!(
        adopted.read_message().await.unwrap(),
        PeerMessage::Interested
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while h.peer_count.load(Ordering::Relaxed) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the inbound peer becomes an active upstream");

    adopted.send(&PeerMessage::Interested).await.unwrap();
    h.source_have.send(8).unwrap();
    let (mut unchoked, mut have) = (false, false);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(unchoked && have) {
            match adopted.read_message().await.unwrap() {
                PeerMessage::Unchoke => unchoked = true,
                // Live HAVE (id=4): [stream u32][piece u32].
                PeerMessage::Unknown { id: 4, payload }
                    if payload[..] == [0, 0, 0, 0, 0, 0, 0, 8] =>
                {
                    have = true
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the reciprocal Unchoke and the live HAVE for piece 8");
    h.pool.abort();
    h.listener.abort();
}

/// One measured dial for `inbound_adoption_measurement`: handshake and extended handshake at
/// `max_piece`, wait for the first extended handshake back, then close our write half and
/// drain until the listener closes, so its admission permit is free for the next dial.
async fn timed_dial(listen: std::net::SocketAddr, max_piece: i64) -> i64 {
    let mut stream = TcpStream::connect(listen).await.unwrap();
    let distance = {
        let mut peer = PeerSession::new(&mut stream).with_timeout(Duration::from_secs(3));
        peer.perform_handshake(info().infohash, *b"R30------inboundpeer")
            .await
            .unwrap();
        peer.send_extended_handshake(&OutgoingExtendedHandshake {
            ace_metadata_version: 1,
            ut_metadata_id: 2,
            mi: Some(win(0, max_piece)),
            node: NodeFields::default(),
            peer_ip: None,
            metadata_size: None,
        })
        .await
        .unwrap();
        loop {
            if let PeerMessage::Extended { ext_id: 0, payload } = peer.read_message().await.unwrap()
            {
                let eh = ExtendedHandshake::parse(&payload).unwrap();
                break eh
                    .raw
                    .get(b"mi")
                    .unwrap()
                    .get(b"distance_from_source")
                    .unwrap()
                    .as_int()
                    .unwrap();
            }
        }
    };
    tokio::io::AsyncWriteExt::shutdown(&mut stream)
        .await
        .unwrap();
    let mut rest = Vec::new();
    let _ = tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut rest).await;
    distance
}

/// Bounded synthetic benchmark of the adoption-on listener paths (#589), against a running
/// pool that has room: a peer below the pool's floor (1 s-bounded peek, window parse, floor
/// decline, then the seeder), the same peer while its address cools down (no peek), and one
/// adoption per fresh pool (peek, offer, claim, until the pool's handshake arrives). Run with
/// `cargo test --release -p ace-swarm inbound_adoption_measurement -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "bounded synthetic inbound adoption benchmark; run explicitly in release mode"]
async fn inbound_adoption_measurement() {
    const DIALS: u32 = 500;
    let h = start().await;
    for case in ["below_floor", "cooling"] {
        if case == "cooling" {
            h.registry
                .inbound_ports()
                .cool_down(std::net::Ipv4Addr::LOCALHOST, Instant::now());
        }
        for trial in 0..=3 {
            let begin = Instant::now();
            for _ in 0..DIALS {
                assert_eq!(timed_dial(h.listen, 3).await, -1, "served by the seeder");
            }
            let seconds = begin.elapsed().as_secs_f64();
            assert!(h.registry.inbound_ports().has_room(&info().infohash));
            if trial != 0 {
                println!(
                    "{{\"case\":\"{case}\",\"trial\":{trial},\"dials\":{DIALS},\"us_per_dial\":{:.3}}}",
                    seconds * 1e6 / f64::from(DIALS)
                );
            }
        }
    }
    h.pool.abort();
    h.listener.abort();
    for trial in 0..=10 {
        let h = start().await;
        let begin = Instant::now();
        assert_eq!(timed_dial(h.listen, 9).await, 1, "the pool's handshake");
        let seconds = begin.elapsed().as_secs_f64();
        if trial != 0 {
            println!(
                "{{\"case\":\"adopted\",\"trial\":{trial},\"dials\":1,\"us_per_dial\":{:.3}}}",
                seconds * 1e6
            );
        }
        h.pool.abort();
        h.listener.abort();
    }
}
