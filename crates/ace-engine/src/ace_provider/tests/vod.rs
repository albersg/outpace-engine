use super::*;

#[tokio::test]
async fn resolve_vod_rejects_bare_infohash() {
    // A bare infohash carries no transport descriptor, so it has no VOD piece hashes.
    // This resolves synchronously (no network) to a clear error.
    let p = AceProvider::new(Arc::new(Identity::generate()), 6878);
    let err = p
        .resolve_vod("00112233445566778899aabbccddeeff00112233")
        .await
        .err();
    assert!(err.is_some(), "a bare infohash is not a VOD target");
}

#[tokio::test]
async fn vod_source_trims_received_pieces_to_the_requested_byte_range() {
    // Three whole "pieces" of 4 bytes arrive in order. The source is opened for a range that
    // starts 2 bytes into the first covering piece and spans 5 bytes total, so it must drop
    // the leading 2 bytes and stop after 5 emitted bytes — never leaking bytes outside the
    // range even though the covering pieces carry more.
    let (tx, rx) = mpsc::channel::<Bytes>(4);
    tx.send(Bytes::from_static(b"AAAA")).await.unwrap();
    tx.send(Bytes::from_static(b"BBBB")).await.unwrap();
    tx.send(Bytes::from_static(b"CCCC")).await.unwrap();
    drop(tx);
    let mut src = VodSource {
        prefix: VecDeque::new(),
        rx,
        skip: 2,
        remaining: 5,
        emit_len: 5,
    };
    assert_eq!(src.content_length(), 5);
    let mut got = Vec::new();
    while let Some(chunk) = src.next().await {
        got.extend_from_slice(&chunk);
    }
    assert_eq!(&got, b"AABBB");
}

#[tokio::test]
async fn vod_source_emits_cached_prefix_before_downloaded_suffix() {
    // First covering piece "AAAA" is cached (prefix); the suffix "BBBB","CCCC" streams in.
    // The range starts 2 bytes into the first piece and spans 5 bytes, so trimming must apply
    // uniformly across the prefix/stream boundary: "AA" + "BBB".
    let (tx, rx) = mpsc::channel::<Bytes>(4);
    tx.send(Bytes::from_static(b"BBBB")).await.unwrap();
    tx.send(Bytes::from_static(b"CCCC")).await.unwrap();
    drop(tx);
    let mut src = VodSource {
        prefix: VecDeque::from(vec![Bytes::from_static(b"AAAA")]),
        rx,
        skip: 2,
        remaining: 5,
        emit_len: 5,
    };
    let mut got = Vec::new();
    while let Some(chunk) = src.next().await {
        got.extend_from_slice(&chunk);
    }
    assert_eq!(&got, b"AABBB");
}

// Build `total_len` bytes plus a matching VodInfo (SHA-1 piece hashes over that content).
fn make_vod_content(piece_length: u64, chunk_length: u64, total_len: u64) -> (Vec<u8>, VodInfo) {
    use sha1::{Digest, Sha1};
    let content: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
    let piece_count = total_len.div_ceil(piece_length);
    let mut piece_hashes = Vec::new();
    for p in 0..piece_count {
        let start = (p * piece_length) as usize;
        let end = ((p + 1) * piece_length).min(total_len) as usize;
        let h: [u8; 20] = Sha1::digest(&content[start..end]).into();
        piece_hashes.push(h);
    }
    let info = VodInfo {
        protection: None,
        infohash: [0x42; 20],
        peer_protocol: Default::default(),
        piece_length,
        chunk_length,
        trackers: vec![],
        piece_hashes,
        total_length: total_len,
        files: None,
    };
    (content, info)
}

// A minimal standard-BitTorrent VOD seeder that tallies how many block bytes it serves, so a
// test can assert a piece was fetched from the swarm at most once.
async fn spawn_counting_vod_seeder(
    content: Vec<u8>,
    info: VodInfo,
    served: Arc<AtomicU64>,
) -> SocketAddrV4 {
    spawn_recording_vod_seeder(content, info, served, Default::default(), None).await
}

// The counting seeder that also records every requested piece index (one entry per block
// request) and can corrupt one piece's first block on every serve.
async fn spawn_recording_vod_seeder(
    content: Vec<u8>,
    info: VodInfo,
    served: Arc<AtomicU64>,
    requested: Arc<std::sync::Mutex<Vec<u32>>>,
    tamper_piece: Option<u32>,
) -> SocketAddrV4 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = match listener.local_addr().unwrap() {
        std::net::SocketAddr::V4(a) => a,
        _ => unreachable!(),
    };
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = match listener.accept().await {
                Ok(v) => v,
                Err(_) => break,
            };
            let content = content.clone();
            let info = info.clone();
            let served = served.clone();
            let requested = requested.clone();
            tokio::spawn(async move {
                let mut hs = [0u8; ace_wire::handshake::HANDSHAKE_LEN];
                if sock.read_exact(&mut hs).await.is_err() {
                    return;
                }
                let reply =
                    ace_wire::handshake::Handshake::new(info.infohash, random_peer_id()).encode();
                if sock.write_all(&reply).await.is_err() {
                    return;
                }
                let nbytes = (info.piece_count() as usize).div_ceil(8);
                let mut bits = vec![0u8; nbytes];
                for p in 0..info.piece_count() as usize {
                    bits[p / 8] |= 0x80 >> (p % 8);
                }
                let _ = sock.write_all(&PeerMessage::Bitfield(bits).encode()).await;
                let _ = sock.write_all(&PeerMessage::Unchoke.encode()).await;
                let mut buf: Vec<u8> = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    loop {
                        match PeerMessage::decode(&buf) {
                            Ok(Some((msg, used))) => {
                                buf.drain(..used);
                                if let PeerMessage::Request {
                                    index,
                                    begin,
                                    length,
                                } = msg
                                {
                                    let start =
                                        (index as u64 * info.piece_length + begin as u64) as usize;
                                    let end = start + length as usize;
                                    let mut block = content[start..end].to_vec();
                                    if tamper_piece == Some(index) && begin == 0 {
                                        block[0] ^= 0xff;
                                    }
                                    requested.lock().unwrap().push(index);
                                    served.fetch_add(block.len() as u64, Ordering::SeqCst);
                                    let piece = PeerMessage::Piece {
                                        index,
                                        begin,
                                        block,
                                    }
                                    .encode();
                                    if sock.write_all(&piece).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Ok(None) => break,
                            Err(_) => return,
                        }
                    }
                    let n = match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }
            });
        }
    });
    addr
}

async fn read_all(mut src: Box<dyn VodByteSource>) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(chunk) = src.next().await {
        out.extend_from_slice(&chunk);
    }
    out
}

struct RangeFixtureProvider(tokio::sync::Mutex<Option<AceVodContent>>);

#[async_trait]
impl StreamProvider for RangeFixtureProvider {
    fn network(&self) -> &'static str {
        "fixture"
    }

    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }

    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        self.0
            .lock()
            .await
            .take()
            .map(|vod| Box::new(vod) as Box<dyn VodContent>)
            .ok_or(ProviderError::NotFound)
    }
}

#[tokio::test]
async fn unread_vod_response_allows_cached_and_disjoint_http_ranges() {
    use axum::{
        body::Body,
        http::{header, Request, StatusCode},
    };
    use tower::ServiceExt;

    const PIECE: u64 = 256;
    const FIRST_END: u64 = 256 * PIECE - 1;
    const TOTAL: u64 = FIRST_END + 1 + 3 * PIECE;
    let (content, info) = make_vod_content(PIECE, PIECE, TOTAL);
    let mut seeder = spawn_scripted_vod_seeder(info.clone()).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(PIECE, PIECE, TOTAL));
    let cache = store.0.clone();
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![seeder.addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    let mut providers = crate::provider::ProviderRegistry::new();
    providers.register(Arc::new(RangeFixtureProvider(tokio::sync::Mutex::new(
        Some(vod),
    ))));
    let router = crate::http::router(crate::http::AppState {
        peer_policy: Default::default(),
        manager: crate::manager::StreamManager::new(providers),
        networks: vec!["fixture".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Default::default(),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    });
    let request = |range: String| {
        let response = router.clone().oneshot(
            Request::get("/vod/fixture/file")
                .header(header::RANGE, range)
                .body(Body::empty())
                .unwrap(),
        );
        async move {
            let response = tokio::time::timeout(Duration::from_secs(3), response)
                .await
                .expect("range headers arrive promptly")
                .unwrap();
            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
            response
        }
    };
    let check = |response: axum::response::Response, start: u64| {
        let end = start + 3;
        let expected = &content[start as usize..=end as usize];
        async move {
            assert_eq!(
                response.headers()[header::CONTENT_RANGE],
                format!("bytes {start}-{end}/{TOTAL}")
            );
            let body = tokio::time::timeout(
                Duration::from_secs(3),
                axum::body::to_bytes(response.into_body(), 4),
            )
            .await
            .expect("range body arrives promptly")
            .unwrap();
            assert_eq!(&body[..], expected);
        }
    };
    let reply = |request: ScriptedRequest| {
        let start = (u64::from(request.index) * PIECE + u64::from(request.begin)) as usize;
        let end = start + request.length as usize;
        request.reply.send(content[start..end].to_vec()).unwrap();
    };

    let first = request(format!("bytes=0-{FIRST_END}")).await;
    // Leave the body unread while the producer fills its 64-piece body queue.
    tokio::time::timeout(Duration::from_secs(3), async {
        for index in 0..=80 {
            let request = seeder.requests.recv().await.unwrap();
            assert_eq!(request.index, index);
            reply(request);
        }
        while PieceStore::shared_chunk(&cache, 80, 0).await.is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the unread response populates the cache");

    check(request("bytes=2-5".into()).await, 2).await;

    // Keep serving any prefetch for the unread first response, and expose the other
    // downloads individually so we can hold their slots open.
    let (cold_tx, mut cold_rx) = mpsc::channel(4);
    let mut requests = std::mem::replace(&mut seeder.requests, mpsc::channel(1).1);
    let data = content.clone();
    let forward = tokio::spawn(async move {
        while let Some(request) = requests.recv().await {
            if u64::from(request.index) <= FIRST_END / PIECE {
                let start = (u64::from(request.index) * PIECE + u64::from(request.begin)) as usize;
                let end = start + request.length as usize;
                let _ = request.reply.send(data[start..end].to_vec());
            } else if cold_tx.send(request).await.is_err() {
                break;
            }
        }
    });

    let a = FIRST_END + 1;
    let b = a + PIECE;
    let range = |start| format!("bytes={start}-{}", start + 3);
    let one = request(range(a)).await;
    let two = request(range(b)).await;
    let (mut fetch_a, mut fetch_b) = tokio::time::timeout(Duration::from_secs(3), async {
        (cold_rx.recv().await.unwrap(), cold_rx.recv().await.unwrap())
    })
    .await
    .expect("two disjoint pieces start while the first body is unread");
    if fetch_a.index > fetch_b.index {
        std::mem::swap(&mut fetch_a, &mut fetch_b);
    }
    assert_eq!(u64::from(fetch_a.index), a / PIECE);
    assert_eq!(u64::from(fetch_b.index), b / PIECE);

    let overlap = request(range(a + 2)).await;
    let suffix = request("bytes=-4".into()).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), cold_rx.recv())
            .await
            .is_err(),
        "the overlapping piece shares its download and a third cold piece waits for a slot"
    );

    reply(fetch_a);
    check(one, a).await;
    check(overlap, a + 2).await;
    let fetch_suffix = tokio::time::timeout(Duration::from_secs(3), cold_rx.recv())
        .await
        .expect("the suffix can use the released slot")
        .unwrap();
    assert_eq!(u64::from(fetch_suffix.index), (TOTAL - 1) / PIECE);
    reply(fetch_suffix);
    check(suffix, TOTAL - 4).await;
    reply(fetch_b);
    check(two, b).await;

    drop(first);
    forward.abort();
    let _ = forward.await;
    seeder.stop().await;
}

#[tokio::test]
async fn open_range_downloads_each_covering_piece_at_most_once() {
    // 3 pieces of 16 bytes (one 16-byte block per piece). Two reads that both fall inside
    // piece 0: the second must be served from the cache the first populated, not re-downloaded.
    let (content, info) = make_vod_content(16, 16, 48);
    assert_eq!(info.piece_count(), 3);
    let served = Arc::new(AtomicU64::new(0));
    let addr = spawn_counting_vod_seeder(content.clone(), info.clone(), served.clone()).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 16, 128));
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };

    let first = read_all(vod.open_range(0, 3).await.unwrap()).await;
    assert_eq!(first, content[0..=3]);
    let second = read_all(vod.open_range(8, 11).await.unwrap()).await;
    assert_eq!(second, content[8..=11]);

    // Piece 0 is 16 bytes; both reads cover it, but the swarm served it exactly once.
    assert_eq!(
        served.load(Ordering::SeqCst),
        16,
        "the covering piece is downloaded once, then reused from cache"
    );
}

#[tokio::test]
async fn open_range_reuses_cached_pieces_larger_than_one_request() {
    // Real VOD pieces span many 16 KiB chunks. Two 32 KiB pieces plus a short 8 KiB final
    // piece: reads that overlap an already-downloaded piece must reuse it from the cache.
    const CHUNK: u64 = 16 * 1024;
    let (content, info) = make_vod_content(2 * CHUNK, CHUNK, 4 * CHUNK + CHUNK / 2);
    assert_eq!(info.piece_count(), 3);
    let served = Arc::new(AtomicU64::new(0));
    let addr = spawn_counting_vod_seeder(content.clone(), info.clone(), served.clone()).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || {
        PieceStore::new(2 * CHUNK, CHUNK, 16 * CHUNK)
    });
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };

    // Two reads inside piece 0, the second one in its second chunk.
    let first = read_all(vod.open_range(0, 3).await.unwrap()).await;
    assert_eq!(first, content[0..=3]);
    let start = CHUNK as usize + 100;
    let second = read_all(
        vod.open_range(start as u64, start as u64 + 99)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(second, content[start..start + 100]);
    assert_eq!(
        served.load(Ordering::SeqCst),
        2 * CHUNK,
        "piece 0 is fetched once"
    );

    // The short final piece is cached and reused too.
    let tail = 4 * CHUNK as usize + 10;
    for _ in 0..2 {
        let got = read_all(vod.open_range(tail as u64, tail as u64 + 9).await.unwrap()).await;
        assert_eq!(got, content[tail..tail + 10]);
    }
    assert_eq!(served.load(Ordering::SeqCst), 2 * CHUNK + CHUNK / 2);

    // A range spanning all three pieces serves cached pieces 0 and 2 and fetches only piece 1.
    let all = read_all(vod.open_range(0, content.len() as u64 - 1).await.unwrap()).await;
    assert_eq!(all, content);
    assert_eq!(served.load(Ordering::SeqCst), 4 * CHUNK + CHUNK / 2);
}

#[tokio::test]
async fn open_range_spanning_a_new_piece_downloads_only_the_missing_suffix() {
    // Read piece 0 first (caches it), then read [0, 20] which spans pieces 0 and 1: piece 0 is
    // served from cache, only piece 1 is fetched. The assembled bytes must still be correct.
    let (content, info) = make_vod_content(16, 16, 48);
    let served = Arc::new(AtomicU64::new(0));
    let addr = spawn_counting_vod_seeder(content.clone(), info.clone(), served.clone()).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 16, 128));
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };

    let _ = read_all(vod.open_range(0, 15).await.unwrap()).await; // piece 0
    let spanning = read_all(vod.open_range(0, 20).await.unwrap()).await;
    assert_eq!(spanning, content[0..=20]);
    // Piece 0 (16) downloaded once for the first read; piece 1 (16) for the spanning read.
    assert_eq!(served.load(Ordering::SeqCst), 32);
}

#[tokio::test]
async fn downloaded_vod_piece_is_served_to_an_inbound_bittorrent_peer() {
    let (content, info) = make_vod_content(16, 8, 32);
    let upstream =
        spawn_counting_vod_seeder(content.clone(), info.clone(), Arc::new(AtomicU64::new(0))).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 8, 128));
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info.clone()),
        bootstrap_peers: vec![upstream],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    assert_eq!(
        read_all(vod.open_range(0, 15).await.unwrap()).await,
        content[..16]
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(ace_swarm::listen::PeerListener::serve(
        listener,
        registry,
        random_peer_id(),
        [0; 8],
        8,
        Arc::new(Identity::generate()),
        8,
        None,
    ));
    let mut peer = PeerSession::new(TcpStream::connect(addr).await.unwrap());
    peer.perform_handshake(info.infohash, random_peer_id())
        .await
        .unwrap();
    peer.send(&PeerMessage::Interested).await.unwrap();
    loop {
        if matches!(peer.read_message().await.unwrap(), PeerMessage::Unchoke) {
            break;
        }
    }
    peer.send(&PeerMessage::Request {
        index: 0,
        begin: 4,
        length: 8,
    })
    .await
    .unwrap();
    loop {
        if let PeerMessage::Piece {
            index,
            begin,
            block,
        } = peer.read_message().await.unwrap()
        {
            assert_eq!((index, begin), (0, 4));
            assert_eq!(block, content[4..12]);
            break;
        }
    }
}

#[tokio::test]
async fn cancelled_range_finishes_background_transaction_before_overlap_downloads() {
    let (content, info) = make_vod_content(16, 16, 32);
    let served = Arc::new(AtomicU64::new(0));
    let upstream = spawn_counting_vod_seeder(content.clone(), info.clone(), served.clone()).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 16, 128));
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![upstream],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };

    let cancelled = vod.open_range(0, 15).await.unwrap();
    drop(cancelled);
    assert_eq!(
        read_all(vod.open_range(0, 15).await.unwrap()).await,
        content[..16]
    );
    assert_eq!(
        served.load(Ordering::SeqCst),
        16,
        "cancelled overlap cannot race a duplicate piece download/write"
    );
}

struct ScriptedRequest {
    index: u32,
    begin: u32,
    length: u32,
    reply: tokio::sync::oneshot::Sender<Vec<u8>>,
}

struct ScriptedSeeder {
    addr: SocketAddrV4,
    requests: mpsc::Receiver<ScriptedRequest>,
    shutdown: tokio::sync::oneshot::Sender<()>,
    join: tokio::task::JoinHandle<()>,
    closed: Arc<AtomicU64>,
}

impl ScriptedSeeder {
    async fn stop(self) {
        let _ = self.shutdown.send(());
        self.join.await.unwrap();
    }
}

// A test seeder whose request replies are controlled by the test. The listener owns all
// connection tasks and aborts/joins them on shutdown; client cancellation is observable through
// `closed` while an unanswered request is pending.
async fn spawn_scripted_vod_seeder(info: VodInfo) -> ScriptedSeeder {
    use ace_wire::handshake::Handshake;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinSet;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = match listener.local_addr().unwrap() {
        std::net::SocketAddr::V4(addr) => addr,
        _ => unreachable!(),
    };
    let (request_tx, requests) = mpsc::channel(32);
    let (shutdown, mut shutdown_rx) = tokio::sync::oneshot::channel();
    let closed = Arc::new(AtomicU64::new(0));
    let closed_for_task = closed.clone();
    let join = tokio::spawn(async move {
        let mut sessions = JoinSet::new();
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else { break };
                    let info = info.clone();
                    let request_tx = request_tx.clone();
                    let closed = closed_for_task.clone();
                    sessions.spawn(async move {
                        let mut handshake = [0; ace_wire::handshake::HANDSHAKE_LEN];
                        if socket.read_exact(&mut handshake).await.is_err() {
                            return;
                        }
                        let response = Handshake::new(info.infohash, random_peer_id()).encode();
                        if socket.write_all(&response).await.is_err() {
                            return;
                        }
                        let count = info.piece_count() as usize;
                        let mut bits = vec![0; count.div_ceil(8)];
                        for piece in 0..count {
                            bits[piece / 8] |= 0x80 >> (piece % 8);
                        }
                        if socket.write_all(&PeerMessage::Bitfield(bits).encode()).await.is_err()
                            || socket.write_all(&PeerMessage::Unchoke.encode()).await.is_err()
                        {
                            return;
                        }

                        let mut buffer = Vec::new();
                        let mut scratch = [0; 4096];
                        'session: loop {
                            loop {
                                match PeerMessage::decode(&buffer) {
                                    Ok(Some((message, used))) => {
                                        buffer.drain(..used);
                                        if let PeerMessage::Request { index, begin, length } = message {
                                            let (reply, response_rx) = tokio::sync::oneshot::channel();
                                            if request_tx.send(ScriptedRequest { index, begin, length, reply }).await.is_err() {
                                                break 'session;
                                            }
                                            tokio::select! {
                                                response = response_rx => {
                                                    let Ok(block) = response else { break 'session };
                                                    let message = PeerMessage::Piece { index, begin, block }.encode();
                                                    if socket.write_all(&message).await.is_err() {
                                                        break 'session;
                                                    }
                                                }
                                                read = socket.read(&mut scratch) => {
                                                    match read {
                                                        Ok(0) | Err(_) => break 'session,
                                                        Ok(n) => buffer.extend_from_slice(&scratch[..n]),
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Ok(None) => break,
                                    Err(_) => break 'session,
                                }
                            }
                            match socket.read(&mut scratch).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => buffer.extend_from_slice(&scratch[..n]),
                            }
                        }
                        closed.fetch_add(1, Ordering::SeqCst);
                    });
                }
                Some(_) = sessions.join_next(), if !sessions.is_empty() => {}
            }
        }
        sessions.abort_all();
        while sessions.join_next().await.is_some() {}
    });
    ScriptedSeeder {
        addr,
        requests,
        shutdown,
        join,
        closed,
    }
}

async fn next_scripted_request(seeders: &mut [ScriptedSeeder]) -> (usize, ScriptedRequest) {
    loop {
        for (index, seeder) in seeders.iter_mut().enumerate() {
            if let Ok(request) = seeder.requests.try_recv() {
                return (index, request);
            }
        }
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn open_range_rediscovers_when_cached_seeder_goes_away() {
    let (content, info) = make_vod_content(16, 16, 64);
    let mut first = spawn_scripted_vod_seeder(info.clone()).await;
    let replacement_bytes = Arc::new(AtomicU64::new(0));
    let replacement =
        spawn_counting_vod_seeder(content.clone(), info.clone(), replacement_bytes.clone()).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 16, 128));
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: Vec::new(),
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    let first_addr = first.addr;
    let discoveries = AtomicU64::new(0);
    let discover = Arc::new(move || match discoveries.fetch_add(1, Ordering::SeqCst) {
        0 => vec![first_addr],
        1 => vec![replacement],
        _ => panic!("a range must not repeatedly rediscover peers"),
    });

    tokio::time::timeout(
        Duration::from_secs(5),
        super::super::vod::VOD_DISCOVERY.scope(discover, async {
            for index in 0..2 {
                let start = index * 16;
                let source = vod.open_range(start, start + 15).await.unwrap();
                let request = first.requests.recv().await.unwrap();
                assert_eq!(u64::from(request.index), index);
                let piece = &content[start as usize..start as usize + 16];
                request.reply.send(piece.to_vec()).unwrap();
                assert_eq!(read_all(source).await, piece);
            }
            assert_eq!(replacement_bytes.load(Ordering::SeqCst), 0);
            first.stop().await;

            // Both the previously verified pieces and the uncached seek target must arrive.
            let source = vod.open_range(8, 39).await.unwrap();
            assert_eq!(read_all(source).await, content[8..40]);
            assert_eq!(replacement_bytes.load(Ordering::SeqCst), 16);

            let cached = vod.open_range(0, 47).await.unwrap();
            assert_eq!(read_all(cached).await, content[..48]);
            assert_eq!(replacement_bytes.load(Ordering::SeqCst), 16);

            let uncached = vod.open_range(48, 63).await.unwrap();
            assert_eq!(read_all(uncached).await, content[48..]);
            assert_eq!(replacement_bytes.load(Ordering::SeqCst), 32);
        }),
    )
    .await
    .expect("the range must recover from the replacement seeder");
}

#[tokio::test]
async fn empty_swarm_discovers_once_for_one_range() {
    let (_content, info) = make_vod_content(16, 16, 32);
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 16, 128));
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: Vec::new(),
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    let discoveries = Arc::new(AtomicU64::new(0));
    let counted = discoveries.clone();
    let discover = Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        Vec::<SocketAddrV4>::new()
    });

    let opened = tokio::time::timeout(
        Duration::from_secs(5),
        super::super::vod::VOD_DISCOVERY.scope(discover, vod.open_range(0, 15)),
    )
    .await
    .expect("an empty swarm must not wait on a second discovery");
    match opened {
        Err(ProviderError::NoPeers(_)) => {}
        Err(error) => panic!("unexpected error: {error:?}"),
        Ok(_) => panic!("an empty swarm has no peers for the range"),
    }
    assert_eq!(
        discoveries.load(Ordering::SeqCst),
        1,
        "an empty first discovery is retried on the next range, not inside this one"
    );
}

#[tokio::test]
async fn cancelling_multi_peer_range_is_followed_by_correct_overlapping_range() {
    let (content, info) = make_vod_content(16, 16, 32);
    let mut seeders = vec![
        spawn_scripted_vod_seeder(info.clone()).await,
        spawn_scripted_vod_seeder(info.clone()).await,
    ];
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 16, 128));
    let shared_store = store.0.clone();
    let vod = Arc::new(AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info.clone()),
        bootstrap_peers: seeders.iter().map(|s| s.addr).collect(),
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    });

    let cancelled = vod.open_range(0, 31).await.unwrap();
    let mut active = [false; 2];
    let mut pending = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !active.iter().all(|active| *active) {
            let (peer, request) = next_scripted_request(&mut seeders).await;
            active[peer] = true;
            pending.push(request);
        }
    })
    .await
    .expect("both peer sockets receive active piece requests");

    drop(cancelled);
    tokio::time::timeout(Duration::from_secs(3), async {
        while seeders
            .iter()
            .any(|seeder| seeder.closed.load(Ordering::SeqCst) == 0)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancellation closes every active upstream socket");
    drop(pending);

    let second = vod.open_range(0, 31).await.unwrap();
    let reader = tokio::spawn(read_all(second));
    let mut requested = Vec::new();
    let bytes = tokio::time::timeout(Duration::from_secs(3), async {
        while requested.len() < 2 {
            let (_, request) = next_scripted_request(&mut seeders).await;
            let start =
                request.index as usize * info.piece_length as usize + request.begin as usize;
            let end = start + request.length as usize;
            request.reply.send(content[start..end].to_vec()).unwrap();
            requested.push(request.index);
        }
        reader.await.unwrap()
    })
    .await
    .expect("the overlapping range completes");
    assert_eq!(bytes, content);
    assert!(seeders.iter().all(|s| s.closed.load(Ordering::SeqCst) >= 1));
    assert!(PieceStore::shared_block(&shared_store, 0, 0, 16)
        .await
        .is_some());

    for seeder in seeders {
        seeder.stop().await;
    }
}

#[tokio::test]
async fn out_of_order_and_corrupt_upstream_never_reseed_unverified_bytes() {
    let (content, info) = make_vod_content(16, 16, 32);
    let mut seeders = vec![
        spawn_scripted_vod_seeder(info.clone()).await,
        spawn_scripted_vod_seeder(info.clone()).await,
    ];
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(16, 16, 128));
    let shared_store = store.0.clone();
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info.clone()),
        bootstrap_peers: seeders.iter().map(|s| s.addr).collect(),
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };

    let source = vod.open_range(0, 31).await.unwrap();
    let mut first = None;
    let mut later = None;
    tokio::time::timeout(Duration::from_secs(3), async {
        while first.is_none() || later.is_none() {
            let (peer, request) = next_scripted_request(&mut seeders).await;
            if request.index == 0 {
                first = Some((peer, request));
            } else if request.index == 1 {
                later = Some((peer, request));
            } else {
                panic!("unexpected piece request: {}", request.index);
            }
        }
    })
    .await
    .expect("both peers are assigned concurrent pieces");

    let (_, later) = later.unwrap();
    let later_start = info.piece_length as usize;
    let later_end = later_start + later.length as usize;
    later
        .reply
        .send(content[later_start..later_end].to_vec())
        .unwrap();
    tokio::task::yield_now().await;
    assert!(PieceStore::shared_block(&shared_store, 1, 0, 16)
        .await
        .is_none());

    let (bad_peer, first) = first.unwrap();
    let mut corrupted = content[..first.length as usize].to_vec();
    corrupted[0] ^= 0xff;
    first.reply.send(corrupted).unwrap();
    let (retry_peer, retry) = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (peer, request) = next_scripted_request(&mut seeders).await;
            if request.index == 0 {
                break (peer, request);
            }
        }
    })
    .await
    .expect("corrupt piece is retried");
    assert_ne!(retry_peer, bad_peer, "a hash-failing peer is not reused");
    retry
        .reply
        .send(content[..retry.length as usize].to_vec())
        .unwrap();

    let got = tokio::time::timeout(Duration::from_secs(3), read_all(source))
        .await
        .expect("verified ordered pieces reach the source");
    assert_eq!(got, content);
    assert_eq!(
        PieceStore::shared_block(&shared_store, 0, 0, 16)
            .await
            .unwrap(),
        content[..16]
    );
    assert_eq!(
        PieceStore::shared_block(&shared_store, 1, 0, 16)
            .await
            .unwrap(),
        content[16..]
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let listener_task = tokio::spawn(ace_swarm::listen::PeerListener::serve(
        listener,
        registry,
        random_peer_id(),
        [0; 8],
        8,
        Arc::new(Identity::generate()),
        8,
        None,
    ));
    let mut peer = PeerSession::new(TcpStream::connect(addr).await.unwrap());
    peer.perform_handshake(info.infohash, random_peer_id())
        .await
        .unwrap();
    peer.send(&PeerMessage::Interested).await.unwrap();
    loop {
        if matches!(peer.read_message().await.unwrap(), PeerMessage::Unchoke) {
            break;
        }
    }
    for (index, expected) in [&content[..16], &content[16..]].into_iter().enumerate() {
        peer.send(&PeerMessage::Request {
            index: index as u32,
            begin: 0,
            length: 16,
        })
        .await
        .unwrap();
        loop {
            if let PeerMessage::Piece {
                index: got_index,
                begin,
                block,
            } = peer.read_message().await.unwrap()
            {
                assert_eq!((got_index, begin), (index as u32, 0));
                assert_eq!(block, expected);
                break;
            }
        }
    }

    listener_task.abort();
    let _ = listener_task.await;

    for seeder in seeders {
        seeder.stop().await;
    }
}

/// A disk cache write that fails with ENOSPC ends the running range and makes every later open
/// report `no_space` (#485). `/dev/full` stands in for a full disk: writes to it fail with ENOSPC.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn full_disk_mid_download_ends_the_range_with_no_space() {
    if !std::path::Path::new("/dev/full").exists() {
        eprintln!("skipping: /dev/full is unavailable");
        return;
    }
    let (content, info) = make_vod_content(16, 16, 32);
    let served = Arc::new(AtomicU64::new(0));
    let addr = spawn_counting_vod_seeder(content.clone(), info.clone(), served.clone()).await;
    let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../target/vod-enospc-485-{}",
        std::process::id()
    ));
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || {
        PieceStore::new_disk(16, 16, 128, dir.clone()).expect("disk store")
    });
    std::os::unix::fs::symlink("/dev/full", dir.join("0.piece")).unwrap();
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };

    let partial = read_all(vod.open_range(0, 31).await.unwrap()).await;
    assert!(partial.len() < 32, "the range ends early on a full disk");
    let error = vod
        .open_range(0, 31)
        .await
        .err()
        .expect("later opens refuse");
    assert!(matches!(error, ProviderError::NoSpace(_)), "{error}");
    assert_eq!(
        crate::start_status::StartError::from_provider(&error)
            .code
            .as_str(),
        "no_space"
    );
    drop(vod);
    drop(registry);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A fully cached range longer than the in-memory prefix is still served from the cache alone:
/// it must not search for peers, which would delay it, or fail it when the swarm is dead.
#[tokio::test]
async fn long_cached_range_is_served_without_peers() {
    const CHUNK: u64 = 256 * 1024;
    const PIECE: u64 = 8 * 1024 * 1024;
    // Three whole pieces, one more than the prefix holds, and a short final one.
    let (content, info) = make_vod_content(PIECE, CHUNK, 3 * PIECE + CHUNK / 2);
    let last = info.piece_count() - 1;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(PIECE, CHUNK, 5 * PIECE));
    for (index, piece) in content.chunks(PIECE as usize).enumerate() {
        for (chunk, data) in piece.chunks(CHUNK as usize).enumerate() {
            PieceStore::shared_try_put_chunk_with_header(
                &store.0,
                index as u64,
                chunk as u16,
                [0; 8],
                data,
            )
            .await
            .unwrap();
        }
    }
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: Vec::new(),
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    let discoveries = Arc::new(AtomicU64::new(0));
    let counted = discoveries.clone();
    let discover = Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        Vec::<SocketAddrV4>::new()
    });
    let end = content.len() as u64 - 1;
    // The whole file, and a range that stops before the short final piece.
    for (start, end) in [(0, end), (10, last * PIECE - 1)] {
        let source = super::super::vod::VOD_DISCOVERY
            .scope(discover.clone(), vod.open_range(start, end))
            .await
            .expect("a cached range needs no peers");
        let got = read_all(source).await;
        assert!(got == content[start as usize..=end as usize]);
    }
    assert_eq!(discoveries.load(Ordering::SeqCst), 0);
}

/// A fully cached VOD longer than the in-memory prefix: three whole 8 MiB pieces, one more than
/// the prefix holds, and a short final one. The store has no room beyond the content.
async fn long_cached_vod() -> (Vec<u8>, AceVodContent) {
    const CHUNK: u64 = 256 * 1024;
    const PIECE: u64 = 8 * 1024 * 1024;
    let (content, info) = make_vod_content(PIECE, CHUNK, 3 * PIECE + CHUNK / 2);
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || {
        PieceStore::new(PIECE, CHUNK, content.len() as u64)
    });
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: Vec::new(),
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    for index in 0..vod.info.piece_count() {
        cache_piece(&vod, &content, index).await;
    }
    (content, vod)
}

async fn cache_piece(vod: &AceVodContent, content: &[u8], index: u64) {
    let piece = content
        .chunks(vod.info.piece_length as usize)
        .nth(index as usize)
        .unwrap();
    for (chunk, data) in piece.chunks(vod.info.chunk_length as usize).enumerate() {
        PieceStore::shared_try_put_chunk_with_header(
            &vod.store.0,
            index,
            chunk as u16,
            [0; 8],
            data,
        )
        .await
        .unwrap();
    }
}

async fn read_all_soon(source: Box<dyn VodByteSource>) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(30), read_all(source))
        .await
        .expect("the range ends")
}

#[tokio::test]
async fn long_cached_range_does_not_wait_for_another_ranges_peer_search() {
    let (content, vod) = long_cached_vod().await;
    // Another range's search holds the peer list until it ends.
    let peers = vod.peers.clone();
    let _searching = peers.lock().await;
    let source = tokio::time::timeout(
        Duration::from_secs(3),
        vod.open_range(0, content.len() as u64 - 1),
    )
    .await
    .expect("a cached range does not wait for a search")
    .unwrap();
    assert!(read_all_soon(source).await == content);
}

/// Another handle of the same torrent can cache a piece that a stuck batch of this one still
/// waits for, and a write of another range can find the disk full. Neither stops a range whose
/// pieces are all cached.
#[tokio::test]
async fn long_cached_range_does_not_depend_on_other_downloads() {
    let (content, mut vod) = long_cached_vod().await;
    let info = vod.info.clone();
    // This peer accepts the connection and never says anything.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(addr) = silent.local_addr().unwrap() else {
        unreachable!()
    };
    vod.bootstrap_peers = vec![addr];
    *vod.store.0.lock().await =
        PieceStore::new(info.piece_length, info.chunk_length, content.len() as u64);
    let _stuck = vod
        .open_range(2 * info.piece_length, content.len() as u64 - 1)
        .await
        .unwrap();
    let _connection = silent.accept().await.unwrap();
    for index in 0..info.piece_count() {
        cache_piece(&vod, &content, index).await;
    }

    let source = vod.open_range(0, content.len() as u64 - 1).await.unwrap();
    assert!(read_all_soon(source).await == content, "stuck batch");

    let source = vod.open_range(0, content.len() as u64 - 1).await.unwrap();
    vod.no_space.store(true, Ordering::Release);
    assert!(read_all_soon(source).await == content, "full disk");
}

/// A cached piece may be evicted before the body reaches it. Configured peers, private or
/// bootstrap, need no search, so they must still be there to fetch it again. Without any, the
/// download searches for peers then.
#[tokio::test]
async fn long_cached_range_refetches_an_evicted_piece() {
    for mode in ["private", "bootstrap", "public"] {
        let (content, mut vod) = long_cached_vod().await;
        let info = vod.info.as_ref().clone();
        let served = Arc::new(AtomicU64::new(0));
        let addr = spawn_counting_vod_seeder(content.clone(), info.clone(), served.clone()).await;
        if mode == "private" {
            vod.peer_policy =
                ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some(&addr.to_string()))
                    .unwrap();
        } else if mode == "bootstrap" {
            vod.bootstrap_peers = vec![addr];
        }
        let searches = Arc::new(AtomicU64::new(0));
        let counted = searches.clone();
        let discover = Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            vec![addr]
        });
        let source = super::super::vod::VOD_DISCOVERY
            .scope(discover, vod.open_range(0, content.len() as u64 - 1))
            .await
            .unwrap();
        // The range's task has not run yet. Other pieces push out the three whole ones.
        {
            let mut store = vod.store.0.try_lock().unwrap();
            let data = vec![0; info.chunk_length as usize];
            let chunks = info.piece_length / info.chunk_length;
            for n in 0..2 * chunks + 1 {
                let piece = info.piece_count() + n / chunks;
                store.put_chunk(piece, (n % chunks) as u16, &data);
            }
            assert!(!store.has_piece(2));
        }
        let got = read_all_soon(source).await;
        assert_eq!(got.len(), content.len(), "{mode}");
        assert!(got == content, "{mode}");
        assert_eq!(served.load(Ordering::SeqCst), info.piece_length, "{mode}");
        assert_eq!(
            searches.load(Ordering::SeqCst),
            u64::from(mode == "public"),
            "{mode}"
        );
    }
}

/// Bounded synthetic VOD serving benchmark (release mode): cold whole-file download from a
/// local seeder, then warm whole-file and 1 MiB segment reads served from the piece cache.
///   cargo test --release --locked -p ace-engine vod_native_serving_measurement -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn vod_native_serving_measurement() {
    const CHUNK: u64 = 16 * 1024;
    const PIECE: u64 = 32 * CHUNK;
    const TOTAL: u64 = 64 * 1024 * 1024;
    const SEGMENT: u64 = 1024 * 1024;
    let (content, info) = make_vod_content(PIECE, CHUNK, TOTAL);
    let served = Arc::new(AtomicU64::new(0));
    let addr = spawn_counting_vod_seeder(content.clone(), info.clone(), served.clone()).await;
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || PieceStore::new(PIECE, CHUNK, 2 * TOTAL));
    let vod = AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    let mib = TOTAL as f64 / (1024.0 * 1024.0);
    let started = std::time::Instant::now();
    let cold = read_all(vod.open_range(0, TOTAL - 1).await.unwrap()).await;
    let cold_secs = started.elapsed().as_secs_f64();
    assert_eq!(cold.len() as u64, TOTAL);
    assert!(cold == content);
    let mut warm = Vec::new();
    let mut segments = Vec::new();
    for _ in 0..3 {
        let started = std::time::Instant::now();
        let bytes = read_all(vod.open_range(0, TOTAL - 1).await.unwrap()).await;
        warm.push(started.elapsed().as_secs_f64());
        assert_eq!(bytes.len() as u64, TOTAL);
        let started = std::time::Instant::now();
        let mut total = 0u64;
        for start in (0..TOTAL).step_by(SEGMENT as usize) {
            let end = (start + SEGMENT).min(TOTAL) - 1;
            total += read_all(vod.open_range(start, end).await.unwrap())
                .await
                .len() as u64;
        }
        segments.push(started.elapsed().as_secs_f64());
        assert_eq!(total, TOTAL);
    }
    warm.sort_by(f64::total_cmp);
    segments.sort_by(f64::total_cmp);
    assert_eq!(
        served.load(Ordering::SeqCst),
        TOTAL,
        "warm reads never re-download"
    );
    println!(
        "vod_native_serving_measurement: cold {:.1} MiB/s, warm whole-file median {:.1} MiB/s, \
         warm 1 MiB segments median {:.1} MiB/s",
        mib / cold_secs,
        mib / warm[1],
        mib / segments[1]
    );
}

/// Synthetic multi-file layout over 32 KiB pieces (16 KiB chunks), 7 pieces in all:
/// 0: [0, 40000) ends mid piece 1; 1: padding [40000, 41000); 2: zero-length at 41000;
/// 3: [41000, 141000) spans pieces 1..=4; 4: [141000, 201000) spans pieces 4..=6.
fn multi_file_vod() -> (Vec<u8>, VodInfo) {
    use ace_swarm::types::VodFile;
    let (content, mut info) = make_vod_content(32 * 1024, 16 * 1024, 201_000);
    let file = |offset, length, padding| VodFile {
        offset,
        length,
        padding,
    };
    info.files = Some(Arc::from([
        file(0, 40_000, false),
        file(40_000, 1_000, true),
        file(41_000, 0, false),
        file(41_000, 100_000, false),
        file(141_000, 60_000, false),
    ]));
    (content, info)
}

/// A real VOD handle behind the manager's admission wrapper, as `Manager::resolve_vod` returns
/// it, so selection exercises the trait forwarding production uses.
fn admitted(vod: AceVodContent) -> Arc<dyn VodContent> {
    let admission = crate::admission::Admission::new(0);
    Arc::new(crate::admission::Content(Arc::new(
        crate::admission::ContentOwner {
            inner: Box::new(vod),
            _reservation: admission.reserve().unwrap(),
        },
    )))
}

fn multi_file_handle(info: VodInfo, addr: SocketAddrV4) -> AceVodContent {
    let registry = SeedRegistry::new();
    let store = registry.lease_store(info.infohash, || {
        PieceStore::new(info.piece_length, info.chunk_length, 1024 * 1024)
    });
    AceVodContent {
        peer_policy: Default::default(),
        info: Arc::new(info),
        bootstrap_peers: vec![addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        store,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    }
}

fn distinct(requested: &std::sync::Mutex<Vec<u32>>) -> Vec<u32> {
    let mut pieces = requested.lock().unwrap().clone();
    pieces.sort_unstable();
    pieces.dedup();
    pieces
}

#[tokio::test]
async fn selected_file_emits_only_its_bytes_from_only_its_covering_pieces() {
    let (content, info) = multi_file_vod();
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let addr = spawn_recording_vod_seeder(
        content.clone(),
        info.clone(),
        Default::default(),
        requested.clone(),
        None,
    )
    .await;
    let torrent = admitted(multi_file_handle(info, addr));
    assert_eq!(torrent.files().map(<[_]>::len), Some(5));

    // A mid-piece start and a mid-piece end inside file 3: only covering pieces 1..=2.
    let file = crate::vod_select::select(torrent.clone(), Some(3))
        .await
        .unwrap();
    assert_eq!(file.content_length(), 100_000);
    let middle = read_all(file.open_range(10, 25_000).await.unwrap()).await;
    assert_eq!(middle, content[41_010..=66_000]);
    assert_eq!(distinct(&requested), [1, 2]);

    // The whole file: verified covering pieces 1..=4, sliced to exactly its 100000 bytes.
    let whole = read_all(file.open_range(0, 99_999).await.unwrap()).await;
    assert_eq!(whole, content[41_000..141_000]);
    assert_eq!(distinct(&requested), [1, 2, 3, 4]);

    // The aggregate is never a selectable file, and padding or a missing selector is refused.
    for (index, expected) in [
        (None, crate::vod_select::FileSelectionError::Required),
        (Some(1), crate::vod_select::FileSelectionError::Padding),
        (Some(5), crate::vod_select::FileSelectionError::OutOfRange),
    ] {
        assert!(matches!(
            crate::vod_select::select(torrent.clone(), index).await,
            Err(crate::vod_select::SelectError::Selection(error)) if error == expected
        ));
    }
    let empty = crate::vod_select::select(torrent, Some(2)).await.unwrap();
    assert_eq!(empty.content_length(), 0);
}

#[tokio::test]
async fn boundary_piece_downloaded_for_one_file_is_reused_by_the_next() {
    let (content, info) = multi_file_vod();
    let chunks_per_piece = info.chunks_per_piece() as usize;
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let addr = spawn_recording_vod_seeder(
        content.clone(),
        info.clone(),
        Default::default(),
        requested.clone(),
        None,
    )
    .await;
    let torrent = admitted(multi_file_handle(info, addr));
    let third = crate::vod_select::select(torrent.clone(), Some(3))
        .await
        .unwrap();
    let fourth = crate::vod_select::select(torrent, Some(4)).await.unwrap();

    // File 3 ends inside piece 4, where file 4 begins. Reading file 3 to its end and then file
    // 4 from its first byte must download piece 4 once, from the shared torrent store.
    let tail = read_all(third.open_range(99_000, 99_999).await.unwrap()).await;
    assert_eq!(tail, content[140_000..141_000]);
    let head = read_all(fourth.open_range(0, 59_999).await.unwrap()).await;
    assert_eq!(head, content[141_000..201_000]);
    let requests = requested.lock().unwrap().clone();
    assert_eq!(
        requests.iter().filter(|piece| **piece == 4).count(),
        chunks_per_piece,
        "the shared boundary piece is fetched once"
    );
    assert_eq!(distinct(&requested), [4, 5, 6]);
}

#[tokio::test]
async fn selected_file_never_emits_bytes_from_an_unverified_covering_piece() {
    // Piece 1 holds the end of file 0, the padding and the start of file 3. Corrupt it on
    // every serve: neither neighbouring file may emit a byte of it.
    let (content, info) = multi_file_vod();
    let addr = spawn_recording_vod_seeder(
        content.clone(),
        info.clone(),
        Default::default(),
        Default::default(),
        Some(1),
    )
    .await;
    let torrent = admitted(multi_file_handle(info, addr));
    let third = crate::vod_select::select(torrent.clone(), Some(3))
        .await
        .unwrap();
    let got = read_all(third.open_range(0, 99_999).await.unwrap()).await;
    assert!(got.is_empty(), "the first covering piece never verified");

    let first = crate::vod_select::select(torrent, Some(0)).await.unwrap();
    let got = read_all(first.open_range(0, 39_999).await.unwrap()).await;
    assert_eq!(
        got,
        content[..32_768],
        "only the verified piece 0 is emitted"
    );
}

/// The serving measurement for one selected file of a multi-file torrent: a 62 MiB middle
/// file that starts and ends mid-piece, read through `vod_select` and the admission wrapper.
///   cargo test --release --locked -p ace-engine vod_selected_file_serving_measurement -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn vod_selected_file_serving_measurement() {
    use ace_swarm::types::VodFile;
    const CHUNK: u64 = 16 * 1024;
    const PIECE: u64 = 32 * CHUNK;
    const TOTAL: u64 = 64 * 1024 * 1024;
    const SEGMENT: u64 = 1024 * 1024;
    const START: u64 = 1024 * 1024 + 12_345;
    const LENGTH: u64 = 62 * 1024 * 1024;
    let (content, mut info) = make_vod_content(PIECE, CHUNK, TOTAL);
    let single_file_info = info.clone();
    info.files = Some(Arc::from([
        VodFile {
            offset: 0,
            length: START,
            padding: false,
        },
        VodFile {
            offset: START,
            length: LENGTH,
            padding: false,
        },
        VodFile {
            offset: START + LENGTH,
            length: TOTAL - START - LENGTH,
            padding: false,
        },
    ]));
    let addr = spawn_counting_vod_seeder(content.clone(), info.clone(), Default::default()).await;
    let registry = SeedRegistry::new();
    let make_handle = |info: VodInfo| AceVodContent {
        peer_policy: Default::default(),
        store: registry.lease_store(info.infohash, || PieceStore::new(PIECE, CHUNK, 2 * TOTAL)),
        info: Arc::new(info),
        bootstrap_peers: vec![addr],
        announce_peer_port: tokio::sync::watch::channel(None).1,
        peers: Arc::new(tokio::sync::Mutex::new(None)),
        downloads: Default::default(),
        no_space: Default::default(),
        file_preflight: None,
    };
    // The single-file control reads the same torrent-wide ranges from the same warm cache.
    let single_file = admitted(make_handle(single_file_info));
    let torrent = admitted(make_handle(info));
    let file = crate::vod_select::select(torrent, Some(1)).await.unwrap();
    let expected = &content[START as usize..(START + LENGTH) as usize];
    let mib = LENGTH as f64 / (1024.0 * 1024.0);
    let started = std::time::Instant::now();
    let cold = read_all(file.open_range(0, LENGTH - 1).await.unwrap()).await;
    let cold_secs = started.elapsed().as_secs_f64();
    assert!(cold == expected);
    let mut warm = Vec::new();
    let mut segments = Vec::new();
    let mut single_file_segments = Vec::new();
    for _ in 0..3 {
        let started = std::time::Instant::now();
        let bytes = read_all(file.open_range(0, LENGTH - 1).await.unwrap()).await;
        warm.push(started.elapsed().as_secs_f64());
        assert_eq!(bytes.len() as u64, LENGTH);
        let started = std::time::Instant::now();
        let mut total = 0u64;
        for start in (0..LENGTH).step_by(SEGMENT as usize) {
            let end = (start + SEGMENT).min(LENGTH) - 1;
            total += read_all(file.open_range(start, end).await.unwrap())
                .await
                .len() as u64;
        }
        segments.push(started.elapsed().as_secs_f64());
        assert_eq!(total, LENGTH);

        let started = std::time::Instant::now();
        let mut total = 0u64;
        for offset in (0..LENGTH).step_by(SEGMENT as usize) {
            let start = START + offset;
            let end = (start + SEGMENT).min(START + LENGTH) - 1;
            total += read_all(single_file.open_range(start, end).await.unwrap())
                .await
                .len() as u64;
        }
        single_file_segments.push(started.elapsed().as_secs_f64());
        assert_eq!(total, LENGTH);
    }
    warm.sort_by(f64::total_cmp);
    segments.sort_by(f64::total_cmp);
    single_file_segments.sort_by(f64::total_cmp);
    println!(
        "vod_selected_file_serving_measurement: cold {:.1} MiB/s, warm whole-file median {:.1} \
         MiB/s, warm 1 MiB segments median {:.1} MiB/s, same offsets without selection {:.1} MiB/s",
        mib / cold_secs,
        mib / warm[1],
        mib / segments[1],
        mib / single_file_segments[1]
    );
}
