//! Attribution of pieces failing their source signature to the peer that sent them (#561).
use super::*;

const PIECE: u32 = 7;
const CHUNKS: u16 = 2;

enum Seen {
    /// The peer was asked for every chunk of a piece.
    Request(usize, u32),
    /// The pool closed this peer's connection.
    Closed(usize),
}

struct SignedPiece {
    info: StreamInfo,
    payload: Vec<u8>,
    authentic: Vec<u8>,
    corrupt: Vec<u8>,
}

impl SignedPiece {
    fn new() -> Self {
        let auth = ace_wire::live_auth::LiveSourceAuth::generate();
        let payload: Vec<u8> = (0..4)
            .flat_map(|cc| {
                let mut packet = vec![0x55; 188];
                packet[..4].copy_from_slice(&[0x47, 0x01, 0x00, 0x10 | cc]);
                packet
            })
            .collect();
        let mut authentic = payload.clone();
        authentic.extend(auth.sign(&payload));
        let mut corrupt = authentic.clone();
        corrupt[0] ^= 1;
        let info = StreamInfo {
            protection: None,
            infohash: [0; 20],
            piece_length: authentic.len() as u64,
            chunk_length: authentic.len() as u64 / CHUNKS as u64,
            trackers: vec![],
            metadata: StreamMetadata::default(),
            sig_len: auth.signature_len(),
            source_pubkey: auth.pubkey_der(),
        };
        Self {
            info,
            payload,
            authentic,
            corrupt,
        }
    }

    fn chunk(&self, bytes: &[u8], chunk: u16) -> Vec<u8> {
        let len = self.info.chunk_length as usize;
        let begin = chunk as usize * len;
        bytes[begin..begin + len].to_vec()
    }

    fn authentic_chunk(&self, chunk: u16) -> Vec<u8> {
        self.chunk(&self.authentic, chunk)
    }

    fn corrupt_chunk(&self, chunk: u16) -> Vec<u8> {
        self.chunk(&self.corrupt, chunk)
    }
}

/// Loopback upstreams scripted by the test: each reports full-piece requests and its own
/// disconnect, and sends exactly the chunks the test hands it.
struct Swarm {
    addrs: Vec<SocketAddrV4>,
    send: Vec<mpsc::UnboundedSender<Option<PeerMessage>>>,
    seen: mpsc::UnboundedReceiver<Seen>,
    servers: Vec<tokio::task::JoinHandle<()>>,
    rx: mpsc::Receiver<LiveOutput>,
    observer: Arc<TestObserver>,
    pool: tokio::task::JoinHandle<SessionCandidates>,
}

impl Swarm {
    async fn start(piece: &SignedPiece, peers: usize, policy: LiveRecoveryConfig) -> Self {
        let (seen_tx, seen) = mpsc::unbounded_channel();
        let mut addrs = Vec::new();
        let mut send = Vec::new();
        let mut servers = Vec::new();
        let mut upstreams = Vec::new();
        for index in 0..peers {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = match listener.local_addr().unwrap() {
                std::net::SocketAddr::V4(addr) => addr,
                _ => unreachable!(),
            };
            let client = TcpStream::connect(addr).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            let (chunk_tx, mut chunk_rx) = mpsc::unbounded_channel::<Option<PeerMessage>>();
            let seen_tx = seen_tx.clone();
            servers.push(tokio::spawn(async move {
                let mut session = PeerSession::new(server);
                loop {
                    tokio::select! {
                        msg = session.read_message() => match msg {
                            Ok(PeerMessage::Unknown { id: 6, payload }) => {
                                let piece = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                                let chunk = u16::from_be_bytes(payload[8..10].try_into().unwrap());
                                if chunk == CHUNKS - 1 {
                                    let _ = seen_tx.send(Seen::Request(index, piece));
                                }
                            }
                            Ok(_) => {}
                            Err(_) => {
                                let _ = seen_tx.send(Seen::Closed(index));
                                return;
                            }
                        },
                        command = chunk_rx.recv() => {
                            let Some(Some(message)) = command else {
                                return;
                            };
                            let _ = session.send(&message).await;
                        }
                    }
                }
            }));
            addrs.push(addr);
            send.push(chunk_tx);
            upstreams.push(ConnectedUpstream {
                session: PeerSession::new(client),
                addr,
                window: live_pos(PIECE as i64, PIECE as i64),
                unchoked: true,
                yourip: None,
                client: Default::default(),
            });
        }
        let observer = TestObserver::new(
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU32::new(0)),
            Arc::new(AtomicU32::new(0)),
        );
        let seed = SeedConfig {
            peer_policy: Default::default(),
            metrics: Some(observer.clone()),
            registry: SeedRegistry::new(),
            store_factory: test_store_factory(4096, None),
            enabled: false,
            prefetch_pieces: 0,
            skip_repeats: true,
            live_recovery: policy,
            warm_peers: WarmPeerCache::memory(),
        };
        let mut candidates = SessionCandidates::default();
        for &addr in &addrs {
            candidates.learn(addr, CandidateKind::Discovered);
        }
        let info = piece.info.clone();
        let (tx, rx) = mpsc::channel(4);
        let pool = tokio::spawn(async move {
            let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(
                info.piece_length,
                info.chunk_length,
                4096,
            )));
            FollowPoolFixture::new(&info, CHUNKS, &tx, &seed, &store)
                .candidates(&mut candidates)
                .run(upstreams)
                .await;
            candidates
        });
        Self {
            addrs,
            send,
            seen,
            servers,
            rx,
            observer,
            pool,
        }
    }

    async fn next(&mut self) -> Seen {
        tokio::time::timeout(Duration::from_secs(5), self.seen.recv())
            .await
            .expect("pool must act on the scripted peers")
            .unwrap()
    }

    async fn next_request(&mut self) -> usize {
        self.next_request_for(PIECE).await
    }

    async fn next_request_for(&mut self, expected: u32) -> usize {
        match self.next().await {
            Seen::Request(peer, piece) => {
                assert_eq!(piece, expected);
                peer
            }
            Seen::Closed(peer) => panic!("peer {peer} was disconnected unexpectedly"),
        }
    }

    fn send(&self, peer: usize, chunk: u16, bytes: Vec<u8>) {
        self.send[peer]
            .send(Some(build_piece(0, PIECE, chunk, [0; 8], &bytes)))
            .unwrap();
    }

    fn close(&self, peer: usize) {
        self.send[peer].send(None).unwrap();
    }

    async fn output(&mut self) -> Vec<u8> {
        tokio::time::timeout(Duration::from_secs(5), self.rx.recv())
            .await
            .expect("verified piece must be emitted")
            .unwrap()
            .bytes
            .to_vec()
    }

    /// Bytes of `peer`'s late copy that the pool did not publish again.
    async fn late_copy_rejected(&mut self, peer: usize, piece: &SignedPiece) -> u64 {
        self.late_copy_rejected_for(peer, PIECE, piece).await
    }

    async fn late_copy_rejected_for(
        &mut self,
        peer: usize,
        index: u32,
        piece: &SignedPiece,
    ) -> u64 {
        let first = piece.authentic_chunk(0);
        let second = piece.authentic_chunk(1);
        let bytes = (first.len() + second.len()) as u64;
        for (chunk, data) in [(0, first), (1, second)] {
            self.send[peer]
                .send(Some(build_piece(0, index, chunk, [0; 8], &data)))
                .unwrap();
        }
        match tokio::time::timeout(Duration::from_millis(200), self.rx.recv()).await {
            Err(_) | Ok(None) => bytes,
            Ok(Some(output)) => panic!(
                "late blocks were published again ({} bytes)",
                output.bytes.len()
            ),
        }
    }

    fn signature_rejects(&self) -> usize {
        self.observer
            .snapshot()
            .recovery_events
            .iter()
            .filter(|event| **event == RecoveryEvent::SignatureReject)
            .count()
    }

    /// Stop the pool and confirm which peers it disconnected before shutdown.
    async fn finish(mut self) -> (SessionCandidates, Vec<usize>) {
        let mut closed = Vec::new();
        while let Ok(seen) = self.seen.try_recv() {
            match seen {
                Seen::Closed(peer) => closed.push(peer),
                Seen::Request(..) => panic!("unexpected request after the piece completed"),
            }
        }
        drop(self.rx);
        let candidates = self.pool.await.unwrap();
        for server in self.servers {
            server.await.unwrap();
        }
        (candidates, closed)
    }

    /// Assemble piece 7 from two peers: the first assigned peer sends a corrupt chunk 0
    /// and goes silent, then the backup request on the other peer completes the
    /// piece with chunk 1. Returns the peer the solo refetch was assigned to.
    async fn mixed_source_reject(&mut self, piece: &SignedPiece) -> usize {
        let first = self.next_request().await;
        self.send(first, 0, piece.corrupt_chunk(0));
        let retry = self.next_request().await;
        assert_ne!(retry, first, "the silent peer still holds its request slot");
        self.send(retry, 1, piece.authentic_chunk(1));
        // The refetch request is only issued once the mixed piece was rejected.
        let owner = self.next_request().await;
        assert_eq!(self.signature_rejects(), 1);
        owner
    }
}

fn policy() -> LiveRecoveryConfig {
    LiveRecoveryConfig {
        max_active_upstreams: 2,
        max_piece_advance: 1,
        request_timeout_ms: 200,
        request_check_interval_ms: 10,
        ..default_live_recovery()
    }
}

fn rejected(candidates: &SessionCandidates, addr: SocketAddrV4) -> bool {
    candidates
        .failure_snapshot(addr)
        .is_some_and(|(_, retry_at)| {
            retry_at >= Instant::now() + reconnect::REJECTED_PEER_COOLDOWN / 2
        })
}

#[tokio::test]
async fn single_source_bad_piece_disconnects_and_avoids_that_peer() {
    let piece = SignedPiece::new();
    let mut swarm = Swarm::start(&piece, 2, policy()).await;
    // A first failure, even with every block from one peer, only makes the piece solo.
    let first = swarm.next_request().await;
    swarm.send(first, 0, piece.corrupt_chunk(0));
    swarm.send(first, 1, piece.corrupt_chunk(1));
    let bad = swarm.next_request().await;
    assert_eq!(swarm.signature_rejects(), 1);
    // The solo owner sends every block of the piece and it fails again: proven bad.
    swarm.send(bad, 0, piece.corrupt_chunk(0));
    swarm.send(bad, 1, piece.corrupt_chunk(1));
    // The disconnect and the refetch are reported by different peer tasks, in any order.
    let (mut closed, mut retry) = (None, None);
    for _ in 0..2 {
        match swarm.next().await {
            Seen::Closed(peer) => closed = Some(peer),
            Seen::Request(peer, PIECE) => retry = Some(peer),
            Seen::Request(_, other) => panic!("unexpected request for piece {other}"),
        }
    }
    assert_eq!(closed, Some(bad), "the failed solo owner is disconnected");
    let good = retry.expect("the piece must be refetched from the remaining peer");
    assert_ne!(good, bad);
    swarm.send(good, 0, piece.authentic_chunk(0));
    swarm.send(good, 1, piece.authentic_chunk(1));
    // The TS resynchronizer retains one packet for its next-sync check.
    assert_eq!(swarm.output().await, piece.payload[..564]);
    assert_eq!(swarm.signature_rejects(), 2);
    let addrs = swarm.addrs.clone();
    let (candidates, _) = swarm.finish().await;
    assert!(
        rejected(&candidates, addrs[bad]),
        "bad peer must not be redialled soon"
    );
    assert!(!rejected(&candidates, addrs[good]));
}

#[tokio::test]
async fn mixed_source_bad_piece_from_an_idle_hedge_penalises_nobody() {
    let piece = SignedPiece::new();
    let policy = LiveRecoveryConfig {
        request_timeout_ms: 1500,
        request_check_interval_ms: 1500,
        ..policy()
    };
    let mut swarm = Swarm::start(&piece, 2, policy).await;
    let owner = tokio::time::timeout(
        Duration::from_millis(1250),
        swarm.mixed_source_reject(&piece),
    )
    .await
    .expect("the idle pool must hedge before its regular request check");
    swarm.send(owner, 0, piece.authentic_chunk(0));
    swarm.send(owner, 1, piece.authentic_chunk(1));
    assert_eq!(swarm.output().await, piece.payload[..564]);
    assert_eq!(swarm.signature_rejects(), 1);
    let addrs = swarm.addrs.clone();
    let (candidates, closed) = swarm.finish().await;
    assert!(closed.is_empty(), "no peer is disconnected: {closed:?}");
    for addr in addrs {
        assert!(!rejected(&candidates, addr));
    }
}

#[tokio::test]
async fn solo_piece_ignores_chunks_from_other_peers() {
    let piece = SignedPiece::new();
    let mut swarm = Swarm::start(&piece, 2, policy()).await;
    let owner = swarm.mixed_source_reject(&piece).await;
    let other = 1 - owner;
    // Unsolicited corrupt bytes for the whole piece from the non-owner. Accepted, they
    // would complete and fail the piece a second time.
    swarm.send(other, 0, piece.corrupt_chunk(0));
    swarm.send(other, 1, piece.corrupt_chunk(1));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(swarm.signature_rejects(), 1);
    swarm.send(owner, 0, piece.authentic_chunk(0));
    swarm.send(owner, 1, piece.authentic_chunk(1));
    assert_eq!(swarm.output().await, piece.payload[..564]);
    assert_eq!(swarm.signature_rejects(), 1);
    let (_, closed) = swarm.finish().await;
    assert!(closed.is_empty(), "no peer is disconnected: {closed:?}");
}

#[tokio::test]
async fn silent_solo_peer_hands_the_piece_over_after_the_timeout() {
    let piece = SignedPiece::new();
    let policy = policy();
    let mut swarm = Swarm::start(&piece, 2, policy).await;
    let silent = swarm.mixed_source_reject(&piece).await;
    let assigned = Instant::now();
    // A partial from the silent owner must not be mixed into the next peer's fetch.
    swarm.send(silent, 0, piece.corrupt_chunk(0));
    let next = swarm.next_request().await;
    let waited = assigned.elapsed();
    assert_ne!(
        next, silent,
        "the held slot steers the handover to another peer"
    );
    assert!(
        waited >= policy.request_timeout() * 3 / 2,
        "handover follows the solo silence timeout, not the request timeout: {waited:?}"
    );
    swarm.send(next, 1, piece.authentic_chunk(1));
    swarm.send(next, 0, piece.authentic_chunk(0));
    assert_eq!(swarm.output().await, piece.payload[..564]);
    assert_eq!(swarm.signature_rejects(), 1);
    let (_, closed) = swarm.finish().await;
    assert!(
        closed.is_empty(),
        "silence alone is not punished: {closed:?}"
    );
}

#[tokio::test]
async fn departing_former_owner_leaves_the_solo_piece_with_its_new_owner() {
    let piece = SignedPiece::new();
    let policy = LiveRecoveryConfig {
        max_active_upstreams: 3,
        ..policy()
    };
    let mut swarm = Swarm::start(&piece, 3, policy).await;
    let former = swarm.mixed_source_reject(&piece).await;
    // The owner stays silent, so the piece is handed to another peer.
    let owner = swarm.next_request().await;
    assert_ne!(owner, former);
    swarm.send(owner, 1, piece.authentic_chunk(1));
    // The former owner still holds its request slot for the piece. Its departure must not
    // requeue the piece for the idle third peer, which would displace the new owner.
    swarm.close(former);
    tokio::time::sleep(policy.request_timeout() / 2).await;
    if let Ok(seen) = swarm.seen.try_recv() {
        match seen {
            Seen::Request(peer, piece) => {
                panic!("piece {piece} was requested again from peer {peer}")
            }
            Seen::Closed(peer) => panic!("peer {peer} was disconnected unexpectedly"),
        }
    }
    swarm.send(owner, 0, piece.authentic_chunk(0));
    assert_eq!(swarm.output().await, piece.payload[..564]);
    assert_eq!(swarm.signature_rejects(), 1);
    let (_, closed) = swarm.finish().await;
    assert!(closed.is_empty(), "no peer is disconnected: {closed:?}");
}

/// One slow owner, and a second peer that can answer the cursor. The pool's own
/// half-timeout wake issues the backup. Deadlines use `std::time::Instant`, so this
/// runs on the wall clock: a paused Tokio timer would fire while that instant still
/// showed the request as younger than 750 ms.
#[tokio::test]
#[ignore = "wall-clock pool measurement of the cursor hedge; run explicitly in release mode"]
async fn live_cursor_hedge_measurement() {
    const ROUNDS: u64 = 4;
    const SLOW_ANSWER_MS: u64 = 1_400;
    const FAST_ANSWER_MS: u64 = 50;
    const STARTUP_MS: u64 = 30_000;
    const PIECE_MEDIA_MS: u64 = 500;
    let without = measure_actor_gap(false, ROUNDS, SLOW_ANSWER_MS, FAST_ANSWER_MS).await;
    let with = measure_actor_gap(true, ROUNDS, SLOW_ANSWER_MS, FAST_ANSWER_MS).await;
    let without_model = modeled_playback_gap(without.output_gap_ms, STARTUP_MS, PIECE_MEDIA_MS);
    let with_model = modeled_playback_gap(with.output_gap_ms, STARTUP_MS, PIECE_MEDIA_MS);
    println!(
        "hedge=false rounds={ROUNDS} slow_answer_ms={SLOW_ANSWER_MS} measured_output_gap_ms={} duplicate_payload_bytes={} startup_ms={STARTUP_MS} modeled_playback_gap_ms={without_model}",
        without.output_gap_ms, without.duplicate_bytes
    );
    println!(
        "hedge=true rounds={ROUNDS} slow_answer_ms={SLOW_ANSWER_MS} fast_answer_ms={FAST_ANSWER_MS} measured_backup_request_ms={} measured_output_gap_ms={} duplicate_payload_bytes={} startup_ms={STARTUP_MS} modeled_playback_gap_ms={with_model}",
        with.backup_request_ms, with.output_gap_ms, with.duplicate_bytes
    );
    let trained = measured_backup_gap().await;
    println!(
        "hedge=measured measured_backup_request_ms={} measured_output_gap_ms={} duplicate_payload_bytes={}",
        trained.backup_request_ms, trained.output_gap_ms, trained.duplicate_bytes
    );
}

struct ActorGap {
    backup_request_ms: u64,
    output_gap_ms: u64,
    duplicate_bytes: u64,
}

async fn measure_actor_gap(
    hedge: bool,
    rounds: u64,
    slow_answer_ms: u64,
    fast_answer_ms: u64,
) -> ActorGap {
    let piece = SignedPiece::new();
    let policy = LiveRecoveryConfig {
        max_active_upstreams: if hedge { 2 } else { 1 },
        max_piece_advance: 1,
        request_timeout_ms: 1500,
        request_check_interval_ms: 1500,
        ..default_live_recovery()
    };
    let mut backup_request_ms = 0;
    let mut output_gap_ms = 0;
    let mut duplicate_bytes = 0;
    for _ in 0..rounds {
        let mut swarm = Swarm::start(&piece, if hedge { 2 } else { 1 }, policy).await;
        let owner = swarm.next_request().await;
        let started = Instant::now();
        let answer = if hedge {
            let backup = swarm.next_request().await;
            assert_ne!(backup, owner, "the idle pool must ask the other peer");
            let waited = started.elapsed().as_millis() as u64;
            assert!(
                (700..1_000).contains(&waited),
                "backup request was not the half-timeout wake: {waited} ms"
            );
            backup_request_ms = backup_request_ms.max(waited);
            tokio::time::sleep(Duration::from_millis(fast_answer_ms)).await;
            backup
        } else {
            tokio::time::sleep(Duration::from_millis(slow_answer_ms)).await;
            owner
        };
        swarm.send(answer, 0, piece.authentic_chunk(0));
        swarm.send(answer, 1, piece.authentic_chunk(1));
        let _ = swarm.output().await;
        let gap = started.elapsed().as_millis() as u64;
        if hedge {
            assert!(
                (700..1_100).contains(&gap),
                "hedged output gap was not the measured wake plus the fast answer: {gap} ms"
            );
            duplicate_bytes += swarm.late_copy_rejected(owner, &piece).await;
        } else {
            assert!(
                (slow_answer_ms..1_600).contains(&gap),
                "single-owner output gap was not the slow answer: {gap} ms"
            );
        }
        output_gap_ms = output_gap_ms.max(gap);
        swarm.finish().await;
    }
    ActorGap {
        backup_request_ms,
        output_gap_ms,
        duplicate_bytes,
    }
}

/// Train both real socket peers with complete signed pieces before stalling a
/// single cursor owner. The first HAVE bypasses initial peer ranking on purpose.
async fn measured_backup_gap() -> ActorGap {
    let piece = SignedPiece::new();
    let policy = LiveRecoveryConfig {
        max_active_upstreams: 2,
        max_piece_advance: 1,
        request_timeout_ms: 1500,
        request_check_interval_ms: 1500,
        ..default_live_recovery()
    };
    let mut swarm = Swarm::start(&piece, 2, policy).await;
    let slow = swarm.next_request().await;
    let fast = 1 - slow;
    let have = |swarm: &Swarm, peer: usize, index| {
        swarm.send[peer]
            .send(Some(PeerMessage::Have(index)))
            .unwrap();
    };
    let answer = |swarm: &Swarm, peer: usize, index| {
        for chunk in 0..CHUNKS {
            let msg = build_piece(0, index, chunk, [0; 8], &piece.authentic_chunk(chunk));
            swarm.send[peer].send(Some(msg)).unwrap();
        }
    };
    tokio::time::sleep(Duration::from_millis(350)).await;
    answer(&swarm, slow, PIECE);
    let _ = swarm.output().await;

    have(&swarm, fast, PIECE + 1);
    assert_eq!(swarm.next_request_for(PIECE + 1).await, fast);
    tokio::time::sleep(Duration::from_millis(50)).await;
    answer(&swarm, fast, PIECE + 1);
    let _ = swarm.output().await;

    have(&swarm, slow, PIECE + 2);
    assert_eq!(swarm.next_request_for(PIECE + 2).await, slow);
    let started = Instant::now();
    have(&swarm, fast, PIECE + 2);
    assert_eq!(swarm.next_request_for(PIECE + 2).await, fast);
    let backup_request_ms = started.elapsed().as_millis() as u64;
    tokio::time::sleep(Duration::from_millis(50)).await;
    answer(&swarm, fast, PIECE + 2);
    let _ = swarm.output().await;
    let output_gap_ms = started.elapsed().as_millis() as u64;
    let duplicate_bytes = swarm.late_copy_rejected_for(slow, PIECE + 2, &piece).await;
    swarm.finish().await;
    ActorGap {
        backup_request_ms,
        output_gap_ms,
        duplicate_bytes,
    }
}

/// Replays one measured output gap for 100 rounds against a 30 s buffer that gains
/// one second of media per round. The gap itself is the actor measurement above.
fn modeled_playback_gap(gap_ms: u64, startup_ms: u64, piece_media_ms: u64) -> u64 {
    let mut buffer_ms = startup_ms;
    let mut playback_gap_ms = 0;
    for _ in 0..100 {
        playback_gap_ms += gap_ms.saturating_sub(buffer_ms);
        buffer_ms = buffer_ms.saturating_sub(gap_ms) + 2 * piece_media_ms;
    }
    playback_gap_ms
}
