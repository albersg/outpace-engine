//! Pool-side checks for inbound adoption (#589). Offers go straight onto `on_refill`, past the
//! listener's `room` hint, so each check here is the pool's own.
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;
use tokio::io::AsyncReadExt;

const HONEST: SocketAddrV4 = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, 1), 7000);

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

fn window(min_piece: i64, max_piece: i64) -> WireLivePosition {
    WireLivePosition {
        min_piece,
        max_piece,
        position: -1,
        distance_from_source: 1,
    }
}

/// Everything a `PoolActor` borrows, owned by the test.
struct Fixture {
    info: StreamInfo,
    identity: Identity,
    seed: SeedConfig,
    store: Arc<tokio::sync::Mutex<PieceStore>>,
    tx: mpsc::Sender<LiveOutput>,
    _output: mpsc::Receiver<LiveOutput>,
    counters: TestCounters,
    continuity: Continuity,
    candidates: SessionCandidates,
    discovery: Option<DiscoveryRun>,
}

impl Fixture {
    /// A pool with one dialled upstream at window 0..`head`, its cursor at `cursor`, and
    /// `emitted` bytes of output so far.
    fn new(head: u64, cursor: u64, emitted: u64) -> Self {
        let info = info();
        let policy = LiveRecoveryConfig::default();
        let (mut continuity, _) = Continuity::fresh(&info, 0, head, 0, policy);
        continuity.reasm.skip_to(cursor);
        continuity.emitted = emitted;
        continuity.register_active_peer(1, HONEST, window(0, head as i64));
        let (tx, output) = mpsc::channel(1);
        Self {
            seed: SeedConfig {
                peer_policy: Default::default(),
                metrics: None,
                registry: SeedRegistry::new(),
                store_factory: test_store_factory(4096, None),
                enabled: false,
                prefetch_pieces: 0,
                skip_repeats: true,
                live_recovery: policy,
                warm_peers: WarmPeerCache::memory(),
            },
            store: Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096))),
            info,
            identity: Identity::generate(),
            tx,
            _output: output,
            counters: TestCounters::default(),
            continuity,
            candidates: SessionCandidates::default(),
            discovery: None,
        }
    }

    fn actor(&mut self) -> PoolActor<'_> {
        let (commands, _) = mpsc::channel(64);
        let honest = PeerRuntime {
            addr: HONEST,
            min_piece: 0,
            max_piece: self.continuity.head,
            unchoked_peer: false,
            produced_output: true,
            seen_ids: HashSet::new(),
            stats: Default::default(),
            commands,
            worker: tokio::spawn(std::future::pending()),
        };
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
            observed_capacity: (1, 0),
            ..PoolActor::for_test(deps, channels, BTreeMap::from([(1, honest)]))
        }
    }
}

/// A loopback connection: our end (as the listener accepted it) and the remote peer's end.
async fn connection() -> (TcpStream, SocketAddrV4, TcpStream) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let remote = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (ours, from) = listener.accept().await.unwrap();
    let std::net::SocketAddr::V4(from) = from else {
        unreachable!()
    };
    (ours, from, remote)
}

/// Offer `ours` to the actor as the listener would, returning the listener's verdict end.
async fn offer(
    actor: &mut PoolActor<'_>,
    ours: TcpStream,
    from: SocketAddrV4,
    max_piece: i64,
) -> tokio::sync::oneshot::Receiver<PeerSession<TcpStream>> {
    let (offer, verdict) = inbound::test_offer(PeerSession::new(ours), from, window(0, max_piece));
    assert!(matches!(
        actor.on_refill(PoolRefill::Inbound(offer)).await,
        WakeOutcome::Continue
    ));
    verdict
}

async fn finish(actor: &mut PoolActor<'_>) {
    let result = actor
        .activation
        .as_mut()
        .expect("activation started")
        .write
        .as_mut()
        .await;
    actor.finish_activation(result).await;
}

#[tokio::test]
async fn an_inbound_claim_during_startup_moves_neither_head_nor_cursor() {
    // Before the first byte (with and without a pending start deadline): declined before
    // anything is written, and the claim never reaches the head.
    for deadline in [true, false] {
        let mut f = Fixture::new(10, 0, 0);
        if deadline {
            f.continuity.startup_deadline = Some(Instant::now() + Duration::from_secs(5));
        }
        let mut actor = f.actor();
        let cursor = actor.continuity.reasm.next_needed();
        let (ours, from, _remote) = connection().await;
        let verdict = offer(&mut actor, ours, from, u32::MAX as i64).await;
        assert!(actor.activation.is_none(), "never activated");
        assert!(!actor.inbound_room());
        assert_eq!(actor.continuity.head, 10);
        assert_eq!(actor.continuity.trusted_head(), 10);
        assert_eq!(actor.continuity.request_head(), 10);
        assert_eq!(actor.continuity.reasm.next_needed(), cursor);
        assert_eq!(
            actor.continuity.startup_deadline.is_some(),
            deadline,
            "an inbound window is never start corroboration"
        );
        verdict.await.expect("handed back to the seeder untouched");
    }

    // After output, the same claim is adopted, yet moves nothing before admission either.
    let mut f = Fixture::new(10, 10, 1);
    let mut actor = f.actor();
    let (ours, from, _remote) = connection().await;
    let verdict = offer(&mut actor, ours, from, u32::MAX as i64).await;
    assert!(actor.activation.as_ref().is_some_and(|job| job.inbound));
    assert!(verdict.await.is_err(), "the listener let go at activation");
    assert_eq!(actor.continuity.head, 10);
    assert_eq!(actor.continuity.request_head(), 10);
    assert_eq!(actor.continuity.reasm.next_needed(), 10);
}

#[tokio::test]
async fn one_host_with_inflated_windows_cannot_drive_the_live_head() {
    let mut f = Fixture::new(10, 10, 1);
    let mut actor = f.actor();
    let (first, first_from, _first_remote) = connection().await;
    let verdict = offer(&mut actor, first, first_from, 1000).await;
    finish(&mut actor).await;
    assert!(verdict.await.is_err());
    let adopted = actor.adopted_inbound().expect("first socket adopted");
    assert_eq!(actor.peers.len(), 2);
    assert!(!actor.inbound_room(), "one inbound peer per pool");

    // A second socket from the same host, with a free slot, goes to the seeder.
    let (second, second_from, _second_remote) = connection().await;
    assert_eq!(first_from.ip(), second_from.ip());
    let verdict = offer(&mut actor, second, second_from, 1000).await;
    assert!(actor.activation.is_none());
    verdict.await.expect("declined before any write");
    assert_eq!(actor.peers.len(), 2);

    // The adopted socket's inflated edge is the highest; the head follows the second-highest
    // (the dialled peer), so the cursor is not skipped toward the claim.
    actor
        .on_message(adopted, first_from, PeerMessage::Have(u32::MAX))
        .await;
    assert_eq!(actor.continuity.head, 10);
    assert_eq!(
        actor
            .continuity
            .skip_far_behind_live(actor.continuity.output_clock.now(Instant::now())),
        None
    );
    assert_eq!(actor.continuity.reasm.next_needed(), 10);

    // Left alone, the inbound peer is closed rather than kept as the only edge evidence.
    actor.peers.remove(&1);
    actor.retire_lone_inbound();
    assert!(actor.peers.is_empty());
    assert!(actor.adopted_inbound().is_none());
}

#[tokio::test]
async fn an_inbound_peer_declined_after_our_handshake_is_closed_not_served() {
    let mut f = Fixture::new(10, 10, 1);
    let mut actor = f.actor();
    let (ours, from, mut remote) = connection().await;
    // Fill our send path so the activation's writes stay pending while state changes.
    let padding = [0x5a; 65536];
    let mut written = 0;
    let deadline = Instant::now() + Duration::from_secs(2);
    while written < 32 * 1024 * 1024 && Instant::now() < deadline {
        match ours.try_write(&padding) {
            Ok(n) => written += n,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                tokio::time::sleep(Duration::from_millis(10)).await
            }
            Err(error) => panic!("prefill: {error}"),
        }
    }
    let verdict = offer(&mut actor, ours, from, 15).await;
    let pending =
        std::future::poll_fn(|cx| std::task::Poll::Ready(actor.poll_activation(cx).is_none()))
            .await;
    assert!(pending, "the activation write must be pending");
    // The listener has already let go: nothing can hand this peer to the seeder now.
    assert!(verdict.await.is_err());

    // The live edge moves past the peer's window while our handshake is in flight.
    actor.continuity.head = 20;
    actor.continuity.reasm.skip_to(21);
    let drain = tokio::spawn(async move {
        let mut remaining = written;
        let mut scratch = [0; 65536];
        while remaining > 0 {
            let n = remaining.min(scratch.len());
            remote.read_exact(&mut scratch[..n]).await.unwrap();
            remaining -= n;
        }
        remote
    });
    finish(&mut actor).await;
    assert_eq!(actor.peers.len(), 1, "not adopted");
    assert!(actor.adopted_inbound().is_none());
    let mut remote = PeerSession::new(
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .unwrap()
            .unwrap(),
    );
    // Our client handshake and Interested, then the connection closes: never a second
    // (seeder) handshake.
    assert!(matches!(
        remote.read_message().await.unwrap(),
        PeerMessage::Extended { ext_id: 0, .. }
    ));
    assert_eq!(
        remote.read_message().await.unwrap(),
        PeerMessage::Interested
    );
    assert!(remote.read_message().await.is_err(), "closed");
}

#[tokio::test]
async fn a_second_connection_from_a_dialled_host_is_not_adopted() {
    let mut f = Fixture::new(10, 10, 1);
    let mut actor = f.actor();
    assert!(
        actor.inbound_room(),
        "a slot is free and no inbound peer is adopted"
    );
    let (ours, _, _remote) = connection().await;
    // The dialled peer's host, on another (ephemeral) port.
    let same_host = SocketAddrV4::new(*HONEST.ip(), HONEST.port() + 1);
    let verdict = offer(&mut actor, ours, same_host, 1000).await;
    assert!(actor.activation.is_none(), "one host, one pool connection");
    verdict.await.expect("declined before any write");
    assert_eq!(actor.peers.len(), 1);
}

/// Adoption enabled on the fixture's registry, with the actor registered for offers.
fn register(ports: &Arc<inbound::InboundPorts>, actor: &mut PoolActor<'_>) {
    let (refill, _) = mpsc::channel(1);
    actor.inbound = inbound::PoolInbound::new(ports.register([0; 20], refill, 0));
}

#[tokio::test]
async fn a_dropped_inbound_peer_is_not_adopted_again_during_its_cooldown() {
    let mut f = Fixture::new(10, 10, 1);
    let ports = f.seed.registry.inbound_ports().clone();
    ports.enable();
    let mut actor = f.actor();
    register(&ports, &mut actor);
    let (ours, from, _remote) = connection().await;
    let verdict = offer(&mut actor, ours, from, 15).await;
    finish(&mut actor).await;
    assert!(verdict.await.is_err());
    let adopted = actor.adopted_inbound().expect("adopted");

    // The pool drops it on its own (stale or lost), and notices on its next turn.
    drop_peer_runtime(adopted, &mut actor.peers, actor.continuity);
    assert!(!ports.cooling(*from.ip(), Instant::now()));
    actor.release_departed_inbound();
    assert!(actor.inbound.adopted.is_none());
    assert!(ports.cooling(*from.ip(), Instant::now()));
    assert!(actor.inbound_room(), "the slot is free again");

    // The same host reconnects from a new port: the pool sends it back to the seeder.
    let (ours, from, _remote) = connection().await;
    let verdict = offer(&mut actor, ours, from, 15).await;
    assert!(actor.activation.is_none());
    verdict.await.expect("declined before any write");
}

#[tokio::test]
async fn retiring_a_lone_inbound_peer_starts_its_cooldown() {
    let mut f = Fixture::new(10, 10, 1);
    let ports = f.seed.registry.inbound_ports().clone();
    ports.enable();
    let mut actor = f.actor();
    register(&ports, &mut actor);
    let (ours, from, _remote) = connection().await;
    let verdict = offer(&mut actor, ours, from, 15).await;
    finish(&mut actor).await;
    assert!(verdict.await.is_err());
    assert!(actor.adopted_inbound().is_some());
    drop_peer_runtime(1, &mut actor.peers, actor.continuity);
    actor.retire_lone_inbound();
    assert!(actor.peers.is_empty());
    assert!(ports.cooling(*from.ip(), Instant::now()));
}

#[tokio::test]
async fn a_reclaimed_offer_triggers_no_capacity_bypassing_refill() {
    let mut f = Fixture::new(10, 10, 1);
    f.candidates.learn(
        SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
        CandidateKind::Discovered,
    );
    let mut actor = f.actor();
    // A full pool: only the exceptional refill would dial anyone now.
    actor.live_recovery.max_active_upstreams = 1;
    let (ours, from, _remote) = connection().await;
    let (stale, _verdict) = inbound::test_offer(PeerSession::new(ours), from, window(0, 15));
    assert!(stale.reclaim().is_some(), "the listener took it back");
    assert!(matches!(
        actor.on_refill(PoolRefill::Inbound(stale)).await,
        WakeOutcome::Continue
    ));
    assert!(actor.learned_pending.is_empty(), "no refill dial started");
    assert!(actor.learned_connects.is_empty());
}
