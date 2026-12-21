//! Gossip referral filtering (global vs non-global senders) and repeated-announce suppression.
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;
use std::net::Ipv4Addr;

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

fn seed_config() -> SeedConfig {
    SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: false,
        prefetch_pieces: 0,
        skip_repeats: true,
        live_recovery: LiveRecoveryConfig::default(),
        warm_peers: WarmPeerCache::memory(),
    }
}

fn announce_payload(addr: SocketAddrV4) -> Vec<u8> {
    let mut payload = vec![0u8; 14];
    payload[8..12].copy_from_slice(&addr.ip().octets());
    payload[12..14].copy_from_slice(&addr.port().to_be_bytes());
    payload
}

fn pex_payload(addrs: &[SocketAddrV4]) -> Vec<u8> {
    let record_size = 108usize;
    let mut payload = vec![0u8; 16 + addrs.len() * record_size];
    payload[1..3].copy_from_slice(&(addrs.len() as u16).to_be_bytes());
    payload[7..11].copy_from_slice(&(record_size as u32).to_be_bytes());
    for (i, addr) in addrs.iter().enumerate() {
        let base = 16 + i * record_size + 11;
        payload[base..base + 4].copy_from_slice(&addr.ip().octets());
        payload[base + 4..base + 6].copy_from_slice(&addr.port().to_be_bytes());
    }
    payload
}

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
    fn new() -> Self {
        let info = info();
        let seed = seed_config();
        let (tx, output) = mpsc::channel(8);
        let (continuity, _) = Continuity::fresh(&info, 0, 0, 0, seed.live_recovery);
        Self {
            info,
            identity: Identity::generate(),
            seed,
            store: Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096))),
            tx,
            _output: output,
            counters: TestCounters::default(),
            continuity,
            candidates: SessionCandidates::default(),
            discovery: None,
        }
    }

    fn actor(&mut self) -> PoolActor<'_> {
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
        PoolActor::for_test(deps, TestChannels::new(), BTreeMap::new())
    }
}

fn global_addr(octets: [u8; 4], port: u16) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::from(octets), port)
}

#[tokio::test]
async fn public_sender_source_announce_rejects_non_global_targets() {
    let sender = global_addr([93, 184, 216, 34], 8621);
    let mut fixture = Fixture::new();
    let mut actor = fixture.actor();
    for target in [
        global_addr([127, 0, 0, 1], 8642),
        global_addr([192, 168, 1, 5], 8621),
        global_addr([100, 64, 0, 1], 8621),
        global_addr([169, 254, 1, 1], 8621),
    ] {
        actor.on_source_announce(sender, &announce_payload(target));
    }
    assert!(actor.candidates.all().is_empty());
    assert!(actor.learned_connects.is_empty());
}

#[tokio::test]
async fn local_and_private_senders_keep_non_global_source_announces() {
    let mut fixture = Fixture::new();
    let mut actor = fixture.actor();
    let loopback_sender = global_addr([127, 0, 0, 1], 8621);
    let loopback_target = global_addr([127, 0, 0, 1], 8642);
    let lan_sender = global_addr([10, 0, 0, 2], 8621);
    let lan_target = global_addr([10, 0, 0, 9], 8621);
    actor.on_source_announce(loopback_sender, &announce_payload(loopback_target));
    actor.on_source_announce(lan_sender, &announce_payload(lan_target));
    actor.learned_connects.abort_all();
    let retained = actor.candidates.all();
    assert!(retained.contains(&loopback_target));
    assert!(retained.contains(&lan_target));
}

#[tokio::test]
async fn repeated_source_announce_does_not_trigger_refill() {
    let sender = global_addr([93, 184, 216, 34], 8621);
    let source = global_addr([1, 2, 3, 4], 8621);
    let standby = global_addr([8, 8, 4, 4], 8621);
    let mut fixture = Fixture::new();
    let mut actor = fixture.actor();
    actor.live_recovery.max_active_upstreams = 2;
    actor.live_recovery.max_parallel_connect = 2;
    actor.on_source_announce(sender, &announce_payload(source));
    assert_eq!(actor.learned_connects.len(), 1);
    assert!(actor.learned_pending.contains(&source));
    actor.learned_connects.shutdown().await;
    actor.learned_pending.clear();

    // Place an eligible peer directly in the store without refilling: a repeated announce
    // must be a silent no-op and must not call maybe_refill(false).
    actor.candidates.learn(standby, CandidateKind::Pex);
    actor.on_source_announce(sender, &announce_payload(source));
    assert_eq!(actor.learned_connects.len(), 0);
    assert!(!actor.learned_pending.contains(&standby));
}

#[tokio::test]
async fn public_sender_pex_keeps_only_global_targets_and_skips_repeat_refill() {
    let sender = global_addr([93, 184, 216, 34], 8621);
    let global_target = global_addr([8, 8, 8, 8], 8621);
    let standby = global_addr([1, 1, 1, 1], 8621);
    let pex = pex_payload(&[
        global_addr([127, 0, 0, 1], 8642),
        global_addr([10, 0, 0, 5], 8621),
        global_target,
    ]);
    let mut fixture = Fixture::new();
    let mut actor = fixture.actor();
    actor.live_recovery.max_active_upstreams = 2;
    actor.live_recovery.max_parallel_connect = 2;
    actor.on_peer_exchange(sender, &pex);
    assert_eq!(actor.candidates.all(), vec![global_target]);
    assert_eq!(actor.learned_connects.len(), 1);
    assert!(actor.learned_pending.contains(&global_target));
    actor.learned_connects.shutdown().await;
    actor.learned_pending.clear();

    // Repeated PEX (with only filtered or already-known entries) must not trigger refill.
    actor.candidates.learn(standby, CandidateKind::Pex);
    actor.on_peer_exchange(sender, &pex);
    assert_eq!(actor.learned_connects.len(), 0);
    assert!(!actor.learned_pending.contains(&standby));
}

#[tokio::test]
async fn stale_gossip_filters_non_global_referrals_from_public_peer() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(listen_addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let client = tokio::net::TcpStream::connect(listen_addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let public_peer = global_addr([93, 184, 216, 34], 8621);
    let bad_loopback = global_addr([127, 0, 0, 1], 8642);
    let bad_private = global_addr([10, 0, 0, 5], 8621);
    let bad_cgnat = global_addr([100, 64, 0, 1], 8621);
    let bad_link_local = global_addr([169, 254, 1, 1], 8621);
    let good_pex = global_addr([8, 8, 8, 8], 8621);
    let good_source = global_addr([1, 2, 3, 4], 8621);
    let pex = pex_payload(&[bad_loopback, bad_private, bad_cgnat, good_pex]);
    let bad_announce = announce_payload(bad_link_local);
    let good_announce = announce_payload(good_source);
    let server_task = tokio::spawn(async move {
        let mut session = PeerSession::new(server);
        session.read_message().await.unwrap();
        session
            .send(&PeerMessage::Unknown {
                id: 12,
                payload: pex,
            })
            .await
            .unwrap();
        session
            .send(&PeerMessage::Unknown {
                id: 36,
                payload: bad_announce,
            })
            .await
            .unwrap();
        session
            .send(&PeerMessage::Unknown {
                id: 36,
                payload: good_announce,
            })
            .await
            .unwrap();
    });
    let learned = pool_support::stale_gossip_job_with_policy(
        ConnectedUpstream {
            session: PeerSession::new(client),
            addr: public_peer,
            window: WireLivePosition {
                min_piece: 1,
                max_piece: 1,
                position: -1,
                distance_from_source: 1,
            },
            unchoked: false,
            yourip: None,
            client: Default::default(),
        },
        &Identity::generate(),
        tokio::time::Instant::now() + STALE_GOSSIP_BUDGET,
        &Default::default(),
    )
    .await;
    server_task.await.unwrap();
    assert_eq!(
        learned.into_learned(),
        vec![
            (good_pex, CandidateKind::Pex),
            (good_source, CandidateKind::Source),
        ]
    );
}

#[tokio::test]
async fn stale_gossip_keeps_non_global_referrals_from_local_peer() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(listen_addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let client = tokio::net::TcpStream::connect(listen_addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let local_pex = global_addr([127, 0, 0, 1], 8642);
    let local_source = global_addr([10, 0, 0, 9], 8621);
    let pex = pex_payload(&[local_pex]);
    let announce = announce_payload(local_source);
    let server_task = tokio::spawn(async move {
        let mut session = PeerSession::new(server);
        session.read_message().await.unwrap();
        session
            .send(&PeerMessage::Unknown {
                id: 12,
                payload: pex,
            })
            .await
            .unwrap();
        session
            .send(&PeerMessage::Unknown {
                id: 36,
                payload: announce,
            })
            .await
            .unwrap();
    });
    let learned = pool_support::stale_gossip_job_with_policy(
        ConnectedUpstream {
            session: PeerSession::new(client),
            addr: listen_addr,
            window: WireLivePosition {
                min_piece: 1,
                max_piece: 1,
                position: -1,
                distance_from_source: 1,
            },
            unchoked: false,
            yourip: None,
            client: Default::default(),
        },
        &Identity::generate(),
        tokio::time::Instant::now() + STALE_GOSSIP_BUDGET,
        &Default::default(),
    )
    .await;
    server_task.await.unwrap();
    assert_eq!(
        learned.into_learned(),
        vec![
            (local_pex, CandidateKind::Pex),
            (local_source, CandidateKind::Source),
        ]
    );
}
