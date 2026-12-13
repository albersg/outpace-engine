//! Bounded full-pool scheduler measurement. Synthetic upstreams exchange events and commands
//! with the real actor over bounded channels, without socket or codec costs.
use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::pin::Pin;
use std::task::{Context, Waker};

struct MeasuringAllocator;

thread_local! {
    static ALLOCATIONS: Cell<Option<(u64, u64)>> = const { Cell::new(None) };
}

fn record_allocation(size: usize) {
    let _ = ALLOCATIONS.try_with(|counts| {
        if let Some((calls, bytes)) = counts.get() {
            counts.set(Some((calls + 1, bytes + size as u64)));
        }
    });
}

// SAFETY: all allocation operations forward their arguments unchanged to System.
unsafe impl GlobalAlloc for MeasuringAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record_allocation(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static GLOBAL: MeasuringAllocator = MeasuringAllocator;

const PACKET_BYTES: usize = 188;
const PIECE_BYTES: usize = 2 * PACKET_BYTES;
const WARMUP: u32 = 512;
const PIECES: u32 = 20_000;

fn cpu_time() -> Duration {
    let mut time = std::mem::MaybeUninit::uninit();
    // SAFETY: clock_gettime initializes the timespec on success.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, time.as_mut_ptr()) },
        0
    );
    let time = unsafe { time.assume_init() };
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

fn send_event(
    events: &mpsc::Sender<PeerEvent>,
    peer_id: u64,
    addr: SocketAddrV4,
    msg: PeerMessage,
) {
    events
        .try_send(PeerEvent::Message { peer_id, addr, msg })
        .unwrap();
}

fn poll_actor(actor: Pin<&mut impl Future<Output = FollowEnd>>) {
    // This driver advances the actor explicitly. A cooperative-budget or output yield
    // must not register the test thread's own waker and affect which input gets polled.
    assert!(actor
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
}

async fn run(upstreams: usize, backpressure: bool, measure_allocations: bool) {
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: PIECE_BYTES as u64,
        chunk_length: PIECE_BYTES as u64,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let live_recovery = LiveRecoveryConfig {
        max_active_upstreams: upstreams,
        ..Default::default()
    };
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: false,
        prefetch_pieces: 0,
        skip_repeats: true,
        live_recovery,
        warm_peers: WarmPeerCache::memory(),
    };
    let identity = Identity::generate();
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(
        info.piece_length,
        info.chunk_length,
        4096,
    )));
    let (mut continuity, _) = Continuity::fresh(&info, 1, 1, 0, live_recovery);
    let mut peers = BTreeMap::new();
    let mut queues = Vec::new();
    for index in 0..upstreams {
        let id = index as u64 + 1;
        let addr = SocketAddrV4::new([127, 0, 0, id as u8].into(), 1);
        let (commands, rx) = mpsc::channel(1);
        queues.push((id, addr, commands.clone(), rx));
        peers.insert(
            id,
            PeerRuntime {
                addr,
                min_piece: 0,
                max_piece: 0,
                unchoked_peer: false,
                produced_output: false,
                seen_ids: HashSet::new(),
                stats: Default::default(),
                commands,
                worker: tokio::spawn(std::future::pending::<()>()),
            },
        );
        continuity.register_active_peer(
            id,
            addr,
            WireLivePosition {
                min_piece: 0,
                max_piece: 0,
                position: 0,
                distance_from_source: 0,
            },
        );
        continuity.set_peer_unchoked(id, true);
    }
    let (tx, mut output) = mpsc::channel(1);
    let channels = TestChannels::with_capacity(8, 1);
    let event_tx = channels.event_tx.clone();
    let counters = TestCounters::default();
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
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
    let actor = PoolActor {
        observed_capacity: (upstreams, 0),
        chunks_per_piece: 1,
        ..PoolActor::for_test(deps, channels, peers)
    };
    let mut actor = std::pin::pin!(tokio::task::unconstrained(actor.run()));
    let mut packet = [0xff; PACKET_BYTES];
    packet[..4].copy_from_slice(&[0x47, 0x1f, 0xff, 0x10]);
    let mut drive = |first, last| {
        for piece in first..=last {
            let (id, addr, tx, rx) = &mut queues[(piece as usize - 1) % upstreams];
            // Only the upstream that advertised this piece covers the new cursor.
            if backpressure {
                tx.try_send(PeerCommand::Send(PeerMessage::KeepAlive))
                    .unwrap();
            }
            send_event(&event_tx, *id, *addr, PeerMessage::Have(piece));
            poll_actor(actor.as_mut());
            if backpressure {
                assert!(matches!(
                    rx.try_recv().unwrap(),
                    PeerCommand::Send(PeerMessage::KeepAlive)
                ));
                assert!(
                    rx.try_recv().is_err(),
                    "the full queue must defer the request"
                );
                send_event(&event_tx, *id, *addr, PeerMessage::KeepAlive);
                poll_actor(actor.as_mut());
            }
            assert!(matches!(
                rx.try_recv().unwrap(),
                PeerCommand::RequestPiece { piece: requested, chunks_per_piece: 1 }
                    if requested == u64::from(piece)
            ));

            let mut block = Vec::with_capacity(10 + PIECE_BYTES);
            block.extend_from_slice(&[0; 10]);
            block.extend_from_slice(&packet);
            block.extend_from_slice(&packet);
            send_event(
                &event_tx,
                *id,
                *addr,
                PeerMessage::Piece {
                    index: 0,
                    begin: piece,
                    block,
                },
            );
            let received = (0..8)
                .find_map(|_| {
                    poll_actor(actor.as_mut());
                    output.try_recv().ok()
                })
                .expect("piece delivered");
            // The aligner keeps one packet of lookahead, including after warmup.
            let expected_packets = if piece == 1 { 1 } else { 2 };
            assert_eq!(received.bytes.len(), expected_packets * PACKET_BYTES);
            let (packets, _) = received.bytes.as_chunks::<PACKET_BYTES>();
            assert!(packets.iter().all(|p| p == &packet));
        }
    };
    drive(1, WARMUP);
    if measure_allocations {
        ALLOCATIONS.set(Some((0, 0)));
    }
    let cpu_start = cpu_time();
    let start = Instant::now();
    drive(WARMUP + 1, WARMUP + PIECES);
    let wall = start.elapsed();
    let cpu = cpu_time() - cpu_start;
    let allocation = ALLOCATIONS.replace(None);
    assert_eq!(
        counters.peer_count.load(Ordering::Relaxed) as usize,
        upstreams
    );
    assert_eq!(
        counters.downloaded.load(Ordering::Relaxed),
        u64::from(WARMUP + PIECES) * PIECE_BYTES as u64 - PACKET_BYTES as u64
    );
    drop(output);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), &mut actor)
            .await
            .unwrap(),
        FollowEnd::ConsumerGone
    ));
    let (allocs, bytes) = allocation.unwrap_or_default();
    println!(
        "{{\"upstreams\":{upstreams},\"backpressure\":{backpressure},\"pieces\":{PIECES},\"counting\":{measure_allocations},\"allocations\":{allocs},\"allocated_bytes\":{bytes},\"cpu_ns_per_piece\":{:.1},\"wall_ns_per_piece\":{:.1}}}",
        cpu.as_nanos() as f64 / f64::from(PIECES),
        wall.as_nanos() as f64 / f64::from(PIECES),
    );
}

#[tokio::test]
#[ignore = "bounded synthetic full-pool scheduling benchmark; run explicitly in release mode"]
async fn pool_scheduling_measurement() {
    for upstreams in [4, 16] {
        for backpressure in [false, true] {
            for measure_allocations in [true, false] {
                run(upstreams, backpressure, measure_allocations).await;
            }
        }
    }
}

/// Cost of one on-demand piece window snapshot (#705) from real continuity state: a full
/// 512-piece window with requests in flight at every upstream and some pieces held.
fn piece_window_build(upstreams: u64) {
    const BUILDS: u32 = 20_000;
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 4,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let (mut c, _) = Continuity::fresh(&info, 1_000, 1_000, 0, LiveRecoveryConfig::default());
    let pos = c.reasm.next_needed();
    let last = pos + PIECE_WINDOW_MAX - 1;
    for id in 1..=upstreams {
        c.register_active_peer(
            id,
            SocketAddrV4::new([127, 0, 0, id as u8].into(), 1),
            WireLivePosition {
                min_piece: pos as i64 - 100,
                max_piece: last as i64,
                position: -1,
                distance_from_source: 1,
            },
        );
        c.set_peer_unchoked(id, true);
    }
    // Every third piece held; requests fill every upstream's slots past the cursor.
    for piece in (pos + 1..=last).step_by(3) {
        c.reasm
            .add_live_chunk(piece, 0, 4, [0; 8], &[0x47; 4])
            .unwrap();
    }
    let assigned = c.active_peers.assign(&mut c.scheduler, pos, last).len();
    assert!(assigned > 0);
    let window = c.piece_window_snapshot();
    assert_eq!(window.states.len() as u64, PIECE_WINDOW_MAX);
    // Held pieces take precedence over their stale requests.
    assert_eq!(
        window.counts.requested + window.counts.have,
        assigned as u64
    );
    let requested = window.in_flight.len();
    for _ in 0..1_000 {
        std::hint::black_box(c.piece_window_snapshot());
    }
    ALLOCATIONS.set(Some((0, 0)));
    let start = Instant::now();
    for _ in 0..BUILDS {
        std::hint::black_box(c.piece_window_snapshot());
    }
    let wall = start.elapsed();
    let (allocs, bytes) = ALLOCATIONS.replace(None).unwrap_or_default();
    println!(
        "{{\"upstreams\":{upstreams},\"pieces\":{PIECE_WINDOW_MAX},\"requested\":{requested},\"builds\":{BUILDS},\"ns_per_build\":{:.1},\"allocations_per_build\":{:.2},\"bytes_per_build\":{:.1}}}",
        wall.as_nanos() as f64 / f64::from(BUILDS),
        allocs as f64 / f64::from(BUILDS),
        bytes as f64 / f64::from(BUILDS),
    );
}

#[test]
#[ignore = "bounded synthetic piece window snapshot benchmark; run explicitly in release mode"]
fn piece_window_build_measurement() {
    for _ in 0..5 {
        for upstreams in [4, 16] {
            piece_window_build(upstreams);
        }
    }
}
