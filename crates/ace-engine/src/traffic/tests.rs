// The fake session is single-threaded; the retirement takes it by `Arc` as the manager does.
#![allow(clippy::arc_with_non_send_sync)]

use super::*;
use ace_swarm::store::PieceStore;
use std::cell::Cell;
use std::time::Duration;

/// A session whose kind and counters a test sets.
#[derive(Default)]
struct Fake {
    cursor: TrafficCursor,
    seeding: Cell<bool>,
    downloaded: Cell<u64>,
    uploaded: Cell<u64>,
    seed_key: Cell<Option<[u8; 20]>>,
    busy: Cell<bool>,
    panics: Cell<bool>,
}

impl Fake {
    fn set(&self, downloaded: u64, uploaded: u64) {
        self.downloaded.set(downloaded);
        self.uploaded.set(uploaded);
    }
}

impl TrafficSource for Fake {
    fn traffic_cursor(&self) -> &TrafficCursor {
        &self.cursor
    }
    fn traffic_kind(&self) -> TrafficKind {
        if self.seeding.get() {
            TrafficKind::Seeding
        } else {
            TrafficKind::Played
        }
    }
    fn traffic_sample(&self) -> Option<SourceTraffic> {
        assert!(!self.panics.get(), "synthetic stats fault");
        (!self.busy.get()).then(|| SourceTraffic {
            downloaded: self.downloaded.get(),
            uploaded: self.uploaded.get(),
            seed_key: self.seed_key.get(),
        })
    }
}

fn read(traffic: &EngineTraffic, sessions: &[&Fake]) -> TrafficReport {
    traffic.read(sessions.iter().copied())
}

#[test]
fn totals_survive_session_end_and_never_go_backwards() {
    let traffic = EngineTraffic::default();
    let a = Fake::default();
    let b = Fake::default();
    a.set(1_000, 100);
    b.set(500, 50);
    let report = read(&traffic, &[&a, &b]);
    assert_eq!(report.played.downloaded, 1_500);
    assert_eq!(report.played.uploaded, 150);
    // `a` moves more, then ends: its last bytes are counted once and it stops counting.
    a.set(1_200, 130);
    traffic.retire(&a);
    a.set(9_999, 9_999);
    let report = read(&traffic, &[&a, &b]);
    assert_eq!(report.played.downloaded, 1_700);
    assert_eq!(report.played.uploaded, 180);
    // Gone from the running set: the total stays.
    let report = read(&traffic, &[&b]);
    assert_eq!(report.played.downloaded, 1_700);
    assert_eq!(report.total.downloaded, 1_700);
    assert_eq!(report.total.uploaded, 180);
    // Retiring twice adds nothing.
    traffic.retire(&a);
    assert_eq!(read(&traffic, &[&b]).played.downloaded, 1_700);
}

#[test]
fn bytes_go_to_the_kind_current_when_sampled() {
    let traffic = EngineTraffic::default();
    let support = Fake::default();
    support.seeding.set(true);
    support.set(1_000, 10);
    let report = read(&traffic, &[&support]);
    assert_eq!(report.seeding.downloaded, 1_000);
    assert_eq!(report.played.downloaded, 0);
    // A viewer joins: later bytes are played, earlier ones stay seeding.
    support.seeding.set(false);
    support.set(1_600, 10);
    let report = read(&traffic, &[&support]);
    assert_eq!(report.seeding.downloaded, 1_000);
    assert_eq!(report.played.downloaded, 600);
    assert_eq!(report.total.downloaded, 1_600);
}

#[test]
fn a_busy_session_catches_up_and_a_reset_counts_from_zero() {
    let traffic = EngineTraffic::default();
    let a = Fake::default();
    a.set(100, 0);
    read(&traffic, &[&a]);
    a.busy.set(true);
    a.set(300, 0);
    assert_eq!(read(&traffic, &[&a]).played.downloaded, 100, "not sampled");
    a.busy.set(false);
    assert_eq!(read(&traffic, &[&a]).played.downloaded, 300, "caught up");
    a.set(40, 0);
    assert_eq!(
        read(&traffic, &[&a]).played.downloaded,
        340,
        "restarted source"
    );
}

#[test]
fn a_panicking_source_is_skipped_and_still_retires() {
    let traffic = EngineTraffic::default();
    let good = Fake::default();
    let bad = Fake::default();
    good.set(100, 10);
    bad.set(50, 5);
    bad.panics.set(true);
    let report = read(&traffic, &[&bad, &good]);
    assert_eq!(report.played.downloaded, 100);
    traffic.retire(&bad);
    bad.panics.set(false);
    assert_eq!(read(&traffic, &[&bad, &good]).played.downloaded, 100);
}

#[test]
fn rates_are_shared_and_measured_between_reads_a_second_apart() {
    let traffic = EngineTraffic::default();
    let a = Fake::default();
    let start = Instant::now();
    a.set(1_000, 0);
    let first = traffic.read_at([&a], start);
    assert_eq!(first.played.download_rate, None, "baseline");
    a.set(3_000, 0);
    let soon = traffic.read_at([&a], start + Duration::from_millis(200));
    assert_eq!(soon.played.download_rate, None, "too soon to measure");
    a.set(5_000, 0);
    let later = traffic.read_at([&a], start + Duration::from_secs(2));
    assert_eq!(later.played.download_rate, Some(2_000));
    assert_eq!(later.total.download_rate, Some(2_000));
    assert_eq!(later.seeding.download_rate, Some(0));
    // Another reader shortly after sees the same rate.
    let again = traffic.read_at([&a], start + Duration::from_millis(2_100));
    assert_eq!(again.played.download_rate, Some(2_000));
}

#[test]
fn a_shared_seed_coordinator_counts_once_and_played_wins() {
    let seeds = SeedRegistry::new();
    let key = [7u8; 20];
    let _lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds.clone(), None);
    let played = Fake::default();
    let seeding = Fake::default();
    seeding.seeding.set(true);
    for session in [&played, &seeding] {
        session.seed_key.set(Some(key));
    }
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(4_000, Ordering::Relaxed);
    let report = read(&traffic, &[&seeding, &played]);
    assert_eq!(report.played.uploaded, 4_000, "counted once, as played");
    assert_eq!(report.seeding.uploaded, 0);
    // The peer leaves: its bytes are retired in the coordinator, not counted again.
    sent.fetch_add(1_000, Ordering::Relaxed);
    coordinator.leave(peer);
    let report = read(&traffic, &[&seeding, &played]);
    assert_eq!(report.played.uploaded, 5_000);
    // The played session ends; the seeding one keeps the coordinator.
    traffic.retire(&played);
    let (peer, _choke) = coordinator.join();
    coordinator
        .track(peer, [192, 0, 2, 2])
        .fetch_add(500, Ordering::Relaxed);
    let report = read(&traffic, &[&seeding]);
    assert_eq!(report.played.uploaded, 5_000);
    assert_eq!(report.seeding.uploaded, 500);
}

/// Bounded cost of one traffic read (`GET /engine`, and the feed's snapshot once a second) with
/// many sessions sharing seed coordinators. Run in release:
/// `cargo test --release --locked -p ace-engine engine_traffic_read_measurement -- --ignored --nocapture`
#[test]
#[ignore]
fn engine_traffic_read_measurement() {
    const SESSIONS: usize = 64;
    const READS: u32 = 20_000;
    let seeds = SeedRegistry::new();
    let mut leases = Vec::new();
    let sessions: Vec<Fake> = (0..SESSIONS)
        .map(|i| {
            // Two sessions per coordinator, as two spellings of one stream would be.
            let key = [(i / 2) as u8; 20];
            if i % 2 == 0 {
                leases.push(seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1);
                let coordinator = seeds.coordinator_for(&key, 4).unwrap();
                let (peer, choke) = coordinator.join();
                std::mem::forget(choke);
                coordinator
                    .track(peer, [192, 0, 2, 1])
                    .fetch_add(1, Ordering::Relaxed);
            }
            let fake = Fake::default();
            fake.seeding.set(i % 3 == 0);
            fake.seed_key.set(Some(key));
            fake
        })
        .collect();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds, None);
    let refs: Vec<&Fake> = sessions.iter().collect();
    read(&traffic, &refs);
    let start = Instant::now();
    for n in 0..u64::from(READS) {
        for session in &sessions {
            session.set(n * 1_000, n * 100);
        }
        std::hint::black_box(read(&traffic, &refs));
    }
    let per_read = start.elapsed() / READS;
    println!(
        "engine traffic read: {SESSIONS} sessions, {} coordinators: {per_read:?} per read",
        SESSIONS / 2
    );
}

#[test]
fn a_retirement_counts_bytes_moved_while_the_source_stopped() {
    let traffic = Arc::new(EngineTraffic::default());
    let a = Arc::new(Fake::default());
    a.set(1_000, 100);
    read(&traffic, &[&a]);
    let retirement = traffic.begin_retire(a.clone(), TrafficKind::Played);
    // The source moves more while it is cancelled and joined; reads no longer include it.
    a.set(1_300, 140);
    assert_eq!(read(&traffic, &[]).played.downloaded, 1_000);
    let sample = a.traffic_sample();
    retirement.finish(sample, std::iter::empty::<&Fake>());
    let report = read(&traffic, &[&a]);
    assert_eq!(report.played.downloaded, 1_300);
    assert_eq!(report.played.uploaded, 140);
    a.set(9_999, 9_999);
    assert_eq!(read(&traffic, &[&a]).played.downloaded, 1_300, "retired");
}

#[test]
fn a_released_support_source_retires_as_seeding() {
    // Its last pin is gone by the time it retires, so it now reads as played; the kind it
    // ran as is kept.
    let traffic = Arc::new(EngineTraffic::default());
    let support = Arc::new(Fake::default());
    support.set(1_000, 50);
    let retirement = traffic.begin_retire(support.clone(), TrafficKind::Seeding);
    retirement.finish(support.traffic_sample(), std::iter::empty::<&Fake>());
    let report = read(&traffic, &[]);
    assert_eq!(report.seeding.downloaded, 1_000);
    assert_eq!(report.seeding.uploaded, 50);
    assert_eq!(report.played.downloaded, 0);
}

#[test]
fn an_abandoned_retirement_still_counts_what_it_can_read() {
    let traffic = Arc::new(EngineTraffic::default());
    let a = Arc::new(Fake::default());
    let retirement = traffic.begin_retire(a.clone(), TrafficKind::Played);
    a.set(700, 7);
    drop(retirement);
    a.set(900, 9);
    assert_eq!(read(&traffic, &[&a]).played.downloaded, 700);
}

#[test]
fn a_retiring_seeding_session_keeps_played_precedence_and_its_coordinator() {
    let seeds = SeedRegistry::new();
    let key = [8u8; 20];
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let played = Fake::default();
    let seeding = Arc::new(Fake::default());
    seeding.seeding.set(true);
    played.seed_key.set(Some(key));
    seeding.seed_key.set(Some(key));
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(2_000, Ordering::Relaxed);
    // The seeding session retires while a played one shares its coordinator: played wins.
    let retirement = traffic.begin_retire(seeding.clone(), TrafficKind::Seeding);
    sent.fetch_add(1_000, Ordering::Relaxed);
    retirement.finish(seeding.traffic_sample(), [&played]);
    let report = read(&traffic, &[&played]);
    assert_eq!(report.played.uploaded, 3_000);
    assert_eq!(report.seeding.uploaded, 0);

    // Alone, a retiring seeding session's coordinator stays seeding, and is read through the
    // coordinator it held even after its lease has dropped.
    let alone = Arc::new(Fake::default());
    alone.seeding.set(true);
    alone.seed_key.set(Some(key));
    let retirement = traffic.begin_retire(alone.clone(), TrafficKind::Seeding);
    drop(lease);
    assert!(seeds.leech_coordinators(&[key])[0].is_none(), "lease gone");
    sent.fetch_add(500, Ordering::Relaxed);
    retirement.finish(alone.traffic_sample(), std::iter::empty::<&Fake>());
    let report = read(&traffic, &[]);
    assert_eq!(report.played.uploaded, 3_000);
    assert_eq!(report.seeding.uploaded, 500);
}

#[test]
fn a_removed_broadcast_counts_uploads_until_its_last_peer_left() {
    let seeds = SeedRegistry::new();
    let (ih, cid) = ([4u8; 20], [5u8; 20]);
    let lease = seeds
        .lease_broadcast(ih, cid, vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    let coordinator = seeds.coordinator_for(&ih, 4).unwrap();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds.clone(), None);
    let broadcast = BroadcastTraffic::default();
    broadcast.add_ingested(800);
    let coordinators = traffic.broadcast_coordinators(&[ih, cid]);
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(600, Ordering::Relaxed);
    drop(lease);
    assert!(
        coordinator.join().1.has_changed().is_err(),
        "serving stopped"
    );
    traffic.retire_broadcast(&coordinators, &broadcast);
    // A reply that was being written when the lease dropped lands afterwards (#759).
    sent.fetch_add(1_000, Ordering::Relaxed);
    let report = read(&traffic, &[]);
    assert_eq!(report.broadcast.downloaded, 800);
    assert_eq!(report.broadcast.uploaded, 1_600);
    // Its peer leaves: the coordinator is read one last time and no longer kept.
    coordinator.leave(peer);
    assert_eq!(read(&traffic, &[]).broadcast.uploaded, 1_600);
    assert!(traffic.lock().lingering.is_empty());
    assert_eq!(read(&traffic, &[]).total.uploaded, 1_600);
}

#[test]
fn repeated_broadcast_deletes_without_reads_keep_only_unfinished_coordinators() {
    let seeds = SeedRegistry::new();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds.clone(), None);
    for n in 0..8u8 {
        let (ih, cid) = ([n * 2 + 1; 20], [n * 2 + 2; 20]);
        let lease = seeds
            .lease_broadcast(ih, cid, vec![9], || PieceStore::new(4, 4, 1024))
            .1;
        let coordinator = seeds.coordinator_for(&ih, 4).unwrap();
        let broadcast = BroadcastTraffic::default();
        let coordinators = traffic.broadcast_coordinators(&[ih, cid]);
        let (peer, _choke) = coordinator.join();
        let sent = coordinator.track(peer, [192, 0, 2, 1]);
        sent.fetch_add(100, Ordering::Relaxed);
        drop(lease);
        traffic.retire_broadcast(&coordinators, &broadcast);
        // The reply in flight lands and the peer leaves, with no traffic read in between.
        sent.fetch_add(10, Ordering::Relaxed);
        coordinator.leave(peer);
        assert!(
            traffic.lock().lingering.len() <= 1,
            "finished coordinators are dropped at the next retirement"
        );
        assert!(
            traffic.lock().coordinators.len() <= 1,
            "and so are the cursors of coordinators that are gone"
        );
    }
    let report = read(&traffic, &[]);
    assert_eq!(report.broadcast.uploaded, 8 * 110);
    assert!(traffic.lock().lingering.is_empty());
}

#[test]
fn a_retired_session_counts_inbound_bytes_until_its_coordinator_finishes() {
    let seeds = SeedRegistry::new();
    let key = [9u8; 20];
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let support = Arc::new(Fake::default());
    support.seeding.set(true);
    support.seed_key.set(Some(key));
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(2_000, Ordering::Relaxed);
    let retirement = traffic.begin_retire(support.clone(), TrafficKind::Seeding);
    // The source stops and its lease drops, which closes the coordinator.
    drop(lease);
    retirement.finish(support.traffic_sample(), std::iter::empty::<&Fake>());
    assert_eq!(read(&traffic, &[]).seeding.uploaded, 2_000);
    // The reply being written when the lease dropped lands, and the peer leaves.
    sent.fetch_add(700, Ordering::Relaxed);
    assert_eq!(read(&traffic, &[]).seeding.uploaded, 2_700);
    coordinator.leave(peer);
    let report = read(&traffic, &[]);
    assert_eq!(report.seeding.uploaded, 2_700);
    assert_eq!(report.played.uploaded, 0);
    assert!(traffic.lock().lingering.is_empty(), "finished");
}

#[test]
fn a_retirement_without_a_final_sample_still_counts_its_coordinators_last_bytes() {
    let seeds = SeedRegistry::new();
    let key = [9u8; 20];
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let support = Arc::new(Fake::default());
    support.seeding.set(true);
    support.seed_key.set(Some(key));
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(2_000, Ordering::Relaxed);
    let retirement = traffic.begin_retire(support.clone(), TrafficKind::Seeding);
    drop(lease);
    // The source's counters could not be read, but the coordinator was captured.
    retirement.finish(None, std::iter::empty::<&Fake>());
    sent.fetch_add(700, Ordering::Relaxed);
    coordinator.leave(peer);
    assert_eq!(read(&traffic, &[]).seeding.uploaded, 2_700);
    assert!(traffic.lock().lingering.is_empty(), "finished");
}

#[test]
fn a_lingering_coordinator_a_broadcast_takes_over_is_no_longer_the_sessions() {
    let seeds = SeedRegistry::new();
    let key = [9u8; 20];
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let played = Arc::new(Fake::default());
    played.seed_key.set(Some(key));
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(1_000, Ordering::Relaxed);
    assert_eq!(read(&traffic, &[&played]).played.uploaded, 1_000);
    let retirement = traffic.begin_retire(played.clone(), TrafficKind::Played);
    // A broadcast of the same infohash takes the store over before the session's lease drops.
    let _broadcast = seeds
        .lease_broadcast(key, [8u8; 20], vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    drop(lease);
    retirement.finish(played.traffic_sample(), std::iter::empty::<&Fake>());
    assert!(seeds.broadcast_owns(&coordinator));
    sent.fetch_add(500, Ordering::Relaxed);
    let report = read(&traffic, &[]);
    assert_eq!(
        report.played.uploaded, 1_000,
        "what the broadcast's peer is sent after the takeover is not the session's"
    );
    assert!(traffic.lock().lingering.is_empty());
}

#[test]
fn a_retiring_session_does_not_count_a_store_a_broadcast_took_over() {
    let seeds = SeedRegistry::new();
    let key = [9u8; 20];
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let played = Arc::new(Fake::default());
    played.seed_key.set(Some(key));
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(1_000, Ordering::Relaxed);
    assert_eq!(read(&traffic, &[&played]).played.uploaded, 1_000);
    let retirement = traffic.begin_retire(played.clone(), TrafficKind::Played);
    let _broadcast = seeds
        .lease_broadcast(key, [8u8; 20], vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    drop(lease);
    // Sent after the takeover but before the retirement finishes: the broadcast's bytes.
    sent.fetch_add(500, Ordering::Relaxed);
    retirement.finish(played.traffic_sample(), std::iter::empty::<&Fake>());
    assert_eq!(read(&traffic, &[]).played.uploaded, 1_000);
    assert!(traffic.lock().lingering.is_empty());
}

#[test]
fn a_broadcast_retiring_a_store_a_lingering_session_shared_counts_its_bytes_once() {
    let seeds = SeedRegistry::new();
    let key = [9u8; 20];
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let other = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let played = Arc::new(Fake::default());
    played.seed_key.set(Some(key));
    let retirement = traffic.begin_retire(played.clone(), TrafficKind::Played);
    drop(lease);
    // Another lease still holds the store, so the retired session's coordinator lingers.
    retirement.finish(played.traffic_sample(), std::iter::empty::<&Fake>());
    assert_eq!(traffic.lock().lingering.len(), 1);
    // A broadcast takes the store over and retires, with no traffic read in between.
    let broadcast_lease = seeds
        .lease_broadcast(key, [8u8; 20], vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    drop(other);
    let broadcast = BroadcastTraffic::default();
    let coordinators = traffic.broadcast_coordinators(&[key, [8u8; 20]]);
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(500, Ordering::Relaxed);
    drop(broadcast_lease);
    coordinator.leave(peer);
    traffic.retire_broadcast(&coordinators, &broadcast);
    let report = read(&traffic, &[]);
    assert_eq!(report.broadcast.uploaded, 500);
    assert_eq!(report.played.uploaded, 0);
    assert_eq!(report.total.uploaded, 500);
    assert!(traffic.lock().lingering.is_empty());
}

#[test]
fn a_retired_broadcast_a_leech_lease_still_holds_keeps_counting_its_uploads() {
    let seeds = SeedRegistry::new();
    let key = [9u8; 20];
    let broadcast_lease = seeds
        .lease_broadcast(key, [8u8; 20], vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    let leech = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds.clone(), None);
    let broadcast = BroadcastTraffic::default();
    let coordinators = traffic.broadcast_coordinators(&[key, [8u8; 20]]);
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(400, Ordering::Relaxed);
    drop(broadcast_lease);
    traffic.retire_broadcast(&coordinators, &broadcast);
    assert!(
        seeds.broadcast_owns(&coordinator),
        "the leech lease keeps the entry"
    );
    // A repeated retirement keeps the coordinator lingering.
    traffic.retire_broadcast(&coordinators, &broadcast);
    assert_eq!(traffic.lock().lingering.len(), 1);
    assert_eq!(read(&traffic, &[]).broadcast.uploaded, 400);
    sent.fetch_add(300, Ordering::Relaxed);
    assert_eq!(read(&traffic, &[]).broadcast.uploaded, 700);
    drop(leech);
    coordinator.leave(peer);
    assert_eq!(read(&traffic, &[]).broadcast.uploaded, 700);
    assert!(traffic.lock().lingering.is_empty());
}

#[test]
fn a_broadcast_restarted_on_a_retained_store_counts_new_uploads_once() {
    let seeds = SeedRegistry::new();
    let (ih, cid) = ([9u8; 20], [8u8; 20]);
    let lease = seeds
        .lease_broadcast(ih, cid, vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    let _leech = seeds.lease_store(ih, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&ih, 4).unwrap();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds.clone(), None);
    let first = BroadcastTraffic::default();
    let coordinators = traffic.broadcast_coordinators(&[ih, cid]);
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(400, Ordering::Relaxed);
    drop(lease);
    traffic.retire_broadcast(&coordinators, &first);
    assert_eq!(read(&traffic, &[]).broadcast.uploaded, 400);
    // The same content starts again while the leech lease kept the store and its coordinator.
    let _again = seeds
        .lease_broadcast(ih, cid, vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    assert!(Arc::ptr_eq(
        &seeds.coordinator_for(&ih, 4).unwrap(),
        &coordinator
    ));
    let live = [([ih, cid], Arc::new(BroadcastTraffic::default()))];
    let none: [&Fake; 0] = [];
    let before = traffic
        .read_with(none, &live, Instant::now())
        .broadcast
        .uploaded;
    sent.fetch_add(300, Ordering::Relaxed);
    let after = traffic
        .read_with(none, &live, Instant::now())
        .broadcast
        .uploaded;
    assert_eq!(
        after - before,
        300,
        "counted by the running broadcast alone"
    );
}

#[test]
fn a_late_session_retirement_leaves_a_retired_broadcasts_bytes_to_the_broadcast() {
    let seeds = SeedRegistry::new();
    let (key, cid) = ([9u8; 20], [8u8; 20]);
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let _coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let played = Arc::new(Fake::default());
    played.seed_key.set(Some(key));
    // The session captures its coordinator, then a broadcast takes the store over.
    let retirement = traffic.begin_retire(played.clone(), TrafficKind::Played);
    let broadcast_lease = seeds
        .lease_broadcast(key, cid, vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    drop(lease);
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let broadcast = BroadcastTraffic::default();
    let coordinators = traffic.broadcast_coordinators(&[key, cid]);
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(500, Ordering::Relaxed);
    // The broadcast is deleted first; its peer has not left, so the coordinator lingers.
    drop(broadcast_lease);
    traffic.retire_broadcast(&coordinators, &broadcast);
    // The session's retirement finishes afterwards, with the registry entry gone.
    retirement.finish(played.traffic_sample(), std::iter::empty::<&Fake>());
    sent.fetch_add(200, Ordering::Relaxed);
    let report = read(&traffic, &[]);
    assert_eq!(report.broadcast.uploaded, 700);
    assert_eq!(report.played.uploaded, 0);
}

#[test]
fn a_read_that_saw_a_broadcast_before_it_retired_keeps_its_lingering_coordinator() {
    let seeds = SeedRegistry::new();
    let (ih, cid) = ([9u8; 20], [8u8; 20]);
    let lease = seeds
        .lease_broadcast(ih, cid, vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    let _leech = seeds.lease_store(ih, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&ih, 4).unwrap();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds.clone(), None);
    let broadcast = Arc::new(BroadcastTraffic::default());
    // A reader collected the running broadcast before it retired.
    let stale = [([ih, cid], broadcast.clone())];
    let coordinators = traffic.broadcast_coordinators(&[ih, cid]);
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(400, Ordering::Relaxed);
    drop(lease);
    traffic.retire_broadcast(&coordinators, &broadcast);
    let none: [&Fake; 0] = [];
    traffic.read_with(none, &stale, Instant::now());
    sent.fetch_add(300, Ordering::Relaxed);
    assert_eq!(read(&traffic, &[]).broadcast.uploaded, 700);
}

#[test]
fn a_late_session_retirement_does_not_recount_a_finished_broadcast_coordinator() {
    let seeds = SeedRegistry::new();
    let (key, cid) = ([9u8; 20], [8u8; 20]);
    let lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let _coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = Arc::new(EngineTraffic::default());
    traffic.attach(seeds.clone(), None);
    let played = Arc::new(Fake::default());
    played.seed_key.set(Some(key));
    let retirement = traffic.begin_retire(played.clone(), TrafficKind::Played);
    let broadcast_lease = seeds
        .lease_broadcast(key, cid, vec![9], || PieceStore::new(4, 4, 1024))
        .1;
    drop(lease);
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let broadcast = BroadcastTraffic::default();
    let coordinators = traffic.broadcast_coordinators(&[key, cid]);
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(500, Ordering::Relaxed);
    // Its last peer leaves before the broadcast is deleted: the coordinator is finished.
    drop(broadcast_lease);
    coordinator.leave(peer);
    traffic.retire_broadcast(&coordinators, &broadcast);
    retirement.finish(played.traffic_sample(), std::iter::empty::<&Fake>());
    let report = read(&traffic, &[]);
    assert_eq!(report.broadcast.uploaded, 500);
    assert_eq!(report.played.uploaded, 0);
    assert_eq!(report.total.uploaded, 500);
}
