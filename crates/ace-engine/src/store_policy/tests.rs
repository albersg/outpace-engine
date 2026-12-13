use super::*;
use ace_swarm::listen::SeedRegistry;
use ace_swarm::store::PieceStore;

/// An ownerless leech entry, which only the reaper removes.
fn orphan(registry: &SeedRegistry, key: [u8; 20]) {
    registry.get_or_create(key, || PieceStore::new(4, 4, 1024));
}

/// Let the reaper task run until it waits again.
async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_reaper_follows_ttl_changes_and_parks_at_zero() {
    let registry = SeedRegistry::new();
    let policy = StorePolicy::new(1 << 20, Duration::ZERO, 0, Duration::ZERO);
    let reaper = tokio::spawn(run_seed_reaper(registry.clone(), policy.seed_ttl()));

    // A zero TTL parks the reaper: nothing is evicted however long the entry idles.
    orphan(&registry, [1; 20]);
    settle().await;
    tokio::time::advance(Duration::from_secs(3600)).await;
    settle().await;
    assert!(registry.serves(&[1; 20]));

    // Enabling it starts sweeping without a restart. The registry clock is wall time, so even a
    // one-millisecond TTL (sweeps every 5 s) needs the entry to have idled a few real milliseconds.
    policy.set_seed_ttl(Duration::from_millis(1));
    std::thread::sleep(Duration::from_millis(5));
    settle().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    settle().await;
    assert!(
        !registry.serves(&[1; 20]),
        "a live TTL must reach the reaper"
    );

    // Back to zero: parked again.
    policy.set_seed_ttl(Duration::ZERO);
    settle().await;
    orphan(&registry, [2; 20]);
    std::thread::sleep(Duration::from_millis(5));
    tokio::time::advance(Duration::from_secs(3600)).await;
    settle().await;
    assert!(registry.serves(&[2; 20]));

    // The reaper ends with its policy.
    drop(policy);
    tokio::time::timeout(Duration::from_secs(1), reaper)
        .await
        .expect("the reaper must end when its policy is dropped")
        .unwrap();
}

#[test]
fn apply_takes_every_store_value_from_the_config() {
    let policy = StorePolicy::with_seed_bytes(4 << 20);
    assert_eq!(policy.seed_bytes(), 4 << 20);
    let mut ttl = policy.seed_ttl();
    let config = crate::config::Config {
        seed_store_bytes: 1 << 20,
        seed_retention_secs: 0,
        vod_disk_reserve_bytes: 7,
        seed_ttl_secs: 9,
        ..crate::config::Config::default()
    };
    policy.apply(&config);
    assert_eq!(policy.seed_bytes(), 1 << 20);
    assert_eq!(policy.seed_retention(), None);
    assert_eq!(policy.vod_disk_reserve(), 7);
    assert!(ttl.has_changed().unwrap());
    assert_eq!(*ttl.borrow_and_update(), Duration::from_secs(9));
    // An unchanged TTL does not wake the reaper.
    policy.apply(&config);
    assert!(!ttl.has_changed().unwrap());
    policy.set_seed_retention(Duration::from_micros(1));
    assert_eq!(policy.seed_retention(), Some(Duration::from_millis(1)));
}
