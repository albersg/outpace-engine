//! Seed store bounds and the VOD disk reserve, shared by the provider, the broadcast state, the
//! seed reaper and the property store (`store.seed.*`, `store.vod_disk_reserve_bytes`).
//!
//! The values are read once when a store, a broadcast or a VOD start is created, and the
//! reaper reads its TTL from a watch, so a `PATCH /properties` reaches the next store, start
//! or sweep without a restart. Nothing on the piece or serving path reads this.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

#[derive(Debug)]
pub struct StorePolicy {
    seed_bytes: AtomicU64,
    /// Age bound of live seed stores in milliseconds; `0` keeps the byte bound only.
    seed_retention_ms: AtomicU64,
    vod_disk_reserve: AtomicU64,
    /// Idle time after which the reaper evicts an ownerless seed entry; `0` parks the reaper.
    seed_ttl: watch::Sender<Duration>,
}

impl StorePolicy {
    pub fn new(
        seed_bytes: u64,
        seed_retention: Duration,
        vod_disk_reserve: u64,
        seed_ttl: Duration,
    ) -> Arc<Self> {
        Arc::new(StorePolicy {
            seed_bytes: AtomicU64::new(seed_bytes),
            seed_retention_ms: AtomicU64::new(duration_ms(seed_retention)),
            vod_disk_reserve: AtomicU64::new(vod_disk_reserve),
            seed_ttl: watch::channel(seed_ttl).0,
        })
    }

    /// The policy of `config`.
    pub fn from_config(config: &crate::config::Config) -> Arc<Self> {
        Self::new(
            config.seed_store_bytes,
            Duration::from_secs(config.seed_retention_secs),
            config.vod_disk_reserve_bytes,
            Duration::from_secs(config.seed_ttl_secs),
        )
    }

    /// The built-in defaults with a seed store ceiling of `bytes` (tests and embedders).
    pub fn with_seed_bytes(bytes: u64) -> Arc<Self> {
        let policy = Self::from_config(&crate::config::Config::default());
        policy.set_seed_bytes(bytes);
        policy
    }

    /// Make the running engine use `config`'s store values. Stores, broadcasts and VOD starts
    /// created afterwards take the new bounds; the reaper reads a changed TTL at once.
    pub fn apply(&self, config: &crate::config::Config) {
        self.set_seed_bytes(config.seed_store_bytes);
        self.set_seed_retention(Duration::from_secs(config.seed_retention_secs));
        self.set_vod_disk_reserve(config.vod_disk_reserve_bytes);
        self.set_seed_ttl(Duration::from_secs(config.seed_ttl_secs));
    }

    pub fn seed_bytes(&self) -> u64 {
        self.seed_bytes.load(Ordering::Relaxed)
    }

    pub fn set_seed_bytes(&self, bytes: u64) {
        self.seed_bytes.store(bytes, Ordering::Relaxed);
    }

    /// The age bound of live seed stores; `None` keeps the byte bound only.
    pub fn seed_retention(&self) -> Option<Duration> {
        match self.seed_retention_ms.load(Ordering::Relaxed) {
            0 => None,
            ms => Some(Duration::from_millis(ms)),
        }
    }

    pub fn set_seed_retention(&self, window: Duration) {
        self.seed_retention_ms
            .store(duration_ms(window), Ordering::Relaxed);
    }

    pub fn vod_disk_reserve(&self) -> u64 {
        self.vod_disk_reserve.load(Ordering::Relaxed)
    }

    pub fn set_vod_disk_reserve(&self, bytes: u64) {
        self.vod_disk_reserve.store(bytes, Ordering::Relaxed);
    }

    /// Wakes the reaper only when the TTL changes.
    pub fn set_seed_ttl(&self, ttl: Duration) {
        self.seed_ttl.send_if_modified(|current| {
            let changed = *current != ttl;
            *current = ttl;
            changed
        });
    }

    pub fn seed_ttl(&self) -> watch::Receiver<Duration> {
        self.seed_ttl.subscribe()
    }
}

/// A nonzero window shorter than a millisecond still bounds by age.
fn duration_ms(window: Duration) -> u64 {
    if window.is_zero() {
        0
    } else {
        u64::try_from(window.as_millis()).unwrap_or(u64::MAX).max(1)
    }
}

/// Evict idle ownerless seed entries every quarter of the TTL (at least every 5 s), so one is
/// reclaimed within about 1.25 times the TTL. A TTL change restarts the wait with the new
/// interval; a TTL of zero parks the loop until the TTL changes. Ends when `policy` is dropped.
pub(crate) async fn run_seed_reaper(
    registry: ace_swarm::listen::SeedRegistry,
    mut ttl: watch::Receiver<Duration>,
) {
    loop {
        let current = *ttl.borrow_and_update();
        if current.is_zero() {
            if ttl.changed().await.is_err() {
                return;
            }
            continue;
        }
        let interval = (current / 4).max(Duration::from_secs(5));
        tokio::select! {
            changed = ttl.changed() => {
                if changed.is_err() {
                    return;
                }
            }
            _ = tokio::time::sleep(interval) => {
                let n = registry.reap(current);
                if n > 0 {
                    crate::alog!("[seed] reaped {n} idle leech registry entr(y/ies)");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
