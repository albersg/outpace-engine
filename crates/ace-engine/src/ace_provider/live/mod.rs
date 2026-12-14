use super::*;
use ace_swarm::live_session::{follow_live, LiveCounters, LiveSeedOptions, LiveSessionInputs};

mod broadcast;
pub(super) use broadcast::BroadcastSource;

const INITIAL_DISCOVERY_BUDGET: Duration = Duration::from_secs(10);
const EMPTY_DISCOVERY_RETRY_GAP: Duration = Duration::from_secs(1);
/// `OUTPACE_PROXY_MODE=fallback`: how long a direct start may have candidates but no connected
/// peer before new connections switch to the proxy.
const FALLBACK_CONNECT_WINDOW: Duration = Duration::from_secs(10);

pub(super) struct AceSource {
    pub(super) metrics: Option<Arc<crate::live_stats::LiveMetrics>>,
    pub(super) sampler: Option<crate::live_stats::MetricsSampler>,
    pub(super) worker: Option<tokio::task::JoinHandle<()>>,
    pub(super) rx: mpsc::Receiver<LiveOutput>,
    pub(super) discontinuity: bool,
    pub(super) peers: Arc<AtomicU32>,
    pub(super) downloaded: Arc<AtomicU64>,
    pub(super) uploaded: Arc<AtomicU64>,
    pub(super) peers_served: Arc<AtomicU32>,
    pub(super) metadata: StreamMetadata,
}

impl Drop for AceSource {
    fn drop(&mut self) {
        // Explicit shutdown owns successful completion. Drop only contains a caller
        // that failed to use that contract; it must not leave acquisition running.
        self.rx.close();
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}

#[async_trait]
impl TsSource for AceSource {
    async fn next(&mut self) -> Option<Bytes> {
        let output = self.rx.recv().await?;
        self.discontinuity = output.discontinuity;
        Some(output.bytes)
    }
    async fn shutdown(&mut self) {
        self.rx.close();
        if let Some(worker) = self.worker.as_mut() {
            if let Err(error) = worker.await {
                crate::alog!("[ace] source owner ended unexpectedly during shutdown");
                if error.is_panic() {
                    std::panic::resume_unwind(error.into_panic());
                }
                panic!("ACE source owner cleanup is unconfirmed");
            }
            self.worker.take();
        }
        if let Some(sampler) = self.sampler.as_mut() {
            sampler.shutdown().await;
        }
    }
    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity)
    }
    fn stats(&self) -> SourceStats {
        if let Some(metrics) = &self.metrics {
            return crate::provider::StatsReader::snapshot(metrics.as_ref());
        }
        SourceStats {
            peers: self.peers.load(Ordering::Relaxed),
            bitrate: 0,
            buffer_ms: 0,
            downloaded: self.downloaded.load(Ordering::Relaxed),
            uploaded: self.uploaded.load(Ordering::Relaxed),
            peers_served: self.peers_served.load(Ordering::Relaxed),
            ..SourceStats::default()
        }
    }
    fn stats_handle(&self) -> Option<crate::provider::StatsHandle> {
        self.metrics
            .as_ref()
            .map(|metrics| metrics.clone() as crate::provider::StatsHandle)
    }
    fn metadata(&self) -> StreamMetadata {
        self.metadata.clone()
    }
}
impl AceProvider {
    // Injected discovery keeps protocol regressions offline.
    #[cfg(test)]
    pub(super) async fn open_resolved(
        &self,
        id: &str,
        info: StreamInfo,
        discovery: PeerDiscovery,
    ) -> Result<Box<dyn TsSource>, ProviderError> {
        self.open_resolved_at(id, info, discovery, Instant::now())
            .await
    }

    pub(super) async fn open_resolved_at(
        &self,
        id: &str,
        info: StreamInfo,
        discovery: PeerDiscovery,
        resolved_at: Instant,
    ) -> Result<Box<dyn TsSource>, ProviderError> {
        // Bootstrap peers are the proven/direct path and must be tried without waiting for
        // tracker/DHT discovery. Background refill can still discover more peers after start.
        let mut initial_run = None;
        let peers = if self.peer_policy.is_private() {
            self.peer_policy.endpoints()
        } else if self.bootstrap_peers.is_empty() {
            // One budget covers warm-cache initialization, both generations and the gap.
            let deadline = tokio::time::Instant::now() + INITIAL_DISCOVERY_BUDGET;
            // Keep the task owner outside the deadline-selected future so timeout can
            // close and join it before the provider releases its opening reservation.
            let mut run = DiscoveryRun::start(&discovery, DiscoveryOptions::default());
            let acquired = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => None,
                result = async {
                    self.warm_peers.initialized().await;
                    let mut peers = self.warm_peers.candidate_addresses(&info.infohash);
                    let mut retried = false;
                    loop {
                        if peers.is_empty() {
                            // None means all candidate producers finished, not merely a quiet run.
                            peers.extend(run.next_candidate().await);
                        }
                        while let Ok(peer) = run.try_next_candidate() {
                            peers.push(peer);
                        }
                        if !peers.is_empty() || retried {
                            break Some(peers);
                        }
                        // Join the empty generation before replacing it. The manager owns
                        // this opening future through requester cancellation.
                        run.shutdown().await;
                        tokio::time::sleep(EMPTY_DISCOVERY_RETRY_GAP).await;
                        if tokio::time::Instant::now() >= deadline {
                            break None;
                        }
                        retried = true;
                        run = DiscoveryRun::start(&discovery, DiscoveryOptions::default());
                    }
                } => result,
            };
            // The deadline also wins if acquisition becomes ready in the same poll, or
            // synchronous candidate collection crosses expiry before the timer is polled again.
            match acquired {
                Some(peers) if tokio::time::Instant::now() < deadline => {
                    if peers.is_empty() {
                        run.shutdown().await;
                    } else {
                        initial_run = Some(run);
                    }
                    peers
                }
                _ => {
                    run.shutdown().await;
                    return Err(ProviderError::NoPeers(
                        "initial peer discovery timed out".into(),
                    ));
                }
            }
        } else {
            self.bootstrap_peers.clone()
        };
        crate::alog!(
            "[ace] discovery stage=first-candidates after_resolution_ms={} count={}",
            resolved_at.elapsed().as_millis(),
            peers.len()
        );
        crate::alog!("[ace] open {id}: discovered {} peer(s)", peers.len());
        if peers.is_empty() {
            return Err(ProviderError::NoPeers(
                "no peers (no trackers/bootstrap)".into(),
            ));
        }

        let (tx, rx) = mpsc::channel::<LiveOutput>(256);
        let peer_count = Arc::new(AtomicU32::new(0));
        let downloaded = Arc::new(AtomicU64::new(0));
        let uploaded = Arc::new(AtomicU64::new(0));
        let peers_served = Arc::new(AtomicU32::new(0));
        let identity = self.identity.clone();
        let stats_peers = peer_count.clone();
        let stats_downloaded = downloaded.clone();
        let stats_uploaded = uploaded.clone();
        let stats_peers_served = peers_served.clone();
        let metrics = crate::live_stats::LiveMetrics::new(
            stats_downloaded.clone(),
            Arc::new(AtomicU64::new(0)),
            stats_uploaded.clone(),
            stats_peers.clone(),
            stats_peers_served.clone(),
        );
        // The live loop leases its seed store under the infohash; inbound peers it serves are
        // counted by that key's coordinator.
        metrics.set_seed_key(info.infohash);
        let sampler = crate::live_stats::spawn_sampler(metrics.clone());
        // One snapshot for this session; a later policy change reaches only later sessions.
        let policy = self.session_policy();
        let prefetch_pieces = super::prefetch_policy_for(&policy, &info);
        let startup_buffer = policy.startup_buffer;
        let bitrate = info.metadata.bitrate;
        let seed = LiveSeedOptions {
            peer_policy: self.peer_policy.clone(),
            metrics: Some(metrics.clone()),
            registry: self.seed_registry.clone(),
            store_factory: self.store_factory(&info),
            enabled: self.enable_seeding,
            prefetch_pieces,
            skip_repeats: policy.skip_repeats,
            live_recovery: policy.live_recovery.into(),
            warm_peers: self.warm_peers.clone(),
        };
        let announce_info = info.clone();
        let metadata = info.metadata.clone();
        let announce_port = self.announce_peer_port.clone();
        let reachability = self.reachability.borrow().clone();
        let private = self.peer_policy.is_private();
        // `OUTPACE_PROXY_MODE=fallback`: candidates were found, but if no peer of this start
        // connects at all within the window (a peer that connected and dropped still counts),
        // switch new dials to the proxy. This start's first connection disarms it; other
        // starts' connections don't. Armed before the worker is spawned so its first connection
        // cannot be missed. The live loop keeps retrying candidates, so this start continues
        // through the proxy without a restart. It holds no strong reference to the session,
        // and does nothing once the session has ended.
        if let Some(window) =
            ace_swarm::proxy::fallback_connect_window(info.infohash, FALLBACK_CONNECT_WINDOW)
        {
            let session = Arc::downgrade(&peer_count);
            tokio::spawn(async move {
                if window.await && session.strong_count() > 0 {
                    ace_swarm::proxy::engage_fallback();
                }
            });
        }
        let worker = tokio::spawn(async move {
            // Run the download loop and the periodic seeder self-announce concurrently;
            // whichever ends first (normally `follow_live`, when the consumer drops) tears
            // down the other — no separate lifecycle to manage.
            tokio::select! {
                _ = follow_live(LiveSessionInputs { info, peers, identity, output: tx, counters: LiveCounters { peers: stats_peers, downloaded, uploaded, peers_served }, seed, discovery, reachability, initial_run }) => {},
                _ = async { if private { std::future::pending::<()>().await; } else { announce_seeder_periodically(announce_info, announce_port).await; } } => {},
            }
        });
        let source = AceSource {
            metrics: Some(metrics),
            sampler: Some(sampler),
            worker: Some(worker),
            rx,
            discontinuity: false,
            peers: peer_count,
            downloaded: stats_downloaded,
            uploaded: stats_uploaded,
            peers_served: stats_peers_served,
            metadata,
        };
        Ok(StartupBufferedSource::for_live(
            Box::new(source),
            startup_buffer,
            bitrate,
            resolved_at,
        ))
    }
}
