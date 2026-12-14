//! The `"ace"` provider: resolves an identifier to a [`StreamInfo`], discovers peers via
//! trackers, and follows the live edge from a peer, emitting contiguous MPEG-TS. Built on
//! the cracked live protocol (see `docs/protocol/notes/19.md`).
//!
//! LIVE-GATED: the peer I/O path requires the real Acestream swarm and is verified in the
//! operator's environment (it cannot run in CI/sandbox). Content-id → transport-file
//! resolution uses the signed catalog or a broadcast originated by this daemon. An opt-in
//! BEP-9 fallback supports outpace's raw wrapped-transport hash namespace, not an established
//! public content-id derivation (see [`ace_swarm::resolve`]). Cold infohashes use the
//! authenticated catalog and require a descriptor whose computed hash matches the request.

use crate::start_failure::{ProviderStartFailure, StartFailureKind};
mod announce;
mod catalog_resolution;
#[cfg(test)]
mod content_id_policy_tests;
pub(crate) mod descriptor_fallback;
#[cfg(test)]
mod discovery_tests;
mod engine_alias;
#[cfg(test)]
mod private_policy_tests;
use announce::announce_seeder_periodically;
pub use announce::{announce_infohash_periodically, announce_infohash_periodically_dynamic};
use catalog_resolution::{CatalogLookupError, CatalogResolutionCache};
use descriptor_fallback::DescriptorFallback;
mod live;
#[cfg(test)]
use live::AceSource;
mod key_resolution;
pub use key_resolution::relay_key_lookup;
mod metadata_lookup;
#[cfg(test)]
pub(crate) use metadata_lookup::with_metadata_discovery_for_test;
mod resolution;
mod vod;
use ace_swarm::live_session::{DiscoveryRun, LiveOutput, PeerDiscovery, WarmPeerCache};
use vod::AceVodContent;
#[cfg(test)]
use vod::VodSource;
#[cfg(test)]
mod resync_tests;

use crate::config::{CacheType, LiveRecoveryConfig, StartupBufferConfig};
use crate::provider::{
    ContentIdPreparation, ProviderError, SourceStats, StreamProvider, TsSource, VodByteSource,
    VodContent,
};
use crate::startup_buffer::StartupBufferedSource;
#[cfg(test)]
use ace_peer::session::PeerSession;
use ace_swarm::dht::dht_announce_peer;
use ace_swarm::discover::{
    announce_seeder, discover_peers, discover_peers_incremental, DiscoveryOptions,
};
use ace_swarm::listen::{SeedLease, SeedRegistry};
use ace_swarm::reachability::ReachabilityMonitor;
use ace_swarm::resolve::{
    catalog_transport_bytes, hex20, infohash_hex, resolve_infohash_via_catalog,
    stream_info_from_transport, stream_info_from_transport_url, transport_bytes_from_url,
    vod_info_from_transport, InfohashIndex, ResolveCache, ResolveError,
};
use ace_swarm::store::{BackendKind, PieceStore};
use ace_swarm::types::{StreamInfo, StreamMetadata, VodInfo};
#[cfg(test)]
use ace_wire::extended::{LivePosition, NodeFields, OutgoingExtendedHandshake};
use ace_wire::handshake::random_peer_id;
use ace_wire::identity::Identity;
#[cfg(test)]
use ace_wire::live_codec::build_piece;
#[cfg(test)]
use ace_wire::message::PeerMessage;
#[cfg(test)]
use ace_wire::reassembly::PieceReassembler;
use async_trait::async_trait;
use bytes::Bytes;
use std::collections::VecDeque;
#[cfg(test)]
use std::future::Future;
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
#[cfg(test)]
use tokio::net::TcpStream;
use tokio::sync::mpsc;

#[cfg(test)]
pub(crate) type CatalogFetch = Arc<
    dyn Fn(String) -> futures::future::BoxFuture<'static, Result<StreamInfo, ResolveError>>
        + Send
        + Sync,
>;

#[cfg(test)]
tokio::task_local! {
    static CATALOG_FETCH: CatalogFetch;
    static INFOHASH_CATALOG_FETCH: CatalogFetch;
}

/// Fetch the authenticated live catalog descriptor. Tests can scope a task-local scripted
/// response around a future; production always forwards once to the signed catalog resolver.
pub(crate) async fn catalog_live_info(cid: &str) -> Result<StreamInfo, ResolveError> {
    #[cfg(test)]
    if let Ok(fetch) = CATALOG_FETCH.try_with(Arc::clone) {
        return fetch(cid.to_owned()).await;
    }
    let bytes = catalog_transport_bytes(cid).await?;
    let info = stream_info_from_transport(&bytes)?;
    // Kept with the saved descriptor for `outpace descriptors export` (#615).
    if let Ok(key) = hex20(cid) {
        descriptor_fallback::note_catalog_transport(key, &bytes);
    }
    Ok(info)
}

#[cfg(test)]
pub(crate) async fn with_catalog_fetch_for_test<F>(fetch: CatalogFetch, future: F) -> F::Output
where
    F: Future,
{
    CATALOG_FETCH.scope(fetch, future).await
}

/// Look a bare infohash up in the authenticated catalog; the result is bound to it. Tests can
/// scope a scripted response; production always forwards to the signed catalog resolver.
pub(crate) async fn catalog_infohash_info(infohash: &str) -> Result<StreamInfo, ResolveError> {
    #[cfg(test)]
    if let Ok(fetch) = INFOHASH_CATALOG_FETCH.try_with(Arc::clone) {
        return fetch(infohash.to_owned()).await;
    }
    resolve_infohash_via_catalog(infohash).await
}

#[cfg(test)]
pub(crate) async fn with_infohash_catalog_fetch_for_test<F>(
    fetch: CatalogFetch,
    future: F,
) -> F::Output
where
    F: Future,
{
    INFOHASH_CATALOG_FETCH.scope(fetch, future).await
}

/// Preserve provenance until the caller chooses whether catalog aliases are appropriate.
#[derive(Debug)]
enum ResolvedContentId {
    Catalog(StreamInfo),
    Provider(StreamInfo),
    /// From an open resolver (#613). `attested`: a trusted attestation vouched for it, rather
    /// than the resolver itself.
    Resolver {
        info: StreamInfo,
        attested: bool,
    },
}

impl ResolvedContentId {
    fn into_info(self) -> StreamInfo {
        match self {
            Self::Catalog(info) | Self::Provider(info) | Self::Resolver { info, .. } => info,
        }
    }
}

/// How many pieces behind the live edge to start, so we have buffer immediately.
const PREFETCH_PIECES: u64 = 8;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const UNKNOWN_BITRATE_BUFFER_PREFETCH_PIECES: u64 = 32;
/// How often an active session re-announces itself as a seeder to its trackers, so
/// outpace becomes organically discoverable while it's serving (see
/// `docs/protocol/notes/24-seeder-self-announce.md`). Doesn't yet honor a tracker's
/// returned `interval` — a fixed, conservative cadence is a deliberate simplification,
/// not a correctness requirement.
const SEEDER_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(4 * 60);
/// Time budget for each periodic DHT `announce_peer` walk (see `dht_announce_peer`) — bounds
/// how long a self-announce round can take before the next one is due.
const DHT_ANNOUNCE_BUDGET: Duration = Duration::from_secs(15);
/// Per-peer read ceiling while resolving a content-id (a silent peer shouldn't stall us).
const RESOLVE_PEER_TIMEOUT: Duration = Duration::from_secs(6);
/// Acestream's hardcoded public UDP tracker (see `docs/protocol/notes/03`). Always first in the
/// raw-hash content-id (BEP-9 metadata) lookup list; see [`content_id_lookup_trackers`]. The DHT
/// is queried alongside it. Playback itself uses each descriptor's own trackers.
const DEFAULT_ACE_TRACKERS: &[&str] = &["udp://t1.torrentstream.org:2710/announce"];

/// The trackers a receiver asks during a raw-hash content-id lookup: the built-in default
/// first, then each `extra` entry (the operator's `OUTPACE_TRACKERS`) not already listed,
/// capped at [`ace_swarm::discover::MAX_TRACKERS`] (#578). A broadcaster that announces only on
/// custom trackers is then reachable by receivers configured with the same list.
pub fn content_id_lookup_trackers(extra: &[String]) -> Vec<String> {
    let mut trackers: Vec<String> = DEFAULT_ACE_TRACKERS.iter().map(|s| s.to_string()).collect();
    for tracker in extra {
        if trackers.len() >= ace_swarm::discover::MAX_TRACKERS {
            break;
        }
        if !trackers.contains(tracker) {
            trackers.push(tracker.clone());
        }
    }
    trackers
}

/// How long a resolved content-id → `StreamInfo` stays cached.
const RESOLVE_CACHE_TTL: Duration = Duration::from_secs(300);
/// How many verified live descriptors the infohash index keeps (#164). Each entry is a few KiB
/// at most (geometry, trackers, pubkey, metadata).
const INFOHASH_INDEX_CAPACITY: usize = 256;
const INFOHASH_FAILURE_TTL: Duration = Duration::from_secs(5);
const INFOHASH_FAILURE_CAPACITY: usize = 128;

/// Byte ceiling for an infohash's shared reseed store. With `SEED_STORE_RETENTION` set this is a
/// hard safety cap; the age bound is the primary limiter on a live stream.
const SEED_STORE_BYTES: u64 = 128 * 1024 * 1024;

/// Default age bound for a live seed store: retain roughly the last 45s of downloaded pieces for
/// reseeding rather than filling `SEED_STORE_BYTES`. This tracks bitrate (window × rate) instead of
/// a fixed byte cap, so idle/steady RAM stays a fraction of the old default while still covering the
/// recent pieces live peers actually re-request. VOD stores keep the byte-only policy (`None`).
const SEED_STORE_RETENTION: Duration = Duration::from_secs(45);

/// Disk mode promises not to turn the configured on-disk budget into an equal per-stream RAM
/// allocation. If a per-stream directory becomes unavailable after startup, keep playback alive
/// with a zero-retention store: writes are immediately evicted and no piece payload accumulates.
const DISK_FAILURE_MEMORY_BYTES: u64 = 0;
static DISK_STORE_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Build a [`PieceStore`] for `infohash` honoring the configured cache backend. In disk mode the
/// store lives under `<cache_dir>/<infohash_hex>-<generation>`, where `generation` is a
/// process-unique counter so each store instance owns a private directory — a stale store instance
/// can never clobber a re-created same-infohash store's data. If the directory cannot be prepared
/// (an unexpected mid-run I/O error — the common misconfiguration is caught at startup), playback
/// continues with a zero-retention memory store. This deliberately disables cache/seeding for that
/// stream rather than silently allocating the configured disk budget in RAM.
pub(crate) fn build_piece_store(
    piece_length: u64,
    chunk_length: u64,
    max_bytes: u64,
    retention: Option<Duration>,
    cache_type: CacheType,
    cache_dir: &Path,
    infohash: &[u8; 20],
) -> PieceStore {
    match cache_type {
        // Age retention applies to the in-RAM store only. Disk mode exists to retain *more* reseed
        // data than RAM allows, and its `shared_put_chunk_with_header` write path bypasses the
        // age-eviction code entirely, so a retention window there would be silently ineffective —
        // disk stores stay byte-only by design.
        CacheType::Memory => {
            let store = PieceStore::new(piece_length, chunk_length, max_bytes);
            match retention {
                Some(window) => store.with_retention(window),
                None => store,
            }
        }
        CacheType::Disk => {
            let dir = cache_dir.join(disk_store_subdir(infohash));
            PieceStore::with_backend(
                piece_length,
                chunk_length,
                max_bytes,
                BackendKind::Disk { dir: dir.clone() },
            )
            .unwrap_or_else(|e| {
                let failures = DISK_STORE_FAILURES.fetch_add(1, Ordering::Relaxed) + 1;
                crate::alog!(
                    "[cache] ERROR: disk store creation failure #{failures} at {}: {e}; continuing with ZERO piece retention (no RAM cache fallback)",
                    dir.display(),
                );
                PieceStore::new(piece_length, chunk_length, DISK_FAILURE_MEMORY_BYTES)
            })
        }
    }
}

/// Per-instance disk cache subdirectory name: `<infohash_hex>-<generation>`. The readable infohash
/// prefix aids operators; the monotonic suffix guarantees a fresh directory per store instance so
/// a stale store's `Drop` can never delete a re-created same-infohash store's data.
fn disk_store_subdir(infohash: &[u8; 20]) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static GENERATION: AtomicU64 = AtomicU64::new(0);
    let generation = GENERATION.fetch_add(1, Ordering::Relaxed);
    format!("{}-{generation}", infohash_hex(infohash))
}

impl AceProvider {
    fn store_factory(&self, info: &StreamInfo) -> ace_swarm::live_session::StoreFactory {
        let piece_length = info.piece_length;
        let chunk_length = info.chunk_length;
        // Read when the store is created, not here: a start can spend a while before that.
        let policy = self.store_policy.clone();
        let cache_type = self.cache_type;
        let cache_dir = self.cache_dir.clone();
        Arc::new(move |infohash| {
            build_piece_store(
                piece_length,
                chunk_length,
                policy.seed_bytes(),
                policy.seed_retention(),
                cache_type,
                &cache_dir,
                &infohash,
            )
        })
    }
}

pub struct AceProvider {
    peer_policy: ace_swarm::peer_policy::PeerPolicy,
    local_descriptors: crate::local_descriptors::LocalDescriptors,
    identity: Arc<Identity>,
    /// External inbound endpoint to advertise as a dial-able seeder on the periodic tracker +
    /// DHT self-announce. `None` when inbound seeding is disabled — we run no listener, so we
    /// must not invite peers to dial us (mirrors `BroadcastState::inbound_peer_port`). `Some`
    /// is the local `peer_port` today, or the mapped external port once #20 lands.
    announce_peer_port: tokio::sync::watch::Receiver<Option<u16>>,
    default_trackers: Vec<String>,
    bootstrap_peers: Vec<SocketAddrV4>,
    resolve_cache: CatalogResolutionCache,
    /// Raw wrapped-transport hashes resolved over BEP-9 peers with explicit opt-in. The raw
    /// hash does not establish a public content-id binding, and the infohash does not bind
    /// trackers/categories, so these results must
    /// never make an infohash openable (#164): they are never put into `infohash_index`.
    peer_resolve_cache: ResolveCache,
    bep9_content_id_fallback: bool,
    /// Live descriptors keyed by swarm infohash. Filled only by signed-catalog content-id
    /// resolutions (never BEP-9 or a transport url; own broadcasts are read from the seed
    /// registry instead), so a later bare-infohash open uses the real geometry, pubkey and
    /// trackers (#164). Separate from `resolve_cache`, which is keyed by content-id bytes.
    infohash_index: InfohashIndex,
    /// Bounded short-lived suppression of failed cold lookups; never a source of metadata.
    infohash_failures: std::sync::Mutex<VecDeque<([u8; 20], Instant)>>,
    seed_registry: SeedRegistry,
    broadcast_registry: Option<Arc<crate::broadcast::BroadcastRegistry>>,
    /// Seed store bounds and the VOD disk reserve, read when a store or a VOD start is
    /// created, so a change reaches the next one. Defaults `SEED_STORE_BYTES`,
    /// `SEED_STORE_RETENTION` and [`DEFAULT_VOD_DISK_RESERVE_BYTES`](crate::disk_space::DEFAULT_VOD_DISK_RESERVE_BYTES).
    store_policy: Arc<crate::store_policy::StorePolicy>,
    /// Prefetch, startup buffering and live recovery for new sessions: one snapshot per open.
    session_policy: crate::session_policy::SessionPolicyRx,
    enable_seeding: bool,
    cache_type: CacheType,
    cache_dir: PathBuf,
    warm_peers: WarmPeerCache,
    /// Last-known-good catalog descriptors, used only when the catalog is unreachable (#562).
    /// Disabled unless configured, and always in private mode.
    descriptor_fallback: DescriptorFallback,
    /// The user's open resolvers (`OUTPACE_RESOLVERS`, #613). Empty unless configured; their
    /// answers never enter the catalog-only stores above. Replaceable while running: each
    /// lookup takes the current ones once.
    resolvers: crate::resolvers::SharedResolvers,
    /// `key:` name lookups (#616): where DHT lookups start, content by hash, and the last
    /// accepted pointer per name.
    key_names: Arc<crate::key_names::KeyNames>,
    /// Records the public IP peers echo back in `yourip` on our outbound handshakes (issue #22).
    /// `None` unless inbound serving is enabled — with inbound off we can't be dialed anyway, so
    /// harvesting is inert (never wired). Shared with the inbound listener and the daemon's
    /// periodic reachability status logger.
    /// Read when a live session opens: a reload of the inbound listener replaces it.
    reachability: tokio::sync::watch::Receiver<Option<Arc<ReachabilityMonitor>>>,
    #[cfg(test)]
    pub(crate) test_live_discovery: Option<PeerDiscovery>,
    /// Scripted content-id and infohash catalogs for opens that run on manager workers,
    /// outside a test's task-local scope.
    #[cfg(test)]
    test_catalogs: Option<(CatalogFetch, CatalogFetch)>,
}

impl AceProvider {
    /// `peer_port` is the local AceStream peer-listener port (`config.peer_listen.port()`).
    /// Discovery and self-announces use the dynamic inbound endpoint when configured.
    /// Self-announcing as a dial-able seeder is opt-in via
    /// [`with_inbound_announce_port`](Self::with_inbound_announce_port); by default we do not
    /// advertise an inbound endpoint (a pure leecher / one-shot CLI play has no listener).
    pub fn new(identity: Arc<Identity>, _peer_port: u16) -> Self {
        AceProvider {
            peer_policy: Default::default(),
            local_descriptors: Default::default(),
            identity,
            announce_peer_port: tokio::sync::watch::channel(None).1,
            default_trackers: DEFAULT_ACE_TRACKERS.iter().map(|s| s.to_string()).collect(),
            bootstrap_peers: Vec::new(),
            resolve_cache: CatalogResolutionCache::new(RESOLVE_CACHE_TTL),
            peer_resolve_cache: ResolveCache::new(RESOLVE_CACHE_TTL),
            bep9_content_id_fallback: false,
            infohash_index: InfohashIndex::new(INFOHASH_INDEX_CAPACITY),
            infohash_failures: std::sync::Mutex::new(VecDeque::new()),
            seed_registry: SeedRegistry::new(),
            broadcast_registry: None,
            store_policy: crate::store_policy::StorePolicy::new(
                SEED_STORE_BYTES,
                SEED_STORE_RETENTION,
                crate::disk_space::DEFAULT_VOD_DISK_RESERVE_BYTES,
                Duration::ZERO,
            ),
            session_policy: crate::session_policy::SessionPolicy::default().fixed(),
            enable_seeding: true,
            cache_type: CacheType::Memory,
            cache_dir: PathBuf::new(),
            warm_peers: WarmPeerCache::memory(),
            descriptor_fallback: DescriptorFallback::default(),
            resolvers: Default::default(),
            key_names: Arc::default(),
            reachability: tokio::sync::watch::channel(None).1,
            #[cfg(test)]
            test_live_discovery: None,
            #[cfg(test)]
            test_catalogs: None,
        }
    }

    /// Answer every live open's catalog lookups from scripted fixtures (see `test_catalogs`).
    #[cfg(test)]
    pub(crate) fn with_test_catalogs(
        mut self,
        content_ids: CatalogFetch,
        infohashes: CatalogFetch,
    ) -> Self {
        self.test_catalogs = Some((content_ids, infohashes));
        self
    }

    /// Live resolution for an open: exactly [`Self::resolve_live_info_classified`].
    #[cfg(not(test))]
    fn resolve_for_open<'a>(
        &'a self,
        id: &'a str,
    ) -> impl std::future::Future<
        Output = Result<(StreamInfo, crate::provider::ResolutionProvenance), ProviderStartFailure>,
    > + Send
           + 'a {
        self.resolve_live_traced(id)
    }

    /// Tests may scope scripted catalogs around an open's live resolution.
    #[cfg(test)]
    async fn resolve_for_open(
        &self,
        id: &str,
    ) -> Result<(StreamInfo, crate::provider::ResolutionProvenance), ProviderStartFailure> {
        let Some((content_ids, infohashes)) = self.test_catalogs.clone() else {
            return Box::pin(self.resolve_live_traced(id)).await;
        };
        Box::pin(CATALOG_FETCH.scope(
            content_ids,
            INFOHASH_CATALOG_FETCH.scope(infohashes, self.resolve_live_traced(id)),
        ))
        .await
    }

    /// Install already validated operator metadata; requests cannot modify this snapshot.
    pub fn with_local_descriptors(
        mut self,
        descriptors: crate::local_descriptors::LocalDescriptors,
    ) -> Self {
        self.local_descriptors = descriptors;
        self
    }

    /// Install one immutable peer boundary before opening provider resources.
    pub fn with_peer_policy(mut self, policy: ace_swarm::peer_policy::PeerPolicy) -> Self {
        if policy.is_private() {
            self.bootstrap_peers = policy.endpoints();
            self.default_trackers.clear();
            self.announce_peer_port = tokio::sync::watch::channel(None).1;
            self.reachability = tokio::sync::watch::channel(None).1;
            self.warm_peers = WarmPeerCache::memory();
            self.descriptor_fallback = DescriptorFallback::default();
            self.resolve_cache = CatalogResolutionCache::new(RESOLVE_CACHE_TTL);
            self.peer_resolve_cache = ResolveCache::new(RESOLVE_CACHE_TTL);
            self.infohash_index = InfohashIndex::new(INFOHASH_INDEX_CAPACITY);
            self.infohash_failures.lock().unwrap().clear();
        }
        self.peer_policy = policy;
        self
    }

    /// Where `key:` name lookups start (the mainline DHT by default).
    pub fn with_key_names(mut self, key_names: Arc<crate::key_names::KeyNames>) -> Self {
        self.key_names = key_names;
        self
    }

    /// Ask these open resolvers for content ids and infohashes (#613). Private mode never
    /// uses them: startup refuses that combination.
    pub fn with_resolvers(mut self, resolvers: Arc<crate::resolvers::Resolvers>) -> Self {
        self.resolvers = crate::resolvers::SharedResolvers::new(resolvers);
        self
    }

    /// The cell that holds this provider's resolvers, for replacing them while it runs.
    pub(crate) fn shared_resolvers(&self) -> crate::resolvers::SharedResolvers {
        self.resolvers.clone()
    }

    /// This provider's descriptor fallback store, for resizing it while it runs.
    pub(crate) fn descriptor_fallback_store(&self) -> DescriptorFallback {
        self.descriptor_fallback.clone()
    }

    /// Opt into resolving content ids as raw wrapped-transport hashes over BEP-9.
    pub fn with_bep9_content_id_fallback(mut self, enabled: bool) -> Self {
        self.bep9_content_id_fallback = enabled;
        self
    }

    /// Share a [`ReachabilityMonitor`] so `yourip` values peers echo on our outbound handshakes
    /// are harvested into the daemon-wide public-reachability view (issue #22). Pass `None`
    /// (the default) to disable harvesting entirely — the engine only supplies a monitor when
    /// inbound serving is on.
    pub fn with_reachability(mut self, reachability: Option<Arc<ReachabilityMonitor>>) -> Self {
        self.reachability = tokio::sync::watch::channel(if self.peer_policy.is_private() {
            None
        } else {
            reachability
        })
        .1;
        self
    }

    /// [`Self::with_reachability`], following the daemon's current monitor: a reload replaces it
    /// with the inbound listener.
    pub(crate) fn with_reachability_receiver(
        mut self,
        reachability: tokio::sync::watch::Receiver<Option<Arc<ReachabilityMonitor>>>,
    ) -> Self {
        if !self.peer_policy.is_private() {
            self.reachability = reachability;
        }
        self
    }

    /// Set the external inbound endpoint advertised by the periodic seeder self-announce so
    /// tracker + DHT (and, by the same token, peers that discover us) all learn the same
    /// dial-able port. Pass `config.enable_inbound.then_some(config.peer_listen.port())` — the
    /// same resolved value threaded into `BroadcastState::inbound_peer_port`, so the leech and
    /// broadcast paths advertise the identical endpoint (the mapped external port once #20
    /// lands). `None` disables the self-announce entirely.
    pub fn with_inbound_announce_port(mut self, port: Option<u16>) -> Self {
        self.announce_peer_port = tokio::sync::watch::channel(if self.peer_policy.is_private() {
            None
        } else {
            port
        })
        .1;
        self
    }

    /// Supply the daemon-wide, dynamically resolved inbound port. It starts at the local
    /// listener port, switches to the gateway-assigned external port after mapping succeeds,
    /// and falls back to the listener port if the mapping task disappears.
    pub fn with_inbound_announce_port_receiver(
        mut self,
        port: tokio::sync::watch::Receiver<Option<u16>>,
    ) -> Self {
        if !self.peer_policy.is_private() {
            self.announce_peer_port = port;
        }
        self
    }

    /// Port to advertise on the periodic seeder self-announce, or `None` to not announce at
    /// all. This is always the peer endpoint (`peer_port`/external), **never** the HTTP API
    /// port, and is `None` without an inbound listener to back it.
    #[cfg(test)]
    fn seeder_announce_port(&self) -> Option<u16> {
        *self.announce_peer_port.borrow()
    }

    /// Replace the trackers asked during a raw-hash content-id (BEP-9 metadata) lookup, live and
    /// VOD. Nothing else uses them: playback follows each descriptor's own trackers. The daemon
    /// and `outpace play` pass [`content_id_lookup_trackers`] (the default plus
    /// `OUTPACE_TRACKERS`). DHT discovery runs alongside. Ignored in private peer mode, which
    /// never contacts trackers.
    pub fn with_trackers(mut self, trackers: Vec<String>) -> Self {
        if !self.peer_policy.is_private() {
            self.default_trackers = trackers;
        }
        self
    }

    /// Known peers to try in addition to tracker discovery. This mirrors the proven live
    /// path (a directly-supplied `ip:port`), letting the daemon serve a stream before DHT /
    /// ut_metadata discovery is wired.
    pub fn with_bootstrap_peers(mut self, peers: Vec<SocketAddrV4>) -> Self {
        self.bootstrap_peers = if self.peer_policy.is_private() {
            self.peer_policy.endpoints()
        } else {
            peers
        };
        self
    }

    /// Use the daemon's broadcast registry for local playback and lifetime tracking.
    pub(crate) fn with_broadcast_registry(
        mut self,
        registry: Arc<crate::broadcast::BroadcastRegistry>,
    ) -> Self {
        self.broadcast_registry = Some(registry);
        self
    }

    /// Share a `SeedRegistry` with the inbound listener, so pieces this provider downloads
    /// become servable to peers connecting in. Defaults to a private (unshared) registry.
    pub fn with_seed_registry(mut self, registry: SeedRegistry) -> Self {
        self.seed_registry = registry;
        self
    }

    /// Override how many bytes of piece data each infohash's shared store retains. First-writer
    /// wins per infohash: `SeedRegistry::get_or_create` only sizes a store when it's first
    /// created, so changing this after a stream has already opened has no effect on it.
    pub fn with_seed_store_bytes(self, bytes: u64) -> Self {
        self.store_policy.set_seed_bytes(bytes);
        self
    }

    /// Bound live seed stores by age: retain roughly the last `window` of downloaded pieces for
    /// reseeding instead of filling the byte budget, so RAM tracks bitrate. A zero `window`
    /// disables the age bound (byte-only). Does not affect VOD stores. First-writer wins per
    /// infohash, same as [`with_seed_store_bytes`](Self::with_seed_store_bytes).
    pub fn with_seed_store_retention(self, window: Duration) -> Self {
        self.store_policy.set_seed_retention(window);
        self
    }

    /// Free space a disk-mode VOD start leaves on the cache filesystem, on top of the bytes it
    /// still needs (the margin is the larger of this and 5% of them). Defaults to
    /// [`DEFAULT_VOD_DISK_RESERVE_BYTES`](crate::disk_space::DEFAULT_VOD_DISK_RESERVE_BYTES).
    pub fn with_vod_disk_reserve(self, bytes: u64) -> Self {
        self.store_policy.set_vod_disk_reserve(bytes);
        self
    }

    /// Share `policy` for the seed store bounds and the VOD disk reserve, replacing the values
    /// set so far. The engine passes the policy its property store updates, so a change applies
    /// to the stores and VOD starts created afterwards; running ones keep their bounds.
    pub fn with_store_policy(mut self, policy: Arc<crate::store_policy::StorePolicy>) -> Self {
        self.store_policy = policy;
        self
    }

    /// Select where the per-infohash seed store keeps piece data. In `Disk` mode each store
    /// lives under `<cache_dir>/<infohash_hex>`. A nonempty directory also stores private
    /// productive-peer hints in either backend; an empty directory keeps hints in memory.
    /// Defaults to `Memory`.
    pub fn with_cache(mut self, cache_type: CacheType, cache_dir: PathBuf) -> Self {
        self.cache_type = cache_type;
        self.warm_peers = if self.peer_policy.is_private() {
            WarmPeerCache::memory()
        } else {
            WarmPeerCache::new(&cache_dir, false)
        };
        self.cache_dir = cache_dir;
        self
    }

    /// Keep up to `entries` last-known-good live descriptors under `dir`, served only when the
    /// catalog cannot be reached (#562). `0` entries or an empty `dir` disables the fallback;
    /// private mode always does.
    pub fn with_descriptor_fallback(mut self, dir: PathBuf, entries: usize) -> Self {
        self.descriptor_fallback = if self.peer_policy.is_private() {
            DescriptorFallback::default()
        } else {
            DescriptorFallback::new(&dir, entries)
        };
        self
    }

    /// Read the session policy from `policy` at each open, so a published change reaches the
    /// next session. Replaces what the fixed-policy builders below set.
    pub fn with_session_policy(mut self, policy: crate::session_policy::SessionPolicyRx) -> Self {
        self.session_policy = policy;
        self
    }

    /// The policy a new session starts with: one `Arc` clone, never read again by the session.
    fn session_policy(&self) -> Arc<crate::session_policy::SessionPolicy> {
        self.session_policy.borrow().clone()
    }

    /// Change one field of a fixed policy (the builders below).
    fn with_fixed_policy(
        mut self,
        change: impl FnOnce(&mut crate::session_policy::SessionPolicy),
    ) -> Self {
        let mut policy = (*self.session_policy()).clone();
        change(&mut policy);
        self.session_policy = policy.fixed();
        self
    }

    /// Set an exact operator prefetch depth, or preserve `None` for derived policy selection.
    pub fn with_prefetch_pieces(self, pieces: Option<u64>) -> Self {
        self.with_fixed_policy(|policy| policy.prefetch_pieces = pieces)
    }

    /// Whether live sessions leave out stretches the emitter sent before (#826).
    pub fn with_skip_repeats(self, skip: bool) -> Self {
        self.with_fixed_policy(|policy| policy.skip_repeats = skip)
    }

    /// Store the validated startup buffering policy for installation around the live source.
    pub fn with_startup_buffer(self, startup_buffer: StartupBufferConfig) -> Self {
        self.with_fixed_policy(|policy| policy.startup_buffer = startup_buffer)
    }

    #[cfg(test)]
    pub(crate) fn prefetch_policy(&self) -> Option<u64> {
        self.session_policy().prefetch_pieces
    }

    #[cfg(test)]
    pub(crate) fn startup_buffer_config(&self) -> StartupBufferConfig {
        self.session_policy().startup_buffer
    }

    #[cfg(test)]
    pub(crate) fn live_recovery_config(&self) -> LiveRecoveryConfig {
        self.session_policy().live_recovery
    }

    #[cfg(test)]
    pub(crate) fn prefetch_policy_for(&self, info: &StreamInfo) -> u64 {
        prefetch_policy_for(&self.session_policy(), info)
    }

    /// Override the live lag-recovery and active upstream policy. Values are validated by
    /// runtime config parsing before this builder is called.
    pub fn with_live_recovery(self, live_recovery: LiveRecoveryConfig) -> Self {
        self.with_fixed_policy(|policy| policy.live_recovery = live_recovery)
    }

    /// Enable/disable reciprocal serving over outbound (leecher) connections — answering a
    /// peer's `Interested`/chunk-requests and advertising `Have` for newly-completed pieces.
    /// Defaults to `true` (S1 behavior). Setting `false` stops reciprocal serving on these
    /// outbound connections; it does not gate the inbound peer listener or the seeder
    /// self-announce (both keyed on `enable_inbound`).
    pub fn with_seeding_enabled(mut self, enabled: bool) -> Self {
        self.enable_seeding = enabled;
        self
    }
}

/// The live prefetch depth for `info` under `policy`: the operator's exact depth or the
/// derived one, capped by the reassembly window.
fn prefetch_policy_for(policy: &crate::session_policy::SessionPolicy, info: &StreamInfo) -> u64 {
    policy
        .prefetch_pieces
        .unwrap_or_else(|| {
            derived_prefetch_pieces(
                policy.startup_buffer.target_ms,
                info.metadata.bitrate,
                info.piece_length,
                info.sig_len,
            )
        })
        .min(policy.live_recovery.max_reasm_pieces_ahead)
}

/// Resolve the live history depth needed to fill the startup reservoir. Descriptor bytes/s use
/// media payload bytes per piece plus a two-piece scheduling margin. Without a bitrate hint,
/// enabled startup buffering uses a conservative historical window; disabled buffering keeps
/// the legacy depth.
fn derived_prefetch_pieces(
    target_ms: u64,
    bitrate: Option<u64>,
    piece_length: u64,
    sig_len: usize,
) -> u64 {
    if target_ms == 0 {
        return PREFETCH_PIECES;
    }
    let Some(bytes_per_second) = bitrate.filter(|rate| *rate > 0) else {
        return UNKNOWN_BITRATE_BUFFER_PREFETCH_PIECES;
    };
    let payload = piece_length.saturating_sub(sig_len as u64).max(1) as u128;
    let Some(byte_millis) = (target_ms as u128).checked_mul(bytes_per_second as u128) else {
        return u64::MAX;
    };
    let Some(piece_byte_millis) = 1_000_u128.checked_mul(payload) else {
        return u64::MAX;
    };
    let pieces = byte_millis.div_ceil(piece_byte_millis).saturating_add(2);
    u64::try_from(pieces).unwrap_or(u64::MAX)
}

#[cfg(test)]
impl AceProvider {
    pub(crate) fn catalog_pending_waiters_for_test(&self, cid: &str) -> Option<usize> {
        self.resolve_cache.pending_waiters_for_test(cid)
    }
}

/// Content ids (`cid:<40 hex>`) and infohashes (bare 40 hex) are case-insensitive hex, so they
/// are keyed lowercase. Every other id form (`local:`, transport urls, magnets) keeps its exact
/// spelling, and malformed ids pass through for the provider's own validation to reject.
pub(crate) fn canonical_ace_id(id: &str) -> std::borrow::Cow<'_, str> {
    // Both spellings of a `key:` name share one session: its route form.
    if crate::key_names::is_key_id(id) {
        if let Ok(route) = crate::key_names::engine_id(id) {
            if route != id {
                return std::borrow::Cow::Owned(route);
            }
        }
        return std::borrow::Cow::Borrowed(id);
    }
    let hex = id.strip_prefix("cid:").unwrap_or(id);
    if crate::hex_id::is_hex40(hex) && hex.bytes().any(|b| b.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(id.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(id)
    }
}

#[async_trait]
impl StreamProvider for AceProvider {
    fn network(&self) -> &'static str {
        "ace"
    }

    async fn resolve_vod(&self, id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        self.resolve_vod_inner(id).await
    }

    async fn prepare_live_content_id(
        &self,
        content_id: &str,
    ) -> Result<ContentIdPreparation, ProviderError> {
        self.resolve_content_id_prepared(content_id)
            .await
            .map(|resolved| match resolved {
                ResolvedContentId::Catalog(info) => ContentIdPreparation::Catalog(info),
                ResolvedContentId::Provider(_) | ResolvedContentId::Resolver { .. } => {
                    ContentIdPreparation::ProviderResolved
                }
            })
    }

    fn canonical_id<'a>(&self, id: &'a str) -> std::borrow::Cow<'a, str> {
        canonical_ace_id(id)
    }

    fn check_openable(&self, id: &str) -> Result<(), ProviderError> {
        if id.starts_with("local:") {
            return match self.local_descriptors.get(id) {
                Some(crate::local_descriptors::LocalDescriptor::Live(info)) => {
                    info.ensure_playable().map_err(ProviderError::from)
                }
                Some(crate::local_descriptors::LocalDescriptor::Vod(info)) => {
                    info.ensure_playable().map_err(ProviderError::from)
                }
                None => Err(ProviderError::Unresolvable(
                    "local_descriptor_unknown".into(),
                )),
            };
        }

        if let Some(info) = self.peer_resolve_cache.get(id) {
            info.ensure_playable().map_err(ProviderError::from)?;
        }
        if let Some(info) = id
            .strip_prefix("cid:")
            .and_then(|cid| self.resolve_cache.get(cid))
        {
            info.ensure_playable().map_err(ProviderError::from)?;
        }
        if crate::hex_id::is_hex40(id) {
            if let Some(info) = hex20(id)
                .ok()
                .and_then(|hash| self.infohash_index.get(&hash))
            {
                info.ensure_playable().map_err(ProviderError::from)?;
            }
        }
        // Cold infohash lookup is asynchronous. Actual resolution still requires an
        // authenticated descriptor bound to the requested infohash before discovery.
        Ok(())
    }

    fn remember_live_descriptor(&self, info: &StreamInfo) {
        self.infohash_index.put(info.clone());
    }

    fn remember_transport_url(&self, id: &str, info: &StreamInfo) {
        self.peer_resolve_cache.put(id, info.clone());
    }

    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.open_classified(id)
            .await
            .map_err(|failure| failure.error)
    }

    async fn open_classified(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderStartFailure> {
        self.open_with_progress(id, crate::start_status::StartProgress::none())
            .await
    }

    async fn open_with_progress(
        &self,
        id: &str,
        progress: crate::start_status::StartProgress,
    ) -> Result<Box<dyn TsSource>, ProviderStartFailure> {
        // One resolver for every live entry point. A bare infohash without a verified
        // descriptor fails closed here, before any discovery (#164).
        let opening = Instant::now();
        crate::alog!("[ace] discovery stage=open-request");
        let (info, resolution) = self.resolve_for_open(id).await?;
        info.ensure_playable().map_err(ProviderStartFailure::from)?;
        let resolved_at = Instant::now();
        crate::alog!(
            "[ace] discovery stage=resolved resolve_ms={}",
            resolved_at.duration_since(opening).as_millis()
        );
        resolution::log_provenance(&resolution);
        progress.resolved();

        if let Some(registry) = self
            .broadcast_registry
            .as_ref()
            .filter(|_| resolution.source == resolution::BROADCAST.as_str())
        {
            let broadcast = registry
                .get_by_infohash(&info.infohash)
                .ok_or(ProviderError::NotFound)?;
            let bitrate = info.metadata.bitrate;
            let mut source = StartupBufferedSource::for_live(
                Box::new(live::BroadcastSource::new(broadcast, info.metadata)),
                self.session_policy().startup_buffer,
                bitrate,
                resolved_at,
            );
            source.set_resolution(resolution);
            return Ok(source);
        }

        // Only a direct start under `OUTPACE_PROXY_MODE=fallback` can be retried, so only
        // then is the resolved info kept for a second attempt.
        let retry = (ace_swarm::proxy::mode() == ace_swarm::proxy::ProxyMode::Fallback
            && ace_swarm::proxy::active().is_none())
        .then(|| info.clone());
        let discovery = self.live_discovery(&info);
        let opened = match self
            .open_resolved_at(id, info, discovery, resolved_at)
            .await
        {
            Err(ProviderError::NoPeers(_))
                if retry.is_some() && ace_swarm::proxy::engage_fallback() =>
            {
                let info = retry.expect("checked above");
                crate::alog!("[proxy] retrying the live start through the proxy");
                let discovery = self.live_discovery(&info);
                self.open_resolved_at(id, info, discovery, resolved_at)
                    .await
            }
            other => other,
        };
        let mut source = opened
            .map_err(|error| ProviderStartFailure::new(StartFailureKind::Discovery, error))?;
        source.set_resolution(resolution);
        Ok(source)
    }
}

/// The port a discovery announce carries; `0` without an inbound listener.
fn discovery_port(port: &tokio::sync::watch::Receiver<Option<u16>>) -> u16 {
    port.borrow().unwrap_or(0)
}

impl AceProvider {
    fn live_discovery(&self, info: &StreamInfo) -> PeerDiscovery {
        #[cfg(test)]
        if let Some(discovery) = &self.test_live_discovery {
            return discovery.clone();
        }
        let trackers = info.trackers.clone();
        let infohash = info.infohash;
        let port = self.announce_peer_port.clone();
        Arc::new(move |options, sender| {
            let trackers = trackers.clone();
            // Read for each run: a reload can move the peer listener under a running session.
            let port = discovery_port(&port);
            Box::pin(async move {
                discover_peers_incremental(
                    &trackers,
                    &infohash,
                    &random_peer_id(),
                    port,
                    options,
                    sender,
                )
                .await
            })
        })
    }
}

/// Test-only builders shared by the provider and HTTP tests.
#[cfg(test)]
pub(crate) mod test_support {
    use ace_wire::bencode::Bencode;
    use std::collections::BTreeMap;

    pub(crate) fn bep9_enabled(provider: &super::AceProvider) -> bool {
        provider.bep9_content_id_fallback
    }

    pub(crate) fn descriptor_fallback_enabled(provider: &super::AceProvider) -> bool {
        provider.descriptor_fallback.is_enabled()
    }

    /// A synthetic live `AceStreamTransport` built with outpace's own encoder and a freshly
    /// generated RSA source key (#164). Nothing is derived from a real stream; callers compute
    /// its infohash at test time. Returns `(transport_bytes, pubkey_der)`.
    /// Synthetic raw/disk VOD descriptors; no external source metadata.
    pub(crate) fn protection_vod_bytes(premium: i64, disk: bool) -> Vec<u8> {
        let raw = format!("d4:infod6:lengthi1e4:name9:synthetic12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrst7:premiumi{premium}eee").into_bytes();
        if !disk {
            return raw;
        }
        match premium {
            0 => vec![
                1, 2, 3, 4, 17, 2, 101, 46, 225, 99, 91, 41, 87, 157, 137, 176, 119, 253, 250, 128,
                31, 95, 95, 35, 45, 26, 110, 158, 157, 179, 98, 99, 188, 49, 248, 220, 222, 23,
                202, 36, 129, 61, 135, 219, 190, 27, 73, 36, 185, 61, 57, 227, 245, 121, 110, 62,
                80, 139, 230, 174, 45, 208, 221, 180, 131, 248, 207, 243, 149, 87, 168, 250, 210,
                249, 157, 107, 152, 119, 58, 95, 185, 83, 103, 190, 121, 194, 179, 164, 229, 76,
                250, 137, 203, 80, 23, 26, 16, 39, 9, 53, 142, 185, 201, 77, 236, 46, 96, 115, 130,
                179, 157, 168, 255, 142, 246, 83, 209, 174, 66, 170,
            ],
            1 => vec![
                1, 2, 3, 4, 17, 2, 101, 46, 225, 99, 91, 41, 87, 157, 137, 176, 119, 253, 250, 128,
                31, 95, 95, 35, 45, 26, 110, 158, 157, 179, 98, 99, 188, 49, 248, 220, 222, 23,
                202, 36, 129, 61, 135, 219, 190, 27, 73, 36, 185, 61, 57, 227, 245, 121, 110, 62,
                80, 139, 230, 174, 45, 208, 221, 180, 131, 248, 207, 243, 149, 87, 168, 250, 210,
                249, 157, 107, 152, 119, 58, 95, 185, 83, 103, 190, 121, 194, 179, 164, 229, 76,
                250, 137, 203, 80, 23, 26, 16, 39, 9, 53, 142, 185, 201, 77, 169, 197, 140, 205,
                103, 219, 50, 89, 164, 101, 113, 23, 85, 55, 198, 155,
            ],
            2 => vec![
                1, 2, 3, 4, 17, 2, 101, 46, 225, 99, 91, 41, 87, 157, 137, 176, 119, 253, 250, 128,
                31, 95, 95, 35, 45, 26, 110, 158, 157, 179, 98, 99, 188, 49, 248, 220, 222, 23,
                202, 36, 129, 61, 135, 219, 190, 27, 73, 36, 185, 61, 57, 227, 245, 121, 110, 62,
                80, 139, 230, 174, 45, 208, 221, 180, 131, 248, 207, 243, 149, 87, 168, 250, 210,
                249, 157, 107, 152, 119, 58, 95, 185, 83, 103, 190, 121, 194, 179, 164, 229, 76,
                250, 137, 203, 80, 23, 26, 16, 39, 9, 53, 142, 185, 201, 77, 133, 85, 187, 255,
                170, 202, 21, 133, 166, 247, 61, 154, 140, 150, 124, 137,
            ],
            _ => panic!("synthetic premium value"),
        }
    }

    pub(crate) fn synthetic_live_transport(piece_length: i64) -> (Vec<u8>, Vec<u8>) {
        let pubkey = ace_wire::live_auth::LiveSourceAuth::generate().pubkey_der();
        let mut d: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
        d.insert(b"name".to_vec(), Bencode::Bytes(b"Synthetic Live".to_vec()));
        d.insert(b"piece_length".to_vec(), Bencode::Int(piece_length));
        d.insert(b"chunk_length".to_vec(), Bencode::Int(16_384));
        d.insert(b"bitrate".to_vec(), Bencode::Int(1_000_000));
        d.insert(b"authmethod".to_vec(), Bencode::Bytes(b"RSA".to_vec()));
        d.insert(b"pubkey".to_vec(), Bencode::Bytes(pubkey.clone()));
        d.insert(
            b"trackers".to_vec(),
            Bencode::List(vec![Bencode::Bytes(b"udp://tracker.invalid:80".to_vec())]),
        );
        (
            ace_wire::transport::encode_transport(&Bencode::Dict(d)),
            pubkey,
        )
    }
}

#[cfg(test)]
mod tests;
