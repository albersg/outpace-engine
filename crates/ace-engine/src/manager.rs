//! Registry of live sessions keyed by `(network, id)`. One shared session per key; lazy
//! start via the provider; teardown after the last subscriber leaves + grace.

use crate::config::HlsConfig;
use crate::hls::HlsPackager;
use crate::provider::{
    ContentIdPreparation, ProviderError, ProviderRegistry, TsSource, VodContent,
};
use crate::session::{StreamSession, Subscription};
use crate::start_failure::{ProviderStartFailure, StartFailureKind};
use crate::start_status::EndReason;
use ace_swarm::types::{StreamInfo, StreamMetadata};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Mutex};

mod hls_variants;
mod warm;
mod worker;
pub use hls_variants::HlsVariantPin;
#[cfg(test)]
pub(crate) use hls_variants::MAX_AUDIO_VARIANTS;
pub use warm::{WarmStart, WARM_HOLD};
pub(crate) use worker::{shutdown_source, wait_cleanup, CleanupTracker, WorkerControl};

/// A resolved VOD (keyed by `(network, id)`), its last access for idle expiry, and the HLS
/// geometry it was resolved under. Playlists name that geometry in their segment URLs, so a VOD
/// being played keeps its layout even after this entry expires.
type VodCacheEntry = (Arc<dyn VodContent>, Instant, HlsConfig);
type StreamKey = (String, String);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopError {
    CleanupUnconfirmed,
}
type StopCompletions = HashMap<StreamKey, Vec<watch::Receiver<bool>>>;

#[derive(Default)]
struct HlsLifecycleState {
    next_generation: u64,
    pending: HashMap<StreamKey, HashSet<u64>>,
    cancelled: HashSet<(StreamKey, u64)>,
}

impl HlsLifecycleState {
    fn finish(&mut self, key: &StreamKey, generation: u64) -> bool {
        let cancelled = self.cancelled.remove(&(key.clone(), generation));
        if let Some(generations) = self.pending.get_mut(key) {
            generations.remove(&generation);
            if generations.is_empty() {
                self.pending.remove(key);
            }
        }
        cancelled
    }
}

struct HlsTransition {
    state: Arc<StdMutex<HlsLifecycleState>>,
    key: StreamKey,
    generation: u64,
    active: bool,
}

impl HlsTransition {
    fn begin(state: Arc<StdMutex<HlsLifecycleState>>, key: StreamKey) -> Self {
        let generation = {
            let mut lifecycle = state.lock().unwrap();
            lifecycle.next_generation = lifecycle
                .next_generation
                .checked_add(1)
                .expect("HLS transition generation overflow");
            let generation = lifecycle.next_generation;
            lifecycle
                .pending
                .entry(key.clone())
                .or_default()
                .insert(generation);
            generation
        };
        Self {
            state,
            key,
            generation,
            active: true,
        }
    }

    fn is_cancelled(&self) -> bool {
        self.state
            .lock()
            .unwrap()
            .cancelled
            .contains(&(self.key.clone(), self.generation))
    }

    /// Records a failed provider open unless a stop has fenced this generation or `cancel` is
    /// set. The check and the record happen under the stop fence lock, so a concurrent stop
    /// either comes first (the attempt drops and leaves no record) or after the failure.
    fn settle_failed_open(
        &self,
        attempt: crate::start_status::StartAttempt,
        failure: &ProviderStartFailure,
        cancel: &watch::Receiver<bool>,
    ) {
        let lifecycle = self.state.lock().unwrap();
        if lifecycle
            .cancelled
            .contains(&(self.key.clone(), self.generation))
            || *cancel.borrow()
        {
            return;
        }
        // Recorded while `lifecycle` (the stop fence) is still held.
        settle_failed_open(attempt, failure);
    }

    fn finish(&mut self) -> bool {
        let cancelled = self
            .state
            .lock()
            .unwrap()
            .finish(&self.key, self.generation);
        self.active = false;
        cancelled
    }
}

impl Drop for HlsTransition {
    fn drop(&mut self) {
        if self.active {
            self.state
                .lock()
                .unwrap()
                .finish(&self.key, self.generation);
        }
    }
}

/// Readable media never owns the cancellation or join lifetime.
struct HlsEntry {
    media: Arc<HlsPackager>,
    control: WorkerControl,
}

/// Entries an idle sweep has already fenced, cancelled and removed from the maps.
struct IdleRetirement {
    sessions: Vec<SessionRetirement>,
    controls: Vec<WorkerControl>,
}

/// A session's traffic retirement (#745), finished once its source has stopped.
type SessionRetirement = crate::traffic::TrafficRetirement<StreamSession>;

/// Count a stopped session's final traffic, waiting for busy counters, together with the
/// `running` sessions (see [`crate::traffic::TrafficRetirement::finish`]).
async fn finish_traffic(
    retirement: SessionRetirement,
    running: &[(StreamKey, Arc<StreamSession>)],
) {
    let sample = retirement.session().final_traffic_counters().await;
    retirement.finish(sample, running.iter().map(|(_, session)| &**session));
}

impl IdleRetirement {
    async fn confirm(self) {
        // Idle sessions have no viewer and no pin, so they count as played whatever else runs.
        for retirement in self.sessions {
            retirement.session().stop().await;
            finish_traffic(retirement, &[]).await;
        }
        for control in self.controls {
            control.join().await;
        }
    }
}

/// Fan-out depth used when a constructor does not take an explicit buffer.
const DEFAULT_BUFFER: usize = crate::session_policy::DEFAULT_SESSION_BUFFER;

/// Every constructor input in one place; public constructors override only what they take.
struct ManagerOptions {
    buffer: usize,
    hls: HlsConfig,
    history: crate::config::HlsHistoryConfig,
    normalizer: Option<crate::hls_audio::PreparedNormalizer>,
    live_normalizer: Option<crate::hls_audio::PreparedNormalizer>,
    /// Provider resource cap; zero is unlimited.
    max_sessions: usize,
}

impl ManagerOptions {
    /// The fixed session policy these options describe.
    fn policy(self) -> (crate::session_policy::SessionPolicyRx, usize) {
        let policy = crate::session_policy::SessionPolicy {
            session_buffer: self.buffer,
            hls: self.hls,
            hls_history: self.history,
            hls_normalizer: self.normalizer,
            live_normalizer: self.live_normalizer,
            ..Default::default()
        };
        (policy.fixed(), self.max_sessions)
    }
}

impl Default for ManagerOptions {
    fn default() -> Self {
        Self {
            buffer: DEFAULT_BUFFER,
            hls: HlsConfig::default(),
            history: crate::config::HlsHistoryConfig::default(),
            normalizer: None,
            live_normalizer: None,
            max_sessions: 0,
        }
    }
}

pub struct StreamManager {
    support_controls: StdMutex<Vec<Weak<crate::support_control::SupportControl>>>,
    registry: ProviderRegistry,
    admission: Arc<crate::admission::Admission>,
    sessions: Mutex<HashMap<(String, String), Arc<StreamSession>>>,
    // Completion handles only: never retain media or cancel a replacement generation.
    stopping: StdMutex<StopCompletions>,
    packagers: Mutex<HashMap<(String, String), HlsEntry>>,
    /// Bounded per-stream audio-language packagers on the same sessions.
    hls_variants: hls_variants::HlsVariants,
    /// Synchronous pending/cancellation bookkeeping so a dropped future cleans up in `Drop`.
    hls_transitions: Arc<StdMutex<HlsLifecycleState>>,
    /// Serializes only short HLS publication/reap/stop map operations, never provider work.
    hls_finalization: Mutex<()>,
    /// Weak per-key session-start mutexes shared by direct TS and HLS paths. Different keys open
    /// concurrently; same-key callers perform exactly one provider open.
    session_start_locks: StdMutex<HashMap<StreamKey, Weak<Mutex<()>>>>,
    /// Resolved single-file VODs, shared across a playback's many range reads (the HLS manifest
    /// plus every segment). Each entry keeps its provider-resolved handle (and, for the ace
    /// provider, its bounded piece cache + discovered peers) alive so segments resolve the
    /// transport descriptor once and reuse downloaded pieces instead of re-fetching per request.
    /// Entries expire after `grace` of no access. Value: (handle, last-access time).
    vod_cache: Mutex<HashMap<(String, String), VodCacheEntry>>,
    /// Per-key VOD resolution serialization; unrelated provider work remains concurrent.
    vod_resolve_locks: StdMutex<HashMap<StreamKey, Weak<Mutex<()>>>>,
    /// Fan-out depth, HLS packaging, retained history and audio conversion for new sessions
    /// and packagers: each takes one snapshot when it is created (see [`Self::session_policy`]).
    policy: crate::session_policy::SessionPolicyRx,
    /// One manager-wide budget for retained HLS history, sized at construction.
    hls_history_budget: crate::history::HistoryBudget,
    grace: Duration,
    cleanup: CleanupTracker,
    reaper: StdMutex<Option<WorkerControl>>,
    shutting_down: std::sync::atomic::AtomicBool,
    /// Bounded record of in-progress and recently failed live starts for the status route.
    start_attempts: Arc<crate::start_status::StartAttempts>,
    /// Viewer-less starts held until their warm deadline (see [`warm`]).
    warm: warm::WarmHolds,
    /// Live event feed (`GET /events`): session starts and stops are published here.
    events: crate::events::EventBus,
    /// Bounded per-stream event logs (`GET /streams/{network}/{id}/log`).
    logs: crate::stream_log::StreamLogs,
    /// Engine-wide traffic totals by kind (#745); sessions fold into it when they end.
    traffic: Arc<crate::traffic::EngineTraffic>,
}

impl StreamManager {
    /// Register one declaration without opening media. At most eight remain admitted.
    pub async fn register_support(
        &self,
        network: &str,
        id: &str,
    ) -> Result<Arc<crate::support_control::SupportControl>, ProviderError> {
        let mut controls = self.register_supports(network, &[(id, None)], &[]).await?;
        Ok(controls.remove(0))
    }

    /// The stream a declaration of `id` supports.
    pub(crate) fn support_key(&self, network: &str, id: &str) -> StreamKey {
        (network.into(), self.canonical_id(network, id).into_owned())
    }

    /// Register every `(id, first epoch)` of `declared` in place of `replaced`, or change
    /// nothing. The replaced controls keep working until their workers have cleaned up.
    pub(crate) async fn register_supports(
        &self,
        network: &str,
        declared: &[(&str, Option<&Arc<crate::support_control::SupportControl>>)],
        replaced: &[Arc<crate::support_control::SupportControl>],
    ) -> Result<Vec<Arc<crate::support_control::SupportControl>>, ProviderError> {
        let mut registered = Vec::with_capacity(declared.len());
        for &(id, _) in declared {
            let key = self.support_key(network, id);
            if key.1.is_empty() || key.1.len() > 8192 {
                return Err(ProviderError::Backend(
                    "invalid support registration".into(),
                ));
            }
            self.check_openable(network, &key.1)?;
            registered.push(Arc::new(crate::support_control::SupportControl::new(
                key, 1,
            )));
        }
        let _finalizing = self.hls_finalization.lock().await;
        if self
            .shutting_down
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderError::NotFound);
        }
        let mut controls = self.support_controls.lock().unwrap();
        controls.retain(|control| control.strong_count() > 0);
        let others = controls.iter().filter_map(Weak::upgrade).filter(|control| {
            !control.is_retired() && !replaced.iter().any(|other| Arc::ptr_eq(other, control))
        });
        if others.count() + registered.len() > 8 {
            return Err(ProviderError::CapacityExhausted);
        }
        for control in replaced {
            control.retire();
        }
        // Under the lock every running change takes, so a change to the old declaration made
        // before this point is continued and none can follow it.
        for (control, (_, previous)) in registered.iter().zip(declared) {
            if let Some(previous) = previous {
                control.continue_from(previous);
            }
        }
        controls.extend(registered.iter().map(Arc::downgrade));
        Ok(registered)
    }

    /// Explicit declaration control; ordinary viewer starts never call this.
    pub async fn set_support_running(
        &self,
        control: &Arc<crate::support_control::SupportControl>,
        running: bool,
    ) -> Result<crate::support_control::SupportIntent, ProviderError> {
        let _finalizing = self.hls_finalization.lock().await;
        if self
            .shutting_down
            .load(std::sync::atomic::Ordering::Acquire)
            // A replaced declaration's intent is frozen: its successor continued its epochs.
            || control.is_retired()
            || !self
                .support_controls
                .lock()
                .unwrap()
                .iter()
                .any(|registered| std::ptr::eq(registered.as_ptr(), Arc::as_ptr(control)))
        {
            return Err(ProviderError::NotFound);
        }
        Ok(control.set_running(running))
    }

    pub(crate) async fn restart_support(
        &self,
        control: &Arc<crate::support_control::SupportControl>,
        expected: u64,
    ) -> Result<crate::support_control::SupportIntent, ProviderError> {
        let _finalizing = self.hls_finalization.lock().await;
        if self
            .shutting_down
            .load(std::sync::atomic::Ordering::Acquire)
            // A replaced declaration's intent is frozen: its successor continued its epochs.
            || control.is_retired()
            || !self
                .support_controls
                .lock()
                .unwrap()
                .iter()
                .any(|registered| std::ptr::eq(registered.as_ptr(), Arc::as_ptr(control)))
        {
            return Err(ProviderError::NotFound);
        }
        Ok(control.restart_if_epoch(expected))
    }

    // Called only under finalization, which also serializes explicit intent changes.
    fn disable_support_controls(&self, key: Option<&StreamKey>) {
        let mut controls = self.support_controls.lock().unwrap();
        controls.retain(|registered| {
            let Some(control) = registered.upgrade() else {
                return false;
            };
            // A replaced declaration's intent stays frozen at the epoch its successor continued.
            if key.is_none_or(|key| *key == control.key) && !control.is_retired() {
                control.set_running(false);
            }
            true
        });
    }

    pub fn new(registry: ProviderRegistry) -> Arc<StreamManager> {
        Self::from_options(registry, ManagerOptions::default())
    }

    pub fn with_buffer(registry: ProviderRegistry, buffer: usize) -> Arc<StreamManager> {
        Self::from_options(
            registry,
            ManagerOptions {
                buffer,
                ..ManagerOptions::default()
            },
        )
    }

    pub fn with_config(
        registry: ProviderRegistry,
        buffer: usize,
        hls: HlsConfig,
    ) -> Arc<StreamManager> {
        Self::from_options(
            registry,
            ManagerOptions {
                buffer,
                hls,
                ..ManagerOptions::default()
            },
        )
    }

    pub fn with_normalizer(
        registry: ProviderRegistry,
        buffer: usize,
        hls: HlsConfig,
        normalizer: Option<crate::hls_audio::PreparedNormalizer>,
    ) -> Arc<StreamManager> {
        Self::from_options(
            registry,
            ManagerOptions {
                buffer,
                hls,
                normalizer,
                ..ManagerOptions::default()
            },
        )
    }

    pub fn with_admission_config(
        registry: ProviderRegistry,
        buffer: usize,
        hls: HlsConfig,
        normalizer: Option<crate::hls_audio::PreparedNormalizer>,
        max_sessions: usize,
    ) -> Arc<Self> {
        Self::from_options(
            registry,
            ManagerOptions {
                buffer,
                hls,
                normalizer,
                max_sessions,
                ..ManagerOptions::default()
            },
        )
    }

    /// One prepared executable may serve both options; shared TS normalization
    /// supersedes HLS-only conversion to avoid a second classifier or child.
    pub fn with_audio_config(
        registry: ProviderRegistry,
        buffer: usize,
        hls: HlsConfig,
        normalizer: Option<crate::hls_audio::PreparedNormalizer>,
        live_normalizer: Option<crate::hls_audio::PreparedNormalizer>,
        max_sessions: usize,
    ) -> Arc<Self> {
        Self::from_options(
            registry,
            ManagerOptions {
                buffer,
                hls,
                normalizer,
                live_normalizer,
                max_sessions,
                ..ManagerOptions::default()
            },
        )
    }

    /// Native HLS packagers with optional bounded replay history (disabled by default).
    pub fn with_history_config(
        registry: ProviderRegistry,
        buffer: usize,
        hls: HlsConfig,
        history: crate::config::HlsHistoryConfig,
    ) -> Arc<Self> {
        Self::from_options(
            registry,
            ManagerOptions {
                buffer,
                hls,
                history,
                ..ManagerOptions::default()
            },
        )
    }

    pub fn with_history_and_audio_config(
        registry: ProviderRegistry,
        buffer: usize,
        hls: HlsConfig,
        history: crate::config::HlsHistoryConfig,
        normalizer: Option<crate::hls_audio::PreparedNormalizer>,
        live_normalizer: Option<crate::hls_audio::PreparedNormalizer>,
        max_sessions: usize,
    ) -> Arc<Self> {
        Self::from_options(
            registry,
            ManagerOptions {
                buffer,
                hls,
                history,
                normalizer,
                live_normalizer,
                max_sessions,
            },
        )
    }

    /// A manager whose sessions and packagers read `policy` when they are created, so a
    /// published policy reaches the next one. Zero `max_sessions` is unlimited.
    pub fn with_session_policy(
        registry: ProviderRegistry,
        policy: crate::session_policy::SessionPolicyRx,
        max_sessions: usize,
    ) -> Arc<Self> {
        Self::from_policy(registry, policy, max_sessions)
    }

    /// Construct a manager with a provider resource cap; zero is unlimited.
    pub fn with_session_limit(registry: ProviderRegistry, max: usize) -> Arc<Self> {
        Self::from_options(
            registry,
            ManagerOptions {
                max_sessions: max,
                ..ManagerOptions::default()
            },
        )
    }

    /// The single construction path behind every public constructor.
    fn from_options(registry: ProviderRegistry, options: ManagerOptions) -> Arc<Self> {
        let (policy, max_sessions) = options.policy();
        Self::from_policy(registry, policy, max_sessions)
    }

    fn from_policy(
        registry: ProviderRegistry,
        policy: crate::session_policy::SessionPolicyRx,
        max_sessions: usize,
    ) -> Arc<Self> {
        let history_total = policy.borrow().hls_history.global_max_bytes;
        Arc::new(StreamManager {
            support_controls: StdMutex::new(Vec::new()),
            registry,
            admission: crate::admission::Admission::new(max_sessions),
            sessions: Mutex::new(HashMap::new()),
            stopping: StdMutex::new(HashMap::new()),
            packagers: Mutex::new(HashMap::new()),
            hls_variants: Default::default(),
            hls_transitions: Arc::new(StdMutex::new(HlsLifecycleState::default())),
            hls_finalization: Mutex::new(()),
            session_start_locks: StdMutex::new(HashMap::new()),
            vod_cache: Mutex::new(HashMap::new()),
            vod_resolve_locks: StdMutex::new(HashMap::new()),
            policy,
            hls_history_budget: crate::history::HistoryBudget::new(history_total),
            grace: Duration::from_secs(30),
            cleanup: CleanupTracker::default(),
            reaper: StdMutex::new(None),
            shutting_down: std::sync::atomic::AtomicBool::new(false),
            start_attempts: Arc::default(),
            warm: Default::default(),
            events: crate::events::EventBus::new(),
            logs: Default::default(),
            traffic: Default::default(),
        })
    }

    /// The policy a new session or packager starts with: one `Arc` clone. Running sessions and
    /// packagers keep the snapshot they were created with.
    pub(crate) fn session_policy(&self) -> Arc<crate::session_policy::SessionPolicy> {
        self.policy.borrow().clone()
    }

    /// Start the fan-out of a new session under `policy`, converting its audio first when the
    /// policy's shared TS conversion is on.
    fn start_session(
        &self,
        source: Box<dyn TsSource>,
        policy: &crate::session_policy::SessionPolicy,
    ) -> Arc<StreamSession> {
        let source = match &policy.live_normalizer {
            Some(prepared) => crate::hls_audio::live_source::spawn(
                source,
                prepared.clone(),
                Duration::from_millis(policy.hls.startup_timeout_ms),
                &self.cleanup,
            ),
            None => source,
        };
        StreamSession::start_with_cleanup(source, policy.session_buffer, &self.cleanup)
    }

    /// The default packager of `session` under `policy`. A session whose shared TS audio is
    /// already converted (it has a playback state) is never converted a second time.
    fn create_packager(
        &self,
        session: &Arc<StreamSession>,
        policy: &crate::session_policy::SessionPolicy,
    ) -> HlsEntry {
        let normalizer = policy
            .hls_normalizer
            .clone()
            .filter(|_| session.playback_state().is_none());
        let media = HlsPackager::create_with_history(
            session,
            policy.hls,
            normalizer.is_some(),
            policy.hls_history,
            self.hls_history_budget.clone(),
        );
        let control = crate::hls_audio::spawn_worker(
            session,
            media.clone(),
            policy.hls,
            normalizer,
            &self.cleanup,
        );
        HlsEntry { media, control }
    }

    #[cfg(test)]
    pub(crate) fn buffer(&self) -> usize {
        self.session_policy().session_buffer
    }

    #[cfg(test)]
    pub(crate) fn hls_config(&self) -> HlsConfig {
        self.session_policy().hls
    }

    /// Managed origins and native packagers share one retention budget; each origin lease
    /// reads its history policy from the receiver when it starts.
    pub(crate) fn history_context(
        &self,
    ) -> (
        crate::session_policy::SessionPolicyRx,
        crate::history::HistoryBudget,
    ) {
        (self.policy.clone(), self.hls_history_budget.clone())
    }

    pub(crate) fn hls_startup_timeout(&self) -> Duration {
        Duration::from_millis(self.session_policy().hls.startup_timeout_ms)
    }

    /// Offline pre-check that `id` can be opened on `network`; see
    /// [`StreamProvider::check_openable`](crate::provider::StreamProvider::check_openable).
    /// `NotFound` if the network is unregistered.
    /// `id` as `network`'s provider keys it (see [`StreamProvider::canonical_id`]). Every public
    /// entry point that takes a stream id canonicalizes first, so spellings of one stream share a
    /// session, VOD handle, support control and stop.
    fn canonical_id<'a>(&self, network: &str, id: &'a str) -> std::borrow::Cow<'a, str> {
        match self.registry.get(network) {
            Some(provider) => provider.canonical_id(id),
            None => std::borrow::Cow::Borrowed(id),
        }
    }

    pub fn check_openable(&self, network: &str, id: &str) -> Result<(), ProviderError> {
        let id = &*self.canonical_id(network, id);
        self.registry
            .get(network)
            .ok_or(ProviderError::NotFound)?
            .check_openable(id)
    }

    /// [`check_openable`](Self::check_openable) for a live start: a provider's refusal (not an
    /// unknown network) is recorded as a failed attempt, so the status route reports it too.
    fn check_live_start(&self, network: &str, id: &str) -> Result<(), ProviderError> {
        let result = self.check_openable(network, id);
        if let Err(error) = &result {
            if !matches!(error, ProviderError::NotFound) {
                self.start_attempts
                    .begin((network.to_string(), id.to_string()))
                    .fail(error);
            }
        }
        result
    }

    /// Prepare through the registered provider without opening a source or changing its key.
    pub(crate) async fn prepare_live_content_id(
        &self,
        network: &str,
        content_id: &str,
    ) -> Result<ContentIdPreparation, ProviderError> {
        self.registry
            .get(network)
            .ok_or(ProviderError::NotFound)?
            .prepare_live_content_id(content_id)
            .await
    }

    /// Hand a live descriptor resolved outside `open` to `network`'s provider; see
    /// [`StreamProvider::remember_live_descriptor`](crate::provider::StreamProvider::remember_live_descriptor).
    /// Callers must pass only descriptors resolved through the signed catalog. A no-op for an
    /// unregistered network.
    pub fn remember_live_descriptor(&self, network: &str, info: &StreamInfo) {
        if let Some(provider) = self.registry.get(network) {
            provider.remember_live_descriptor(info);
        }
    }

    pub(crate) fn remember_transport_url(&self, network: &str, id: &str, info: &StreamInfo) {
        let id = &*self.canonical_id(network, id);
        if let Some(provider) = self.registry.get(network) {
            provider.remember_transport_url(id, info);
        }
    }

    /// Occupied includes pending opens and resources retained outside manager maps.
    pub fn admission_status(&self) -> (usize, Option<usize>) {
        self.admission.snapshot()
    }

    /// Change the provider resource cap (`engine.max_sessions`); zero is unlimited. Sessions
    /// already admitted keep running when the cap drops below their number.
    pub fn set_max_sessions(&self, max: usize) {
        self.admission.set_max(max);
    }

    /// Change the history byte budget shared by every HLS source
    /// (`stream.hls.history.total_bytes`). The next segment any source retains is charged
    /// against the new maximum; a source over it sheds its own oldest history first.
    pub fn set_history_total_bytes(&self, max: usize) {
        self.hls_history_budget.set_max(max);
    }

    /// Resolve `id` to a single-file VOD, caching the resolved handle per `(network, id)` so a
    /// whole playback — the HLS manifest plus every segment read — shares one resolution (and, for
    /// the ace provider, one piece cache + one peer discovery) instead of re-resolving per request.
    /// Returns `NotFound` for an unregistered network.
    pub async fn resolve_vod(
        &self,
        network: &str,
        id: &str,
    ) -> Result<Arc<dyn VodContent>, ProviderError> {
        let (vod, _) = self.resolve_vod_with_hls(network, id).await?;
        Ok(vod)
    }

    /// [`Self::resolve_vod`], with the HLS geometry the handle was resolved under. Both come from
    /// one cache entry, so a handle is never paired with the geometry of a later one.
    pub(crate) async fn resolve_vod_with_hls(
        &self,
        network: &str,
        id: &str,
    ) -> Result<(Arc<dyn VodContent>, HlsConfig), ProviderError> {
        let id = &*self.canonical_id(network, id);
        self.check_openable(network, id)?;
        let key = (network.to_string(), id.to_string());
        if self
            .shutting_down
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderError::NotFound);
        }
        if let Some(v) = self.cached_vod(&key).await {
            return Ok(v);
        }
        // Serialize resolution and re-check: a concurrent request may have resolved this id while
        // we waited, so we must not resolve (and discover) a second time.
        let resolve_lock = {
            let mut locks = self.vod_resolve_locks.lock().unwrap();
            locks.retain(|_, lock| lock.strong_count() > 0);
            if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(Mutex::new(()));
                locks.insert(key.clone(), Arc::downgrade(&lock));
                lock
            }
        };
        let _resolving = resolve_lock.lock().await;
        if self
            .shutting_down
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderError::NotFound);
        }
        if let Some(v) = self.cached_vod(&key).await {
            return Ok(v);
        }
        let provider = self.registry.get(network).ok_or(ProviderError::NotFound)?;
        let reservation = self.admission.reserve()?;
        let inner = provider.resolve_vod(id).await?;
        let _finalizing = self.hls_finalization.lock().await;
        if self
            .shutting_down
            .load(std::sync::atomic::Ordering::Acquire)
        {
            // Keep reservation alive until provider content destruction.
            drop(inner);
            return Err(ProviderError::NotFound);
        }
        let vod: Arc<dyn VodContent> = Arc::new(crate::admission::Content(Arc::new(
            crate::admission::ContentOwner {
                inner,
                _reservation: reservation,
            },
        )));
        let hls = self.session_policy().hls;
        self.vod_cache
            .lock()
            .await
            .insert(key, (vod.clone(), Instant::now(), hls));
        Ok((vod, hls))
    }

    /// Drop the cached VOD handle for `(network, id)` if it is still `vod`. Reads already in
    /// flight keep their own reference; the provider content (and its piece store lease) is
    /// released when they end, and the next request resolves the VOD again. A handle that a
    /// concurrent request already replaced is left alone.
    pub async fn forget_vod(&self, network: &str, id: &str, vod: &Arc<dyn VodContent>) {
        let id = &*self.canonical_id(network, id);
        let key = (network.to_string(), id.to_string());
        let removed = {
            let mut cache = self.vod_cache.lock().await;
            if cache
                .get(&key)
                .is_some_and(|(cached, _, _)| Arc::ptr_eq(cached, vod))
            {
                cache.remove(&key)
            } else {
                None
            }
        };
        // Content destruction may release the final provider reservation; never under the lock.
        drop(removed);
    }

    /// A live (non-expired) cached VOD for `key` and its HLS geometry, refreshing its access time. Sweeps entries idle
    /// longer than `grace` on the way, so the cache is bounded to VODs read within the last `grace`.
    async fn cached_vod(&self, key: &StreamKey) -> Option<(Arc<dyn VodContent>, HlsConfig)> {
        let mut map = self.vod_cache.lock().await;
        let now = Instant::now();
        map.retain(|_, (_, at, _)| now.duration_since(*at) < self.grace);
        map.get_mut(key).map(|(v, at, hls)| {
            *at = now;
            (v.clone(), *hls)
        })
    }

    fn session_start_lock(&self, key: &StreamKey) -> Arc<Mutex<()>> {
        let mut locks = self.session_start_locks.lock().unwrap();
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
            return lock;
        }

        let lock = Arc::new(Mutex::new(()));
        locks.insert(key.clone(), Arc::downgrade(&lock));
        lock
    }

    /// Keep initialization and its same-key lock owned after the caller is canceled.
    async fn owned_live_start<T, F, Fut, E>(&self, key: StreamKey, run: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<ProviderStartFailure> + Send + 'static,
        F: FnOnce(watch::Receiver<bool>, HlsTransition) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let control = {
            let _finalizing = self.hls_finalization.lock().await;
            if self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(ProviderStartFailure::new(
                    StartFailureKind::Cancelled,
                    ProviderError::NotFound,
                )
                .into());
            }
            // Register the generation before the spawned task can first be polled.
            // A stop after this public call becomes pending must already see it.
            let transition = HlsTransition::begin(self.hls_transitions.clone(), key);
            let mut control = self.cleanup.spawn(move |cancel| async move {
                let result = run(cancel, transition).await;
                let _ = sender.send(result);
            });
            // Completion must not depend on the HTTP caller polling its result again.
            control.transfer();
            control
        };
        let result = receiver.await.map_err(|_| {
            E::from(ProviderStartFailure::new(
                StartFailureKind::CleanupUnconfirmed,
                ProviderError::Backend("live initializer failed".into()),
            ))
        })?;
        control.join().await;
        result
    }

    /// Get the running session for `(network, id)` or start one via the provider. Returns
    /// `NotFound` if the network is unregistered.
    /// Acquire for one registered desired-state generation.
    pub async fn acquire_declared_support(
        self: &Arc<Self>,
        control: &Arc<crate::support_control::SupportControl>,
        epoch: u64,
    ) -> Result<crate::session::SupportPin, crate::start_failure::ProviderStartFailure> {
        let attempt = crate::support_control::SupportAttempt {
            control: control.clone(),
            epoch,
        };
        {
            let _finalizing = self.hls_finalization.lock().await;
            if self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
                || attempt.current().is_none()
                || !self
                    .support_controls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|registered| std::ptr::eq(registered.as_ptr(), Arc::as_ptr(control)))
            {
                return Err(ProviderStartFailure::new(
                    StartFailureKind::Cancelled,
                    ProviderError::NotFound,
                ));
            }
        }
        let key = control.key.clone();
        let manager = self.clone();
        self.owned_live_start(key.clone(), move |cancel, transition| async move {
            manager
                .get_or_start_owned(
                    &key.0,
                    &key.1,
                    cancel,
                    transition,
                    Some(attempt),
                    |session| session.support_pin(),
                )
                .await
        })
        .await
    }

    pub async fn acquire_support(
        self: &Arc<Self>,
        network: &str,
        id: &str,
    ) -> Result<crate::session::SupportPin, ProviderError> {
        let id = &*self.canonical_id(network, id);
        self.check_live_start(network, id)?;
        let manager = self.clone();
        let network = network.to_owned();
        let id = id.to_owned();
        self.owned_live_start(
            (network.clone(), id.clone()),
            move |cancel, transition| async move {
                manager
                    .get_or_start_owned(&network, &id, cancel, transition, None, |session| {
                        session.support_pin()
                    })
                    .await
            },
        )
        .await
        .map_err(ProviderError::from)
    }

    /// Turn a held viewer subscription into a support pin. `release_support` and idle
    /// retirement read the pin and subscriber counts under `sessions`; converting under the
    /// same lock (pin first, then the subscription) means neither can read zero demand between
    /// the two steps and retire a session that is about to be pinned.
    pub(crate) async fn subscription_to_support(
        &self,
        session: &Arc<StreamSession>,
        subscription: crate::session::Subscription,
    ) -> crate::session::SupportPin {
        let _sessions = self.sessions.lock().await;
        let pin = session.support_pin();
        drop(subscription);
        pin
    }

    /// Release one logical pin, joining its generation only when no demand remains.
    /// `false` means another owner, a pending start, or a replacement prevented retirement.
    pub async fn release_support(
        &self,
        network: &str,
        id: &str,
        pin: crate::session::SupportPin,
    ) -> Result<bool, StopError> {
        let id = &*self.canonical_id(network, id);
        let key = (network.to_owned(), id.to_owned());
        let session = pin.session().clone();
        // The kind the session ran as, before its last pin goes (#745).
        let kind = crate::traffic::TrafficSource::traffic_kind(&*session);
        let (entry, retirement) = {
            let _finalizing = self.hls_finalization.lock().await;
            drop(pin);
            if session.cancellation_requested() {
                let mut completion = session.completion_receiver();
                drop(_finalizing);
                return if wait_cleanup(&mut completion).await {
                    Ok(false)
                } else {
                    Err(StopError::CleanupUnconfirmed)
                };
            }
            let pending = self
                .hls_transitions
                .lock()
                .unwrap()
                .pending
                .contains_key(&key);
            let mut packagers = self.packagers.lock().await;
            let active_hls = packagers
                .get(&key)
                .is_some_and(|entry| entry.media.was_accessed_within(Instant::now(), self.grace));
            let mut sessions = self.sessions.lock().await;
            let completed = *session.completion_receiver().borrow();
            if pending
                || (!completed
                    && (active_hls
                        || session.support_pin_count() != 0
                        || session.subscriber_count() != 0))
                || !sessions
                    .get(&key)
                    .is_some_and(|current| Arc::ptr_eq(current, &session))
            {
                return Ok(false);
            }
            sessions.remove(&key);
            self.record_session_end(&key, &session, EndReason::Idle);
            let retirement = self.traffic.begin_retire(session.clone(), kind);
            self.record_stop(&key, session.completion_receiver());
            session.cancel();
            let entry = packagers.remove(&key);
            if let Some(entry) = &entry {
                self.record_stop(&key, entry.control.completion_receiver());
                entry.media.stop();
                entry.control.cancel();
            }
            (entry, retirement)
        };
        let mut success = session.stop().await;
        finish_traffic(retirement, &self.sessions().await).await;
        if let Some(entry) = entry {
            success &= entry.control.join().await;
        }
        self.stop_completions(&key);
        if success {
            Ok(true)
        } else {
            Err(StopError::CleanupUnconfirmed)
        }
    }

    pub async fn get_or_start(
        self: &Arc<Self>,
        network: &str,
        id: &str,
    ) -> Result<Arc<StreamSession>, ProviderError> {
        let id = &*self.canonical_id(network, id);
        self.check_live_start(network, id)?;
        if self
            .shutting_down
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderError::NotFound);
        }
        if let Some(session) = self.sessions.lock().await.get(&(network.into(), id.into())) {
            return Ok(session.clone());
        }
        let manager = self.clone();
        let network = network.to_owned();
        let id = id.to_owned();
        self.owned_live_start(
            (network.clone(), id.clone()),
            move |cancel, transition| async move {
                manager
                    .get_or_start_owned(&network, &id, cancel, transition, None, |session| session)
                    .await
            },
        )
        .await
        .map_err(ProviderError::from)
    }

    /// Acquire a real viewer under the generation fence. The subscription travels
    /// with the result through initializer delivery, so last-support release and
    /// idle reaping cannot retire a successfully admitted viewer during handoff.
    pub async fn get_or_subscribe(
        self: &Arc<Self>,
        network: &str,
        id: &str,
    ) -> Result<(Arc<StreamSession>, crate::session::Subscription), ProviderError> {
        let id = &*self.canonical_id(network, id);
        self.check_live_start(network, id)?;
        let manager = self.clone();
        let network = network.to_owned();
        let id = id.to_owned();
        self.owned_live_start(
            (network.clone(), id.clone()),
            move |cancel, transition| async move {
                manager
                    .get_or_start_owned(&network, &id, cancel, transition, None, |session| {
                        let subscription = session.subscribe();
                        (session, subscription)
                    })
                    .await
            },
        )
        .await
        .map_err(ProviderError::from)
    }

    async fn get_or_start_owned<T, F>(
        self: &Arc<Self>,
        network: &str,
        id: &str,
        mut cancel: watch::Receiver<bool>,
        mut transition: HlsTransition,
        support: Option<crate::support_control::SupportAttempt>,
        acquire: F,
    ) -> Result<T, ProviderStartFailure>
    where
        F: FnOnce(Arc<StreamSession>) -> T + Send,
        T: Send,
    {
        self.check_live_start(network, id)?;
        let key = (network.to_string(), id.to_string());
        if support
            .as_ref()
            .is_some_and(|attempt| attempt.current().is_none())
            || transition.is_cancelled()
            || *cancel.borrow()
            || self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderStartFailure::new(
                StartFailureKind::Cancelled,
                ProviderError::NotFound,
            ));
        }
        {
            let map = self.sessions.lock().await;
            if let Some(s) = map.get(&key) {
                // Serialize pin/result publication with the stop generation fence,
                // including cancellation that arrived during map-lock acquisition.
                let lifecycle = transition.state.lock().unwrap();
                if lifecycle
                    .cancelled
                    .contains(&(key.clone(), transition.generation))
                    || *cancel.borrow()
                    || self
                        .shutting_down
                        .load(std::sync::atomic::Ordering::Acquire)
                {
                    return Err(ProviderStartFailure::new(
                        StartFailureKind::Cancelled,
                        ProviderError::NotFound,
                    ));
                }
                let _intent_guard = match &support {
                    Some(attempt) => Some(attempt.current().ok_or_else(|| {
                        ProviderStartFailure::new(
                            StartFailureKind::Cancelled,
                            ProviderError::NotFound,
                        )
                    })?),
                    None => None,
                };
                return Ok(acquire(s.clone()));
            }
        }
        // Serialize same-key starts and re-check: direct and HLS callers share this lock, while
        // unrelated provider opens remain concurrent.
        let start_lock = self.session_start_lock(&key);
        let _starting = tokio::select! {
            biased;
            _ = cancel.changed() => return Err(ProviderStartFailure::new(StartFailureKind::Cancelled, ProviderError::NotFound)),
            guard = start_lock.lock() => guard,
        };
        if support
            .as_ref()
            .is_some_and(|attempt| attempt.current().is_none())
            || *cancel.borrow()
            || transition.is_cancelled()
            || self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderStartFailure::new(
                StartFailureKind::Cancelled,
                ProviderError::NotFound,
            ));
        }
        {
            let map = self.sessions.lock().await;
            if let Some(s) = map.get(&key) {
                // Serialize pin/result publication with the stop generation fence,
                // including cancellation that arrived during map-lock acquisition.
                let lifecycle = transition.state.lock().unwrap();
                if lifecycle
                    .cancelled
                    .contains(&(key.clone(), transition.generation))
                    || *cancel.borrow()
                    || self
                        .shutting_down
                        .load(std::sync::atomic::Ordering::Acquire)
                {
                    return Err(ProviderStartFailure::new(
                        StartFailureKind::Cancelled,
                        ProviderError::NotFound,
                    ));
                }
                let _intent_guard = match &support {
                    Some(attempt) => Some(attempt.current().ok_or_else(|| {
                        ProviderStartFailure::new(
                            StartFailureKind::Cancelled,
                            ProviderError::NotFound,
                        )
                    })?),
                    None => None,
                };
                return Ok(acquire(s.clone()));
            }
        }
        // The declaration can have been stopped or retired while this waited for the map; from
        // here to the open nothing waits.
        if support
            .as_ref()
            .is_some_and(|attempt| attempt.current().is_none())
        {
            return Err(ProviderStartFailure::new(
                StartFailureKind::Cancelled,
                ProviderError::NotFound,
            ));
        }
        let provider = self.registry.get(network).ok_or_else(|| {
            ProviderStartFailure::new(StartFailureKind::Cancelled, ProviderError::NotFound)
        })?;
        // Dropped without `fail` (success or cancellation), the attempt record is removed.
        let attempt = self.start_attempts.begin(key.clone());
        let reservation = match self.admission.reserve() {
            Ok(reservation) => reservation,
            Err(error) => {
                attempt.fail(&error);
                return Err(error.into());
            }
        };
        let inner = match provider.open_with_progress(id, attempt.progress()).await {
            Ok(inner) => inner,
            Err(failure) => {
                // A stop during the open leaves no record: the attempt drops without `fail`.
                transition.settle_failed_open(attempt, &failure, &cancel);
                return Err(failure);
            }
        };
        let source: Box<dyn TsSource> = Box::new(crate::admission::Source {
            inner,
            _reservation: reservation,
        });
        let _finalizing = self.hls_finalization.lock().await;
        if support
            .as_ref()
            .is_some_and(|attempt| attempt.current().is_none())
            || *cancel.borrow()
            || transition.finish()
            || self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
        {
            drop(_finalizing);
            if !self.cleanup.dispose_source(source).await {
                return Err(ProviderStartFailure::new(
                    StartFailureKind::CleanupUnconfirmed,
                    ProviderError::Backend("source cleanup failed".into()),
                ));
            }
            return Err(ProviderStartFailure::new(
                StartFailureKind::Cancelled,
                ProviderError::NotFound,
            ));
        }
        let session = self.start_session(source, &self.session_policy());
        let mut map = self.sessions.lock().await;
        let session = match map.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                self.publish_started(entry.key(), &session);
                entry.insert(session).clone()
            }
        };
        Ok(acquire(session))
    }

    /// Whether native HLS (the shared packager) served `(network, id)` within the idle grace,
    /// the same test the reaper uses to keep a session for its HLS clients.
    pub(crate) async fn hls_in_use(&self, network: &str, id: &str) -> bool {
        let key = (
            network.to_owned(),
            self.canonical_id(network, id).into_owned(),
        );
        self.packagers
            .lock()
            .await
            .get(&key)
            .is_some_and(|entry| entry.media.was_accessed_within(Instant::now(), self.grace))
    }

    /// The live event feed's bus.
    pub(crate) fn events(&self) -> &crate::events::EventBus {
        &self.events
    }

    /// The engine's traffic totals, for the runtime to attach the seed registry and broadcasts.
    pub fn engine_traffic(&self) -> &Arc<crate::traffic::EngineTraffic> {
        &self.traffic
    }

    /// Read the engine's traffic totals by kind (#745), bringing them up to date with the
    /// running sessions. The session map lock is released before the totals' lock is taken.
    pub async fn traffic(&self) -> crate::traffic::TrafficReport {
        let sessions = self.sessions().await;
        self.traffic
            .read(sessions.iter().map(|(_, session)| &**session))
    }

    /// Every running session, copied out of the map for the event feed's snapshots.
    pub(crate) async fn sessions(&self) -> Vec<(StreamKey, Arc<StreamSession>)> {
        self.sessions
            .lock()
            .await
            .iter()
            .map(|(key, session)| (key.clone(), session.clone()))
            .collect()
    }

    /// Drop the start record of `(network, id)`, as `/status` capacity eviction would.
    #[cfg(test)]
    pub(crate) fn forget_start_status(&self, network: &str, id: &str) {
        self.start_attempts
            .forget(&(network.to_owned(), id.to_owned()));
    }

    /// The per-stream event logs.
    #[cfg(test)]
    pub(crate) fn stream_logs(&self) -> &crate::stream_log::StreamLogs {
        &self.logs
    }

    /// The log of `(network, id)` (any accepted spelling of the id) after `since`.
    pub(crate) fn stream_log(
        &self,
        network: &str,
        id: &str,
        since: u64,
    ) -> Option<crate::stream_log::LogRead> {
        let id = self.canonical_id(network, id);
        self.logs
            .read(&(network.to_owned(), id.into_owned()), since)
    }

    /// Log and feed event for a session just inserted into the map (called under the map lock).
    fn publish_started(&self, key: &StreamKey, session: &Arc<StreamSession>) {
        self.logs.started(key, session);
        let (network, id) = key;
        self.events
            .publish("stream_started", crate::events::Scope::All, || {
                serde_json::json!({
                    "network": network,
                    "id": crate::hex_id::native_public_stream_id(network, id),
                })
            });
    }

    /// Remember why `session` left the map, so the status route can report it for a while
    /// before it answers `404`. Called before the session is cancelled: a failed audio
    /// normalization reports `failed`, a source that already stopped producing reports
    /// `source_ended` (unless an operator stopped it), and anything else ends with `fallback`.
    fn record_session_end(&self, key: &StreamKey, session: &StreamSession, fallback: EndReason) {
        use crate::start_status::{AttemptStatus, StartError};
        let failure = session
            .playback_state()
            .and_then(|state| match state.snapshot().phase {
                crate::audio_normalize::PlaybackPhase::Failed(reason) => Some(reason),
                _ => None,
            });
        let status = match failure {
            Some(reason) => AttemptStatus::Failed(StartError::from_normalization(reason)),
            None if fallback != EndReason::Stopped && session.source_ended() => {
                AttemptStatus::Ended(EndReason::SourceEnded)
            }
            None => AttemptStatus::Ended(fallback),
        };
        let reason = match &status {
            AttemptStatus::Failed(_) => "failed",
            other => other.end_reason().map_or("stopped", EndReason::as_str),
        };
        self.logs
            .stopped(key, session, reason, status.error().cloned());
        self.events
            .publish("stream_stopped", crate::events::Scope::All, || {
                let (network, id) = key;
                serde_json::json!({
                    "network": network,
                    "id": crate::hex_id::native_public_stream_id(network, id),
                    "reason": reason,
                    "error": status.error().map(StartError::to_json),
                })
            });
        self.start_attempts.record_end(key.clone(), status);
    }

    /// The recorded live start attempt for `(network, id)` when no session answers for it:
    /// in progress (`resolving`/`connecting`), failed within the retention window, or a
    /// session that ended (or failed) after it started, within the same window.
    pub fn start_status(
        &self,
        network: &str,
        id: &str,
    ) -> Option<crate::start_status::AttemptStatus> {
        let id = self.canonical_id(network, id);
        self.start_attempts
            .status(&(network.to_string(), id.into_owned()))
    }

    /// Peek at an already-running session without starting one.
    pub async fn get(&self, network: &str, id: &str) -> Option<Arc<StreamSession>> {
        let id = &*self.canonical_id(network, id);
        self.sessions
            .lock()
            .await
            .get(&(network.to_string(), id.to_string()))
            .cloned()
    }

    /// Get (or lazily start) a native HLS packager, recording native demand before it is returned.
    pub async fn get_or_start_hls(
        self: &Arc<Self>,
        network: &str,
        id: &str,
    ) -> Result<Arc<HlsPackager>, ProviderError> {
        let id = &*self.canonical_id(network, id);
        let (pkg, _session, _transition_pin) =
            self.get_or_start_pinned_hls(network, id, true).await?;
        Ok(pkg)
    }

    /// Get (or lazily start) a compatibility HLS packager without recording native activity.
    /// The returned subscription pins the session across creation and must be transferred
    /// directly to the compatibility lease owner.
    pub async fn get_or_start_compatibility_hls(
        self: &Arc<Self>,
        network: &str,
        id: &str,
    ) -> Result<(Arc<HlsPackager>, Arc<StreamSession>, Subscription), ProviderError> {
        let id = &*self.canonical_id(network, id);
        self.get_or_start_pinned_hls(network, id, false).await
    }

    async fn get_or_start_pinned_hls(
        self: &Arc<Self>,
        network: &str,
        id: &str,
        native: bool,
    ) -> Result<(Arc<HlsPackager>, Arc<StreamSession>, Subscription), ProviderError> {
        self.check_live_start(network, id)?;
        let manager = self.clone();
        let network = network.to_owned();
        let id = id.to_owned();
        self.owned_live_start(
            (network.clone(), id.clone()),
            move |cancel, transition| async move {
                manager
                    .get_or_start_pinned_hls_owned(&network, &id, native, cancel, transition)
                    .await
            },
        )
        .await
    }

    async fn get_or_start_pinned_hls_owned(
        self: &Arc<Self>,
        network: &str,
        id: &str,
        native: bool,
        mut cancel: watch::Receiver<bool>,
        mut transition: HlsTransition,
    ) -> Result<(Arc<HlsPackager>, Arc<StreamSession>, Subscription), ProviderError> {
        self.check_live_start(network, id)?;
        let key = (network.to_string(), id.to_string());
        if transition.is_cancelled()
            || *cancel.borrow()
            || self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderError::NotFound);
        }
        let start_lock = self.session_start_lock(&key);

        // Serialize only starts for this key. Unrelated provider opens, reap, and stop proceed.
        let _starting = tokio::select! {
            biased;
            _ = cancel.changed() => return Err(ProviderError::NotFound),
            guard = start_lock.lock() => guard,
        };
        if *cancel.borrow()
            || transition.is_cancelled()
            || self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ProviderError::NotFound);
        }

        let existing_session = self.sessions.lock().await.get(&key).cloned();
        // Dropped without `fail` (success or cancellation), the attempt record is removed.
        let mut _attempt = None;
        let mut source: Option<Box<dyn TsSource>> = if existing_session.is_none() {
            let provider = self.registry.get(network).ok_or(ProviderError::NotFound)?;
            let attempt = self.start_attempts.begin(key.clone());
            let reservation = match self.admission.reserve() {
                Ok(reservation) => reservation,
                Err(error) => {
                    attempt.fail(&error);
                    return Err(error);
                }
            };
            let inner = match provider.open_with_progress(id, attempt.progress()).await {
                Ok(inner) => inner,
                Err(failure) => {
                    // A stop during the open leaves no record: the attempt drops without `fail`.
                    transition.settle_failed_open(attempt, &failure, &cancel);
                    return Err(failure.into());
                }
            };
            _attempt = Some(attempt);
            Some(Box::new(crate::admission::Source {
                inner,
                _reservation: reservation,
            }))
        } else {
            None
        };

        // Finalization is atomic with reap/stop, but contains no provider or other long I/O.
        let _finalizing = self.hls_finalization.lock().await;
        if *cancel.borrow()
            || transition.finish()
            || self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
        {
            drop(_finalizing);
            if let Some(source) = source.take() {
                if !self.cleanup.dispose_source(source).await {
                    return Err(ProviderError::Backend("source cleanup failed".into()));
                }
            }
            return Err(ProviderError::NotFound);
        }

        // One snapshot for the session and packager this request may create.
        let policy = self.session_policy();
        let session = {
            let mut sessions = self.sessions.lock().await;
            if let Some(session) = sessions.get(&key) {
                session.clone()
            } else {
                let session = self.start_session(
                    source
                        .take()
                        .expect("an absent HLS session must have an opened source"),
                    &policy,
                );
                self.publish_started(&key, &session);
                sessions.insert(key.clone(), session.clone());
                session
            }
        };
        // Report it as HLS while it pins the start, never as a TS viewer.
        let transition_pin = session.subscribe_as(crate::session::Output::Hls);
        let pkg = {
            let mut packagers = self.packagers.lock().await;
            packagers
                .entry(key)
                .or_insert_with(|| self.create_packager(&session, &policy))
                .media
                .clone()
        };
        if native {
            pkg.record_native_access();
        }
        Ok((pkg, session, transition_pin))
    }

    /// Peek at an already-running HLS packager without starting a session or packager.
    pub async fn get_hls(&self, network: &str, id: &str) -> Option<Arc<HlsPackager>> {
        let id = &*self.canonical_id(network, id);
        self.packagers
            .lock()
            .await
            .get(&(network.to_string(), id.to_string()))
            .map(|entry| entry.media.clone())
    }

    fn record_stop(&self, key: &StreamKey, completion: watch::Receiver<bool>) {
        let mut stopping = self.stopping.lock().unwrap();
        Self::prune_stops(&mut stopping);
        if !*completion.borrow() {
            stopping.entry(key.clone()).or_default().push(completion);
        }
    }

    fn prune_stops(stopping: &mut StopCompletions) {
        stopping.retain(|_, completions| {
            completions.retain(|done| !*done.borrow() && done.has_changed().is_ok());
            !completions.is_empty()
        });
    }

    fn stop_completions(&self, key: &StreamKey) -> Vec<watch::Receiver<bool>> {
        let mut stopping = self.stopping.lock().unwrap();
        Self::prune_stops(&mut stopping);
        stopping.get(key).cloned().unwrap_or_default()
    }

    /// Force-stop a session: remove it (and any HLS packager) so the shared download is torn
    /// down through its owned cancellation and join, independent of retained media handles.
    /// Returns `true` only if a session existed and cleanup was confirmed. Connected clients
    /// see EOF before cleanup finishes. Use checked stop to distinguish absence from failure.
    pub async fn stop(&self, network: &str, id: &str) -> bool {
        self.stop_checked(network, id).await.unwrap_or(false)
    }

    pub(crate) async fn stop_checked(&self, network: &str, id: &str) -> Result<bool, StopError> {
        let id = &*self.canonical_id(network, id);
        let key = (network.to_string(), id.to_string());
        let (entry, retirement, completions) = {
            let _finalizing = self.hls_finalization.lock().await;
            self.disable_support_controls(Some(&key));
            {
                let mut lifecycle = self.hls_transitions.lock().unwrap();
                let pending = lifecycle
                    .pending
                    .get(&key)
                    .into_iter()
                    .flatten()
                    .copied()
                    .collect::<Vec<_>>();
                for generation in pending {
                    lifecycle.cancelled.insert((key.clone(), generation));
                }
            }
            let entry = self.packagers.lock().await.remove(&key);
            if let Some(entry) = &entry {
                self.record_stop(&key, entry.control.completion_receiver());
                entry.media.stop();
                entry.control.cancel();
            }
            let variants = self.hls_variants.take_stream(&key);
            drop(self.retire_hls_variants(variants.into_iter().map(|e| (key.clone(), e))));
            let session = {
                // Record the end while the map lock is held, as every retirement path does:
                // a status read that misses the session then always finds its end record.
                let mut sessions = self.sessions.lock().await;
                let session = sessions.remove(&key);
                if let Some(session) = &session {
                    self.record_session_end(&key, session, EndReason::Stopped);
                }
                session
            };
            let retirement = session.as_ref().map(|session| {
                let kind = crate::traffic::TrafficSource::traffic_kind(&**session);
                self.traffic.begin_retire(session.clone(), kind)
            });
            if let Some(session) = &session {
                self.record_stop(&key, session.completion_receiver());
                session.cancel();
            }
            (entry, retirement, self.stop_completions(&key))
        };
        let mut success = true;
        let existed = retirement.is_some() || !completions.is_empty();
        if let Some(retirement) = retirement {
            success &= retirement.session().stop().await;
            finish_traffic(retirement, &self.sessions().await).await;
        }
        if let Some(entry) = entry {
            success &= entry.control.join().await;
        }
        for mut completion in completions {
            success &= wait_cleanup(&mut completion).await;
        }
        self.stop_completions(&key);
        if success {
            Ok(existed)
        } else {
            Err(StopError::CleanupUnconfirmed)
        }
    }

    /// Per-session `(network, subscriber_count, stats)` for aggregate metrics. Stream ids are
    /// deliberately omitted. Stats are read after the session map lock is released.
    pub async fn session_stats(&self) -> Vec<(String, u64, crate::provider::SourceStats)> {
        let sessions: Vec<_> = self
            .sessions
            .lock()
            .await
            .iter()
            .map(|((network, _), session)| (network.clone(), session.clone()))
            .collect();
        let mut out = Vec::with_capacity(sessions.len());
        for (network, session) in sessions {
            out.push((network, session.subscriber_count(), session.stats().await));
        }
        out
    }

    /// Active sessions as `(network, id, subscriber_count, metadata)`.
    pub async fn list(&self) -> Vec<(String, String, u64, StreamMetadata)> {
        self.sessions
            .lock()
            .await
            .iter()
            .map(|((n, i), s)| {
                (
                    n.clone(),
                    i.clone(),
                    s.subscriber_count(),
                    s.metadata().clone(),
                )
            })
            .collect()
    }

    /// Active sessions as `(network, id, clients, metadata)`, each client snapshot taken
    /// atomically so its count and list agree.
    pub async fn list_clients(
        &self,
    ) -> Vec<(
        String,
        String,
        crate::session::ClientSnapshot,
        StreamMetadata,
    )> {
        self.sessions
            .lock()
            .await
            .iter()
            .map(|((n, i), s)| {
                (
                    n.clone(),
                    i.clone(),
                    s.client_snapshot(),
                    s.metadata().clone(),
                )
            })
            .collect()
    }

    /// Retire idle entries, then wait for their cleanup to be confirmed.
    #[cfg(test)]
    pub(crate) async fn reap_idle_at(&self, now: Instant) {
        self.retire_idle_at(now).await.confirm().await;
    }

    /// Fence and cancel idle entries under the lifecycle locks. Cleanup ownership is already
    /// recorded and transferred; the returned value only waits for confirmation.
    async fn retire_idle_at(&self, now: Instant) -> IdleRetirement {
        let expired: Vec<_> = {
            let mut cache = self.vod_cache.lock().await;
            let keys: Vec<_> = cache
                .iter()
                .filter(|(_, (_, at, _))| now.saturating_duration_since(*at) >= self.grace)
                .map(|(key, _)| key.clone())
                .collect();
            keys.into_iter()
                .filter_map(|key| cache.remove(&key))
                .collect()
        };
        // Content destruction may release the final provider reservation; never do it
        // while holding the cache lock. Active handles/ranges retain their own owner.
        drop(expired);
        let (controls, retired_sessions) = {
            let _finalizing = self.hls_finalization.lock().await;
            let pending_hls: HashSet<_> = self
                .hls_transitions
                .lock()
                .unwrap()
                .pending
                .keys()
                .cloned()
                .collect();
            let active_hls: HashSet<_> = {
                let packagers = self.packagers.lock().await;
                packagers
                    .iter()
                    .filter(|(_, pkg)| pkg.media.was_accessed_within(now, self.grace))
                    .map(|(key, _)| key.clone())
                    .collect()
            };

            let mut retired_sessions = Vec::new();
            let retained_sessions: HashSet<_> = {
                let mut sessions = self.sessions.lock().await;
                let expired: Vec<_> = sessions
                    .iter()
                    .filter(|(key, session)| {
                        session.subscriber_count() == 0
                            && session.support_pin_count() == 0
                            && !active_hls.contains(*key)
                            && !pending_hls.contains(*key)
                    })
                    .map(|(key, _)| key.clone())
                    .collect();
                for key in expired {
                    if let Some(session) = sessions.remove(&key) {
                        self.record_session_end(&key, &session, EndReason::Idle);
                        self.record_stop(&key, session.completion_receiver());
                        session.cancel();
                        retired_sessions.push(
                            self.traffic
                                .begin_retire(session, crate::traffic::TrafficKind::Played),
                        );
                    }
                }
                sessions.keys().cloned().collect()
            };

            let mut entries = self.packagers.lock().await;
            let removed: Vec<_> = entries
                .keys()
                .filter(|key| !retained_sessions.contains(*key))
                .cloned()
                .collect();
            let mut controls = Vec::new();
            for key in removed {
                if let Some(entry) = entries.remove(&key) {
                    self.record_stop(&key, entry.control.completion_receiver());
                    entry.media.stop();
                    entry.control.cancel();
                    controls.push(entry.control);
                }
            }
            controls.extend(self.retire_hls_variants(self.hls_variants.take_idle()));
            (controls, retired_sessions)
        };
        IdleRetirement {
            sessions: retired_sessions,
            controls,
        }
    }

    /// The reaper holds only a Weak manager, including while sleeping.
    pub fn spawn_reaper(self: &Arc<Self>) {
        let mut reaper = self.reaper.lock().unwrap();
        if reaper.is_some()
            || self
                .shutting_down
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        let manager = Arc::downgrade(self);
        let grace = self.grace;
        *reaper = Some(self.cleanup.spawn(move |mut cancel| async move {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.changed() => break,
                    _ = tokio::time::sleep(grace) => {}
                }
                let Some(manager) = manager.upgrade() else {
                    break;
                };
                let retired = manager.retire_idle_at(Instant::now()).await;
                drop(manager);
                // A cleanup that never confirms must not stop later sweeps. Giving up the wait
                // abandons nothing: completions are recorded and owned by the coordinator, and
                // stop/shutdown still wait on them.
                tokio::select! {
                    biased;
                    _ = cancel.changed() => break,
                    confirmed = tokio::time::timeout(grace, retired.confirm()) => {
                        if confirmed.is_err() {
                            crate::alog!("[manager] idle cleanup still pending after {grace:?}; continuing sweeps");
                        }
                    }
                }
            }
        }));
    }

    /// Fence publication and transfer cancellation under locks; join outside every lifecycle lock.
    /// False means at least one owned cleanup failed; failed source owners remain retained.
    pub async fn shutdown(&self) -> bool {
        let mut success = true;
        let mut controls = Vec::new();
        let mut sessions = Vec::new();
        {
            let _finalizing = self.hls_finalization.lock().await;
            self.shutting_down
                .store(true, std::sync::atomic::Ordering::Release);
            // End every open event feed: HTTP drain waits on response bodies.
            self.events.close();
            self.disable_support_controls(None);
            self.warm.clear();
            if let Some(reaper) = self.reaper.lock().unwrap().take() {
                reaper.cancel();
                controls.push(reaper);
            }
            let mut entries = self.packagers.lock().await;
            for entry in entries.values() {
                entry.media.stop();
                entry.control.cancel();
            }
            controls.extend(entries.drain().map(|(_, entry)| entry.control));
            controls.extend(self.retire_hls_variants(self.hls_variants.take_all()));
            {
                // Record each end under the map lock, as the other retirement paths do.
                let mut map = self.sessions.lock().await;
                for (key, session) in map.drain() {
                    self.record_session_end(&key, &session, EndReason::Stopped);
                    let kind = crate::traffic::TrafficSource::traffic_kind(&*session);
                    sessions.push(self.traffic.begin_retire(session, kind));
                }
            }
            for retirement in &sessions {
                retirement.session().cancel();
            }
            self.vod_cache.lock().await.clear();
        }
        // Every session is retiring, so none shares a coordinator with a running one.
        for retirement in sessions {
            success &= retirement.session().stop().await;
            finish_traffic(retirement, &[]).await;
        }
        for control in controls {
            success &= control.join().await;
        }
        success &= self.cleanup.drain().await;
        self.stopping.lock().unwrap().clear();
        success
    }
}

/// Record a provider open failure on the status route. A cancelled open, and an origin HLS
/// handoff (a redirect, not a failure), leave no record.
fn settle_failed_open(attempt: crate::start_status::StartAttempt, failure: &ProviderStartFailure) {
    let not_a_failure = matches!(
        failure.kind,
        StartFailureKind::Cancelled
            | StartFailureKind::Resolution(ace_swarm::resolve::ResolveFailureKind::Cancelled)
    ) || matches!(failure.error, ProviderError::DirectHls(_));
    if !not_a_failure {
        attempt.fail(&failure.error);
    }
}

impl Drop for StreamManager {
    fn drop(&mut self) {
        if let Some(reaper) = self.reaper.get_mut().unwrap().as_ref() {
            reaper.cancel();
        }
        for entry in self.packagers.get_mut().values() {
            entry.media.stop();
            entry.control.cancel();
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "session_admission_tests.rs"]
mod admission_tests;

#[cfg(test)]
#[path = "support_control_tests.rs"]
mod support_control_tests;
