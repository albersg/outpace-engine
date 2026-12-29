//! Shared outpace runtime setup for the daemon and CLI commands.

use crate::ace_provider::AceProvider;
use crate::broadcast::{preflight_broadcasts, Broadcast, BroadcastError, BroadcastRegistry};
use crate::broadcast_options::{
    parse_broadcast_options, validate_broadcast_options, BroadcastOptionsError,
};
use crate::broadcast_pull::{
    parse_non_global_source_opt_in, parse_source_configs, validate_source_map,
    ValidatedSourceConfig,
};
use crate::config::{
    load_or_create_identity, safe_in_memory_pool_limit, CacheType, Config,
    MAX_DESCRIPTOR_FALLBACK_ENTRIES,
};
#[cfg(test)]
use crate::http::router;
use crate::http::{AppState, BroadcastState};
use crate::manager::StreamManager;
use crate::props::{self, Prop};
use crate::provider::ProviderRegistry;
use ace_swarm::config_env;
use ace_swarm::http_fetch::FetchPolicy;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr, SocketAddrV4};
use std::sync::Arc;

/// Default tracker for minted broadcasts (B1) — the same public UDP tracker `AceProvider`
/// uses for content-id discovery and as its fallback where a descriptor has none. A freshly minted broadcast
/// self-announces to this tracker *and* DHT (`ace_provider::announce_infohash_periodically`,
/// spawned from `http.rs`'s ingest handler) as soon as it's minted, independent of whether
/// anything is locally following it — a pure origin needs to be discoverable too.
const DEFAULT_BROADCAST_TRACKERS: &[&str] = &["udp://t1.torrentstream.org:2710/announce"];

/// How often the daemon logs its public-reachability status (issue #22). Slow-changing signal,
/// so a couple of minutes keeps the noise low (cf. the 4-min seeder self-announce cadence).
const REACHABILITY_STATUS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(120);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BroadcastIngestUrls {
    pub raw: String,
    pub rtmp: String,
}

pub struct EngineRuntime {
    pub config: Config,
    pub networks: Vec<String>,
    pub manager: Arc<StreamManager>,
    pub seed_registry: ace_swarm::listen::SeedRegistry,
    pub broadcasts: BroadcastState,
    /// Daemon-wide public-reachability observability (issue #22). `Some` only when inbound
    /// serving is enabled — with inbound off we can't be dialed, so harvesting/counting is
    /// entirely absent and the status logger never runs.
    pub reachability: Option<Arc<ace_swarm::reachability::ReachabilityMonitor>>,
    /// What the provider harvests `yourip` into: [`Self::reachability`], until a reload of the
    /// `peer` unit replaces it with the listener's new monitor.
    reachability_tx:
        tokio::sync::watch::Sender<Option<Arc<ace_swarm::reachability::ReachabilityMonitor>>>,
    announce_port_tx: tokio::sync::watch::Sender<Option<u16>>,
    /// Publishes the `session` scope to the provider, the manager and the origin relay.
    session_policy_tx: tokio::sync::watch::Sender<Arc<crate::session_policy::SessionPolicy>>,
    identity: Arc<ace_wire::identity::Identity>,
    source_configs: BTreeMap<String, ValidatedSourceConfig>,

    srt_config: Option<crate::srt::config::PreparedConfig>,
    /// The resolver relay (#614), when `OUTPACE_RESOLVER_BIND` is set.
    relay: Option<Arc<crate::relay::Relay>>,
    relay_sources: units::RelaySources,
    /// The playback provider's resolvers and descriptor fallback store, which
    /// `PATCH /properties` replaces and resizes. `None` without the `ace` network.
    playback_resolvers: Option<crate::resolvers::SharedResolvers>,
    descriptor_fallback: Option<crate::ace_provider::descriptor_fallback::DescriptorFallback>,

    background: RuntimeTasks,
}

/// Long-lived maintenance and listener tasks the runtime starts. Shutdown cancels and joins
/// them; dropping the owner (an unserved runtime, or a cancelled serving future) aborts them.
struct RuntimeTasks {
    cancel: tokio::sync::watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Default for RuntimeTasks {
    fn default() -> Self {
        Self {
            cancel: tokio::sync::watch::channel(false).0,
            tasks: Vec::new(),
        }
    }
}

impl RuntimeTasks {
    /// Run `future` until it finishes or the runtime is cancelled.
    fn spawn(&mut self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        self.spawn_until(move |mut cancel| async move {
            if *cancel.borrow() {
                return;
            }
            tokio::select! {
                biased;
                _ = cancel.changed() => {}
                _ = future => {}
            }
        });
    }

    /// Start a task that observes cancellation itself, so it can clean up before returning.
    fn spawn_until<F, Fut>(&mut self, run: F)
    where
        F: FnOnce(tokio::sync::watch::Receiver<bool>) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.tasks.push(tokio::spawn(run(self.cancel.subscribe())));
    }

    async fn shutdown(&mut self) {
        self.cancel.send_replace(true);
        // Pop a handle only after it finished: if this future is dropped mid-join, every
        // unfinished task is still owned and aborted by `Drop`.
        while let Some(task) = self.tasks.last_mut() {
            let _ = task.await;
            self.tasks.pop();
        }
    }
}

impl Drop for RuntimeTasks {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// The data directory `outpace serve` would use: `OUTPACE_DATA_DIR`, else the default. Like
/// every path variable it accepts a non-UTF-8 value. For
/// commands that only touch stored data (`outpace descriptors`): [`config_from_env`] also runs
/// serve-time checks, such as requiring a resolver for `OUTPACE_RESOLVER_ATTESTERS`, that
/// would stop them before the import that satisfies those checks.
pub fn data_dir_from_env() -> std::path::PathBuf {
    match config_env::var_os(props::ENGINE_DATA_DIR.env) {
        Some(dir) => dir.into(),
        None => Config::default().data_dir,
    }
}

pub fn config_from_env() -> Result<Config, Box<dyn std::error::Error>> {
    env_config()
        .map_err(props::annotate_env_error)
        .map_err(props::layers::explain_installed)
}

/// The configuration the current overlay describes (the installed one, or the one
/// [`config_env::with_scoped`] gives this thread), run through every synchronous check
/// [`build_runtime`] makes before its side effects: nothing is created, written or installed.
/// Errors are not annotated with property paths. `PATCH /properties` checks candidates with it.
pub(crate) fn checked_config() -> Result<Config, Box<dyn std::error::Error>> {
    let config = env_config()?;
    crate::engine_identity::validate(&config.acestream_identity)?;
    config.srt.prepare(cfg!(feature = "srt"))?;
    crate::private_network::validate_private_config(&config, &bootstrap_peers_from_env())?;
    crate::outbound_proxy::validate_proxy_config(&config)?;
    crate::broadcast_options::validate_broadcast_options(&config.broadcast_options)?;
    crate::broadcast::validate_key_labels(&config)?;
    validate_session_buffer(config.session_buffer)?;
    validate_descriptor_fallback_entries(config.descriptor_fallback_entries)?;
    if let Some(relay) = &config.relay {
        relay.validate()?;
    }
    config.private_descriptors.load()?;
    crate::broadcast::preflight_broadcasts(&config)?;
    preflight_disk_cache_paths(&config)?;
    Ok(config)
}

/// [`config_from_env`] before its errors are annotated with property paths. Every variable
/// name comes from the [`props`] registry; the compound parsers it delegates to (SRT, proxy,
/// resolvers, relay, identity, private mode, catalog hosts) read their own variables.
fn env_config() -> Result<Config, Box<dyn std::error::Error>> {
    // Read later, outside this function, by readers that cannot fail: checked here so a
    // non-UTF-8 value stops startup instead of reading as unset.
    for prop in [
        &props::DISCOVERY_TRACKERS,
        &props::DISCOVERY_BOOTSTRAP_PEERS,
    ] {
        strict_env(prop.env)?;
    }
    let defaults = Config::default();
    let mut config = Config {
        allow_non_global_broadcast_source: parse_non_global_source_opt_in(
            strict_env(props::BROADCAST_SOURCES_ALLOW_NON_GLOBAL.env)?.as_deref(),
        ),
        // Exact `1` switches, like the broadcast-source opt-in.
        tracker_allow_non_global: strict_env(props::DISCOVERY_TRACKER_ALLOW_NON_GLOBAL.env)?
            .as_deref()
            == Some("1"),
        transport_allow_non_global: strict_env(props::DISCOVERY_TRANSPORT_ALLOW_NON_GLOBAL.env)?
            .as_deref()
            == Some("1"),
        // Set with any value, even empty, means on; `0` does not turn it off.
        seed_debug: config_env::var_os(props::DIAGNOSTICS_SEED_DEBUG.env).is_some(),
        ..defaults
    };
    config.srt = crate::srt::config::SrtConfig::from_lookup(config_env::var_os)?;
    config.support_sources = match utf8_env(props::SUPPORT_SOURCES.env, || {
        crate::support_config::SupportConfigError
    })? {
        Some(raw) => crate::support_config::SupportSources::parse(Some(&raw))?,
        None => Default::default(),
    };
    apply_broadcast_options_env(&mut config, config_env::var(props::BROADCAST_OPTIONS.env))?;
    let raw_sources = utf8_env(props::BROADCAST_SOURCES.env, || "invalid_source_config")?;
    config.broadcast_sources = parse_source_configs(raw_sources.as_deref())?;
    validate_source_map(
        &config.broadcast_sources,
        FetchPolicy {
            allow_non_global: config.allow_non_global_broadcast_source,
        },
    )?;
    env_override(&mut config.bind, &props::HTTP_BIND)?;
    if let Some(raw) = utf8_env(props::HTTP_ALLOWED_HOSTS.env, || {
        "OUTPACE_ALLOWED_HOSTS must be valid UTF-8"
    })? {
        config.allowed_hosts = crate::http::host_guard::AllowedHosts::parse(&raw)
            .map_err(|error| format!("OUTPACE_ALLOWED_HOSTS {error}"))?;
    }
    if let Some(raw) = strict_env(props::HTTP_MEDIA_CORS_ORIGINS.env)? {
        config.media_cors_origins = crate::http::media_cors::MediaCorsOrigins::parse(&raw)
            .map_err(|error| format!("OUTPACE_MEDIA_CORS_ORIGINS {error}"))?;
    }
    if let Some(raw) = strict_env(props::HTTP_HOST_CHECK.env)? {
        config.host_check = crate::http::host_guard::HostCheck::parse(&raw)
            .ok_or("OUTPACE_HOST_CHECK must be default or strict")?;
    }
    env_override(&mut config.rtmp_bind, &props::BROADCAST_INGEST_RTMP_BIND)?;
    if let Some(dir) = config_env::var_os(props::ENGINE_DATA_DIR.env) {
        config.data_dir = dir.into();
    }
    if let Some(v) = config_env::var_os(props::ENGINE_MAX_SESSIONS.env) {
        config.max_sessions = v
            .to_str()
            .ok_or("invalid OUTPACE_MAX_SESSIONS")?
            .parse()
            .map_err(|_| "invalid OUTPACE_MAX_SESSIONS: expected nonnegative integer")?;
    }
    env_override(&mut config.peer_listen, &props::PEER_LISTEN)?;
    env_override(&mut config.seed_store_bytes, &props::STORE_SEED_MAX_BYTES)?;
    env_override(
        &mut config.seed_retention_secs,
        &props::STORE_SEED_RETENTION_SECS,
    )?;
    if let Some(v) = strict_env(props::STORE_CACHE_TYPE.env)? {
        config.cache_type = match v.as_str() {
            "memory" => CacheType::Memory,
            "disk" => CacheType::Disk,
            other => return Err(format!("invalid OUTPACE_CACHE_TYPE: {other}").into()),
        };
    }
    if let Some(v) = config_env::var_os(props::STORE_CACHE_DIR.env) {
        config.cache_dir = v.into();
    } else {
        // `Config::default()` derived its cache dir from the default data dir; re-derive it
        // now that `OUTPACE_DATA_DIR` may have selected a different root.
        config.cache_dir = config.data_dir.join("cache");
    }
    env_override(
        &mut config.vod_disk_reserve_bytes,
        &props::STORE_VOD_DISK_RESERVE_BYTES,
    )?;
    if let Some(v) = parse_env(&props::STREAM_PREFETCH_PIECES)? {
        config.prefetch_pieces = Some(v);
    }
    bool_env_override(&mut config.skip_repeats, &props::STREAM_SKIP_REPEATS)?;
    env_override(
        &mut config.startup_buffer.target_ms,
        &props::STREAM_PREBUFFER_DURATION_MS,
    )?;
    env_override(
        &mut config.startup_buffer.max_bytes,
        &props::STREAM_PREBUFFER_MAX_BYTES,
    )?;
    env_override(
        &mut config.startup_buffer.timeout_ms,
        &props::STREAM_PREBUFFER_TIMEOUT_MS,
    )?;
    if let Some(n) = parse_env::<usize>(&props::STREAM_SESSION_BUFFER)? {
        validate_session_buffer(n)?;
        config.session_buffer = n;
    }
    env_override(
        &mut config.live_recovery.request_timeout_ms,
        &props::STREAM_RECOVERY_REQUEST_TIMEOUT_MS,
    )?;
    env_override(
        &mut config.live_recovery.stale_upstream_timeout_ms,
        &props::STREAM_RECOVERY_STALE_UPSTREAM_TIMEOUT_MS,
    )?;
    env_override(
        &mut config.live_recovery.request_check_interval_ms,
        &props::STREAM_RECOVERY_REQUEST_CHECK_INTERVAL_MS,
    )?;
    env_override(
        &mut config.live_recovery.max_active_upstreams,
        &props::STREAM_RECOVERY_MAX_ACTIVE_UPSTREAMS,
    )?;
    env_override(
        &mut config.live_recovery.max_parallel_connect,
        &props::STREAM_RECOVERY_MAX_PARALLEL_CONNECT,
    )?;
    env_override(
        &mut config.live_recovery.max_piece_advance,
        &props::STREAM_RECOVERY_MAX_PIECE_ADVANCE,
    )?;
    env_override(
        &mut config.live_recovery.max_reasm_pieces_ahead,
        &props::STREAM_RECOVERY_MAX_REASM_PIECES_AHEAD,
    )?;
    bool_env_override(
        &mut config.live_audio_normalize,
        &props::STREAM_AUDIO_LIVE_NORMALIZE,
    )?;
    bool_env_override(
        &mut config.hls_audio.normalize,
        &props::STREAM_AUDIO_HLS_NORMALIZE,
    )?;
    if let Some(v) = config_env::var_os(props::STREAM_AUDIO_FFMPEG_PATH.env) {
        config.hls_audio.ffmpeg_path = v.into();
    }
    env_override(
        &mut config.hls.segment_packets,
        &props::STREAM_HLS_SEGMENT_PACKETS,
    )?;
    env_override(
        &mut config.hls.window_segments,
        &props::STREAM_HLS_WINDOW_SEGMENTS,
    )?;
    env_override(
        &mut config.hls.segment_duration_ms,
        &props::STREAM_HLS_SEGMENT_DURATION_MS,
    )?;
    env_override(
        &mut config.hls.startup_segments,
        &props::STREAM_HLS_STARTUP_SEGMENTS,
    )?;
    env_override(
        &mut config.hls.startup_timeout_ms,
        &props::STREAM_HLS_STARTUP_TIMEOUT_MS,
    )?;
    env_override(
        &mut config.hls_history.max_seconds,
        &props::STREAM_HLS_HISTORY_MAX_SECONDS,
    )?;
    env_override(
        &mut config.hls_history.max_bytes,
        &props::STREAM_HLS_HISTORY_MAX_BYTES,
    )?;
    env_override(
        &mut config.hls_history.global_max_bytes,
        &props::STREAM_HLS_HISTORY_TOTAL_BYTES,
    )?;
    env_override(&mut config.max_unchoked, &props::PEER_INBOUND_MAX_UNCHOKED)?;
    env_override(
        &mut config.max_inbound_peers,
        &props::PEER_INBOUND_MAX_CONNECTIONS,
    )?;
    apply_inbound_per_stream_env(
        &mut config,
        config_env::var(props::PEER_INBOUND_MAX_PER_STREAM.env),
    )?;
    env_override(&mut config.seed_ttl_secs, &props::STORE_SEED_TTL_SECS)?;
    bool_env_override(&mut config.enable_seeding, &props::PEER_SEEDING_ENABLED)?;
    // Read once: the proxy and private-network checks below need the explicit setting, not
    // just the resolved value.
    let enable_inbound_env = bool_from_env(props::PEER_INBOUND_ENABLED.env)?;
    if let Some(v) = enable_inbound_env {
        config.enable_inbound = v;
    }
    bool_env_override(&mut config.adopt_inbound, &props::PEER_INBOUND_ADOPT)?;
    let enable_port_mapping_env = bool_from_env(props::PEER_PORT_MAPPING_ENABLED.env)?;
    if let Some(v) = enable_port_mapping_env {
        config.enable_port_mapping = v;
    }
    env_override(
        &mut config.port_map_backend,
        &props::PEER_PORT_MAPPING_BACKEND,
    )?;
    if let Some(v) = parse_env(&props::PEER_PORT_MAPPING_EXTERNAL_PORT)? {
        config.port_map_external_port = Some(v);
    }
    if let Some(v) = bool_from_env(props::COMPAT_ENABLED.env)? {
        config.experimental_ace_compat = v;
    } else if let Some(v) = bool_from_env(props::COMPAT_ENABLED.aliases[0])? {
        config.experimental_ace_compat = v;
    }
    env_override(
        &mut config.ace_ts_startup_timeout_ms,
        &props::COMPAT_TS_STARTUP_TIMEOUT_MS,
    )?;
    if config.ace_ts_startup_timeout_ms > 600_000 {
        return Err("OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS must be between 0 and 600000".into());
    }
    config.acestream_services = crate::acestream_search::SearchSettings {
        enabled: bool_from_env(props::COMPAT_SEARCH_ENABLED.env)?.unwrap_or(false),
    };
    bool_env_override(
        &mut config.bep9_content_id_fallback,
        &props::DISCOVERY_BEP9_CONTENT_ID_FALLBACK,
    )?;
    if let Some(v) = utf8_env(props::DISCOVERY_DESCRIPTOR_FALLBACK_ENTRIES.env, || {
        "OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES must be valid UTF-8"
    })? {
        config.descriptor_fallback_entries = v.parse().map_err(|_| {
            format!("OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES must be an integer from 0 to {MAX_DESCRIPTOR_FALLBACK_ENTRIES}")
        })?;
        validate_descriptor_fallback_entries(config.descriptor_fallback_entries)?;
    }
    bool_env_override(
        &mut config.broadcast_catalog_register,
        &props::BROADCAST_CATALOG_REGISTER,
    )?;
    bool_env_override(&mut config.broadcast_key_names, &props::BROADCAST_KEY_NAMES)?;
    bool_env_override(&mut config.managed_hls, &props::STREAM_ORIGIN_HLS_MANAGED)?;
    bool_env_override(&mut config.hls_as_ts, &props::STREAM_ORIGIN_HLS_AS_TS)?;
    bool_env_override(&mut config.metrics, &props::DIAGNOSTICS_METRICS_ENABLED)?;
    bool_env_override(&mut config.enable_cast, &props::CAST_ENABLED)?;
    config.proxy = crate::outbound_proxy::settings_from_env()?;
    config.catalog_hosts =
        catalog_hosts_from_env(config_env::var(props::DISCOVERY_CATALOG_HOSTS.env))?;
    config.resolvers =
        crate::resolvers::ResolverSettings::from_env()?.with_imported(&config.data_dir)?;
    config.relay = crate::relay::RelaySettings::from_env()?;
    crate::outbound_proxy::normalize_proxy_env(
        &mut config,
        enable_inbound_env,
        enable_port_mapping_env,
    )?;
    // Preserve presence: explicit public-network settings conflict, implicit defaults normalize.
    let private_peers = optional_private_env(props::PRIVATE_PEERS.env)?;
    let private_descriptors = optional_private_env(props::PRIVATE_DESCRIPTORS.env)?;
    crate::private_network::apply_private_env(
        &mut config,
        private_peers.as_deref(),
        private_descriptors.as_deref(),
        enable_inbound_env,
        enable_port_mapping_env,
        config_env::var_os(props::DISCOVERY_TRACKERS.env).is_some(),
    )?;
    if config.peer_policy.is_private() {
        if let Some(raw) = optional_private_env(props::DISCOVERY_BOOTSTRAP_PEERS.env)?
            .filter(|raw| !raw.is_empty())
        {
            let bootstrap = ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some(&raw))
                .map_err(|_| {
                    crate::private_network::PrivateConfigError(
                        "private_mode_invalid_bootstrap_peers",
                    )
                })?;
            crate::private_network::validate_private_config(&config, &bootstrap.endpoints())?;
        }
    }
    config
        .acestream_services
        .validate(config.peer_policy.is_private())?;
    config.acestream_identity = crate::engine_identity::settings_from_env()?;
    config.live_recovery.validate()?;
    config.startup_buffer.validate()?;
    config.hls.validate()?;
    config.hls_history.validate()?;
    config.normalization_config().validate()?;
    validate_cache_budget(&config)?;
    config.support_sources.validate(&config)?;
    Ok(config)
}

/// `OUTPACE_CATALOG_HOSTS`: unset keeps the built-in hosts. Diagnostics never echo the value.
fn catalog_hosts_from_env(
    raw: Result<String, std::env::VarError>,
) -> Result<ace_swarm::catalog_hosts::CatalogHosts, Box<dyn std::error::Error>> {
    match utf8_value(raw, || "OUTPACE_CATALOG_HOSTS must be valid UTF-8")? {
        Some(raw) => ace_swarm::catalog_hosts::CatalogHosts::parse(&raw)
            .map_err(|error| format!("OUTPACE_CATALOG_HOSTS {error}").into()),
        None => Ok(Default::default()),
    }
}

fn optional_private_env(name: &'static str) -> Result<Option<String>, Box<dyn std::error::Error>> {
    Ok(utf8_env(name, || "invalid private network setting")?)
}

fn apply_broadcast_options_env(
    config: &mut Config,
    raw: Result<String, std::env::VarError>,
) -> Result<(), BroadcastOptionsError> {
    config.broadcast_options =
        parse_broadcast_options(utf8_value(raw, || BroadcastOptionsError)?.as_deref())?;
    Ok(())
}

fn apply_inbound_per_stream_env(
    config: &mut Config,
    raw: Result<String, std::env::VarError>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(value) = utf8_value(raw, || "OUTPACE_MAX_INBOUND_PER_STREAM must be valid UTF-8")? {
        config.max_inbound_per_stream = value.parse::<usize>().map_err(|_| {
            "OUTPACE_MAX_INBOUND_PER_STREAM must be an unsigned integer fitting usize"
        })?;
    }
    Ok(())
}

/// The inbound limits of `config`.
pub(crate) fn inbound_policy_from_config(config: &Config) -> ace_swarm::listen::InboundPolicy {
    ace_swarm::listen::InboundPolicy {
        max_inbound: config.max_inbound_peers,
        max_per_stream: config.max_inbound_per_stream,
        max_unchoked: config.max_unchoked,
    }
}

/// Construct the actual listener domain once, including canonical admission capacity. Its
/// limits are the registry's, which `PATCH /properties` changes in place.
fn inbound_admission_from_config(
    registry: &ace_swarm::listen::SeedRegistry,
    config: &Config,
) -> ace_swarm::listen::InboundAdmission {
    registry.admission(inbound_policy_from_config(config))
}

fn validate_descriptor_fallback_entries(entries: usize) -> Result<(), Box<dyn std::error::Error>> {
    if entries > MAX_DESCRIPTOR_FALLBACK_ENTRIES {
        return Err(format!(
            "OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES must be at most {MAX_DESCRIPTOR_FALLBACK_ENTRIES}"
        )
        .into());
    }
    Ok(())
}

/// A strictly read variable: unset is `None`, a non-UTF-8 value is the caller's error.
///
/// Policy (#674): path-valued `OUTPACE_*` variables are read with `var_os` and accept any
/// bytes; every other `OUTPACE_*` variable rejects a non-UTF-8 value with an error naming it.
fn utf8_env<E>(name: &str, non_unicode: impl FnOnce() -> E) -> Result<Option<String>, E> {
    utf8_value(config_env::var(name), non_unicode)
}

/// [`utf8_env`] with the standard `"{name} must be valid UTF-8"` error.
pub(crate) fn strict_env(name: &str) -> Result<Option<String>, String> {
    utf8_env(name, || format!("{name} must be valid UTF-8"))
}

/// [`utf8_env`] over an already read value, for helpers that take the lookup result.
fn utf8_value<E>(
    raw: Result<String, std::env::VarError>,
    non_unicode: impl FnOnce() -> E,
) -> Result<Option<String>, E> {
    match raw {
        Ok(raw) => Ok(Some(raw)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(non_unicode()),
    }
}

/// Parse a property's variable with [`FromStr`](std::str::FromStr). Unset reads as absent, a
/// non-UTF-8 value is rejected naming the variable (see [`strict_env`]), and a parse failure
/// returns the parser's error prefixed with the variable unless it already names it.
fn parse_env<T>(prop: &Prop) -> Result<Option<T>, Box<dyn std::error::Error>>
where
    T: std::str::FromStr,
    T::Err: Into<Box<dyn std::error::Error>>,
{
    match strict_env(prop.env)? {
        Some(raw) => raw.parse::<T>().map(Some).map_err(|error| {
            let error: Box<dyn std::error::Error> = error.into();
            if error.to_string().contains(prop.env) {
                error
            } else {
                format!("{}: {error}", prop.env).into()
            }
        }),
        None => Ok(None),
    }
}

/// Overwrite `slot` when [`parse_env`] finds a value.
fn env_override<T>(slot: &mut T, prop: &Prop) -> Result<(), Box<dyn std::error::Error>>
where
    T: std::str::FromStr,
    T::Err: Into<Box<dyn std::error::Error>>,
{
    if let Some(value) = parse_env(prop)? {
        *slot = value;
    }
    Ok(())
}

/// `stream.session_buffer` bounds. A session allocates every slot of its channel when it starts,
/// and tokio panics on a capacity it cannot hold, so the depth has a ceiling.
fn validate_session_buffer(depth: usize) -> Result<(), String> {
    use crate::config::MAX_SESSION_BUFFER;
    if !(1..=MAX_SESSION_BUFFER).contains(&depth) {
        return Err(format!(
            "OUTPACE_SESSION_BUFFER must be >= 1 and <= {MAX_SESSION_BUFFER}"
        ));
    }
    Ok(())
}

/// Overwrite `slot` when [`bool_from_env`] finds a value for the property's variable.
fn bool_env_override(slot: &mut bool, prop: &Prop) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(value) = bool_from_env(prop.env)? {
        *slot = value;
    }
    Ok(())
}

pub(crate) fn bool_from_env(name: &str) -> Result<Option<bool>, Box<dyn std::error::Error>> {
    let value = match config_env::var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(format!("{name} must be valid UTF-8 and one of: 1, true, 0, false").into());
        }
    };
    match value.as_str() {
        "1" | "true" => Ok(Some(true)),
        "0" | "false" => Ok(Some(false)),
        _ => Err(format!("invalid {name}: {value:?}; expected one of: 1, true, 0, false").into()),
    }
}

/// Marker that `OUTPACE_CACHE_DIR` is a dedicated Outpace disk cache and may be wiped at startup.
const DISK_CACHE_SENTINEL: &str = ".outpace-cache";

// Resolve existing ancestors without creating a directory. Missing suffixes can be
// projected lexically; existing symlinks must be resolved before processing `..`.
fn projected_directory(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    use std::path::Component;
    if path.as_os_str().is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty cache directory",
        ));
    }
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut resolved = std::path::PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => continue,
            Component::ParentDir => {
                resolved.pop();
            }
            other => resolved.push(other.as_os_str()),
        }
        match std::fs::canonicalize(&resolved) {
            Ok(path) => {
                if !std::fs::metadata(&path)?.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::NotADirectory,
                        "invalid cache directory",
                    ));
                }
                resolved = path;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                match std::fs::symlink_metadata(&resolved) {
                    Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => {}
                    _ => return Err(error), // Includes dangling symlinks.
                }
            }
            Err(error) => return Err(error),
        }
    }
    match std::fs::metadata(&resolved) {
        Ok(metadata) if !metadata.is_dir() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotADirectory,
                "invalid cache directory",
            ))
        }
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    Ok(resolved)
}

fn preflight_disk_cache_paths(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    if config.cache_type != CacheType::Disk {
        return Ok(());
    }
    let cache = projected_directory(&config.cache_dir)?;
    let data = projected_directory(&config.data_dir)?;
    if data.starts_with(&cache) {
        return Err("OUTPACE_CACHE_DIR must not equal or contain OUTPACE_DATA_DIR".into());
    }
    if cache.starts_with(data.join(crate::config::DESCRIPTOR_FALLBACK_SUBDIR)) {
        return Err(
            "OUTPACE_CACHE_DIR must not be inside the descriptor store <OUTPACE_DATA_DIR>/descriptors"
                .into(),
        );
    }
    if cache.starts_with(crate::relay::cache_dir(&data)) {
        return Err(
            "OUTPACE_CACHE_DIR must not be inside the resolver relay's cache <OUTPACE_DATA_DIR>/resolver-relay"
                .into(),
        );
    }
    ensure_disk_cache_is_dedicated(&cache)
}

/// Create and resolve the disk/data roots before any persistent state is loaded or cache cleanup
/// runs. Validation and later deletion must use this exact canonical cache path: lexically
/// collapsing `..` first is unsafe because `symlink/..` is resolved by the filesystem relative to
/// the symlink target, not its lexical parent.
///
/// A cache nested under the data directory is safe and remains the documented default. A cache
/// equal to or containing the data directory is rejected because startup wipes the cache root.
fn prepare_disk_cache_paths(config: &mut Config) -> Result<(), Box<dyn std::error::Error>> {
    if config.cache_type != CacheType::Disk {
        return Ok(());
    }

    // Directory creation is non-destructive and lets canonicalize apply the same symlink/`..`
    // semantics that remove_dir_all will use. Do this before identity creation so a rejected
    // relationship cannot overwrite or delete persistent state.
    std::fs::create_dir_all(&config.cache_dir).map_err(|e| {
        format!(
            "cannot create OUTPACE_CACHE_DIR {}: {e}",
            config.cache_dir.display()
        )
    })?;
    std::fs::create_dir_all(&config.data_dir).map_err(|e| {
        format!(
            "cannot create OUTPACE_DATA_DIR {}: {e}",
            config.data_dir.display()
        )
    })?;

    let cache_dir = config.cache_dir.canonicalize()?;
    let data_dir = config.data_dir.canonicalize()?;
    if data_dir.starts_with(&cache_dir) {
        return Err(format!(
            "OUTPACE_CACHE_DIR {} must not equal or contain OUTPACE_DATA_DIR {}; use a cache directory nested inside the data directory or a separate path",
            config.cache_dir.display(),
            config.data_dir.display()
        )
        .into());
    }
    // The wiped cache must not swallow the descriptor fallback store either (#562).
    let descriptors = data_dir.join(crate::config::DESCRIPTOR_FALLBACK_SUBDIR);
    if cache_dir.starts_with(&descriptors) {
        return Err(format!(
            "OUTPACE_CACHE_DIR {} must not be inside {}, which keeps last-known-good descriptors",
            config.cache_dir.display(),
            descriptors.display()
        )
        .into());
    }
    // Nor the resolver relay's saved answers (#614).
    let relay = crate::relay::cache_dir(&data_dir);
    if cache_dir.starts_with(&relay) {
        return Err(format!(
            "OUTPACE_CACHE_DIR {} must not be inside {}, which keeps the resolver relay's answers",
            config.cache_dir.display(),
            relay.display()
        )
        .into());
    }
    config.cache_dir = cache_dir;
    config.data_dir = data_dir;
    Ok(())
}

/// Startup wipe is safe only for a dedicated cache: an empty directory (first run) or one that
/// already contains a regular [`DISK_CACHE_SENTINEL`] file. An operator path such as `/tmp` or
/// a home directory is not dedicated merely because it is not an ancestor of `data_dir`.
fn ensure_disk_cache_is_dedicated(
    cache_dir: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    if !cache_dir.exists() {
        return Ok(());
    }
    let sentinel = cache_dir.join(DISK_CACHE_SENTINEL);
    // A symlink to an unrelated file is not a marker owned by this cache directory.
    if std::fs::symlink_metadata(sentinel).is_ok_and(|metadata| metadata.file_type().is_file()) {
        return Ok(());
    }
    let mut entries = std::fs::read_dir(cache_dir).map_err(|e| {
        format!(
            "cannot inspect OUTPACE_CACHE_DIR {}: {e}",
            cache_dir.display()
        )
    })?;
    if entries.next().is_none() {
        return Ok(());
    }
    Err(format!(
        "OUTPACE_CACHE_DIR {} is not a dedicated Outpace cache (missing regular {DISK_CACHE_SENTINEL} file); refusing to wipe it. Use an empty directory or create a regular {DISK_CACHE_SENTINEL} file only if all contents may be deleted",
        cache_dir.display()
    )
    .into())
}

fn mark_disk_cache_dir(cache_dir: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    std::fs::write(cache_dir.join(DISK_CACHE_SENTINEL), b"outpace disk cache\n").map_err(|e| {
        format!(
            "cannot mark OUTPACE_CACHE_DIR {} as a dedicated cache: {e}",
            cache_dir.display()
        )
        .into()
    })
}

/// Reject an in-memory retention budget that leaves insufficient target-relative address space
/// for allocator overhead, store indexes, runtime buffers, and other active sessions. Disk cache
/// accounting remains `u64` and is not constrained by the process's maximum object size.
fn validate_cache_budget(config: &Config) -> Result<(), String> {
    validate_cache_budget_for_object_limit(config, isize::MAX as u64)
}

fn validate_cache_budget_for_object_limit(
    config: &Config,
    max_object_bytes: u64,
) -> Result<(), String> {
    let safe_limit = safe_in_memory_pool_limit(max_object_bytes);
    if config.cache_type == CacheType::Memory && config.seed_store_bytes > safe_limit {
        return Err(format!(
            "OUTPACE_SEED_STORE_BYTES={} exceeds this target's conservative {}-byte memory-cache limit; reduce it or set OUTPACE_CACHE_TYPE=disk",
            config.seed_store_bytes, safe_limit
        ));
    }
    Ok(())
}

pub fn bootstrap_peers_from_env() -> Vec<SocketAddrV4> {
    // OUTPACE_ACE_PEERS=ip:port,ip:port — bootstrap peers for the proven live path
    // until DHT / ut_metadata discovery is wired.
    config_env::var(props::DISCOVERY_BOOTSTRAP_PEERS.env)
        .unwrap_or_default()
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect()
}

/// Resolve the tracker list minted into broadcast descriptors and used for broadcast
/// self-announce. `OUTPACE_TRACKERS` — comma-separated `scheme://…` (typically
/// `udp://host:port/announce`) URLs — FULLY REPLACES `DEFAULT_BROADCAST_TRACKERS` when set
/// (non-empty after trimming); unset or blank leaves the public default in place so behavior is
/// byte-identical to before.
///
/// Per-entry handling (see `classify_tracker_entry`):
/// - No `scheme://` prefix: obviously unusable — a broadcast pointed only at such entries would
///   be undiscoverable — so it is dropped with a warning rather than minted into a broken
///   descriptor. Ditto entries longer than the announce path's
///   [`ace_swarm::discover::MAX_TRACKER_URL_LEN`], which its resolver would skip anyway.
/// - Well-formed but not lowercase `udp://` (e.g. `http://…`, `ws://…`, `UDP://…`): KEPT —
///   other consumers of the minted descriptor may use it — but outpace's own self-announce
///   resolver (`ace_swarm::discover::resolve_trackers`) only strips a literal lowercase
///   `udp://` prefix, so outpace itself will never announce there; a warning says so.
/// - The kept list is clamped to [`ace_swarm::discover::MAX_TRACKERS`] with a warning — the
///   same cap the announce path applies.
///
/// If *every* override entry is dropped the result is empty (DHT-only discovery); we deliberately
/// do NOT reinstate the public default in that case, since the operator explicitly opted out of
/// it and silently re-announcing on a public tracker would defeat the point of the override.
pub fn broadcast_trackers_from_env() -> Vec<String> {
    use ace_swarm::discover::{MAX_TRACKERS, MAX_TRACKER_URL_LEN};
    let raw = config_env::var(props::DISCOVERY_TRACKERS.env).unwrap_or_default();
    if raw.trim().is_empty() {
        return DEFAULT_BROADCAST_TRACKERS
            .iter()
            .map(|s| s.to_string())
            .collect();
    }
    let mut out = Vec::new();
    for s in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        match classify_tracker_entry(s) {
            TrackerEntryClass::Udp => out.push(s.to_string()),
            TrackerEntryClass::NonUdpScheme => {
                crate::alog!(
                    "[broadcast] WARNING: OUTPACE_TRACKERS entry {s:?} is not a lowercase udp:// URL; outpace only self-announces to udp:// trackers, so this entry is minted into broadcast descriptors for other clients only"
                );
                out.push(s.to_string());
            }
            TrackerEntryClass::TooLong => {
                crate::alog!(
                    "[broadcast] WARNING: ignoring over-long OUTPACE_TRACKERS entry ({} bytes > {MAX_TRACKER_URL_LEN} max); the announce path would skip it anyway",
                    s.len()
                );
            }
            TrackerEntryClass::Malformed => {
                crate::alog!(
                    "[broadcast] WARNING: ignoring malformed OUTPACE_TRACKERS entry {s:?} (no scheme:// prefix); it will not be minted into broadcast descriptors"
                );
            }
        }
    }
    if out.len() > MAX_TRACKERS {
        crate::alog!(
            "[broadcast] WARNING: OUTPACE_TRACKERS has {} usable entries; keeping only the first {MAX_TRACKERS} (the announce path's cap)",
            out.len()
        );
        out.truncate(MAX_TRACKERS);
    }
    out
}

/// How one `OUTPACE_TRACKERS` entry is treated. Pure classification (no logging) so the warn
/// branches of [`broadcast_trackers_from_env`] are unit-testable without capturing stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackerEntryClass {
    /// Lowercase `udp://…` — minted into descriptors AND self-announced by outpace.
    Udp,
    /// Well-formed `scheme://rest` but not lowercase `udp://` (e.g. `http://`, `ws://`,
    /// `UDP://`). Kept in the minted descriptor for other clients, but never self-announced:
    /// `ace_swarm::discover::resolve_trackers` only strips a literal lowercase `udp://` prefix.
    NonUdpScheme,
    /// Longer than [`ace_swarm::discover::MAX_TRACKER_URL_LEN`]; the announce path skips such
    /// entries, so minting them would be dead weight — dropped.
    TooLong,
    /// No `scheme://` prefix — obviously unusable, dropped. This is only a minimal sanity
    /// check, not a full URL validator.
    Malformed,
}

fn classify_tracker_entry(s: &str) -> TrackerEntryClass {
    if s.len() > ace_swarm::discover::MAX_TRACKER_URL_LEN {
        return TrackerEntryClass::TooLong;
    }
    match s.split_once("://") {
        Some((scheme, rest)) if !scheme.is_empty() && !rest.is_empty() => {
            if scheme == "udp" {
                TrackerEntryClass::Udp
            } else {
                TrackerEntryClass::NonUdpScheme
            }
        }
        _ => TrackerEntryClass::Malformed,
    }
}

pub fn broadcast_ingest_urls(
    http_bind: SocketAddr,
    rtmp_bind: SocketAddr,
    public_host: Option<String>,
    name: &str,
) -> BroadcastIngestUrls {
    let public_host = public_host.as_deref();
    let raw_host = public_host
        .map(url_host)
        .unwrap_or_else(|| url_host_from_ip(http_bind.ip()));
    let rtmp_host = public_host
        .map(url_host)
        .unwrap_or_else(|| url_host_from_ip(rtmp_bind.ip()));
    BroadcastIngestUrls {
        raw: format!(
            "http://{}:{}/broadcast/{}",
            raw_host,
            http_bind.port(),
            name
        ),
        rtmp: format!("rtmp://{}:{}/live/{}", rtmp_host, rtmp_bind.port(), name),
    }
}

fn url_host(host: &str) -> String {
    host.parse()
        .map(url_host_from_ip)
        .unwrap_or_else(|_| host.to_string())
}

fn url_host_from_ip(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(ip) => ip.to_string(),
        IpAddr::V6(ip) => format!("[{ip}]"),
    }
}

#[cfg(test)]
fn ace_provider_from_config(provider: AceProvider, config: &Config) -> AceProvider {
    let resolvers = Arc::new(crate::resolvers::Resolvers::new(&config.resolvers));
    resolvers.log_configuration();
    let policy = crate::session_policy::SessionPolicy::from_config(config, None).fixed();
    ace_provider_with_resolvers(provider, config, resolvers, policy)
}

/// [`ace_provider_from_config`] with resolvers the relay (#614) shares: one down-memory, cache
/// and replay memory per resolver for playback and relaying alike.
/// New sessions read prefetch, repeat skipping, startup buffering and live recovery from `policy`.
fn ace_provider_with_resolvers(
    provider: AceProvider,
    config: &Config,
    resolvers: Arc<crate::resolvers::Resolvers>,
    policy: crate::session_policy::SessionPolicyRx,
) -> AceProvider {
    provider
        .with_resolvers(resolvers)
        .with_bep9_content_id_fallback(config.bep9_content_id_fallback)
        .with_descriptor_fallback(
            config.descriptor_fallback_dir(),
            config.descriptor_fallback_entries,
        )
        .with_session_policy(policy)
}

/// Install the process-wide discovery and diagnostics settings `config` changes from the
/// library defaults, before any lookup: the catalog hosts (never in private mode, which
/// contacts no catalog), the tracker and transport-fetch opt-ins and detailed seeding logs. A
/// setting left at its default is not written, so a fresh process starts from the library
/// defaults and an embedder's own setting is kept. Each field of `config` then holds what the
/// process uses, inherited settings included, so the property store reports them and moves
/// from them. `PATCH /properties` replaces them later through [`publish_process_policy`].
pub(crate) fn install_process_policy(config: &mut Config) {
    if !config.peer_policy.is_private() {
        if !config.catalog_hosts.is_built_in() {
            ace_swarm::catalog_hosts::install(&config.catalog_hosts);
        }
        config.catalog_hosts = ace_swarm::catalog_hosts::current();
    }
    if config.tracker_allow_non_global {
        ace_swarm::discover::set_tracker_allow_non_global(true);
    }
    config.tracker_allow_non_global =
        ace_swarm::discover::TrackerPolicy::current().allow_non_global;
    if config.transport_allow_non_global {
        ace_swarm::resolve::set_transport_allow_non_global(true);
    }
    config.transport_allow_non_global = ace_swarm::resolve::allow_non_global_transport();
    if config.seed_debug {
        ace_swarm::seed::set_seed_debug(true);
    }
    config.seed_debug = ace_swarm::seed::seed_debug();
}

/// Move the process-wide settings of [`install_process_policy`] from `previous` to `config`,
/// writing only those that changed: every later announce, transport fetch and catalog lookup,
/// and every seeding session that starts afterwards, uses them.
pub(crate) fn publish_process_policy(previous: &Config, config: &Config) {
    if previous.catalog_hosts != config.catalog_hosts && !config.peer_policy.is_private() {
        ace_swarm::catalog_hosts::install(&config.catalog_hosts);
    }
    if previous.tracker_allow_non_global != config.tracker_allow_non_global {
        ace_swarm::discover::set_tracker_allow_non_global(config.tracker_allow_non_global);
    }
    if previous.transport_allow_non_global != config.transport_allow_non_global {
        ace_swarm::resolve::set_transport_allow_non_global(config.transport_allow_non_global);
    }
    if previous.seed_debug != config.seed_debug {
        ace_swarm::seed::set_seed_debug(config.seed_debug);
    }
}

/// The checks [`build_runtime`] runs on a [`Config`] that read a property `PATCH /properties`
/// applies to the running engine, against the rest of that `Config`. The property store runs
/// them on the configuration it would publish, so a change the running `Config` (an
/// embedder's included) could not start with is held instead of applied.
pub(crate) fn validate_live_fields(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    config
        .acestream_services
        .validate(config.peer_policy.is_private())?;
    // The session scope's cross-field rules, which a value set without any layer (an
    // embedder's `Config`) takes part in too.
    validate_session_buffer(config.session_buffer)?;
    config.startup_buffer.validate()?;
    config.live_recovery.validate()?;
    config.hls.validate()?;
    config.hls_history.validate()?;
    config.normalization_config().validate()?;
    crate::broadcast::validate_key_labels(config)?;
    validate_cache_budget(config)?;
    crate::broadcast::validate_store_fits_profiles(config)?;
    Ok(())
}

/// The checks [`build_runtime`] runs on a whole [`Config`] that read a property a reload
/// applies, besides [`validate_live_fields`] and what the units check themselves. The property store runs them on the configuration
/// a unit would reload to, so one the running `Config` could not start with is held. The SRT
/// settings are left to their unit, which reads the passphrase file: another unit's reload must
/// not depend on it.
pub(crate) fn validate_unit_fields(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    validate_live_fields(config)?;
    config.support_sources.validate(config)?;
    crate::private_network::validate_private_config(config, &[])?;
    crate::outbound_proxy::validate_proxy_config(config)?;
    if let Some(relay) = &config.relay {
        relay.validate()?;
    }
    Ok(())
}

pub async fn build_runtime(
    mut config: Config,
    bootstrap_peers: Vec<SocketAddrV4>,
) -> Result<EngineRuntime, Box<dyn std::error::Error>> {
    validate_live_fields(&config)?;
    crate::engine_identity::validate(&config.acestream_identity)?;
    let srt_config = config.srt.prepare(cfg!(feature = "srt"))?;
    config.support_sources.validate(&config)?;
    crate::private_network::validate_private_config(&config, &bootstrap_peers)?;
    crate::outbound_proxy::validate_proxy_config(&config)?;
    // Validate the complete ordered map before normalizer, filesystem, identity, or
    // runtime side effects, including when Config was constructed directly in Rust.
    let source_policy = FetchPolicy {
        allow_non_global: config.allow_non_global_broadcast_source,
    };
    let source_configs = validate_source_map(&config.broadcast_sources, source_policy)?;
    validate_broadcast_options(&config.broadcast_options)?;
    validate_descriptor_fallback_entries(config.descriptor_fallback_entries)?;
    if let Some(relay) = &config.relay {
        relay.validate()?;
    }
    let local_descriptors = config.private_descriptors.load()?;
    preflight_broadcasts(&config)?;
    preflight_disk_cache_paths(&config)?;
    let normalizer = crate::hls_audio::preflight(&config.normalization_config()).await?;

    // This must precede identity creation and, critically, the disk cache's remove_dir_all.
    // `build_runtime` is the single validation boundary for both env-derived Config and direct
    // library/test callers, and it runs before any destructive operation.
    prepare_disk_cache_paths(&mut config)?;
    let identity = Arc::new(load_or_create_identity(&config.data_dir)?);
    // Signed handshakes advertise the port we actually listen on (`p`), or 0 when inbound is off.
    ace_swarm::engine_profile::set_listen_port(if config.enable_inbound {
        config.peer_listen.port()
    } else {
        0
    });
    crate::engine_identity::apply(&config)?;
    // Before any provider, listener or announcer opens a socket.
    ace_swarm::proxy::install(&config.proxy);
    install_process_policy(&mut config);

    // Fail fast on a misconfigured disk cache, and start from a clean slate: wipe the cache root
    // so per-infohash dirs orphaned by a hard crash (no `Drop` ran) don't survive a restart. The
    // cache is ephemeral (piece data goes stale; broadcasts rebuild theirs from live ingest), so
    // wiping a dedicated cache is safe. An unmarked operator path is not wiped. The recent peer
    // hints are put back: they expire on their own and shorten the first start after a restart.
    if config.cache_type == CacheType::Disk {
        let mut hints = None;
        if config.cache_dir.exists() {
            ensure_disk_cache_is_dedicated(&config.cache_dir)?;
            // Private peer mode keeps no hints, not even those of an earlier public run.
            if !config.peer_policy.is_private() {
                hints = ace_swarm::live_session::saved_hints(&config.cache_dir);
            }
            std::fs::remove_dir_all(&config.cache_dir).map_err(|e| {
                format!(
                    "cannot clear OUTPACE_CACHE_DIR {}: {e}",
                    config.cache_dir.display()
                )
            })?;
        }
        std::fs::create_dir_all(&config.cache_dir).map_err(|e| {
            format!(
                "cannot create OUTPACE_CACHE_DIR {}: {e}",
                config.cache_dir.display()
            )
        })?;
        mark_disk_cache_dir(&config.cache_dir)?;
        if let Some(hints) = hints {
            ace_swarm::live_session::restore_hints(&config.cache_dir, &hints);
        }
    }

    // Register enabled providers. Only "ace" exists today; the registry is the path for more.
    let seed_registry = ace_swarm::listen::SeedRegistry::new();
    seed_registry.set_inbound_policy(inbound_policy_from_config(&config));
    if config.adopt_inbound {
        if config.enable_inbound {
            seed_registry.enable_inbound_adoption();
        } else {
            crate::alog!("[inbound] OUTPACE_ADOPT_INBOUND has no effect while inbound is off");
        }
    }
    // Public-reachability monitor (issue #22): only created when inbound serving is on. With
    // inbound off we can never be dialed, so nothing harvests `yourip` or counts inbound peers
    // and the whole feature is inert — no behavior change (issue #22 task 5).
    let reachability = config
        .enable_inbound
        .then(|| Arc::new(ace_swarm::reachability::ReachabilityMonitor::new()));
    let (reachability_tx, reachability_rx) = tokio::sync::watch::channel(reachability.clone());
    let mut registry = ProviderRegistry::new();
    // The single resolved external inbound endpoint. Advertise the *peer* port, never the HTTP
    // API port (issue #21); `None` when inbound serving is off (no listener to back it). Both
    // the leech/seeder self-announce and `broadcasts.inbound_peer_port` are threaded from this
    // one value so tracker + DHT + PEX advertise one identical endpoint.
    let inbound_peer_port = config.enable_inbound.then_some(config.peer_listen.port());
    let (announce_port_tx, announce_port_rx) = tokio::sync::watch::channel(inbound_peer_port);
    // Parsed once, so its warnings are logged once: minted into new broadcasts and added to
    // the content-id lookup trackers (#578). Private mode contacts no trackers.
    let process_trackers = if config.peer_policy.is_private() {
        vec![]
    } else {
        broadcast_trackers_from_env()
    };
    // Only playback (the `ace` network) and the relay ask resolvers.
    let ace = config.networks.iter().any(|n| n == "ace");
    let resolvers = Arc::new(crate::resolvers::Resolvers::new(&config.resolvers));
    if ace || config.relay.is_some() {
        resolvers.log_configuration();
    }
    let broadcast_registry = BroadcastRegistry::with_persist_and_options(
        &config.data_dir,
        config.cache_type,
        config.cache_dir.clone(),
        config.broadcast_options.clone(),
    )?;
    // The `session` scope (design 5.1): the provider, the manager and the origin relay read it
    // when they create a session, packager or lease; `PATCH /properties` publishes to it.
    let (session_policy_tx, session_policy) = tokio::sync::watch::channel(Arc::new(
        crate::session_policy::SessionPolicy::from_config(&config, normalizer),
    ));
    // Seed store bounds, the VOD reserve and the reaper TTL: shared by the provider, the
    // broadcasts and the reaper, and updated in place by `PATCH /properties`.
    let store_policy = crate::store_policy::StorePolicy::from_config(&config);
    let mut key_lookup: Option<Arc<dyn Fn() -> crate::relay::KeyLookup + Send + Sync>> = None;
    let mut playback_resolvers = None;
    let mut descriptor_fallback = None;
    if config.networks.iter().any(|n| n == "ace") {
        let provider = AceProvider::new(identity.clone(), config.peer_listen.port())
            .with_peer_policy(config.peer_policy.clone())
            .with_trackers(crate::ace_provider::content_id_lookup_trackers(
                &process_trackers,
            ))
            .with_local_descriptors(local_descriptors.clone())
            .with_bootstrap_peers(bootstrap_peers)
            .with_seed_registry(seed_registry.clone())
            .with_broadcast_registry(broadcast_registry.clone())
            .with_store_policy(store_policy.clone())
            .with_cache(config.cache_type, config.cache_dir.clone());
        let provider = ace_provider_with_resolvers(
            provider,
            &config,
            Arc::clone(&resolvers),
            session_policy.clone(),
        )
        .with_seeding_enabled(config.enable_seeding)
        .with_inbound_announce_port_receiver(announce_port_rx.clone())
        .with_reachability_receiver(reachability_rx);
        let provider = Arc::new(provider);
        playback_resolvers = Some(provider.shared_resolvers());
        descriptor_fallback = Some(provider.descriptor_fallback_store());
        let relay_provider = Arc::clone(&provider);
        key_lookup = Some(Arc::new(move || {
            crate::ace_provider::relay_key_lookup(Arc::clone(&relay_provider))
        }));
        registry.register(provider);
    }
    // Relay mode (#614): the open resolver API on its own listener, bound when serving starts.
    // Private mode never gets here with a relay (it is refused with the other private checks).
    // With the ace provider, the relay also looks `key:` names up in the DHT itself (#667).
    let relay_sources = units::RelaySources {
        playback: playback_resolvers.clone(),
        own: resolvers.clone(),
        key_lookup,
        cache_dir: crate::relay::cache_dir(&config.data_dir),
    };
    let relay = config.relay.as_ref().map(|settings| {
        units::RelaySources::build(
            settings,
            resolvers,
            relay_sources.key_lookup.as_ref().map(|lookup| lookup()),
            &relay_sources.cache_dir,
            None,
        )
    });
    let networks: Vec<String> = registry.networks().iter().map(|s| s.to_string()).collect();

    let manager = StreamManager::with_session_policy(registry, session_policy, config.max_sessions);
    manager.spawn_reaper();
    let broadcasts = BroadcastState {
        peer_policy: config.peer_policy.clone(),
        registry: broadcast_registry,
        seed_registry: seed_registry.clone(),
        // Process trackers select fresh identities only. Resumed announcements use the
        // validated transport's own list, including an empty list.
        trackers: process_trackers,
        store: store_policy.clone(),
        inbound_peer_port: announce_port_rx,
    };

    // Engine-wide traffic totals (#745) count inbound uploads from the seed registry and fold in
    // each broadcast as it is removed.
    manager.engine_traffic().attach(&broadcasts.registry);
    broadcasts
        .registry
        .set_traffic(manager.engine_traffic().clone());
    broadcasts.registry.set_source_policy(source_policy);
    // A private-mode daemon never publishes descriptors to the public catalog.
    broadcasts.registry.set_catalog_registration(
        config.broadcast_catalog_register && !config.peer_policy.is_private(),
    );
    broadcasts
        .registry
        .set_catalog_allowed(!config.peer_policy.is_private());
    crate::broadcast::configure_key_names(&broadcasts.registry, &config)?;

    // Reconstruct/reserve identities without starting announcements or readers. Serving
    // startup owns network work only after listeners are established.
    let reloaded = match broadcasts
        .registry
        .reload_persisted(
            &broadcasts.seed_registry,
            broadcasts.store_bytes(),
            &source_configs.keys().cloned().collect(),
        )
        .await
    {
        Ok(reloaded) => reloaded,
        Err(error) => {
            broadcasts.close_admissions();
            let _ = broadcasts.shutdown().await;
            manager.shutdown().await;
            return Err(Box::new(error));
        }
    };
    if !reloaded.is_empty() {
        crate::alog!(
            "[broadcast] reloaded {} persisted broadcast(s)",
            reloaded.len()
        );
    }

    // Start maintenance only once fallible construction has succeeded.
    let mut background = RuntimeTasks::default();
    // Runs even with a zero TTL (parked on the watch), so `store.seed.ttl_secs` can start it.
    background.spawn(crate::store_policy::run_seed_reaper(
        seed_registry.clone(),
        store_policy.seed_ttl(),
    ));
    Ok(EngineRuntime {
        config,
        networks,
        manager,
        seed_registry,
        broadcasts,
        reachability,
        reachability_tx,
        announce_port_tx,
        session_policy_tx,
        identity,
        source_configs,

        srt_config,
        relay,
        relay_sources,
        playback_resolvers,
        descriptor_fallback,

        background,
    })
}

pub async fn serve_http(runtime: EngineRuntime) -> Result<(), Box<dyn std::error::Error>> {
    // Registered first: until then a SIGHUP ends the process, as it does by default. One during
    // startup is a reload once the engine serves.
    let hangup = hangup::Hangup::install();
    serve_http_until_ready(runtime, shutdown_signal(), None, hangup).await
}

/// [`serve_http`] with a caller-supplied shutdown trigger instead of Ctrl+C/SIGTERM, for
/// service managers that deliver stop requests another way (the Windows SCM).
/// `ready` runs once every listener is bound and startup has succeeded, just before serving.
#[cfg(windows)]
pub async fn serve_http_with_shutdown(
    runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ready: impl FnOnce() + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    let ready: ReadyHook = Box::new(ready);
    serve_http_until_ready(runtime, shutdown, Some(ready), hangup::Hangup::none()).await
}

/// The real serving/cleanup path accepts a shutdown future, allowing controlled local
/// lifecycle tests without process-global signal/environment mutation.
#[cfg(test)]
pub(crate) async fn serve_http_until(
    runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    serve_http_until_ready(runtime, shutdown, None, hangup::Hangup::none()).await
}

type ReadyHook = Box<dyn FnOnce() + Send>;

async fn serve_http_until_ready(
    mut runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ready: Option<ReadyHook>,
    hangup: hangup::Hangup,
) -> Result<(), Box<dyn std::error::Error>> {
    let manager = runtime.manager.clone();
    let broadcasts = runtime.broadcasts.clone();
    // Owned here, outside the serving future: every startup error, HTTP exit or cancellation
    // of this future stops the listeners, their connections and maintenance.
    let mut background = std::mem::take(&mut runtime.background);
    let mut support = None;
    let mut listeners = None;
    let result = serve_http_inner(
        runtime,
        shutdown,
        ready,
        hangup,
        &mut support,
        &mut listeners,
        &mut background,
    )
    .await;
    // Retain this owner outside startup/HTTP serving: every returned error joins
    // native cleanup before registry deletion can release a producer authority.
    broadcasts.close_admissions();
    let srt_cleanup = match &listeners {
        Some(listeners) => listeners.shutdown().await,
        None => Ok(()),
    };
    let result = match (result, srt_cleanup) {
        (Ok(()), Err(error)) => Err(Box::new(error) as Box<dyn std::error::Error>),
        (result, _) => result,
    };
    background.shutdown().await;

    // Retain the service outside the serving future so every returned startup/HTTP
    // error still joins support before the shared manager is shut down.
    let support_cleanup = if let Some(service) = support {
        service.shutdown().await
    } else {
        true
    };
    let result = if result.is_ok() && !support_cleanup {
        Err(Box::new(std::io::Error::other("support cleanup failed")) as Box<dyn std::error::Error>)
    } else {
        result
    };
    broadcasts.close_admissions();
    let cleanup = broadcasts.shutdown().await;
    // Both listener/startup errors and normal HTTP draining must finish HLS cleanup.
    let manager_cleanup = manager.shutdown().await;
    if !manager_cleanup {
        crate::alog!("[runtime] stream manager cleanup failed");
    }
    match (result, cleanup) {
        (Err(error), cleanup) => {
            if let Err(cleanup) = cleanup {
                crate::alog!("[broadcast] cleanup: {}", cleanup.code());
            }
            Err(error)
        }
        (Ok(()), Err(error)) => Err(Box::new(error)),
        (Ok(()), Ok(())) if !manager_cleanup => Err(Box::new(std::io::Error::other(
            "stream manager cleanup failed",
        ))),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// Resolves when `shutdown` does, or when the SRT listener running then ends by itself, which
/// sets `failed`. `current` holds that listener's completion; a reload replaces it.
async fn supervised_srt_shutdown(
    shutdown: impl std::future::Future<Output = ()>,
    mut current: tokio::sync::watch::Receiver<Option<tokio::sync::watch::Receiver<bool>>>,
    failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    let exited = async move {
        loop {
            let completed = current.borrow_and_update().clone();
            let ended = async move {
                let Some(mut completed) = completed else {
                    return std::future::pending::<()>().await;
                };
                // A dropped sender is an end too.
                let _ = completed.wait_for(|completed| *completed).await;
            };
            tokio::select! { biased;
                changed = current.changed() => {
                    if changed.is_err() {
                        return std::future::pending::<()>().await;
                    }
                    continue;
                }
                () = ended => {}
            }
            // A reload retires the listener in `current` before it stops it, so an end that came
            // after that is expected, also when it was seen first.
            if !current.has_changed().unwrap_or(true) {
                return;
            }
        }
    };
    tokio::select! { biased;
        () = shutdown => {},
        () = exited => { failed.store(true, std::sync::atomic::Ordering::Release); },
    }
}

async fn serve_http_inner(
    runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ready: Option<ReadyHook>,
    hangup: hangup::Hangup,
    support_owner: &mut Option<Arc<crate::support::SupportService>>,
    listeners_owner: &mut Option<Arc<units::ListenerUnits>>,
    background: &mut RuntimeTasks,
) -> Result<(), Box<dyn std::error::Error>> {
    let EngineRuntime {
        config,
        networks,
        manager,
        seed_registry,
        broadcasts,
        reachability: _,
        reachability_tx,
        announce_port_tx,
        session_policy_tx,
        identity,
        source_configs,

        srt_config,
        relay,
        relay_sources,
        playback_resolvers,
        descriptor_fallback,

        background: _,
    } = runtime;
    let shutdown = Box::pin(shutdown);

    // Startup banner: plain `eprintln!` on purpose. These lines are read live by whoever
    // just ran the daemon, so they intentionally skip the `alog!` timestamp/`[tag]` prefix.
    // Operational events that fire *later* (RTMP death, shutdown) do use `alog!`; see the
    // `ace_log` crate docs before adding a line here.
    eprintln!(
        "outpace: node_id={} data_dir={}",
        hex_node_id(&identity),
        config.data_dir.display()
    );

    if let Some(count) = config.peer_policy.endpoint_count() {
        eprintln!("outpace: private peer mode ({count} allowed outbound endpoints; inbound peers and public discovery/advertising disabled)");
    }
    // The relay always applies the public-destination policy; there is no opt-out. Its
    // retained replay shares the native packagers' history configuration and budget.
    // The relay, HLS-as-TS, search and cast services always exist (none starts a task until
    // used), so `PATCH /properties` can switch them for new requests through their gates.
    let origin_hls = {
        let (history, budget) = manager.history_context();
        let relay = crate::origin_hls::OriginHls::new_with_session_policy(
            FetchPolicy::default(),
            history,
            budget,
        );
        relay.set_accepting(config.managed_hls);
        relay
    };
    // Like the relay, HLS-as-TS always applies the public-destination policy.
    let hls_as_ts = crate::hls_as_ts::HlsAsTs::new(FetchPolicy::default());
    hls_as_ts.set_accepting(config.hls_as_ts);
    // Search conflicts with private peer mode, which only a restart changes.
    let search = if config.peer_policy.is_private() {
        None
    } else {
        Some(Arc::new(
            crate::acestream_search::SearchService::new(crate::acestream_search::SearchSettings {
                enabled: true,
            })
            .map_err(|_| "invalid AceStream search service configuration")?,
        ))
    };
    let ace_sessions = Arc::new(
        crate::http::AceSessionStore::default().with_direct_ts_startup_timeout(
            std::time::Duration::from_millis(config.ace_ts_startup_timeout_ms),
        ),
    );
    let (guards_tx, guards) = tokio::sync::watch::channel(Arc::new(
        crate::http::guards::HttpGuards::from_config(&config),
    ));
    let properties = crate::props::store::PropertyStore::from_process(
        &config,
        crate::props::store::Targets {
            guards: Some(guards_tx),
            manager: Some(manager.clone()),
            origin_hls: Some(origin_hls.clone()),
            hls_as_ts: Some(hls_as_ts.clone()),
            ace_sessions: Some(ace_sessions.clone()),
            session: Some(session_policy_tx),
            seeds: Some(seed_registry.clone()),
            store: Some(broadcasts.store.clone()),
            broadcasts: Some(broadcasts.registry.clone()),
            resolvers: playback_resolvers,
            descriptor_fallback,
            process: true,
        },
    );
    let state = AppState {
        peer_policy: config.peer_policy.clone(),
        manager,
        networks: networks.clone(),
        resolve_content_ids_in_getstream: true,
        ace_sessions,
        experimental_ace_compat: config.experimental_ace_compat,
        search,
        origin_hls: Some(origin_hls),
        hls_as_ts: Some(hls_as_ts),
        broadcasts: Some(broadcasts.clone()),
    };

    let summary = crate::engine_summary::EngineSummary::from_config(&config, networks.clone());
    let cast = Arc::new(crate::cast::CastService::new());
    // Exists without declarations too, so that a reload can add the first one.
    let support = crate::support::SupportService::new(state.manager.clone(), seed_registry.clone());
    *support_owner = Some(support.clone());
    let listeners = units::ListenerUnits::new(
        units::Shared {
            broadcasts: broadcasts.clone(),
            seed_registry: seed_registry.clone(),
            identity,
            announce_port: announce_port_tx,
            reachability: reachability_tx,
            relay_sources,
            network: summary.network(),
            cast: cast.clone(),
            data_dir: config.data_dir.clone(),
            support: support.clone(),
        },
        &config,
    );
    *listeners_owner = Some(listeners.clone());

    // Inbound seeding (S2): ON by default, matching the Acestream engine's out-of-the-box
    // behavior as a full P2P participant (bind the peer port, accept inbound peers, seed,
    // self-announce). Piece headers are preserved/generated and official-consumer piece
    // acceptance is live-proven (note 33). Opt out with `OUTPACE_ENABLE_INBOUND=0`. With
    // `OUTPACE_ENABLE_PORT_MAPPING` the peer port is also mapped on the home gateway (#20).
    listeners.start_peer(&config).await?;

    // Bind HTTP before starting broadcast-owned network work. RTMP keeps its existing
    // dependency listener/bind behavior; its owned handle is stopped on every exit path.
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    if let Some(relay) = relay {
        let bound = listeners.start_relay(relay).await?;
        eprintln!(
            "outpace: resolver relay listening on http://{bound}/v1 ({}; put HTTPS in front with a reverse proxy)",
            if config.relay.as_ref().is_some_and(|relay| relay.token_count() > 0) {
                "bearer tokens required"
            } else {
                "loopback, no tokens"
            }
        );
    }
    if let Some(srt) = srt_config {
        if let Some(address) = listeners.start_srt(srt).await? {
            eprintln!("outpace: encrypted SRT ingest listening on {address}");
        }
    }
    let srt_failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut shutdown = Box::pin(supervised_srt_shutdown(
        shutdown,
        listeners.srt_completion().await,
        srt_failed.clone(),
    ));
    listeners
        .start_rtmp(config.rtmp_bind, !config.support_sources.is_empty())
        .await?;
    eprintln!(
        "outpace: RTMP ingest listening on rtmp://{}/live/<name>",
        config.rtmp_bind
    );
    eprintln!(
        "outpace: listening on http://{} networks={:?}",
        config.bind, networks
    );
    eprintln!(
        "  MPEG-TS: http://{}/streams/ace/cid:<content-id>",
        config.bind
    );
    eprintln!(
        "  HLS:     http://{}/streams/ace/cid:<content-id>.m3u8",
        config.bind
    );
    eprintln!("  Live ids: bare hex or cid: selects a content id; ih: selects a verified infohash");
    eprintln!("  status:  http://{}/streams", config.bind);
    if config.metrics {
        eprintln!("  metrics: http://{}/metrics", config.bind);
    }
    eprintln!("  cast:    http://{}/cast/targets", config.bind);
    if config.bind.ip().is_loopback() {
        eprintln!("outpace: casting is enabled but OUTPACE_BIND is loopback; renderers cannot fetch streams until it is a LAN address");
    }
    let cancel_background = background.cancel.clone();
    let mut background_cancelled = background.cancel.subscribe();
    let draining_broadcasts = broadcasts.clone();
    let draining_manager = state.manager.clone();
    let result: Result<(), Box<dyn std::error::Error>> = async {
        let startup = async {
            // API traffic cannot race these claims.
            listeners.start_sources(source_configs).await?;
            for name in broadcasts.registry.names().await {
                broadcasts.ensure_announcing(&name).await?;
            }
            Ok::<(), BroadcastError>(())
        };
        tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            result = startup => result?,
        }
        // Bind all required listeners and finish fallible broadcast setup before
        // autonomous acquisition. No declarations means no supervisor/coordinator.
        support
            .apply(&config.support_sources)
            .await
            .map_err(|_| std::io::Error::other("support startup failed"))?;
        let draining_support = support.clone();
        let manager = state.manager.clone();
        let networks = state.networks.clone();
        let mut app = crate::http::router_with_gates(state, Some(support), Some(cast), true);
        app = crate::engine_summary::mount_with_properties(
            app,
            summary,
            manager.clone(),
            Some(properties.clone()),
        );
        app = crate::http::events::mount(app, manager.clone());
        // Weak, like the drain below: only the serving future keeps the listeners running.
        let reloadable = Arc::downgrade(&listeners);
        properties.attach_units(reloadable.clone());
        let reloads = hangup::Reloads::new(Arc::downgrade(&properties), hangup);
        app = crate::props::api::mount_store(app, properties);
        // The Host guard, media CORS, the route gates and the metrics switch, read live from
        // the properties store.
        let app = crate::http::guards::GuardedApp::new(
            app,
            |app| crate::metrics::instrument(app, manager, &networks),
            guards,
        );
        if let Some(ready) = ready {
            ready();
        }
        let _serving = listeners.start_http(listener, app).await;
        // A task of its own: cancelling the outer serving future drops the runtime tasks owner,
        // which must wake it to release its state too.
        let drained = tokio::spawn(async move {
            tokio::select! {
                () = shutdown => {}
                () = reloads.run() => {}
                () = async {
                    while !*background_cancelled.borrow_and_update() {
                        if background_cancelled.changed().await.is_err() {
                            break;
                        }
                    }
                } => {}
            }
            // Close/cancel before HTTP graceful drain can wait on a live request body.
            draining_broadcasts.close_admissions();
            if let Some(listeners) = reloadable.upgrade() {
                listeners.begin_stop().await;
            }
            cancel_background.send_replace(true);
            if !draining_support.shutdown().await {
                crate::alog!("[support] shutdown cleanup failed");
            }
            // Continuous stream responses end only when their source sender closes, so
            // stop the manager before HTTP drain waits on those bodies. Otherwise any
            // connected viewer holds shutdown open. Support is already stopped above.
            if !draining_manager.shutdown().await {
                crate::alog!("[runtime] stream manager cleanup failed");
            }
            if let Err(error) = draining_broadcasts.shutdown().await {
                crate::alog!("[broadcast] shutdown: {}", error.code());
            }
        });
        let _ = drained.await;
        listeners.drain_http().await;
        Ok(())
    }
    .await;
    if srt_failed.load(std::sync::atomic::Ordering::Acquire) {
        return Err(std::io::Error::other("srt_listener_exited_unexpectedly").into());
    }
    result
}

/// Only the listener belongs to the runtime. rtmp-rs owns established connections; the
/// registry's producer cancellation/barriers fence their subsequent broadcast callbacks.
struct OwnedRtmpListener {
    cancel: tokio::sync::watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl OwnedRtmpListener {
    async fn start_checked(
        bind: SocketAddr,
        broadcasts: BroadcastState,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (sender, ready) = tokio::sync::oneshot::channel();
        let mut listener = Self::start_with_ready(bind, broadcasts, Some(sender));
        if ready.await.is_err() {
            if let Some(task) = listener.task.take() {
                let _ = task.await;
            }
            return Err(Box::new(std::io::Error::other(
                "RTMP listener failed to start",
            )));
        }
        Ok(listener)
    }
    fn start(bind: SocketAddr, broadcasts: BroadcastState) -> Self {
        Self::start_with_ready(bind, broadcasts, None)
    }
    fn start_with_ready(
        bind: SocketAddr,
        broadcasts: BroadcastState,
        ready: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Self {
        let (cancel, rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            if crate::rtmp::serve_rtmp_with_ready(bind, broadcasts, rx, ready)
                .await
                .is_err()
            {
                crate::alog!("[rtmp] ingest stopped: listener_failed");
            }
        });
        Self {
            cancel,
            task: Some(task),
        }
    }
    async fn stop(&mut self, deadline: tokio::time::Instant) {
        self.cancel.send_replace(true);
        if let Some(mut task) = self.task.take() {
            if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
    }
}
impl Drop for OwnedRtmpListener {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

mod hangup;
mod units;

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C signal handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    crate::alog!("[runtime] shutdown signal received; draining HTTP connections");
}

pub async fn mint_broadcast(
    runtime: &EngineRuntime,
    name: &str,
) -> Result<Broadcast, BroadcastError> {
    runtime.broadcasts.mint(name).await
}

async fn propagate_mapped_announce_port(
    mapped_rx: tokio::sync::watch::Receiver<Option<ace_swarm::portmap::MappedEndpoint>>,
    announce_tx: tokio::sync::watch::Sender<Option<u16>>,
    local_port: u16,
) {
    propagate_mapped_announce_port_with(
        mapped_rx,
        announce_tx,
        local_port,
        ace_swarm::engine_profile::set_listen_port,
    )
    .await
}

async fn propagate_mapped_announce_port_with(
    mut mapped_rx: tokio::sync::watch::Receiver<Option<ace_swarm::portmap::MappedEndpoint>>,
    announce_tx: tokio::sync::watch::Sender<Option<u16>>,
    local_port: u16,
    on_listen_port: impl Fn(u16),
) {
    let publish = |port: u16| {
        on_listen_port(port);
        announce_tx.send_if_modified(|current| {
            let next = Some(port);
            if *current != next {
                *current = next;
                true
            } else {
                false
            }
        });
    };
    loop {
        let port = mapped_rx
            .borrow_and_update()
            .as_ref()
            .map_or(local_port, |endpoint| endpoint.external_port);
        publish(port);
        if mapped_rx.changed().await.is_err() {
            publish(local_port);
            // Keep the sender alive so existing announce loops continue their normal periodic
            // fallback announces after the mapping task has ended.
            return std::future::pending().await;
        }
    }
}

/// Clears the inbound listener's `accepting` flag when its serve task ends.
struct AcceptingGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for AcceptingGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Periodically log the daemon's public-reachability status (issue #22): whether an unsolicited
/// inbound peer has confirmed us reachable, the public IP peers echo via `yourip`, and — when a
/// gateway mapping (#20) is present — a `yourip` vs mapped-external-IP cross-check that warns on
/// a mismatch (the double-NAT / CGNAT signature). `endpoint_rx` is `None` when port mapping is
/// disabled, in which case the cross-check is simply skipped.
async fn reachability_status_loop(
    monitor: Arc<ace_swarm::reachability::ReachabilityMonitor>,
    endpoint_rx: Option<tokio::sync::watch::Receiver<Option<ace_swarm::portmap::MappedEndpoint>>>,
    listener_port: u16,
) {
    use ace_swarm::reachability::CrossCheck;
    let started = tokio::time::Instant::now();
    let mut ticker = tokio::time::interval(REACHABILITY_STATUS_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticker.tick().await;
        let mapped = endpoint_rx.as_ref().and_then(|rx| rx.borrow().clone());
        let mapped_ip = mapped.as_ref().and_then(|e| e.external_ip);
        // The status line's "external" endpoint is the gateway-mapped one (only when the backend
        // reported an external IP); the observed `yourip` is always reported separately.
        let external = mapped
            .as_ref()
            .and_then(|e| e.external_ip.map(|ip| (ip, e.external_port)));
        crate::alog!("[reachability] {}", monitor.status_line(external));
        if monitor.take_troubleshooting_hint(started.elapsed()) {
            let advertised_port = mapped
                .as_ref()
                .map_or(listener_port, |endpoint| endpoint.external_port);
            crate::alog!(
                "[reachability] HINT: after 10 minutes, no inbound peers; check advertised peer TCP port {advertised_port}: router port forwarding may be missing, a host/VPN/WARP firewall may block inbound connections, or UPnP/NAT-PMP may be disabled or unanswered"
            );
        }
        if let CrossCheck::Mismatch { observed, mapped } = monitor.cross_check(mapped_ip) {
            crate::alog!(
                "[reachability] WARNING: observed public IP {observed} (from peer yourip) differs from the mapped external IP {mapped} — likely double-NAT / CGNAT (the gateway mapped a private upstream address); inbound dials to {mapped} may never reach us"
            );
        }
    }
}

fn hex_node_id(identity: &ace_wire::identity::Identity) -> String {
    hex::encode(identity.node_id())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tests_options51;
#[cfg(test)]
mod tests_pull206;

#[cfg(test)]
mod inbound_policy_tests;

#[cfg(test)]
#[path = "runtime/support_tests.rs"]
mod support_tests;

#[cfg(all(test, target_os = "linux"))]
#[path = "runtime/support_topology_tests.rs"]
mod support_topology_tests;

#[cfg(test)]
mod tests_srt;

#[cfg(test)]
#[path = "runtime/tests_host_guard.rs"]
mod tests_host_guard;
#[cfg(test)]
#[path = "runtime/tests_shutdown_drain.rs"]
mod tests_shutdown_drain;
#[cfg(test)]
#[path = "runtime/tests_task_ownership.rs"]
mod tests_task_ownership;

#[cfg(test)]
mod listen_port_tests {
    use super::propagate_mapped_announce_port_with;
    use ace_swarm::portmap::MappedEndpoint;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[tokio::test]
    async fn propagate_mapped_port_updates_and_restores_listen_port() {
        const LOCAL: u16 = 8621;
        const EXTERNAL: u16 = 49152;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_cb = seen.clone();
        let (mapped_tx, mapped_rx) = tokio::sync::watch::channel(None);
        let (announce_tx, mut announce_rx) = tokio::sync::watch::channel(Some(LOCAL));
        let task = tokio::spawn(propagate_mapped_announce_port_with(
            mapped_rx,
            announce_tx,
            LOCAL,
            move |port| seen_cb.lock().unwrap().push(port),
        ));

        tokio::time::timeout(Duration::from_secs(1), async {
            while seen.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Initial `None -> LOCAL` matches the existing value, so announce_rx is not spuriously marked changed.
        assert!(!announce_rx.has_changed().unwrap());

        mapped_tx
            .send(Some(MappedEndpoint {
                external_ip: None,
                external_port: EXTERNAL,
                lease_duration: Duration::from_secs(3600),
                backend: "test",
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(EXTERNAL) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        mapped_tx.send(None).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(LOCAL) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        mapped_tx
            .send(Some(MappedEndpoint {
                external_ip: None,
                external_port: EXTERNAL + 1,
                lease_duration: Duration::from_secs(3600),
                backend: "test",
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(EXTERNAL + 1) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        drop(mapped_tx);
        tokio::time::timeout(Duration::from_secs(1), announce_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*announce_rx.borrow(), Some(LOCAL));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![LOCAL, EXTERNAL, LOCAL, EXTERNAL + 1, LOCAL]
        );
        task.abort();
    }

    #[tokio::test]
    async fn propagate_mapped_port_restores_zero_when_inbound_disabled() {
        const EXTERNAL: u16 = 49200;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_cb = seen.clone();
        let (mapped_tx, mapped_rx) = tokio::sync::watch::channel(None);
        let (announce_tx, mut announce_rx) = tokio::sync::watch::channel(Some(0));
        let task = tokio::spawn(propagate_mapped_announce_port_with(
            mapped_rx,
            announce_tx,
            0,
            move |port| seen_cb.lock().unwrap().push(port),
        ));

        mapped_tx
            .send(Some(MappedEndpoint {
                external_ip: None,
                external_port: EXTERNAL,
                lease_duration: Duration::from_secs(3600),
                backend: "test",
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(EXTERNAL) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        drop(mapped_tx);
        tokio::time::timeout(Duration::from_secs(1), announce_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*announce_rx.borrow(), Some(0));
        assert_eq!(seen.lock().unwrap().last().copied(), Some(0));
        task.abort();
    }
}
