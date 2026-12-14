//! `GET /engine`: a JSON summary of this engine for dashboards and monitoring.
//!
//! The static part (build, enabled features, read-only config summary) is built from the
//! resolved [`Config`] when the router is assembled and, with a property store, rebuilt from
//! its effective configuration after each committed revision. Each request adds only cheap live values:
//! uptime, allocator counters, session counts, admission occupancy, the `network` object
//! (inbound listener, port mapping, DHT), which reads atomics and `watch` snapshots the
//! network tasks already publish, and the `traffic` totals (#745), which sample each running
//! session's and broadcast's byte counters without waiting (see [`crate::traffic`]). It never
//! awaits per-session stats or the network, so it needs none of the scrape limits `/metrics`
//! has.
//!
//! The config summary is an allowlist, never a filtered serialization of `Config`: secrets
//! (proxy credentials, resolver and relay tokens, the SRT passphrase, AceStream identity ids)
//! appear only as `*_set` booleans or counts, and file paths, support-source ids, broadcast
//! source URLs and peer endpoints never appear at all.

use crate::config::{CacheType, Config};
use crate::http::host_guard::HostCheck;
use crate::manager::StreamManager;
use ace_swarm::portmap::PortMapStatus;
use ace_swarm::reachability::{CrossCheck, ReachabilityMonitor};
use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Facts about the engine that do not change after startup, and the live network handles.
#[derive(Debug, Clone)]
pub struct EngineSummary {
    networks: Vec<String>,
    features: Value,
    config: Value,
    network: NetworkCell,
}

/// Live handles the runtime already owns, read on each request for the `network` object.
/// Every field is `None` when its subsystem is off, which is how it reports `disabled`.
#[derive(Debug, Clone, Default)]
pub struct NetworkHandles {
    private: bool,
    port_map_backend: String,
    /// The bound inbound peer listener and whether its accept loop is running.
    inbound: Option<InboundListener>,
    reachability: Option<Arc<ReachabilityMonitor>>,
    port_mapping: Option<tokio::sync::watch::Receiver<PortMapStatus>>,
}

#[derive(Debug, Clone)]
pub struct InboundListener {
    pub bound: SocketAddr,
    pub accepting: Arc<AtomicBool>,
}

/// The `network` handles of a running engine, which a reload of the `peer` unit replaces.
#[derive(Debug, Clone, Default)]
pub struct NetworkCell(Arc<RwLock<NetworkHandles>>);

impl NetworkCell {
    pub(crate) fn update(&self, change: impl FnOnce(&mut NetworkHandles)) {
        change(&mut self.0.write().unwrap_or_else(|poison| poison.into_inner()));
    }

    fn current(&self) -> NetworkHandles {
        self.0
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
}

impl NetworkHandles {
    pub(crate) fn set_inbound(&mut self, listener: Option<InboundListener>) {
        self.inbound = listener;
    }

    pub(crate) fn set_reachability(&mut self, monitor: Option<Arc<ReachabilityMonitor>>) {
        self.reachability = monitor;
    }

    pub(crate) fn set_port_mapping(
        &mut self,
        backend: ace_swarm::portmap::PortMapBackend,
        status: Option<tokio::sync::watch::Receiver<PortMapStatus>>,
    ) {
        self.port_map_backend = backend.to_string();
        self.port_mapping = status;
    }

    /// Record the bound inbound listener; `accepting` is true while its accept loop runs.
    pub fn inbound(mut self, listener: InboundListener) -> Self {
        self.inbound = Some(listener);
        self
    }

    pub fn reachability(mut self, monitor: Option<Arc<ReachabilityMonitor>>) -> Self {
        self.reachability = monitor;
        self
    }

    pub fn port_mapping(
        mut self,
        status: Option<tokio::sync::watch::Receiver<PortMapStatus>>,
    ) -> Self {
        self.port_mapping = status;
        self
    }
}

impl EngineSummary {
    /// Build the summary of `config`, deriving each feature flag the way the router and the
    /// runtime decide whether to mount or start that feature. `networks` is the registered
    /// provider list, the same one `/networks` reports.
    pub fn from_config(config: &Config, networks: Vec<String>) -> Self {
        let (features, summary) = static_parts(config);
        Self {
            networks,
            features,
            config: summary,
            network: NetworkCell(Arc::new(RwLock::new(NetworkHandles {
                private: config.peer_policy.is_private(),
                port_map_backend: config.port_map_backend.to_string(),
                ..NetworkHandles::default()
            }))),
        }
    }

    /// Attach the runtime's live network handles. Without them every subsystem reports
    /// disabled.
    pub fn with_network(self, configure: impl FnOnce(NetworkHandles) -> NetworkHandles) -> Self {
        self.network
            .update(|network| *network = configure(std::mem::take(network)));
        self
    }

    /// The cell the `network` object is read from, for replacing handles while serving.
    pub fn network(&self) -> NetworkCell {
        self.network.clone()
    }
}

/// The `features` and `config` objects of `config`.
fn static_parts(config: &Config) -> (Value, Value) {
    {
        let private = config.peer_policy.is_private();
        let compat = config.experimental_ace_compat;
        let audio = config.normalization_config();
        let features = json!({
            "compat": compat,
            // The HLS-as-TS routes are mounted only inside the compat surface.
            "hls_as_ts": compat && config.hls_as_ts,
            "search": config.acestream_services.enabled && !private,
            "cast": config.enable_cast,
            "metrics": config.metrics,
            "managed_hls": config.managed_hls,
            "timeshift": config.hls_history.enabled(),
            "audio_normalization": {
                "enabled": audio.normalize,
                "hls": config.hls_audio.normalize,
                "live": config.live_audio_normalize,
            },
            // RTMP ingest and the `/broadcast` routes always run in the daemon.
            "broadcasts": true,
            "srt": config.srt.bind.is_some(),
            "support_sources": !config.support_sources.is_empty(),
            "seeding": config.enable_seeding,
            "inbound": config.enable_inbound && !private,
            "adopt_inbound": config.adopt_inbound && config.enable_inbound && !private,
            "port_mapping": config.enable_port_mapping
                && config.enable_inbound
                && !private
                && config.port_map_backend != ace_swarm::portmap::PortMapBackend::None,
            "broadcast_catalog_register": config.broadcast_catalog_register && !private,
            // Mirrors `configure_key_names`: wanted globally or by any profile, never in private mode.
            "broadcast_key_names": !private
                && (config.broadcast_key_names
                    || config
                        .broadcast_options
                        .values()
                        .any(|options| options.key_name || options.key_label.is_some())),
            "resolver_relay": config.relay.is_some(),
        });
        let summary = json!({
            "listen": {
                "http": config.bind.to_string(),
                "rtmp": config.rtmp_bind.to_string(),
                "srt": config.srt.bind.map(|bind| bind.to_string()),
                "peer": (config.enable_inbound && !private).then(|| config.peer_listen.to_string()),
                "resolver_relay": config.relay.as_ref().map(|relay| relay.bind.to_string()),
            },
            "http": {
                "host_check": match config.host_check {
                    HostCheck::Default => "default",
                    HostCheck::Strict => "strict",
                },
                "allowed_hosts_any": config.allowed_hosts.allows_any(),
                // A count only: the origins themselves stay private.
                "media_cors_origin_count": config.media_cors_origins.len(),
            },
            "sessions": {
                // Null means unlimited, as in `/streams` and `/server/api`.
                "max_sessions": (config.max_sessions > 0).then_some(config.max_sessions),
            },
            "peers": {
                "mode": if private { "private" } else { "public" },
                "allowed_peer_count": config.peer_policy.endpoint_count(),
                "max_unchoked": config.max_unchoked,
                "max_inbound_peers": config.max_inbound_peers,
                "max_inbound_per_stream": config.max_inbound_per_stream,
                "port_map_backend": config.port_map_backend.to_string(),
                "port_map_external_port": config.port_map_external_port,
            },
            "cache": {
                "type": match config.cache_type {
                    CacheType::Memory => "memory",
                    CacheType::Disk => "disk",
                },
                "seed_store_bytes": config.seed_store_bytes,
                "seed_retention_secs": config.seed_retention_secs,
                "seed_ttl_secs": config.seed_ttl_secs,
                "vod_disk_reserve_bytes": config.vod_disk_reserve_bytes,
                "descriptor_fallback_entries": config.descriptor_fallback_entries,
            },
            "hls": {
                "segment_duration_ms": config.hls.segment_duration_ms,
                "window_segments": config.hls.window_segments,
                "history_max_seconds": config.hls_history.max_seconds,
                "history_max_bytes": config.hls_history.max_bytes,
                "history_global_max_bytes": config.hls_history.global_max_bytes,
            },
            "proxy": {
                "mode": config.proxy.mode.as_str(),
                "endpoint_set": config.proxy.endpoint.is_some(),
            },
            "srt": {
                "latency_ms": config.srt.latency_ms,
                "max_connections": config.srt.max_connections,
                "passphrase_set": config.srt.passphrase_file.is_some(),
            },
            "resolvers": {
                "count": config.resolvers.resolvers.len(),
                "attester_count": config.resolvers.attesters.len(),
                "imported_bundle_count": config.resolvers.imported.len(),
            },
            "acestream_identity": config.acestream_identity.enabled,
            "support_source_count": config.support_sources.iter().count(),
            "broadcast_source_count": config.broadcast_sources.len(),
            "broadcast_profile_count": config.broadcast_options.len(),
            "private_descriptors_set": !config.private_descriptors.is_empty(),
        });
        (features, summary)
    }
}

/// The `features` and `config` objects, recomputed when the store's revision changes.
type StaticParts = Arc<(u64, Value, Value)>;

#[derive(Clone)]
struct SummaryState {
    summary: Arc<EngineSummary>,
    manager: Arc<StreamManager>,
    started: Instant,
    properties: Option<Arc<crate::props::store::PropertyStore>>,
    parts: Arc<std::sync::RwLock<Option<StaticParts>>>,
}

impl SummaryState {
    /// `features`, `config` and `properties` for the store's current revision (the startup
    /// ones without a store), all from one committed state.
    fn parts(&self) -> (Value, Value, Value) {
        let Some(store) = &self.properties else {
            return (
                self.summary.features.clone(),
                self.summary.config.clone(),
                crate::props::api::engine_json(None),
            );
        };
        let current = store.current();
        let cached = self
            .parts
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        let parts = match cached {
            Some(parts) if parts.0 == current.revision => parts,
            _ => {
                let (features, config) = static_parts(&current.effective);
                let parts = Arc::new((current.revision, features, config));
                *self
                    .parts
                    .write()
                    .unwrap_or_else(|poison| poison.into_inner()) = Some(parts.clone());
                parts
            }
        };
        let properties = crate::props::api::engine_json(Some(&current.snapshot));
        (parts.1.clone(), parts.2.clone(), properties)
    }
}

/// Add `GET /engine` to `app`. Mount it before `metrics::instrument` (so its requests are
/// counted) and before the host guard layer (so it sits behind it like every other route).
pub fn mount(app: Router, summary: EngineSummary, manager: Arc<StreamManager>) -> Router {
    mount_with_properties(app, summary, manager, None)
}

/// [`mount`], with `features`, `config` and `properties` following the property store.
pub fn mount_with_properties(
    app: Router,
    summary: EngineSummary,
    manager: Arc<StreamManager>,
    properties: Option<Arc<crate::props::store::PropertyStore>>,
) -> Router {
    let state = SummaryState {
        summary: Arc::new(summary),
        manager,
        started: Instant::now(),
        properties,
        parts: Arc::default(),
    };
    app.route("/engine", get(engine).with_state(state))
}

async fn engine(State(state): State<SummaryState>) -> Json<Value> {
    let (occupied, max) = state.manager.admission_status();
    let sessions = state.manager.list().await;
    let viewers: u64 = sessions.iter().map(|(_, _, viewers, _)| *viewers).sum();
    let traffic = state.manager.traffic().await;
    let summary = &state.summary;
    let (features, config, properties) = state.parts();
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "build": build_json(),
        "uptime_seconds": state.started.elapsed().as_secs(),
        "memory": memory_json(),
        "networks": summary.networks,
        "sessions": {
            "active_sessions": sessions.len(),
            "viewers": viewers,
            "occupied_sessions": occupied,
            "max_sessions": max,
        },
        "features": features,
        "config": config,
        "network": network_json(&summary.network.current()),
        "traffic": traffic.to_json(),
        "properties": properties,
    }))
}

/// The live `network` object. Our own addresses (listener, mapped and observed public IP)
/// may appear; peer and DHT node addresses never do, only counts.
fn network_json(network: &NetworkHandles) -> Value {
    // A proxy carries only outbound connections: it hides the listen port and the DHT.
    let proxied = ace_swarm::proxy::active().is_some();
    json!({
        "mode": if network.private { "private" } else { "public" },
        "inbound": inbound_json(network, proxied),
        "port_mapping": port_mapping_json(network),
        "dht": dht_json(network.private, proxied),
    })
}

fn inbound_json(network: &NetworkHandles, proxied: bool) -> Value {
    let Some(listener) = &network.inbound else {
        return json!({ "enabled": false });
    };
    let mut inbound = json!({
        "enabled": true,
        "bound": listener.bound.to_string(),
        "accepting": listener.accepting.load(Ordering::Relaxed),
        "advertised": !proxied,
    });
    if let Some(monitor) = &network.reachability {
        let observed = monitor.observed();
        let mapped_ip = network
            .port_mapping
            .as_ref()
            .and_then(|status| status.borrow().external_ip);
        inbound["accepted_total"] = json!(monitor.inbound_peers());
        inbound["reachable"] = json!(monitor.is_reachable());
        inbound["observed_ip"] = json!(observed.map(|o| o.ip.to_string()));
        inbound["observed_agreeing"] = json!(observed.map_or(0, |o| o.agreeing));
        inbound["observed_total"] = json!(observed.map_or(0, |o| o.total));
        inbound["cross_check"] = json!(match ace_swarm::reachability::cross_check_ips(
            observed.map(|o| o.ip),
            mapped_ip
        ) {
            CrossCheck::Match(_) => "match",
            CrossCheck::Mismatch { .. } => "mismatch",
            CrossCheck::Skipped => "skipped",
        });
    }
    inbound
}

fn port_mapping_json(network: &NetworkHandles) -> Value {
    let Some(status) = &network.port_mapping else {
        return json!({ "enabled": false, "state": "disabled" });
    };
    let status = status.borrow().clone();
    json!({
        "enabled": true,
        "backend": network.port_map_backend,
        "state": status.state.as_str(),
        "protocol": status.protocol,
        "external_ip": status.external_ip.map(|ip| ip.to_string()),
        "external_port": status.external_port,
        "lease_seconds": status.lease_seconds,
        "last_refresh_unix": status.last_refresh.and_then(unix_seconds),
        "expires_unix": status.expires_at.and_then(unix_seconds),
        "last_error": status.last_error,
    })
}

fn dht_json(private: bool, proxied: bool) -> Value {
    let disabled_reason = if private {
        Some("private")
    } else if proxied {
        Some("proxy")
    } else {
        None
    };
    let status = ace_swarm::dht::status();
    json!({
        "enabled": disabled_reason.is_none(),
        "disabled_reason": disabled_reason,
        // A lookup client, not a node: there is no routing table, only recent responders.
        "cached_nodes": status.cached_nodes,
        "bootstrap": status.bootstrap.as_str(),
        "lookups_started": status.lookups_started,
        "lookups_in_flight": status.lookups_in_flight,
        "last_response_unix": status.last_response_unix,
        "last_success_unix": status.last_success_unix,
    })
}

fn unix_seconds(time: SystemTime) -> Option<u64> {
    time.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs())
}

fn build_json() -> Value {
    json!({
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "debug": cfg!(debug_assertions),
        "srt_support": cfg!(feature = "srt"),
        "allocator": allocator_name(),
    })
}

fn allocator_name() -> &'static str {
    crate::allocator::NAME
}

/// Allocator counters in the `/debug/memstats` shape: a failed read is `null`, not `0`.
fn memory_json() -> Value {
    let mut memory = json!({ "allocator": allocator_name() });
    for (kind, value) in crate::allocator::counters().values {
        memory[kind] = json!(value);
    }
    memory
}

#[cfg(test)]
mod tests;
