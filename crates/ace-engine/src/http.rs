//! HTTP API (axum): the clean `/streams`/`/broadcast` surface plus the official-engine
//! compatibility `/ace/...` playback surface.

use crate::broadcast::BroadcastRegistry;
use crate::hex_id::normalize_hex40;
use crate::hls::{HlsPackager, HlsStatus};
use crate::manager::StreamManager;
use crate::provider::{ProviderError, VodByteSource, VodContent};
use crate::session::{StreamEvent, StreamSession};
use crate::start_status::{EndReason, StartError, StartPhase};
use ace_swarm::listen::SeedRegistry;
use ace_swarm::resolve::infohash_hex;
use ace_swarm::types::StreamMetadata;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::get, routing::post, routing::put, Json, Router};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::json;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(test)]
tokio::task_local! {
    static HLS_AFTER_READY: Box<dyn Fn(&HlsPackager) + Send + Sync>;
}
#[cfg(test)]
tokio::task_local! {
    static URL_DESCRIPTOR_BYTES: Vec<u8>;
}

async fn url_descriptor_bytes(url: &str) -> Result<Vec<u8>, ace_swarm::resolve::ResolveError> {
    #[cfg(test)]
    if let Ok(bytes) = URL_DESCRIPTOR_BYTES.try_with(Clone::clone) {
        return Ok(bytes);
    }
    ace_swarm::resolve::transport_bytes_from_url(url).await
}

use tokio::sync::broadcast::error::RecvError;

mod broadcast;
mod broadcast_source;
mod cast;
mod compat;
pub mod events;
pub mod guards;
mod hls_as_ts;
pub mod host_guard;
pub mod media_cors;
mod origin_history;
mod origin_hls;
mod search;
mod streams;
mod support;
mod vod;

use broadcast::*;
use broadcast_source::*;
use compat::*;
use hls_as_ts::*;
use origin_history::*;
use origin_hls::*;
use streams::*;
use vod::*;

mod leases;

use leases::AceDirectLeaseGuard;
pub use leases::AceSessionStore;

fn stream_metadata_json(metadata: &StreamMetadata) -> serde_json::Value {
    json!({
        "title": metadata.title,
        // Transport metadata stores bytes/s; public API rates are bits/s.
        "bitrate": metadata.bitrate.map(|rate| rate.saturating_mul(8)),
        "categories": metadata.categories,
    })
}

/// IP of the request's TCP peer, recorded once per subscription or HLS lease for the
/// `client_list` of `/streams`. It is the socket peer only: forwarding headers such as
/// `X-Forwarded-For` are never read, so behind a reverse proxy it is the proxy's address.
/// `None` when the router is served without connect info (in-process tests).
pub(super) struct ClientAddr(pub(super) Option<std::net::IpAddr>);

impl<S: Send + Sync> axum::extract::FromRequestParts<S> for ClientAddr {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        use axum::extract::connect_info::{ConnectInfo, MockConnectInfo};
        use std::net::SocketAddr;
        let peer = match parts.extensions.get::<ConnectInfo<SocketAddr>>() {
            Some(ConnectInfo(peer)) => Some(*peer),
            None => parts
                .extensions
                .get::<MockConnectInfo<SocketAddr>>()
                .map(|MockConnectInfo(peer)| *peer),
        };
        Ok(Self(peer.map(|peer| peer.ip())))
    }
}

impl ClientAddr {
    /// Attach this request's address to the subscription it opened.
    pub(super) fn record(&self, subscription: &crate::session::Subscription) {
        if let Some(address) = self.0 {
            subscription.set_client_address(address);
        }
    }
}

/// The bounded `client_list` of one session snapshot (its `count` is the `clients` field).
fn client_list_json(snapshot: &crate::session::ClientSnapshot) -> serde_json::Value {
    snapshot
        .clients
        .iter()
        .map(|client| {
            json!({
                "address": client.address,
                "since": client.since,
                "output": client.output.as_str(),
            })
        })
        .collect()
}

/// Read readiness and render under the same media lock. A recovery between a readiness
/// wake and the snapshot must spend only the remainder of this request's original budget.
async fn await_hls_playlist(
    pkg: &HlsPackager,
    timeout: Duration,
    prefix: &str,
    native_access: bool,
) -> Result<String, Box<Response>> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match pkg.playlist_snapshot(prefix, native_access) {
            Ok(playlist) => return Ok(playlist),
            Err(HlsStatus::Starting | HlsStatus::Recovering) => {}
            Err(_) => break,
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() || pkg.wait_available(remaining).await != HlsStatus::Ready {
            break;
        }
        #[cfg(test)]
        let _ = HLS_AFTER_READY.try_with(|hook| hook(pkg));
    }
    Err(Box::new(
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "1")],
        )
            .into_response(),
    ))
}

#[derive(Clone)]
pub struct AppState {
    pub peer_policy: ace_swarm::peer_policy::PeerPolicy,
    pub manager: Arc<StreamManager>,
    pub networks: Vec<String>,
    /// Resolve `content_id=` to the official infohash before returning `/ace/getstream`
    /// URLs. Tests disable this to keep the compatibility route offline/deterministic.
    pub resolve_content_ids_in_getstream: bool,
    /// Official `/ace/getstream?content_id=` returns URLs keyed by the resolved infohash.
    /// Internally, keep using `cid:<content_id>` so playback gets the catalog-derived
    /// transport geometry/trackers (a bare infohash would need an already-indexed descriptor).
    pub ace_sessions: Arc<AceSessionStore>,
    /// Supported, opt-in Acestream HTTP subset. Native `/streams` and
    /// `/broadcast` routes remain available regardless of this flag.
    pub experimental_ace_compat: bool,
    /// Separately opted-in external search; unrelated to legacy HTTP compatibility.
    pub search: Option<Arc<crate::acestream_search::SearchService>>,
    /// Opt-in managed origin-HLS relay (`OUTPACE_MANAGED_HLS`); `None` keeps direct handoff.
    pub origin_hls: Option<Arc<crate::origin_hls::OriginHls>>,
    /// Opt-in HLS-as-TS output for `/ace/getstream` (`OUTPACE_HLS_AS_TS`); `None` keeps the
    /// handoff or relay.
    pub hls_as_ts: Option<Arc<crate::hls_as_ts::HlsAsTs>>,
    /// B1: origination state. `None` disables `PUT /broadcast/{name}` (404) — e.g. in tests
    /// that don't need it.
    pub broadcasts: Option<BroadcastState>,
}

impl AppState {
    /// The origin-HLS relay for a new resolution: `None` while `stream.origin_hls.managed` is
    /// off.
    pub(crate) fn origin_relay_for_new(&self) -> Option<&Arc<crate::origin_hls::OriginHls>> {
        self.origin_hls.as_ref().filter(|relay| relay.accepting())
    }

    /// The relay serving `token`: while managed relaying is off, only for a lease it admitted
    /// before, so turning it off never cuts a running playback.
    pub(crate) fn origin_relay_for(
        &self,
        token: &str,
    ) -> Option<Arc<crate::origin_hls::OriginHls>> {
        self.origin_hls
            .clone()
            .filter(|relay| relay.accepting() || relay.knows(token))
    }

    /// HLS-as-TS for a new request: `None` while `stream.origin_hls.as_ts` is off.
    pub(crate) fn hls_as_ts_for_new(&self) -> Option<&Arc<crate::hls_as_ts::HlsAsTs>> {
        self.hls_as_ts
            .as_ref()
            .filter(|service| service.accepting())
    }

    /// HLS-as-TS for the lease `token`: while it is off, only for a lease minted before.
    pub(crate) fn hls_as_ts_for(&self, token: &str) -> Option<&Arc<crate::hls_as_ts::HlsAsTs>> {
        self.hls_as_ts
            .as_ref()
            .filter(|service| service.accepting() || service.status(token).is_some())
    }
}

/// State `PUT /broadcast/{name}` needs: where minted broadcasts are tracked, the shared
/// piece-store registry the S1/S2 serve path already reads from, and minting parameters.
#[derive(Clone)]
pub struct BroadcastState {
    pub peer_policy: ace_swarm::peer_policy::PeerPolicy,
    pub registry: Arc<BroadcastRegistry>,
    pub seed_registry: SeedRegistry,
    pub trackers: Vec<String>,
    /// Seed store bounds; broadcasts admitted later read the current ceiling.
    pub store: Arc<crate::store_policy::StorePolicy>,
    /// Inbound peer-listener port to advertise via tracker/DHT self-announce for a freshly
    /// minted broadcast — `None` when inbound serving is disabled, since announcing a port
    /// nobody's listening on would just misdirect real peers.
    pub inbound_peer_port: tokio::sync::watch::Receiver<Option<u16>>,
}

impl BroadcastState {
    /// The seed store ceiling a broadcast created now gets (`store.seed.max_bytes`).
    pub fn store_bytes(&self) -> u64 {
        self.store.seed_bytes()
    }

    pub async fn attach_source(
        &self,
        name: &str,
        config: crate::broadcast_pull::ValidatedSourceConfig,
    ) -> Result<
        (
            crate::broadcast::Broadcast,
            crate::broadcast_pull::SourceStatus,
        ),
        crate::broadcast::BroadcastError,
    > {
        self.registry
            .attach_source(
                name,
                config,
                &self.seed_registry,
                &self.trackers,
                self.store_bytes(),
                self.inbound_peer_port.clone(),
            )
            .await
    }
    pub async fn source_status(
        &self,
        name: &str,
    ) -> Result<Option<crate::broadcast_pull::SourceStatus>, crate::broadcast::BroadcastError> {
        self.registry.source_status(name).await
    }
    pub async fn detach_source(&self, name: &str) -> Result<(), crate::broadcast::BroadcastError> {
        self.registry.detach_source(name).await
    }

    pub async fn acquire_producer(
        &self,
        name: &str,
        kind: crate::broadcast::ProducerKind,
    ) -> Result<
        (
            crate::broadcast::Broadcast,
            crate::broadcast::ProducerSession,
        ),
        crate::broadcast::BroadcastError,
    > {
        let pair = self
            .registry
            .acquire_producer(
                name,
                &self.trackers,
                &self.seed_registry,
                self.store_bytes(),
                kind,
            )
            .await?;
        self.ensure_announcing(name).await?;
        Ok(pair)
    }

    /// Reserve identity/index space without attaching an ingress source.
    pub async fn mint(
        &self,
        name: &str,
    ) -> Result<crate::broadcast::Broadcast, crate::broadcast::BroadcastError> {
        self.registry
            .mint(
                name,
                &self.trackers,
                &self.seed_registry,
                self.store_bytes(),
            )
            .await
    }

    pub async fn ensure_announcing(
        &self,
        name: &str,
    ) -> Result<(), crate::broadcast::BroadcastError> {
        if self.peer_policy.is_private() {
            return Ok(());
        }
        self.registry
            .ensure_announcing(name, self.inbound_peer_port.clone())
            .await
    }

    /// Announce the broadcasts that started while inbound serving was off. Private peer mode
    /// never leaves one waiting.
    pub(crate) async fn announce_waiting(&self) {
        self.registry
            .announce_waiting(&self.inbound_peer_port)
            .await;
    }

    /// Save the sticky catalog registration intent of an existing broadcast and, with
    /// `start`, begin registering it. Private peer mode never registers.
    pub(crate) async fn request_registration(
        &self,
        name: &str,
        start: bool,
    ) -> Result<crate::broadcast::CatalogRegistration, RegistrationRefused> {
        if self.peer_policy.is_private() {
            return Err(RegistrationRefused::PrivateMode);
        }
        self.registry
            .request_registration(name, start)
            .await
            .map_err(RegistrationRefused::Broadcast)
    }

    pub fn close_admissions(&self) {
        self.registry.close_admissions();
    }

    pub async fn delete(&self, name: &str) -> Result<(), crate::broadcast::BroadcastError> {
        self.registry.delete(name).await
    }

    pub async fn shutdown(&self) -> Result<(), crate::broadcast::BroadcastError> {
        self.registry.shutdown().await
    }
}

/// Refuse a cross-site browser request. Browsers send `Origin` on every cross-origin `POST`,
/// including the "simple" ones a page can send without a CORS preflight; native clients such
/// as curl and the Android app send none. State-changing `POST` routes (renderer control, catalog
/// registration, declared support sources) must not be driven by whatever web page a local
/// browser happens to open. `PUT`/`DELETE` and JSON bodies need a preflight, which fails because
/// the server sends no CORS headers.
pub(crate) fn cross_site(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return false;
    };
    let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
    let origin_host = origin.to_str().ok().and_then(|origin| {
        origin
            .strip_prefix("http://")
            .or_else(|| origin.strip_prefix("https://"))
    });
    !matches!((origin_host, host), (Some(a), Some(b)) if a.eq_ignore_ascii_case(b))
}

/// Why a catalog registration request was refused.
#[derive(Debug)]
pub(crate) enum RegistrationRefused {
    PrivateMode,
    Broadcast(crate::broadcast::BroadcastError),
}

/// `GET /debug/memstats` — diagnostic heap counters from the allocator this build links (see
/// [`crate::allocator`]). On jemalloc, live-heap `allocated` vs `resident`/`retained` separates a
/// real leak (`allocated` grows without bound) from allocator retention (`resident - allocated`
/// grows). mimalloc and the system allocator report no counters; process RSS is still observable
/// via `/proc`.
async fn debug_memstats() -> Response {
    let counters = crate::allocator::counters();
    let mut body = json!({ "allocator": crate::allocator::NAME });
    if cfg!(feature = "allocator-jemalloc") {
        // Report a failed stats refresh rather than silently returning stale values.
        body["epoch_error"] = json!(counters.epoch_error);
    }
    // A failed counter read serializes as JSON null, not 0.
    for (kind, value) in counters.values {
        body[kind] = json!(value);
    }
    Json(body).into_response()
}

async fn network_policy(State(s): State<AppState>) -> Json<serde_json::Value> {
    Json(crate::private_network::policy_status(&s.peer_policy))
}

pub fn router(state: AppState) -> Router {
    router_with_support(state, None)
}

pub fn router_with_support(
    state: AppState,
    support_service: Option<Arc<crate::support::SupportService>>,
) -> Router {
    router_with_services(state, support_service, None)
}

/// The full router. `cast` adds the `/cast/*` routes (`OUTPACE_ENABLE_CAST`); without it
/// they answer `404` like any unknown path.
pub fn router_with_services(
    state: AppState,
    support_service: Option<Arc<crate::support::SupportService>>,
    cast: Option<Arc<crate::cast::CastService>>,
) -> Router {
    router_with_gates(state, support_service, cast, false)
}

/// [`router_with_services`] for live route gates. With `gated`, the compat, search and cast
/// routes are registered whenever their service exists, and [`guards::GuardedApp`], which must
/// then serve the router, answers an empty `404` for them while their gate in
/// [`guards::HttpGuards`] is closed, so a `PATCH /properties` opens or closes them for the
/// next request. The compat gate covers only the routes that start playback and the service
/// API: lease routes stay reachable and validate their token, so closing it cuts no viewer.
/// Without it, a route is registered only when `state` enables it.
pub fn router_with_gates(
    state: AppState,
    support_service: Option<Arc<crate::support::SupportService>>,
    cast: Option<Arc<crate::cast::CastService>>,
    gated: bool,
) -> Router {
    let compat = gated || state.experimental_ace_compat;
    let hls_as_ts = state.hls_as_ts.is_some();
    let mut router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/origin-hls/status", get(origin_hls_status))
        .route("/origin-hls/{token}/cmd", get(origin_history_command))
        .route(
            "/origin-hls/{token}/replay/{generation}/{resource}",
            get(origin_history_resource),
        )
        .route("/origin-hls/{token}/{id}", get(origin_hls_resource))
        .route(
            "/origin-hls/{token}",
            axum::routing::delete(origin_hls_stop),
        )
        .route("/debug/memstats", get(debug_memstats))
        .route("/networks", get(networks))
        .route("/network-policy", get(network_policy))
        .route("/streams", get(list_streams))
        .route(
            "/streams/{network}/{file}",
            get(stream_file).delete(delete_stream).post(start_stream),
        )
        .route("/streams/{network}/{id}/status", get(stream_status))
        .route("/streams/{network}/{id}/peers", get(stream_peers))
        .route("/streams/{network}/{id}/pieces", get(stream_pieces))
        .route("/streams/{network}/{id}/log", get(stream_log))
        .route("/streams/{network}/{id}/seg/{seg}", get(stream_segment))
        .route("/vod/{network}/{id}", get(vod_stream))
        .route("/vod/{network}/{id}/manifest.m3u8", get(vod_manifest))
        .route("/vod/{network}/{id}/seg/{seg}", get(vod_hls_segment))
        .route(
            "/broadcast/{name}/source",
            put(broadcast_source_put)
                .get(broadcast_source_get)
                .delete(broadcast_source_delete),
        )
        .route(
            "/broadcast/{name}",
            put(broadcast_ingest)
                .get(broadcast_transport)
                .delete(broadcast_delete),
        )
        .route("/broadcasts", get(broadcast_list))
        .route("/broadcast/{name}/register", post(broadcast_register))
        .route("/broadcast/{name}/key-name", get(broadcast_key_name))
        .route("/broadcast/{name}/peers", get(broadcast_peers));
    if compat {
        let mut routes = Router::new()
            .route("/ace/getstream", get(ace_getstream))
            .route("/ace/r/{id}/{token}", get(ace_playback))
            .route("/ace/manifest.m3u8", get(ace_manifest))
            .route("/ace/m/{id}/{manifest}", get(ace_hls_playback))
            .route("/ace/c/{session}/{segment}", get(ace_hls_segment))
            .route(
                "/ace/t/{id}/{token}/{manifest}",
                get(ace_timeshift_playback),
            )
            .route(
                "/ace/tc/{token}/{generation}/{segment}",
                get(ace_timeshift_segment),
            )
            .route("/ace/stat/{id}/{token}", get(ace_stat))
            .route("/ace/cmd/{id}/{token}", get(ace_command))
            .route("/server/api", get(server_api))
            .route("/webui/api/service", get(server_api));
        // Registered only when the service exists, so a disabled daemon answers exactly as
        // before. While `stream.origin_hls.as_ts` is off, the handlers serve only leases minted
        // before.
        if hls_as_ts {
            routes = routes
                .route("/ace/hlsts/{token}", get(hls_ts_playback))
                .route("/ace/hlsts/{token}/{action}", get(hls_ts_control));
        }
        router = router.merge(routes);
    }
    if state.search.is_some() && !state.peer_policy.is_private() {
        router = router.route("/search", get(search::search));
    }
    if let Some(cast) = cast {
        router = router.route("/cast/{*path}", cast::route(cast));
    }
    router
        .with_state(state)
        .merge(support::router(support_service))
}

#[cfg(test)]
mod tests;
