//! Inbound-peer-port mapping on the home gateway (UPnP-IGD / NAT-PMP / PCP).
//!
//! Mirrors what the reference Acestream engine does for NAT reachability: its
//! `acestream.upnp` module runs a `__forward` thread that maps the peer port on the
//! gateway so unreachable-by-default home peers can be dialed. We do the standard,
//! swarm-neutral equivalent — **no** hole punching, STUN/ICE, or Acestream APIs
//! (see `docs/protocol/notes` and issue #19). Two backends:
//!
//! * **UPnP-IGD** via [`igd_next`] (async/tokio) — SSDP-discovers the gateway and calls
//!   `AddPortMapping`.
//! * **NAT-PMP / PCP** via [`crab_nat`] — a UDP fallback for gateways that speak NAT-PMP
//!   but not UPnP.
//!
//! Everything here is **best-effort and non-fatal**: any failure logs a warning
//! (mirroring the engine's `Failed to init port forward`) and returns `None`; the daemon
//! keeps running with a NAT-bound listener exactly as it does today. There are no
//! `.unwrap()`s on network results and nothing here panics.
//!
//! The resolved external endpoint is returned via [`PortMapHandle::endpoint`] so the
//! announce path (issue #21) can advertise the reachable address. This module stops at
//! producing + logging the endpoint; it does not wire announce.
//!
//! ## Gating
//!
//! The caller (`ace-engine`) only invokes [`spawn_port_mapping`] when **both**
//! `enable_inbound` and the new `enable_port_mapping` (default **off**) are set. With the
//! defaults unchanged, none of this code runs.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU16;
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

/// Which gateway backend(s) to use.
///
/// Parsed from config (`port_map_backend`) / env (`OUTPACE_PORT_MAP_BACKEND`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PortMapBackend {
    /// Try UPnP-IGD first, then fall back to NAT-PMP/PCP.
    #[default]
    Auto,
    /// UPnP-IGD only.
    Upnp,
    /// NAT-PMP/PCP only.
    Natpmp,
    /// Disable port mapping entirely.
    None,
}

impl PortMapBackend {
    /// The ordered list of concrete backends to attempt for this selection.
    fn candidates(self) -> &'static [Backend] {
        match self {
            PortMapBackend::Auto => &[Backend::Upnp, Backend::NatPmp],
            PortMapBackend::Upnp => &[Backend::Upnp],
            PortMapBackend::Natpmp => &[Backend::NatPmp],
            PortMapBackend::None => &[],
        }
    }
}

impl FromStr for PortMapBackend {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(PortMapBackend::Auto),
            "upnp" | "igd" => Ok(PortMapBackend::Upnp),
            "natpmp" | "nat-pmp" | "nat_pmp" | "pcp" => Ok(PortMapBackend::Natpmp),
            "none" | "off" | "disabled" => Ok(PortMapBackend::None),
            other => Err(format!(
                "invalid port-map backend {other:?} (expected auto|upnp|natpmp|none)"
            )),
        }
    }
}

impl fmt::Display for PortMapBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            PortMapBackend::Auto => "auto",
            PortMapBackend::Upnp => "upnp",
            PortMapBackend::Natpmp => "natpmp",
            PortMapBackend::None => "none",
        };
        f.write_str(s)
    }
}

/// A single concrete backend actually attempted (never `Auto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Backend {
    Upnp,
    NatPmp,
}

/// Inputs for a mapping request.
#[derive(Debug, Clone)]
pub struct PortMapConfig {
    /// Which backend(s) to try.
    pub backend: PortMapBackend,
    /// The local listener port to map to (`config.peer_listen` port).
    pub internal_port: u16,
    /// Optional external-port override. When `None`, request the same port as `internal_port`.
    pub external_port: Option<u16>,
    /// Requested lease duration, in seconds. `0` means "infinite" for UPnP; NAT-PMP/PCP
    /// gateways clamp to their own maximum. The gateway may return a shorter lease, which the
    /// renewal task honours.
    pub lease_seconds: u32,
}

impl PortMapConfig {
    /// The external port we will *request*: the override if set, else the internal port.
    pub fn requested_external_port(&self) -> u16 {
        self.external_port.unwrap_or(self.internal_port)
    }
}

/// Default requested lease. UPnP IGDs commonly accept ~1–2 h; NAT-PMP recommends 2 h.
pub const DEFAULT_LEASE_SECONDS: u32 = 3600;

/// The resolved, externally-reachable endpoint produced by a successful mapping.
///
/// This is the value the announce path (#21) consumes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedEndpoint {
    /// External IP as reported by the gateway. `None` when the backend does not report one
    /// (NAT-PMP does not return the external address as part of the map response; PCP does).
    pub external_ip: Option<IpAddr>,
    /// The external port the gateway actually mapped.
    pub external_port: u16,
    /// The lease the gateway granted. The renewal task refreshes before this elapses.
    pub lease_duration: Duration,
    /// Which backend produced the mapping (`"upnp"` | `"natpmp"`).
    pub backend: &'static str,
}

/// Errors from a mapping attempt. Always non-fatal to the daemon — logged and swallowed.
#[derive(Debug)]
pub enum PortMapError {
    /// UPnP gateway discovery / control call failed.
    Upnp(String),
    /// NAT-PMP/PCP request failed.
    NatPmp(String),
    /// Could not determine the local/gateway address needed for a NAT-PMP request.
    NoGateway(String),
    /// The requested port was invalid (e.g. zero for NAT-PMP, which forbids it).
    InvalidPort(String),
}

impl fmt::Display for PortMapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PortMapError::Upnp(e) => write!(f, "upnp: {e}"),
            PortMapError::NatPmp(e) => write!(f, "natpmp: {e}"),
            PortMapError::NoGateway(e) => write!(f, "gateway discovery: {e}"),
            PortMapError::InvalidPort(e) => write!(f, "invalid port: {e}"),
        }
    }
}

impl std::error::Error for PortMapError {}

impl PortMapError {
    /// A stable, address-free kind for status reporting. The `Display` text can carry the
    /// gateway's control URL or LAN address, so only this code leaves the process.
    pub fn code(&self) -> &'static str {
        match self {
            PortMapError::Upnp(_) => "upnp",
            PortMapError::NatPmp(_) => "natpmp",
            PortMapError::NoGateway(_) => "no_gateway",
            PortMapError::InvalidPort(_) => "invalid_port",
        }
    }
}

/// Where the background mapping task is in its life cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PortMapState {
    /// Gateway discovery and the first mapping request are in progress.
    #[default]
    Probing,
    /// A mapping is in place and being renewed.
    Mapped,
    /// Every backend failed; the daemon runs unmapped.
    Failed,
    /// Renewals kept failing until the granted lease ran out; the endpoint was withdrawn.
    Expired,
}

impl PortMapState {
    pub fn as_str(self) -> &'static str {
        match self {
            PortMapState::Probing => "probing",
            PortMapState::Mapped => "mapped",
            PortMapState::Failed => "failed",
            PortMapState::Expired => "expired",
        }
    }
}

/// A snapshot of the mapping task for status reporting, published on a [`watch`] channel
/// only when it changes (spawn, map, renew, failure, expiry), so reading it costs a brief
/// read lock and a clone of a few words, and never touches the gateway.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PortMapStatus {
    pub state: PortMapState,
    /// `"upnp"`, `"natpmp"` or `"pcp"` once a mapping exists.
    pub protocol: Option<&'static str>,
    /// Our external IP as the gateway reports it (NAT-PMP proper reports none).
    pub external_ip: Option<IpAddr>,
    pub external_port: Option<u16>,
    /// The lease the gateway granted, in seconds (`0` means indefinite for UPnP).
    pub lease_seconds: Option<u64>,
    /// When the mapping was last created or renewed.
    pub last_refresh: Option<SystemTime>,
    /// When the mapping lapses unless renewed.
    pub expires_at: Option<SystemTime>,
    /// The most recent failure's [`PortMapError::code`], kept after later successes.
    pub last_error: Option<&'static str>,
}

/// A handle to a backgrounded port-mapping task.
///
/// The gateway discovery + mapping runs entirely in the spawned task, so obtaining a handle
/// never blocks daemon startup on slow SSDP / NAT-PMP retries. The resolved endpoint is
/// delivered asynchronously via a [`watch`] channel once (and if) established; read it with
/// [`PortMapHandle::endpoint`] or await it with [`PortMapHandle::wait_for_endpoint`].
///
/// Dropping the handle signals the task to delete the mapping on a best-effort basis; prefer
/// [`PortMapHandle::shutdown`] for a graceful, awaited teardown.
pub struct PortMapHandle {
    /// `None` until the background task establishes a mapping (and after the task ends the
    /// sender is dropped, so `changed()` returns `Err`).
    endpoint_rx: watch::Receiver<Option<MappedEndpoint>>,
    status_rx: watch::Receiver<PortMapStatus>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl PortMapHandle {
    /// The resolved external endpoint if the background task has established one yet, else
    /// `None`. Non-blocking snapshot. Hand this to the announce path (#21).
    pub fn endpoint(&self) -> Option<MappedEndpoint> {
        self.endpoint_rx.borrow().clone()
    }

    /// A [`watch`] receiver for the resolved endpoint (`None` until established). The announce
    /// path (#21) can clone this and await changes without holding the handle.
    pub fn endpoint_receiver(&self) -> watch::Receiver<Option<MappedEndpoint>> {
        self.endpoint_rx.clone()
    }

    /// A [`watch`] receiver for the task's [`PortMapStatus`], for status reporting.
    pub fn status_receiver(&self) -> watch::Receiver<PortMapStatus> {
        self.status_rx.clone()
    }

    /// Await the endpoint being established. Returns `Some` once the mapping succeeds, or
    /// `None` if the background task ends first (all backends failed, or shutdown raced
    /// discovery).
    pub async fn wait_for_endpoint(&self) -> Option<MappedEndpoint> {
        let mut rx = self.endpoint_rx.clone();
        loop {
            if let Some(ep) = rx.borrow_and_update().clone() {
                return Some(ep);
            }
            if rx.changed().await.is_err() {
                return None;
            }
        }
    }

    /// Test hook: wrap an existing shutdown channel and background task in a [`PortMapHandle`].
    #[doc(hidden)]
    pub fn from_shutdown_task_for_test(
        shutdown_tx: oneshot::Sender<()>,
        task: JoinHandle<()>,
    ) -> Self {
        let (_ep_tx, endpoint_rx) = watch::channel(None);
        let (_st_tx, status_rx) = watch::channel(PortMapStatus::default());
        Self {
            endpoint_rx,
            status_rx,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        }
    }

    /// Gracefully tear down: signal the background task to delete the gateway mapping (if it
    /// established one, or to abandon in-flight discovery) and wait for it to finish.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }

    /// [`Self::shutdown`], giving up after `limit`: the task is then aborted, so it never
    /// deletes a mapping made later for the same external port. `false` when it was. An
    /// abandoned mapping ends with its lease.
    pub async fn shutdown_within(mut self, limit: Duration) -> bool {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let Some(mut task) = self.task.take() else {
            return true;
        };
        if tokio::time::timeout(limit, &mut task).await.is_ok() {
            return true;
        }
        task.abort();
        let _ = task.await;
        false
    }
}

impl Drop for PortMapHandle {
    fn drop(&mut self) {
        // Best-effort: nudge the renewal task to delete the mapping. If `shutdown` already ran
        // these are `None`. We can't await in `Drop`, so the task removes the mapping itself.
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

/// The trait behind the actual gateway call, so the non-fatal wrapper can be exercised with
/// an injected failure in unit tests (no real gateway required).
#[async_trait::async_trait]
trait MapAttempt: Send + Sync {
    /// Establish the mapping, returning the live session on success.
    async fn attempt(&self, cfg: &PortMapConfig) -> Result<ActiveMapping, PortMapError>;
    /// Concrete backend name, for logging.
    fn name(&self) -> &'static str;
}

/// Try each candidate backend in order; the first success wins. Every failure is logged and
/// swallowed, its [`PortMapError::code`] recorded in `status`. Returns `None` if none succeed
/// (or there are no candidates) — the daemon continues unmapped.
async fn establish(
    cfg: &PortMapConfig,
    attempts: &[Box<dyn MapAttempt>],
    status: &watch::Sender<PortMapStatus>,
) -> Option<ActiveMapping> {
    for attempt in attempts {
        match attempt.attempt(cfg).await {
            Ok(active) => return Some(active),
            Err(e) => {
                status.send_modify(|s| s.last_error = Some(e.code()));
                // Matches the reference engine's `Failed to init port forward` log line.
                crate::alog!(
                    "[portmap] {} failed to init port forward: {e} (continuing)",
                    attempt.name()
                );
            }
        }
    }
    None
}

/// Spawn a background task that maps the inbound peer port on the gateway, then renews the
/// lease until shutdown.
///
/// Returns immediately with a [`PortMapHandle`] — **all** gateway discovery and mapping happens
/// in the spawned task, so daemon startup never blocks on slow SSDP / NAT-PMP retries. Returns
/// `None` only when the backend is [`PortMapBackend::None`] (nothing to do). Best-effort and
/// non-fatal: mapping failures are logged and the daemon continues NAT-bound; never panics. The
/// caller must have already checked its gating (`enable_inbound` && `enable_port_mapping`).
///
/// Must be called from within a Tokio runtime.
pub fn spawn_port_mapping(cfg: PortMapConfig) -> Option<PortMapHandle> {
    let candidates = cfg.backend.candidates();
    if candidates.is_empty() {
        return None;
    }

    // Build the concrete attempts for the selected backends (owned, so they can move into the
    // background task).
    let attempts: Vec<Box<dyn MapAttempt>> = candidates
        .iter()
        .map(|b| match b {
            Backend::Upnp => Box::new(UpnpMapper) as Box<dyn MapAttempt>,
            Backend::NatPmp => Box::new(NatPmpMapper) as Box<dyn MapAttempt>,
        })
        .collect();

    Some(spawn_with_attempts(cfg, attempts))
}

/// Spawn the background discovery + renewal task over a set of (possibly injected) attempts.
/// Shared by the public entry point and unit tests.
fn spawn_with_attempts(cfg: PortMapConfig, attempts: Vec<Box<dyn MapAttempt>>) -> PortMapHandle {
    let (endpoint_tx, endpoint_rx) = watch::channel(None);
    let (status_tx, status_rx) = watch::channel(PortMapStatus::default());
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let task = tokio::spawn(run_port_mapping(
        cfg,
        attempts,
        endpoint_tx,
        status_tx,
        shutdown_rx,
    ));
    PortMapHandle {
        endpoint_rx,
        status_rx,
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
    }
}

/// The background task body: discover + map (cancellable by shutdown), publish the endpoint,
/// then renew until shutdown. Never panics.
async fn run_port_mapping(
    cfg: PortMapConfig,
    attempts: Vec<Box<dyn MapAttempt>>,
    endpoint_tx: watch::Sender<Option<MappedEndpoint>>,
    status_tx: watch::Sender<PortMapStatus>,
    mut shutdown_rx: oneshot::Receiver<()>,
) {
    // Discovery/mapping can take tens of seconds against an unresponsive gateway; abandon it
    // cleanly if the daemon shuts down first (nothing is mapped yet, so nothing to remove).
    let active = tokio::select! {
        biased;
        _ = &mut shutdown_rx => return,
        active = establish(&cfg, &attempts, &status_tx) => active,
    };
    let Some(mut active) = active else {
        status_tx.send_modify(|s| s.state = PortMapState::Failed);
        crate::alog!("[portmap] no backend could map the inbound port; continuing NAT-bound");
        return;
    };
    // The gateway has the mapping from here on, so a shutdown must delete it, also one that
    // arrives while the gateway is asked for its address.
    let stopped = tokio::select! {
        biased;
        _ = &mut shutdown_rx => true,
        () = active.learn_external_ip() => false,
    };
    if stopped {
        let external_port = active.endpoint().external_port;
        remove_mapping(active, &cfg, external_port).await;
        return;
    }

    let endpoint = active.endpoint();
    crate::alog!(
        "[portmap] mapped external {}:{} -> local :{} via {} (lease {}s)",
        endpoint
            .external_ip
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "?".to_string()),
        endpoint.external_port,
        cfg.internal_port,
        endpoint.backend,
        endpoint.lease_duration.as_secs(),
    );
    // Publish for the announce path (#21). Ignored if all receivers were already dropped.
    let _ = endpoint_tx.send(Some(endpoint.clone()));
    let protocol = active.protocol();
    let lease = effective_lease(&endpoint);
    status_tx.send_modify(|s| {
        let now = SystemTime::now();
        s.state = PortMapState::Mapped;
        s.protocol = Some(protocol);
        s.external_ip = endpoint.external_ip;
        s.external_port = Some(endpoint.external_port);
        s.lease_seconds = Some(endpoint.lease_duration.as_secs());
        s.last_refresh = Some(now);
        s.expires_at = Some(now + lease);
    });

    renewal_loop(active, cfg, endpoint, endpoint_tx, status_tx, shutdown_rx).await;
}

/// The lease the renewal timers run on: the granted one, or 30 s when the gateway granted an
/// indefinite (zero) lease.
fn effective_lease(endpoint: &MappedEndpoint) -> Duration {
    if endpoint.lease_duration.is_zero() {
        Duration::from_secs(30)
    } else {
        endpoint.lease_duration
    }
}

async fn remove_mapping(active: ActiveMapping, cfg: &PortMapConfig, external_port: u16) {
    match active.remove(cfg).await {
        Ok(()) => crate::alog!("[portmap] removed mapping for external port {external_port}"),
        Err(e) => crate::alog!(
            "[portmap] failed to remove mapping for external port {external_port}: {e}"
        ),
    }
}

/// Refresh the mapping before its lease expires; delete it on shutdown signal.
async fn renewal_loop(
    mut active: ActiveMapping,
    cfg: PortMapConfig,
    endpoint: MappedEndpoint,
    endpoint_tx: watch::Sender<Option<MappedEndpoint>>,
    status_tx: watch::Sender<PortMapStatus>,
    mut shutdown_rx: oneshot::Receiver<()>,
) {
    let lease = effective_lease(&endpoint);
    let mut expires_at = tokio::time::Instant::now() + lease;
    loop {
        // Renew at ~half the lease so a single missed refresh does not drop the mapping.
        let refresh_in = lease / 2;
        tokio::select! {
            biased;
            _ = &mut shutdown_rx => {
                remove_mapping(active, &cfg, endpoint.external_port).await;
                return;
            }
            _ = tokio::time::sleep_until(expires_at) => {
                crate::alog!("[portmap] mapping lease for external port {} expired; withdrawing endpoint", endpoint.external_port);
                let _ = endpoint_tx.send(None);
                status_tx.send_modify(|s| {
                    s.state = PortMapState::Expired;
                    s.external_ip = None;
                    s.external_port = None;
                    s.expires_at = None;
                });
                return;
            }
            _ = tokio::time::sleep(refresh_in) => {
                match active.renew(&cfg).await {
                    Ok(()) => {
                        expires_at = tokio::time::Instant::now() + lease;
                        status_tx.send_modify(|s| {
                            let now = SystemTime::now();
                            s.last_refresh = Some(now);
                            s.expires_at = Some(now + lease);
                        });
                        crate::alog!("[portmap] renewed mapping for external port {}", endpoint.external_port);
                    }
                    Err(e) => {
                        status_tx.send_modify(|s| s.last_error = Some(e.code()));
                        crate::alog!(
                            "[portmap] failed to renew mapping for external port {}: {e} (continuing)",
                            endpoint.external_port
                        );
                    }
                }
            }
        }
    }
}

/// A live, backend-specific mapping capable of renew/remove.
enum ActiveMapping {
    Upnp(Box<UpnpActive>),
    NatPmp(Box<crab_nat::PortMapping>),
    /// A no-op mapping used by unit tests to exercise the full background flow (publish +
    /// renew + remove) without a real gateway.
    #[cfg(test)]
    Fake(MappedEndpoint),
    #[cfg(test)]
    FakeRenewFailure(MappedEndpoint),
    /// A gateway that maps the port and never answers when asked for its address. The flag is
    /// set when the mapping is removed.
    #[cfg(test)]
    FakeNoIp(
        MappedEndpoint,
        std::sync::Arc<std::sync::atomic::AtomicBool>,
    ),
}

impl ActiveMapping {
    /// The wire protocol in use: PCP and NAT-PMP share a backend but report separately.
    fn protocol(&self) -> &'static str {
        match self {
            ActiveMapping::Upnp(_) => "upnp",
            ActiveMapping::NatPmp(m) => match m.mapping_type() {
                crab_nat::PortMappingType::Pcp { .. } => "pcp",
                crab_nat::PortMappingType::NatPmp => "natpmp",
            },
            #[cfg(test)]
            ActiveMapping::Fake(ep)
            | ActiveMapping::FakeRenewFailure(ep)
            | ActiveMapping::FakeNoIp(ep, _) => ep.backend,
        }
    }

    fn endpoint(&self) -> MappedEndpoint {
        match self {
            ActiveMapping::Upnp(a) => MappedEndpoint {
                external_ip: a.external_ip,
                external_port: a.external_port,
                lease_duration: a.lease,
                backend: "upnp",
            },
            ActiveMapping::NatPmp(m) => MappedEndpoint {
                external_ip: natpmp_external_ip(m),
                external_port: m.external_port().get(),
                lease_duration: Duration::from_secs(u64::from(m.lifetime())),
                backend: "natpmp",
            },
            #[cfg(test)]
            ActiveMapping::Fake(ep) => ep.clone(),
            #[cfg(test)]
            ActiveMapping::FakeRenewFailure(ep) | ActiveMapping::FakeNoIp(ep, _) => ep.clone(),
        }
    }

    /// Ask the gateway for its external address where the mapping did not come with one. Best
    /// effort: a failure does not fail the mapping.
    async fn learn_external_ip(&mut self) {
        match self {
            ActiveMapping::Upnp(a) => a.external_ip = a.gateway.get_external_ip().await.ok(),
            ActiveMapping::NatPmp(_) => {}
            #[cfg(test)]
            ActiveMapping::FakeNoIp(..) => std::future::pending().await,
            #[cfg(test)]
            ActiveMapping::Fake(_) | ActiveMapping::FakeRenewFailure(_) => {}
        }
    }

    async fn renew(&mut self, cfg: &PortMapConfig) -> Result<(), PortMapError> {
        match self {
            ActiveMapping::Upnp(a) => a.renew(cfg).await,
            ActiveMapping::NatPmp(m) => m
                .renew()
                .await
                .map_err(|e| PortMapError::NatPmp(e.to_string())),
            #[cfg(test)]
            ActiveMapping::Fake(_) | ActiveMapping::FakeNoIp(..) => Ok(()),
            #[cfg(test)]
            ActiveMapping::FakeRenewFailure(_) => {
                Err(PortMapError::Upnp("injected renewal failure".into()))
            }
        }
    }

    async fn remove(self, cfg: &PortMapConfig) -> Result<(), PortMapError> {
        match self {
            ActiveMapping::Upnp(a) => a.remove(cfg).await,
            ActiveMapping::NatPmp(m) => (*m)
                .try_drop()
                .await
                .map_err(|(e, _)| PortMapError::NatPmp(e.to_string())),
            #[cfg(test)]
            ActiveMapping::Fake(_) | ActiveMapping::FakeRenewFailure(_) => Ok(()),
            #[cfg(test)]
            ActiveMapping::FakeNoIp(_, removed) => {
                removed.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
    }
}

/// PCP reports the external IP; NAT-PMP proper does not (as part of the map response).
fn natpmp_external_ip(m: &crab_nat::PortMapping) -> Option<IpAddr> {
    match m.mapping_type() {
        crab_nat::PortMappingType::Pcp { external_ip, .. } => Some(external_ip),
        crab_nat::PortMappingType::NatPmp => None,
    }
}

// ---------------------------------------------------------------------------------------------
// UPnP-IGD backend
// ---------------------------------------------------------------------------------------------

type TokioGateway = igd_next::aio::Gateway<igd_next::aio::tokio::Tokio>;

const MAPPING_DESCRIPTION: &str = "outpace peer";

/// The UPnP mapping label: the engine's `AS <device id prefix>` under the AceStream
/// identity, else outpace's own.
fn mapping_description() -> std::borrow::Cow<'static, str> {
    match crate::engine_profile::identity() {
        Some(identity) => identity.port_mapping_description().into(),
        None => MAPPING_DESCRIPTION.into(),
    }
}

struct UpnpMapper;

/// A live UPnP mapping: keeps the discovered gateway for renew/remove without re-searching.
struct UpnpActive {
    gateway: TokioGateway,
    local_addr: SocketAddr,
    external_port: u16,
    external_ip: Option<IpAddr>,
    lease: Duration,
}

impl UpnpActive {
    async fn renew(&self, cfg: &PortMapConfig) -> Result<(), PortMapError> {
        // Re-issue AddPortMapping with the same external port to refresh the lease.
        self.gateway
            .add_port(
                igd_next::PortMappingProtocol::TCP,
                self.external_port,
                self.local_addr,
                cfg.lease_seconds,
                &mapping_description(),
            )
            .await
            .map_err(|e| PortMapError::Upnp(e.to_string()))
    }

    async fn remove(&self, _cfg: &PortMapConfig) -> Result<(), PortMapError> {
        self.gateway
            .remove_port(igd_next::PortMappingProtocol::TCP, self.external_port)
            .await
            .map_err(|e| PortMapError::Upnp(e.to_string()))
    }
}

#[async_trait::async_trait]
impl MapAttempt for UpnpMapper {
    fn name(&self) -> &'static str {
        "upnp"
    }

    async fn attempt(&self, cfg: &PortMapConfig) -> Result<ActiveMapping, PortMapError> {
        let gateway = igd_next::aio::tokio::search_gateway(igd_next::SearchOptions::default())
            .await
            .map_err(|e| PortMapError::Upnp(format!("gateway search: {e}")))?;

        // The local address the gateway should forward to. We bind the peer listener on all
        // interfaces, so tell the gateway to route to our LAN IP on that port.
        let local_ip = local_ip_toward(gateway.addr.ip())
            .ok_or_else(|| PortMapError::NoGateway("could not resolve local LAN IP".to_string()))?;
        let local_addr = SocketAddr::new(local_ip, cfg.internal_port);

        let external_port = cfg.requested_external_port();
        gateway
            .add_port(
                igd_next::PortMappingProtocol::TCP,
                external_port,
                local_addr,
                cfg.lease_seconds,
                &mapping_description(),
            )
            .await
            .map_err(|e| PortMapError::Upnp(e.to_string()))?;

        Ok(ActiveMapping::Upnp(Box::new(UpnpActive {
            gateway,
            local_addr,
            external_port,
            external_ip: None,
            lease: Duration::from_secs(u64::from(cfg.lease_seconds)),
        })))
    }
}

// ---------------------------------------------------------------------------------------------
// NAT-PMP / PCP backend
// ---------------------------------------------------------------------------------------------

struct NatPmpMapper;

#[async_trait::async_trait]
impl MapAttempt for NatPmpMapper {
    fn name(&self) -> &'static str {
        "natpmp"
    }

    async fn attempt(&self, cfg: &PortMapConfig) -> Result<ActiveMapping, PortMapError> {
        let internal_port = NonZeroU16::new(cfg.internal_port)
            .ok_or_else(|| PortMapError::InvalidPort("internal port cannot be 0".to_string()))?;

        // NAT-PMP/PCP needs the gateway IP and (for PCP) our client IP. crab-nat does no
        // gateway discovery, so we derive both from the default route. This is a heuristic
        // (gateway assumed at `.1` of our LAN /24); a router at another address won't be found
        // by the NAT-PMP path. Documented as best-effort; UPnP discovers the real gateway.
        let (client_ip, gateway_ip) = default_route()
            .ok_or_else(|| PortMapError::NoGateway("no default route".to_string()))?;

        let external_port = cfg
            .external_port
            .and_then(NonZeroU16::new)
            .or_else(|| NonZeroU16::new(cfg.internal_port));
        let options = crab_nat::PortMappingOptions {
            external_port,
            lifetime_seconds: Some(cfg.lease_seconds),
            timeout_config: None,
        };

        let mapping = crab_nat::PortMapping::new(
            gateway_ip.into(),
            client_ip,
            crab_nat::InternetProtocol::Tcp,
            internal_port,
            options,
        )
        .await
        .map_err(|e| PortMapError::NatPmp(e.to_string()))?;

        Ok(ActiveMapping::NatPmp(Box::new(mapping)))
    }
}

// ---------------------------------------------------------------------------------------------
// Local/gateway address discovery (heuristic, best-effort)
// ---------------------------------------------------------------------------------------------

/// Resolve the local IP the OS would use to reach `peer` (a gateway, or a LAN renderer when
/// casting). Uses the "connect a UDP socket and read its local address" trick — no packets are
/// sent; the OS just resolves the outbound route.
pub fn local_ip_toward(peer: IpAddr) -> Option<IpAddr> {
    let bind = match peer {
        IpAddr::V4(_) => "0.0.0.0:0",
        IpAddr::V6(_) => "[::]:0",
    };
    let socket = std::net::UdpSocket::bind(bind).ok()?;
    socket.connect(SocketAddr::new(peer, 65535)).ok()?;
    socket.local_addr().ok().map(|a| a.ip())
}

/// Best-effort default route discovery for the NAT-PMP path: returns `(local_ip, gateway_ip)`.
/// The gateway is assumed to sit at `.1` of the local IPv4 /24 — the common home-router layout.
/// Returns `None` for IPv6-only hosts (NAT-PMP is IPv4-oriented here).
fn default_route() -> Option<(IpAddr, Ipv4Addr)> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    // A routable public address so the OS picks the default-route interface. No packet is sent.
    socket.connect("8.8.8.8:80").ok()?;
    let local = socket.local_addr().ok()?.ip();
    match local {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            Some((IpAddr::V4(v4), Ipv4Addr::new(o[0], o[1], o[2], 1)))
        }
        IpAddr::V6(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn backend_parses_all_variants() {
        assert_eq!(
            "auto".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Auto
        );
        assert_eq!(
            "upnp".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Upnp
        );
        assert_eq!(
            "igd".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Upnp
        );
        assert_eq!(
            "natpmp".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Natpmp
        );
        assert_eq!(
            "nat-pmp".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Natpmp
        );
        assert_eq!(
            "pcp".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Natpmp
        );
        assert_eq!(
            "none".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::None
        );
        assert_eq!(
            "off".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::None
        );
    }

    #[test]
    fn backend_parse_is_case_and_space_insensitive() {
        assert_eq!(
            "  AUTO ".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Auto
        );
        assert_eq!(
            "UPnP".parse::<PortMapBackend>().unwrap(),
            PortMapBackend::Upnp
        );
    }

    #[test]
    fn backend_parse_rejects_invalid() {
        let err = "bogus".parse::<PortMapBackend>().unwrap_err();
        assert!(
            err.contains("bogus"),
            "error should name the bad value: {err}"
        );
        assert!("".parse::<PortMapBackend>().is_err());
    }

    #[test]
    fn backend_default_is_auto() {
        assert_eq!(PortMapBackend::default(), PortMapBackend::Auto);
    }

    #[test]
    fn backend_display_roundtrips_through_from_str() {
        for b in [
            PortMapBackend::Auto,
            PortMapBackend::Upnp,
            PortMapBackend::Natpmp,
            PortMapBackend::None,
        ] {
            assert_eq!(b.to_string().parse::<PortMapBackend>().unwrap(), b);
        }
    }

    #[test]
    fn backend_serde_roundtrips_as_lowercase() {
        let json = serde_json::to_string(&PortMapBackend::Natpmp).unwrap();
        assert_eq!(json, "\"natpmp\"");
        let back: PortMapBackend = serde_json::from_str("\"upnp\"").unwrap();
        assert_eq!(back, PortMapBackend::Upnp);
    }

    #[test]
    fn candidates_order_and_membership() {
        assert_eq!(
            PortMapBackend::Auto.candidates(),
            &[Backend::Upnp, Backend::NatPmp]
        );
        assert_eq!(PortMapBackend::Upnp.candidates(), &[Backend::Upnp]);
        assert_eq!(PortMapBackend::Natpmp.candidates(), &[Backend::NatPmp]);
        assert!(PortMapBackend::None.candidates().is_empty());
    }

    #[test]
    fn external_port_override_prefers_override() {
        let cfg = PortMapConfig {
            backend: PortMapBackend::Auto,
            internal_port: 8621,
            external_port: Some(9000),
            lease_seconds: DEFAULT_LEASE_SECONDS,
        };
        assert_eq!(cfg.requested_external_port(), 9000);
    }

    #[test]
    fn external_port_defaults_to_internal_when_no_override() {
        let cfg = PortMapConfig {
            backend: PortMapBackend::Auto,
            internal_port: 8621,
            external_port: None,
            lease_seconds: DEFAULT_LEASE_SECONDS,
        };
        assert_eq!(cfg.requested_external_port(), 8621);
    }

    fn test_cfg() -> PortMapConfig {
        PortMapConfig {
            backend: PortMapBackend::Auto,
            internal_port: 8621,
            external_port: None,
            lease_seconds: DEFAULT_LEASE_SECONDS,
        }
    }

    fn test_endpoint(port: u16) -> MappedEndpoint {
        MappedEndpoint {
            external_ip: None,
            external_port: port,
            lease_duration: Duration::from_secs(DEFAULT_LEASE_SECONDS as u64),
            backend: "fake",
        }
    }

    /// A backend whose gateway call always fails — used to prove the non-fatal path. The call
    /// counter is shared via `Arc` so the test can inspect it after the attempt is boxed.
    struct AlwaysFails {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl MapAttempt for AlwaysFails {
        fn name(&self) -> &'static str {
            "always-fails"
        }
        async fn attempt(&self, _cfg: &PortMapConfig) -> Result<ActiveMapping, PortMapError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(PortMapError::Upnp("injected failure".to_string()))
        }
    }

    /// A backend that succeeds after an optional delay, returning a fake (no-op) mapping.
    struct DelayedOk {
        delay: Duration,
        endpoint: MappedEndpoint,
    }

    struct RenewalFails {
        endpoint: MappedEndpoint,
    }

    #[async_trait::async_trait]
    impl MapAttempt for RenewalFails {
        fn name(&self) -> &'static str {
            "renewal-fails"
        }
        async fn attempt(&self, _cfg: &PortMapConfig) -> Result<ActiveMapping, PortMapError> {
            Ok(ActiveMapping::FakeRenewFailure(self.endpoint.clone()))
        }
    }

    #[async_trait::async_trait]
    impl MapAttempt for DelayedOk {
        fn name(&self) -> &'static str {
            "delayed-ok"
        }
        async fn attempt(&self, _cfg: &PortMapConfig) -> Result<ActiveMapping, PortMapError> {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(ActiveMapping::Fake(self.endpoint.clone()))
        }
    }

    #[tokio::test]
    async fn establish_returns_none_on_injected_failure_without_panicking() {
        let cfg = test_cfg();
        let calls = Arc::new(AtomicUsize::new(0));
        let attempts: Vec<Box<dyn MapAttempt>> = vec![Box::new(AlwaysFails {
            calls: calls.clone(),
        })];
        // Must not panic; must return None; must have actually invoked the gateway call.
        let result = establish(&cfg, &attempts, &watch::channel(PortMapStatus::default()).0).await;
        assert!(result.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn establish_tries_all_candidates_in_order() {
        let cfg = test_cfg();
        let a = Arc::new(AtomicUsize::new(0));
        let b = Arc::new(AtomicUsize::new(0));
        let attempts: Vec<Box<dyn MapAttempt>> = vec![
            Box::new(AlwaysFails { calls: a.clone() }),
            Box::new(AlwaysFails { calls: b.clone() }),
        ];
        let result = establish(&cfg, &attempts, &watch::channel(PortMapStatus::default()).0).await;
        assert!(result.is_none());
        // Both candidates attempted once because the first failed.
        assert_eq!(a.load(Ordering::SeqCst), 1);
        assert_eq!(b.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn establish_with_no_candidates_returns_none() {
        let cfg = test_cfg();
        let attempts: Vec<Box<dyn MapAttempt>> = vec![];
        assert!(
            establish(&cfg, &attempts, &watch::channel(PortMapStatus::default()).0)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn spawn_with_none_backend_is_a_noop() {
        let cfg = PortMapConfig {
            backend: PortMapBackend::None,
            ..test_cfg()
        };
        assert!(spawn_port_mapping(cfg).is_none());
    }

    // Proves startup does not block on gateway discovery: `spawn_with_attempts` returns while
    // the (delayed) attempt is still in flight, so the endpoint is not yet available, and it is
    // then delivered asynchronously via the watch channel.
    #[tokio::test]
    async fn spawn_returns_before_discovery_completes_then_delivers_via_channel() {
        let cfg = test_cfg();
        let attempts: Vec<Box<dyn MapAttempt>> = vec![Box::new(DelayedOk {
            delay: Duration::from_millis(300),
            endpoint: test_endpoint(8621),
        })];
        let handle = spawn_with_attempts(cfg, attempts);
        // Returned immediately: the 300ms attempt cannot have completed synchronously.
        assert!(
            handle.endpoint().is_none(),
            "spawn must not await gateway discovery"
        );
        // Endpoint is delivered once the background task finishes discovery.
        let delivered = tokio::time::timeout(Duration::from_secs(2), handle.wait_for_endpoint())
            .await
            .expect("endpoint should be delivered promptly after discovery");
        assert_eq!(delivered.map(|e| e.external_port), Some(8621));
        // A snapshot read now also sees it.
        assert_eq!(handle.endpoint().map(|e| e.external_port), Some(8621));
        handle.shutdown().await;
    }

    // Shutting down while discovery is still in flight must not panic and must leave no endpoint.
    #[tokio::test]
    async fn shutdown_before_discovery_completes_does_not_panic() {
        let cfg = test_cfg();
        let attempts: Vec<Box<dyn MapAttempt>> = vec![Box::new(DelayedOk {
            delay: Duration::from_secs(30),
            endpoint: test_endpoint(8621),
        })];
        let handle = spawn_with_attempts(cfg, attempts);
        assert!(handle.endpoint().is_none());
        // Should return quickly (the task abandons the 30s discovery on the shutdown signal)
        // and no endpoint is ever produced.
        tokio::time::timeout(Duration::from_secs(2), handle.shutdown())
            .await
            .expect("shutdown must not wait for in-flight discovery");
    }

    // A gateway that mapped the port and then hangs on the address query: the mapping exists, so
    // a shutdown has to delete it.
    #[tokio::test]
    async fn shutdown_during_the_address_query_removes_the_mapping() {
        struct NoIp(Arc<std::sync::atomic::AtomicBool>, MappedEndpoint);
        #[async_trait::async_trait]
        impl MapAttempt for NoIp {
            fn name(&self) -> &'static str {
                "no-ip"
            }
            async fn attempt(&self, _cfg: &PortMapConfig) -> Result<ActiveMapping, PortMapError> {
                Ok(ActiveMapping::FakeNoIp(self.1.clone(), self.0.clone()))
            }
        }
        let removed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let attempt = NoIp(removed.clone(), test_endpoint(8621));
        let handle = spawn_with_attempts(test_cfg(), vec![Box::new(attempt)]);
        // Let the task reach the query; nothing announces that.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(handle.endpoint().is_none());
        assert!(handle.shutdown_within(Duration::from_secs(2)).await);
        assert!(removed.load(Ordering::SeqCst));
    }

    // When every backend fails, the background task ends without an endpoint and the handle's
    // channel reports `None` rather than hanging.
    #[tokio::test]
    async fn all_backends_failing_yields_no_endpoint() {
        let cfg = test_cfg();
        let attempts: Vec<Box<dyn MapAttempt>> = vec![Box::new(AlwaysFails {
            calls: Arc::new(AtomicUsize::new(0)),
        })];
        let handle = spawn_with_attempts(cfg, attempts);
        let delivered = tokio::time::timeout(Duration::from_secs(2), handle.wait_for_endpoint())
            .await
            .expect("wait_for_endpoint must resolve when the task ends");
        assert!(delivered.is_none());
    }

    #[tokio::test]
    async fn renewal_failure_withdraws_endpoint_when_the_granted_lease_expires() {
        let endpoint = MappedEndpoint {
            lease_duration: Duration::from_millis(80),
            ..test_endpoint(48621)
        };
        let handle = spawn_with_attempts(test_cfg(), vec![Box::new(RenewalFails { endpoint })]);
        let mut endpoint_rx = handle.endpoint_receiver();
        endpoint_rx.changed().await.unwrap();
        assert_eq!(
            endpoint_rx.borrow().as_ref().map(|e| e.external_port),
            Some(48621)
        );
        tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                endpoint_rx.changed().await.unwrap();
                if endpoint_rx.borrow().is_none() {
                    break;
                }
            }
        })
        .await
        .expect("expired mapping must be withdrawn");
        assert!(handle.endpoint().is_none());
        handle.shutdown().await;
    }

    /// Wait until the status satisfies `done`, failing after two seconds.
    async fn status_until(
        rx: &mut watch::Receiver<PortMapStatus>,
        done: impl Fn(&PortMapStatus) -> bool,
    ) -> PortMapStatus {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if done(&rx.borrow_and_update()) {
                    return rx.borrow().clone();
                }
                rx.changed().await.expect("status sender alive");
            }
        })
        .await
        .expect("status transition")
    }

    #[test]
    fn error_codes_never_carry_the_message() {
        let cases = [
            (
                PortMapError::Upnp("http://192.0.2.1:5000/ctl".into()),
                "upnp",
            ),
            (PortMapError::NatPmp("192.0.2.1".into()), "natpmp"),
            (
                PortMapError::NoGateway("no default route".into()),
                "no_gateway",
            ),
            (PortMapError::InvalidPort("0".into()), "invalid_port"),
        ];
        for (error, code) in cases {
            assert_eq!(error.code(), code);
        }
    }

    #[tokio::test]
    async fn status_moves_from_probing_to_mapped() {
        let endpoint = MappedEndpoint {
            external_ip: Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7))),
            ..test_endpoint(8621)
        };
        let handle = spawn_with_attempts(
            test_cfg(),
            vec![Box::new(DelayedOk {
                delay: Duration::from_millis(50),
                endpoint,
            })],
        );
        let mut rx = handle.status_receiver();
        assert_eq!(rx.borrow().state, PortMapState::Probing);
        assert_eq!(rx.borrow().protocol, None);
        let status = status_until(&mut rx, |s| s.state == PortMapState::Mapped).await;
        assert_eq!(status.protocol, Some("fake"));
        assert_eq!(status.external_port, Some(8621));
        assert_eq!(
            status.external_ip,
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)))
        );
        assert_eq!(status.lease_seconds, Some(u64::from(DEFAULT_LEASE_SECONDS)));
        assert!(status.last_refresh.is_some());
        assert!(status.expires_at > status.last_refresh);
        assert_eq!(status.last_error, None);
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn status_reports_failed_with_the_last_error_code() {
        let handle = spawn_with_attempts(
            test_cfg(),
            vec![Box::new(AlwaysFails {
                calls: Arc::new(AtomicUsize::new(0)),
            })],
        );
        let mut rx = handle.status_receiver();
        let status = status_until(&mut rx, |s| s.state == PortMapState::Failed).await;
        assert_eq!(status.last_error, Some("upnp"));
        assert_eq!(status.protocol, None);
        assert_eq!(status.external_port, None);
    }

    #[tokio::test]
    async fn status_records_a_successful_renewal() {
        let endpoint = MappedEndpoint {
            lease_duration: Duration::from_millis(60),
            ..test_endpoint(8621)
        };
        let handle = spawn_with_attempts(
            test_cfg(),
            vec![Box::new(DelayedOk {
                delay: Duration::ZERO,
                endpoint,
            })],
        );
        let mut rx = handle.status_receiver();
        let mapped = status_until(&mut rx, |s| s.state == PortMapState::Mapped).await;
        let renewed = status_until(&mut rx, |s| s.last_refresh > mapped.last_refresh).await;
        assert_eq!(renewed.state, PortMapState::Mapped);
        assert_eq!(renewed.last_error, None);
        handle.shutdown().await;
    }

    // Paused time: the failed renewal and the expiry are 40 ms apart, and the watch channel
    // keeps only the latest value, so real time could skip the in-between state.
    #[tokio::test(start_paused = true)]
    async fn status_keeps_the_renewal_error_then_reports_expiry() {
        let endpoint = MappedEndpoint {
            lease_duration: Duration::from_millis(80),
            ..test_endpoint(48621)
        };
        let handle = spawn_with_attempts(test_cfg(), vec![Box::new(RenewalFails { endpoint })]);
        let mut rx = handle.status_receiver();
        let failing = status_until(&mut rx, |s| s.last_error.is_some()).await;
        assert_eq!(failing.state, PortMapState::Mapped);
        assert_eq!(failing.last_error, Some("upnp"));
        let expired = status_until(&mut rx, |s| s.state == PortMapState::Expired).await;
        assert_eq!(expired.external_port, None);
        assert_eq!(expired.expires_at, None);
        assert_eq!(expired.protocol, Some("fake"));
        assert_eq!(expired.last_error, Some("upnp"));
        handle.shutdown().await;
    }
}
