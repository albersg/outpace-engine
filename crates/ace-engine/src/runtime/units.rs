//! The units of the running engine (design sections 5.3 and 5.4): the listeners `relay`, `srt`,
//! `rtmp`, `peer` and `http`, each owning its sockets and tasks, so `POST /engine/reload` can
//! replace one while everything else keeps running, and the declarations `support` and
//! `broadcast_sources`, whose reload starts and stops only what changed.
//!
//! Each listener reload first does everything that can fail (bind the new address, read the passphrase
//! file), touching nothing that runs; then it starts the new listener and stops the old one.
//! The new address is always bound before the old one closes, so a failed bind never costs the
//! engine a listener. When only other settings of a unit change, its address stays open: the
//! relay and the peer unit keep the bound socket, and the new SRT listener shares the old one's.
//!
//! The owner is the serving future. The property store holds a weak reference, so dropping the
//! serving future drops the units, and with them every listener and task.

use super::{
    inbound_admission_from_config, propagate_mapped_announce_port, reachability_status_loop,
    AcceptingGuard, OwnedRtmpListener, RuntimeTasks,
};
use crate::broadcast::{cancelled, BroadcastError};
use crate::broadcast_pull::{validate_source_map, ValidatedSourceConfig};
use crate::config::Config;
use crate::engine_summary::{InboundListener, NetworkCell};
use crate::http::guards::GuardedApp;
use crate::http::BroadcastState;
use crate::props::store::reload::{UnitFailure, Units};
use crate::props::Unit;
use crate::provider::ProviderError;
use crate::relay::{KeyLookup, Relay};
use crate::resolvers::{Resolvers, SharedResolvers};
use crate::srt::SrtService;
use ace_swarm::http_fetch::FetchPolicy;
use ace_swarm::listen::{InboundAdmission, SeedRegistry};
use ace_swarm::portmap::PortMapHandle;
use ace_swarm::reachability::ReachabilityMonitor;
use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch, Mutex};

const BIND_FAILED: UnitFailure = UnitFailure::kept("bind_failed");
/// How long a reload waits for the gateway to delete the old port mapping before it gives up
/// and maps the new one.
const UNMAP_TIMEOUT: Duration = Duration::from_secs(3);

/// What the relay answers from, kept so that a reload can build another [`Relay`].
pub(super) struct RelaySources {
    /// The playback provider's resolvers, replaced by `discovery.resolvers` writes. `None`
    /// without the `ace` network; the relay then has its own.
    pub playback: Option<SharedResolvers>,
    pub own: Arc<Resolvers>,
    /// The provider's `key:` lookup, over the resolvers it has when this is called.
    pub key_lookup: Option<Arc<dyn Fn() -> KeyLookup + Send + Sync>>,
    pub cache_dir: PathBuf,
}

impl RelaySources {
    fn resolvers(&mut self, config: &Config) -> Arc<Resolvers> {
        match &self.playback {
            Some(shared) => shared.current(),
            None => {
                self.own = Arc::new(Resolvers::replacing(&config.resolvers, &self.own));
                self.own.clone()
            }
        }
    }

    /// The relay `settings` asks for, holding what `previous` had cached, else what the cache
    /// file restores.
    pub(super) fn build(
        settings: &crate::relay::RelaySettings,
        resolvers: Arc<Resolvers>,
        key_lookup: Option<KeyLookup>,
        cache_dir: &std::path::Path,
        previous: Option<&Relay>,
    ) -> Arc<Relay> {
        let catalog = Some(crate::relay::signed_catalog());
        let relay = match key_lookup {
            Some(lookup) => Relay::with_dht(settings, resolvers, catalog, lookup, Some(cache_dir)),
            None => Relay::new(settings, resolvers, catalog, Some(cache_dir)),
        };
        if let Some(previous) = previous {
            relay.adopt_cache(previous);
        }
        relay.log_configuration();
        Arc::new(relay)
    }
}

/// What every unit needs besides its own settings.
pub(super) struct Shared {
    pub broadcasts: BroadcastState,
    pub seed_registry: SeedRegistry,
    pub identity: Arc<ace_wire::identity::Identity>,
    pub announce_port: watch::Sender<Option<u16>>,
    /// The reachability monitor, `None` while inbound is off.
    pub reachability: watch::Sender<Option<Arc<ReachabilityMonitor>>>,
    pub relay_sources: RelaySources,
    pub network: NetworkCell,
    pub cast: Arc<crate::cast::CastService>,
    pub data_dir: PathBuf,
    pub support: Arc<crate::support::SupportService>,
}

/// The running listeners. Locked for one start, reload or stop at a time.
pub(super) struct ListenerUnits {
    running: Mutex<Running>,
}

struct Running {
    /// Set when shutdown begins: no unit starts or reloads afterwards.
    closed: bool,
    shared: Shared,
    admission: InboundAdmission,
    relay: Option<RelayUnit>,
    srt: Option<SrtUnit>,
    /// The last SRT listener ended without confirming its native cleanup, and none followed it.
    srt_unconfirmed: bool,
    /// The completion of the current SRT listener, for the supervisor that stops the engine
    /// when it ends by itself. `None` while there is none or a reload replaces it.
    srt_completion: watch::Sender<Option<watch::Receiver<bool>>>,
    rtmp: Option<OwnedRtmpListener>,
    inbound: Option<Inbound>,
    /// One monitor for every inbound listener in turn: playback sessions keep reporting to it
    /// across a reload. `None` until inbound is first on.
    monitor: Option<Arc<ReachabilityMonitor>>,
    mapping: Mapping,
    /// The `broadcast.sources` declarations in force, by name: attached at startup or by a
    /// reload. Whether one is still attached is the registry's to know, the API can detach it.
    sources: BTreeMap<String, ValidatedSourceConfig>,
    /// Declared sources a reload failed to stop: the registry may still be stopping them, so
    /// each reload waits for them again before it starts anything under their names.
    retiring: BTreeMap<String, ValidatedSourceConfig>,
    /// A sources reload has begun detaching or attaching and has not finished.
    changing_sources: bool,
    http: Option<HttpListener>,
    /// Replaced HTTP listeners that still serve connections they accepted.
    draining: Vec<HttpListener>,
    /// The API every HTTP connection is served with; `None` until serving starts.
    app: Option<watch::Sender<GuardedApp>>,
    /// Closes when the serving future ends; every HTTP listener then stops accepting, even
    /// while a reload holds this state.
    serving: watch::Receiver<()>,
}

/// Held by the serving future: dropping it stops HTTP admission at once.
#[must_use]
pub(super) struct Serving(#[allow(dead_code)] watch::Sender<()>);

struct RelayUnit {
    relay: Arc<Relay>,
    listener: Arc<TcpListener>,
    tasks: RuntimeTasks,
}

struct SrtUnit {
    requested: SocketAddr,
    service: SrtService,
}

struct Inbound {
    requested: SocketAddr,
    bound: SocketAddr,
    monitor: Arc<ReachabilityMonitor>,
    /// The accept loop, its connections and the rechoke timer.
    tasks: RuntimeTasks,
}

/// The gateway port mapping and the tasks that read it.
#[derive(Default)]
struct Mapping {
    handle: Option<PortMapHandle>,
    /// The reachability status loop and, with a mapping, the announce port follower.
    tasks: RuntimeTasks,
}

impl ListenerUnits {
    pub(super) fn new(shared: Shared, config: &Config) -> Arc<Self> {
        Arc::new(Self {
            running: Mutex::new(Running {
                closed: false,
                // One admission domain for every inbound listener: each counts against the
                // same connection limit.
                admission: inbound_admission_from_config(&shared.seed_registry, config),
                shared,
                relay: None,
                srt: None,
                srt_unconfirmed: false,
                srt_completion: watch::channel(None).0,
                rtmp: None,
                inbound: None,
                monitor: None,
                mapping: Mapping::default(),
                sources: BTreeMap::new(),
                retiring: BTreeMap::new(),
                changing_sources: false,
                http: None,
                draining: Vec::new(),
                app: None,
                serving: watch::channel(()).1,
            }),
        })
    }

    /// Start the peer unit at startup.
    pub(super) async fn start_peer(&self, config: &Config) -> io::Result<()> {
        let mut running = self.running.lock().await;
        if !config.enable_inbound {
            return Ok(());
        }
        let listener = TcpListener::bind(config.peer_listen).await?;
        // The monitor the provider was built with.
        let monitor = running
            .shared
            .reachability
            .borrow()
            .clone()
            .unwrap_or_default();
        running.monitor = Some(monitor.clone());
        eprintln!(
            "outpace: inbound seeding ENABLED on {} (max {} peers)",
            config.peer_listen, config.max_inbound_peers
        );
        if config.enable_port_mapping {
            eprintln!(
                "outpace: port mapping ENABLED (backend={}, internal port {}); resolving gateway in background",
                config.port_map_backend,
                listener.local_addr()?.port()
            );
        }
        let bound = listener.local_addr()?;
        running.inbound = Some(running.start_inbound(listener, bound, config, monitor));
        running.start_mapping(config).await;
        Ok(())
    }

    pub(super) async fn start_relay(&self, relay: Arc<Relay>) -> io::Result<SocketAddr> {
        let listener = TcpListener::bind(relay.bind()).await?;
        let bound = listener.local_addr().unwrap_or(relay.bind());
        self.running.lock().await.relay = Some(RelayUnit::start(relay, Arc::new(listener)));
        Ok(bound)
    }

    pub(super) async fn start_srt(
        &self,
        config: crate::srt::config::PreparedConfig,
    ) -> io::Result<Option<SocketAddr>> {
        let mut running = self.running.lock().await;
        let requested = config.bind;
        let service = SrtService::open(config, running.shared.broadcasts.clone(), true).await?;
        let bound = service.local_addr();
        running.watch_srt(SrtUnit { requested, service });
        Ok(bound)
    }

    /// `checked` fails when the address cannot be bound; otherwise that is only logged.
    pub(super) async fn start_rtmp(
        &self,
        bind: SocketAddr,
        checked: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut running = self.running.lock().await;
        let broadcasts = running.shared.broadcasts.clone();
        running.rtmp = Some(if checked {
            OwnedRtmpListener::start_checked(bind, broadcasts).await?
        } else {
            OwnedRtmpListener::start(bind, broadcasts)
        });
        Ok(())
    }

    /// Attach the declared broadcast sources at startup, in name order.
    pub(super) async fn start_sources(
        &self,
        sources: BTreeMap<String, ValidatedSourceConfig>,
    ) -> Result<(), BroadcastError> {
        let mut running = self.running.lock().await;
        for (name, config) in sources {
            let broadcasts = &running.shared.broadcasts;
            broadcasts.attach_source(&name, config.clone()).await?;
            running.sources.insert(name, config);
        }
        Ok(())
    }

    /// Serve `app` on `listener`, which startup bound before anything else used the network.
    /// HTTP stops accepting when the returned guard drops.
    pub(super) async fn start_http(&self, listener: TcpListener, app: GuardedApp) -> Serving {
        let (serving, ended) = watch::channel(());
        let mut running = self.running.lock().await;
        running.serving = ended;
        running.app = Some(watch::channel(app).0);
        if let Ok(bound) = listener.local_addr() {
            let data_dir = running.shared.data_dir.clone();
            let _ = tokio::task::spawn_blocking(move || {
                crate::healthcheck::record_startup_address(&data_dir, bound)
            })
            .await;
        }
        running.serve_http(listener).await;
        Serving(serving)
    }

    /// The current SRT listener's completion, for the supervisor.
    pub(super) async fn srt_completion(&self) -> watch::Receiver<Option<watch::Receiver<bool>>> {
        self.running.lock().await.srt_completion.subscribe()
    }

    /// Begin shutdown: refuse reloads and cancel every unit but `http`, which keeps answering
    /// until the sessions it streams have stopped. Waits for a unit being reloaded.
    pub(super) async fn begin_stop(&self) {
        let mut running = self.running.lock().await;
        running.closed = true;
        if let Some(srt) = &running.srt {
            srt.service.stop_signal().cancel();
        }
        if let Some(rtmp) = &running.rtmp {
            rtmp.cancel.send_replace(true);
        }
        running.mapping.tasks.cancel.send_replace(true);
        if let Some(inbound) = &running.inbound {
            inbound.tasks.cancel.send_replace(true);
        }
        if let Some(relay) = &running.relay {
            relay.tasks.cancel.send_replace(true);
        }
    }

    /// Stop accepting HTTP and wait until every connection, old listeners' included, is done.
    pub(super) async fn drain_http(&self) {
        // Taken out of the lock: a reload request on one of these connections may be waiting
        // for it. Each stays owned here until it finished, so dropping this future aborts it.
        let mut listeners = {
            let mut running = self.running.lock().await;
            running.closed = true;
            let mut listeners = std::mem::take(&mut running.draining);
            listeners.extend(running.http.take());
            listeners
        };
        for listener in &listeners {
            listener.stop.send_replace(true);
        }
        for listener in &mut listeners {
            let _ = (&mut listener.task).await;
        }
    }

    /// Stop every unit and join its tasks. An error means the SRT listener's native cleanup was
    /// not confirmed.
    pub(super) async fn shutdown(&self) -> io::Result<()> {
        self.begin_stop().await;
        let mut running = self.running.lock().await;
        let deadline = running.shared.broadcasts.registry.cleanup_deadline();
        if let Some(rtmp) = &mut running.rtmp {
            rtmp.stop(deadline).await;
        }
        let srt = running.stop_srt().await;
        running.mapping.tasks.shutdown().await;
        if let Some(inbound) = &mut running.inbound {
            inbound.tasks.shutdown().await;
        }
        if let Some(relay) = &mut running.relay {
            relay.tasks.shutdown().await;
        }
        srt
    }
}

impl Units for ListenerUnits {
    fn reload(
        self: Arc<Self>,
        unit: Unit,
        config: Arc<Config>,
    ) -> BoxFuture<'static, Result<(), UnitFailure>> {
        Box::pin(async move {
            let mut running = self.running.lock().await;
            if running.closed {
                return Err(UnitFailure::kept("shutting_down"));
            }
            match unit {
                Unit::Relay => running.reload_relay(&config).await,
                Unit::Srt => running.reload_srt(&config).await,
                Unit::Rtmp => running.reload_rtmp(&config).await,
                Unit::Peer => running.reload_peer(&config).await,
                Unit::Http => running.reload_http(&config).await,
                // The declaration units can wait for a source to stop. Shutdown waits for this
                // lock and stops every source itself, so it ends that wait.
                Unit::Support | Unit::BroadcastSources => {
                    let registry = &running.shared.broadcasts.registry;
                    let mut stopping = registry.service_cancellation();
                    let support = running.shared.support.clone();
                    let result = tokio::select! {
                        biased;
                        () = cancelled(&mut stopping) => Err(UnitFailure::kept("shutting_down")),
                        result = running.reload_declarations(unit, &config) => result,
                    };
                    // Shutdown came after some declarations had already been stopped or started.
                    let changed = match unit {
                        Unit::Support => support.replacing(),
                        _ => std::mem::take(&mut running.changing_sources),
                    };
                    match result {
                        Err(failure) if changed => Err(UnitFailure {
                            code: failure.code,
                            kept: "partial",
                        }),
                        result => result,
                    }
                }
            }
        })
    }
}

/// Bind `address` for `unit`, logging why it cannot be bound.
async fn bind(unit: &str, address: SocketAddr) -> Result<TcpListener, UnitFailure> {
    TcpListener::bind(address).await.map_err(|error| {
        crate::alog!("[props] reload of {unit}: cannot bind {address}: {error}");
        BIND_FAILED
    })
}

/// Log why declared source `name` failed, and return the code to report.
fn source_failure(name: &str, error: BroadcastError) -> &'static str {
    let code = match error {
        BroadcastError::ServiceStopping => "shutting_down",
        error => error.code(),
    };
    crate::alog!("[props] reload of broadcast_sources: {name}: {code}");
    code
}

impl Running {
    async fn reload_declarations(
        &mut self,
        unit: Unit,
        config: &Config,
    ) -> Result<(), UnitFailure> {
        match unit {
            Unit::Support => self.reload_support(config).await,
            _ => self.reload_sources(config).await,
        }
    }

    async fn reload_support(&self, config: &Config) -> Result<(), UnitFailure> {
        let support = &self.shared.support;
        support
            .apply(&config.support_sources)
            .await
            .map_err(|error| match error {
                // The service or the manager has closed.
                ProviderError::NotFound => UnitFailure::kept("shutting_down"),
                _ => UnitFailure::kept("invalid_config"),
            })?;
        crate::alog!("[support] {} declared source(s)", support.count());
        Ok(())
    }

    /// Detach the sources whose declaration was removed, attach the new ones and replace the
    /// changed ones. Names whose declaration did not change are not touched, whatever the API did
    /// to them, and a source attached through the API is never replaced or detached.
    ///
    /// Everything is checked before the first source stops. What fails after that (a publisher
    /// that took the name in between, a failed write) leaves only that name without its source:
    /// the others are applied, and the next reload tries the name again.
    async fn reload_sources(&mut self, config: &Config) -> Result<(), UnitFailure> {
        let policy = FetchPolicy {
            allow_non_global: config.allow_non_global_broadcast_source,
        };
        let declared = validate_source_map(&config.broadcast_sources, policy)
            .map_err(|_| UnitFailure::kept("invalid_config"))?;
        let broadcasts = self.shared.broadcasts.clone();
        // A retirement that timed out is done once the registry has finished its cleanup. It is
        // never detached again: the name may have a new source by now, attached over the API.
        let registry = &broadcasts.registry;
        self.retiring
            .retain(|name, _| registry.source_detach_pending(name));
        let added: Vec<_> = declared
            .iter()
            .filter(|(name, config)| self.sources.get(*name) != Some(config))
            .collect();
        let mut labels = BTreeMap::new();
        for (name, config) in &added {
            // Checked when it is attached, once its old source has stopped.
            if self.retiring.contains_key(*name) {
                continue;
            }
            broadcasts
                .registry
                .check_source(
                    name,
                    config,
                    self.sources.get(*name),
                    broadcasts.store_bytes(),
                    &mut labels,
                )
                .map_err(|error| UnitFailure::kept(source_failure(name, error)))?;
        }
        let mut failed = self
            .retiring
            .keys()
            .next()
            .map(|name| source_failure(name, BroadcastError::CleanupTimeout));
        self.changing_sources = true;
        let retired = self
            .sources
            .iter()
            .filter(|(name, config)| declared.get(*name) != Some(config))
            .map(|(name, config)| {
                let (registry, name, config) = (&broadcasts.registry, name.clone(), config.clone());
                async move {
                    let detached = registry.detach_source_of(&name, &config).await;
                    (name, config, detached)
                }
            });
        for (name, config, detached) in futures::future::join_all(retired).await {
            self.sources.remove(&name);
            if let Err(error) = detached {
                failed = failed.or(Some(source_failure(&name, error)));
                self.retiring.insert(name, config);
            }
        }
        for (name, config) in added {
            // Its old source has not finished stopping.
            if self.retiring.contains_key(name) {
                continue;
            }
            match broadcasts.attach_source(name, config.clone()).await {
                Ok(_) => {
                    self.sources.insert(name.clone(), config.clone());
                }
                Err(error) => failed = failed.or(Some(source_failure(name, error))),
            }
        }
        self.changing_sources = false;
        match failed {
            Some(code) => Err(UnitFailure {
                code,
                kept: "partial",
            }),
            None => {
                crate::alog!("[broadcast] {} declared source(s)", self.sources.len());
                Ok(())
            }
        }
    }

    async fn reload_relay(&mut self, config: &Config) -> Result<(), UnitFailure> {
        let Some(settings) = config.relay.clone() else {
            if let Some(old) = self.relay.take() {
                old.stop().await;
            }
            crate::alog!("[relay] stopped");
            return Ok(());
        };
        let listener = match &self.relay {
            Some(running) if running.relay.bind() == settings.bind => running.listener.clone(),
            _ => Arc::new(bind("relay", settings.bind).await?),
        };
        // Connections to the new address wait in its backlog until the old relay has finished
        // and released the cache directory, which only one relay may hold.
        let previous = match self.relay.take() {
            Some(old) => Some(old.stop().await),
            None => None,
        };
        let sources = &mut self.shared.relay_sources;
        let resolvers = sources.resolvers(config);
        let key_lookup = sources.key_lookup.as_ref().map(|lookup| lookup());
        let cache_dir = sources.cache_dir.clone();
        let bound = listener.local_addr().unwrap_or(settings.bind);
        let built = tokio::task::spawn_blocking(move || {
            let previous = previous.as_deref();
            RelaySources::build(&settings, resolvers, key_lookup, &cache_dir, previous)
        })
        .await;
        let Ok(relay) = built else {
            return Err(UnitFailure {
                code: "start_failed",
                kept: "none",
            });
        };
        self.relay = Some(RelayUnit::start(relay, listener));
        crate::alog!("[relay] listening on http://{bound}/v1");
        Ok(())
    }

    async fn reload_srt(&mut self, config: &Config) -> Result<(), UnitFailure> {
        let prepared = config.srt.prepare(cfg!(feature = "srt")).map_err(|error| {
            crate::alog!("[props] reload of srt: {error}");
            UnitFailure::kept("invalid_config")
        })?;
        let Some(mut prepared) = prepared else {
            self.stop_srt().await.map_err(|_| UnitFailure {
                code: "cleanup_failed",
                kept: "none",
            })?;
            crate::alog!("[srt] ingest stopped");
            return Ok(());
        };
        let requested = prepared.bind;
        let broadcasts = self.shared.broadcasts.clone();
        // The address already open: bind the new listener next to the old one (libsrt lets
        // sockets of one process share it) and start listening once the old one has closed, so
        // the port is never released to another process.
        let shared = self.srt.as_ref().and_then(|srt| {
            (srt.requested == requested)
                .then(|| srt.service.local_addr())
                .flatten()
        });
        let failed = |error: io::Error| {
            crate::alog!("[props] reload of srt: {error}");
            BIND_FAILED
        };
        let service = match shared {
            Some(address) => {
                prepared.bind = address;
                let mut service = SrtService::open(prepared, broadcasts, false)
                    .await
                    .map_err(failed)?;
                // A listener that did not go away fails the next step.
                let _ = self.stop_srt().await;
                if let Err(error) = service.listen().await {
                    crate::alog!("[props] reload of srt: {error}");
                    let _ = service.shutdown().await;
                    return Err(UnitFailure {
                        code: "listen_failed",
                        kept: "none",
                    });
                }
                service
            }
            None => {
                let service = SrtService::open(prepared, broadcasts, true)
                    .await
                    .map_err(failed)?;
                // The new address serves either way.
                let _ = self.stop_srt().await;
                service
            }
        };
        if let Some(address) = service.local_addr() {
            crate::alog!("[srt] encrypted ingest listening on {address}");
        }
        self.watch_srt(SrtUnit { requested, service });
        Ok(())
    }

    /// Make `unit` the running SRT listener, whose unexpected end stops the engine.
    fn watch_srt(&mut self, unit: SrtUnit) {
        self.srt_completion
            .send_replace(unit.service.completion_receiver());
        self.srt = Some(unit);
        self.srt_unconfirmed = false;
    }

    /// Close the SRT listener and its connections. Broadcasts keep their identity. An error
    /// means that the native cleanup was not confirmed, now or before: that never changes, so
    /// turning SRT off again must not succeed on that account.
    async fn stop_srt(&mut self) -> io::Result<()> {
        // First, so the supervisor does not take this for an unexpected exit.
        self.srt_completion.send_replace(None);
        if let Some(mut old) = self.srt.take() {
            if let Err(error) = old.service.shutdown().await {
                crate::alog!("[srt] stopped listener: {error}");
                self.srt_unconfirmed = true;
            }
        }
        if self.srt_unconfirmed {
            return Err(io::Error::other("srt_cleanup_unconfirmed"));
        }
        Ok(())
    }

    async fn reload_rtmp(&mut self, config: &Config) -> Result<(), UnitFailure> {
        let bind = config.rtmp_bind;
        let listener = OwnedRtmpListener::start_checked(bind, self.shared.broadcasts.clone())
            .await
            .map_err(|_| {
                crate::alog!("[props] reload of rtmp: cannot bind {bind}");
                BIND_FAILED
            })?;
        // Publishers connected to the old listener are tasks of their own and keep publishing.
        if let Some(mut old) = self.rtmp.replace(listener) {
            // Not the registry's `cleanup_deadline`: asking for that one starts the engine's own
            // shutdown grace, which would have run out by the time the engine stops.
            old.stop(tokio::time::Instant::now() + crate::broadcast::CLEANUP_GRACE)
                .await;
        }
        crate::alog!("[rtmp] ingest listening on rtmp://{bind}/live/<name>");
        Ok(())
    }

    async fn reload_peer(&mut self, config: &Config) -> Result<(), UnitFailure> {
        let keep = config.enable_inbound
            && self
                .inbound
                .as_ref()
                .is_some_and(|inbound| inbound.requested == config.peer_listen);
        // Bound now, so that a failure changes nothing; peers that dial it wait in its backlog
        // until the old listener has stopped.
        let replacement = if config.enable_inbound && !keep {
            let listener = bind("peer", config.peer_listen).await?;
            let bound = listener.local_addr().map_err(|_| BIND_FAILED)?;
            Some((listener, bound))
        } else {
            None
        };
        // The old mapping is deleted before another one is asked for: both can use the same
        // external port. Its follower stops first, so it cannot announce a stale port.
        self.mapping.stop().await;
        if !keep {
            if let Some(mut old) = self.inbound.take() {
                old.tasks.shutdown().await;
            }
            let monitor = self.monitor.get_or_insert_default().clone();
            // That peers reached the old address says nothing about the new one.
            monitor.listener_moved();
            if let Some((listener, bound)) = replacement {
                self.inbound = Some(self.start_inbound(listener, bound, config, monitor));
            }
        }
        match &self.inbound {
            Some(inbound) => crate::alog!("[inbound] listening on {}", inbound.bound),
            None => {
                ace_swarm::engine_profile::set_listen_port(config.peer_listen.port());
                self.shared.reachability.send_replace(None);
                crate::alog!("[inbound] stopped");
            }
        }
        self.start_mapping(config).await;
        Ok(())
    }

    /// Accept inbound peers on `listener`.
    fn start_inbound(
        &self,
        listener: TcpListener,
        bound: SocketAddr,
        config: &Config,
        monitor: Arc<ReachabilityMonitor>,
    ) -> Inbound {
        // Signed handshakes advertise the port we actually listen on.
        ace_swarm::engine_profile::set_listen_port(bound.port());
        let registry = self.shared.seed_registry.clone();
        if config.adopt_inbound {
            registry.enable_inbound_adoption();
        }
        self.shared.reachability.send_replace(Some(monitor.clone()));
        let accepting = Arc::new(AtomicBool::new(true));
        self.shared.network.update(|network| {
            network.set_inbound(Some(InboundListener {
                bound,
                accepting: accepting.clone(),
            }));
            network.set_reachability(Some(monitor.clone()));
            // The mapping before this one led to another listener; `start_mapping` follows.
            network.set_port_mapping(config.port_map_backend, None);
        });
        let mut tasks = RuntimeTasks::default();
        let rechoke = registry.clone();
        let admission = self.admission.clone();
        let identity = self.shared.identity.clone();
        let listener_monitor = monitor.clone();
        tasks.spawn_until(move |cancel| async move {
            // Clears `accepting` however the accept loop ends, including cancellation.
            let _accepting = AcceptingGuard(accepting);
            ace_swarm::listen::PeerListener::serve_with_policy_until(
                listener,
                registry,
                ace_wire::handshake::random_peer_id(),
                [0u8; 8],
                admission,
                identity,
                Some(listener_monitor),
                cancel,
            )
            .await;
        });
        tasks.spawn(async move {
            // BitTorrent's classic rechoke cadence is ~10s; rotate the optimistic-unchoke slot on
            // that beat so newcomers periodically get a turn even on a saturated stream.
            let mut ticker = tokio::time::interval(Duration::from_secs(10));
            loop {
                ticker.tick().await;
                rechoke.rechoke_all();
            }
        });
        Inbound {
            requested: config.peer_listen,
            bound,
            monitor,
            tasks,
        }
    }

    /// Announce the inbound port, map it on the gateway when asked to, and report
    /// reachability. Best effort: gateway discovery runs in the background and a failure is
    /// only logged.
    async fn start_mapping(&mut self, config: &Config) {
        let Some(inbound) = &self.inbound else {
            self.announce(None);
            self.shared.network.update(|network| {
                network.set_inbound(None);
                network.set_reachability(None);
                network.set_port_mapping(config.port_map_backend, None);
            });
            return;
        };
        let port = inbound.bound.port();
        self.announce(Some(port));
        self.shared.broadcasts.announce_waiting().await;
        let handle = config.enable_port_mapping.then(|| {
            ace_swarm::portmap::spawn_port_mapping(ace_swarm::portmap::PortMapConfig {
                backend: config.port_map_backend,
                internal_port: port,
                external_port: config.port_map_external_port,
                lease_seconds: ace_swarm::portmap::DEFAULT_LEASE_SECONDS,
            })
        });
        let handle = handle.flatten();
        let mut tasks = RuntimeTasks::default();
        if let Some(handle) = &handle {
            tasks.spawn(propagate_mapped_announce_port(
                handle.endpoint_receiver(),
                self.shared.announce_port.clone(),
                port,
            ));
        }
        // Public-reachability status (issue #22), only while there is a listener that could be
        // reached. The mapping's endpoint feeds the `yourip` vs mapped-IP cross-check.
        tasks.spawn(reachability_status_loop(
            inbound.monitor.clone(),
            handle.as_ref().map(PortMapHandle::endpoint_receiver),
            port,
        ));
        self.shared.network.update(|network| {
            network.set_port_mapping(
                config.port_map_backend,
                handle.as_ref().map(PortMapHandle::status_receiver),
            );
        });
        self.mapping = Mapping { handle, tasks };
    }

    /// The port trackers, the DHT and peers are told; `None` without an inbound listener.
    fn announce(&self, port: Option<u16>) {
        self.shared.announce_port.send_if_modified(|announced| {
            let changed = *announced != port;
            *announced = port;
            changed
        });
    }

    async fn reload_http(&mut self, config: &Config) -> Result<(), UnitFailure> {
        let listener = bind("http", config.bind).await?;
        // Before anything changes: a move that `outpace healthcheck` cannot follow would make a
        // container look dead.
        if let Ok(bound) = listener.local_addr() {
            let data_dir = self.shared.data_dir.clone();
            let recorded = tokio::task::spawn_blocking(move || {
                crate::healthcheck::record_address(&data_dir, bound)
            })
            .await
            .map_err(io::Error::other)
            .flatten();
            if let Err(error) = recorded {
                crate::alog!(
                    "[props] reload of http: cannot record the new address in the data directory: {error}"
                );
                return Err(UnitFailure::kept("record_failed"));
            }
        }
        self.serve_http(listener).await;
        Ok(())
    }

    /// Serve the API on `listener`, tell casting its address, and stop accepting on the listener before it. Connections that one accepted run to
    /// completion, the reload request itself among them, so they are not waited for here.
    async fn serve_http(&mut self, listener: TcpListener) {
        let Some(app) = &self.app else { return };
        let bound = listener.local_addr().ok();
        if let Some(bound) = bound {
            self.shared.cast.set_http_bind(bound);
        }
        let started = HttpListener::start(listener, app.subscribe(), self.serving.clone());
        let Some(mut old) = self.http.replace(started) else {
            return;
        };
        old.stop.send_replace(true);
        // Resolves (with an error) when the accept loop drops the old socket.
        let _ = (&mut old.closed).await;
        self.draining
            .retain(|listener| !listener.task.is_finished());
        self.draining.push(old);
        if let Some(bound) = bound {
            crate::alog!("[http] listening on http://{bound}");
        }
    }
}

impl RelayUnit {
    fn start(relay: Arc<Relay>, listener: Arc<TcpListener>) -> Self {
        let mut tasks = RuntimeTasks::default();
        let (serving, socket) = (relay.clone(), listener.clone());
        tasks.spawn_until(move |cancel| serving.serve_shared(socket, cancel));
        Self {
            relay,
            listener,
            tasks,
        }
    }

    /// Let open requests finish (bounded), write the cache file and release its directory.
    /// Returns the relay for what it still holds in memory.
    async fn stop(self) -> Arc<Relay> {
        let Self {
            relay,
            listener,
            mut tasks,
        } = self;
        // Unless the next relay takes the socket over, the accept loop's reference is now the
        // last one, so the address closes before the open requests are waited for.
        drop(listener);
        tasks.shutdown().await;
        let closing = relay.clone();
        let _ = tokio::task::spawn_blocking(move || closing.close_cache()).await;
        relay
    }
}

impl Mapping {
    async fn stop(&mut self) {
        self.tasks.shutdown().await;
        if let Some(handle) = self.handle.take() {
            if !handle.shutdown_within(UNMAP_TIMEOUT).await {
                crate::alog!("[portmap] the gateway did not confirm removing the old mapping");
            }
        }
    }
}

/// One HTTP accept loop and the connections it accepted.
struct HttpListener {
    /// True stops accepting and lets each connection finish its request. Dropping it does too.
    stop: watch::Sender<bool>,
    /// Ends when every connection is done.
    task: tokio::task::JoinHandle<()>,
    /// Resolves when the listening socket is closed.
    closed: oneshot::Receiver<()>,
}

impl HttpListener {
    fn start(
        listener: TcpListener,
        app: watch::Receiver<GuardedApp>,
        mut serving: watch::Receiver<()>,
    ) -> Self {
        let (stop, mut stopping) = watch::channel(false);
        let (open, closed) = oneshot::channel();
        let listener = OpenListener {
            listener,
            _open: open,
        };
        let serving =
            axum::serve(listener, ConnectionApp(app)).with_graceful_shutdown(async move {
                tokio::select! {
                    _ = stopping.wait_for(|stop| *stop) => {}
                    // Nothing is ever sent: this ends when the serving future does.
                    _ = serving.changed() => {}
                }
            });
        let task = tokio::spawn(async move {
            let _ = serving.await;
        });
        Self { stop, task, closed }
    }
}

impl Drop for HttpListener {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        self.task.abort();
    }
}

/// A listener whose `_open` end drops right after the socket.
struct OpenListener {
    listener: TcpListener,
    _open: oneshot::Sender<()>,
}

impl axum::serve::Listener for OpenListener {
    type Io = tokio::net::TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        axum::serve::Listener::accept(&mut self.listener).await
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

/// Gives each new connection the API served now (one `watch` read per connection, design
/// section 5.3); a connection keeps the one it started with.
struct ConnectionApp(watch::Receiver<GuardedApp>);

impl tower_service::Service<axum::serve::IncomingStream<'_, OpenListener>> for ConnectionApp {
    type Response = PeerApp;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<PeerApp, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, stream: axum::serve::IncomingStream<'_, OpenListener>) -> Self::Future {
        std::future::ready(Ok(PeerApp {
            app: self.0.borrow().clone(),
            peer: *stream.remote_addr(),
        }))
    }
}

/// The API for one connection: requests carry its TCP peer address, which `/streams` reports
/// for each subscription.
#[derive(Clone)]
struct PeerApp {
    app: GuardedApp,
    peer: SocketAddr,
}

impl tower_service::Service<axum::extract::Request> for PeerApp {
    type Response = axum::response::Response;
    type Error = std::convert::Infallible;
    type Future = <GuardedApp as tower_service::Service<axum::extract::Request>>::Future;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.app.poll_ready(cx)
    }

    fn call(&mut self, mut request: axum::extract::Request) -> Self::Future {
        request
            .extensions_mut()
            .insert(axum::extract::ConnectInfo(self.peer));
        self.app.call(request)
    }
}

#[cfg(test)]
#[path = "tests_units.rs"]
mod tests;
