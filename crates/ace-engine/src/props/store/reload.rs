//! `POST /engine/reload` and `SIGHUP` (design sections 4.4, 5.3 and 5.4): apply the pending
//! changes of the units ([`UNITS`]: the listeners, the support sources and the broadcast
//! sources) to the running engine.
//!
//! A reload holds the store's writer lock for its whole duration, and writes, saves and other
//! reloads are refused meanwhile ([`PropertyStore::acquire`]). It runs in a task of its own, so
//! a client that hangs up never leaves it half done. It:
//!
//! 1. with `reread_file`, reads the config file again and validates the result like a write. A
//!    broken file changes nothing. Live properties the file changed apply at once; values set
//!    through the API keep winning;
//! 2. reloads each unit with pending changes, in [`UNITS`] order. The configuration the engine
//!    would then run (its effective values with that unit's pending ones) is checked first; a
//!    unit it does not pass for is held, not tried, or fails when it passed as the change was
//!    made. The running side ([`Units::reload`]) applies
//!    it in two phases, so a unit that fails keeps its old listener and its changes stay pending;
//! 3. commits each reloaded unit on its own, after it runs: a reader that sees the new revision
//!    also sees the engine using it.
//!
//! Only a pending property is ever copied into the running configuration, so a field an embedder
//! set in its [`Config`] without any layer survives a reload. `discovery.resolvers` held for its
//! token source ([`super::token_held`]) stays held: no reload applies it.

use super::save::WriterState;
use super::{
    check, evaluate, index_of, preflight_audio, PatchError, PropertyStore, State,
    MAX_BLOCKER_TRIALS,
};
use crate::config::Config;
use crate::props::layers::{FileLayer, Layers};
use crate::props::report::unit_name;
use crate::props::{Apply, Prop, Unit, PROPS};
use futures::future::BoxFuture;
use serde_json::{json, Map, Value as JsonValue};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::sync::{Arc, Weak};

/// The units a reload can rebuild, in the order it does: `http` last, so the response reports
/// every other unit before the API address can change.
pub const UNITS: [Unit; 7] = [
    Unit::Relay,
    Unit::Support,
    Unit::BroadcastSources,
    Unit::Srt,
    Unit::Rtmp,
    Unit::Peer,
    Unit::Http,
];

/// The unit whose reload applies a change to `prop`, if it has one.
pub fn unit_of(prop: &Prop) -> Option<Unit> {
    match prop.apply {
        Apply::Reload(unit) if UNITS.contains(&unit) => Some(unit),
        _ => None,
    }
}

/// The running units, as the store sees them.
pub trait Units: Send + Sync {
    /// Make `unit` run `config`. Binds and reads everything it needs first, so on failure the
    /// unit still runs what it ran before, unless the failure says otherwise.
    fn reload(
        self: Arc<Self>,
        unit: Unit,
        config: Arc<Config>,
    ) -> BoxFuture<'static, Result<(), UnitFailure>>;
}

/// Why a unit did not reload. Never names a path or a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitFailure {
    pub code: &'static str,
    /// `"previous"` when the unit still serves what it served before, `"none"` when it stopped,
    /// `"partial"` when some of its declarations already run as the new settings say.
    pub kept: &'static str,
}

impl UnitFailure {
    /// A failure that left the unit as it was.
    pub const fn kept(code: &'static str) -> Self {
        Self {
            code,
            kept: "previous",
        }
    }
}

/// What a reload did.
#[derive(Debug)]
pub struct ReloadOutcome {
    pub revision: u64,
    /// Live properties a re-read file (or a reloaded unit they waited for) changed.
    pub applied: Vec<&'static str>,
    pub reloaded: Vec<&'static str>,
    pub failed: Vec<(&'static str, UnitFailure)>,
    /// The `pending` lists afterwards, as in `GET /properties`.
    pub pending: JsonValue,
}

impl ReloadOutcome {
    pub fn to_json(&self) -> JsonValue {
        let mut body = Map::new();
        if !self.failed.is_empty() {
            body.insert("error".into(), json!({ "code": "reload_failed" }));
        }
        body.insert("revision".into(), self.revision.into());
        body.insert("applied".into(), json!(self.applied));
        body.insert("reloaded".into(), json!(self.reloaded));
        body.insert(
            "failed".into(),
            self.failed
                .iter()
                .map(|(unit, failure)| {
                    json!({ "unit": unit, "code": failure.code, "kept": failure.kept })
                })
                .collect(),
        );
        body.insert("pending".into(), self.pending.clone());
        JsonValue::Object(body)
    }
}

/// Why a reload did not run.
#[derive(Debug)]
pub enum ReloadError {
    InProgress,
    /// The config file cannot be read or parsed; the message names no value and no path.
    FileInvalid(String),
    /// The re-read file gives an invalid configuration: `{"path", "code", "message"}` entries.
    Validation(Vec<JsonValue>),
    /// The reload's task panicked.
    Internal,
}

/// Holds [`PropertyStore::reloading`] for one reload and clears it however the reload ends.
struct Reloading(Arc<PropertyStore>);

impl Drop for Reloading {
    fn drop(&mut self) {
        self.0.reloading.send_replace(false);
    }
}

impl PropertyStore {
    /// Let reloads reach the running units. The store keeps no strong reference: once the
    /// engine stops, a reload fails with `shutting_down`.
    pub fn attach_units(&self, units: Weak<dyn Units>) {
        let _ = self.units.set(units);
    }

    /// The writer lock for a write or a save, `None` while a reload runs, also when it starts
    /// while this waits.
    pub(super) async fn acquire(&self) -> Option<tokio::sync::OwnedMutexGuard<WriterState>> {
        let mut reloading = self.reloading.subscribe();
        tokio::select! {
            biased;
            _ = reloading.wait_for(|reloading| *reloading) => None,
            writer = self.writer.clone().lock_owned() => {
                (!*self.reloading.borrow()).then_some(writer)
            }
        }
    }

    /// Apply every pending reload property, after reading the config file again with
    /// `reread_file`. The reload runs to its end even if its caller goes away.
    pub async fn reload(self: &Arc<Self>, reread_file: bool) -> Result<ReloadOutcome, ReloadError> {
        let started = self
            .reloading
            .send_if_modified(|reloading| !std::mem::replace(reloading, true));
        if !started {
            return Err(ReloadError::InProgress);
        }
        let reloading = Reloading(self.clone());
        tokio::spawn(async move {
            let store = reloading.0.clone();
            let writer = store.writer.clone().lock_owned().await;
            let result = store.reload_locked(reread_file).await;
            // In this order, so the next writer finds the flag down.
            drop(reloading);
            drop(writer);
            result
        })
        .await
        .map_err(|_| ReloadError::Internal)?
    }

    /// Wait until no reload runs.
    pub async fn reload_finished(&self) {
        let _ = self
            .reloading
            .subscribe()
            .wait_for(|reloading| !*reloading)
            .await;
    }

    async fn reload_locked(&self, reread_file: bool) -> Result<ReloadOutcome, ReloadError> {
        let mut applied = BTreeSet::new();
        if reread_file {
            match self.reread().await {
                Ok(paths) => applied.extend(paths),
                Err(error) => {
                    crate::alog!("[props] reload: the config file was refused; nothing changed");
                    return Err(error);
                }
            }
        }
        let mut reloaded = Vec::new();
        let mut failed = Vec::new();
        let mut tried: BTreeSet<&'static str> = BTreeSet::new();
        // Known not to run yet before this reload, and reported as such.
        let held: BTreeSet<&'static str> = self.state().blocked.keys().copied().collect();
        // A unit held by another unit's pending value can run once that one reloaded, so go
        // round again until nothing more does. Each unit is tried at most once.
        loop {
            let before = tried.len();
            for unit in UNITS {
                let name = unit_name(unit);
                let current = self.state();
                let pending = pending_of(&current, unit);
                // A unit that does not run what it should is tried again even when its old
                // settings were put back and nothing of it is pending.
                let broken = self.broken_units().get(name).copied();
                if (pending.is_empty() && broken.is_none()) || tried.contains(name) {
                    continue;
                }
                let next = {
                    let (current, pending) = (current.clone(), pending.clone());
                    tokio::task::spawn_blocking(move || candidate(&current, &pending))
                        .await
                        .map_err(|_| ReloadError::Internal)?
                };
                let Some((effective_raw, effective)) = next else {
                    continue;
                };
                tried.insert(name);
                let effective = Arc::new(effective);
                match self.reload_unit(unit, effective.clone()).await {
                    Ok(()) => {
                        self.broken_units().remove(name);
                        self.commit_unit(&current, &pending, effective_raw, effective)
                            .await?;
                        reloaded.push(name);
                    }
                    Err(mut failure) => {
                        match broken {
                            // What "previous" names was already gone.
                            Some(kept) if failure.kept == "previous" => failure.kept = kept,
                            _ if failure.kept != "previous" => {
                                self.broken_units().insert(name, failure.kept);
                            }
                            _ => {}
                        }
                        failed.push((name, failure));
                    }
                }
            }
            if tried.len() == before {
                break;
            }
        }
        for unit in UNITS {
            let name = unit_name(unit);
            let current = self.state();
            let pending = pending_of(&current, unit);
            let broken = self.broken_units().get(name).copied();
            if tried.contains(name) || (pending.is_empty() && broken.is_none()) {
                continue;
            }
            // What was held before and is valid by itself still waits for what holds it.
            // Otherwise something it names changed since it was set: a file that is gone, say.
            // Tell the caller, on every reload, instead of leaving it pending in silence.
            if pending
                .first()
                .is_some_and(|&index| held.contains(PROPS[index].path))
            {
                let valid = tokio::task::spawn_blocking(move || {
                    check_units(&current.configured_raw, &pending).is_some()
                })
                .await
                .map_err(|_| ReloadError::Internal)?;
                if valid {
                    continue;
                }
            }
            crate::alog!(
                "[props] reload of {name}: the configuration it would run with no longer passes the startup checks; see outpace config check"
            );
            let kept = broken.unwrap_or("previous");
            let code = "invalid_config";
            failed.push((name, UnitFailure { code, kept }));
        }
        if !reloaded.is_empty() && !self.state().blocked.is_empty() {
            applied.extend(self.release_held().await?);
        }
        let state = self.state();
        let outcome = ReloadOutcome {
            revision: state.revision,
            applied: applied.into_iter().collect(),
            reloaded,
            failed,
            pending: state.snapshot.pending_lists().clone(),
        };
        log_outcome(&outcome, reread_file);
        Ok(outcome)
    }

    fn broken_units(&self) -> std::sync::MutexGuard<'_, BTreeMap<&'static str, &'static str>> {
        self.broken
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    async fn reload_unit(&self, unit: Unit, config: Arc<Config>) -> Result<(), UnitFailure> {
        let Some(units) = self.units.get() else {
            return Err(UnitFailure::kept("unavailable"));
        };
        match units.upgrade() {
            Some(units) => units.reload(unit, config).await,
            None => Err(UnitFailure::kept("shutting_down")),
        }
    }

    /// Commit a unit that now runs `effective`: nothing of it is pending afterwards.
    async fn commit_unit(
        &self,
        current: &State,
        pending: &[usize],
        effective_raw: Vec<Option<OsString>>,
        effective: Arc<Config>,
    ) -> Result<(), ReloadError> {
        let mut unapplied = current.unapplied.clone();
        for &index in pending {
            unapplied.remove(PROPS[index].path);
        }
        let mut next = State {
            revision: current.revision + 1,
            layers: current.layers.clone(),
            configured_raw: current.configured_raw.clone(),
            effective_raw,
            configured: with_served_key(&current.configured, &effective, pending),
            effective,
            snapshot: current.snapshot.clone(),
            blocked: BTreeMap::new(),
            saved: current.saved.clone(),
            startup_resolvers: current.startup_resolvers.clone(),
            token_held: current.token_held,
            unapplied,
        };
        let next = tokio::task::spawn_blocking(move || {
            next.blocked =
                super::blockers(next.token_held, &next.configured_raw, &next.effective_raw);
            next.blocked.extend(held_units(&next));
            next
        })
        .await
        .map_err(|_| ReloadError::Internal)?;
        self.commit(next);
        Ok(())
    }

    fn commit(&self, mut next: State) {
        next.build_snapshot(&self.env);
        *self
            .state
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = Arc::new(next);
    }

    /// Read the config file again, apply the live changes and commit. Returns the live
    /// properties that changed.
    async fn reread(&self) -> Result<Vec<&'static str>, ReloadError> {
        let current = self.state();
        let Some(old) = current.layers.file.clone() else {
            return Ok(Vec::new());
        };
        let path = old.path.clone();
        let file = tokio::task::spawn_blocking(move || read_file(&path))
            .await
            .map_err(|_| ReloadError::Internal)?
            .map_err(ReloadError::FileInvalid)?;
        let content = |layer: &FileLayer| layer.stamp.map(|stamp| (stamp.len, stamp.sha256));
        let changed = content(&file) != content(&old) || file.exists != old.exists;
        // What a message must not repeat: a local path the file now names, like a secret.
        let supplied: Vec<OsString> = file
            .values
            .iter()
            .filter(|(path, setting)| {
                crate::props::by_path(path).is_some_and(|prop| prop.flags.local_access())
                    && old.values.get(*path) != Some(setting)
            })
            .filter_map(|(_, setting)| setting.raw.clone())
            .collect();
        let layers = Layers {
            file: Some(file),
            ..(*current.layers).clone()
        };
        if changed {
            layers.warn_readable_secrets();
        }
        let applied = self.apply_layers(layers, supplied, changed).await?;
        if changed {
            crate::alog!(
                "[props] reload: read the config file again; {} live change(s)",
                applied.len()
            );
        }
        Ok(applied)
    }

    /// Apply the live changes that were held and can run now that a unit reloaded.
    async fn release_held(&self) -> Result<Vec<&'static str>, ReloadError> {
        let layers = (*self.state().layers).clone();
        match self.apply_layers(layers, Vec::new(), false).await {
            // The units did reload: what still cannot apply stays pending.
            Err(ReloadError::Validation(_)) => Ok(Vec::new()),
            other => other,
        }
    }

    /// Evaluate `layers` like a write, publish the live changes and commit. `new_file` says the
    /// config file is not the one the `saved` markers describe.
    async fn apply_layers(
        &self,
        layers: Layers,
        supplied: Vec<OsString>,
        new_file: bool,
    ) -> Result<Vec<&'static str>, ReloadError> {
        let current = self.state();
        let (base, env) = (current.clone(), self.env.clone());
        let mut next = tokio::task::spawn_blocking(move || {
            evaluate(layers, base.unapplied.clone(), &base, &env, &supplied)
        })
        .await
        .map_err(|_| ReloadError::Internal)?
        .map_err(refused)?;
        let normalizer = preflight_audio(&current, &next).await.map_err(refused)?;
        let applied: Vec<&'static str> = super::WIRED
            .iter()
            .filter(|prop| {
                let index = index_of(prop);
                next.effective_raw[index] != current.effective_raw[index]
                    || super::differs(prop, &next.effective, &current.effective)
            })
            .map(|prop| prop.path)
            .collect();
        if new_file {
            // A secret reads `saved` only for a value this process wrote to the file.
            next.saved.clear();
        }
        // A new file counts even when no winning value changed: the reads show its layer.
        if new_file
            || next.configured_raw != current.configured_raw
            || next.effective_raw != current.effective_raw
            || !applied.is_empty()
        {
            next.revision = current.revision + 1;
        }
        // Published before the revision is visible, as a write is.
        if !Arc::ptr_eq(&next.effective, &current.effective) {
            self.targets
                .publish(&current.effective, &next.effective, normalizer);
        }
        self.commit(next);
        Ok(applied)
    }
}

fn refused(error: PatchError) -> ReloadError {
    match error {
        PatchError::Validation(errors) => ReloadError::Validation(errors),
        _ => ReloadError::Internal,
    }
}

/// Read and parse the config file as startup does. The message names no path: the caller may
/// not be allowed to know it.
fn read_file(path: &std::path::Path) -> Result<FileLayer, String> {
    #[cfg(windows)]
    if crate::win_service::is_running() {
        return crate::win_service::reread_config_file()
            .map_err(|error| refused_file(path, &error.to_string()));
    }
    #[cfg(unix)]
    let layer = match open_regular(path) {
        Ok(Some(file)) => crate::props::layers::layer_from_file(path, "config file", file),
        Ok(None) => Ok(crate::props::layers::absent_layer(path)),
        Err(error) => {
            let shown = path.display();
            let error = format!("cannot read config file {shown}: {error}");
            return Err(refused_file(path, &error));
        }
    };
    #[cfg(not(unix))]
    let layer = crate::props::layers::read_layer(path, "config file", false);
    layer.map_err(|error| refused_file(path, &error.0))
}

/// Open the config file, `None` when there is none. A path that became a pipe or a device since
/// startup is refused: opening or reading one can wait forever, and the reload holds the store
/// meanwhile. The open itself never waits, and it is the opened file that is checked.
#[cfg(unix)]
fn open_regular(path: &std::path::Path) -> std::io::Result<Option<std::fs::File>> {
    use std::os::unix::fs::OpenOptionsExt;
    let opened = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path);
    match opened {
        Ok(file) if file.metadata()?.is_file() => Ok(Some(file)),
        Ok(_) => Err(std::io::Error::other("not a regular file")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Log why the file was refused, and return the reason without its path.
fn refused_file(path: &std::path::Path, error: &str) -> String {
    crate::alog!("[props] reload: {error}");
    let shown = path.display().to_string();
    if error.contains(&shown) {
        error.replace(&format!(" {shown}"), "").replace(&shown, "")
    } else {
        "the config file cannot be read".to_owned()
    }
}

/// The pending properties of `unit`, as indices into [`PROPS`].
fn pending_of(state: &State, unit: Unit) -> Vec<usize> {
    PROPS
        .iter()
        .enumerate()
        .filter(|(index, prop)| unit_of(prop) == Some(unit) && state.pending(*index))
        .map(|(index, _)| index)
        .collect()
}

/// [`check`] for a reload of the units whose `pending` properties these are. The settings of
/// the other units that read files are left out: those units keep running what they read, so a
/// file of theirs that is gone must not stop this reload. How they combine with the rest is
/// checked on the resulting configuration ([`crate::runtime::validate_unit_fields`]).
fn check_units(raw: &[Option<OsString>], pending: &[usize]) -> Option<Config> {
    let mut raw = raw.to_vec();
    for unit in [Unit::Relay, Unit::Srt] {
        if pending
            .iter()
            .any(|&index| unit_of(PROPS[index]) == Some(unit))
        {
            continue;
        }
        for (value, prop) in raw.iter_mut().zip(PROPS) {
            if unit_of(prop) == Some(unit) {
                *value = None;
            }
        }
    }
    check(&raw).ok()
}

/// The values and configuration the engine would run after reloading a unit whose `pending`
/// properties these are. `None` when the startup checks refuse either (design section 4.3,
/// step 4). The configuration is checked too because an embedder's can differ from the values.
fn candidate(state: &State, pending: &[usize]) -> Option<(Vec<Option<OsString>>, Config)> {
    let mut raw = state.effective_raw.clone();
    for &index in pending {
        raw[index] = state.configured_raw[index].clone();
    }
    let next = check_units(&raw, pending)?;
    let mut effective = (*state.effective).clone();
    for &index in pending {
        apply_reload(&mut effective, &next, PROPS[index]);
    }
    crate::runtime::validate_unit_fields(&effective).ok()?;
    Some((raw, effective))
}

/// `configured` with the relay key a reload of `pending` now serves. The key file can have changed
/// since the write that read it; the old key would keep the property pending for ever.
fn with_served_key(configured: &Arc<Config>, effective: &Config, pending: &[usize]) -> Arc<Config> {
    let relay = |&index: &usize| unit_of(PROPS[index]) == Some(Unit::Relay);
    let (Some(_), Some(served)) = (&configured.relay, &effective.relay) else {
        return configured.clone();
    };
    if !pending.iter().any(relay) {
        return configured.clone();
    }
    let mut next = (**configured).clone();
    if let Some(relay) = &mut next.relay {
        relay.attestation = served.attestation.clone();
    }
    Arc::new(next)
}

/// Copy reload property `prop`'s field from `next` into `effective`.
fn apply_reload(effective: &mut Config, next: &Config, prop: &Prop) {
    use crate::props::*;
    if unit_of(prop) == Some(Unit::Relay) {
        return apply_relay(effective, next, prop);
    }
    match prop.path {
        path if path == SUPPORT_SOURCES.path => {
            effective.support_sources = next.support_sources.clone()
        }
        path if path == BROADCAST_SOURCES.path => {
            effective.broadcast_sources = next.broadcast_sources.clone()
        }
        path if path == HTTP_BIND.path => effective.bind = next.bind,
        path if path == BROADCAST_INGEST_RTMP_BIND.path => effective.rtmp_bind = next.rtmp_bind,
        path if path == BROADCAST_INGEST_SRT_BIND.path => effective.srt.bind = next.srt.bind,
        path if path == BROADCAST_INGEST_SRT_PASSPHRASE_FILE.path => {
            effective.srt.passphrase_file = next.srt.passphrase_file.clone()
        }
        path if path == BROADCAST_INGEST_SRT_LATENCY_MS.path => {
            effective.srt.latency_ms = next.srt.latency_ms
        }
        path if path == BROADCAST_INGEST_SRT_MAX_CONNECTIONS.path => {
            effective.srt.max_connections = next.srt.max_connections
        }
        path if path == PEER_LISTEN.path => effective.peer_listen = next.peer_listen,
        path if path == PEER_INBOUND_ENABLED.path => effective.enable_inbound = next.enable_inbound,
        path if path == PEER_PORT_MAPPING_ENABLED.path => {
            effective.enable_port_mapping = next.enable_port_mapping
        }
        path if path == PEER_PORT_MAPPING_BACKEND.path => {
            effective.port_map_backend = next.port_map_backend
        }
        path if path == PEER_PORT_MAPPING_EXTERNAL_PORT.path => {
            effective.port_map_external_port = next.port_map_external_port
        }
        path => unreachable!("{path} is not applied by a reload"),
    }
}

/// The relay's settings exist only while `relay.bind` is set, so turning it on or off moves
/// all of them.
fn apply_relay(effective: &mut Config, next: &Config, prop: &Prop) {
    use crate::props::*;
    let (Some(running), Some(next)) = (&mut effective.relay, &next.relay) else {
        effective.relay = next.relay.clone();
        return;
    };
    match prop.path {
        path if path == RELAY_BIND.path => running.bind = next.bind,
        path if path == RELAY_TOKENS.path || path == RELAY_TOKENS_FILE.path => {
            running.tokens = next.tokens.clone()
        }
        path if path == RELAY_RATE_PER_MINUTE.path => {
            running.rate_per_minute = next.rate_per_minute
        }
        path if path == RELAY_CACHE_ENTRIES.path => running.cache_entries = next.cache_entries,
        path if path == RELAY_ATTESTATION_KEY_FILE.path => {
            running.attestation = next.attestation.clone()
        }
        path => unreachable!("{path} is not a relay property"),
    }
}

/// Each pending property of a unit whose pending values cannot run with the rest of the running
/// configuration, and the other pending properties it waits for: those that alone would let it
/// run, else all the reload properties if they do together, else the ones that need a restart.
/// None at all when only what an embedder configured stands in the way.
pub(super) fn held_units(state: &State) -> BTreeMap<&'static str, Vec<&'static str>> {
    let mut held = BTreeMap::new();
    let mut budget = MAX_BLOCKER_TRIALS;
    for unit in UNITS {
        let own = pending_of(state, unit);
        if own.is_empty() || candidate(state, &own).is_some() {
            continue;
        }
        let with = |others: &[usize]| -> Vec<usize> { own.iter().chain(others).copied().collect() };
        let values_run = |pending: &[usize]| {
            let mut raw = state.effective_raw.clone();
            for &index in pending {
                raw[index] = state.configured_raw[index].clone();
            }
            check_units(&raw, pending).is_some()
        };
        // Otherwise the values are fine and the rest of the running configuration is not.
        let values_clash = !values_run(&own);
        let (reloads, restarts): (Vec<usize>, Vec<usize>) = (0..PROPS.len())
            .filter(|index| !own.contains(index) && state.pending(*index))
            .partition(|&index| unit_of(PROPS[index]).is_some());
        let mut needed = Vec::new();
        let trials = reloads.len() + restarts.len();
        if trials <= budget {
            budget -= trials;
            needed.extend(
                reloads
                    .iter()
                    .filter(|other| candidate(state, &with(&[**other])).is_some()),
            );
            needed.extend(
                restarts
                    .iter()
                    .filter(|other| values_clash && values_run(&with(&[**other]))),
            );
        }
        if needed.is_empty() {
            needed = match candidate(state, &with(&reloads)) {
                Some(_) => reloads,
                None => restarts,
            };
        }
        needed.sort_unstable();
        let needed: Vec<&'static str> = needed.into_iter().map(|index| PROPS[index].path).collect();
        held.extend(own.iter().map(|&index| (PROPS[index].path, needed.clone())));
    }
    held
}

fn log_outcome(outcome: &ReloadOutcome, reread_file: bool) {
    let count = |list: &str| outcome.pending[list].as_array().map_or(0, Vec::len);
    let reloaded = if outcome.reloaded.is_empty() {
        "no unit".to_owned()
    } else {
        outcome.reloaded.join(", ")
    };
    crate::alog!(
        "[props] revision {}: reloaded {reloaded}{}; {} pending until reload, {} until restart",
        outcome.revision,
        if reread_file {
            " (config file re-read)"
        } else {
            ""
        },
        count("reload"),
        count("restart"),
    );
    for (unit, failure) in &outcome.failed {
        crate::alog!(
            "[props] reload of {unit} failed: {} (still running: {})",
            failure.code,
            failure.kept
        );
    }
}

#[cfg(test)]
mod tests;
