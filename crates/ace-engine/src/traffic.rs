//! Engine-wide traffic totals by kind (#745), reported on `GET /engine` and in the event feed's
//! `snapshot`.
//!
//! Three kinds of work move media: `played` sessions (started for viewers), `seeding` sessions
//! (support sources running with no viewer) and `broadcast`s (download is producer ingest,
//! upload is serving peers). Each kind keeps a cumulative byte total per direction since the
//! engine started, plus a [`RateMeter`] per direction, and so does their sum.
//!
//! Totals are accumulated from deltas, never recomputed from what is running now, so they
//! survive session and peer churn and never go backwards:
//! - Every session and broadcast carries a [`TrafficCursor`]: the counters already counted.
//!   A read adds what each one moved since its cursor to the kind it has at that moment, and a
//!   session that ends (or a broadcast that is removed) is read once more and marked retired,
//!   so a reader that still holds it adds nothing more.
//! - A session's retirement is begun when it leaves the session map, keeping the kind it ran
//!   as (a support source whose last pin is released is still `seeding`) and its seed store's
//!   coordinator, and finished once its source has stopped, waiting for its counters if they
//!   are busy, so the bytes it moved while stopping are counted. A broadcast's coordinators are
//!   taken before its seed lease drops and read after it.
//! - When the last seed lease on a store drops, its serve coordinator is closed and the
//!   inbound peers served from it stop before their next reply (#759). A retired session's or
//!   broadcast's coordinator is kept and still read, as the kind it retired with, until it is
//!   closed and its last peer has left, so a reply that was being written when the lease
//!   dropped is counted too.
//! - A session's upload is its live pool's reciprocal uploads plus the inbound peers served
//!   from its seed store. Several sessions can share one serve coordinator (two spellings of
//!   one stream), so the seed store's bytes are counted per coordinator, with a cursor of their
//!   own, and go to `played` when any session sharing the coordinator is played. A
//!   broadcast's coordinators belong to the broadcast, never to a session playing it.
//! - A counter that went backwards (a restarted source) counts from zero again.
//!
//! Cost: no background loop and nothing on the media or peer-wire path. Each read takes one
//! lock, samples each running session and broadcast's counters (atomics, or a cached stats
//! copy when it is free) and the seed registry once, and is bounded by the number of running
//! sessions and broadcasts plus the retired coordinators that still linger. Rates are measured
//! between reads at least [`ace_swarm::traffic::RATE_MIN_INTERVAL`] apart and shared by every
//! reader.

use crate::broadcast::{BroadcastRegistry, BroadcastTraffic};
use crate::provider::SourceTraffic;
use ace_swarm::listen::SeedRegistry;
use ace_swarm::seed::ServeCoordinator;
use ace_swarm::traffic::RateMeter;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::Instant;

/// What a session or broadcast's traffic counts as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrafficKind {
    /// A session started for viewers.
    Played = 0,
    /// A support source running with no viewer.
    Seeding = 1,
    /// A broadcast this engine originates.
    Broadcast = 2,
}

const KINDS: usize = 3;
/// `played`, `seeding`, `broadcast`, then `total`.
const METERED: usize = KINDS + 1;

/// The counters of one session or broadcast already added to the totals. Changed only under
/// the [`EngineTraffic`] lock.
#[derive(Debug, Default)]
pub struct TrafficCursor {
    downloaded: AtomicU64,
    uploaded: AtomicU64,
    retired: AtomicBool,
}

/// A session's view for the totals: its kind and its counters, sampled under the lock.
pub(crate) trait TrafficSource {
    fn traffic_cursor(&self) -> &TrafficCursor;
    fn traffic_kind(&self) -> TrafficKind;
    /// `None` when the counters cannot be read without waiting; the next read catches up.
    fn traffic_sample(&self) -> Option<SourceTraffic>;
}

/// One direction pair of one kind, in bytes and bytes per second.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KindTraffic {
    pub downloaded: u64,
    pub download_rate: Option<u64>,
    pub uploaded: u64,
    pub upload_rate: Option<u64>,
}

impl KindTraffic {
    fn to_json(self) -> Value {
        json!({
            "downloaded": self.downloaded,
            "download_rate": self.download_rate,
            "uploaded": self.uploaded,
            "upload_rate": self.upload_rate,
        })
    }
}

/// One read of the totals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TrafficReport {
    pub played: KindTraffic,
    pub seeding: KindTraffic,
    pub broadcast: KindTraffic,
    pub total: KindTraffic,
}

impl TrafficReport {
    /// The `traffic` object of `GET /engine` and the feed's `snapshot`.
    pub fn to_json(&self) -> Value {
        json!({
            "played": self.played.to_json(),
            "seeding": self.seeding.to_json(),
            "broadcast": self.broadcast.to_json(),
            "total": self.total.to_json(),
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Totals {
    downloaded: u64,
    uploaded: u64,
}

#[derive(Default)]
struct State {
    totals: [Totals; KINDS],
    /// Download and upload meters of each kind, then of the total.
    meters: [[RateMeter; 2]; METERED],
    /// Seed-store bytes already counted, per serve coordinator. The weak reference keeps the
    /// allocation alive, so an address is never reused while it is compared; entries whose
    /// coordinator is gone are pruned on each read. Bounded by the running sessions.
    coordinators: Vec<(Weak<ServeCoordinator>, u64)>,
    /// Coordinators of retired sessions and broadcasts, with the kind they retired as, read
    /// until [`ServeCoordinator::is_finished`]. Bounded by the coordinators whose lease has not
    /// dropped yet or whose peers are still leaving.
    lingering: Vec<(Arc<ServeCoordinator>, TrafficKind)>,
}

/// Bytes a counter moved since `last`; a counter that went backwards restarted from zero.
fn delta(last: u64, now: u64) -> u64 {
    if now >= last {
        now - last
    } else {
        now
    }
}

/// A session's counters. A source whose statistics panic is skipped rather than taking down the
/// reader or the session-end hook, as the stream log's sampler does.
fn sample_of<S: TrafficSource>(session: &S) -> Option<SourceTraffic> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| session.traffic_sample()))
        .ok()
        .flatten()
}

impl State {
    fn add(&mut self, kind: TrafficKind, downloaded: u64, uploaded: u64) {
        let totals = &mut self.totals[kind as usize];
        totals.downloaded = totals.downloaded.saturating_add(downloaded);
        totals.uploaded = totals.uploaded.saturating_add(uploaded);
    }

    /// Add what `cursor` moved since it was last counted, unless it is retired.
    fn account(
        &mut self,
        kind: TrafficKind,
        cursor: &TrafficCursor,
        downloaded: u64,
        uploaded: u64,
    ) {
        if cursor.retired.load(Ordering::Relaxed) {
            return;
        }
        let down = delta(
            cursor.downloaded.swap(downloaded, Ordering::Relaxed),
            downloaded,
        );
        let up = delta(cursor.uploaded.swap(uploaded, Ordering::Relaxed), uploaded);
        self.add(kind, down, up);
    }

    /// Keep reading `coordinator` as `kind` after its session or broadcast retired.
    fn linger(&mut self, coordinator: &Arc<ServeCoordinator>, kind: TrafficKind) {
        match self
            .lingering
            .iter_mut()
            .find(|(known, _)| Arc::ptr_eq(known, coordinator))
        {
            Some((_, known)) => *known = kind,
            None => self.lingering.push((coordinator.clone(), kind)),
        }
    }

    /// Count the last bytes of every lingering coordinator that has finished and stop keeping
    /// it. Runs on each broadcast retirement too, so repeated deletes between traffic reads
    /// cannot pile up coordinators whose peers have all left. A finished coordinator has no
    /// lease left, so no running session shares it and its lingering kind is the right one.
    fn settle_finished_lingering(&mut self) {
        let mut i = 0;
        while i < self.lingering.len() {
            if !self.lingering[i].0.is_finished() {
                i += 1;
                continue;
            }
            let (coordinator, kind) = self.lingering.swap_remove(i);
            let total = coordinator.uploaded_total();
            let at = Arc::as_ptr(&coordinator);
            if let Some((_, last)) = self
                .coordinators
                .iter_mut()
                .find(|(known, _)| std::ptr::eq(known.as_ptr(), at))
            {
                let last = std::mem::replace(last, total);
                self.add(kind, 0, delta(last, total));
            }
        }
        // Cursors of coordinators that are gone now would only lengthen later searches.
        self.coordinators
            .retain(|(coordinator, _)| coordinator.strong_count() > 0);
    }

    /// Mark `total` of `coordinator`'s bytes as counted.
    fn set_coordinator_cursor(&mut self, coordinator: &Arc<ServeCoordinator>, total: u64) {
        let at = Arc::as_ptr(coordinator);
        match self
            .coordinators
            .iter_mut()
            .find(|(known, _)| std::ptr::eq(known.as_ptr(), at))
        {
            Some((_, last)) => *last = total,
            None => self.coordinators.push((Arc::downgrade(coordinator), total)),
        }
    }

    /// Add the seed-store bytes of the coordinators behind `keys`, of `extra` (each with the
    /// kind of the session it came from) and of the lingering ones, once per coordinator,
    /// `played` winning over `seeding`. `extra`, a retiring session's coordinator, lingers
    /// from now on; lingering coordinators that have finished are read one last time and
    /// dropped.
    fn account_coordinators(
        &mut self,
        seeds: Option<&SeedRegistry>,
        keys: &[([u8; 20], TrafficKind)],
        extra: Option<(Arc<ServeCoordinator>, TrafficKind)>,
    ) {
        self.coordinators
            .retain(|(coordinator, _)| coordinator.strong_count() > 0);
        let mut found: Vec<(Arc<ServeCoordinator>, TrafficKind)> = Vec::new();
        let mut merge = |coordinator: Arc<ServeCoordinator>, kind: TrafficKind| match found
            .iter_mut()
            .find(|(known, _)| Arc::ptr_eq(known, &coordinator))
        {
            Some((_, known)) if kind == TrafficKind::Played => *known = TrafficKind::Played,
            Some(_) => {}
            None => found.push((coordinator, kind)),
        };
        if let Some(seeds) = seeds.filter(|_| !keys.is_empty()) {
            let ids: Vec<[u8; 20]> = keys.iter().map(|(key, _)| *key).collect();
            for (coordinator, (_, kind)) in seeds.leech_coordinators(&ids).into_iter().zip(keys) {
                if let Some(coordinator) = coordinator {
                    merge(coordinator, *kind);
                }
            }
        }
        // A broadcast that took the retiring session's store over counts its uploads itself.
        // So does a retired broadcast whose coordinator still lingers: its last bytes stay
        // the broadcast's.
        let extra = extra.filter(|(coordinator, _)| {
            seeds.is_none_or(|seeds| !seeds.broadcast_owns(coordinator))
                && !self.lingering.iter().any(|(lingering, kind)| {
                    *kind == TrafficKind::Broadcast && Arc::ptr_eq(lingering, coordinator)
                })
        });
        if let Some((coordinator, kind)) = extra {
            self.linger(&coordinator, kind);
            merge(coordinator, kind);
        }
        // A broadcast that took over a retired session's lingering coordinator counts its
        // uploads from now on, through the store's total. A retired broadcast's own lingering
        // coordinator stays: a leech lease still holding the store keeps it broadcast-owned.
        if let Some(seeds) = seeds.filter(|_| !self.lingering.is_empty()) {
            self.lingering.retain(|(coordinator, kind)| {
                *kind == TrafficKind::Broadcast || !seeds.broadcast_owns(coordinator)
            });
        }
        // A running session sharing a lingering coordinator decides its kind.
        for (coordinator, kind) in &self.lingering {
            if !found
                .iter()
                .any(|(known, _)| Arc::ptr_eq(known, coordinator))
            {
                found.push((coordinator.clone(), *kind));
            }
        }
        let mut finished = Vec::new();
        for (coordinator, kind) in found {
            // Checked before the total is read: once finished, the total no longer grows.
            if self
                .lingering
                .iter()
                .any(|(known, _)| Arc::ptr_eq(known, &coordinator))
                && coordinator.is_finished()
            {
                finished.push(Arc::as_ptr(&coordinator));
            }
            let total = coordinator.uploaded_total();
            let at = Arc::as_ptr(&coordinator);
            let last = match self
                .coordinators
                .iter_mut()
                .find(|(known, _)| std::ptr::eq(known.as_ptr(), at))
            {
                Some((_, last)) => std::mem::replace(last, total),
                None => {
                    self.coordinators
                        .push((Arc::downgrade(&coordinator), total));
                    0
                }
            };
            self.add(kind, 0, delta(last, total));
        }
        if !finished.is_empty() {
            self.lingering
                .retain(|(coordinator, _)| !finished.contains(&Arc::as_ptr(coordinator)));
        }
    }

    /// Bring the totals up to date with the running `sessions` and, when given, a session
    /// that is `leaving` the running set, which is then marked retired. The leaving session's
    /// seed-store bytes go to `played` when a running session sharing its coordinator is
    /// played, as for any shared coordinator.
    fn fold_sessions<'a, S: TrafficSource + 'a>(
        &mut self,
        seeds: Option<&SeedRegistry>,
        sessions: impl IntoIterator<Item = &'a S>,
        leaving: Option<Leaving<'_>>,
    ) {
        let mut seed_keys = Vec::new();
        for session in sessions {
            let cursor = session.traffic_cursor();
            if cursor.retired.load(Ordering::Relaxed) {
                continue;
            }
            let Some(sample) = sample_of(session) else {
                continue;
            };
            let kind = session.traffic_kind();
            self.account(kind, cursor, sample.downloaded, sample.uploaded);
            if let Some(key) = sample.seed_key {
                seed_keys.push((key, kind));
            }
        }
        let mut extra = None;
        if let Some(leaving) = &leaving {
            if !leaving.cursor.retired.load(Ordering::Relaxed) {
                if let Some(sample) = leaving.sample {
                    self.account(
                        leaving.kind,
                        leaving.cursor,
                        sample.downloaded,
                        sample.uploaded,
                    );
                }
                // The coordinator captured while the lease held lingers even without a final
                // sample, so the bytes its peers are still sent are counted.
                let coordinator = leaving.coordinator.clone().or_else(|| {
                    let key = leaving.sample?.seed_key?;
                    seeds?.leech_coordinators(&[key]).pop().flatten()
                });
                extra = coordinator.map(|coordinator| (coordinator, leaving.kind));
            }
        }
        self.account_coordinators(seeds, &seed_keys, extra);
        if let Some(leaving) = leaving {
            leaving.cursor.retired.store(true, Ordering::Relaxed);
        }
    }

    fn report(&mut self, now: Instant) -> TrafficReport {
        let mut sum = Totals::default();
        for totals in &self.totals {
            sum.downloaded = sum.downloaded.saturating_add(totals.downloaded);
            sum.uploaded = sum.uploaded.saturating_add(totals.uploaded);
        }
        let all = [self.totals[0], self.totals[1], self.totals[2], sum];
        let mut out = [KindTraffic::default(); METERED];
        for (slot, (totals, meters)) in out.iter_mut().zip(all.iter().zip(&mut self.meters)) {
            *slot = KindTraffic {
                downloaded: totals.downloaded,
                download_rate: meters[0].read(now, totals.downloaded),
                uploaded: totals.uploaded,
                upload_rate: meters[1].read(now, totals.uploaded),
            };
        }
        TrafficReport {
            played: out[0],
            seeding: out[1],
            broadcast: out[2],
            total: out[3],
        }
    }
}

/// Where the totals find seed-store and broadcast counters, attached once by the runtime.
struct Sources {
    seeds: SeedRegistry,
    broadcasts: Option<Weak<BroadcastRegistry>>,
}

/// The engine's traffic totals. Owned by the [`StreamManager`](crate::manager::StreamManager);
/// see the module docs.
#[derive(Default)]
pub struct EngineTraffic {
    state: StdMutex<State>,
    sources: OnceLock<Sources>,
}

impl EngineTraffic {
    /// Count inbound uploads from `seeds` and, when given, the traffic of `broadcasts`. Only
    /// the first call takes effect.
    pub fn attach(&self, seeds: SeedRegistry, broadcasts: Option<&Arc<BroadcastRegistry>>) {
        let _ = self.sources.set(Sources {
            seeds,
            broadcasts: broadcasts.map(Arc::downgrade),
        });
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Bring the totals up to date with `sessions` and the attached broadcasts, then read them
    /// and advance the rate meters. Never awaits: callers collect `sessions` first, and must
    /// not hold the session map lock (the session-end hook takes this lock under it).
    pub(crate) fn read<'a, S: TrafficSource + 'a>(
        &self,
        sessions: impl IntoIterator<Item = &'a S>,
    ) -> TrafficReport {
        self.read_at(sessions, Instant::now())
    }

    /// [`Self::read`] measuring rates at `now`.
    fn read_at<'a, S: TrafficSource + 'a>(
        &self,
        sessions: impl IntoIterator<Item = &'a S>,
        now: Instant,
    ) -> TrafficReport {
        let sources = self.sources.get();
        let broadcasts = sources
            .and_then(|sources| sources.broadcasts.as_ref())
            .and_then(Weak::upgrade)
            .map(|registry| registry.traffic_sources())
            .unwrap_or_default();
        self.read_with(sessions, &broadcasts, now)
    }

    /// [`Self::read_at`] with the running `broadcasts` already collected.
    fn read_with<'a, S: TrafficSource + 'a>(
        &self,
        sessions: impl IntoIterator<Item = &'a S>,
        broadcasts: &[([[u8; 20]; 2], Arc<BroadcastTraffic>)],
        now: Instant,
    ) -> TrafficReport {
        let sources = self.sources.get();
        let mut state = self.lock();
        let served: Vec<Vec<Arc<ServeCoordinator>>> = sources
            .map(|sources| {
                // A broadcast that retired since `broadcasts` was collected counts nothing here
                // and must not take its lingering coordinators away from the lingering list.
                broadcasts
                    .iter()
                    .map(|(keys, traffic)| {
                        if traffic.cursor.retired.load(Ordering::Relaxed) {
                            Vec::new()
                        } else {
                            sources.seeds.coordinators(keys)
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        // A running broadcast counts its coordinators through its own cursor. One that a
        // retired broadcast still lingers on (the same content restarted while a leech lease
        // kept the store) is no longer read through the lingering list too.
        if state
            .lingering
            .iter()
            .any(|(_, kind)| *kind == TrafficKind::Broadcast)
        {
            state.lingering.retain(|(lingering, kind)| {
                *kind != TrafficKind::Broadcast
                    || !served
                        .iter()
                        .flatten()
                        .any(|live| Arc::ptr_eq(live, lingering))
            });
        }
        state.fold_sessions(sources.map(|sources| &sources.seeds), sessions, None);
        if sources.is_some() {
            for ((_, traffic), coordinators) in broadcasts.iter().zip(&served) {
                let uploaded = coordinators
                    .iter()
                    .map(|coordinator| coordinator.uploaded_total())
                    .fold(0, u64::saturating_add);
                state.account(
                    TrafficKind::Broadcast,
                    &traffic.cursor,
                    traffic.ingested(),
                    uploaded,
                );
            }
        }
        state.report(now)
    }

    /// Start retiring `session`, which is leaving the running set, as `kind`: the kind it had
    /// while it ran (a support source whose last pin is being released is still `seeding`).
    /// Call it before the source is cancelled, while its seed lease still holds the serve
    /// coordinator; then [`TrafficRetirement::finish`] it once the source has stopped, so
    /// the bytes moved while it stopped are counted. Until then, reads skip it.
    pub(crate) fn begin_retire<S: TrafficSource>(
        self: &Arc<Self>,
        session: Arc<S>,
        kind: TrafficKind,
    ) -> TrafficRetirement<S> {
        let coordinator = self.sources.get().and_then(|sources| {
            let key = sample_of(&*session)?.seed_key?;
            sources.seeds.leech_coordinators(&[key]).pop().flatten()
        });
        TrafficRetirement {
            traffic: self.clone(),
            session: Some(session),
            kind,
            coordinator,
        }
    }

    /// Count a session that is ending for the last time, as the kind it has now. Later reads
    /// skip it.
    #[cfg(test)]
    pub(crate) fn retire<S: TrafficSource>(&self, session: &S) {
        let leaving = Leaving {
            cursor: session.traffic_cursor(),
            kind: session.traffic_kind(),
            sample: sample_of(session),
            coordinator: None,
        };
        let seeds = self.sources.get().map(|sources| &sources.seeds);
        self.lock()
            .fold_sessions(seeds, std::iter::empty::<&S>(), Some(leaving));
    }

    /// The serve coordinators of a broadcast's seed `keys`, taken before its seed lease drops
    /// so [`Self::retire_broadcast`] can read their final totals after it.
    pub(crate) fn broadcast_coordinators(
        &self,
        keys: &[[u8; 20]; 2],
    ) -> Vec<Arc<ServeCoordinator>> {
        self.sources
            .get()
            .map(|sources| sources.seeds.coordinators(keys))
            .unwrap_or_default()
    }

    /// Count a broadcast that has been removed for the last time, reading the `coordinators`
    /// taken before its seed lease dropped. A coordinator whose peers have not all left yet
    /// lingers, so what they are still sent is counted as `broadcast` (see the module docs).
    pub(crate) fn retire_broadcast(
        &self,
        coordinators: &[Arc<ServeCoordinator>],
        traffic: &BroadcastTraffic,
    ) {
        let mut state = self.lock();
        if self.sources.get().is_some() {
            let read: Vec<(bool, u64)> = coordinators
                .iter()
                .map(|coordinator| (coordinator.is_finished(), coordinator.uploaded_total()))
                .collect();
            let uploaded = read
                .iter()
                .map(|(_, total)| *total)
                .fold(0, u64::saturating_add);
            state.account(
                TrafficKind::Broadcast,
                &traffic.cursor,
                traffic.ingested(),
                uploaded,
            );
            let first = !traffic.cursor.retired.load(Ordering::Relaxed);
            // The broadcast's cursor has just counted these coordinators. A retired session
            // still lingering on one (the broadcast took its store over between two reads)
            // must not count the same bytes again. Only on the first retirement: a repeat
            // would drop the broadcast's own lingering entry without putting it back.
            if first {
                state.lingering.retain(|(lingering, _)| {
                    !coordinators
                        .iter()
                        .any(|captured| Arc::ptr_eq(captured, lingering))
                });
            }
            state.settle_finished_lingering();
            if first {
                for (coordinator, (finished, total)) in coordinators.iter().zip(read) {
                    // Counted up to `total` even when finished, so a session retirement that
                    // still holds the coordinator does not count the same bytes again.
                    state.set_coordinator_cursor(coordinator, total);
                    if !finished {
                        state.linger(coordinator, TrafficKind::Broadcast);
                    }
                }
            }
        }
        traffic.cursor.retired.store(true, Ordering::Relaxed);
    }
}

/// A session leaving the running set, for [`State::fold_sessions`].
struct Leaving<'a> {
    cursor: &'a TrafficCursor,
    kind: TrafficKind,
    sample: Option<SourceTraffic>,
    coordinator: Option<Arc<ServeCoordinator>>,
}

/// A session retirement begun by [`EngineTraffic::begin_retire`]. Dropped unfinished (its
/// stop was abandoned), it counts what the session's counters show without waiting.
pub(crate) struct TrafficRetirement<S: TrafficSource> {
    traffic: Arc<EngineTraffic>,
    session: Option<Arc<S>>,
    kind: TrafficKind,
    /// The seed store's coordinator, held so its final total is readable after the lease
    /// drops.
    coordinator: Option<Arc<ServeCoordinator>>,
}

impl<S: TrafficSource> TrafficRetirement<S> {
    /// The retiring session.
    pub(crate) fn session(&self) -> &Arc<S> {
        self.session.as_ref().expect("retirement not finished")
    }

    /// Count the session's final counters, `sample` (read once its source stopped, waiting
    /// for them if they are busy; `None` only when they cannot be read at all), together with
    /// the `running` sessions, so a coordinator it shares with a played one counts as played.
    pub(crate) fn finish<'a>(
        mut self,
        sample: Option<SourceTraffic>,
        running: impl IntoIterator<Item = &'a S>,
    ) where
        S: 'a,
    {
        if let Some(session) = self.session.take() {
            self.fold(&session, sample, running);
        }
    }

    fn fold<'a>(
        &self,
        session: &S,
        sample: Option<SourceTraffic>,
        running: impl IntoIterator<Item = &'a S>,
    ) where
        S: 'a,
    {
        let leaving = Leaving {
            cursor: session.traffic_cursor(),
            kind: self.kind,
            sample,
            coordinator: self.coordinator.clone(),
        };
        let seeds = self.traffic.sources.get().map(|sources| &sources.seeds);
        self.traffic
            .lock()
            .fold_sessions(seeds, running, Some(leaving));
    }
}

impl<S: TrafficSource> Drop for TrafficRetirement<S> {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            let sample = sample_of(&*session);
            self.fold(&session, sample, std::iter::empty::<&S>());
        }
    }
}

#[cfg(test)]
mod tests;
