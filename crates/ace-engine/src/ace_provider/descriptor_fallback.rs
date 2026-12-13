//! Last-known-good live descriptors on disk, served only when the catalog cannot be reached
//! (#562).
//!
//! Content-id resolution normally needs the signed catalog. Its hosts can be unreachable while
//! a channel's swarm is still reachable, for example under ISP blocks or after a restart with the
//! catalog down. This store keeps the [`StreamInfo`] of each recently resolved live content id.
//! Resolution uses it only after a network failure ("stale-if-error"). A fresh catalog result
//! always wins and replaces the stored entry, a rejected or not-found reply never falls back, and
//! a definitive authenticated answer (an HLS origin, an unusable or protected descriptor) evicts
//! the entry. HLS origins are never stored: their signed URLs are per playback.
//!
//! The file is owner-private and written through [`ace_swarm::private_dir`] (no-follow walk,
//! inode checks, writer lock, atomic replacement). The parser is bounded and rejects the whole
//! file on any malformed row, and restored rows are validated again exactly as on record. File
//! names are constants: no path is derived from request input. Loading is lazy, so startup does
//! no extra I/O, and every disk step runs on a blocking thread.
//!
//! Each entry also keeps the catalog's raw transport bytes when they are small enough
//! ([`MAX_TRANSPORT_BYTES`]), so `outpace descriptors export` can write catalog-sourced content
//! records (#615). [`StreamInfo`] alone cannot rebuild them: the infohash and content hash are
//! derived from fields it does not keep. Lookups never use the bytes. They live in a separate
//! file ([`TRANSPORT_FILE`]), so the descriptors file stays exactly what older versions read
//! and a downgrade keeps the saved descriptors; a malformed transports file is ignored as a
//! whole, like the descriptors file.
use crate::key_names::unix_now;
#[cfg(test)]
use ace_resolve::down::Remembered;
use ace_resolve::down::{DownMemory, Epoch};
use ace_swarm::private_dir::{resolve_ancestors, FailureKey, PrivateDir};
use ace_swarm::types::{StreamInfo, StreamMetadata};
use ace_wire::protection::Protection;
use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Default entry budget: a household's channel list, about 64 KiB on disk at typical sizes.
pub(crate) const DEFAULT_ENTRIES: usize = 64;
/// Largest accepted `OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES`.
pub(crate) const MAX_ENTRIES: usize = 512;
/// Largest catalog transport an entry keeps for export. Live transports are about 1 to 3 KiB.
pub(crate) const MAX_TRANSPORT_BYTES: usize = 16 * 1024;
/// Encoded row ceiling. A typical row (RSA-2048 key, a few trackers, a title) is about 1 KiB.
const MAX_ENTRY_BYTES: usize = 8 * 1024;
const HEADER: &str = "OUTPACE-DESCRIPTORS-1\n";
const MAX_FILE_BYTES: usize = HEADER.len() + MAX_ENTRIES * (MAX_ENTRY_BYTES + 1);
/// Read ceilings: pre-release #630 builds wrote the transport as an eleventh row field. Such
/// rows are still read (the transport kept, the descriptor part held to [`MAX_ENTRY_BYTES`]);
/// every write uses the ten-field format and the limits above.
const MAX_READ_ENTRY_BYTES: usize = MAX_ENTRY_BYTES + 1 + 2 * MAX_TRANSPORT_BYTES;
const MAX_READ_FILE_BYTES: usize = HEADER.len() + MAX_ENTRIES * (MAX_READ_ENTRY_BYTES + 1);
const FILE: &str = "descriptors-v1";
/// The kept transports, one `cid transport` row (both hex) per saved descriptor that has one.
const TRANSPORT_FILE: &str = "transports-v1";
const TRANSPORT_HEADER: &str = "OUTPACE-TRANSPORTS-1\n";
const MAX_TRANSPORT_ROW_BYTES: usize = 40 + 1 + 2 * MAX_TRANSPORT_BYTES;
const MAX_TRANSPORT_FILE_BYTES: usize =
    TRANSPORT_HEADER.len() + MAX_ENTRIES * (MAX_TRANSPORT_ROW_BYTES + 1);
const LOCK_FILE: &str = "descriptors-v1.lock";
/// Older rows are dropped: live swarms behind a content id do not outlive this in practice.
const MAX_AGE_SECS: u64 = 30 * 24 * 60 * 60;
/// An unchanged descriptor is rewritten at most this often, only to refresh its age.
const REFRESH_SECS: u64 = 24 * 60 * 60;
/// A store that could not be opened (another process holds its lock, a permission problem) is
/// retried on a later write, at most this often.
const REOPEN_BACKOFF: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(60)
};
const MAX_LIST_ITEMS: usize = 32;
const MAX_ITEM_BYTES: usize = 512;
const MAX_TITLE_BYTES: usize = 256;
const MAX_PUBKEY_BYTES: usize = 2048;

#[derive(Clone)]
struct Stored {
    at: u64,
    info: StreamInfo,
    /// The catalog's raw transport, for export only. It decoded to `info` when it was recorded.
    transport: Option<Arc<[u8]>>,
}

/// Catalog transports fetched recently, for [`DescriptorFallback::record`] to keep with the
/// descriptor they decoded to. Bounded: a handful of starts' worth.
static RECENT_TRANSPORTS: Mutex<std::collections::VecDeque<NotedTransport>> =
    Mutex::new(std::collections::VecDeque::new());
const RECENT_TRANSPORTS_CAPACITY: usize = 8;
/// A content id and the raw transport the catalog returned for it.
type NotedTransport = ([u8; 20], Arc<[u8]>);

/// Remember the raw transport the catalog returned for content id `key`. Only the catalog
/// fetch calls this; [`DescriptorFallback::record`] keeps it only when it decodes to the
/// descriptor being recorded, which is only ever a fresh catalog answer.
pub(crate) fn note_catalog_transport(key: [u8; 20], transport: &[u8]) {
    if transport.len() > MAX_TRANSPORT_BYTES {
        return;
    }
    let mut recent = RECENT_TRANSPORTS.lock().unwrap();
    recent.retain(|(seen, _)| *seen != key);
    if recent.len() >= RECENT_TRANSPORTS_CAPACITY {
        recent.pop_front();
    }
    recent.push_back((key, transport.into()));
}

/// The noted transport for `key`, if it decodes to exactly `info`.
fn catalog_transport(key: &[u8; 20], info: &StreamInfo) -> Option<Arc<[u8]>> {
    let transport = RECENT_TRANSPORTS
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(seen, _)| seen == key)
        .map(|(_, transport)| Arc::clone(transport))?;
    transport_matches(&transport, info).then_some(transport)
}

fn transport_matches(transport: &[u8], info: &StreamInfo) -> bool {
    ace_swarm::resolve::stream_info_from_transport(transport).is_ok_and(|decoded| decoded == *info)
}

/// One saved catalog descriptor for export: its content id and the raw transport.
pub(crate) struct Exportable {
    pub(crate) key: [u8; 20],
    /// When the catalog answered with it, Unix seconds.
    pub(crate) at: u64,
    pub(crate) transport: Arc<[u8]>,
}

/// What [`read_for_export`] found.
pub(crate) struct ExportRead {
    pub(crate) rows: Vec<Exportable>,
    /// Saved rows without a transport that matches them (stored by an older version, or
    /// rewritten by one since), which cannot be exported until the catalog answers again.
    pub(crate) without_transport: usize,
}

/// Read the saved descriptors under `dir` for export, without taking the store's writer lock
/// (a running daemon keeps it). Writes replace each file atomically, so a read sees whole ones.
/// Each transport is checked against its row here: loads never decode them.
pub(crate) fn read_for_export(dir: &Path) -> io::Result<ExportRead> {
    let Some(bytes) = read_optional(&dir.join(FILE), MAX_READ_FILE_BYTES)? else {
        return Ok(ExportRead {
            rows: Vec::new(),
            without_transport: 0,
        });
    };
    let time = unix_now();
    let mut entries = parse(&bytes, time)?;
    // An unreadable, oversized or malformed transports file is ignored as a whole, as a load
    // ignores it: the export then has fewer rows, never an error.
    let transports = read_optional(&dir.join(TRANSPORT_FILE), MAX_TRANSPORT_FILE_BYTES)
        .ok()
        .flatten()
        .and_then(|bytes| parse_transports(&bytes).ok())
        .unwrap_or_default();
    attach_transports(&mut entries, transports);
    let mut rows = Vec::new();
    let mut without_transport = 0;
    for (key, stored) in entries {
        match stored.transport {
            Some(transport) if transport_matches(&transport, &stored.info) => {
                rows.push(Exportable {
                    key,
                    at: stored.at,
                    transport,
                })
            }
            _ => without_transport += 1,
        }
    }
    rows.sort_by_key(|row| row.key);
    Ok(ExportRead {
        rows,
        without_transport,
    })
}

/// The bytes of `path`, `None` when it does not exist, an error when it is over `max`.
fn read_optional(path: &Path, max: usize) -> io::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(max as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > max {
        return Err(invalid());
    }
    Ok(Some(bytes))
}

#[derive(Default)]
struct State {
    entries: HashMap<[u8; 20], Stored>,
    loaded: bool,
    /// Bumped on every change; `persisted` is the revision last written to disk.
    revision: u64,
    persisted: u64,
    writing: bool,
    /// When opening or writing the store last failed; cleared by a successful write.
    failed_at: Option<Instant>,
    last_failure: Option<FailureKey>,
    /// Whether the file's rows have been merged into `entries`. False until the store opens.
    disk_merged: bool,
    /// Ids forgotten before the file's rows were merged: skipped when they merge, so a forget
    /// can never erase a descriptor recorded after it, and a reopen cannot resurrect one.
    forgotten: HashSet<[u8; 20]>,
    /// More evictions arrived before the merge than `forgotten` holds: the merge then keeps no
    /// disk row at all, so none of them can come back.
    forgotten_overflow: bool,
}

impl State {
    /// A write that failed or was blocked still owes the disk this snapshot, and the backoff
    /// allows another attempt.
    fn write_retry_due(&self) -> bool {
        self.persisted != self.revision
            && self
                .failed_at
                .is_some_and(|at| at.elapsed() >= REOPEN_BACKOFF)
    }
}

enum Io {
    Unopened,
    Open(PrivateDir),
    /// Opening failed at this instant; descriptors stay in memory until a retry succeeds.
    Unavailable(Instant),
}

/// Outstanding blocking tasks. Lives outside [`Inner`] so a finished task can report after it
/// dropped its reference, which releases the directory lock once the store itself is dropped.
#[derive(Default)]
struct Tasks {
    active: AtomicUsize,
    #[cfg(test)]
    idle: tokio::sync::Notify,
}

struct Inner {
    path: PathBuf,
    /// At most this many descriptors; `0` disables the store until it is resized
    /// (`discovery.descriptor_fallback_entries` is live).
    capacity: AtomicUsize,
    state: Mutex<State>,
    io: Mutex<Io>,
    /// Whether the catalog is down for every id (#611). Only a store has something to serve
    /// instead, so a disabled store remembers nothing.
    outage: DownMemory,
    tasks: Arc<Tasks>,
}

/// Bounded on-disk store of last-known-good live descriptors. `Default` is disabled for good;
/// a store with a directory can be resized, and is disabled while its capacity is zero.
#[derive(Clone, Default)]
pub(crate) struct DescriptorFallback(Option<Arc<Inner>>);

impl DescriptorFallback {
    /// A store under `dir` holding at most `capacity` (clamped to [`MAX_ENTRIES`]) descriptors.
    /// An empty `dir` disables it for good; a zero `capacity` disables it until
    /// [`Self::set_capacity`] gives it one. A disabled store touches no file.
    pub(crate) fn new(dir: &Path, capacity: usize) -> Self {
        if dir.as_os_str().is_empty() {
            return Self(None);
        }
        Self(Some(Arc::new(Inner {
            path: dir.to_owned(),
            capacity: AtomicUsize::new(capacity.min(MAX_ENTRIES)),
            state: Mutex::default(),
            io: Mutex::new(Io::Unopened),
            outage: DownMemory::default(),
            tasks: Arc::default(),
        })))
    }

    /// The store while its capacity is above zero.
    fn active(&self) -> Option<&Arc<Inner>> {
        self.0
            .as_ref()
            .filter(|inner| inner.capacity.load(Ordering::Relaxed) > 0)
    }

    #[cfg(test)]
    pub(crate) fn is_enabled(&self) -> bool {
        self.active().is_some()
    }

    /// Hold at most `capacity` (clamped to [`MAX_ENTRIES`]) descriptors from now on. Entries
    /// over a non-zero bound are dropped before this returns, oldest first, and the files are
    /// rewritten in the background. `0` disables the store, which then serves nothing, starts
    /// no write and forgets a remembered catalog outage, but keeps what it holds for a later
    /// resize. Enabling it again writes the evictions it deferred meanwhile. A store without a directory (private mode, or none configured) stays disabled.
    pub(crate) fn set_capacity(&self, capacity: usize) {
        let Some(inner) = &self.0 else { return };
        let capacity = capacity.min(MAX_ENTRIES);
        let (shrunk, owed) = {
            let mut state = inner.state.lock().unwrap();
            let before = inner.capacity.swap(capacity, Ordering::Relaxed);
            if before == capacity {
                return;
            }
            let held = state.entries.len();
            inner.trim(&mut state);
            // A lower bound also covers a file that is not loaded yet: the write loads it first.
            // A store enabled again can hold more than its new bound.
            let shrunk = capacity < before || state.entries.len() < held;
            (shrunk, state.persisted != state.revision)
        };
        if capacity == 0 {
            inner.outage.clear();
            crate::alog!("[resolve] descriptor fallback disabled");
            return;
        }
        crate::alog!("[resolve] descriptor fallback keeps at most {capacity} descriptors");
        if shrunk {
            inner.schedule_write();
        } else if owed {
            inner.start_writer();
        }
    }

    /// Remember a fresh catalog descriptor, replacing any stored one. Descriptors that could not
    /// be restored exactly (not public, invalid geometry, oversized) are not stored.
    pub(crate) fn record(&self, key: [u8; 20], info: &StreamInfo) {
        let Some(inner) = self.active() else {
            // Disabled: a descriptor held for a later resize must not outlive a fresher one.
            self.forget(key);
            return;
        };
        let time = unix_now();
        let stored = Stored {
            at: time,
            info: info.clone(),
            transport: catalog_transport(&key, info),
        };
        let row = encode_row(&key, &stored);
        if row.len() > MAX_ENTRY_BYTES
            || parse_row(&row, time)
                .ok()
                .flatten()
                .map(|(_, restored)| restored.info)
                != Some(info.clone())
        {
            // Still supersedes the stored descriptor: never serve one the catalog replaced.
            self.forget(key);
            return;
        }
        let mut stored = stored;
        {
            let mut state = inner.state.lock().unwrap();
            state.forgotten.remove(&key);
            if let Some(existing) = state.entries.get(&key) {
                // A start that shared another start's catalog fetch has no transport of its
                // own: keep the one already saved for the same descriptor.
                if existing.info == *info && stored.transport.is_none() {
                    stored.transport.clone_from(&existing.transport);
                }
                let gains_transport = existing.transport.is_none() && stored.transport.is_some();
                if existing.info == *info
                    && !gains_transport
                    && time.saturating_sub(existing.at) < REFRESH_SECS
                {
                    // Unchanged, but a blocked write may still owe the disk this snapshot.
                    let retry = state.write_retry_due();
                    drop(state);
                    if retry {
                        inner.start_writer();
                    }
                    return;
                }
            }
            state.entries.insert(key, stored);
            inner.trim(&mut state);
        }
        inner.schedule_write();
    }

    /// Drop a stored descriptor after a definitive catalog answer. Runs in the background. A
    /// disabled store drops it in memory only and owes the disk that eviction until
    /// [`Self::set_capacity`] enables it again.
    pub(crate) fn forget(&self, key: [u8; 20]) {
        let Some(inner) = &self.0 else { return };
        let write = {
            let mut state = inner.state.lock().unwrap();
            // Read and noted under one lock with the capacity, so a resize running now either
            // sees this eviction as owed or is seen here.
            let active = inner.capacity.load(Ordering::Relaxed) > 0;
            let removed = state.entries.remove(&key).is_some();
            // The file's rows are not merged yet: the entry may exist only on disk, so the merge
            // skips it. Bounded: past the bound the merge keeps no disk row, and the merge that
            // opens the store clears both.
            let pending = !state.disk_merged
                && if state.forgotten.len() < MAX_ENTRIES {
                    state.forgotten.insert(key)
                } else {
                    !std::mem::replace(&mut state.forgotten_overflow, true)
                };
            let changed = removed || pending;
            if changed {
                state.revision = state.revision.wrapping_add(1);
            }
            // Already evicted in memory, but a blocked or failed write may still owe the disk.
            active && (changed || state.write_retry_due())
        };
        if write {
            inner.start_writer();
        }
    }

    /// The stored descriptor for `key` and its age, loading the file on first use.
    pub(crate) async fn lookup(&self, key: [u8; 20]) -> Option<(StreamInfo, Duration)> {
        let inner = self.active()?;
        // Load on first use, and retry a store that could not be opened (another process held
        // its lock) once the backoff allows: an outage is exactly when the saved rows matter.
        let load = {
            let state = inner.state.lock().unwrap();
            !state.disk_merged
                && (!state.loaded
                    || state
                        .failed_at
                        .is_none_or(|at| at.elapsed() >= REOPEN_BACKOFF))
        };
        if load {
            let loader = Arc::clone(inner);
            let tasks = Arc::clone(&inner.tasks);
            tasks.active.fetch_add(1, Ordering::SeqCst);
            // The blocking task finishes the job itself, so a cancelled lookup still settles
            // and still starts the write it owes.
            tokio::task::spawn_blocking(move || {
                loader.ensure_loaded();
                // A reopen merged the file under changes a blocked write still owes it.
                let owed = {
                    let state = loader.state.lock().unwrap();
                    state.disk_merged && state.persisted != state.revision
                };
                if owed {
                    loader.start_writer();
                }
                drop(loader);
                tasks.finish();
            })
            .await
            .ok()?;
        }
        let state = inner.state.lock().unwrap();
        // Disabled while the file loaded: what it holds waits for a later resize.
        if inner.capacity.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let stored = state.entries.get(&key)?;
        let age = unix_now().saturating_sub(stored.at);
        (age <= MAX_AGE_SECS).then(|| (stored.info.clone(), Duration::from_secs(age)))
    }

    /// Whether the catalog is remembered as down; see [`DownMemory::remembered`].
    #[cfg(test)]
    pub(crate) fn catalog_outage(&self) -> Remembered {
        self.active()
            .map_or(Remembered::No, |inner| inner.outage.remembered())
    }

    /// Taken when a catalog lookup starts, for [`Self::note_catalog_outage`].
    pub(crate) fn outage_epoch(&self) -> Option<Epoch> {
        self.active().map(|inner| inner.outage.epoch())
    }

    /// A lookup that started at `epoch` found every catalog host unavailable.
    pub(crate) fn note_catalog_outage(&self, epoch: Option<Epoch>) {
        let (Some(inner), Some(epoch)) = (self.active(), epoch) else {
            return;
        };
        if inner.outage.note(epoch) {
            crate::alog!(
                "[resolve] catalog unavailable on every host; ids with a saved descriptor \
                 start from it while the catalog is retried"
            );
        }
    }

    /// The catalog answered a lookup, whatever the answer.
    pub(crate) fn note_catalog_answer(&self) {
        let Some(inner) = self.active() else { return };
        if inner.outage.clear() {
            crate::alog!("[resolve] catalog reachable again");
        }
    }

    /// Run `task` on the runtime as one of the store's tasks, so [`Self::settled`] waits for
    /// it. A store disabled meanwhile still runs it: a start waits for the catalog's answer.
    pub(crate) fn spawn_task(&self, task: futures::future::BoxFuture<'static, ()>) {
        let Some(inner) = &self.0 else { return };
        /// Ends the task's registration even if the runtime drops it unfinished.
        struct Registered(Arc<Tasks>);
        impl Drop for Registered {
            fn drop(&mut self) {
                self.0.finish();
            }
        }
        inner.tasks.active.fetch_add(1, Ordering::SeqCst);
        let registered = Registered(Arc::clone(&inner.tasks));
        let task: futures::future::BoxFuture<'static, ()> = Box::pin(async move {
            let _registered = registered;
            task.await;
        });
        tokio::spawn(task);
    }

    /// The catalog's down-memory, kept only by an enabled store.
    pub(crate) fn down_memory(&self) -> Option<&DownMemory> {
        self.active().map(|inner| &inner.outage)
    }

    #[cfg(test)]
    pub(crate) fn outage_for_test(&self) -> &DownMemory {
        &self.0.as_ref().expect("enabled store").outage
    }

    /// Wait until no load, write, eviction or catalog retry task is running.
    #[cfg(test)]
    pub(crate) async fn settled(&self) {
        let Some(inner) = &self.0 else { return };
        let tasks = Arc::clone(&inner.tasks);
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let notified = tasks.idle.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if tasks.active.load(Ordering::SeqCst) == 0 {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("descriptor store tasks settle");
    }

    #[cfg(test)]
    pub(crate) fn len_for_test(&self) -> usize {
        self.0
            .as_ref()
            .map_or(0, |inner| inner.state.lock().unwrap().entries.len())
    }
}

impl Tasks {
    fn finish(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
        #[cfg(test)]
        self.idle.notify_waiters();
    }
}

impl Inner {
    /// Run `task` on a blocking thread, or inline without a runtime.
    fn spawn(self: &Arc<Self>, task: impl FnOnce(&Arc<Self>) + Send + 'static) {
        let tasks = Arc::clone(&self.tasks);
        tasks.active.fetch_add(1, Ordering::SeqCst);
        let inner = Arc::clone(self);
        let run = move || {
            task(&inner);
            drop(inner);
            tasks.finish();
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => drop(handle.spawn_blocking(run)),
            Err(_) => run(),
        }
    }

    /// Drop the oldest entries over the capacity. A disabled store keeps what it holds, so a
    /// write or load still running when it was disabled loses nothing.
    fn trim(&self, state: &mut State) {
        let capacity = self.capacity.load(Ordering::Relaxed);
        if capacity > 0 {
            trim(&mut state.entries, capacity);
        }
    }

    fn schedule_write(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().unwrap();
            state.revision = state.revision.wrapping_add(1);
        }
        self.start_writer();
    }

    /// Start the single writer unless it is already running. A disabled store starts none: what
    /// it owes the disk is written when [`DescriptorFallback::set_capacity`] enables it again.
    fn start_writer(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().unwrap();
            if state.writing || self.capacity.load(Ordering::Relaxed) == 0 {
                return;
            }
            state.writing = true;
        }
        self.spawn(|inner| inner.write_until_current());
    }

    /// One writer at a time; it keeps writing until the snapshot it wrote is current.
    fn write_until_current(&self) {
        let mut io = self.io.lock().unwrap();
        self.ensure_loaded_locked(&mut io);
        loop {
            let (snapshot, transports, revision) = {
                let state = self.state.lock().unwrap();
                (
                    encode(&state.entries),
                    encode_transports(&state.entries),
                    state.revision,
                )
            };
            if let Io::Open(directory) = &*io {
                // Descriptors first: a transport without its row is ignored on load, and a
                // stale one fails the export check.
                let written = directory
                    .write(FILE, &snapshot, MAX_FILE_BYTES)
                    .and_then(|()| {
                        directory.write(TRANSPORT_FILE, &transports, MAX_TRANSPORT_FILE_BYTES)
                    });
                match written {
                    Ok(()) => {
                        let mut state = self.state.lock().unwrap();
                        state.persisted = revision;
                        state.failed_at = None;
                        state.last_failure = None;
                    }
                    Err(failure) => self.report(
                        failure.key(),
                        &format!(
                            "write failed at {}: {}; the saved copy may be out of date",
                            failure.stage, failure.error
                        ),
                    ),
                }
            }
            let mut state = self.state.lock().unwrap();
            if state.revision == revision {
                state.writing = false;
                return;
            }
        }
    }

    fn ensure_loaded(&self) {
        let mut io = self.io.lock().unwrap();
        self.ensure_loaded_locked(&mut io);
    }

    /// Load the file on first use. A store that could not be opened is retried here, from the
    /// writer, after [`REOPEN_BACKOFF`]; its entries then merge under the in-memory ones.
    fn ensure_loaded_locked(&self, io: &mut Io) {
        let retry = matches!(io, Io::Unavailable(since) if since.elapsed() >= REOPEN_BACKOFF);
        if self.state.lock().unwrap().loaded && !retry {
            return;
        }
        if matches!(io, Io::Unopened) || retry {
            *io = match PrivateDir::open(&resolve_ancestors(&self.path), LOCK_FILE) {
                Ok(directory) => Io::Open(directory),
                Err(failure) => {
                    self.report(
                        failure.key(),
                        &format!(
                            "unavailable at {}{}: {}; descriptors are kept in memory only until it opens",
                            failure.stage,
                            failure
                                .path
                                .as_ref()
                                .map(|path| format!(" ({})", path.display()))
                                .unwrap_or_default(),
                            failure.error
                        ),
                    );
                    Io::Unavailable(Instant::now())
                }
            };
        }
        let from_disk = matches!(io, Io::Open(_));
        let restored = match &*io {
            Io::Open(directory) => match directory.read(FILE, MAX_READ_FILE_BYTES) {
                Ok(bytes) => match parse(&bytes, unix_now()) {
                    Ok(mut entries) => {
                        attach_transports(&mut entries, read_transports(directory));
                        entries
                    }
                    Err(_) => {
                        crate::alog!(
                            "[resolve] ignoring malformed descriptor fallback file; it is replaced on the next resolution"
                        );
                        HashMap::new()
                    }
                },
                Err(error) if error.kind() == io::ErrorKind::NotFound => HashMap::new(),
                Err(error) => {
                    crate::alog!("[resolve] ignoring unreadable descriptor fallback file: {error}");
                    HashMap::new()
                }
            },
            _ => HashMap::new(),
        };
        let mut state = self.state.lock().unwrap();
        if from_disk {
            // Even an unreadable file counts as merged: the next write replaces it.
            let forgotten = std::mem::take(&mut state.forgotten);
            let overflow = std::mem::take(&mut state.forgotten_overflow);
            // Entries recorded before the load are fresher than anything on disk.
            for (key, stored) in restored {
                if !overflow && !forgotten.contains(&key) {
                    state.entries.entry(key).or_insert(stored);
                }
            }
            state.disk_merged = true;
        }
        self.trim(&mut state);
        state.loaded = true;
    }

    /// Log each distinct failure once until a write succeeds.
    /// Every open or write failure goes through here, which also starts the retry backoff.
    fn report(&self, key: FailureKey, message: &str) {
        let mut state = self.state.lock().unwrap();
        state.failed_at = Some(Instant::now());
        if state.last_failure == Some(key) {
            return;
        }
        state.last_failure = Some(key);
        drop(state);
        crate::alog!("[resolve] descriptor fallback store {message} (repeats are not logged)");
    }
}

/// Keep the `capacity` most recently stored entries.
fn trim(entries: &mut HashMap<[u8; 20], Stored>, capacity: usize) {
    while entries.len() > capacity {
        let Some(oldest) = entries
            .iter()
            .min_by_key(|(key, stored)| (stored.at, **key))
            .map(|(key, _)| *key)
        else {
            return;
        };
        entries.remove(&oldest);
    }
}

fn encode(entries: &HashMap<[u8; 20], Stored>) -> Vec<u8> {
    let mut rows: Vec<_> = entries.iter().collect();
    rows.sort_by_key(|(key, _)| **key);
    let mut bytes = HEADER.as_bytes().to_vec();
    for (key, stored) in rows {
        bytes.extend_from_slice(encode_row(key, stored).as_bytes());
        bytes.push(b'\n');
    }
    bytes
}

fn encode_list(items: &[String]) -> String {
    if items.is_empty() {
        "-".into()
    } else {
        items.iter().map(hex::encode).collect::<Vec<_>>().join(",")
    }
}

/// `cid at infohash piece_length chunk_length bitrate pubkey title categories trackers`, with
/// `-` for an absent value and every byte string hex-encoded, so no field can break the row.
/// The kept transport is not part of the row: see [`encode_transports`].
fn encode_row(key: &[u8; 20], stored: &Stored) -> String {
    let info = &stored.info;
    let optional = |bytes: &[u8]| {
        if bytes.is_empty() {
            "-".to_owned()
        } else {
            hex::encode(bytes)
        }
    };
    format!(
        "{} {} {} {} {} {} {} {} {} {}",
        hex::encode(key),
        stored.at,
        hex::encode(info.infohash),
        info.piece_length,
        info.chunk_length,
        info.metadata
            .bitrate
            .map_or_else(|| "-".to_owned(), |bitrate| bitrate.to_string()),
        optional(&info.source_pubkey),
        optional(
            info.metadata
                .title
                .as_deref()
                .unwrap_or_default()
                .as_bytes()
        ),
        encode_list(&info.metadata.categories),
        encode_list(&info.trackers),
    )
}

/// The transports file for `entries`: `cid transport` rows, both hex, sorted by id.
fn encode_transports(entries: &HashMap<[u8; 20], Stored>) -> Vec<u8> {
    let mut rows: Vec<_> = entries
        .iter()
        .filter_map(|(key, stored)| Some((key, stored.transport.as_ref()?)))
        .collect();
    rows.sort_by_key(|(key, _)| **key);
    let mut bytes = TRANSPORT_HEADER.as_bytes().to_vec();
    for (key, transport) in rows {
        bytes.extend_from_slice(hex::encode(key).as_bytes());
        bytes.push(b' ');
        bytes.extend_from_slice(hex::encode(transport).as_bytes());
        bytes.push(b'\n');
    }
    bytes
}

/// Parse a transports file, rejecting it as a whole on any malformed or duplicate row.
fn parse_transports(bytes: &[u8]) -> io::Result<HashMap<[u8; 20], Arc<[u8]>>> {
    if bytes.len() > MAX_TRANSPORT_FILE_BYTES || !bytes.starts_with(TRANSPORT_HEADER.as_bytes()) {
        return Err(invalid());
    }
    let mut transports = HashMap::new();
    for line in bytes[TRANSPORT_HEADER.len()..].split(|byte| *byte == b'\n') {
        if line.is_empty() {
            continue;
        }
        if line.len() > MAX_TRANSPORT_ROW_BYTES || transports.len() >= MAX_ENTRIES {
            return Err(invalid());
        }
        let row = std::str::from_utf8(line).map_err(|_| invalid())?;
        let (key, transport) = row.split_once(' ').ok_or_else(invalid)?;
        let key = hex20_field(key)?;
        let transport = hex_field(transport, MAX_TRANSPORT_BYTES)?;
        if transport.is_empty() || transports.insert(key, Arc::from(transport)).is_some() {
            return Err(invalid());
        }
    }
    Ok(transports)
}

/// The store's transports file, or none when it is missing, unreadable or malformed. Kept
/// unchecked: lookups never use them, and an export checks each against its row.
fn read_transports(directory: &PrivateDir) -> HashMap<[u8; 20], Arc<[u8]>> {
    match directory.read(TRANSPORT_FILE, MAX_TRANSPORT_FILE_BYTES) {
        Ok(bytes) => parse_transports(&bytes).unwrap_or_else(|_| {
            crate::alog!(
                "[resolve] ignoring malformed descriptor transports file; it is replaced on the next resolution"
            );
            HashMap::new()
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => HashMap::new(),
        Err(error) => {
            crate::alog!("[resolve] ignoring unreadable descriptor transports file: {error}");
            HashMap::new()
        }
    }
}

/// Give each saved descriptor its kept transport; transports without a row are dropped. The
/// transports file wins over a transport read from a pre-release eleventh row field.
fn attach_transports(
    entries: &mut HashMap<[u8; 20], Stored>,
    mut transports: HashMap<[u8; 20], Arc<[u8]>>,
) {
    for (key, stored) in entries.iter_mut() {
        if let Some(transport) = transports.remove(key) {
            stored.transport = Some(transport);
        }
    }
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid descriptor fallback file",
    )
}

fn parse(bytes: &[u8], time: u64) -> io::Result<HashMap<[u8; 20], Stored>> {
    if bytes.len() > MAX_READ_FILE_BYTES || !bytes.starts_with(HEADER.as_bytes()) {
        return Err(invalid());
    }
    let mut entries = HashMap::new();
    let mut seen = HashSet::new();
    let mut rows = 0;
    for line in bytes[HEADER.len()..].split(|byte| *byte == b'\n') {
        if line.is_empty() {
            continue;
        }
        rows += 1;
        if line.len() > MAX_READ_ENTRY_BYTES || rows > MAX_ENTRIES {
            return Err(invalid());
        }
        let row = std::str::from_utf8(line).map_err(|_| invalid())?;
        // The id is the first field: a duplicate is rejected even behind an expired row.
        let key = hex20_field(row.split(' ').next().unwrap_or_default())?;
        if !seen.insert(key) {
            return Err(invalid());
        }
        if let Some((key, stored)) = parse_row(row, time)? {
            entries.insert(key, stored);
        }
    }
    Ok(entries)
}

fn hex_field(field: &str, max: usize) -> io::Result<Vec<u8>> {
    if field.len() > max * 2 {
        return Err(invalid());
    }
    hex::decode(field).map_err(|_| invalid())
}

fn hex20_field(field: &str) -> io::Result<[u8; 20]> {
    let mut bytes = [0; 20];
    if field.len() != 40 || hex::decode_to_slice(field, &mut bytes).is_err() {
        return Err(invalid());
    }
    Ok(bytes)
}

fn text_field(field: &str, max: usize) -> io::Result<String> {
    String::from_utf8(hex_field(field, max)?).map_err(|_| invalid())
}

fn list_field(field: &str) -> io::Result<Vec<String>> {
    if field == "-" {
        return Ok(Vec::new());
    }
    let items = field.split(',');
    if items.clone().count() > MAX_LIST_ITEMS {
        return Err(invalid());
    }
    items.map(|item| text_field(item, MAX_ITEM_BYTES)).collect()
}

/// One row, or `None` for a valid row past [`MAX_AGE_SECS`].
fn parse_row(row: &str, time: u64) -> io::Result<Option<([u8; 20], Stored)>> {
    let mut fields = row.split(' ');
    let mut next = || fields.next().ok_or_else(invalid);
    let key = hex20_field(next()?)?;
    let at: u64 = next()?.parse().map_err(|_| invalid())?;
    let infohash = hex20_field(next()?)?;
    let piece_length: u64 = next()?.parse().map_err(|_| invalid())?;
    let chunk_length: u64 = next()?.parse().map_err(|_| invalid())?;
    let bitrate = match next()? {
        "-" => None,
        value => Some(
            value
                .parse::<u64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(invalid)?,
        ),
    };
    let (source_pubkey, sig_len) = match next()? {
        "-" => (Vec::new(), 0),
        value => {
            let pubkey = hex_field(value, MAX_PUBKEY_BYTES)?;
            let sig_len =
                ace_wire::live_auth::signature_len_from_pubkey_der(&pubkey).ok_or_else(invalid)?;
            (pubkey, sig_len)
        }
    };
    let title = match next()? {
        "-" => None,
        value => Some(text_field(value, MAX_TITLE_BYTES)?),
    };
    let categories = list_field(next()?)?;
    let trackers = list_field(next()?)?;
    // An eleventh field is a transport from a pre-release build: kept, and dropped from the
    // row on the next write. The descriptor part is held to the ten-field limit either way.
    let transport = match fields.next() {
        None if row.len() <= MAX_ENTRY_BYTES => None,
        Some(field) if row.len() - field.len() - 1 <= MAX_ENTRY_BYTES => {
            Some(hex_field(field, MAX_TRANSPORT_BYTES)?)
                .filter(|bytes| !bytes.is_empty())
                .map(Arc::from)
        }
        _ => return Err(invalid()),
    };
    if fields.next().is_some() {
        return Err(invalid());
    }
    // A clock that stepped back (a board without an RTC, booted offline) must not cost every
    // saved descriptor: a row from the future counts as stored now.
    let at = at.min(time);
    ace_swarm::resolve::validate_geometry(piece_length, chunk_length).map_err(|_| invalid())?;
    if time.saturating_sub(at) > MAX_AGE_SECS {
        return Ok(None);
    }
    let info = StreamInfo {
        protection: Some(Protection::Public),
        infohash,
        piece_length,
        chunk_length,
        trackers,
        metadata: StreamMetadata {
            title,
            bitrate,
            categories,
        },
        sig_len,
        source_pubkey,
    };
    Ok(Some((
        key,
        Stored {
            at,
            info,
            transport,
        },
    )))
}

#[cfg(test)]
pub(crate) mod tests;
