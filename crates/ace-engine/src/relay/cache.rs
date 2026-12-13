//! The relay's answer cache (spec §7.2, §8): bounded in entries and bytes, kept in memory and
//! in one owner-private file, holding record sets in the protocol's own JSON form.
//!
//! An entry is the record set as the relay serves it (signatures and claimed provenance
//! intact), when it was fetched, the ttl it was fetched with, the earliest expiry in its chain,
//! and which source delivered it. Only fresh answers with a positive ttl are put here; a stale
//! answer or one with ttl 0 never is. Fetch times come from the fresh answer and never change,
//! so serving an entry never extends how long it may be used.
//!
//! The file lives under [`ace_swarm::private_dir`] (no-follow walk, owner-only modes, a writer
//! lock, atomic replacement) with a constant name. It is rewritten whole by one writer a few
//! seconds after a change, and on shutdown: at most one write per [`WRITE_DELAY`], each the size
//! of the cache (about 3 MiB for 1024 typical answers, at most 16 MiB). That is cheap at the
//! rate-limited lookup rates a relay sees; an append log would add compaction for little gain. It is read once at startup, and every entry is decoded with
//! the strict record codec and checked again before it is kept. Platforms without the private
//! directory keep the cache in memory only.

use ace_resolve::record::RecordSet;
use ace_resolve::Name;
use ace_swarm::private_dir::{resolve_ancestors, PrivateDir};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Byte budget of the cache: the record sets' JSON plus a fixed overhead per entry.
pub(crate) const MAX_BYTES: usize = 16 * 1024 * 1024;
/// Bookkeeping counted per entry on top of its JSON.
const ENTRY_OVERHEAD: usize = 128;
/// Version 2 adds each entry's stale limit; an older file is ignored and replaced.
const HEADER: &str = "OUTPACE-RELAY-CACHE-2\n";
const FILE: &str = "relay-cache-v1";
const LOCK_FILE: &str = "relay-cache-v1.lock";
/// How long after a change the file is rewritten, so a burst of lookups costs one write.
const WRITE_DELAY: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(5)
};

/// One cached answer.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Entry {
    /// The record set's JSON object, compact, as served.
    pub(super) json: Box<str>,
    /// A strong validator for the record set.
    pub(super) etag: Box<str>,
    /// Unix seconds when the fresh answer arrived.
    pub(super) fetched: u64,
    /// The ttl it arrived with, in seconds; positive.
    pub(super) ttl: u64,
    /// The earliest pointer or attestation expiry in its chain.
    pub(super) expires_at: Option<u64>,
    /// The fingerprint of the source that delivered it.
    pub(super) source: u64,
    /// How long after its ttl it may still be served after errors: the source's
    /// `stale-if-error`, at most the spec's 7 days (spec §7.2).
    pub(super) stale_limit: u64,
    /// A `key:` answer's pointer `seq`.
    pub(super) seq: Option<u64>,
}

impl Entry {
    pub(super) fn new(
        set: &RecordSet,
        fetched: u64,
        ttl: u64,
        expires_at: Option<u64>,
        source: u64,
        stale_limit: u64,
    ) -> Self {
        let json = set.to_json().to_string();
        let digest = Sha256::digest(json.as_bytes());
        let seq = match set.chain.as_slice() {
            [ace_resolve::record::ChainRecord::Pointer(pointer)] => Some(pointer.seq),
            _ => None,
        };
        Self {
            etag: format!("\"{}\"", hex::encode(&digest[..16])).into(),
            json: json.into(),
            fetched,
            ttl,
            expires_at,
            source,
            stale_limit,
            seq,
        }
    }

    /// An entry with only its timing, for checking whether one would still be usable.
    pub(super) fn timing(
        fetched: u64,
        ttl: u64,
        expires_at: Option<u64>,
        stale_limit: u64,
    ) -> Self {
        Self {
            json: Box::default(),
            etag: Box::default(),
            fetched,
            ttl,
            expires_at,
            source: 0,
            stale_limit,
            seq: None,
        }
    }

    /// The same answer, counted as fetched at `fetched` with `ttl`.
    pub(super) fn refreshed(&self, fetched: u64, ttl: u64) -> Self {
        Self {
            json: self.json.clone(),
            etag: self.etag.clone(),
            fetched,
            ttl,
            expires_at: self.expires_at,
            source: self.source,
            stale_limit: self.stale_limit,
            seq: self.seq,
        }
    }

    fn bytes(&self) -> usize {
        self.json.len() + ENTRY_OVERHEAD
    }
}

/// Why a restored entry is kept: the caller decides from the decoded set.
/// Its arguments are the set, fetch time, ttl, source and stale limit.
pub(super) type Restore<'a> = &'a dyn Fn(&RecordSet, u64, u64, u64, u64) -> Option<Option<u64>>;

#[derive(Default)]
struct State {
    /// Each entry with the tick it was last used, for least-recently-used eviction.
    map: HashMap<Name, (Arc<Entry>, u64)>,
    /// The same entries by last use: the least recently used is the first.
    by_use: BTreeMap<u64, Name>,
    bytes: usize,
    tick: u64,
    /// A writer task is scheduled or running; it alone writes the file.
    write_scheduled: bool,
    /// The cache changed since the writer took its last snapshot.
    dirty: bool,
}

struct Inner {
    capacity: usize,
    max_bytes: usize,
    state: Mutex<State>,
    /// The open private directory, or `None` when it could not be opened.
    dir: Mutex<Option<PrivateDir>>,
    write_failed: AtomicBool,
    /// Files written, for tests.
    #[cfg(all(test, unix))]
    writes: std::sync::atomic::AtomicUsize,
}

/// The cache; disabled (stores nothing) with a capacity of 0.
#[derive(Clone)]
pub(super) struct Cache(Option<Arc<Inner>>);

impl Cache {
    /// A cache of at most `capacity` entries and `max_bytes`, kept in `dir`, restoring what the
    /// file holds through `restore`.
    pub(super) fn open(
        dir: Option<&Path>,
        capacity: usize,
        max_bytes: usize,
        restore: Restore<'_>,
    ) -> Self {
        if capacity == 0 {
            return Self(None);
        }
        let inner = Arc::new(Inner {
            capacity,
            max_bytes,
            state: Mutex::default(),
            dir: Mutex::new(None),
            write_failed: AtomicBool::new(false),
            #[cfg(all(test, unix))]
            writes: std::sync::atomic::AtomicUsize::new(0),
        });
        if let Some(dir) = dir {
            match PrivateDir::open(&resolve_ancestors(dir), LOCK_FILE) {
                Ok(private) => {
                    let restored = inner.restore(&private, restore);
                    if restored > 0 {
                        crate::alog!("[relay] restored {restored} cached answer(s)");
                    }
                    *inner.dir.lock().unwrap() = Some(private);
                }
                Err(failure) => crate::alog!(
                    "[relay] cache directory unavailable at {}: {}; answers are cached in memory only",
                    failure.stage,
                    failure.error
                ),
            }
        }
        Self(Some(inner))
    }

    /// Hold the entries of `old` instead of the present ones, as far as `restore` and the bounds
    /// allow. Changes nothing when either cache is off. `old` must have released the directory.
    pub(super) fn adopt(&self, old: &Self, restore: Restore<'_>) {
        let (Some(inner), Some(old)) = (&self.0, &old.0) else {
            return;
        };
        // Least recently used first, so that what does not fit any more are the oldest.
        let entries: Vec<(Name, Arc<Entry>)> = {
            let state = old.state.lock().unwrap();
            let entry = |name: &Name| Some((name.clone(), Arc::clone(&state.map.get(name)?.0)));
            state.by_use.values().filter_map(entry).collect()
        };
        {
            let mut state = inner.state.lock().unwrap();
            state.map.clear();
            state.by_use.clear();
            state.bytes = 0;
        }
        for (name, entry) in entries {
            let kept = RecordSet::decode(entry.json.as_bytes())
                .ok()
                .and_then(|set| {
                    restore(
                        &set,
                        entry.fetched,
                        entry.ttl,
                        entry.source,
                        entry.stale_limit,
                    )
                });
            if kept.is_some() {
                inner.insert(name, entry);
            }
        }
        inner.schedule_write();
    }

    /// Whether the cache keeps anything (a capacity above 0).
    pub(super) fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    pub(super) fn get(&self, name: &Name) -> Option<Arc<Entry>> {
        let inner = self.0.as_ref()?;
        let mut state = inner.state.lock().unwrap();
        state.tick += 1;
        let tick = state.tick;
        let (entry, used) = state.map.get_mut(name)?;
        let previous = std::mem::replace(used, tick);
        let entry = Arc::clone(entry);
        state.by_use.remove(&previous);
        state.by_use.insert(tick, name.clone());
        Some(entry)
    }

    /// Store `entry` whatever the cache holds (tests; the relay stores through [`Self::update`]).
    #[cfg(test)]
    pub(super) fn put(&self, name: Name, entry: Arc<Entry>) {
        let Some(inner) = &self.0 else {
            return;
        };
        if inner.insert(name, entry) {
            inner.schedule_write();
        }
    }

    /// Decide what `name` holds from what it holds now, in one step, so concurrent writers
    /// cannot store an older answer over a newer one. `decide` returns the entry to store, or
    /// `None` to keep the current one. Returns what `name` holds afterwards (`None` when the
    /// cache is off and nothing was stored).
    pub(super) fn update(
        &self,
        name: Name,
        decide: impl FnOnce(Option<&Arc<Entry>>) -> Option<Arc<Entry>>,
    ) -> Option<Arc<Entry>> {
        let inner = self.0.as_ref()?;
        let (held, changed) = {
            let mut state = inner.state.lock().unwrap();
            let current = state.map.get(&name).map(|(entry, _)| Arc::clone(entry));
            match decide(current.as_ref()) {
                Some(entry) => {
                    let stored = inner.insert_locked(&mut state, name, Arc::clone(&entry));
                    (stored.then_some(entry), stored)
                }
                None => (current, false),
            }
        };
        if changed {
            inner.schedule_write();
        }
        held
    }

    /// Remove `name` when `remove` says so about what it holds.
    pub(super) fn remove_if(&self, name: &Name, remove: impl FnOnce(&Entry) -> bool) {
        let Some(inner) = &self.0 else {
            return;
        };
        let removed = {
            let mut state = inner.state.lock().unwrap();
            if !state.map.get(name).is_some_and(|(entry, _)| remove(entry)) {
                return;
            }
            match state.map.remove(name) {
                Some((entry, used)) => {
                    state.bytes -= entry.bytes();
                    state.by_use.remove(&used);
                    true
                }
                None => false,
            }
        };
        if removed {
            inner.schedule_write();
        }
    }

    pub(super) fn remove(&self, name: &Name) {
        let Some(inner) = &self.0 else {
            return;
        };
        let removed = {
            let mut state = inner.state.lock().unwrap();
            match state.map.remove(name) {
                Some((entry, used)) => {
                    state.bytes -= entry.bytes();
                    state.by_use.remove(&used);
                    true
                }
                None => false,
            }
        };
        if removed {
            inner.schedule_write();
        }
    }

    /// Write the file now, on the calling thread.
    pub(super) fn flush(&self) {
        if let Some(inner) = &self.0 {
            inner.write();
        }
    }

    /// Release the directory and its lock: the cache is in memory only from here on, whatever
    /// writer is still scheduled. Waits for a write in progress.
    pub(super) fn close(&self) {
        if let Some(inner) = &self.0 {
            *inner.dir.lock().unwrap() = None;
        }
    }

    /// How many times the file was written (Unix only, as the file is).
    #[cfg(all(test, unix))]
    pub(super) fn writes(&self) -> usize {
        self.0
            .as_ref()
            .map_or(0, |inner| inner.writes.load(Ordering::Relaxed))
    }

    /// Whether the cache holds the directory's lock and writes the file (Unix only: the
    /// private directory exists nowhere else).
    #[cfg(all(test, unix))]
    pub(super) fn is_persistent(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|inner| inner.dir.lock().unwrap().is_some())
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0
            .as_ref()
            .map_or(0, |inner| inner.state.lock().unwrap().map.len())
    }
}

impl Inner {
    /// Insert, evicting the least recently used entries over the bounds. `false` when the
    /// entry alone is over the byte budget.
    fn insert(&self, name: Name, entry: Arc<Entry>) -> bool {
        let mut state = self.state.lock().unwrap();
        self.insert_locked(&mut state, name, entry)
    }

    fn insert_locked(&self, state: &mut State, name: Name, entry: Arc<Entry>) -> bool {
        let bytes = entry.bytes();
        if bytes > self.max_bytes {
            return false;
        }
        if let Some((old, used)) = state.map.remove(&name) {
            state.bytes -= old.bytes();
            state.by_use.remove(&used);
        }
        while state.map.len() >= self.capacity || state.bytes + bytes > self.max_bytes {
            let Some((_, oldest)) = state.by_use.pop_first() else {
                break;
            };
            if let Some((evicted, _)) = state.map.remove(&oldest) {
                state.bytes -= evicted.bytes();
            }
        }
        state.tick += 1;
        let tick = state.tick;
        state.bytes += bytes;
        state.by_use.insert(tick, name.clone());
        state.map.insert(name, (entry, tick));
        true
    }

    fn restore(&self, dir: &PrivateDir, restore: Restore<'_>) -> usize {
        let limit = HEADER.len() + self.max_bytes + self.capacity * ENTRY_OVERHEAD;
        let bytes = match dir.read(FILE, limit) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
            Err(error) => {
                crate::alog!(
                    "[relay] ignoring an unreadable cache file: {}",
                    error.kind()
                );
                return 0;
            }
        };
        let Some(entries) = parse(&bytes) else {
            crate::alog!(
                "[relay] ignoring a malformed cache file; it is replaced on the next write"
            );
            return 0;
        };
        let mut kept = 0;
        for (fetched, ttl, source, stale_limit, set) in entries {
            if let Some(expires_at) = restore(&set, fetched, ttl, source, stale_limit) {
                let name = set.name.clone();
                let entry = Entry::new(&set, fetched, ttl, expires_at, source, stale_limit);
                if self.insert(name, Arc::new(entry)) {
                    kept += 1;
                }
            }
        }
        // Later entries may have evicted earlier ones.
        kept.min(self.state.lock().unwrap().map.len())
    }

    /// Schedule the one writer. It stays the only writer until it has written a snapshot that
    /// is current: changes made while it writes make it take another, so at most one blocking
    /// thread ever works on the file.
    fn schedule_write(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().unwrap();
            state.dirty = true;
            if state.write_scheduled {
                return;
            }
            state.write_scheduled = true;
        }
        // One write: take the snapshot's changes, write, and say whether more came meanwhile.
        let once = |inner: &Inner| -> bool {
            inner.state.lock().unwrap().dirty = false;
            inner.write();
            let mut state = inner.state.lock().unwrap();
            if state.dirty {
                return true;
            }
            state.write_scheduled = false;
            false
        };
        let inner = Arc::clone(self);
        match tokio::runtime::Handle::try_current() {
            // Every write, the first and each follow-up, waits WRITE_DELAY first, so a steady
            // stream of changes costs at most one write per WRITE_DELAY.
            Ok(handle) => {
                handle.spawn(async move {
                    loop {
                        tokio::time::sleep(WRITE_DELAY).await;
                        let writer = Arc::clone(&inner);
                        match tokio::task::spawn_blocking(move || once(&writer)).await {
                            Ok(true) => continue,
                            Ok(false) => return,
                            Err(_) => {
                                inner.state.lock().unwrap().write_scheduled = false;
                                return;
                            }
                        }
                    }
                });
            }
            Err(_) => while once(&inner) {},
        }
    }

    fn write(&self) {
        let dir = self.dir.lock().unwrap();
        let Some(dir) = dir.as_ref() else {
            return;
        };
        let snapshot = {
            let state = self.state.lock().unwrap();
            let mut out = String::with_capacity(HEADER.len() + state.bytes);
            out.push_str(HEADER);
            for (entry, _) in state.map.values() {
                out.push_str(&format!(
                    "{} {} {:016x} {} {}\n",
                    entry.fetched, entry.ttl, entry.source, entry.stale_limit, entry.json
                ));
            }
            out
        };
        let limit = HEADER.len() + self.max_bytes + self.capacity * ENTRY_OVERHEAD;
        #[cfg(all(test, unix))]
        self.writes.fetch_add(1, Ordering::Relaxed);
        match dir.write(FILE, snapshot.as_bytes(), limit) {
            Ok(()) => self.write_failed.store(false, Ordering::Relaxed),
            Err(failure) => {
                if !self.write_failed.swap(true, Ordering::Relaxed) {
                    crate::alog!(
                        "[relay] cache write failed at {}: {}; cached answers are kept in memory (repeats are not logged)",
                        failure.stage,
                        failure.error
                    );
                }
            }
        }
    }
}

/// Every entry of a cache file, or `None` when any line is malformed.
#[allow(clippy::type_complexity)]
fn parse(bytes: &[u8]) -> Option<Vec<(u64, u64, u64, u64, RecordSet)>> {
    let text = std::str::from_utf8(bytes).ok()?;
    let body = text.strip_prefix(HEADER)?;
    let mut entries = Vec::new();
    for line in body.split_terminator('\n') {
        let mut fields = line.splitn(5, ' ');
        let fetched = fields.next()?.parse().ok()?;
        let ttl = fields.next()?.parse().ok()?;
        let source = u64::from_str_radix(fields.next()?, 16).ok()?;
        let stale_limit = fields.next()?.parse().ok()?;
        let set = RecordSet::decode(fields.next()?.as_bytes()).ok()?;
        entries.push((fetched, ttl, source, stale_limit, set));
    }
    Some(entries)
}

/// The cache directory under the data directory.
pub(crate) fn dir(data_dir: &Path) -> PathBuf {
    data_dir.join("resolver-relay")
}
