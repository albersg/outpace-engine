//! `key:` names (#616, `docs/protocol/open-resolver-v1.md` §2.5, §3.4): stream names a
//! broadcaster owns through an ed25519 key, so they need no catalog and no trusted resolver.
//!
//! - **Ids.** A name is `key:<64 hex>[/<label>]`. Engine URLs put ids in a single path segment,
//!   so the engine also takes, and itself builds, the route form `key:<64 hex>[~<label>]`
//!   ([`route_id`]); `~` is never part of a label. Both spellings parse to the same [`Name`].
//! - **Lookup state** ([`KeyNames`]): where the BEP-44 lookups start, a small cache of content
//!   by hash, and the last accepted answer per name, so a client that holds a pointer with a
//!   higher `seq` keeps using it (spec §7.2). The lookup itself runs in the ace provider.
//! - **Publishing** ([`Publisher`]): a broadcast that opts in gets the name
//!   `key:<daemon key>/<label>`. The key's seed is kept in the data directory
//!   ([`SEED_FILE`]), so the name survives restarts. One task per keyed broadcast signs a
//!   pointer, puts it into the DHT, and re-puts it before DHT nodes drop it.
//!
//! The seed (the private key) is never logged or sent anywhere. The public key and a
//! broadcast's own `key:` name are public and are logged; looked-up names and content hashes
//! are not.

use ace_resolve::name::valid_label;
use ace_resolve::record::{
    pointer_value, ContentHash, Pointer, RecordSet, ACESTREAM_TRANSPORT, MAX_SEQ,
};
use ace_resolve::Name;
use ace_swarm::dht::item::{put_mutable_from, ItemError, MutableItem, Nodes, PutReport};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(test)]
mod tests;

/// The file in the data directory holding the broadcast key's ed25519 seed, as 64 hex digits.
pub const SEED_FILE: &str = "key-name.ed25519";
/// How long a DHT lookup for a `key:` name may walk. Mainline BEP-44 lookups usually settle in
/// 1 to 5 s; the walk also stops after [`ace_swarm::dht::item::GET_ENOUGH_REPLIES`] agreeing
/// replies, and never sends more than the walk's query cap.
pub const DHT_LOOKUP_BUDGET: Duration = Duration::from_secs(8);
/// The file next to the seed holding the last `seq` signed per label (JSON, label → seq).
pub const SEQ_FILE: &str = "key-name-seq.json";
/// Labels whose `seq` [`SEQ_FILE`] keeps.
const MAX_SAVED_SEQS: usize = 256;
/// A clock before this (2026-01-01, earlier than any build with key names) is not set: a
/// pointer signed then would expire at once, and its `seq` would be meaningless.
pub const CLOCK_FLOOR: u64 = 1_767_225_600;
/// Re-signing at once after a stale or conflicting `seq`, at most this many times in a row.
const MAX_IMMEDIATE_RESIGNS: u32 = 3;
/// How long fetching the descriptor a DHT pointer names may take, after the pointer lookup:
/// open resolvers (by hash) and peers (BEP-9) are asked at once, the first good copy wins.
pub const CONTENT_FETCH_BUDGET: Duration = Duration::from_secs(10);
/// When the first open resolver starts after the DHT for a `key:` name, and the gap to each
/// next one. The publisher writes to the DHT, so it holds the newest pointer; resolvers are
/// caches that may lag. A DHT lookup that ends early (nothing found, DHT unusable) lets them
/// start at once.
pub const RESOLVER_STAGGER: Duration = Duration::from_secs(3);
/// Content cached by hash: immutable, so safe to reuse while a pointer names it.
const CONTENT_ENTRIES: usize = 32;
const CONTENT_BYTES: usize = 1024 * 1024;
/// Accepted answers kept per name, for "keep the higher `seq`".
const HELD_ENTRIES: usize = 64;

/// The `key:` prefix, compared without case like every namespace.
fn key_body(id: &str) -> Option<&str> {
    let prefix = id.get(..4)?;
    prefix.eq_ignore_ascii_case("key:").then(|| &id[4..])
}

/// Whether `id` is meant as a `key:` name (valid or not).
pub fn is_key_id(id: &str) -> bool {
    key_body(id).is_some()
}

/// Parse a `key:` name in either spelling: `key:<hex>[/<label>]` or the route form
/// `key:<hex>[~<label>]`. The hex may be in either case; the label may not.
pub fn parse_id(id: &str) -> Option<Name> {
    let body = key_body(id)?;
    let canonical = match body.split_once('~') {
        Some((key, label)) if !key.contains('/') => format!("key:{key}/{label}"),
        Some(_) => return None,
        None => format!("key:{body}"),
    };
    match Name::parse(&canonical) {
        Ok(name @ Name::Key { .. }) => Some(name),
        _ => None,
    }
}

/// The route form of a `key:` name: one URL path segment, unchanged by percent-encoding.
pub fn route_id(name: &Name) -> Option<String> {
    match name {
        Name::Key { label: None, .. } => Some(name.to_string()),
        Name::Key {
            key,
            label: Some(label),
        } => Some(format!("key:{}~{label}", hex::encode(key))),
        _ => None,
    }
}

/// The engine id for a `key:` name in either spelling: its route form.
pub fn engine_id(id: &str) -> Result<String, &'static str> {
    parse_id(id)
        .as_ref()
        .and_then(route_id)
        .ok_or("a key name is key:<64 hex>[/<label>], with a lowercase label")
}

/// The current Unix time in whole seconds, or 0 when the system clock is before the epoch.
pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Per-process state for resolving `key:` names.
#[derive(Debug, Default)]
pub struct KeyNames {
    nodes: Nodes,
    contents: Mutex<VecDeque<(ContentHash, Arc<Vec<u8>>)>>,
    held: Mutex<VecDeque<(Arc<RecordSet>, std::time::Instant)>>,
}

impl KeyNames {
    /// Lookups start from `nodes`: the mainline DHT in production.
    pub fn new(nodes: Nodes) -> Self {
        Self {
            nodes,
            ..Self::default()
        }
    }

    pub fn nodes(&self) -> &Nodes {
        &self.nodes
    }

    /// A payload cached under `hash`.
    pub fn content(&self, hash: &ContentHash) -> Option<Arc<Vec<u8>>> {
        let contents = self.contents.lock().unwrap();
        contents
            .iter()
            .find(|(cached, _)| cached == hash)
            .map(|(_, payload)| Arc::clone(payload))
    }

    /// Cache a payload already checked against `hash`, within [`CONTENT_ENTRIES`] and
    /// [`CONTENT_BYTES`], oldest first out.
    pub fn remember_content(&self, hash: ContentHash, payload: Arc<Vec<u8>>) {
        if payload.len() > CONTENT_BYTES {
            return;
        }
        let mut contents = self.contents.lock().unwrap();
        contents.retain(|(cached, _)| *cached != hash);
        let mut bytes: usize = contents.iter().map(|(_, p)| p.len()).sum();
        while contents.len() >= CONTENT_ENTRIES || bytes + payload.len() > CONTENT_BYTES {
            let Some((_, oldest)) = contents.pop_front() else {
                break;
            };
            bytes -= oldest.len();
        }
        contents.push_back((hash, payload));
    }

    /// The last answer accepted for `name` and how long ago it was fetched, if any. The
    /// caller checks it again before use.
    pub fn held(&self, name: &Name) -> Option<(Arc<RecordSet>, Duration)> {
        self.held
            .lock()
            .unwrap()
            .iter()
            .find(|(set, _)| set.name == *name)
            .map(|(set, at)| (Arc::clone(set), at.elapsed()))
    }

    /// Keep `set` as the last accepted answer for its name, within [`HELD_ENTRIES`].
    pub fn hold(&self, set: Arc<RecordSet>) {
        let mut held = self.held.lock().unwrap();
        held.retain(|(kept, _)| kept.name != set.name);
        if held.len() >= HELD_ENTRIES {
            held.pop_front();
        }
        held.push_back((set, std::time::Instant::now()));
    }
}

/// How a publisher paces itself. Production uses [`PublishTimings::DEFAULT`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishTimings {
    /// How long each pointer stays valid (`x` = signing time + this). Short, as the spec
    /// advises for live streams: a stopped broadcast's name stops answering within it.
    pub validity: Duration,
    /// Sign a new pointer (with a higher `seq`) once less than this validity remains.
    pub resign_before: Duration,
    /// Re-put the pointer this often. BEP-44 nodes drop items after about two hours.
    pub republish: Duration,
    /// After a put no node acknowledged, try again after this, doubling up to `republish`.
    pub retry: Duration,
    /// The walk budget of one put (the put then waits at most `PUT_ACK_WAIT` for answers).
    pub put_budget: Duration,
}

impl PublishTimings {
    pub const DEFAULT: Self = Self {
        validity: Duration::from_secs(2 * 24 * 60 * 60),
        resign_before: Duration::from_secs(24 * 60 * 60),
        republish: Duration::from_secs(45 * 60),
        retry: Duration::from_secs(30),
        put_budget: Duration::from_secs(20),
    };
}

/// What a keyed broadcast last did, for its status.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PublishStatus {
    /// The broadcast's `key:` name.
    pub name: String,
    /// The `seq` of the pointer being published, once signed.
    pub seq: Option<u64>,
    /// When a put was last acknowledged by at least one DHT node (Unix seconds).
    pub published_at: Option<u64>,
    /// Nodes that acknowledged the last put.
    pub acknowledged: usize,
    /// Why the last put failed, when it did.
    pub error: Option<&'static str>,
}

/// Why a broadcast cannot have the key name it asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimError {
    /// The label is not a valid `key:` label (lowercase letters, digits, `.`, `_`, `-`).
    InvalidLabel,
    /// Another broadcast of this daemon already uses the label.
    InUse,
}

impl ClaimError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidLabel => "invalid_key_label",
            Self::InUse => "key_label_in_use",
        }
    }
}

/// The broadcast lost its label to another one ([`Publisher::evict`]).
#[derive(Debug, PartialEq, Eq)]
struct Evicted;

/// Whether `claims` has `label` under `broadcast`'s claim `token`.
fn held_by(
    claims: &BTreeMap<String, (String, u64)>,
    broadcast: &str,
    label: Option<&str>,
    token: u64,
) -> bool {
    claims
        .get(label.unwrap_or_default())
        .is_some_and(|(owner, held)| owner == broadcast && *held == token)
}

/// Publishes the `key:` names of this daemon's broadcasts.
pub struct Publisher {
    seed: [u8; 32],
    public: [u8; 32],
    nodes: Nodes,
    timings: PublishTimings,
    /// The highest `seq` signed or seen per label (`""` for no label), so `seq` never goes
    /// back. Saved in [`SEQ_FILE`] next to the seed when there is a store, so it holds across
    /// restarts even when the clock went back.
    seqs: Mutex<BTreeMap<String, u64>>,
    /// Where `seqs` is saved, if anywhere.
    seq_file: Option<PathBuf>,
    /// Unix seconds now; a test can set an earlier clock.
    clock: fn() -> u64,
    /// Label → the broadcast using it and its claim token.
    claims: Mutex<BTreeMap<String, (String, u64)>>,
    /// Broadcast → its claim token and publishing status.
    status: Mutex<BTreeMap<String, (u64, PublishStatus)>>,
    next_token: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for Publisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Publisher").finish_non_exhaustive()
    }
}

impl Publisher {
    pub fn new(seed: [u8; 32], nodes: Nodes, timings: PublishTimings) -> Self {
        Self {
            public: ace_resolve::bundle::public_key(&seed),
            seed,
            nodes,
            timings,
            seqs: Mutex::default(),
            seq_file: None,
            clock: unix_now,
            claims: Mutex::default(),
            status: Mutex::default(),
            next_token: std::sync::atomic::AtomicU64::new(1),
        }
    }

    /// Read the time from `clock` instead of the system clock.
    pub fn with_clock(mut self, clock: fn() -> u64) -> Self {
        self.clock = clock;
        self
    }

    /// Keep the sequence numbers in [`SEQ_FILE`] under `data_dir`, loading those saved by an
    /// earlier run. A missing file starts empty; an unreadable one is an error.
    pub fn with_seq_store(mut self, data_dir: &Path) -> io::Result<Self> {
        let path = data_dir.join(SEQ_FILE);
        let saved = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice::<BTreeMap<String, u64>>(&bytes).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "the key-name sequence file is not valid",
                )
            })?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => return Err(error),
        };
        *self.seqs.lock().unwrap() = saved;
        self.seq_file = Some(path);
        Ok(self)
    }

    /// The publisher's ed25519 public key.
    pub fn public_key(&self) -> [u8; 32] {
        self.public
    }

    /// The `key:` name for `label`.
    pub fn name(&self, label: Option<&str>) -> String {
        match label {
            Some(label) => format!("key:{}/{label}", hex::encode(self.public)),
            None => format!("key:{}", hex::encode(self.public)),
        }
    }

    /// Reserve `label` for `broadcast`, which may already hold it (a recreated broadcast
    /// takes its label over). Returns the claim's token for [`Self::release`].
    pub fn claim(&self, broadcast: &str, label: Option<&str>) -> Result<u64, ClaimError> {
        if label.is_some_and(|label| !valid_label(label)) {
            return Err(ClaimError::InvalidLabel);
        }
        let mut claims = self.claims.lock().unwrap();
        let slot = label.unwrap_or_default().to_owned();
        if claims
            .get(&slot)
            .is_some_and(|(owner, _)| owner != broadcast)
        {
            return Err(ClaimError::InUse);
        }
        let token = self
            .next_token
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        claims.retain(|_, (owner, _)| owner != broadcast);
        claims.insert(slot, (broadcast.to_owned(), token));
        self.status.lock().unwrap().insert(
            broadcast.to_owned(),
            (
                token,
                PublishStatus {
                    name: self.name(label),
                    ..PublishStatus::default()
                },
            ),
        );
        Ok(token)
    }

    /// Release the claim `token` of `broadcast` (it was deleted or stopped). A newer claim by
    /// the same broadcast is kept.
    pub fn release(&self, broadcast: &str, token: u64) {
        self.claims
            .lock()
            .unwrap()
            .retain(|_, (owner, held)| owner != broadcast || *held != token);
        let mut status = self.status.lock().unwrap();
        if status
            .get(broadcast)
            .is_some_and(|(held, _)| *held == token)
        {
            status.remove(broadcast);
        }
    }

    /// Drop whichever claim holds `label` (`""` for none): an explicit label took it over.
    pub fn evict(&self, label: &str) {
        let evicted = self.claims.lock().unwrap().remove(label);
        if let Some((owner, token)) = evicted {
            let mut status = self.status.lock().unwrap();
            if status.get(&owner).is_some_and(|(held, _)| *held == token) {
                status.remove(&owner);
            }
        }
    }

    /// Whether `broadcast` still holds `label` under the claim `token`.
    fn holds(&self, broadcast: &str, label: Option<&str>, token: u64) -> bool {
        held_by(&self.claims.lock().unwrap(), broadcast, label, token)
    }

    /// [`Self::sign`] for the claim `token`: `Err(Evicted)` once another broadcast took the
    /// label over. The claims stay locked while the `seq` is allocated, so every `seq` the new
    /// holder signs is above any the old one can still publish.
    fn sign_held(
        &self,
        broadcast: &str,
        token: u64,
        label: Option<&str>,
        transport: &[u8],
        infohash: Option<[u8; 20]>,
        now: u64,
    ) -> Result<Option<(MutableItem, u64)>, Evicted> {
        let claims = self.claims.lock().unwrap();
        if !held_by(&claims, broadcast, label, token) {
            return Err(Evicted);
        }
        Ok(self.sign(label, transport, infohash, now))
    }

    /// `broadcast`'s key name and publishing status, when it has one.
    pub fn status(&self, broadcast: &str) -> Option<PublishStatus> {
        self.status
            .lock()
            .unwrap()
            .get(broadcast)
            .map(|(_, status)| status.clone())
    }

    fn set_status(&self, broadcast: &str, update: impl FnOnce(&mut PublishStatus)) {
        if let Some((_, status)) = self.status.lock().unwrap().get_mut(broadcast) {
            update(status);
        }
    }

    /// The next `seq` for `label` at Unix time `now`: the time itself, as BEP-44 suggests, and
    /// always above every `seq` signed or seen for the label, saved ones included. `None` once
    /// [`MAX_SEQ`] is reached: the label cannot be published again under this key.
    pub fn next_seq(&self, label: Option<&str>, now: u64) -> Option<u64> {
        let mut seqs = self.seqs.lock().unwrap();
        let slot = label.unwrap_or_default();
        let held = seqs.get(slot).copied().unwrap_or(0);
        if held >= MAX_SEQ {
            return None;
        }
        let next = now.max(held + 1).min(MAX_SEQ);
        seqs.insert(slot.to_owned(), next);
        self.save_seqs(&seqs);
        Some(next)
    }

    /// Note a `seq` the DHT already holds for `label`.
    pub fn saw(&self, label: Option<&str>, seq: u64) {
        let mut seqs = self.seqs.lock().unwrap();
        let held = seqs
            .entry(label.unwrap_or_default().to_owned())
            .or_insert(0);
        if seq > *held {
            *held = seq.min(MAX_SEQ);
            self.save_seqs(&seqs);
        }
    }

    /// Save the sequence numbers, at most [`MAX_SAVED_SEQS`] labels (the highest kept). A
    /// failed save is logged: the time-derived `seq` still rises while the clock does.
    fn save_seqs(&self, seqs: &BTreeMap<String, u64>) {
        let Some(path) = &self.seq_file else {
            return;
        };
        let mut kept: Vec<_> = seqs.iter().collect();
        kept.sort_by(|a, b| b.1.cmp(a.1));
        kept.truncate(MAX_SAVED_SEQS);
        let kept: BTreeMap<_, _> = kept.into_iter().collect();
        let Ok(json) = serde_json::to_vec(&kept) else {
            return;
        };
        if let Err(error) = write_private(path, &json, true) {
            crate::alog!(
                "[keyname] cannot save the sequence numbers: {}",
                error.kind()
            );
        }
    }

    /// Sign the pointer for `transport` under `label` at `now`: content hash, the AceStream
    /// peer locator (SHA-1 of the transport, which outpace broadcasts serve over BEP-9) and,
    /// for a live transport, its infohash as the swarm hint.
    pub fn sign(
        &self,
        label: Option<&str>,
        transport: &[u8],
        infohash: Option<[u8; 20]>,
        now: u64,
    ) -> Option<(MutableItem, u64)> {
        if now < CLOCK_FLOOR {
            return None;
        }
        let expires = now.saturating_add(self.timings.validity.as_secs());
        let value = pointer_value(
            &ContentHash::of(transport),
            ACESTREAM_TRANSPORT,
            expires,
            Some(Sha1::digest(transport).into()),
            infohash,
        )?;
        let seq = self.next_seq(label, now)?;
        let pointer = Pointer::sign(&self.seed, label, seq, value).ok()?;
        let item = MutableItem {
            key: self.public,
            salt: label.unwrap_or_default().as_bytes().to_vec(),
            seq: i64::try_from(pointer.seq).ok()?,
            value: pointer.value,
            sig: pointer.signature,
        };
        Some((item, expires))
    }

    /// Publish `broadcast`'s pointer until cancelled: sign, put, then re-put every
    /// `republish`, signing a new pointer once its validity runs low. One timer per broadcast;
    /// no task besides this one. Ends once the claim `token` ([`Self::claim`]) is evicted.
    pub async fn run(
        self: Arc<Self>,
        broadcast: String,
        token: u64,
        label: Option<String>,
        transport: Arc<Vec<u8>>,
        infohash: Option<[u8; 20]>,
    ) {
        let label = label.as_deref();
        let mut current: Option<(MutableItem, u64)> = None;
        let mut retry = self.timings.retry;
        // Re-signing at once after a stale or conflicting seq, a few times in a row at most.
        let mut immediate = 0;
        loop {
            if !self.holds(&broadcast, label, token) {
                crate::alog!("[keyname] {broadcast}: lost its key label; publishing stopped");
                return;
            }
            let now = (self.clock)();
            if now < CLOCK_FLOOR {
                crate::alog!(
                    "[keyname] {broadcast}: the system clock reads before this build was made; not signing until it is set (retrying in {}s)",
                    retry.as_secs()
                );
                self.set_status(&broadcast, |status| status.error = Some("clock_not_set"));
                tokio::time::sleep(next_retry(&mut retry, self.timings.republish)).await;
                continue;
            }
            let resign = current.as_ref().is_none_or(|(_, expires)| {
                expires.saturating_sub(now) < self.timings.resign_before.as_secs()
            });
            if resign {
                // Evicted since the check above: the next one ends the task.
                let Ok(signed) =
                    self.sign_held(&broadcast, token, label, &transport, infohash, now)
                else {
                    continue;
                };
                current = signed;
            }
            let Some((item, _)) = &current else {
                crate::alog!(
                    "[keyname] {broadcast}: the label has reached the largest sequence number; publishing stopped (use a new label or key)"
                );
                self.set_status(&broadcast, |status| status.error = Some("seq_exhausted"));
                return;
            };
            let seq = item.seq as u64;
            self.set_status(&broadcast, |status| status.seq = Some(seq));
            let delay = match put_mutable_from(&self.nodes, item, None, self.timings.put_budget)
                .await
            {
                Ok(PutReport { acknowledged, .. }) if acknowledged > 0 => {
                    crate::alog!(
                        "[keyname] {broadcast}: published seq {seq} to {acknowledged} DHT node(s)"
                    );
                    self.set_status(&broadcast, |status| {
                        status.published_at = Some((self.clock)());
                        status.acknowledged = acknowledged;
                        status.error = None;
                    });
                    retry = self.timings.retry;
                    immediate = 0;
                    self.timings.republish
                }
                Ok(report) => {
                    crate::alog!(
                        "[keyname] {broadcast}: no DHT node acknowledged the pointer ({} sent); retrying in {}s",
                        report.sent,
                        retry.as_secs()
                    );
                    self.set_status(&broadcast, |status| {
                        status.acknowledged = 0;
                        status.error = Some("no_dht_acknowledgement");
                    });
                    next_retry(&mut retry, self.timings.republish)
                }
                Err(error @ (ItemError::StaleSeq { .. } | ItemError::SeqConflict)) => {
                    // The DHT holds a newer pointer for this name (a clock that went back, or
                    // the key used elsewhere), or another value under this seq: sign above it
                    // and put again at once.
                    let (floor, code) = match error {
                        ItemError::StaleSeq { held } => {
                            (u64::try_from(held).unwrap_or(MAX_SEQ), "stale_seq")
                        }
                        _ => (seq, "seq_conflict"),
                    };
                    crate::alog!(
                        "[keyname] {broadcast}: {error} (is the key used elsewhere?); signing above it"
                    );
                    self.saw(label, floor);
                    current = None;
                    self.set_status(&broadcast, |status| status.error = Some(code));
                    immediate += 1;
                    if immediate <= MAX_IMMEDIATE_RESIGNS {
                        Duration::ZERO
                    } else {
                        immediate = 0;
                        next_retry(&mut retry, self.timings.republish)
                    }
                }
                Err(error) => {
                    crate::alog!("[keyname] {broadcast}: put refused: {error}");
                    self.set_status(&broadcast, |status| status.error = Some("put_refused"));
                    next_retry(&mut retry, self.timings.republish)
                }
            };
            tokio::time::sleep(delay).await;
        }
    }
}

/// The current retry delay, doubling the next one up to `max`.
fn next_retry(retry: &mut Duration, max: Duration) -> Duration {
    let now = *retry;
    *retry = (*retry * 2).min(max);
    now
}

/// The seed file under `data_dir`.
pub fn seed_path(data_dir: &Path) -> PathBuf {
    data_dir.join(SEED_FILE)
}

/// Read the broadcast key's seed from `data_dir`, creating it on first use. The file is
/// created owner-only (`0600`) on unix and refused if anyone else may read it; on Windows it
/// inherits the data directory's ACL, which `outpace service install` makes private.
pub fn load_or_create_seed(data_dir: &Path) -> io::Result<[u8; 32]> {
    let path = seed_path(data_dir);
    match read_seed(&path) {
        Ok(seed) => return Ok(seed),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    std::fs::create_dir_all(data_dir)?;
    let seed: [u8; 32] = rand::random();
    match write_private(&path, format!("{}\n", hex::encode(seed)).as_bytes(), false) {
        Ok(()) => Ok(seed),
        // Another process created it meanwhile: its name may already be published, so use it.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => read_seed(&path),
        Err(error) => Err(error),
    }
}

/// Write `bytes` to `path` through a private (`0600` on unix) synced temporary file in the
/// same directory. With `replace`, the file is replaced atomically. Without it, an existing
/// file is never touched and the call fails with `AlreadyExists`: on unix the temporary file
/// is hard-linked into place, which fails if `path` exists, so two creators cannot race.
fn write_private(path: &Path, bytes: &[u8], replace: bool) -> io::Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("key-name");
    let tmp = dir.join(format!(".{file_name}.{:016x}.tmp", rand::random::<u64>()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let written = (|| {
        let mut file = options.open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        if replace {
            return std::fs::rename(&tmp, path);
        }
        #[cfg(unix)]
        {
            std::fs::hard_link(&tmp, path)
        }
        #[cfg(not(unix))]
        {
            if path.exists() {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            std::fs::rename(&tmp, path)
        }
    })();
    // After a rename the temporary name is gone; after a link (or a failure) it is removed.
    let _ = std::fs::remove_file(&tmp);
    written?;
    crate::dir_sync::sync_directory(dir)
}

fn read_seed(path: &Path) -> io::Result<[u8; 32]> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the key-name seed is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the key-name seed is readable by other users: make it owner-only (chmod 600)",
            ));
        }
    }
    let text = std::fs::read_to_string(path)?;
    let bytes = hex::decode(text.trim())
        .ok()
        .filter(|bytes| bytes.len() == 32)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "the key-name seed is not 64 hex digits",
            )
        })?;
    let mut seed = [0; 32];
    seed.copy_from_slice(&bytes);
    Ok(seed)
}
