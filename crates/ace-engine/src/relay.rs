//! Resolver relay mode (#614, `docs/protocol/open-resolver-v1.md` §5, §8): `outpace serve` also
//! answers the open resolver API `/v1` on a listener of its own, from its own source chain.
//!
//! - **Off by default.** Only `OUTPACE_RESOLVER_BIND` turns it on, on its own listener, so the
//!   resolver can face a network while the playback API stays on loopback. A bind that is not
//!   loopback needs tokens, or the daemon refuses to start. TLS is a reverse proxy's job.
//! - **Sources.** The relay's upstreams are the daemon's ordinary sources: the AceStream catalog
//!   for content ids (`acestream:`), and the open resolvers in `OUTPACE_RESOLVERS`, which can be
//!   other relays, for every namespace they serve. Each answer passes the same checks a client
//!   runs ([`crate::resolvers`]) before it is served or cached.
//! - **Provenance is kept, never upgraded.** An upstream's record set is served with its
//!   signatures and claimed origin unchanged and `hops` raised by one. A catalog answer is the
//!   relay's own: an empty chain with origin `catalog`, vouched for by the relay as a source its
//!   clients trust. With `OUTPACE_RESOLVER_ATTESTATION_KEY_FILE`, the relay also attests every
//!   content-id answer it serves, so it stays vouched for through relays and bundles its
//!   clients do not trust.
//! - **Cache.** Fresh answers with a positive ttl are kept in a bounded cache ([`cache`]) and
//!   persisted; after its sources fail, a cached answer is served stale (`"stale": true`, ttl 0)
//!   within the spec's limits. Stale and ttl-0 answers are never stored.
//! - **Bounded.** Per-token rate limits, bounded batches and request bodies, a bounded number
//!   of connections ([`listen`]: header-read and idle timeouts) and of lookups at once, and a
//!   loop guard: a relay names itself in `Open-Resolver-Via` when it forwards, refuses a request
//!   that already names it (`508 loop_detected`) and stops forwarding after [`MAX_VIA`] relays
//!   (`508 hop_limit`). A `508` concerns one lookup whose header its sender chose, so it is
//!   never remembered as an upstream being down.
//! - **`key:` names** (#667). With the ace provider, the relay looks `key:` names up in the DHT
//!   itself, through the client's own bounded BEP-44 lookup and content fetch, so it answers
//!   them with no upstream. Publishers may also `PUT /v1/records/{name}` a pointer (and its
//!   content) for a `key:` name: every check a client runs happens on arrival, the sequence
//!   number may never go back, and the record sits in the cache until its pointer expires.
//!   For this namespace the relay stays an untrusted cache: clients check everything again.
//! - **Private.** No names, tokens, hashes or caller addresses are logged, and nothing
//!   enumerates: only single and batch lookups, record publishing and `/v1/info` exist.

pub mod settings;

mod cache;
mod gate;
mod listen;

pub use settings::RelaySettings;

use crate::resolvers::{Relayed, Resolver, Resolvers, TransportRules, LOOP_MISS, MAX_SOURCES};
use ace_resolve::attest::AttestationKey;
use ace_resolve::chain::{Combined, Ended};
use ace_resolve::down::{DownMemory, Remembered, Timings};
use ace_resolve::record::{
    check_pointer_alone, verify_set, ChainRecord, Claim, ContentHash, ContentRecord, Origin,
    RecordSet, Submitted, ACESTREAM_TRANSPORT, CLOCK_SKEW, MAX_ATTESTATIONS, MAX_SEQ,
};
use ace_resolve::{
    api, Answered, Chain, Entry, Name, NameError, Namespace, Outcome, Refused, Resolution, Source,
    SourceId, SourceTrust, Start, Trust,
};
use ace_swarm::resolve::ResolveError;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use cache::Cache;
use futures::future::BoxFuture;
use futures::StreamExt;
use gate::{Denied, Gate, KeyWrites};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Most names in one batch (spec §5.4).
pub const MAX_BATCH_NAMES: usize = 32;
/// Largest batch request body (spec §5.4).
const MAX_BATCH_REQUEST_BYTES: usize = 16 * 1024;
/// Largest batch response body (spec §5.4).
const MAX_BATCH_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// The most a row other than a found answer takes: a name is at most 256 bytes.
const MAX_SHORT_ROW: usize = 512;
/// Longest request path read; a name is at most 256 bytes, percent-encoded at most three times
/// that.
const MAX_PATH_BYTES: usize = 1024;
/// Most relays a lookup may pass: a relay that receives a request naming this many does not
/// forward it.
pub const MAX_VIA: usize = 4;
/// Lookups running at once; more wait for a slot within their budget, then get `503`.
const MAX_LOOKUPS: usize = 32;
/// Time limits on the relay's own work.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Budget {
    /// One lookup, from waiting for a slot to its answer. Below a client's 8 s request
    /// deadline, so a relay always answers (`504` at worst) before its clients give up.
    pub(crate) lookup: Duration,
    /// A whole batch; names not answered by then are unavailable for this lookup. Below the
    /// listener's idle timeout, so a batch is never cut mid-request.
    pub(crate) batch: Duration,
}

impl Budget {
    pub(crate) const DEFAULT: Self = Self {
        lookup: Duration::from_millis(6_500),
        batch: Duration::from_secs(40),
    };
}
/// How long a batch request body may take to arrive.
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
/// The miss of a source a relay refused to forward to: about this lookup only.
const LOOP: &str = LOOP_MISS.0;
/// How far past the lookup deadline the whole chain may run: each source already stops at
/// the deadline, so this only covers bookkeeping.
const DEADLINE_SLACK: Duration = Duration::from_millis(250);
/// Names of one batch looked up at once.
const BATCH_FANOUT: usize = 4;
/// How long a catalog answer may be reused. Live content ids can move to a new descriptor when
/// a broadcast restarts, so this stays short.
pub const CATALOG_TTL: Duration = Duration::from_secs(300);
/// The negative ttl of a not-found answer when no source gave one.
const DEFAULT_NEGATIVE_TTL: u64 = 300;
/// The `Retry-After` of a `503` when the relay's own lookup slots are full.
const BUSY_RETRY_AFTER: u64 = 1;
/// How long the relay's own attestations are valid (the spec's recommendation for live
/// mappings).
const ATTESTATION_VALIDITY: u64 = 24 * 60 * 60;
/// How long after its ttl a cached answer may still be served after errors (spec §7.2).
const STALE_LIMIT: u64 = 7 * 24 * 60 * 60;
/// The relay remembers a catalog outage like a client does.
const CATALOG_DOWN: Timings = Timings::CATALOG;
/// The cache fingerprint of the catalog source. Resolver fingerprints are never 1 (their low
/// bit pair is `10`).
const CATALOG_SOURCE: u64 = 1;
/// The cache fingerprint of the relay's own DHT lookups for `key:` names.
const DHT_SOURCE: u64 = 3;
/// The cache fingerprint of records published to the relay (`PUT /v1/records`).
const PUT_SOURCE: u64 = 7;
/// How long a `key:` answer from the relay's own DHT lookup may be reused. A publisher signs a
/// higher `seq` when its broadcast restarts, so this stays short, like [`CATALOG_TTL`].
const DHT_TTL: Duration = Duration::from_secs(300);
/// The negative ttl of a DHT lookup that found nothing: a publisher may put its pointer any
/// moment, so this stays short.
const DHT_NEGATIVE_TTL: Duration = Duration::from_secs(60);
/// How long a published record answers without the relay asking its sources. After that the
/// relay asks them for a newer pointer (a restarted broadcast signs one), and answers with
/// the published record again when they have none, until its pointer expires.
const PUT_FRESH: u64 = 300;
/// Largest `PUT /v1/records` body: one record set, the size of a single answer (spec §5.5).
const MAX_PUT_BYTES: usize = api::MAX_RESPONSE_BYTES;
/// What one record publish takes from the caller's lookup bucket: it verifies a signature and
/// may rewrite the cache file, so it costs more than a lookup.
const PUT_COST: usize = 4;

/// The relay's catalog lookup: the raw transport for a content id.
pub type CatalogFetch =
    Arc<dyn Fn([u8; 20]) -> BoxFuture<'static, Result<Vec<u8>, ResolveError>> + Send + Sync>;

/// The relay's DHT lookup for a `key:` name: the record set (pointer and content) it found
/// and accepted. The flag says whether content may be fetched from open resolvers, which the
/// loop guard forbids once a lookup passed too many relays.
pub type KeyLookup =
    Arc<dyn Fn(Name, bool) -> BoxFuture<'static, Outcome<RecordSet, &'static str>> + Send + Sync>;

/// The production catalog lookup.
pub fn signed_catalog() -> CatalogFetch {
    Arc::new(|key| {
        Box::pin(
            async move { ace_swarm::resolve::catalog_transport_bytes(&hex::encode(key)).await },
        )
    })
}

tokio::task_local! {
    /// The `Open-Resolver-Via` a relay forwards with the lookup it is running.
    static FORWARDED_VIA: Option<Arc<str>>;
}

/// The `Open-Resolver-Via` value for an upstream request made by the current task, when it runs
/// a relay's lookup.
pub(crate) fn forwarded_via() -> Option<String> {
    FORWARDED_VIA
        .try_with(|via| via.as_deref().map(str::to_owned))
        .ok()
        .flatten()
}

/// The relay cache's directory under the data directory.
pub fn cache_dir(data_dir: &Path) -> std::path::PathBuf {
    cache::dir(data_dir)
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// A running relay: its sources, cache and limits.
pub struct Relay {
    bind: std::net::SocketAddr,
    /// This process's relay id in `Open-Resolver-Via`: random per start.
    id: Box<str>,
    resolvers: Arc<Resolvers>,
    catalog: Option<CatalogFetch>,
    catalog_down: DownMemory,
    key_lookup: Option<KeyLookup>,
    gate: Gate,
    key_writes: KeyWrites,
    cache: Cache,
    key: Option<Arc<AttestationKey>>,
    lookups: tokio::sync::Semaphore,
    limits: listen::Limits,
    budget: Budget,
    clock: fn() -> u64,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("bind", &self.bind)
            .finish_non_exhaustive()
    }
}

const NAMESPACES: [Namespace; 4] = [
    Namespace::Sha256,
    Namespace::Btih,
    Namespace::Key,
    Namespace::AceStream,
];

impl Relay {
    /// A relay answering from `catalog` (none in tests or private setups) and `resolvers`,
    /// caching in `cache_dir` (memory only when `None`).
    pub fn new(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        cache_dir: Option<&Path>,
    ) -> Self {
        Self::with_clock(settings, resolvers, catalog, cache_dir, unix_now)
    }

    /// [`Self::new`], also looking `key:` names up in the DHT with `key_lookup` (the ace
    /// provider's own lookup, [`crate::ace_provider::relay_key_lookup`]).
    pub fn with_dht(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        key_lookup: KeyLookup,
        cache_dir: Option<&Path>,
    ) -> Self {
        Self::assemble(
            settings,
            resolvers,
            catalog,
            Some(key_lookup),
            cache_dir,
            unix_now,
        )
    }

    pub(crate) fn with_clock(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        cache_dir: Option<&Path>,
        clock: fn() -> u64,
    ) -> Self {
        Self::assemble(settings, resolvers, catalog, None, cache_dir, clock)
    }

    fn assemble(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        key_lookup: Option<KeyLookup>,
        cache_dir: Option<&Path>,
        clock: fn() -> u64,
    ) -> Self {
        let key = settings.attestation.clone();
        let cache = Cache::open(
            cache_dir,
            settings.cache_entries,
            cache::MAX_BYTES,
            &|set, fetched, ttl, source, stale_limit| {
                let kept = Kept {
                    fetched,
                    ttl,
                    source,
                    stale_limit,
                };
                let (catalog, dht) = (catalog.is_some(), key_lookup.is_some());
                keeps(key.as_deref(), &resolvers, catalog, dht, set, kept, clock())
            },
        );
        Self {
            bind: settings.bind,
            id: format!("{:016x}", rand::random::<u64>()).into(),
            resolvers,
            catalog,
            catalog_down: DownMemory::new(CATALOG_DOWN),
            key_lookup,
            gate: Gate::new(&settings.tokens, settings.rate_per_minute),
            key_writes: KeyWrites::new(),
            cache,
            key,
            lookups: tokio::sync::Semaphore::new(MAX_LOOKUPS),
            limits: listen::Limits::DEFAULT,
            budget: Budget::DEFAULT,
            clock,
        }
    }

    pub fn bind(&self) -> std::net::SocketAddr {
        self.bind
    }

    /// Whether publishers may `PUT` records: they are kept in the cache, so not without one.
    fn accepts_records(&self) -> bool {
        self.cache.is_enabled()
    }

    /// Log the configuration once: counts and modes, never tokens, names or URLs.
    pub fn log_configuration(&self) {
        crate::alog!(
            "[relay] serving the open resolver API: tokens={} catalog={} dht={} records_put={} upstream_resolvers={} attestation_key={} namespaces={}",
            if self.gate.requires_token() { "required" } else { "none (loopback only)" },
            if self.catalog.is_some() { "yes" } else { "no" },
            if self.key_lookup.is_some() { "yes" } else { "no" },
            if self.accepts_records() { "yes" } else { "no" },
            self.resolvers.iter().count(),
            self.key
                .as_ref()
                .map_or_else(|| "none".to_owned(), |key| hex::encode(&key.public()[..4])),
            self.namespaces()
                .iter()
                .map(|ns| ns.token())
                .collect::<Vec<_>>()
                .join("+"),
        );
    }

    /// Use `limits` for the listener's connections.
    #[cfg(test)]
    pub(crate) fn with_limits(mut self, limits: listen::Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Use `budget` for lookups and batches.
    #[cfg(test)]
    pub(crate) fn with_budget(mut self, budget: Budget) -> Self {
        self.budget = budget;
        self
    }

    /// Serve `/v1` on `listener` until `cancel` turns true, then write the cache.
    pub async fn serve(
        self: Arc<Self>,
        listener: tokio::net::TcpListener,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) {
        self.serve_shared(Arc::new(listener), cancel).await
    }

    /// [`Self::serve`] on a listener the caller keeps open, so that another relay can take the
    /// address over without closing it.
    pub(crate) async fn serve_shared(
        self: Arc<Self>,
        listener: Arc<tokio::net::TcpListener>,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) {
        // Learn what each upstream serves, so `/v1/info` lists only what can be answered.
        for resolver in self.resolvers.iter() {
            if !resolver.is_bundle() {
                resolver.learn_info();
            }
        }
        listen::serve(listener, self.router(), self.limits, cancel).await;
        let cache = self.cache.clone();
        let _ = tokio::task::spawn_blocking(move || cache.flush()).await;
    }

    /// Release the cache directory, which one relay at a time may hold. [`Self::serve`] wrote the
    /// file when it ended. Blocks while a write runs.
    pub(crate) fn close_cache(&self) {
        self.cache.close();
    }

    /// Hold what `old`, which this relay replaces, held in memory instead of what its file
    /// restored: there may be no file, or not the last state of it, and a published record has no
    /// other source. Each entry passes the same checks as a restored one.
    pub(crate) fn adopt_cache(&self, old: &Relay) {
        self.cache
            .adopt(&old.cache, &|set, fetched, ttl, source, stale_limit| {
                let kept = Kept {
                    fetched,
                    ttl,
                    source,
                    stale_limit,
                };
                let (catalog, dht) = (self.catalog.is_some(), self.key_lookup.is_some());
                let key = self.key.as_deref();
                keeps(
                    key,
                    &self.resolvers,
                    catalog,
                    dht,
                    set,
                    kept,
                    (self.clock)(),
                )
            });
    }

    /// The `/v1` service.
    pub(crate) fn router(self: &Arc<Self>) -> axum::Router {
        axum::Router::new()
            .fallback(handle)
            .with_state(Arc::clone(self))
    }

    /// Whether some source can answer `namespace`: the catalog for content ids, each resolver
    /// for what its `/v1/info` lists (everything until it answers), each bundle source for
    /// what bundles hold.
    fn serves(&self, namespace: Namespace) -> bool {
        (self.catalog.is_some() && namespace == Namespace::AceStream)
            || (namespace == Namespace::Key
                && (self.key_lookup.is_some() || self.accepts_records()))
            || self
                .resolvers
                .iter()
                .any(|resolver| resolver.relays(namespace))
    }

    fn namespaces(&self) -> Vec<Namespace> {
        NAMESPACES
            .into_iter()
            .filter(|namespace| self.serves(*namespace))
            .collect()
    }

    /// Ask each upstream's `/v1/info` again when due (at most hourly, in the background), so
    /// a namespace an upstream adds is offered without a restart.
    fn refresh_info(&self) {
        for resolver in self.resolvers.iter() {
            if !resolver.is_bundle() {
                resolver.learn_info();
            }
        }
    }

    /// A parsed name this relay serves, or the `400` to answer (given the batch index).
    fn check_name(
        &self,
        parsed: Result<Name, NameError>,
    ) -> Result<Name, fn(Option<usize>) -> Response> {
        self.refresh_info();
        match parsed {
            Ok(name) if self.serves(name.namespace()) => Ok(name),
            Ok(_) | Err(NameError::UnsupportedNamespace) => Err(unsupported),
            Err(_) => Err(|index| {
                error(
                    StatusCode::BAD_REQUEST,
                    "invalid_name",
                    "the name is not valid",
                    index,
                )
            }),
        }
    }

    /// Look `name` up: a fresh cached answer, else the source chain, else a stale cached
    /// answer.
    ///
    /// Concurrent misses for one name are not coalesced: each runs the chain. They are bounded
    /// by the rate limits and [`MAX_LOOKUPS`], and the resolver clients' own answer caches
    /// absorb repeated upstream questions.
    async fn lookup(&self, name: &Name, via: &Via) -> Answer {
        let now = (self.clock)();
        let cached = self.cache.get(name);
        if let Some(entry) = cached
            .as_ref()
            .filter(|entry| !self.superseded(name, entry))
        {
            if let Some(ttl) = fresh_ttl(entry, now) {
                return Answer::Found {
                    entry: Arc::clone(entry),
                    ttl,
                    stale: false,
                };
            }
        }
        // The whole lookup, waiting for a slot included, fits in one budget.
        let deadline = tokio::time::Instant::now() + self.budget.lookup;
        let Ok(Ok(_permit)) = tokio::time::timeout_at(deadline, self.lookups.acquire()).await
        else {
            // The relay's own overload: the one case for `503` and `Retry-After`.
            return Answer::Busy {
                retry_after: BUSY_RETRY_AFTER,
            };
        };
        let forward = via.forward(&self.id);
        // The catalog answers first when it is healthy; resolvers start a stagger later each,
        // or at once when everything before them failed. Every configured source has a slot,
        // the imported bundles included, so stale fallback can find the one that answered.
        let offset = u32::from(self.catalog.is_some() || self.key_lookup.is_some());
        let stagger = |index: usize| crate::resolvers::RESOLVER_STAGGER * (index as u32 + offset);
        let mut resolvers = self.resolvers.iter();
        let upstream: [Option<Entry<RelaySource<'_>>>; MAX_SOURCES] =
            std::array::from_fn(|index| {
                let resolver = resolvers.next()?;
                let source = RelaySource::Upstream {
                    relay: self,
                    resolver,
                    deadline,
                };
                // The loop guard stops forwarding over HTTP; a local bundle forwards nothing.
                (forward.is_some() || resolver.is_bundle())
                    .then(|| Entry::new(source, Start::After(stagger(index))))
            });
        let catalog = self.catalog.as_ref().map(|_| {
            Entry::new(
                RelaySource::Catalog {
                    relay: self,
                    deadline,
                },
                Start::Now,
            )
        });
        let dht = self.key_lookup.as_ref().map(|_| {
            Entry::new(
                RelaySource::Dht {
                    relay: self,
                    deadline,
                    forward: forward.is_some(),
                },
                Start::Now,
            )
        });
        let [r0, r1, r2, r3, r4] = upstream;
        // The relay's own check runs inside the chain, so an answer it rejects lets the other
        // sources go on.
        let check = |name: &Name, fetched: &Fetched| {
            verify_set(name, &fetched.set, &TransportRules, (self.clock)())
                .map(|_| ())
                .map_err(|error| {
                    crate::alog!("[relay] an answer failed the relay's own checks: {error}");
                    "failed the relay's checks"
                })
        };
        let chain = Chain::new(name, [catalog, dht, r0, r1, r2, r3, r4]).resolve(check);
        let chain = FORWARDED_VIA.scope(forward.as_deref().map(Arc::from), chain);
        // Each source gives up at the deadline on its own (as unavailable), so the chain ends
        // with every source's outcome and stale fallback still applies. This outer bound only
        // backs that up.
        let Ok(resolution) = tokio::time::timeout_at(deadline + DEADLINE_SLACK, chain).await else {
            return Answer::Upstream;
        };
        let now = (self.clock)();
        match resolution {
            Resolution::Found(Answered { answer, .. }) => {
                let stale = answer.stale;
                match self.build(name, answer, now) {
                    Some((entry, storable, keep_ttl)) => {
                        let entry = Arc::new(entry);
                        let ttl = if (storable || keep_ttl) && !stale {
                            entry.ttl
                        } else {
                            0
                        };
                        if !storable {
                            // A newer answer that may not be kept still supersedes the kept
                            // one: never fall back to an older pointer later (spec §8).
                            self.cache
                                .remove_if(name, |held| supersedes(&entry, held, now));
                            return Answer::Found { entry, ttl, stale };
                        }
                        // Stored in one step against what the cache holds, so a concurrent
                        // lookup or publish of a newer pointer is never overwritten.
                        let held = self.cache.update(name.clone(), |held| match held {
                            Some(held) if !supersedes(&entry, held, now) => {
                                // The same pointer as a published record: the record keeps
                                // answering, now counted as confirmed.
                                (held.source == PUT_SOURCE && held.seq == entry.seq).then(|| {
                                    Arc::new(held.refreshed(now, published_ttl(held, now)))
                                })
                            }
                            _ => Some(Arc::clone(&entry)),
                        });
                        match held {
                            Some(held) if !Arc::ptr_eq(&held, &entry) => Answer::Found {
                                ttl: fresh_ttl(&held, now).unwrap_or(0),
                                entry: held,
                                stale,
                            },
                            _ => Answer::Found { entry, ttl, stale },
                        }
                    }
                    None => Answer::Upstream,
                }
            }
            Resolution::Failed(failed) => {
                // A published record whose pointer has not expired: nothing newer was found,
                // so it still answers (its own signature vouches for it, not a source). Never
                // once a higher `seq` was accepted for the name since (spec §8).
                if let Some(entry) = self.cache.get(name).filter(|entry| {
                    entry.source == PUT_SOURCE
                        && entry.expires_at.is_some_and(|x| now < x)
                        && !self.superseded(name, entry)
                }) {
                    // Fresh again for a while, so the next lookups don't each wait for the sources.
                    let ttl = published_ttl(&entry, now);
                    let refreshed = self.cache.update(name.clone(), |held| {
                        held.filter(|held| Arc::ptr_eq(held, &entry))
                            .map(|held| Arc::new(held.refreshed(now, ttl)))
                    });
                    return Answer::Found {
                        entry: refreshed.unwrap_or(entry),
                        ttl,
                        stale: false,
                    };
                }
                // Upstreams left out by the loop guard might have had the name.
                let cut = via_cut(&forward, &self.resolvers, name.namespace());
                if let (Combined::NotFound { ttl }, false) = (failed.combined(), cut) {
                    self.cache.remove(name);
                    return Answer::NotFound {
                        negative_ttl: ttl
                            .map_or(DEFAULT_NEGATIVE_TTL, |ttl| ttl.as_secs())
                            .min(api::MAX_NEGATIVE_TTL.as_secs()),
                    };
                }
                // Stale-if-error: only when the source that gave the cached answer was itself
                // unavailable just now (spec §7.2). The cache is read again: another lookup may
                // have kept a newer answer while this one waited.
                let current = self
                    .cache
                    .get(name)
                    .filter(|entry| !self.superseded(name, entry));
                if let Some(entry) = &current {
                    if let Some(ttl) = fresh_ttl(entry, now) {
                        return Answer::Found {
                            entry: Arc::clone(entry),
                            ttl,
                            stale: false,
                        };
                    }
                }
                let _ = cached;
                if let Some(entry) = current.filter(|entry| stale_allowed(entry, now)) {
                    let unavailable = self
                        .source_index(entry.source)
                        .is_some_and(|index| matches!(failed.ended[index], Ended::Unavailable(_)));
                    if unavailable {
                        return Answer::Found {
                            entry,
                            ttl: 0,
                            stale: true,
                        };
                    }
                }
                // A lookup the loop guard kept from some upstream, here or further up the
                // chain, says nothing about the sources being down: whoever asked may have
                // forged its `Open-Resolver-Via`. Answer `508 hop_limit`, which no client or
                // relay remembers as an outage (spec §8).
                let looped = failed
                    .ended
                    .iter()
                    .any(|ended| matches!(ended, Ended::Unavailable(Some(miss)) if *miss == LOOP));
                if cut || looped {
                    return Answer::HopLimit;
                }
                // No source applied at all: the name's namespace is not one this relay can
                // answer after all (spec §5.7), not an outage.
                let applied = failed
                    .ended
                    .iter()
                    .any(|ended| !matches!(ended, Ended::Absent | Ended::NotApplicable));
                if !applied {
                    // A `key:` name this relay holds only through publishing: it has no record
                    // for it now, and a publisher may put one any moment.
                    if name.namespace() == Namespace::Key && self.accepts_records() {
                        return Answer::NotFound { negative_ttl: 0 };
                    }
                    return Answer::Unsupported;
                }
                // The relay works; its sources gave no answer for this name. A `504` that no
                // client or relay remembers as the relay being down (spec §8).
                Answer::Upstream
            }
        }
    }

    /// Whether `entry` holds a pointer older than one accepted for `name` since it was kept
    /// (through another source, or a publish): never served, fresh or stale (spec §8).
    fn superseded(&self, name: &Name, entry: &cache::Entry) -> bool {
        entry.seq.is_some_and(|seq| {
            self.resolvers
                .checker()
                .sequence(name)
                .is_some_and(|highest| highest > seq)
        })
    }

    /// The chain slot of the source with `fingerprint`.
    fn source_index(&self, fingerprint: u64) -> Option<usize> {
        match fingerprint {
            CATALOG_SOURCE => return self.catalog.is_some().then_some(0),
            DHT_SOURCE => return self.key_lookup.is_some().then_some(1),
            _ => {}
        }
        self.resolvers
            .iter()
            .position(|resolver| resolver.fingerprint() == fingerprint)
            .map(|index| index + 2)
    }

    /// The record set the relay serves for an accepted answer: provenance kept and one hop
    /// added, the relay's own attestation for a content id, checked once more.
    /// Also returns whether it may be stored, and whether its ttl stands for clients even
    /// though it is not stored (a bundle answer).
    fn build(&self, name: &Name, fetched: Fetched, now: u64) -> Option<(cache::Entry, bool, bool)> {
        let Fetched {
            mut set,
            ttl,
            storable,
            source,
            keep_ttl,
            stale_window,
            ..
        } = fetched;
        // The relay's own catalog and DHT lookups pass through no other relay.
        if source != CATALOG_SOURCE && source != DHT_SOURCE {
            set.claim.hops = set.claim.hops.saturating_add(1).min(MAX_SEQ);
        }
        if let (Some(key), Name::AceStream(_)) = (&self.key, name) {
            let public = key.public();
            let own = |record: &ChainRecord| matches!(record, ChainRecord::Attestation(attestation) if attestation.key == public);
            if set.chain.len() < MAX_ATTESTATIONS && !set.chain.iter().any(own) {
                if let Some(attestation) = key.attest(
                    name,
                    &set.content,
                    set.claim.origin,
                    now,
                    now + ATTESTATION_VALIDITY,
                ) {
                    set.chain.push(ChainRecord::Attestation(attestation));
                }
            }
        }
        let checked = match verify_set(name, &set, &TransportRules, now) {
            Ok(checked) => checked,
            Err(error) => {
                crate::alog!("[relay] an answer failed the relay's own checks: {error}");
                return None;
            }
        };
        let ttl = checked.cap_ttl(ttl.as_secs().min(api::MAX_TTL.as_secs()), now);
        let storable = storable && ttl > 0 && !checked.in_skew_window(now);
        let stale_limit =
            stale_window.map_or(STALE_LIMIT, |window| window.as_secs().min(STALE_LIMIT));
        Some((
            cache::Entry::new(&set, now, ttl, checked.expires_at, source, stale_limit),
            storable,
            keep_ttl && ttl > 0 && !checked.in_skew_window(now),
        ))
    }

    async fn catalog_lookup(
        &self,
        name: &Name,
        deadline: tokio::time::Instant,
    ) -> Outcome<Fetched, &'static str> {
        let (Some(catalog), Name::AceStream(key)) = (&self.catalog, name) else {
            return Outcome::NotApplicable;
        };
        let remembered = self.catalog_down.remembered();
        if remembered == Remembered::Outage {
            return Outcome::Unavailable("catalog remembered down");
        }
        let epoch = self.catalog_down.epoch();
        let claim = RetryClaim {
            down: &self.catalog_down,
            epoch,
            held: remembered == Remembered::RetryDue,
        };
        let result = match tokio::time::timeout_at(deadline, catalog(*key)).await {
            Ok(result) => result,
            Err(_) => {
                // No answer within the relay's budget: down from the relay's point of view
                // (ignored if it answered another lookup meanwhile).
                claim.reported();
                self.catalog_down.note(epoch);
                return Outcome::Unavailable("catalog timed out");
            }
        };
        claim.reported();
        match result {
            Ok(payload) => {
                self.catalog_down.clear();
                if !ace_resolve::record::PayloadRules::accepts(
                    &TransportRules,
                    ACESTREAM_TRANSPORT,
                    &payload,
                ) {
                    // Data that fails the checks is absent (spec §5.2): HLS origins, protected or
                    // keyless descriptors are never served.
                    return Outcome::NotFound {
                        ttl: None,
                        reason: "the catalog's descriptor is not servable",
                    };
                }
                Outcome::Found(Fetched {
                    set: RecordSet {
                        name: name.clone(),
                        chain: Vec::new(),
                        content: ContentRecord::new(ACESTREAM_TRANSPORT, payload),
                        claim: Claim {
                            origin: Origin::Catalog,
                            hops: 0,
                        },
                    },
                    ttl: CATALOG_TTL,
                    storable: true,
                    keep_ttl: false,
                    stale: false,
                    stale_window: None,
                    attested: false,
                    source: CATALOG_SOURCE,
                })
            }
            Err(error) if error.is_catalog_outage() => {
                if self.catalog_down.note(epoch) {
                    crate::alog!(
                        "[relay] catalog unreachable; answering from upstream resolvers and cached answers for a while"
                    );
                }
                Outcome::Unavailable("catalog unreachable")
            }
            Err(_) => {
                self.catalog_down.clear();
                Outcome::NotFound {
                    ttl: None,
                    reason: "not in the catalog",
                }
            }
        }
    }
}

/// A retry claimed from the catalog's down-memory, released if dropped before it reports.
struct RetryClaim<'a> {
    down: &'a DownMemory,
    epoch: ace_resolve::down::Epoch,
    held: bool,
}

impl RetryClaim<'_> {
    fn reported(mut self) {
        self.held = false;
    }
}

impl Drop for RetryClaim<'_> {
    fn drop(&mut self) {
        if self.held {
            self.down.abandon_retry(self.epoch);
        }
    }
}

/// What the cache file says about an entry besides its record set.
struct Kept {
    fetched: u64,
    ttl: u64,
    source: u64,
    stale_limit: u64,
}

/// [`restorable`], under the relay's own attestation `key`: with one, a content-id answer is
/// served only as this relay attests it now, so an entry kept without it (or under a rotated
/// key) is dropped and fetched again.
fn keeps(
    key: Option<&AttestationKey>,
    resolvers: &Resolvers,
    has_catalog: bool,
    has_dht: bool,
    set: &RecordSet,
    kept: Kept,
    now: u64,
) -> Option<Option<u64>> {
    if let (Some(key), Name::AceStream(_)) = (key, &set.name) {
        let public = key.public();
        let attested = set.chain.iter().any(|record| {
            matches!(record, ChainRecord::Attestation(attestation) if attestation.key == public)
        });
        if !attested && set.chain.len() < MAX_ATTESTATIONS {
            return None;
        }
    }
    restorable(resolvers, has_catalog, has_dht, set, kept, now)
}

/// Whether a restored cache entry is kept, and its expiry: its source is still configured and
/// still accepts it, and it may still be served at least stale.
fn restorable(
    resolvers: &Resolvers,
    has_catalog: bool,
    has_dht: bool,
    set: &RecordSet,
    kept: Kept,
    now: u64,
) -> Option<Option<u64>> {
    let Kept {
        fetched,
        ttl,
        source,
        stale_limit,
    } = kept;
    if ttl == 0 || fetched > now + CLOCK_SKEW {
        return None;
    }
    // The relay's own DHT answers only while it still looks names up in the DHT.
    if source == DHT_SOURCE && !has_dht {
        return None;
    }
    let own_key_record =
        set.name.namespace() == Namespace::Key && matches!(source, DHT_SOURCE | PUT_SOURCE);
    let trust = if own_key_record {
        // Self-certifying: the relay's own DHT lookups and published records need no source.
        SourceTrust::default()
    } else if source == CATALOG_SOURCE {
        has_catalog.then_some(ace_resolve::SourceTrust {
            vouches: true,
            pinned: None,
        })?
    } else {
        // Bundle answers are never kept; an entry claiming one is not restored either.
        let resolver = resolvers
            .iter()
            .find(|resolver| resolver.fingerprint() == source)
            .filter(|resolver| !resolver.is_bundle())?;
        resolver.source_trust().clone()
    };
    let checked = verify_set(&set.name, set, &TransportRules, now).ok()?;
    let timing = cache::Entry::timing(fetched, ttl, checked.expires_at, stale_limit);
    // A published record is kept until its pointer expires, which `verify_set` checked.
    let published = own_key_record && source == PUT_SOURCE;
    if !published && fresh_ttl(&timing, now).is_none() && !stale_allowed(&timing, now) {
        return None;
    }
    // A content id stays vouched for only by what vouched for it when it was fetched: a source
    // still trusted for content ids, or an attestation by a key still trusted.
    // A source that pins attesters vouches only through them, as on a live answer.
    if set.name.namespace() == Namespace::AceStream && (!trust.vouches || trust.pinned.is_some()) {
        let attested = checked.attested.iter().any(|attested| {
            resolvers.attesters().contains(&attested.key)
                || trust
                    .pinned
                    .as_deref()
                    .is_some_and(|pinned| pinned.contains(&attested.key))
        });
        if !attested {
            return None;
        }
    }
    // A kept pointer raises the sequence memory again, so no source can bring an older one
    // back after a restart; one older than the memory already holds is dropped.
    if set.name.namespace() == Namespace::Key {
        resolvers
            .checker()
            .accept(
                &set.name,
                set,
                &TransportRules,
                now,
                &SourceTrust::default(),
            )
            .ok()?;
    }
    Some(checked.expires_at)
}

/// The remaining reuse time of a cached answer still fresh at `now`.
fn fresh_ttl(entry: &cache::Entry, now: u64) -> Option<u64> {
    let until = entry.fetched.saturating_add(entry.ttl);
    if now >= until || entry.expires_at.is_some_and(|x| now >= x) {
        return None;
    }
    let ttl = until - now;
    Some(entry.expires_at.map_or(ttl, |x| ttl.min(x - now)))
}

/// Whether `new` may replace `held` for one `key:` name: never with a lower `seq` than an
/// unexpired held pointer, and a published record is not replaced by the same pointer from a
/// source, so it keeps answering until it expires.
fn supersedes(new: &cache::Entry, held: &cache::Entry, now: u64) -> bool {
    let (Some(new_seq), Some(held_seq)) = (new.seq, held.seq) else {
        return true;
    };
    if held.expires_at.is_some_and(|x| now >= x) {
        return true;
    }
    new_seq > held_seq
        || (new_seq == held_seq && (held.source != PUT_SOURCE || new.source == PUT_SOURCE))
}

/// The fresh time a published record gets when it answers: [`PUT_FRESH`], never past its
/// pointer's expiry.
fn published_ttl(entry: &cache::Entry, now: u64) -> u64 {
    entry
        .expires_at
        .map_or(0, |x| x.saturating_sub(now).min(PUT_FRESH))
}

/// Whether a cached answer may still be served after errors: never once its pointer or
/// attestation has expired (the same boundary as fresh reuse; the clock-skew window is for a
/// fresh answer only), and at most its stale limit after its ttl ran out: the source's
/// `stale-if-error`, at most [`STALE_LIMIT`].
fn stale_allowed(entry: &cache::Entry, now: u64) -> bool {
    entry.expires_at.is_none_or(|x| now < x)
        && now
            <= entry
                .fetched
                .saturating_add(entry.ttl)
                .saturating_add(entry.stale_limit.min(STALE_LIMIT))
}

/// Whether the loop guard kept HTTP upstreams that serve `namespace` from being asked.
fn via_cut(forward: &Option<String>, resolvers: &Resolvers, namespace: Namespace) -> bool {
    forward.is_none()
        && resolvers
            .iter()
            .any(|resolver| !resolver.is_bundle() && resolver.relays(namespace))
}

fn info_document(
    namespaces: &[Namespace],
    key: Option<&AttestationKey>,
    records_put: bool,
) -> String {
    let namespaces: Vec<&str> = namespaces.iter().map(|ns| ns.token()).collect();
    let keys: Vec<String> = key.iter().map(|key| hex::encode(key.public())).collect();
    serde_json::json!({
        "protocol": "open-resolver",
        "version": 1,
        "namespaces": namespaces,
        "media_types": [ACESTREAM_TRANSPORT],
        "attestation_keys": keys,
        "limits": {
            "max_batch_names": MAX_BATCH_NAMES,
            "max_payload_bytes": ace_resolve::record::MAX_PAYLOAD_BYTES,
            "max_response_bytes": api::MAX_RESPONSE_BYTES,
            "max_batch_response_bytes": MAX_BATCH_RESPONSE_BYTES,
        },
        "features": if records_put { vec!["records-put"] } else { Vec::new() },
    })
    .to_string()
}

/// An accepted answer from one of the relay's sources.
struct Fetched {
    set: RecordSet,
    ttl: Duration,
    storable: bool,
    /// Not stored, but clients may reuse it for its ttl (a bundle answer).
    keep_ttl: bool,
    /// An upstream relay served it stale: passed on stale, with ttl 0.
    stale: bool,
    /// The source's `stale-if-error` window.
    stale_window: Option<Duration>,
    /// A trusted attestation vouched for it (spec §7.2 attester trust).
    attested: bool,
    source: u64,
}

/// One of the relay's sources for one lookup.
enum RelaySource<'a> {
    Catalog {
        relay: &'a Relay,
        deadline: tokio::time::Instant,
    },
    /// The relay's own DHT lookup for `key:` names.
    Dht {
        relay: &'a Relay,
        deadline: tokio::time::Instant,
        /// The loop guard lets this lookup reach open resolvers.
        forward: bool,
    },
    Upstream {
        relay: &'a Relay,
        resolver: &'a Resolver,
        deadline: tokio::time::Instant,
    },
}

impl Source for RelaySource<'_> {
    type Answer = Fetched;
    type Error = &'static str;

    fn id(&self) -> SourceId {
        match self {
            Self::Catalog { .. } => SourceId::CATALOG,
            Self::Dht { .. } => SourceId("dht"),
            Self::Upstream { .. } => SourceId::RESOLVER,
        }
    }

    fn serves(&self, namespace: Namespace) -> bool {
        match self {
            Self::Catalog { .. } => namespace == Namespace::AceStream,
            Self::Dht { .. } => namespace == Namespace::Key,
            Self::Upstream { resolver, .. } => resolver.relays(namespace),
        }
    }

    fn trust(&self, namespace: Namespace) -> Trust {
        match self {
            Self::Catalog { .. } => Trust::Trusted,
            // `key:` answers are self-certifying: the DHT needs no trust.
            Self::Dht { .. } => Trust::Untrusted,
            Self::Upstream { resolver, .. } => resolver.trust(namespace),
        }
    }

    async fn resolve(self, name: &Name) -> Outcome<Fetched, &'static str> {
        match self {
            Self::Catalog { relay, deadline } => relay.catalog_lookup(name, deadline).await,
            Self::Dht {
                relay,
                deadline,
                forward,
            } => {
                let Some(lookup) = &relay.key_lookup else {
                    return Outcome::NotApplicable;
                };
                let Ok(outcome) =
                    tokio::time::timeout_at(deadline, lookup(name.clone(), forward)).await
                else {
                    return Outcome::Unavailable("DHT lookup timed out");
                };
                match outcome {
                    Outcome::Found(set) => Outcome::Found(Fetched {
                        set,
                        ttl: DHT_TTL,
                        storable: true,
                        keep_ttl: false,
                        stale: false,
                        stale_window: None,
                        attested: false,
                        source: DHT_SOURCE,
                    }),
                    Outcome::NotFound { reason, .. } => Outcome::NotFound {
                        ttl: Some(DHT_NEGATIVE_TTL),
                        reason,
                    },
                    Outcome::Unavailable(reason) => Outcome::Unavailable(reason),
                    Outcome::NotApplicable => Outcome::NotApplicable,
                }
            }
            Self::Upstream {
                relay,
                resolver,
                deadline,
            } => {
                let asked = resolver.resolve_set(&relay.resolvers, name);
                let Ok(outcome) = tokio::time::timeout_at(deadline, asked).await else {
                    return Outcome::Unavailable("upstream timed out");
                };
                match outcome {
                    Outcome::Found(Relayed {
                        set,
                        vouch,
                        ttl,
                        storable,
                        stale,
                        stale_window,
                    }) => Outcome::Found(Fetched {
                        set,
                        ttl,
                        storable,
                        keep_ttl: resolver.is_bundle(),
                        stale,
                        stale_window,
                        attested: vouch.is_attested(),
                        source: resolver.fingerprint(),
                    }),
                    Outcome::NotFound { ttl, .. } => Outcome::NotFound {
                        ttl,
                        reason: "not found upstream",
                    },
                    Outcome::Unavailable(miss) if miss == LOOP_MISS => Outcome::Unavailable(LOOP),
                    Outcome::Unavailable(_) => Outcome::Unavailable("upstream unavailable"),
                    Outcome::NotApplicable => Outcome::NotApplicable,
                }
            }
        }
    }

    fn attested(answer: &Fetched) -> bool {
        answer.attested
    }
}

/// What the relay answers for one name.
enum Answer {
    Found {
        entry: Arc<cache::Entry>,
        ttl: u64,
        stale: bool,
    },
    NotFound {
        negative_ttl: u64,
    },
    /// The relay's own lookup slots are full: `503` with `Retry-After`.
    Busy {
        retry_after: u64,
    },
    /// The relay's sources gave no answer for this lookup: `504 upstream_unavailable`, about
    /// this lookup only.
    Upstream,
    /// The loop guard kept the lookup from an upstream that might have the name: `508`.
    HopLimit,
    /// No source applies to the name: `400 unsupported_namespace`.
    Unsupported,
}

/// The `Open-Resolver-Via` of a request: the relays it has passed.
struct Via {
    /// The validated list, comma-separated.
    list: String,
    count: usize,
    /// Malformed or at the limit: the relay answers but does not forward.
    exhausted: bool,
}

impl Via {
    /// Every `Open-Resolver-Via` field line counts, as one comma-separated list (RFC 9110
    /// §5.3). A malformed value or too many relays stop forwarding; ids that look valid still
    /// count for loop detection.
    fn parse(headers: &HeaderMap) -> Self {
        let mut lines = headers
            .get_all(ace_swarm::http_fetch::VIA_HEADER)
            .iter()
            .peekable();
        if lines.peek().is_none() {
            return Self {
                list: String::new(),
                count: 0,
                exhausted: false,
            };
        }
        let mut ids: Vec<&str> = Vec::new();
        let mut valid = true;
        let mut length = 0;
        for line in lines {
            let Ok(text) = line.to_str() else {
                valid = false;
                continue;
            };
            length += text.len() + 1;
            for id in text.split(',').map(str::trim) {
                if id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit()) {
                    if ids.len() < MAX_VIA + 1 {
                        ids.push(id);
                    } else {
                        valid = false;
                    }
                } else {
                    valid = false;
                }
            }
        }
        let valid = valid && length <= MAX_VIA * 18 + 1 && ids.len() <= MAX_VIA;
        Self {
            list: ids.join(","),
            count: if valid { ids.len() } else { MAX_VIA },
            exhausted: !valid || ids.len() >= MAX_VIA,
        }
    }

    fn names(&self, id: &str) -> bool {
        self.list
            .split(',')
            .any(|seen| seen.eq_ignore_ascii_case(id))
    }

    /// The header to forward with, or `None` when the lookup must not be forwarded.
    fn forward(&self, id: &str) -> Option<String> {
        if self.exhausted || self.count >= MAX_VIA {
            return None;
        }
        Some(if self.list.is_empty() {
            id.to_owned()
        } else {
            format!("{},{id}", self.list)
        })
    }
}

fn respond(status: StatusCode, cache_control: &'static str, body: String) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(cache_control),
    );
    response
}

fn error(status: StatusCode, code: &str, message: &str, index: Option<usize>) -> Response {
    let mut object = serde_json::json!({ "code": code, "message": message });
    if let Some(index) = index {
        object["index"] = index.into();
    }
    let mut response = respond(
        status,
        "no-store",
        serde_json::json!({ "error": object }).to_string(),
    );
    // A client that sent a bad or unauthorised request gets no keep-alive to hold a slot with.
    if status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

fn unauthorized(denied: Denied) -> Response {
    let mut response = error(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "a valid bearer token is required",
        None,
    );
    let challenge = match denied {
        Denied::Missing => r#"Bearer realm="open-resolver""#,
        Denied::Invalid => r#"Bearer realm="open-resolver", error="invalid_token""#,
    };
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static(challenge),
    );
    response
}

fn rate_limited(wait: Duration) -> Response {
    let mut response = error(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "rate limit reached",
        None,
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from(wait.as_secs()));
    response
}

/// The single entry point: `/v1` is routed by hand so every reply, including an unknown path,
/// has the protocol's JSON shape.
async fn handle(State(relay): State<Arc<Relay>>, request: Request) -> Response {
    let path = request.uri().path();
    if path.len() > MAX_PATH_BYTES {
        return error(StatusCode::NOT_FOUND, "not_found", "unknown path", None);
    }
    let method = request.method().clone();
    enum Route {
        Info,
        Batch,
        Resolve(String),
        Records(String),
    }
    let route = match path {
        "/v1/info" => Route::Info,
        "/v1/resolve" => Route::Batch,
        _ => match (
            path.strip_prefix("/v1/resolve/"),
            path.strip_prefix("/v1/records/"),
        ) {
            (Some(name), _) if !name.is_empty() => Route::Resolve(name.to_owned()),
            (_, Some(name)) if !name.is_empty() => Route::Records(name.to_owned()),
            _ => return error(StatusCode::NOT_FOUND, "not_found", "unknown path", None),
        },
    };
    let allowed = match route {
        Route::Info | Route::Resolve(_) => Method::GET,
        Route::Batch => Method::POST,
        Route::Records(_) => Method::PUT,
    };
    if method != allowed {
        let mut response = error(
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "method not allowed",
            None,
        );
        response.headers_mut().insert(
            header::ALLOW,
            HeaderValue::from_str(allowed.as_str()).unwrap(),
        );
        return response;
    }
    // `/v1/info` reveals no names and needs no token (spec §5.6).
    if let Route::Info = route {
        // A downstream relay learns what this one serves here: refresh what the upstreams
        // serve first (throttled), so a namespace an upstream added shows up.
        relay.refresh_info();
        let info = info_document(
            &relay.namespaces(),
            relay.key.as_deref(),
            relay.accepts_records(),
        );
        return respond(StatusCode::OK, "no-cache", info);
    }
    let caller = match relay.gate.authorize(
        request
            .headers()
            .get(header::AUTHORIZATION)
            .map(HeaderValue::as_bytes),
    ) {
        Ok(caller) => caller,
        Err(denied) => return unauthorized(denied),
    };
    let via = Via::parse(request.headers());
    if via.names(&relay.id) {
        return error(
            StatusCode::LOOP_DETECTED,
            "loop_detected",
            "this relay already forwarded the lookup",
            None,
        );
    }
    match route {
        Route::Info => unreachable!("answered above"),
        Route::Records(raw) => {
            let (parts, body) = request.into_parts();
            put_record(&relay, caller, &raw, &parts.headers, body).await
        }
        Route::Resolve(raw) => {
            let parsed =
                parse_path_name(&raw).map_or(Err(NameError::Syntax), |text| Name::parse(&text));
            let name = match relay.check_name(parsed) {
                Ok(name) => name,
                Err(response) => return response(None),
            };
            if let Err(wait) = relay.gate.take(caller, 1) {
                return rate_limited(wait);
            }
            let answer = relay.lookup(&name, &via).await;
            single(&name, answer, request.headers(), (relay.clock)())
        }
        Route::Batch => {
            let (parts, body) = request.into_parts();
            batch(&relay, caller, &via, &parts.headers, body).await
        }
    }
}

/// Percent-decode a path suffix exactly once (spec §5.3). `None` on a bad escape or non-UTF-8.
fn parse_path_name(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let hex = raw.get(at + 1..at + 3)?;
            // `from_str_radix` alone would accept a sign (`%+1`), so check the digits first.
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            out.push(u8::from_str_radix(hex, 16).ok()?);
            at += 3;
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn found_body(entry: &cache::Entry, ttl: u64, stale: bool) -> String {
    let mut body = String::with_capacity(entry.json.len() + 48);
    let _ = write!(
        body,
        "{{\"status\":\"found\",\"ttl\":{ttl},\"stale\":{stale},"
    );
    body.push_str(&entry.json[1..]);
    body
}

fn not_found_body(name: &Name, negative_ttl: u64) -> String {
    serde_json::json!({
        "status": "not_found",
        "name": name.to_string(),
        "negative_ttl": negative_ttl,
    })
    .to_string()
}

fn unavailable_body(name: &Name, retry_after: u64) -> String {
    serde_json::json!({
        "status": "unavailable",
        "name": name.to_string(),
        "retry_after": retry_after,
    })
    .to_string()
}

/// An unavailable answer about this lookup only (spec §5.4, §8): `reason` says why, and it is
/// never remembered as the relay being down. Unsupported names carry no retry hint.
fn per_lookup_body(name: &Name, reason: &str) -> String {
    let mut body = serde_json::json!({
        "status": "unavailable",
        "name": name.to_string(),
        "reason": reason,
    });
    if reason != "unsupported_namespace" {
        body["retry_after"] = 0.into();
    }
    body.to_string()
}

/// Whether `If-None-Match` matches `etag` (RFC 9110 §13.1.2): a field value that is exactly
/// `*`, or any listed entity tag by weak comparison, so `W/"x"` matches `"x"`. Entity tags are
/// read as quoted strings, so a comma inside one is part of the tag; a malformed list matches
/// nothing.
fn none_match(request: &HeaderMap, etag: &str) -> bool {
    let ours = etag.trim().trim_start_matches("W/");
    request
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| {
            value.trim() == "*" || entity_tags(value).is_some_and(|tags| tags.contains(&ours))
        })
}

/// The opaque tags (quotes included) of an `If-None-Match` list, or `None` when malformed.
fn entity_tags(value: &str) -> Option<Vec<&str>> {
    let mut tags = Vec::new();
    let mut rest = value;
    loop {
        rest = rest.trim_start_matches([' ', '\t', ',']);
        if rest.is_empty() {
            return Some(tags);
        }
        rest = rest.strip_prefix("W/").unwrap_or(rest);
        let body = rest.strip_prefix('"')?;
        let end = body.find('"')?;
        tags.push(&rest[..end + 2]);
        rest = &body[end + 1..];
        // Tags are separated by a comma, with optional whitespace.
        let after = rest.trim_start_matches([' ', '\t']);
        if !after.is_empty() && !after.starts_with(',') {
            return None;
        }
        rest = after;
    }
}

/// How long after `ttl` (from `now`) a client may use `entry` once this relay fails: its
/// stale limit, never past its signed expiry.
fn stale_if_error(entry: &cache::Entry, ttl: u64, now: u64) -> u64 {
    let limit = entry.stale_limit.min(STALE_LIMIT);
    match entry.expires_at {
        Some(x) => limit.min(x.saturating_sub(now.saturating_add(ttl))),
        None => limit,
    }
}

fn single(name: &Name, answer: Answer, request: &HeaderMap, now: u64) -> Response {
    match answer {
        Answer::Found { entry, ttl, stale } => {
            // A current answer says how long it may serve after errors (spec §7.2); a stale one
            // is used once, so it says nothing more.
            let cache_control = if stale {
                format!("private, max-age={ttl}")
            } else {
                format!(
                    "private, max-age={ttl}, stale-if-error={}",
                    stale_if_error(&entry, ttl, now)
                )
            };
            let cache_control = HeaderValue::from_str(&cache_control).unwrap();
            let etag = HeaderValue::from_str(&entry.etag).unwrap();
            // A stale answer is never confirmed as current with a `304`.
            let revalidated = !stale && none_match(request, &entry.etag);
            let mut response = if revalidated {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::NOT_MODIFIED;
                response
            } else {
                respond(StatusCode::OK, "no-store", found_body(&entry, ttl, stale))
            };
            let headers = response.headers_mut();
            headers.insert(header::CACHE_CONTROL, cache_control);
            headers.insert(header::ETAG, etag);
            response
        }
        Answer::NotFound { negative_ttl } => {
            let mut response = respond(
                StatusCode::NOT_FOUND,
                "no-store",
                not_found_body(name, negative_ttl),
            );
            response.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_str(&format!("private, max-age={negative_ttl}")).unwrap(),
            );
            response
        }
        Answer::Upstream => respond(
            StatusCode::GATEWAY_TIMEOUT,
            "no-store",
            per_lookup_body(name, "upstream_unavailable"),
        ),
        Answer::Busy { retry_after } => {
            let mut response = respond(
                StatusCode::SERVICE_UNAVAILABLE,
                "no-store",
                unavailable_body(name, retry_after),
            );
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(retry_after));
            response
        }
        Answer::HopLimit => error(
            StatusCode::LOOP_DETECTED,
            "hop_limit",
            "the lookup passed too many relays to be forwarded",
            None,
        ),
        Answer::Unsupported => unsupported(None),
    }
}

fn unsupported(index: Option<usize>) -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "unsupported_namespace",
        "this resolver does not serve the namespace",
        index,
    )
}

async fn batch(
    relay: &Relay,
    caller: gate::Caller,
    via: &Via,
    headers: &HeaderMap,
    body: Body,
) -> Response {
    if !is_json(headers) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "the request body must be application/json",
            None,
        );
    }
    let body = match read_body(body, MAX_BATCH_REQUEST_BYTES).await {
        Ok(body) => body,
        Err(refused) => return refused.response("the request body is over 16 KiB"),
    };
    #[derive(serde::Deserialize)]
    struct Request {
        names: Vec<String>,
    }
    let Ok(Request { names }) = ace_resolve::json::decode::<Request>(&body) else {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "the body is not a batch request",
            None,
        );
    };
    if names.len() > MAX_BATCH_NAMES {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_many_names",
            "a batch holds at most 32 names",
            None,
        );
    }
    if names.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "a batch holds at least one name",
            None,
        );
    }
    let mut parsed: Vec<Name> = Vec::with_capacity(names.len());
    for (index, text) in names.iter().enumerate() {
        let name = match relay.check_name(Name::parse(text)) {
            Ok(name) => name,
            Err(response) => return response(Some(index)),
        };
        if parsed.contains(&name) {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "a name is repeated",
                Some(index),
            );
        }
        parsed.push(name);
    }
    // Every name counts toward the rate limit (spec §5.4).
    if let Err(wait) = relay.gate.take(caller, parsed.len()) {
        return rate_limited(wait);
    }
    // Owned names: a borrowed one makes the stream's future not `Send` for every lifetime. The
    // whole batch has one deadline; names not answered by then are unavailable for now.
    let deadline = tokio::time::Instant::now() + relay.budget.batch;
    let answers: Vec<(Answer, tokio::time::Instant)> = futures::stream::iter(parsed.clone())
        .map(|name| async move {
            let answer = tokio::time::timeout_at(deadline, relay.lookup(&name, via))
                .await
                .unwrap_or(Answer::Upstream);
            (answer, tokio::time::Instant::now())
        })
        .buffered(BATCH_FANOUT)
        .collect()
        .await;
    let encoded = tokio::time::Instant::now();
    let now = (relay.clock)();
    let rows = parsed
        .iter()
        .zip(answers)
        .map(|(name, (answer, answered))| {
            let full = match answer {
                // An answer whose signature expired while the batch ran is no longer usable.
                Answer::Found { entry, .. } if entry.expires_at.is_some_and(|x| now >= x) => {
                    per_lookup_body(name, "upstream_unavailable")
                }
                Answer::Found { entry, ttl, stale } => {
                    // The ttl counts down while the rest of the batch runs: never present an
                    // answer as reusable for longer than it was when the batch is sent.
                    let waited = encoded
                        .saturating_duration_since(answered)
                        .as_secs_f64()
                        .ceil();
                    found_body(&entry, ttl.saturating_sub(waited as u64), stale)
                }
                Answer::NotFound { negative_ttl } => not_found_body(name, negative_ttl),
                Answer::Busy { retry_after } => unavailable_body(name, retry_after),
                // A batch result is found, not found or unavailable (spec §5.4); per-lookup
                // ones say why.
                Answer::Upstream => per_lookup_body(name, "upstream_unavailable"),
                Answer::HopLimit => per_lookup_body(name, "hop_limit"),
                Answer::Unsupported => per_lookup_body(name, "unsupported_namespace"),
            };
            (full, per_lookup_body(name, "too_large"))
        })
        .collect::<Vec<_>>();
    respond(
        StatusCode::OK,
        "no-store",
        fit_rows(rows, MAX_BATCH_RESPONSE_BYTES),
    )
}

/// Why a request body was not read.
enum BodyRefused {
    TooLarge,
    /// The stream broke (a client that went away, bad chunked framing).
    Broken,
    TimedOut,
}

impl BodyRefused {
    fn response(self, too_large: &str) -> Response {
        match self {
            Self::TooLarge => error(StatusCode::PAYLOAD_TOO_LARGE, "too_large", too_large, None),
            Self::Broken => error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "the request body could not be read",
                None,
            ),
            Self::TimedOut => error(
                StatusCode::REQUEST_TIMEOUT,
                "invalid_request",
                "the request body did not arrive in time",
                None,
            ),
        }
    }
}

/// Read a request body of at most `limit` bytes within [`BODY_TIMEOUT`], telling an oversize
/// body from a broken one.
async fn read_body(body: Body, limit: usize) -> Result<axum::body::Bytes, BodyRefused> {
    let read = async {
        let mut stream = body.into_data_stream();
        let mut out = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| BodyRefused::Broken)?;
            if out.len() + chunk.len() > limit {
                return Err(BodyRefused::TooLarge);
            }
            out.extend_from_slice(&chunk);
        }
        Ok(axum::body::Bytes::from(out))
    };
    tokio::time::timeout(BODY_TIMEOUT, read)
        .await
        .unwrap_or(Err(BodyRefused::TimedOut))
}

/// Whether the request body is declared `application/json`.
fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
}

/// `PUT /v1/records/{name}` (spec §5.5): keep a publisher's pointer for a `key:` name, and the
/// content it names, after every check a client runs (spec §7.1).
async fn put_record(
    relay: &Relay,
    caller: gate::Caller,
    raw: &str,
    headers: &HeaderMap,
    body: Body,
) -> Response {
    let bad = |message: &str| error(StatusCode::BAD_REQUEST, "invalid_request", message, None);
    let conflict = |code: &str, message: &str| error(StatusCode::CONFLICT, code, message, None);
    if !relay.accepts_records() {
        return error(
            StatusCode::NOT_IMPLEMENTED,
            "not_implemented",
            "this relay keeps no records: its cache is off",
            None,
        );
    }
    let name = match parse_path_name(raw).map_or(Err(NameError::Syntax), |text| Name::parse(&text))
    {
        Ok(name @ Name::Key { .. }) => name,
        Ok(_) => {
            return error(
                StatusCode::FORBIDDEN,
                "not_self_certifying",
                "only key: names can be published",
                None,
            )
        }
        Err(NameError::UnsupportedNamespace) => return unsupported(None),
        Err(_) => {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_name",
                "the name is not valid",
                None,
            )
        }
    };
    let Name::Key { key, label } = &name else {
        unreachable!("matched above");
    };
    if !is_json(headers) {
        return bad("the request body must be application/json");
    }
    // Writes are bounded per token, and per key whatever the token.
    if let Err(wait) = relay.gate.take(caller, PUT_COST) {
        return rate_limited(wait);
    }
    let body = match read_body(body, MAX_PUT_BYTES).await {
        Ok(body) => body,
        Err(refused) => return refused.response("the request body is over 2 MiB"),
    };
    let Ok(submitted) = Submitted::decode(&body) else {
        return bad("the body is not a record set");
    };
    if submitted.name != name {
        return bad("the record set is for another name");
    }
    let [ChainRecord::Pointer(pointer)] = submitted.chain.as_slice() else {
        return bad("a key: record set holds exactly one pointer");
    };
    let pointer_seq = pointer.seq;
    let now = (relay.clock)();
    let Ok(target) = check_pointer_alone(key, label.as_deref(), pointer, now) else {
        return bad("the pointer failed its checks");
    };
    // A pointer in its skew window may answer the request that fetched it, never be kept; it
    // is refused before it can raise the sequence memory.
    if target.expires <= now {
        return bad("the pointer has expired");
    }
    // Never go back: a lower `seq` than the record held, or another value under the same one.
    let held = relay
        .cache
        .get(&name)
        .and_then(|entry| RecordSet::decode(entry.json.as_bytes()).ok());
    if let Some([ChainRecord::Pointer(kept)]) = held.as_ref().map(|set| set.chain.as_slice()) {
        if kept.seq > pointer.seq || (kept.seq == pointer.seq && kept.value != pointer.value) {
            return conflict(
                "stale_sequence",
                "the relay holds a newer pointer for this name",
            );
        }
    }
    let content = || held_content(relay, held.as_ref(), &target.hash);
    let Some(mut set) = submitted.into_set(content) else {
        return conflict(
            "content_required",
            "the relay does not hold the content the pointer names",
        );
    };
    // Provenance is a claim, never a credential: a published record is the owner's signature.
    set.claim = Claim {
        origin: Origin::Publisher,
        hops: 0,
    };
    let accepted = relay.resolvers.checker().accept(
        &name,
        &set,
        &TransportRules,
        now,
        &SourceTrust::default(),
    );
    let expires = match accepted {
        Ok(accepted) => accepted.checked.expires_at.unwrap_or(target.expires),
        Err(Refused::Replay | Refused::Conflict) => {
            return conflict(
                "stale_sequence",
                "a newer pointer for this name was already accepted",
            )
        }
        Err(_) => return bad("the record set failed its checks"),
    };
    // Only accepted writes count toward the key's limit: junk sent under someone's key costs
    // the sender's token, never the owner's allowance.
    if let Err(wait) = relay.key_writes.take(key) {
        return rate_limited(wait);
    }
    // Kept until its pointer expires, within the cache's bounds; fresh for [`PUT_FRESH`]. Stored
    // in one step against what the cache holds, so a concurrent newer pointer is never
    // overwritten.
    let ttl = (expires - now).min(PUT_FRESH);
    let entry = Arc::new(cache::Entry::new(
        &set,
        now,
        ttl,
        Some(expires),
        PUT_SOURCE,
        0,
    ));
    let held = relay.cache.update(name, |held| match held {
        Some(held)
            if held.expires_at.is_some_and(|x| now < x)
                && held.seq.is_some_and(|seq| seq > pointer_seq) =>
        {
            None
        }
        _ => Some(Arc::clone(&entry)),
    });
    if !held.is_some_and(|held| Arc::ptr_eq(&held, &entry)) {
        return conflict(
            "stale_sequence",
            "the relay holds a newer pointer for this name",
        );
    }
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::NO_CONTENT;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The content record for `hash`, when the relay holds it: in the record it keeps for the name,
/// or as a cached `sha256:` answer.
fn held_content(
    relay: &Relay,
    held: Option<&RecordSet>,
    hash: &ContentHash,
) -> Option<ContentRecord> {
    if let Some(set) = held.filter(|set| set.content.hash() == hash) {
        return Some(set.content.clone());
    }
    let entry = relay.cache.get(&hash.name())?;
    RecordSet::decode(entry.json.as_bytes())
        .ok()
        .map(|set| set.content)
        .filter(|content| content.hash() == hash)
}

/// The batch body for `rows` (each a full result and its short `too_large` stand-in) within
/// `limit` bytes. Room for a short row for the current and every later name stays reserved, so
/// a row that does not fit is replaced and the whole body never passes the limit.
fn fit_rows(rows: Vec<(String, String)>, limit: usize) -> String {
    const OPEN: &str = "{\"results\":[";
    const CLOSE: &str = "]}";
    let count = rows.len();
    let mut out = String::from(OPEN);
    for (index, (full, short)) in rows.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let reserve = (count - index) * (MAX_SHORT_ROW + 1) + CLOSE.len();
        let row = if out.len() + full.len() + reserve - MAX_SHORT_ROW > limit {
            short
        } else {
            full
        };
        out.push_str(&row);
    }
    out.push_str(CLOSE);
    out
}

#[cfg(test)]
mod tests;
