//! Open resolvers (#613, `docs/protocol/open-resolver-v1.md` §5, §7): HTTP services the user
//! configures in `OUTPACE_RESOLVERS`, asked for content ids and infohashes alongside the
//! AceStream catalog.
//!
//! The project runs no resolver and ships none: nothing is asked unless the user lists one.
//! Each answer is checked end to end before use ([`ace_resolve::Checker`]): the content hash,
//! the payload's acceptance rules (a live descriptor must carry a usable RSA source key), and,
//! for an `acestream:` content id, a voucher: the resolver itself when the user trusts it for
//! content ids (the default), or an attestation by a key in `OUTPACE_RESOLVER_ATTESTERS`.
//! Resolver answers never enter the catalog-only stores (the saved descriptors and the
//! infohash index): their provenance is `resolver`, never `catalog`.
//!
//! Per resolver the client keeps a small answer cache that honours the answer's `ttl`,
//! revalidates with `ETag`, and remembers definitive not-found answers for their negative TTL;
//! and a down-memory that skips the resolver while it is unreachable or after a `Retry-After`.
//! Names, tokens and URLs are never logged.
//!
//! The same list also takes bundle files (#615, [`bundles`]): `file://` entries, and one more
//! source for the bundles imported with `outpace descriptors import`. They are checked the same
//! way and carry the provenance `bundle`.

use crate::key_names::unix_now;
use ace_resolve::down::{DownMemory, Remembered, Timings};
use ace_resolve::record::{Claim, PayloadRules, RecordSet, ACESTREAM_TRANSPORT};
use ace_resolve::{
    api, Checker, Name, Namespace, Outcome, Refused, SourceId, SourceTrust, Trust, Vouch,
};
use ace_swarm::http_fetch::{self, ApiRequest, FetchPolicy, FetchUrl};
use sha1::{Digest, Sha1};
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

pub mod bundles;
pub use bundles::BundleConfig;
use bundles::BundleFile;

/// The provenance of a bundle answer, as `resolution.source` reports it (spec §7.3).
pub const BUNDLE_SOURCE: SourceId = SourceId("bundle");

/// Most resolvers `OUTPACE_RESOLVERS` may list.
pub const MAX_RESOLVERS: usize = 4;
/// Most sources the chain asks: the listed resolvers and bundle files, then the imported
/// bundles as one more source.
pub const MAX_SOURCES: usize = MAX_RESOLVERS + 1;
/// When the first resolver starts after the catalog, and the gap to each next one. A healthy
/// catalog answers in 0.2 to 0.6 s, so it normally wins before any resolver is asked; a
/// blocked one costs this second instead of its 16 s deadline. A catalog that fails at once
/// (refused, unresolvable) lets the resolvers start at once.
pub const RESOLVER_STAGGER: Duration = Duration::from_secs(1);
/// Connect (and proxy negotiation) bound for one request.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
/// The whole exchange for one request, half the catalog's lookup deadline.
const REQUEST_DEADLINE: Duration = Duration::from_secs(8);
/// The whole exchange for the retry of a resolver remembered down, like the catalog's short
/// retry: a resolver still down costs this, not [`REQUEST_DEADLINE`]. At most the chain's hold
/// on a saved descriptor, which would cancel a longer retry anyway.
const RETRY_DEADLINE: Duration = ace_resolve::chain::SAVED_COPY_HOLD;
/// A resolver that failed is skipped for 5 s, doubling up to a minute while it stays down, or
/// for as long as its `Retry-After` asks (at most 600 s).
const DOWN_TIMINGS: Timings = Timings {
    base_backoff: Duration::from_secs(5),
    max_backoff: Duration::from_secs(60),
    memory: Duration::from_secs(10 * 60),
};
/// Cached answers per resolver, and their payload bytes. Live payloads are about 2 KiB, so 64
/// entries normally take about 128 KiB; the byte bound caps unusual ones.
const CACHE_ENTRIES: usize = 64;
const CACHE_BYTES: usize = 2 * 1024 * 1024;

/// A secret whose `Debug` never shows it.
#[derive(Clone, PartialEq, Eq)]
struct Secret(Box<str>);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

/// One `OUTPACE_RESOLVERS` entry.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolverConfig {
    /// The base URL, ending in `/`; requests go to `<base>v1/...`.
    base: String,
    /// The host is `localhost` or a loopback literal, whatever the scheme: never proxied, and
    /// every address it resolves to must be loopback.
    loopback: bool,
    /// Plain `http://`, allowed only to a loopback host.
    plain_http: bool,
    token: Option<Secret>,
    trust: SourceTrust,
    /// A bundle source's files; empty for a resolver.
    bundles: Box<[BundleConfig]>,
}

#[cfg(test)]
impl ResolverConfig {
    /// The base URL and whether requests carry a token.
    pub(crate) fn target_for_test(&self) -> (&str, bool) {
        (&self.base, self.token.is_some())
    }
}

impl fmt::Debug for ResolverConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolverConfig")
            .field("loopback", &self.loopback)
            .field("plain_http", &self.plain_http)
            .field("bundles", &self.bundles)
            .field("token", &self.token.is_some())
            .field("vouches", &self.trust.vouches)
            .field("pinned", &self.trust.pinned.as_ref().map(|keys| keys.len()))
            .finish_non_exhaustive()
    }
}

/// `OUTPACE_RESOLVERS` and `OUTPACE_RESOLVER_ATTESTERS`, and the imported bundles. Empty by
/// default.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolverSettings {
    pub resolvers: Vec<ResolverConfig>,
    /// The client-wide trusted attestation keys.
    pub attesters: Vec<[u8; 32]>,
    /// The bundles imported with `outpace descriptors import`, read at startup.
    pub imported: Vec<BundleConfig>,
}

impl ResolverSettings {
    /// Whether `OUTPACE_RESOLVERS` lists nothing (imported bundles aside).
    pub fn is_empty(&self) -> bool {
        self.resolvers.is_empty()
    }

    /// Whether anything at all would be asked besides the catalog.
    pub fn has_sources(&self) -> bool {
        !self.resolvers.is_empty() || !self.imported.is_empty()
    }

    /// Add the bundles imported under `data_dir`. Trusted attester keys need a source.
    pub fn with_imported(mut self, data_dir: &std::path::Path) -> Result<Self, String> {
        // An unreadable store is logged and skipped, as the saved descriptors are: it must not
        // stop the daemon.
        self.imported =
            bundles::list_imported(&bundles::imported_dir(data_dir)).unwrap_or_else(|error| {
                crate::alog!(
                    "[bundle] cannot read the imported bundles: {}; starting without them",
                    error.kind()
                );
                Vec::new()
            });
        if !self.has_sources() && !self.attesters.is_empty() {
            return Err(
                "OUTPACE_RESOLVER_ATTESTERS needs OUTPACE_RESOLVERS or an imported bundle"
                    .to_owned(),
            );
        }
        Ok(self)
    }

    /// Read the settings from the environment. Diagnostics name the setting and the entry,
    /// never a URL or a token.
    pub fn from_env() -> Result<Self, String> {
        let read = |name: &str| match ace_swarm::config_env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must be valid UTF-8")),
        };
        Self::parse(
            read("OUTPACE_RESOLVERS")?.as_deref(),
            read("OUTPACE_RESOLVER_ATTESTERS")?.as_deref(),
            &|path| read_secret_file(std::path::Path::new(path), TOKEN_FILE_LIMIT),
            &|name| std::env::var(name).ok(),
        )
    }

    /// Parse the two settings. `read_file` and `read_env` load `token-file` and `token-env`.
    pub fn parse(
        resolvers: Option<&str>,
        attesters: Option<&str>,
        read_file: &dyn Fn(&str) -> Option<String>,
        read_env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let attesters = match attesters {
            None => Vec::new(),
            Some(raw) => parse_keys(raw, ',').map_err(|()| {
                "OUTPACE_RESOLVER_ATTESTERS must be comma-separated 64-hex ed25519 public keys"
                    .to_owned()
            })?,
        };
        let mut list: Vec<ResolverConfig> = Vec::new();
        if let Some(raw) = resolvers {
            for (index, entry) in raw.split(',').enumerate() {
                let position = index + 1;
                let config = parse_entry(entry, read_file, read_env)
                    .map_err(|reason| format!("OUTPACE_RESOLVERS entry {position}: {reason}"))?;
                if list.iter().any(|seen| seen.base == config.base) {
                    return Err(format!(
                        "OUTPACE_RESOLVERS entry {position}: the same resolver is listed twice"
                    ));
                }
                list.push(config);
            }
            if list.len() > MAX_RESOLVERS {
                return Err(format!(
                    "OUTPACE_RESOLVERS lists more than {MAX_RESOLVERS} resolvers"
                ));
            }
        }
        Ok(Self {
            resolvers: list,
            attesters,
            imported: Vec::new(),
        })
    }
}

fn parse_keys(raw: &str, separator: char) -> Result<Vec<[u8; 32]>, ()> {
    raw.split(separator)
        .map(|key| {
            let key = key.trim();
            match Name::parse(&format!("key:{key}")) {
                Ok(Name::Key {
                    key: bytes,
                    label: None,
                }) if ace_resolve::record::is_strict_key(&bytes) => Ok(bytes),
                _ => Err(()),
            }
        })
        .collect()
}

fn parse_entry(
    entry: &str,
    read_file: &dyn Fn(&str) -> Option<String>,
    read_env: &dyn Fn(&str) -> Option<String>,
) -> Result<ResolverConfig, &'static str> {
    let mut words = entry.split_ascii_whitespace();
    let url = words.next().ok_or("empty entry")?;
    let (scheme, rest) = url.split_once("://").ok_or("expected an https:// URL")?;
    if scheme.eq_ignore_ascii_case("file") {
        return parse_file_entry(url, rest, words);
    }
    let plain_http = match scheme.to_ascii_lowercase().as_str() {
        "https" => false,
        "http" => true,
        _ => return Err("expected an https:// URL"),
    };
    if rest.contains(['?', '#']) {
        return Err("the URL must not have a query or a fragment");
    }
    // Loopback follows the host, not the scheme: `https://localhost` is never proxied either.
    let loopback = is_loopback_host(rest);
    if plain_http && !loopback {
        return Err("plain http:// is allowed only to a loopback address; use https://");
    }
    FetchUrl::parse_source(
        url,
        FetchPolicy {
            allow_non_global: true,
        },
    )
    .map_err(|error| match error {
        http_fetch::FetchError::SourceAddressBlocked => "the address is not allowed",
        _ => "invalid URL (no user info; a host and an optional port and path)",
    })?;
    let mut base = url.to_owned();
    if !base.ends_with('/') {
        base.push('/');
    }
    let mut token = None;
    let mut vouches = true;
    let mut pinned = None;
    for option in words {
        let (key, value) = option
            .split_once('=')
            .ok_or("options are key=value: token-file, token-env, trust, attesters")?;
        match key {
            "token-file" | "token-env" if token.is_some() => {
                return Err("only one of token-file and token-env")
            }
            "token-file" => {
                let text = read_file(value).ok_or("cannot read its token-file")?;
                token = Some(text.trim_end_matches(['\r', '\n']).to_owned());
            }
            "token-env" => token = Some(read_env(value).ok_or("its token-env is not set")?),
            "trust" => {
                vouches = match value {
                    "acestream" => true,
                    "none" => false,
                    _ => return Err("trust is acestream or none"),
                }
            }
            "attesters" => {
                pinned = Some(
                    parse_keys(value, '+')
                        .map_err(|()| "attesters are 64-hex ed25519 public keys joined by +")?
                        .into_boxed_slice(),
                )
            }
            "signer" => return Err("signer is for file:// bundles"),
            _ => return Err("unknown option: expected token-file, token-env, trust or attesters"),
        }
    }
    if pinned.is_some() && !vouches {
        return Err("attesters pins keys for a trusted resolver; drop trust=none");
    }
    let token = match token {
        Some(token) if api::valid_token(&token) => Some(Secret(token.into())),
        Some(_) => return Err("the token is not 16 to 512 RFC 6750 bearer-token characters"),
        None => None,
    };
    Ok(ResolverConfig {
        base,
        loopback,
        plain_http,
        token,
        trust: SourceTrust { vouches, pinned },
        bundles: Box::default(),
    })
}

/// A `file://` entry: a bundle file read as a source (spec §6.3). Options: `signer=KEY` (the
/// bundle must be signed by it), `trust` and `attesters`, as for resolvers. Without `trust=`,
/// a bundle with an expected signer is trusted for content ids and one without is not: an
/// unsigned bundle vouches only after an explicit `trust=acestream`.
fn parse_file_entry<'a>(
    url: &str,
    rest: &str,
    words: impl Iterator<Item = &'a str>,
) -> Result<ResolverConfig, &'static str> {
    // `file:///path`, or `file:///C:/path` on Windows: an absolute local path, no host.
    let path = rest
        .strip_prefix('/')
        .ok_or("a bundle is file:///absolute/path (no host)")?;
    let path = if cfg!(windows) && path.get(1..3).is_some_and(|s| s.starts_with(':')) {
        std::path::PathBuf::from(path)
    } else {
        std::path::PathBuf::from(format!("/{path}"))
    };
    if !path.is_absolute() || rest.contains(['?', '#', '%']) {
        return Err("a bundle is file:///absolute/path, with no query, fragment or escapes");
    }
    let mut signer = None;
    let mut vouches = None;
    let mut pinned = None;
    for option in words {
        let (key, value) = option
            .split_once('=')
            .ok_or("bundle options are key=value: signer, trust, attesters")?;
        match key {
            "signer" => {
                signer = Some(
                    ace_resolve::bundle::parse_key(&value.to_ascii_lowercase())
                        .filter(ace_resolve::record::is_strict_key)
                        .ok_or("signer is a 64-hex ed25519 public key")?,
                )
            }
            "trust" => {
                vouches = Some(match value {
                    "acestream" => true,
                    "none" => false,
                    _ => return Err("trust is acestream or none"),
                })
            }
            "attesters" => {
                pinned = Some(
                    parse_keys(value, '+')
                        .map_err(|()| "attesters are 64-hex ed25519 public keys joined by +")?
                        .into_boxed_slice(),
                )
            }
            "token-file" | "token-env" => return Err("a bundle takes no token"),
            _ => return Err("unknown bundle option: expected signer, trust or attesters"),
        }
    }
    let vouches = vouches.unwrap_or(signer.is_some());
    if pinned.is_some() && !vouches {
        return Err(
            "attesters pins keys for a trusted bundle: add signer= or trust=acestream, or drop it",
        );
    }
    let trust = SourceTrust { vouches, pinned };
    Ok(ResolverConfig {
        base: url.to_owned(),
        loopback: false,
        plain_http: false,
        token: None,
        trust: trust.clone(),
        bundles: Box::new([BundleConfig {
            path,
            signer,
            trust,
        }]),
    })
}

/// Whether the authority of `rest` (after `scheme://`) is `localhost` or a loopback literal.
fn is_loopback_host(rest: &str) -> bool {
    let authority = rest.split('/').next().unwrap_or_default();
    let host = match authority.strip_prefix('[') {
        Some(bracketed) => bracketed.split(']').next().unwrap_or_default(),
        None => authority
            .rsplit_once(':')
            .map_or(authority, |(host, _)| host),
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// The acceptance rules of the one payload type outpace plays (spec §4.2).
pub(crate) struct TransportRules;

impl PayloadRules for TransportRules {
    fn accepts(&self, media_type: &str, payload: &[u8]) -> bool {
        media_type == ACESTREAM_TRANSPORT
            && ace_wire::open_payload::accept_acestream_transport(payload).is_ok()
    }

    fn btih(&self, media_type: &str, payload: &[u8]) -> Option<[u8; 20]> {
        // Live payloads only: the VOD identity does not cover piece hashes (spec §2.4).
        let live = media_type == ACESTREAM_TRANSPORT
            && ace_wire::open_payload::accept_acestream_transport(payload)
                == Ok(ace_wire::open_payload::PayloadClass::Live);
        live.then(|| ace_swarm::resolve::stream_info_from_transport(payload).ok())
            .flatten()
            .map(|info| info.infohash)
    }

    fn locator(&self, media_type: &str, payload: &[u8]) -> Option<[u8; 20]> {
        (media_type == ACESTREAM_TRANSPORT).then(|| Sha1::digest(payload).into())
    }
}

/// An accepted answer: the payload, what vouched for it, and the origin it claims.
#[derive(Debug)]
pub struct Answer {
    pub payload: Vec<u8>,
    pub vouch: Vouch,
    pub claim: Claim,
}

/// An accepted answer with its whole record set, for a relay that serves it on (#614).
#[derive(Debug)]
pub struct Relayed {
    /// The record set as the resolver gave it: its signatures and claimed provenance intact.
    pub set: RecordSet,
    pub vouch: Vouch,
    /// How long the answer may be reused, already capped by its pointer or attestation expiry.
    pub ttl: Duration,
    /// Whether it may be stored: fresh, not in the clock-skew window, and with a positive ttl
    /// (a relay's stale answer, or one with ttl 0, is used once and never stored, spec §7.2).
    pub storable: bool,
    /// An upstream relay served it stale (`"stale": true`): passed on as stale, never stored.
    pub stale: bool,
    /// The source's `stale-if-error` window, if it gave one: how long after its ttl the answer
    /// may still be used once the source fails (spec §7.2).
    pub stale_window: Option<Duration>,
}

/// Why a resolver gave no answer. Fixed strings only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Miss(pub &'static str);

/// The miss of a lookup a relay refused to forward (`508`): about that lookup only (#614).
pub const LOOP_MISS: Miss = Miss("relay loop or hop limit");
/// The miss of a lookup a relay could not answer from its own sources (`504`): about that
/// lookup only, never the relay being down (#614).
pub const UPSTREAM_MISS: Miss = Miss("the relay's sources gave no answer");
/// Bundle reads that may run at once, across all bundle sources.
const BUNDLE_WORK: usize = 4;
/// How often what a resolver serves (`/v1/info`) is asked again, lazily on a lookup. Tests
/// ask on every lookup, to see a change at once.
const INFO_REFRESH: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(60 * 60)
};

impl fmt::Display for Miss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

/// The resolvers playback lookups use, replaced as a whole when `discovery.resolvers` or
/// `discovery.resolver_attesters` changes. A lookup takes them once as it starts and keeps
/// them to its end; replacements start with empty caches and down-memory but keep the replay
/// and sequence memory ([`Resolvers::replacing`]).
#[derive(Clone, Default)]
pub struct SharedResolvers(Arc<std::sync::RwLock<Arc<Resolvers>>>);

impl SharedResolvers {
    pub fn new(resolvers: Arc<Resolvers>) -> Self {
        Self(Arc::new(std::sync::RwLock::new(resolvers)))
    }

    /// The resolvers a lookup that starts now uses.
    pub fn current(&self) -> Arc<Resolvers> {
        self.0
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    /// Use `resolvers` for every lookup that starts afterwards.
    pub fn replace(&self, resolvers: Arc<Resolvers>) {
        *self.0.write().unwrap_or_else(|poison| poison.into_inner()) = resolvers;
    }
}

/// Every configured resolver, and the checker their answers share.
pub struct Resolvers {
    list: Box<[Resolver]>,
    checker: Checker,
    /// Bundle reads running on blocking threads. A permit lives inside the read until it
    /// finishes, even after the lookup that started it gave up, so a stalled file cannot
    /// pile up blocking work.
    pub(crate) bundle_work: Arc<tokio::sync::Semaphore>,
    /// Unix seconds, for expiry checks.
    clock: fn() -> u64,
}

impl Default for Resolvers {
    fn default() -> Self {
        Self::new(&ResolverSettings::default())
    }
}

impl fmt::Debug for Resolvers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Resolvers")
            .field("resolvers", &self.list.len())
            .finish_non_exhaustive()
    }
}

impl Resolvers {
    pub fn new(settings: &ResolverSettings) -> Self {
        // The imported bundles answer as one source after the listed ones. It vouches for
        // content ids when any of its files does; each file's own trust decides its answers.
        let imported = (!settings.imported.is_empty()).then(|| ResolverConfig {
            base: "imported:".to_owned(),
            loopback: false,
            plain_http: false,
            token: None,
            trust: SourceTrust {
                vouches: settings.imported.iter().any(BundleConfig::vouches),
                pinned: None,
            },
            bundles: settings.imported.clone().into_boxed_slice(),
        });
        Self {
            list: settings
                .resolvers
                .iter()
                .chain(imported.as_ref())
                .enumerate()
                .map(|(index, config)| Resolver {
                    label: index + 1,
                    config: config.clone(),
                    down: DownMemory::new(DOWN_TIMINGS),
                    cache: Mutex::default(),
                    info: Arc::default(),
                    info_asked: Mutex::new(None),
                    loop_logged: AtomicBool::new(false),
                    // Spec §9: a resolver whose content-id answers nothing can vouch for is
                    // never told which content ids the user starts.
                    asks_content_ids: config.trust.vouches || !settings.attesters.is_empty(),
                    files: config
                        .bundles
                        .iter()
                        .cloned()
                        .map(BundleFile::new)
                        .collect(),
                })
                .collect(),
            checker: Checker::new(settings.attesters.clone()),
            bundle_work: Arc::new(tokio::sync::Semaphore::new(BUNDLE_WORK)),
            clock: unix_now,
        }
    }

    /// Resolvers for `settings` that take over from `previous`: their caches and down-memory
    /// start empty, but the checker shares `previous`'s replay and sequence memory (and so the
    /// relay's, which keeps the resolvers it was last built with), and bundle reads share one bound. A
    /// configuration change never lets an older `key:` pointer or attestation through.
    pub fn replacing(settings: &ResolverSettings, previous: &Resolvers) -> Self {
        let mut resolvers = Self::new(settings);
        resolvers.checker = previous.checker.with_attesters(settings.attesters.clone());
        resolvers.bundle_work = Arc::clone(&previous.bundle_work);
        resolvers.clock = previous.clock;
        resolvers
    }

    /// Use `clock` (Unix seconds) for expiry checks.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: fn() -> u64) -> Self {
        self.clock = clock;
        self
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// The client-wide trusted attester keys (`OUTPACE_RESOLVER_ATTESTERS`).
    pub fn attesters(&self) -> &[[u8; 32]] {
        self.checker.attesters()
    }

    /// The checker every source shares, so `key:` sequence memory and attestation replay
    /// memory hold across resolvers, bundles and the DHT (#616).
    pub fn checker(&self) -> &Checker {
        &self.checker
    }

    /// The Unix time answers are checked at.
    pub fn now(&self) -> u64 {
        (self.clock)()
    }

    /// The resolvers, in configured order.
    pub fn iter(&self) -> impl Iterator<Item = &Resolver> {
        self.list.iter()
    }

    /// Log the configuration once at startup: counts and modes, never URLs or tokens.
    pub fn log_configuration(&self) {
        if self.list.is_empty() {
            return;
        }
        for resolver in self.iter() {
            let config = &resolver.config;
            if resolver.is_bundle() {
                for (index, file) in config.bundles.iter().enumerate() {
                    crate::alog!(
                        "[bundle] source={} file={} kind={} signer={} acestream_trust={} pinned_attesters={}",
                        resolver.label,
                        index + 1,
                        if config.base == "imported:" { "imported" } else { "file" },
                        file.signer.map_or_else(|| "none".to_owned(), |key| hex::encode(&key[..4])),
                        if file.trust.vouches { "source" } else { "attested-only" },
                        file.trust.pinned.as_ref().map_or(0, |keys| keys.len()),
                    );
                    if file.trust.vouches && file.signer.is_none() {
                        crate::alog!(
                            "[bundle] warning: source={} file={} is trusted for content ids without an expected signer: whoever made or can change the file decides its content-id mappings",
                            resolver.label,
                            index + 1
                        );
                    }
                }
                continue;
            }
            crate::alog!(
                "[resolver] resolver={} transport={} token={} acestream_trust={} pinned_attesters={}",
                resolver.label,
                match (config.plain_http, config.loopback) {
                    (true, _) => "http-loopback",
                    (false, true) => "https-loopback",
                    (false, false) => "https",
                },
                if config.token.is_some() { "yes" } else { "no" },
                if config.trust.vouches { "source" } else { "attested-only" },
                config.trust.pinned.as_ref().map_or(0, |keys| keys.len()),
            );
            if !resolver.asks_content_ids {
                crate::alog!(
                    "[resolver] resolver={} has trust=none and OUTPACE_RESOLVER_ATTESTERS is unset: no content-id answer from it could be accepted, so it is asked for infohashes only",
                    resolver.label
                );
            }
        }
        crate::alog!(
            "[resolver] {} trusted attester key(s); resolvers start {}s after the catalog",
            self.checker.attesters().len(),
            RESOLVER_STAGGER.as_secs()
        );
    }
}

#[derive(Default)]
struct Cache {
    entries: VecDeque<(Name, Cached)>,
    bytes: usize,
}

/// An expired answer taken for revalidation: the set, its validator, ttl and stale window.
type Revalidate = (Box<RecordSet>, String, Duration, Option<Duration>);

/// An expired answer a lookup took for revalidation, put back when the lookup ends without
/// replacing it, even when the lookup is dropped midway.
struct HeldForRevalidation<'a> {
    resolver: &'a Resolver,
    name: &'a Name,
    held: Option<Revalidate>,
}

impl Drop for HeldForRevalidation<'_> {
    fn drop(&mut self) {
        if let Some(held) = self.held.take() {
            self.resolver.keep_for_revalidation(self.name, Some(held));
        }
    }
}

enum Cached {
    Found {
        set: Box<RecordSet>,
        etag: Option<String>,
        /// Reusable without asking until then.
        fresh_until: Instant,
        /// The ttl the resolver gave, to cap a revalidated answer.
        ttl: Duration,
        /// The resolver's `stale-if-error`, if any.
        stale_window: Option<Duration>,
    },
    NotFound {
        until: Instant,
    },
}

impl Cached {
    fn bytes(&self) -> usize {
        match self {
            Self::Found { set, .. } => set.content.payload().len(),
            Self::NotFound { .. } => 0,
        }
    }
}

impl Cache {
    fn holds(&self, name: &Name) -> bool {
        self.entries.iter().any(|(cached, _)| cached == name)
    }

    fn take(&mut self, name: &Name) -> Option<Cached> {
        let index = self.entries.iter().position(|(cached, _)| cached == name)?;
        let (_, cached) = self.entries.remove(index)?;
        self.bytes -= cached.bytes();
        Some(cached)
    }

    fn put(&mut self, name: Name, cached: Cached) {
        let _ = self.take(&name);
        let bytes = cached.bytes();
        if bytes > CACHE_BYTES {
            return;
        }
        while self.entries.len() >= CACHE_ENTRIES || self.bytes + bytes > CACHE_BYTES {
            let Some((_, oldest)) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= oldest.bytes();
        }
        self.bytes += bytes;
        self.entries.push_back((name, cached));
    }
}

/// A retry claimed from a resolver's down-memory, released if dropped before it reports.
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

/// One configured resolver.
pub struct Resolver {
    /// Its 1-based position in `OUTPACE_RESOLVERS`, the only way logs name it.
    label: usize,
    config: ResolverConfig,
    down: DownMemory,
    cache: Mutex<Cache>,
    info: Arc<Mutex<Option<api::Info>>>,
    /// When `/v1/info` was last asked.
    info_asked: Mutex<Option<Instant>>,
    /// Whether a relay loop through this resolver was logged (once per process).
    loop_logged: AtomicBool,
    /// Whether any content-id answer from it could be accepted: it is trusted for them, or a
    /// client-wide attester key could vouch for one.
    asks_content_ids: bool,
    /// A bundle source's files; empty for a resolver.
    files: Arc<[BundleFile]>,
}

impl Resolver {
    /// Whether this source reads bundle files rather than asking a resolver.
    pub fn is_bundle(&self) -> bool {
        !self.config.bundles.is_empty()
    }

    /// The provenance its answers carry: `resolver` or `bundle`.
    pub fn source_id(&self) -> SourceId {
        if self.is_bundle() {
            BUNDLE_SOURCE
        } else {
            SourceId::RESOLVER
        }
    }

    /// Whether to ask this resolver for names in `namespace`: content ids and infohashes, minus
    /// what its `/v1/info` says it does not answer, and minus content ids when nothing could
    /// vouch for its answers to them.
    pub fn serves(&self, namespace: Namespace) -> bool {
        if self.is_bundle() {
            return matches!(
                namespace,
                Namespace::AceStream | Namespace::Btih | Namespace::Key
            );
        }
        let wanted = match namespace {
            Namespace::AceStream => self.asks_content_ids,
            // `key:` answers are self-certifying: a resolver is an untrusted cache (#616).
            Namespace::Btih | Namespace::Key => true,
            _ => false,
        };
        wanted
            && self
                .info
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|info| info.serves(namespace))
    }

    /// Whether a relay (#614) asks this resolver for names in `namespace`: every namespace its
    /// `/v1/info` lists (all of them until it answers), minus content ids when nothing could
    /// vouch for its answers to them.
    pub fn relays(&self, namespace: Namespace) -> bool {
        // A bundle source answers what bundles hold.
        if self.is_bundle() {
            return self.serves(namespace)
                && (namespace != Namespace::AceStream || self.asks_content_ids);
        }
        (namespace != Namespace::AceStream || self.asks_content_ids)
            && self
                .info
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|info| info.serves(namespace))
    }

    /// How the user trusts this resolver for content ids.
    pub fn source_trust(&self) -> &SourceTrust {
        &self.config.trust
    }

    /// A stable fingerprint of this resolver's configured URL, for a relay's cache (#614): it
    /// tells sources apart across restarts without storing the URL.
    pub fn fingerprint(&self) -> u64 {
        use sha2::Digest as _;
        let digest = sha2::Sha256::digest(self.config.base.as_bytes());
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&digest[..8]);
        // The low bit pair `10` keeps it apart from the catalog's fingerprint, 1.
        (u64::from_be_bytes(bytes) & !3) | 2
    }

    /// Whether content can be fetched from this resolver by its `sha256:` hash: a `key:`
    /// pointer found in the DHT names only the hash (#616). Bundles index names, not hashes.
    pub fn serves_content_hashes(&self) -> bool {
        !self.is_bundle()
            && self
                .info
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|info| info.serves(Namespace::Sha256))
    }

    /// The user's trust in this resolver for `namespace`.
    pub fn trust(&self, namespace: Namespace) -> Trust {
        if namespace != Namespace::AceStream || self.config.trust.vouches {
            Trust::Trusted
        } else {
            Trust::Untrusted
        }
    }

    fn url(&self, path: &str) -> Option<FetchUrl> {
        FetchUrl::parse_source(
            &format!("{}{path}", self.config.base),
            FetchPolicy {
                allow_non_global: true,
            },
        )
        .ok()
    }

    fn request<'a>(
        &'a self,
        url: &'a FetchUrl,
        if_none_match: Option<&'a str>,
        max_body: usize,
        deadline: Duration,
    ) -> ApiRequest<'a> {
        ApiRequest {
            url,
            bearer: self.config.token.as_ref().map(|token| &*token.0),
            if_none_match,
            max_body,
            connect_timeout: CONNECT_TIMEOUT.min(deadline),
            deadline,
            loopback_only: self.config.loopback,
            via: None,
        }
    }

    /// Learn what the resolver answers from `/v1/info` in the background, at most once per
    /// [`INFO_REFRESH`]: lookups never wait for it.
    pub(crate) fn learn_info(&self) {
        {
            let mut asked = self.info_asked.lock().unwrap();
            if asked.is_some_and(|at| at.elapsed() < INFO_REFRESH) {
                return;
            }
            *asked = Some(Instant::now());
        }
        let Some(url) = self.url("v1/info") else {
            return;
        };
        let label = self.label;
        let token = self.config.token.clone();
        let loopback = self.config.loopback;
        let slot = Arc::clone(&self.info);
        tokio::spawn(async move {
            let request = ApiRequest {
                url: &url,
                bearer: token.as_ref().map(|token| &*token.0),
                if_none_match: None,
                max_body: api::MAX_INFO_BYTES,
                connect_timeout: CONNECT_TIMEOUT,
                deadline: REQUEST_DEADLINE,
                loopback_only: loopback,
                via: None,
            };
            let info = match http_fetch::api_get(request).await {
                Ok(reply) if reply.status == 200 => api::info(&reply.body),
                _ => None,
            };
            match info {
                Some(info) => {
                    crate::alog!(
                        "[resolver] resolver={label} info: namespaces={} attestation_keys={} (listed keys are not trusted unless configured)",
                        info.namespaces.join("+"),
                        info.attestation_keys
                    );
                    *slot.lock().unwrap() = Some(info);
                }
                None => crate::alog!(
                    "[resolver] resolver={label} gave no open-resolver v1 /v1/info; asking it for every supported name"
                ),
            }
        });
    }

    /// Resolve `name` through this resolver.
    pub async fn resolve(&self, resolvers: &Resolvers, name: &Name) -> Outcome<Answer, Miss> {
        match self.resolve_set(resolvers, name).await {
            Outcome::Found(found) => Outcome::Found(self.answer(found.set, found.vouch)),
            Outcome::NotFound { ttl, reason } => Outcome::NotFound { ttl, reason },
            Outcome::Unavailable(miss) => Outcome::Unavailable(miss),
            Outcome::NotApplicable => Outcome::NotApplicable,
        }
    }

    /// Resolve `name` through this resolver or bundle source, keeping the whole record set.
    pub async fn resolve_set(&self, resolvers: &Resolvers, name: &Name) -> Outcome<Relayed, Miss> {
        if self.is_bundle() {
            return bundles::resolve(self, resolvers, name).await;
        }
        self.learn_info();
        let now = Instant::now();
        let cached = self.cache.lock().unwrap().take(name);
        let revalidate = match cached {
            Some(Cached::Found {
                set,
                etag,
                fresh_until,
                stale_window,
                ..
            }) if now < fresh_until => {
                // Re-checked on every use: a pointer or attestation may have expired since.
                return match self.accept_and_store(
                    resolvers,
                    name,
                    *set,
                    fresh_until - now,
                    Some(etag),
                    stale_window,
                ) {
                    Ok(answer) => Outcome::Found(answer),
                    Err(refused) => self.refused(refused),
                };
            }
            Some(Cached::Found {
                set,
                etag,
                ttl,
                stale_window,
                ..
            }) => etag.map(|etag| (set, etag, ttl, stale_window)),
            Some(Cached::NotFound { until }) if now < until => {
                self.cache
                    .lock()
                    .unwrap()
                    .put(name.clone(), Cached::NotFound { until });
                return Outcome::NotFound {
                    ttl: Some(until - now),
                    reason: Miss("not found (cached)"),
                };
            }
            Some(Cached::NotFound { .. }) | None => None,
        };
        // Whatever ends this lookup without a new answer (an outage, an early return, or the
        // lookup being dropped, as at a relay's deadline), the expired answer goes back for
        // the next lookup to revalidate.
        let mut revalidate = HeldForRevalidation {
            resolver: self,
            name,
            held: revalidate,
        };
        let remembered = self.down.remembered();
        if remembered == Remembered::Outage {
            return Outcome::Unavailable(Miss("remembered down"));
        }
        let epoch = self.down.epoch();
        // A claimed retry is released if this lookup is cancelled before it reports.
        let claim = RetryClaim {
            down: &self.down,
            epoch,
            held: remembered == Remembered::RetryDue,
        };
        let deadline = if claim.held {
            RETRY_DEADLINE
        } else {
            REQUEST_DEADLINE
        };
        let Some(url) = self.url(&format!("v1/resolve/{name}")) else {
            return Outcome::Unavailable(Miss("invalid request URL"));
        };
        let etag = revalidate
            .held
            .as_ref()
            .map(|(_, etag, _, _)| etag.as_str());
        // A relay forwarding this lookup names the relays it passed (spec §8).
        let via = crate::relay::forwarded_via();
        let mut request = self.request(&url, etag, api::MAX_RESPONSE_BYTES, deadline);
        request.via = via.as_deref();
        let fetched = http_fetch::api_get(request).await;
        // Every path from here reports to the down-memory, which ends the claim.
        claim.reported();
        let reply = match fetched {
            Ok(reply) => reply,
            Err(error) => {
                if self.down.note(epoch) {
                    crate::alog!(
                        "[resolver] resolver={} unreachable: {error}; skipping it for a while",
                        self.label
                    );
                }
                return Outcome::Unavailable(Miss("unreachable"));
            }
        };
        let window = reply.cache_control.as_deref().and_then(api::stale_if_error);
        let outcome = api::classify(
            name,
            api::Reply {
                status: reply.status,
                cache_control: reply.cache_control.as_deref(),
                retry_after: reply.retry_after.as_deref(),
                etag: reply.etag.as_deref(),
                body: &reply.body,
            },
        );
        match outcome {
            api::Outcome::Found(found) => {
                self.down.clear();
                // A new answer replaces the expired one.
                revalidate.held = None;
                let api::Found {
                    set,
                    ttl,
                    stale,
                    etag,
                } = *found;
                // A relay's stale answer is used once, never stored (spec §7.2).
                let keep = (!stale).then_some(etag);
                match self.accept_and_store(resolvers, name, set, ttl, keep, window) {
                    Ok(answer) => Outcome::Found(Relayed { stale, ..answer }),
                    Err(refused) => self.refused(refused),
                }
            }
            api::Outcome::NotModified { ttl } => {
                self.down.clear();
                let Some((set, etag, given, given_window)) = revalidate.held.take() else {
                    return Outcome::Unavailable(Miss("304 without a cached answer"));
                };
                // The 304's fresh `max-age` and `stale-if-error`, else what the answer had.
                let ttl = ttl.unwrap_or(given);
                let window = window.or(given_window);
                match self.accept_and_store(resolvers, name, *set, ttl, Some(Some(etag)), window) {
                    Ok(answer) => Outcome::Found(answer),
                    Err(refused) => self.refused(refused),
                }
            }
            api::Outcome::NotFound { ttl } => {
                self.down.clear();
                revalidate.held = None;
                if !ttl.is_zero() {
                    self.cache.lock().unwrap().put(
                        name.clone(),
                        Cached::NotFound {
                            until: Instant::now() + ttl,
                        },
                    );
                }
                Outcome::NotFound {
                    ttl: Some(ttl),
                    reason: Miss("not found"),
                }
            }
            api::Outcome::NotApplicable => {
                self.down.clear();
                Outcome::NotApplicable
            }
            // A relay refused to forward this one lookup. Its `Open-Resolver-Via` may have been
            // forged by whoever asked us, so it never marks the resolver down for everyone else
            // (spec §8). Only when the lookup started here (we sent our own id alone) is it this
            // relay's own configuration that loops.
            //
            // Likewise a relay that is up but whose own sources gave no answer (`504`): its
            // sources being down for one name says nothing about the relay for the next one.
            api::Outcome::Unavailable(why) if why.is_per_lookup() => {
                self.down.abandon_retry(epoch);
                if why != api::Unavailable::Loop {
                    return Outcome::Unavailable(UPSTREAM_MISS);
                }
                let ours = via.as_deref().is_some_and(|via| !via.contains(','));
                if ours && !self.loop_logged.swap(true, Ordering::Relaxed) {
                    crate::alog!(
                        "[resolver] resolver={} refused a lookup this relay forwarded: a relay loop or too many relays in a row (check its OUTPACE_RESOLVERS)",
                        self.label
                    );
                }
                Outcome::Unavailable(LOOP_MISS)
            }
            api::Outcome::Unavailable(why) => {
                let new = match why {
                    api::Unavailable::Busy { retry_after } => {
                        self.down.note_for(epoch, retry_after.unwrap_or_default())
                    }
                    _ => self.down.note(epoch),
                };
                if new {
                    let hint = match why {
                        api::Unavailable::Unauthorized => {
                            " (token missing, invalid or not permitted: check its token)"
                        }
                        _ => "",
                    };
                    crate::alog!(
                        "[resolver] resolver={} unavailable: {why}{hint}; skipping it for a while",
                        self.label
                    );
                }
                Outcome::Unavailable(Miss("unavailable"))
            }
        }
    }

    /// Put back an expired answer taken for revalidation when the lookup got no answer, so the
    /// next lookup can still revalidate it with its `ETag`.
    /// A newer answer another lookup stored meanwhile is never replaced.
    fn keep_for_revalidation(&self, name: &Name, revalidate: Option<Revalidate>) {
        if let Some((set, etag, ttl, stale_window)) = revalidate {
            let mut cache = self.cache.lock().unwrap();
            if !cache.holds(name) {
                cache.put(
                    name.clone(),
                    Cached::Found {
                        set,
                        etag: Some(etag),
                        fresh_until: Instant::now(),
                        ttl,
                        stale_window,
                    },
                );
            }
        }
    }

    fn refused<T>(&self, refused: Refused) -> Outcome<T, Miss> {
        match refused {
            // Not misbehaviour: nobody the user trusts vouches for it (spec §7.2).
            Refused::NotVouched => Outcome::Unavailable(Miss("no trusted voucher")),
            other => {
                crate::alog!(
                    "[resolver] resolver={} gave an answer that failed its checks: {other}",
                    self.label
                );
                Outcome::Unavailable(Miss("answer failed its checks"))
            }
        }
    }

    /// Check an answer; `keep` is `Some(etag)` when it may be stored.
    fn accept_and_store(
        &self,
        resolvers: &Resolvers,
        name: &Name,
        set: RecordSet,
        ttl: Duration,
        keep: Option<Option<String>>,
        stale_window: Option<Duration>,
    ) -> Result<Relayed, Refused> {
        let now = (resolvers.clock)();
        let accepted =
            resolvers
                .checker
                .accept(name, &set, &TransportRules, now, &self.config.trust)?;
        let reuse = Duration::from_secs(accepted.checked.cap_ttl(ttl.as_secs(), now));
        let storable = !accepted.checked.in_skew_window(now) && !reuse.is_zero();
        if let (Some(etag), true) = (&keep, storable) {
            self.cache.lock().unwrap().put(
                name.clone(),
                Cached::Found {
                    set: Box::new(set.clone()),
                    etag: etag.clone(),
                    fresh_until: Instant::now() + reuse,
                    ttl: reuse,
                    stale_window,
                },
            );
        }
        Ok(Relayed {
            set,
            vouch: accepted.vouch,
            ttl: reuse,
            storable: storable && keep.is_some(),
            stale: false,
            stale_window,
        })
    }

    fn answer(&self, set: RecordSet, vouch: Vouch) -> Answer {
        // A bundle source logs its own answers, naming the file.
        if self.is_bundle() {
            return Answer {
                claim: set.claim,
                payload: set.content.into_payload(),
                vouch,
            };
        }
        let voucher = match vouch {
            Vouch::SelfChecked => "hash".to_owned(),
            Vouch::Publisher => "publisher".to_owned(),
            Vouch::Source => "resolver".to_owned(),
            Vouch::Attester(key) => format!("attester:{}", hex::encode(&key[..4])),
        };
        crate::alog!(
            "[resolver] resolver={} answered: vouched_by={voucher} claimed_origin={} hops={}",
            self.label,
            set.claim.origin.token(),
            set.claim.hops
        );
        Answer {
            claim: set.claim,
            payload: set.content.into_payload(),
            vouch,
        }
    }
}

/// The most a `token-file` can usefully hold: the longest token, then a CRLF.
const TOKEN_FILE_LIMIT: u64 = *api::TOKEN_LENGTH.end() as u64 + 2;

/// Read a secret file named by a setting: a regular file of at most `limit` bytes, else `None`
/// (a cut file could pass as a shorter secret). `PATCH /properties` validates
/// settings on a running engine, under the writer lock, so a path replaced by a FIFO with no
/// writer, a device or an endless stream must not stall it: on Unix the file is opened
/// non-blocking and checked before anything is read.
pub(crate) fn read_secret_file(path: &std::path::Path, limit: u64) -> Option<String> {
    use std::io::Read;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes).ok()?;
    if bytes.len() as u64 > limit {
        return None;
    }
    String::from_utf8(bytes).ok()
}

#[cfg(test)]
pub(crate) mod tests;
