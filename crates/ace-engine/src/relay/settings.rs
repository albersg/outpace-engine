//! The relay's settings (`OUTPACE_RESOLVER_*`), read at startup, and again when a change to
//! them is checked or reloaded.

use ace_resolve::attest::AttestationKey;
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Default `OUTPACE_RESOLVER_RATE`: names per minute per token.
pub const DEFAULT_RATE: u32 = 120;
/// The smallest rate: a full batch must fit in the bucket.
pub const MIN_RATE: u32 = super::MAX_BATCH_NAMES as u32;
pub const MAX_RATE: u32 = 100_000;
/// Default `OUTPACE_RESOLVER_CACHE_ENTRIES`.
pub const DEFAULT_CACHE_ENTRIES: usize = 1024;
pub const MAX_CACHE_ENTRIES: usize = 16_384;
/// Most tokens the relay accepts.
pub const MAX_TOKENS: usize = 1024;
/// The most a tokens or key file is read: room for every token, with comments.
const SECRET_FILE_LIMIT: u64 = 1024 * 1024;

/// Relay mode: `outpace serve` also answers the open resolver API `/v1` on its own listener.
/// Off unless `OUTPACE_RESOLVER_BIND` is set.
#[derive(Clone)]
pub struct RelaySettings {
    pub bind: SocketAddr,
    /// SHA-256 of each accepted bearer token; the tokens themselves are not kept.
    pub(crate) tokens: Vec<[u8; 32]>,
    /// Names per minute per token (and for all callers together when there are no tokens).
    pub rate_per_minute: u32,
    /// Cached answers kept, on disk and in memory. 0 disables the cache.
    pub cache_entries: usize,
    /// The relay's attestation key, built once from its seed; the seed itself is not kept.
    pub(crate) attestation: Option<Arc<AttestationKey>>,
}

impl PartialEq for RelaySettings {
    fn eq(&self, other: &Self) -> bool {
        self.bind == other.bind
            && self.tokens == other.tokens
            && self.rate_per_minute == other.rate_per_minute
            && self.cache_entries == other.cache_entries
            && self.attestation.as_ref().map(|key| key.public())
                == other.attestation.as_ref().map(|key| key.public())
    }
}

impl Eq for RelaySettings {}

impl fmt::Debug for RelaySettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelaySettings")
            .field("bind", &self.bind)
            .field("tokens", &self.tokens.len())
            .field("rate_per_minute", &self.rate_per_minute)
            .field("cache_entries", &self.cache_entries)
            .field("attestation_key", &self.attestation.is_some())
            .finish()
    }
}

impl RelaySettings {
    /// A relay on `bind` with the defaults and no tokens.
    pub fn new(bind: SocketAddr) -> Self {
        Self {
            bind,
            tokens: Vec::new(),
            rate_per_minute: DEFAULT_RATE,
            cache_entries: DEFAULT_CACHE_ENTRIES,
            attestation: None,
        }
    }

    /// Accept `token` as a bearer token. `Err` when it is not 16 to 512 RFC 6750 characters.
    pub fn with_token(mut self, token: &str) -> Result<Self, String> {
        self.add_token(token, "a token")?;
        Ok(self)
    }

    /// Sign every content-id answer with the attestation key whose seed is `seed`.
    pub fn with_attestation_seed(mut self, mut seed: [u8; 32]) -> Self {
        self.attestation = Some(Arc::new(AttestationKey::from_seed(&seed)));
        // Best effort only: the key zeroizes its own copy on drop; clear this one now. Copies
        // the compiler made on the way here are out of reach.
        seed.fill(0);
        std::hint::black_box(&seed);
        self
    }

    pub fn token_count(&self) -> usize {
        self.tokens.len()
    }

    fn add_token(&mut self, token: &str, place: &str) -> Result<(), String> {
        if !ace_resolve::api::valid_token(token) {
            return Err(format!(
                "{place} is not 16 to 512 RFC 6750 bearer-token characters"
            ));
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if self.tokens.contains(&digest) {
            return Err(format!("{place} repeats an earlier token"));
        }
        if self.tokens.len() >= MAX_TOKENS {
            return Err(format!("more than {MAX_TOKENS} relay tokens"));
        }
        self.tokens.push(digest);
        Ok(())
    }

    /// Refuse a relay that faces a network without tokens.
    pub fn validate(&self) -> Result<(), String> {
        if !self.bind.ip().is_loopback() && self.tokens.is_empty() {
            return Err(format!(
                "OUTPACE_RESOLVER_BIND {} is not a loopback address: set OUTPACE_RESOLVER_TOKENS or OUTPACE_RESOLVER_TOKENS_FILE; the relay never faces a network without tokens",
                self.bind
            ));
        }
        if !(MIN_RATE..=MAX_RATE).contains(&self.rate_per_minute) {
            return Err(format!(
                "OUTPACE_RESOLVER_RATE must be {MIN_RATE} to {MAX_RATE} names per minute"
            ));
        }
        if self.cache_entries > MAX_CACHE_ENTRIES {
            return Err(format!(
                "OUTPACE_RESOLVER_CACHE_ENTRIES must be at most {MAX_CACHE_ENTRIES}"
            ));
        }
        Ok(())
    }

    /// Read the settings from the environment. `None` when `OUTPACE_RESOLVER_BIND` is unset or
    /// empty. Diagnostics never show a token or the key.
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::parse_with(
            &|name| ace_swarm::config_env::var_os(name),
            &|path| crate::resolvers::read_secret_file(path, SECRET_FILE_LIMIT),
            &file_mode,
        )
    }

    /// Parse the settings; `env` reads a variable and `read_file` a file. The `*_FILE`
    /// variables are paths and accept a non-UTF-8 value; every other variable must be UTF-8.
    pub fn parse(
        env: &dyn Fn(&str) -> Option<OsString>,
        read_file: &dyn Fn(&Path) -> Option<String>,
    ) -> Result<Option<Self>, String> {
        Self::parse_with(env, read_file, &|_| None)
    }

    /// [`Self::parse`], with `mode` giving a file's Unix permission bits (`None` where there
    /// are none). A key file others can read is refused; a token file others can read is
    /// logged.
    #[allow(clippy::type_complexity)]
    pub(crate) fn parse_with(
        env: &dyn Fn(&str) -> Option<OsString>,
        read_file: &dyn Fn(&Path) -> Option<String>,
        mode: &dyn Fn(&Path) -> Option<u32>,
    ) -> Result<Option<Self>, String> {
        // A text setting must be UTF-8.
        let text = |name: &str| match env(name) {
            None => Ok(None),
            Some(value) => value
                .into_string()
                .map(Some)
                .map_err(|_| format!("{name} must be valid UTF-8")),
        };
        // A path setting: a UTF-8 value is trimmed, any other is used as given.
        let path = |name: &str| {
            env(name).map(|value| match value.into_string() {
                Ok(value) => PathBuf::from(value.trim()),
                Err(raw) => PathBuf::from(raw),
            })
        };
        let others = [
            ("OUTPACE_RESOLVER_TOKENS", false),
            ("OUTPACE_RESOLVER_TOKENS_FILE", true),
            ("OUTPACE_RESOLVER_RATE", false),
            ("OUTPACE_RESOLVER_CACHE_ENTRIES", false),
            ("OUTPACE_RESOLVER_ATTESTATION_KEY_FILE", true),
        ];
        let bind = text("OUTPACE_RESOLVER_BIND")?.filter(|value| !value.trim().is_empty());
        let Some(bind) = bind else {
            for (name, is_path) in others {
                let set = if is_path {
                    path(name).is_some_and(|value| !value.as_os_str().is_empty())
                } else {
                    text(name)?.is_some_and(|value| !value.trim().is_empty())
                };
                if set {
                    return Err(format!("{name} needs OUTPACE_RESOLVER_BIND"));
                }
            }
            return Ok(None);
        };
        let bind: SocketAddr = bind.trim().parse().map_err(|_| {
            "OUTPACE_RESOLVER_BIND must be an address and port, such as 127.0.0.1:8653".to_owned()
        })?;
        let mut settings = Self::new(bind);
        if let Some(raw) = text("OUTPACE_RESOLVER_TOKENS")? {
            for (index, token) in raw.split(',').enumerate() {
                let token = token.trim();
                if !token.is_empty() {
                    settings.add_token(
                        token,
                        &format!("OUTPACE_RESOLVER_TOKENS entry {}", index + 1),
                    )?;
                }
            }
        }
        if let Some(path) = path("OUTPACE_RESOLVER_TOKENS_FILE") {
            if mode(&path).is_some_and(|mode| mode & 0o077 != 0) {
                crate::alog!(
                    "[relay] warning: OUTPACE_RESOLVER_TOKENS_FILE can be read by other users; make it readable by the daemon's user only (chmod 600)"
                );
            }
            let text =
                read_file(&path).ok_or("cannot read OUTPACE_RESOLVER_TOKENS_FILE".to_owned())?;
            for (index, line) in text.lines().enumerate() {
                let line = line.trim();
                if !line.is_empty() && !line.starts_with('#') {
                    settings.add_token(
                        line,
                        &format!("OUTPACE_RESOLVER_TOKENS_FILE line {}", index + 1),
                    )?;
                }
            }
        }
        if let Some(raw) = text("OUTPACE_RESOLVER_RATE")? {
            settings.rate_per_minute = raw.trim().parse().map_err(|_| {
                format!("OUTPACE_RESOLVER_RATE must be {MIN_RATE} to {MAX_RATE} names per minute")
            })?;
        }
        if let Some(raw) = text("OUTPACE_RESOLVER_CACHE_ENTRIES")? {
            settings.cache_entries = raw.trim().parse().map_err(|_| {
                format!("OUTPACE_RESOLVER_CACHE_ENTRIES must be 0 to {MAX_CACHE_ENTRIES}")
            })?;
        }
        if let Some(path) = path("OUTPACE_RESOLVER_ATTESTATION_KEY_FILE") {
            // World-readable, or writable by anyone but its owner: refused. Group-readable is
            // allowed, as secret mounts often are (0440, 0640).
            if mode(&path).is_some_and(|mode| mode & 0o026 != 0) {
                return Err(
                    "OUTPACE_RESOLVER_ATTESTATION_KEY_FILE can be read by everyone or written by other users: make it private to the daemon's user (chmod 600)"
                        .to_owned(),
                );
            }
            let text = read_file(&path)
                .ok_or("cannot read OUTPACE_RESOLVER_ATTESTATION_KEY_FILE".to_owned())?;
            let seed = parse_seed(text.trim());
            // Best effort: clear the hex text now; the key zeroizes its own copy on drop.
            let mut text = text.into_bytes();
            text.fill(0);
            std::hint::black_box(&text);
            let seed = seed.ok_or(
                "OUTPACE_RESOLVER_ATTESTATION_KEY_FILE must hold a 64-hex ed25519 secret seed"
                    .to_owned(),
            )?;
            settings = settings.with_attestation_seed(seed);
        }
        settings.validate()?;
        Ok(Some(settings))
    }
}

/// A file's permission bits, on Unix.
fn file_mode(path: &Path) -> Option<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path)
            .ok()
            .map(|metadata| metadata.permissions().mode())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

fn parse_seed(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    hex::decode(text).ok()?.try_into().ok()
}
