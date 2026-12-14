//! The `session` scope of the property store (design section 5.1): every value a live session,
//! HLS packager or origin relay lease copies when it is created.
//!
//! The provider and the manager hold a [`SessionPolicyRx`] and take one snapshot (one `Arc`
//! clone) when they create a session, packager or lease, then pass the values in by copy as
//! before. Nothing that runs per chunk or per piece reads the policy, and an object keeps the
//! snapshot it started with: a `PATCH /properties` reaches the next session, never a running one.

use crate::config::{Config, HlsConfig, HlsHistoryConfig, LiveRecoveryConfig, StartupBufferConfig};
use crate::hls_audio::PreparedNormalizer;
use std::sync::Arc;
use tokio::sync::watch;

/// Where session creators read the latest [`SessionPolicy`].
pub type SessionPolicyRx = watch::Receiver<Arc<SessionPolicy>>;

/// The `stream.*` values applied to new sessions (`stream.session_buffer`, `prefetch_pieces`,
/// `skip_repeats`, `prebuffer.*`, `recovery.*`, `hls.*` except the shared history total, and `audio.*`).
#[derive(Clone, Debug)]
pub struct SessionPolicy {
    /// Depth of each session's fan-out channel.
    pub session_buffer: usize,
    /// Exact live prefetch depth; `None` derives it per stream.
    pub prefetch_pieces: Option<u64>,
    /// Leave out stretches of a live stream that its emitter sent before (#826).
    pub skip_repeats: bool,
    pub startup_buffer: StartupBufferConfig,
    pub live_recovery: LiveRecoveryConfig,
    /// HLS packaging geometry and startup timeout.
    pub hls: HlsConfig,
    /// Retained HLS history per packager or relay lease. Its shared total sizes the manager's
    /// budget once, at startup.
    pub hls_history: HlsHistoryConfig,
    /// The prepared FFmpeg for HLS-only audio conversion, when it is on.
    pub hls_normalizer: Option<PreparedNormalizer>,
    /// The prepared FFmpeg for shared live TS audio conversion, when it is on. A session
    /// started with it is converted once, so its packagers never convert again.
    pub live_normalizer: Option<PreparedNormalizer>,
}

impl Default for SessionPolicy {
    fn default() -> Self {
        Self {
            session_buffer: DEFAULT_SESSION_BUFFER,
            prefetch_pieces: None,
            skip_repeats: true,
            startup_buffer: StartupBufferConfig::default(),
            live_recovery: LiveRecoveryConfig::default(),
            hls: HlsConfig::default(),
            hls_history: HlsHistoryConfig::default(),
            hls_normalizer: None,
            live_normalizer: None,
        }
    }
}

/// `stream.session_buffer`'s built-in default.
pub const DEFAULT_SESSION_BUFFER: usize = 256;

impl SessionPolicy {
    /// `config`'s session values. `normalizer` is the FFmpeg the preflight prepared for
    /// `config.normalization_config()`; each conversion that is on gets it.
    pub fn from_config(config: &Config, normalizer: Option<PreparedNormalizer>) -> Self {
        let hls_normalizer = normalizer.clone().filter(|_| config.hls_audio.normalize);
        let live_normalizer = normalizer.filter(|_| config.live_audio_normalize);
        Self {
            session_buffer: config.session_buffer,
            prefetch_pieces: config.prefetch_pieces,
            skip_repeats: config.skip_repeats,
            startup_buffer: config.startup_buffer,
            live_recovery: config.live_recovery,
            hls: config.hls,
            hls_history: config.hls_history,
            hls_normalizer,
            live_normalizer,
        }
    }

    /// The prepared FFmpeg this policy uses, if any conversion is on.
    pub fn normalizer(&self) -> Option<&PreparedNormalizer> {
        self.live_normalizer
            .as_ref()
            .or(self.hls_normalizer.as_ref())
    }

    /// A receiver that always reads this policy (embedders, tests and the one-shot CLI).
    pub fn fixed(self) -> SessionPolicyRx {
        watch::channel(Arc::new(self)).1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn prepared() -> PreparedNormalizer {
        PreparedNormalizer {
            executable: PathBuf::from("/synthetic/ffmpeg"),
        }
    }

    #[test]
    fn default_matches_built_in_config() {
        let config = Config::default();
        let from_config = SessionPolicy::from_config(&config, None);
        let default = SessionPolicy::default();
        assert_eq!(from_config.session_buffer, default.session_buffer);
        assert_eq!(from_config.prefetch_pieces, default.prefetch_pieces);
        assert_eq!(from_config.skip_repeats, default.skip_repeats);
        assert_eq!(from_config.startup_buffer, default.startup_buffer);
        assert_eq!(from_config.live_recovery, default.live_recovery);
        assert_eq!(from_config.hls, default.hls);
        assert_eq!(from_config.hls_history, default.hls_history);
    }

    #[test]
    fn normalizer_reaches_only_enabled_conversions() {
        let mut config = Config::default();
        config.hls_audio.normalize = true;
        let policy = SessionPolicy::from_config(&config, Some(prepared()));
        assert!(policy.hls_normalizer.is_some());
        assert!(policy.live_normalizer.is_none());
        assert!(policy.normalizer().is_some());

        config.hls_audio.normalize = false;
        config.live_audio_normalize = true;
        let policy = SessionPolicy::from_config(&config, Some(prepared()));
        assert!(policy.hls_normalizer.is_none());
        assert!(policy.live_normalizer.is_some());

        config.live_audio_normalize = false;
        let policy = SessionPolicy::from_config(&config, Some(prepared()));
        assert!(policy.normalizer().is_none());
    }

    #[test]
    fn fixed_receiver_keeps_its_value_without_a_sender() {
        let policy = SessionPolicy {
            session_buffer: 7,
            ..SessionPolicy::default()
        }
        .fixed();
        assert_eq!(policy.borrow().session_buffer, 7);
    }
}
