//! The property registry: every operator setting the daemon reads, declared once.
//!
//! Each property has a dotted path (`stream.hls.window_segments`), the `OUTPACE_*` variable
//! that sets it, its type and unit, how a change would be applied, its flags and its built-in
//! default. `Config` stays the typed store; the registry describes it. The design is in
//! `docs/superpowers/specs/2026-12-07-runtime-properties-design.md` (sections 1 and 2).
//!
//! Today the registry drives the environment path only: [`crate::runtime::config_from_env`]
//! takes each variable name from here, and [`annotate_env_error`] makes every configuration
//! error name the property next to its variable. [`layers`] adds the config file, the image
//! defaults file and `--set` beneath and above the environment; [`report`] renders the
//! registry and the layers for `outpace config`. [`store`] reads the apply classes: a live
//! change applies when written, a reload one with `POST /engine/reload` ([`store::reload`]).

pub mod api;
pub mod layers;
pub mod report;
pub mod store;

use crate::config::Config;
use std::borrow::Cow;

/// The value type of a property, as the file, CLI and API will accept it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Bool,
    /// Unsigned integer.
    Uint,
    /// Numeric socket address (`IP:port`).
    Addr,
    /// Any OS path.
    Path,
    Str,
    /// One of the listed lowercase strings.
    Enum(&'static [&'static str]),
    /// A list; the text names the element type.
    List(&'static str),
    /// A map from names to declarations; the keys are data, not path segments.
    Map,
}

/// When a changed value would take effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Apply {
    /// Takes effect when written, with no reload.
    Live(Effect),
    /// Applied by a reload of the named unit.
    Reload(Unit),
    /// Applied only at the next process start.
    Restart,
}

/// What a `live` change reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// Every later request, accept, tick or check, including those of running sessions.
    Now,
    /// Running objects keep the value they started with; every later one gets the new value.
    /// The text names those objects (`sessions`, `HLS packagers`).
    New(&'static str),
}

/// The part of the runtime a `reload` rebuilds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Http,
    Rtmp,
    Srt,
    Peer,
    Relay,
    BroadcastSources,
    Support,
}

/// Property flags (design section 1.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Flags(u8);

impl Flags {
    pub const NONE: Flags = Flags(0);
    /// Never returned by a read, logged, or copied from env or CLI into the config file.
    pub const SECRET: Flags = Flags(1);
    /// Names a local file, directory or executable, or makes the engine read other
    /// environment variables or local files.
    pub const LOCAL_ACCESS: Flags = Flags(2);

    pub const fn with(self, other: Flags) -> Flags {
        Flags(self.0 | other.0)
    }

    pub const fn secret(self) -> bool {
        self.0 & Self::SECRET.0 != 0
    }

    pub const fn local_access(self) -> bool {
        self.0 & Self::LOCAL_ACCESS.0 != 0
    }
}

/// A property's value in a form every property shares, for comparing defaults and, later,
/// for reporting. Opaque values (lists of parsed entries, maps) report only whether they are
/// set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Bool(bool),
    Uint(u64),
    Text(Cow<'static, str>),
    /// An optional value that is absent.
    Unset,
    /// An empty list or map.
    Empty,
    /// The built-in list (`discovery.catalog_hosts`).
    BuiltIn,
    /// A non-default opaque value.
    Set,
    /// Not stored in `Config`: read from the environment where it is used.
    External,
}

impl Value {
    pub const fn str(text: &'static str) -> Value {
        Value::Text(Cow::Borrowed(text))
    }

    fn text(text: impl ToString) -> Value {
        Value::Text(Cow::Owned(text.to_string()))
    }

    fn option<T: ToString>(value: Option<T>) -> Value {
        value.map_or(Value::Unset, Value::text)
    }

    fn uint_option(value: Option<u64>) -> Value {
        value.map_or(Value::Unset, Value::Uint)
    }

    fn set_if(set: bool, otherwise: Value) -> Value {
        if set {
            Value::Set
        } else {
            otherwise
        }
    }
}

/// A property's built-in default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultValue {
    /// A fixed value; the registry test checks it against `Config::default()`.
    Fixed(Value),
    /// A value computed from the host or elsewhere at startup, described in words.
    Derived(&'static str),
}

/// One registry entry.
#[derive(Debug)]
pub struct Prop {
    pub path: &'static str,
    pub env: &'static str,
    /// Deprecated variable names read only when `env` is unset.
    pub aliases: &'static [&'static str],
    pub ty: Type,
    pub unit: Option<&'static str>,
    pub apply: Apply,
    pub flags: Flags,
    pub default: DefaultValue,
    /// The property's current value in a `Config`.
    pub get: fn(&Config) -> Value,
    pub doc: &'static str,
}

macro_rules! props {
    ($(
        $ident:ident {
            path: $path:literal,
            env: $env:literal,
            $(aliases: [$($alias:literal),* $(,)?],)?
            ty: $ty:expr,
            $(unit: $unit:literal,)?
            apply: $apply:expr,
            flags: $flags:expr,
            default: $default:expr,
            get: |$config:pat_param| $get:expr,
            doc: $doc:literal $(,)?
        }
    )*) => {
        $(
            #[doc = $doc]
            pub static $ident: Prop = Prop {
                path: $path,
                env: $env,
                aliases: &[$($($alias),*)?],
                ty: $ty,
                unit: props!(@unit $($unit)?),
                apply: $apply,
                flags: $flags,
                default: $default,
                get: {
                    fn get($config: &Config) -> Value {
                        $get
                    }
                    get
                },
                doc: $doc,
            };
        )*

        /// Every property, in declaration order.
        pub static PROPS: &[&Prop] = &[$(&$ident),*];
    };
    (@unit) => { None };
    (@unit $unit:literal) => { Some($unit) };
}

use Apply::{Live, Reload, Restart};
use DefaultValue::{Derived, Fixed};
use Effect::{New, Now};

const NONE: Flags = Flags::NONE;
const SECRET: Flags = Flags::SECRET;
const LOCAL_ACCESS: Flags = Flags::LOCAL_ACCESS;

props! {
    // engine
    ENGINE_DATA_DIR {
        path: "engine.data_dir",
        env: "OUTPACE_DATA_DIR",
        ty: Type::Path,
        apply: Restart,
        flags: LOCAL_ACCESS,
        default: Derived("the platform data directory joined with `outpace`"),
        get: |c| Value::text(c.data_dir.display()),
        doc: "Directory for the identity seed, persisted broadcasts and other engine state.",
    }
    ENGINE_MAX_SESSIONS {
        path: "engine.max_sessions",
        env: "OUTPACE_MAX_SESSIONS",
        ty: Type::Uint,
        unit: "sources",
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Uint(0)),
        get: |c| Value::Uint(c.max_sessions as u64),
        doc: "Most provider sessions admitted at once; 0 is unlimited.",
    }

    // http
    HTTP_BIND {
        path: "http.bind",
        env: "OUTPACE_BIND",
        ty: Type::Addr,
        apply: Reload(Unit::Http),
        flags: NONE,
        default: Fixed(Value::str("127.0.0.1:6878")),
        get: |c| Value::text(c.bind),
        doc: "Address the HTTP API listens on.",
    }
    HTTP_ALLOWED_HOSTS {
        path: "http.allowed_hosts",
        env: "OUTPACE_ALLOWED_HOSTS",
        ty: Type::List("string"),
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Empty),
        get: |c| Value::set_if(c.allowed_hosts != Default::default(), Value::Empty),
        doc: "Extra Host names the HTTP API answers; `*` disables the check.",
    }
    HTTP_HOST_CHECK {
        path: "http.host_check",
        env: "OUTPACE_HOST_CHECK",
        ty: Type::Enum(&["default", "strict"]),
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::str("default")),
        get: |c| Value::str(match c.host_check {
            crate::http::host_guard::HostCheck::Default => "default",
            crate::http::host_guard::HostCheck::Strict => "strict",
        }),
        doc: "`strict` stops trusting single-label and local-suffix Host names.",
    }
    HTTP_MEDIA_CORS_ORIGINS {
        path: "http.media_cors_origins",
        env: "OUTPACE_MEDIA_CORS_ORIGINS",
        ty: Type::List("origin"),
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Empty),
        get: |c| Value::set_if(!c.media_cors_origins.is_empty(), Value::Empty),
        doc: "Browser origins allowed to read the native media routes cross-origin.",
    }

    // compat
    COMPAT_ENABLED {
        path: "compat.enabled",
        env: "OUTPACE_ACE_COMPAT",
        aliases: ["OUTPACE_EXPERIMENTAL_ACE_COMPAT"],
        ty: Type::Bool,
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Bool(true)),
        get: |c| Value::Bool(c.experimental_ace_compat),
        doc: "Serve the AceStream-compatible HTTP subset.",
    }
    COMPAT_TS_STARTUP_TIMEOUT_MS {
        path: "compat.ts_startup_timeout_ms",
        env: "OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("requests")),
        flags: NONE,
        default: Fixed(Value::Uint(0)),
        get: |c| Value::Uint(c.ace_ts_startup_timeout_ms),
        doc: "First-media deadline for direct Ace live TS requests; 0 is off.",
    }
    COMPAT_SEARCH_ENABLED {
        path: "compat.search.enabled",
        env: "OUTPACE_COMPAT_ACESTREAM_SERVICES",
        ty: Type::Bool,
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.acestream_services.enabled),
        doc: "Native external search through the AceStream services.",
    }

    // identity
    IDENTITY_ACESTREAM_ENABLED {
        path: "identity.acestream.enabled",
        env: "OUTPACE_ACESTREAM_IDENTITY",
        ty: Type::Bool,
        apply: Restart,
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.acestream_identity.enabled),
        doc: "Present the engine as an AceStream engine.",
    }
    IDENTITY_ACESTREAM_VERSION {
        path: "identity.acestream.version",
        env: "OUTPACE_ACESTREAM_IDENTITY_VERSION",
        ty: Type::Str,
        apply: Restart,
        flags: NONE,
        default: Fixed(Value::str("3.2.11")),
        get: |c| Value::text(
            c.acestream_identity
                .version
                .as_deref()
                .unwrap_or(ace_swarm::engine_profile::DEFAULT_VERSION),
        ),
        doc: "AceStream engine version claimed by the identity.",
    }
    IDENTITY_ACESTREAM_PLATFORM {
        path: "identity.acestream.platform",
        env: "OUTPACE_ACESTREAM_IDENTITY_PLATFORM",
        ty: Type::Enum(&["linux"]),
        apply: Restart,
        flags: NONE,
        default: Derived("linux"),
        get: |c| Value::option(c.acestream_identity.platform.as_deref()),
        doc: "Platform claimed by the identity.",
    }
    IDENTITY_ACESTREAM_DEVICE_ID {
        path: "identity.acestream.device_id",
        env: "OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID",
        ty: Type::Str,
        unit: "40 hex",
        apply: Restart,
        flags: SECRET,
        default: Derived("random, saved in the data directory"),
        get: |c| Value::set_if(c.acestream_identity.device_id.is_some(), Value::Unset),
        doc: "AceStream device id claimed by the identity.",
    }
    IDENTITY_ACESTREAM_HARDWARE_KEY {
        path: "identity.acestream.hardware_key",
        env: "OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY",
        ty: Type::Str,
        unit: "40 hex",
        apply: Restart,
        flags: SECRET,
        default: Derived("derived from this host"),
        get: |c| Value::set_if(c.acestream_identity.hardware_key.is_some(), Value::Unset),
        doc: "Hardware key claimed by the identity.",
    }
    IDENTITY_ACESTREAM_ASN {
        path: "identity.acestream.asn",
        env: "OUTPACE_ACESTREAM_IDENTITY_ASN",
        ty: Type::Str,
        apply: Restart,
        flags: NONE,
        default: Derived("looked up"),
        get: |c| Value::option(c.acestream_identity.asn.as_deref()),
        doc: "Autonomous system number claimed by the identity.",
    }
    IDENTITY_ACESTREAM_COUNTRY {
        path: "identity.acestream.country",
        env: "OUTPACE_ACESTREAM_IDENTITY_COUNTRY",
        ty: Type::Str,
        apply: Restart,
        flags: NONE,
        default: Derived("looked up"),
        get: |c| Value::option(c.acestream_identity.country.as_deref()),
        doc: "Country code claimed by the identity.",
    }
    IDENTITY_ACESTREAM_USER_AGENT {
        path: "identity.acestream.user_agent",
        env: "OUTPACE_ACESTREAM_IDENTITY_USER_AGENT",
        ty: Type::Str,
        apply: Restart,
        flags: SECRET,
        default: Derived("the engine's user agent"),
        get: |c| Value::set_if(c.acestream_identity.user_agent.is_some(), Value::Unset),
        doc: "HTTP user agent claimed by the identity.",
    }

    // stream
    STREAM_SESSION_BUFFER {
        path: "stream.session_buffer",
        env: "OUTPACE_SESSION_BUFFER",
        ty: Type::Uint,
        unit: "messages",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(256)),
        get: |c| Value::Uint(c.session_buffer as u64),
        doc: "Depth of each session's fan-out channel.",
    }
    STREAM_PREFETCH_PIECES {
        path: "stream.prefetch_pieces",
        env: "OUTPACE_PREFETCH_PIECES",
        ty: Type::Uint,
        unit: "pieces",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Unset),
        get: |c| Value::uint_option(c.prefetch_pieces),
        doc: "Pieces behind the live edge to start at; unset derives it.",
    }
    STREAM_SKIP_REPEATS {
        path: "stream.skip_repeats",
        env: "OUTPACE_SKIP_REPEATS",
        ty: Type::Bool,
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Bool(true)),
        get: |c| Value::Bool(c.skip_repeats),
        doc: "Leave out live video that the emitter sends a second time.",
    }
    STREAM_PREBUFFER_DURATION_MS {
        path: "stream.prebuffer.duration_ms",
        env: "OUTPACE_PREBUFFER_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(30_000)),
        get: |c| Value::Uint(c.startup_buffer.target_ms),
        doc: "Media duration buffered before playback starts; 0 disables.",
    }
    STREAM_PREBUFFER_MAX_BYTES {
        path: "stream.prebuffer.max_bytes",
        env: "OUTPACE_PREBUFFER_BYTES",
        ty: Type::Uint,
        unit: "bytes",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(134_217_728)),
        get: |c| Value::Uint(c.startup_buffer.max_bytes as u64),
        doc: "Byte ceiling of the startup buffer.",
    }
    STREAM_PREBUFFER_TIMEOUT_MS {
        path: "stream.prebuffer.timeout_ms",
        env: "OUTPACE_PREBUFFER_TIMEOUT_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(15_000)),
        get: |c| Value::Uint(c.startup_buffer.timeout_ms),
        doc: "Longest wait for the startup buffer to fill.",
    }
    STREAM_RECOVERY_REQUEST_TIMEOUT_MS {
        path: "stream.recovery.request_timeout_ms",
        env: "OUTPACE_REQUEST_TIMEOUT_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(1_500)),
        get: |c| Value::Uint(c.live_recovery.request_timeout_ms),
        doc: "Time a piece can go without a new chunk, of it or of a piece below it, from the peer that holds it before it is asked again.",
    }
    STREAM_RECOVERY_STALE_UPSTREAM_TIMEOUT_MS {
        path: "stream.recovery.stale_upstream_timeout_ms",
        env: "OUTPACE_STALE_UPSTREAM_TIMEOUT_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(12_000)),
        get: |c| Value::Uint(c.live_recovery.stale_upstream_timeout_ms),
        doc: "After first output, rebuild the peer pool after this long without progress. Output and new chunks from peers working on their assigned pieces count as progress. Before first output, a new chunk does not extend the first-output deadline.",
    }
    STREAM_RECOVERY_REQUEST_CHECK_INTERVAL_MS {
        path: "stream.recovery.request_check_interval_ms",
        env: "OUTPACE_REQUEST_CHECK_INTERVAL_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(1_000)),
        get: |c| Value::Uint(c.live_recovery.request_check_interval_ms),
        doc: "How often outstanding requests are checked for timeouts.",
    }
    STREAM_RECOVERY_MAX_ACTIVE_UPSTREAMS {
        path: "stream.recovery.max_active_upstreams",
        env: "OUTPACE_MAX_ACTIVE_UPSTREAMS",
        ty: Type::Uint,
        unit: "peers",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(4)),
        get: |c| Value::Uint(c.live_recovery.max_active_upstreams as u64),
        doc: "Upstream peers a live session downloads from at once.",
    }
    STREAM_RECOVERY_MAX_PARALLEL_CONNECT {
        path: "stream.recovery.max_parallel_connect",
        env: "OUTPACE_MAX_PARALLEL_CONNECT",
        ty: Type::Uint,
        unit: "peers",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(12)),
        get: |c| Value::Uint(c.live_recovery.max_parallel_connect as u64),
        doc: "Peer connection attempts a live session runs in parallel.",
    }
    STREAM_RECOVERY_MAX_PIECE_ADVANCE {
        path: "stream.recovery.max_piece_advance",
        env: "OUTPACE_MAX_PIECE_ADVANCE",
        ty: Type::Uint,
        unit: "pieces",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(256)),
        get: |c| Value::Uint(c.live_recovery.max_piece_advance),
        doc: "How far ahead of playback a live session requests pieces.",
    }
    STREAM_RECOVERY_MAX_REASM_PIECES_AHEAD {
        path: "stream.recovery.max_reasm_pieces_ahead",
        env: "OUTPACE_MAX_REASM_PIECES_AHEAD",
        ty: Type::Uint,
        unit: "pieces",
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Uint(512)),
        get: |c| Value::Uint(c.live_recovery.max_reasm_pieces_ahead),
        doc: "Pieces the reassembler holds ahead of the next one it needs.",
    }
    STREAM_HLS_SEGMENT_PACKETS {
        path: "stream.hls.segment_packets",
        env: "OUTPACE_HLS_SEGMENT_PACKETS",
        ty: Type::Uint,
        unit: "188-byte packets",
        apply: Live(New("HLS packagers")),
        flags: NONE,
        default: Fixed(Value::Uint(65_536)),
        get: |c| Value::Uint(c.hls.segment_packets as u64),
        doc: "Largest HLS segment, in TS packets.",
    }
    STREAM_HLS_WINDOW_SEGMENTS {
        path: "stream.hls.window_segments",
        env: "OUTPACE_HLS_WINDOW_SEGMENTS",
        ty: Type::Uint,
        unit: "segments",
        apply: Live(New("HLS packagers")),
        flags: NONE,
        default: Fixed(Value::Uint(8)),
        get: |c| Value::Uint(c.hls.window_segments as u64),
        doc: "Segments kept in the live playlist.",
    }
    STREAM_HLS_SEGMENT_DURATION_MS {
        path: "stream.hls.segment_duration_ms",
        env: "OUTPACE_HLS_SEGMENT_DURATION_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("HLS packagers")),
        flags: NONE,
        default: Fixed(Value::Uint(5_000)),
        get: |c| Value::Uint(c.hls.segment_duration_ms),
        doc: "Target HLS segment duration.",
    }
    STREAM_HLS_STARTUP_SEGMENTS {
        path: "stream.hls.startup_segments",
        env: "OUTPACE_HLS_STARTUP_SEGMENTS",
        ty: Type::Uint,
        unit: "segments",
        apply: Live(New("HLS packagers")),
        flags: NONE,
        default: Fixed(Value::Uint(6)),
        get: |c| Value::Uint(c.hls.startup_segments as u64),
        doc: "Segments buffered before the first playlist is served.",
    }
    STREAM_HLS_STARTUP_TIMEOUT_MS {
        path: "stream.hls.startup_timeout_ms",
        env: "OUTPACE_HLS_STARTUP_TIMEOUT_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Live(New("HLS packagers")),
        flags: NONE,
        default: Fixed(Value::Uint(45_000)),
        get: |c| Value::Uint(c.hls.startup_timeout_ms),
        doc: "Longest wait for the startup segments.",
    }
    STREAM_HLS_HISTORY_MAX_SECONDS {
        path: "stream.hls.history.max_seconds",
        env: "OUTPACE_HISTORY_SECONDS",
        ty: Type::Uint,
        unit: "s",
        apply: Live(New("HLS packagers")),
        flags: NONE,
        default: Fixed(Value::Uint(0)),
        get: |c| Value::Uint(c.hls_history.max_seconds),
        doc: "Retained HLS history (timeshift) per source; 0 is off.",
    }
    STREAM_HLS_HISTORY_MAX_BYTES {
        path: "stream.hls.history.max_bytes",
        env: "OUTPACE_HISTORY_BYTES",
        ty: Type::Uint,
        unit: "bytes",
        apply: Live(New("HLS packagers")),
        flags: NONE,
        default: Fixed(Value::Uint(134_217_728)),
        get: |c| Value::Uint(c.hls_history.max_bytes as u64),
        doc: "History byte budget per HLS source.",
    }
    STREAM_HLS_HISTORY_TOTAL_BYTES {
        path: "stream.hls.history.total_bytes",
        env: "OUTPACE_HISTORY_TOTAL_BYTES",
        ty: Type::Uint,
        unit: "bytes",
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Uint(268_435_456)),
        get: |c| Value::Uint(c.hls_history.global_max_bytes as u64),
        doc: "History byte budget shared by every HLS source.",
    }
    STREAM_AUDIO_HLS_NORMALIZE {
        path: "stream.audio.hls_normalize",
        env: "OUTPACE_HLS_AUDIO_NORMALIZE",
        ty: Type::Bool,
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.hls_audio.normalize),
        doc: "Convert HLS audio to the fixed AAC profile.",
    }
    STREAM_AUDIO_LIVE_NORMALIZE {
        path: "stream.audio.live_normalize",
        env: "OUTPACE_LIVE_AUDIO_NORMALIZE",
        ty: Type::Bool,
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.live_audio_normalize),
        doc: "Convert shared live TS audio to the fixed AAC profile.",
    }
    STREAM_AUDIO_FFMPEG_PATH {
        path: "stream.audio.ffmpeg_path",
        env: "OUTPACE_FFMPEG_PATH",
        ty: Type::Path,
        apply: Live(New("sessions")),
        flags: LOCAL_ACCESS,
        default: Fixed(Value::str("ffmpeg")),
        get: |c| Value::text(c.hls_audio.ffmpeg_path.display()),
        doc: "FFmpeg executable used for audio conversion.",
    }
    STREAM_ORIGIN_HLS_MANAGED {
        path: "stream.origin_hls.managed",
        env: "OUTPACE_MANAGED_HLS",
        ty: Type::Bool,
        apply: Live(New("resolutions")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.managed_hls),
        doc: "Serve origin HLS through a bounded local relay.",
    }
    STREAM_ORIGIN_HLS_AS_TS {
        path: "stream.origin_hls.as_ts",
        env: "OUTPACE_HLS_AS_TS",
        ty: Type::Bool,
        apply: Live(New("requests")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.hls_as_ts),
        doc: "Serve origin HLS from `/ace/getstream` as one MPEG-TS body.",
    }

    // peer
    PEER_LISTEN {
        path: "peer.listen",
        env: "OUTPACE_PEER_LISTEN",
        ty: Type::Addr,
        apply: Reload(Unit::Peer),
        flags: NONE,
        default: Fixed(Value::str("0.0.0.0:8621")),
        get: |c| Value::text(c.peer_listen),
        doc: "Address the peer-protocol listener binds to.",
    }
    PEER_SEEDING_ENABLED {
        path: "peer.seeding.enabled",
        env: "OUTPACE_ENABLE_SEEDING",
        ty: Type::Bool,
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Bool(true)),
        get: |c| Value::Bool(c.enable_seeding),
        doc: "Upload to peers over connections the engine opens.",
    }
    PEER_INBOUND_ENABLED {
        path: "peer.inbound.enabled",
        env: "OUTPACE_ENABLE_INBOUND",
        ty: Type::Bool,
        apply: Reload(Unit::Peer),
        flags: NONE,
        default: Fixed(Value::Bool(true)),
        get: |c| Value::Bool(c.enable_inbound),
        doc: "Accept inbound peer connections and seed them.",
    }
    PEER_INBOUND_ADOPT {
        path: "peer.inbound.adopt",
        env: "OUTPACE_ADOPT_INBOUND",
        ty: Type::Bool,
        apply: Live(New("inbound connections")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.adopt_inbound),
        doc: "Offer inbound peers to the live pool as download sources.",
    }
    PEER_INBOUND_MAX_CONNECTIONS {
        path: "peer.inbound.max_connections",
        env: "OUTPACE_MAX_INBOUND",
        ty: Type::Uint,
        unit: "connections",
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Uint(64)),
        get: |c| Value::Uint(c.max_inbound_peers as u64),
        doc: "Most inbound peer connections retained; 0 acts as 1.",
    }
    PEER_INBOUND_MAX_PER_STREAM {
        path: "peer.inbound.max_per_stream",
        env: "OUTPACE_MAX_INBOUND_PER_STREAM",
        ty: Type::Uint,
        unit: "connections",
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Uint(16)),
        get: |c| Value::Uint(c.max_inbound_per_stream as u64),
        doc: "Most inbound connections per stream; 0 disables the per-stream cap.",
    }
    PEER_INBOUND_MAX_UNCHOKED {
        path: "peer.inbound.max_unchoked",
        env: "OUTPACE_MAX_UNCHOKED",
        ty: Type::Uint,
        unit: "peers",
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Uint(8)),
        get: |c| Value::Uint(c.max_unchoked as u64),
        doc: "Stable unchoked peers per served stream, plus one optimistic slot.",
    }
    PEER_PORT_MAPPING_ENABLED {
        path: "peer.port_mapping.enabled",
        env: "OUTPACE_ENABLE_PORT_MAPPING",
        ty: Type::Bool,
        apply: Reload(Unit::Peer),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.enable_port_mapping),
        doc: "Map the peer port on the home gateway.",
    }
    PEER_PORT_MAPPING_BACKEND {
        path: "peer.port_mapping.backend",
        env: "OUTPACE_PORT_MAP_BACKEND",
        ty: Type::Enum(&["auto", "upnp", "natpmp", "none"]),
        apply: Reload(Unit::Peer),
        flags: NONE,
        default: Fixed(Value::str("auto")),
        get: |c| Value::str(match c.port_map_backend {
            ace_swarm::portmap::PortMapBackend::Auto => "auto",
            ace_swarm::portmap::PortMapBackend::Upnp => "upnp",
            ace_swarm::portmap::PortMapBackend::Natpmp => "natpmp",
            ace_swarm::portmap::PortMapBackend::None => "none",
        }),
        doc: "Gateway protocol used for port mapping.",
    }
    PEER_PORT_MAPPING_EXTERNAL_PORT {
        path: "peer.port_mapping.external_port",
        env: "OUTPACE_PORT_MAP_EXTERNAL_PORT",
        ty: Type::Uint,
        unit: "port",
        apply: Reload(Unit::Peer),
        flags: NONE,
        default: Fixed(Value::Unset),
        get: |c| Value::uint_option(c.port_map_external_port.map(u64::from)),
        doc: "External port requested on the gateway; unset uses the peer port.",
    }

    // store
    STORE_SEED_MAX_BYTES {
        path: "store.seed.max_bytes",
        env: "OUTPACE_SEED_STORE_BYTES",
        ty: Type::Uint,
        unit: "bytes",
        apply: Live(New("stores")),
        flags: NONE,
        default: Fixed(Value::Uint(134_217_728)),
        get: |c| Value::Uint(c.seed_store_bytes),
        doc: "Byte ceiling of each shared reseed store.",
    }
    STORE_SEED_RETENTION_SECS {
        path: "store.seed.retention_secs",
        env: "OUTPACE_SEED_RETENTION_SECS",
        ty: Type::Uint,
        unit: "s",
        apply: Live(New("stores")),
        flags: NONE,
        default: Fixed(Value::Uint(45)),
        get: |c| Value::Uint(c.seed_retention_secs),
        doc: "Recent live data kept for reseeding; 0 keeps the byte bound only.",
    }
    STORE_SEED_TTL_SECS {
        path: "store.seed.ttl_secs",
        env: "OUTPACE_SEED_TTL_SECS",
        ty: Type::Uint,
        unit: "s",
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Uint(300)),
        get: |c| Value::Uint(c.seed_ttl_secs),
        doc: "Idle time after which an ownerless seed entry is evicted; 0 disables the reaper.",
    }
    STORE_CACHE_TYPE {
        path: "store.cache.type",
        env: "OUTPACE_CACHE_TYPE",
        ty: Type::Enum(&["memory", "disk"]),
        apply: Restart,
        flags: NONE,
        default: Fixed(Value::str("memory")),
        get: |c| Value::str(match c.cache_type {
            crate::config::CacheType::Memory => "memory",
            crate::config::CacheType::Disk => "disk",
        }),
        doc: "Backend the seed store keeps piece data in.",
    }
    STORE_CACHE_DIR {
        path: "store.cache.dir",
        env: "OUTPACE_CACHE_DIR",
        ty: Type::Path,
        apply: Restart,
        flags: LOCAL_ACCESS,
        default: Derived("`cache` under the data directory"),
        get: |c| Value::text(c.cache_dir.display()),
        doc: "Root of the disk cache; wiped at startup.",
    }
    STORE_VOD_DISK_RESERVE_BYTES {
        path: "store.vod_disk_reserve_bytes",
        env: "OUTPACE_VOD_DISK_RESERVE_BYTES",
        ty: Type::Uint,
        unit: "bytes",
        apply: Live(New("VOD starts")),
        flags: NONE,
        default: Fixed(Value::Uint(268_435_456)),
        get: |c| Value::Uint(c.vod_disk_reserve_bytes),
        doc: "Free space a disk-mode VOD download leaves on the cache filesystem.",
    }

    // discovery
    DISCOVERY_TRACKERS {
        path: "discovery.trackers",
        env: "OUTPACE_TRACKERS",
        ty: Type::List("URL"),
        apply: Live(New("broadcast identities and content-id lookups")),
        flags: NONE,
        default: Derived("the built-in public tracker"),
        get: |_| Value::External,
        doc: "Extra trackers to announce to and ask.",
    }
    DISCOVERY_BOOTSTRAP_PEERS {
        path: "discovery.bootstrap_peers",
        env: "OUTPACE_ACE_PEERS",
        ty: Type::List("IPv4 address"),
        apply: Live(New("sessions")),
        flags: NONE,
        default: Fixed(Value::Empty),
        get: |_| Value::External,
        doc: "Peers every session dials first.",
    }
    DISCOVERY_TRACKER_ALLOW_NON_GLOBAL {
        path: "discovery.tracker_allow_non_global",
        env: "OUTPACE_TRACKER_ALLOW_NON_GLOBAL",
        ty: Type::Bool,
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.tracker_allow_non_global),
        doc: "Allow trackers on non-global addresses (env: exact `1`).",
    }
    DISCOVERY_TRANSPORT_ALLOW_NON_GLOBAL {
        path: "discovery.transport_allow_non_global",
        env: "OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT",
        ty: Type::Bool,
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.transport_allow_non_global),
        doc: "Allow transport-file fetches from non-global addresses (env: exact `1`).",
    }
    DISCOVERY_BEP9_CONTENT_ID_FALLBACK {
        path: "discovery.bep9_content_id_fallback",
        env: "OUTPACE_BEP9_CONTENT_ID_FALLBACK",
        ty: Type::Bool,
        apply: Live(New("resolutions")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.bep9_content_id_fallback),
        doc: "Allow the raw-transport-hash BEP-9 content-id fallback.",
    }
    DISCOVERY_CATALOG_HOSTS {
        path: "discovery.catalog_hosts",
        env: "OUTPACE_CATALOG_HOSTS",
        ty: Type::List("host[:port]"),
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::BuiltIn),
        get: |c| Value::set_if(!c.catalog_hosts.is_built_in(), Value::BuiltIn),
        doc: "Ordered catalog endpoints for content-id lookups.",
    }
    DISCOVERY_DESCRIPTOR_FALLBACK_ENTRIES {
        path: "discovery.descriptor_fallback_entries",
        env: "OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES",
        ty: Type::Uint,
        unit: "descriptors",
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Uint(64)),
        get: |c| Value::Uint(c.descriptor_fallback_entries as u64),
        doc: "Last-known-good descriptors kept for catalog outages; 0 disables.",
    }
    DISCOVERY_RESOLVERS {
        path: "discovery.resolvers",
        env: "OUTPACE_RESOLVERS",
        ty: Type::List("resolver spec"),
        apply: Live(New("lookups")),
        flags: SECRET.with(LOCAL_ACCESS),
        default: Fixed(Value::Empty),
        get: |c| Value::set_if(!c.resolvers.resolvers.is_empty(), Value::Empty),
        doc: "Open resolvers asked for names.",
    }
    DISCOVERY_RESOLVER_ATTESTERS {
        path: "discovery.resolver_attesters",
        env: "OUTPACE_RESOLVER_ATTESTERS",
        ty: Type::List("64-hex ed25519 key"),
        apply: Live(New("lookups")),
        flags: NONE,
        default: Fixed(Value::Empty),
        get: |c| Value::set_if(!c.resolvers.attesters.is_empty(), Value::Empty),
        doc: "Trusted resolver attestation keys.",
    }

    // relay
    RELAY_BIND {
        path: "relay.bind",
        env: "OUTPACE_RESOLVER_BIND",
        ty: Type::Addr,
        apply: Reload(Unit::Relay),
        flags: NONE,
        default: Fixed(Value::Unset),
        get: |c| Value::option(c.relay.as_ref().map(|relay| relay.bind)),
        doc: "Address the resolver relay listens on; unset turns the relay off.",
    }
    RELAY_TOKENS {
        path: "relay.tokens",
        env: "OUTPACE_RESOLVER_TOKENS",
        ty: Type::List("string"),
        apply: Reload(Unit::Relay),
        flags: SECRET,
        default: Fixed(Value::Empty),
        get: |c| Value::set_if(
            c.relay.as_ref().is_some_and(|relay| !relay.tokens.is_empty()),
            Value::Empty,
        ),
        doc: "Bearer tokens the relay accepts.",
    }
    RELAY_TOKENS_FILE {
        path: "relay.tokens_file",
        env: "OUTPACE_RESOLVER_TOKENS_FILE",
        ty: Type::Path,
        apply: Reload(Unit::Relay),
        flags: LOCAL_ACCESS,
        default: Fixed(Value::Unset),
        get: |_| Value::External,
        doc: "File of relay bearer tokens, one per line.",
    }
    RELAY_RATE_PER_MINUTE {
        path: "relay.rate_per_minute",
        env: "OUTPACE_RESOLVER_RATE",
        ty: Type::Uint,
        unit: "names per minute per token",
        apply: Reload(Unit::Relay),
        flags: NONE,
        default: Fixed(Value::Uint(120)),
        get: |c| Value::Uint(u64::from(c.relay.as_ref().map_or(
            crate::relay::settings::DEFAULT_RATE,
            |relay| relay.rate_per_minute,
        ))),
        doc: "Names each token may resolve per minute.",
    }
    RELAY_CACHE_ENTRIES {
        path: "relay.cache_entries",
        env: "OUTPACE_RESOLVER_CACHE_ENTRIES",
        ty: Type::Uint,
        unit: "entries",
        apply: Reload(Unit::Relay),
        flags: NONE,
        default: Fixed(Value::Uint(1_024)),
        get: |c| Value::Uint(c.relay.as_ref().map_or(
            crate::relay::settings::DEFAULT_CACHE_ENTRIES,
            |relay| relay.cache_entries,
        ) as u64),
        doc: "Cached relay answers; 0 disables the cache.",
    }
    RELAY_ATTESTATION_KEY_FILE {
        path: "relay.attestation_key_file",
        env: "OUTPACE_RESOLVER_ATTESTATION_KEY_FILE",
        ty: Type::Path,
        apply: Reload(Unit::Relay),
        flags: LOCAL_ACCESS,
        default: Fixed(Value::Unset),
        get: |c| Value::set_if(
            c.relay.as_ref().is_some_and(|relay| relay.attestation.is_some()),
            Value::Unset,
        ),
        doc: "File holding the relay's ed25519 attestation seed.",
    }

    // broadcast
    BROADCAST_INGEST_RTMP_BIND {
        path: "broadcast.ingest.rtmp.bind",
        env: "OUTPACE_RTMP_BIND",
        ty: Type::Addr,
        apply: Reload(Unit::Rtmp),
        flags: NONE,
        default: Fixed(Value::str("127.0.0.1:1935")),
        get: |c| Value::text(c.rtmp_bind),
        doc: "Address the RTMP ingest listener binds to.",
    }
    BROADCAST_INGEST_SRT_BIND {
        path: "broadcast.ingest.srt.bind",
        env: "OUTPACE_SRT_BIND",
        ty: Type::Addr,
        apply: Reload(Unit::Srt),
        flags: NONE,
        default: Fixed(Value::Unset),
        get: |c| Value::option(c.srt.bind),
        doc: "Address the SRT ingest listener binds to; unset turns it off.",
    }
    BROADCAST_INGEST_SRT_PASSPHRASE_FILE {
        path: "broadcast.ingest.srt.passphrase_file",
        env: "OUTPACE_SRT_PASSPHRASE_FILE",
        ty: Type::Path,
        apply: Reload(Unit::Srt),
        flags: LOCAL_ACCESS,
        default: Fixed(Value::Unset),
        get: |c| Value::option(c.srt.passphrase_file.as_ref().map(|path| path.display())),
        doc: "File holding the SRT passphrase.",
    }
    BROADCAST_INGEST_SRT_LATENCY_MS {
        path: "broadcast.ingest.srt.latency_ms",
        env: "OUTPACE_SRT_LATENCY_MS",
        ty: Type::Uint,
        unit: "ms",
        apply: Reload(Unit::Srt),
        flags: NONE,
        default: Fixed(Value::Uint(120)),
        get: |c| Value::Uint(u64::from(c.srt.latency_ms)),
        doc: "SRT receive latency.",
    }
    BROADCAST_INGEST_SRT_MAX_CONNECTIONS {
        path: "broadcast.ingest.srt.max_connections",
        env: "OUTPACE_SRT_MAX_CONNECTIONS",
        ty: Type::Uint,
        unit: "connections",
        apply: Reload(Unit::Srt),
        flags: NONE,
        default: Fixed(Value::Uint(4)),
        get: |c| Value::Uint(c.srt.max_connections as u64),
        doc: "Concurrent SRT publishers.",
    }
    BROADCAST_SOURCES {
        path: "broadcast.sources",
        env: "OUTPACE_BROADCAST_SOURCES",
        ty: Type::Map,
        apply: Reload(Unit::BroadcastSources),
        flags: SECRET,
        default: Fixed(Value::Empty),
        get: |c| Value::set_if(!c.broadcast_sources.is_empty(), Value::Empty),
        doc: "Declared pull sources, by broadcast name.",
    }
    BROADCAST_SOURCES_ALLOW_NON_GLOBAL {
        path: "broadcast.sources_allow_non_global",
        env: "OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE",
        ty: Type::Bool,
        apply: Live(New("source attachments and reconnects")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.allow_non_global_broadcast_source),
        doc: "Allow pull sources on non-global addresses (env: exact `1`).",
    }
    BROADCAST_OPTIONS {
        path: "broadcast.options",
        env: "OUTPACE_BROADCAST_OPTIONS",
        ty: Type::Map,
        apply: Live(New("identity admissions")),
        flags: NONE,
        default: Fixed(Value::Empty),
        get: |c| Value::set_if(!c.broadcast_options.is_empty(), Value::Empty),
        doc: "Origination profiles, by broadcast name.",
    }
    BROADCAST_CATALOG_REGISTER {
        path: "broadcast.catalog_register",
        env: "OUTPACE_BROADCAST_CATALOG_REGISTER",
        ty: Type::Bool,
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.broadcast_catalog_register),
        doc: "Register public broadcasts with the AceStream catalog.",
    }
    BROADCAST_KEY_NAMES {
        path: "broadcast.key_names",
        env: "OUTPACE_BROADCAST_KEY_NAMES",
        ty: Type::Bool,
        apply: Live(New("identity admissions")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.broadcast_key_names),
        doc: "Give every broadcast a self-certifying `key:` name.",
    }

    // support, cast, proxy, private, diagnostics
    SUPPORT_SOURCES {
        path: "support.sources",
        env: "OUTPACE_SUPPORT_SOURCES",
        ty: Type::Map,
        apply: Reload(Unit::Support),
        flags: SECRET,
        default: Fixed(Value::Unset),
        get: |c| Value::set_if(!c.support_sources.is_empty(), Value::Unset),
        doc: "Autonomous support sources.",
    }
    CAST_ENABLED {
        path: "cast.enabled",
        env: "OUTPACE_ENABLE_CAST",
        ty: Type::Bool,
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.enable_cast),
        doc: "Serve the DLNA/UPnP casting routes.",
    }
    PROXY_URL {
        path: "proxy.url",
        env: "OUTPACE_PROXY",
        ty: Type::Str,
        apply: Restart,
        flags: SECRET,
        default: Fixed(Value::Unset),
        get: |c| Value::set_if(c.proxy.endpoint.is_some(), Value::Unset),
        doc: "Outbound SOCKS5 proxy URL.",
    }
    PROXY_MODE {
        path: "proxy.mode",
        env: "OUTPACE_PROXY_MODE",
        ty: Type::Enum(&["off", "on", "fallback"]),
        apply: Restart,
        flags: NONE,
        default: Fixed(Value::str("off")),
        get: |c| Value::str(c.proxy.mode.as_str()),
        doc: "When peer, tracker and catalog connections use the proxy.",
    }
    PRIVATE_PEERS {
        path: "private.peers",
        env: "OUTPACE_PRIVATE_PEERS",
        ty: Type::List("IPv4 address"),
        apply: Restart,
        flags: SECRET,
        default: Fixed(Value::Unset),
        get: |c| Value::set_if(c.peer_policy.is_private(), Value::Unset),
        doc: "Private peer mode: the only peers the engine contacts.",
    }
    PRIVATE_DESCRIPTORS {
        path: "private.descriptors",
        env: "OUTPACE_PRIVATE_DESCRIPTORS",
        ty: Type::Map,
        apply: Restart,
        flags: SECRET.with(LOCAL_ACCESS),
        default: Fixed(Value::Unset),
        get: |c| Value::set_if(!c.private_descriptors.is_empty(), Value::Unset),
        doc: "Private-mode descriptor files, by alias.",
    }
    DIAGNOSTICS_METRICS_ENABLED {
        path: "diagnostics.metrics.enabled",
        env: "OUTPACE_METRICS",
        ty: Type::Bool,
        apply: Live(Now),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.metrics),
        doc: "Serve Prometheus metrics at `/metrics`.",
    }
    DIAGNOSTICS_SEED_DEBUG {
        path: "diagnostics.seed_debug",
        env: "OUTPACE_SEED_DEBUG",
        ty: Type::Bool,
        apply: Live(New("seeding sessions")),
        flags: NONE,
        default: Fixed(Value::Bool(false)),
        get: |c| Value::Bool(c.seed_debug),
        doc: "Log seeding sessions in detail (env: set with any value).",
    }
}

/// The property a variable sets, by its name or a deprecated alias.
pub fn by_env(name: &str) -> Option<&'static Prop> {
    PROPS
        .iter()
        .copied()
        .find(|prop| prop.env == name || prop.aliases.contains(&name))
}

/// The property at a dotted path.
pub fn by_path(path: &str) -> Option<&'static Prop> {
    PROPS.iter().copied().find(|prop| prop.path == path)
}

/// Make a configuration error name the property next to each variable it mentions:
/// `OUTPACE_HLS_WINDOW_SEGMENTS must be >= 1` becomes
/// `stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS) must be >= 1`. An error that
/// mentions no registered variable (the sanitized codes such as `invalid_broadcast_options`)
/// is returned unchanged, with its type.
pub fn annotate_env_error(error: Box<dyn std::error::Error>) -> Box<dyn std::error::Error> {
    match annotate_message(&error.to_string()) {
        Some(message) => message.into(),
        None => error,
    }
}

/// [`annotate_env_error`] over a message; `None` when there is nothing to annotate.
pub(crate) fn annotate_message(message: &str) -> Option<String> {
    const PREFIX: &str = "OUTPACE_";
    let mut out = String::with_capacity(message.len() + 64);
    let mut rest = message;
    let mut changed = false;
    while let Some(at) = rest.find(PREFIX) {
        let (before, from) = rest.split_at(at);
        let name_len = from
            .bytes()
            .position(|byte| !(byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'))
            .unwrap_or(from.len());
        let name = &from[..name_len];
        out.push_str(before);
        // `<OUTPACE_DATA_DIR>/descriptors` is a placeholder for the value, not the setting.
        let prop = by_env(name).filter(|_| !before.ends_with('<'));
        let Some(prop) = prop else {
            out.push_str(name);
            rest = &from[name_len..];
            continue;
        };
        // `OUTPACE_PROXY_MODE=on` keeps its literal setting inside the parentheses.
        let mut token_len = name_len;
        if from[name_len..].starts_with('=') {
            token_len += from[name_len..]
                .find(char::is_whitespace)
                .unwrap_or(from.len() - name_len);
            while from[..token_len].ends_with([',', ';', ':', '.', ')']) {
                token_len -= 1;
            }
        }
        out.push_str(prop.path);
        out.push_str(" (");
        out.push_str(&from[..token_len]);
        out.push(')');
        rest = &from[token_len..];
        changed = true;
    }
    out.push_str(rest);
    changed.then_some(out)
}

#[cfg(test)]
mod tests;
