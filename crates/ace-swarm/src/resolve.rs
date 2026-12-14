//! Resolve a stream identifier to a downloadable [`StreamInfo`].
//!
//! Every live [`StreamInfo`] comes from a decoded `AceStreamTransport` descriptor
//! ([`stream_info_from_transport`]): the descriptor supplies the swarm infohash, geometry,
//! trackers and source pubkey. The descriptor is located by content id through the signed
//! catalog or fetched from a transport-file URL. Explicitly opted-in callers may also use
//! BEP-9 for the outpace raw-transport-hash namespace; this is not a verified derivation of
//! public catalog content ids. A bare
//! infohash carries no geometry, so it is never turned into a `StreamInfo` by guessing
//! (issue #164); callers keep descriptors they have verified in an [`InfohashIndex`].

use crate::catalog_hosts::CatalogEndpoint;
use crate::http_fetch::{self, FetchError, FetchLimits, FetchPolicy, FetchUrl, GuardedBody};
#[cfg(test)]
use crate::http_fetch::{is_private_or_loopback, is_safe_ip};
use crate::types::{StreamInfo, StreamMetadata, VodFile, VodInfo};
use ace_peer::session::PeerSession;
use ace_wire::extended::{ExtendedHandshake, OutgoingExtendedHandshake};
use ace_wire::handshake::random_peer_id;
use ace_wire::identity::Identity;
use ace_wire::infohash::{infohash_of_decoded_transport, transport_file_hash};
use ace_wire::message::PeerMessage;
use ace_wire::transport::{decode_transport, decode_transport_source, TransportSource};
use base64ct::{Base64, Encoding};
use rand::RngExt;
use sha1::{Digest, Sha1};
use std::collections::{HashMap, VecDeque};
#[cfg(test)]
use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The fixed Acestream chunk size (16 KiB) that the wire codec and every descriptor use.
pub const DEFAULT_CHUNK_LENGTH: u64 = 16_384;

/// Upper bound on a metadata-swarm peer's advertised `metadata_size` (bytes).
///
/// The `metadata_size` in a peer's extended handshake is untrusted: it drives both the BEP-9
/// request fan-out (one request per 16 KiB block) and a `vec![0u8; metadata_size]` allocation
/// before any transport descriptor is decoded. Acestream `AceStreamTransport` files are small
/// bencoded dicts (geometry + trackers + pubkey), far under this ceiling — which also matches
/// the 1 MiB limit the signed catalog path imposes on the same descriptor. Anything larger is
/// a hostile peer trying to force a large fan-out/allocation, and is rejected before the fetch.
pub const MAX_METADATA_SIZE: usize = 1_048_576;

/// Upper bound on a transport descriptor's advertised `piece_length` (bytes).
///
/// The piece length is untrusted and sizes the [`PieceReassembler`](ace_wire::reassembly)
/// per-piece buffer (`vec![0u8; piece_length]`, allocated on the first block of every
/// in-flight piece) as well as the request fan-out. Real Acestream geometry is small: 64 KiB
/// source-node pieces (`broadcast::PIECE_LENGTH`) and 512 KiB-1 MiB public live pieces. This
/// ceiling leaves generous headroom for higher-bitrate sources while bounding the allocation a
/// hostile transport can force at stream start.
pub const MAX_PIECE_LENGTH: u64 = 8 * 1_048_576;
const MAX_TITLE_BYTES: usize = 256;

/// The ext id we assign to `ut_metadata` in our `m` dict (what the peer addresses replies to).
const OUR_UT_METADATA_ID: i64 = 2;
/// How many messages to read while waiting for the peer's extended handshake.
const HANDSHAKE_READ_BUDGET: usize = 32;
const CATALOG_HOST_TIMEOUT: Duration = Duration::from_secs(4);
/// One lookup's overall budget. Hosts start [`CATALOG_HOST_STAGGER`] apart, so even eight
/// silent hosts finish well within it; it only binds when configured hosts resolve slowly.
const CATALOG_LOOKUP_DEADLINE: Duration = Duration::from_secs(16);
/// How long a lookup waits on the hosts already asked before it also asks the next one.
/// Healthy catalog hosts answer in 0.2 to 0.6 s, so a reachable first host is almost never
/// asked twice, while each silently blocked host delays the next by at most this.
const CATALOG_HOST_STAGGER: Duration = Duration::from_millis(750);
pub(crate) const CATALOG_RESPONSE_LIMIT: usize = 1024 * 1024;
pub(crate) const CATALOG_SIGNING_SECRET: &[u8] =
    b"H!+:H1NnvvX\\x0bS'(;0/A\\nR{${\\n/3%1\\x0b*[r0o>QzNGKkXT@v\\x0b3DN;gx_66L2 {`F0,\\tKm>XoG~iY(\\x0bu]6E}\\t~07&H;9qE1d?d-A7S(";

// TSService.get_key(2), the response counterpart of get_key(1) above.
// Public protocol interoperability constant, not a private server credential.
pub(crate) const CATALOG_RESPONSE_KEY: &[u8] = b"CNVU\\\\w5S/HGg\"pSzY&O\"`uGCD18\\x0cfS|h2H4eJBihWumSD7zSv;8,=z2?<\\tl6ka\\n\\x0c*O<3dzOZ|MT11]f0 Xuc| R\"$D;SsYm\\rw*..8h7d4k";

/// A validated HTTP(S) HLS origin described by a transport descriptor. It is not a swarm:
/// callers hand the URL to a player (or the opt-in managed relay) and never cache it, because
/// a signed query may expire or rotate.
#[derive(Clone, PartialEq, Eq)]
pub struct HlsOrigin {
    pub manifest_url: String,
    pub metadata: StreamMetadata,
}

impl std::fmt::Debug for HlsOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Signed origin URLs belong only in explicit playback responses.
        f.debug_struct("HlsOrigin").finish_non_exhaustive()
    }
}

#[derive(PartialEq, Eq)]
pub enum ResolveError {
    /// The descriptor is a usable HLS origin, not a live swarm.
    HlsOrigin(Box<HlsOrigin>),
    /// A recognized HLS descriptor has no usable manifest.
    Hls(&'static str),
    ProtectedContent,
    InvalidProtection,
    BadInfohash,
    Transport(&'static str),
    /// A signed catalog request/response step failed during content-id resolution.
    Catalog(&'static str),
    /// Catalog I/O failure, distinct from rejected response/authentication metadata.
    CatalogNetwork(&'static str),
    /// Every catalog host replied without a usable answer (a non-`200` status, broken framing,
    /// an oversized body). Reported like [`Self::Catalog`], but says nothing about the id, so
    /// [`Self::is_catalog_outage`] treats it as an outage.
    CatalogUnavailable(&'static str),
    /// A peer/network step failed during content-id resolution.
    Peer(&'static str),
    /// A transport-file `url=` fetch failed a safety check or the network step.
    Url(&'static str),
    /// Original guarded-client cause, retained before legacy diagnostic formatting.
    Fetch(FetchError),
    TransportTooLarge,
}

/// Structured resolution cause; never derive retry behavior from diagnostic text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolveFailureKind {
    InvalidSelector,
    InvalidDescriptor,
    SafetyRefusal,
    ProtectedContent,
    InvalidProtection,
    Network,
    RejectedMetadata,
    Cancelled,
    Unclassified,
}

impl ResolveError {
    /// Whether the catalog gave no answer about the id: unreachable, or only unusable replies.
    /// A rejected or not-found reply is not an outage.
    pub fn is_catalog_outage(&self) -> bool {
        matches!(self, Self::CatalogNetwork(_) | Self::CatalogUnavailable(_))
    }

    pub fn failure_kind(&self) -> ResolveFailureKind {
        use ResolveFailureKind as Kind;
        match self {
            Self::ProtectedContent => Kind::ProtectedContent,
            Self::InvalidProtection => Kind::InvalidProtection,
            Self::BadInfohash => Kind::InvalidSelector,
            Self::HlsOrigin(_) | Self::Hls(_) | Self::Transport(_) => Kind::InvalidDescriptor,
            Self::Catalog(_) | Self::CatalogUnavailable(_) | Self::TransportTooLarge => {
                Kind::RejectedMetadata
            }
            Self::Peer(_) | Self::CatalogNetwork(_) => Kind::Network,
            Self::Url(_) => Kind::Unclassified,
            Self::Fetch(error) => match error {
                FetchError::InvalidSourceConfig
                | FetchError::InvalidSourceUrl
                | FetchError::BadUrl
                | FetchError::UnsupportedScheme
                | FetchError::NoHost
                | FetchError::NoPort => Kind::InvalidSelector,
                FetchError::SourceAddressBlocked
                | FetchError::AddressBlocked
                | FetchError::RedirectRejected => Kind::SafetyRefusal,
                FetchError::Cancelled => Kind::Cancelled,
                FetchError::UnsupportedResponse
                | FetchError::BodyFrameTooLarge
                | FetchError::BodyTooLarge => Kind::RejectedMetadata,
                FetchError::DnsTimeout
                | FetchError::DnsFailed
                | FetchError::ClientBuildFailed
                | FetchError::ConnectTimeout
                | FetchError::ConnectFailed
                | FetchError::TlsFailed
                | FetchError::HeadersTimeout
                | FetchError::HttpStatus
                | FetchError::ResourceHttpStatus(_)
                | FetchError::BodyFailed
                | FetchError::BodyTimeout => Kind::Network,
            },
        }
    }
}

// Preserve established diagnostic/HTTP strings while retaining machine-readable causes.
impl std::fmt::Debug for ResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HlsOrigin(_) => f.write_str("HlsOrigin"),
            Self::Hls(reason) => f.debug_tuple("Hls").field(reason).finish(),
            Self::ProtectedContent => f.write_str("ProtectedContent"),
            Self::InvalidProtection => f.write_str("InvalidProtection"),
            Self::BadInfohash => f.write_str("BadInfohash"),
            Self::Transport(reason) => f.debug_tuple("Transport").field(reason).finish(),
            Self::Catalog(reason)
            | Self::CatalogNetwork(reason)
            | Self::CatalogUnavailable(reason) => f.debug_tuple("Catalog").field(reason).finish(),
            Self::Peer(reason) => f.debug_tuple("Peer").field(reason).finish(),
            Self::Url(reason) => f.debug_tuple("Url").field(reason).finish(),
            Self::Fetch(error) => f
                .debug_tuple("Url")
                .field(&transport_fetch_reason(*error))
                .finish(),
            Self::TransportTooLarge => f.debug_tuple("Url").field(&"transport too large").finish(),
        }
    }
}

fn protection_wire_error(error: ace_wire::WireError) -> ResolveError {
    match error {
        ace_wire::WireError::InvalidProtection => ResolveError::InvalidProtection,
        ace_wire::WireError::Hls(reason) => ResolveError::Hls(reason),
        _ => ResolveError::Transport("decode failed"),
    }
}

fn normalized_title(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let mut end = value.len().min(MAX_TITLE_BYTES);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    Some(value[..end].to_string())
}

/// Build a [`StreamInfo`] from raw `AceStreamTransport` file bytes (the pure half of
/// content-id resolution): official swarm infohash + geometry + trackers from the descriptor.
pub fn stream_info_from_transport(bytes: &[u8]) -> Result<StreamInfo, ResolveError> {
    if !ace_wire::infohash::is_transport_file(bytes) {
        // Inspect supported VOD formats even at a live entry point: a protection refusal
        // must not be obscured as a format failure and retried without metadata.
        let info = single_file_vod_info(bytes)?;
        info.ensure_playable()?;
        return Err(ResolveError::Transport("not a live transport"));
    }
    let d = match decode_transport_source(bytes).map_err(protection_wire_error)? {
        TransportSource::Swarm(descriptor) => *descriptor,
        TransportSource::Hls(descriptor) => {
            validate_hls_manifest_url(&descriptor.manifest_url)?;
            return Err(ResolveError::HlsOrigin(Box::new(HlsOrigin {
                manifest_url: descriptor.manifest_url,
                metadata: StreamMetadata {
                    title: descriptor.title,
                    bitrate: None,
                    categories: descriptor.categories,
                },
            })));
        }
    };
    let protection = d.protection().map_err(protection_wire_error)?;
    if d.is_multifile() {
        return Err(ResolveError::Transport(
            "multi-file descriptor is not a live stream",
        ));
    }
    validate_geometry(d.piece_length, d.chunk_length)?;
    // A valid RSA pubkey => pieces carry a modulus-length signature tail to strip *and* a key
    // to verify each piece's in-band signature against (issue #10); no parseable pubkey =>
    // treat pieces as unsigned (don't strip, nothing to verify).
    let sig_len = ace_wire::live_auth::signature_len_from_pubkey_der(&d.pubkey);
    let infohash = infohash_of_decoded_transport(&d)
        .map_err(|_| ResolveError::Transport("infohash failed"))?;
    let metadata = StreamMetadata {
        title: normalized_title(&d.name),
        bitrate: d
            .bitrate
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value > 0),
        categories: d.categories,
    };
    Ok(StreamInfo {
        protection: Some(protection),
        infohash,
        piece_length: d.piece_length,
        chunk_length: d.chunk_length,
        trackers: d.trackers,
        metadata,
        sig_len: sig_len.unwrap_or(0),
        source_pubkey: if sig_len.is_some() {
            d.pubkey
        } else {
            Vec::new()
        },
    })
}

/// Build a [`VodInfo`] from bare or original-disk-enveloped torrent metainfo, or legacy
/// `AceStreamTransport` bytes (the pure half of VOD resolution). Metainfo uses the original
/// encoded `info` bytes for identity and standard BitTorrent peer handshakes. Legacy wrapped
/// descriptors retain AceStream peer handshakes and their existing identity formula.
///
/// Metainfo may carry a multi-file `info.files` table: the result then keeps torrent-wide
/// geometry plus [`VodInfo::files`], and callers must select one file before serving bytes.
/// Errors if the descriptor is live (no `pieces`), is a legacy wrapped descriptor with a root
/// `files` key (unsupported), fails geometry validation, or lacks a single-file `length`.
pub fn vod_info_from_transport(bytes: &[u8]) -> Result<VodInfo, ResolveError> {
    if !ace_wire::infohash::is_transport_file(bytes) {
        let metainfo = if ace_wire::disk_envelope::is_disk_envelope(bytes) {
            // A recognized envelope is terminal: never retry bare or legacy decoding.
            ace_wire::disk_envelope::decode_disk_metainfo(bytes)
        } else {
            ace_wire::metainfo::decode_metainfo(bytes)
        }
        .map_err(|e| {
            if matches!(e, ace_wire::WireError::InvalidProtection) {
                ResolveError::InvalidProtection
            } else {
                ResolveError::Transport("invalid single-file metainfo")
            }
        })?;
        validate_geometry(metainfo.piece_length, DEFAULT_CHUNK_LENGTH)?;
        return Ok(VodInfo {
            protection: Some(metainfo.protection),
            infohash: metainfo.infohash,
            peer_protocol: ace_wire::handshake::HandshakeProtocol::BitTorrent,
            piece_length: metainfo.piece_length,
            chunk_length: DEFAULT_CHUNK_LENGTH,
            trackers: metainfo.trackers,
            piece_hashes: metainfo.piece_hashes,
            total_length: metainfo.total_length,
            files: metainfo.files.map(|files| {
                files
                    .iter()
                    .map(|file| VodFile {
                        offset: file.offset,
                        length: file.length,
                        padding: file.padding,
                    })
                    .collect()
            }),
        });
    }
    let d = decode_transport(bytes).map_err(protection_wire_error)?;
    let protection = d.protection().map_err(protection_wire_error)?;
    if d.is_live {
        return Err(ResolveError::Transport("not a VOD transport (no pieces)"));
    }
    if d.is_multifile() {
        return Err(ResolveError::Transport("multi-file VOD is not supported"));
    }
    validate_geometry(d.piece_length, d.chunk_length)?;
    let total_length = d
        .vod_total_length()
        .ok_or(ResolveError::Transport("VOD descriptor missing length"))?;
    if d.pieces.len() as u64 != total_length.div_ceil(d.piece_length) {
        return Err(ResolveError::Transport(
            "VOD piece count does not match length",
        ));
    }
    Ok(VodInfo {
        protection: Some(protection),
        infohash: infohash_of_decoded_transport(&d)
            .map_err(|_| ResolveError::Transport("infohash failed"))?,
        peer_protocol: ace_wire::handshake::HandshakeProtocol::AceStream,
        piece_length: d.piece_length,
        chunk_length: d.chunk_length,
        trackers: d.trackers,
        piece_hashes: d.pieces,
        total_length,
        files: None,
    })
}

/// [`vod_info_from_transport`] restricted to single-file content, for callers that report a
/// whole-content size or classification. A multi-file table keeps the error these callers
/// returned before multi-file decoding existed, so no aggregate size ever leaks out.
pub fn single_file_vod_info(bytes: &[u8]) -> Result<VodInfo, ResolveError> {
    let info = vod_info_from_transport(bytes)?;
    if info.files.is_some() {
        return Err(ResolveError::Transport("invalid single-file metainfo"));
    }
    Ok(info)
}

/// Require an ordinary, absolute HTTP(S) URL without ambiguous whitespace or userinfo.
/// By default this URL is returned to the player, not fetched by the engine. Redirecting
/// the complete manifest URL keeps relative variants, segments and signed queries relative
/// to the origin. This is not the separate Acestream HLS-over-P2P distribution protocol.
fn validate_hls_manifest_url(value: &str) -> Result<(), ResolveError> {
    if value
        .bytes()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || b == b'\\')
    {
        return Err(ResolveError::Hls("invalid HLS manifest URL"));
    }
    let url =
        reqwest::Url::parse(value).map_err(|_| ResolveError::Hls("invalid HLS manifest URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !value.starts_with(&format!("{}://", url.scheme()))
        || value
            .split_once("://")
            .is_none_or(|(_, rest)| rest.starts_with('/'))
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(ResolveError::Hls("unsupported HLS manifest URL"));
    }
    Ok(())
}

/// Classified descriptor identity, without joining its swarm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescriptorInspection {
    pub infohash: [u8; 20],
    pub is_live: bool,
    pub protection: ace_wire::protection::Protection,
    /// Only a verified single-file VOD descriptor establishes a finite size.
    pub total_length: Option<u64>,
}

/// Inspect supported descriptor identity and protection without joining its swarm.
pub fn inspect_descriptor(bytes: &[u8]) -> Result<DescriptorInspection, ResolveError> {
    if ace_wire::infohash::is_transport_file(bytes) {
        let descriptor = decode_transport(bytes).map_err(protection_wire_error)?;
        if descriptor.is_live {
            let protection = descriptor.protection().map_err(protection_wire_error)?;
            if descriptor.is_multifile() {
                return Err(ResolveError::Transport(
                    "multi-file descriptor is not a live stream",
                ));
            }
            validate_geometry(descriptor.piece_length, descriptor.chunk_length)?;
            let infohash = infohash_of_decoded_transport(&descriptor)
                .map_err(|_| ResolveError::Transport("infohash failed"))?;
            return Ok(DescriptorInspection {
                infohash,
                is_live: true,
                protection,
                total_length: None,
            });
        }
    }
    let info = single_file_vod_info(bytes)?;
    Ok(DescriptorInspection {
        infohash: info.infohash,
        is_live: false,
        protection: info.protection.expect("decoded VOD inspection"),
        total_length: Some(info.total_length),
    })
}

/// Validate untrusted transport geometry before it becomes a [`StreamInfo`].
///
/// `piece_length`/`chunk_length` come from a metadata-swarm peer's transport descriptor. The
/// wire codec addresses chunks within a piece by a `u16` index and assumes the fixed Acestream
/// chunk size, so a downloadable descriptor must satisfy:
/// - `chunk_length == DEFAULT_CHUNK_LENGTH` — the 16 KiB protocol constant the wire codec and
///   both live/broadcast paths use; any other value is rejected rather than trusted.
/// - `piece_length <= MAX_PIECE_LENGTH` — bounds the per-piece reassembly allocation.
/// - `piece_length` is an exact multiple of `chunk_length` — whole chunks per piece, so request
///   generation stays consistent with the descriptor.
/// - `piece_length / chunk_length <= u16::MAX` — the chunks-per-piece count must fit the wire
///   chunk index without truncation (see [`StreamInfo::chunks_per_piece`]).
pub fn validate_geometry(piece_length: u64, chunk_length: u64) -> Result<(), ResolveError> {
    if chunk_length != DEFAULT_CHUNK_LENGTH {
        return Err(ResolveError::Transport("unexpected chunk_length"));
    }
    if piece_length > MAX_PIECE_LENGTH {
        return Err(ResolveError::Transport("piece_length too large"));
    }
    if !piece_length.is_multiple_of(chunk_length) {
        return Err(ResolveError::Transport(
            "piece_length not a multiple of chunk_length",
        ));
    }
    if piece_length / chunk_length > u16::MAX as u64 {
        return Err(ResolveError::Transport("too many chunks per piece"));
    }
    Ok(())
}

/// Decode a 40-hex content-id/infohash into 20 bytes (the metadata-swarm handshake key).
pub fn hex20(hex: &str) -> Result<[u8; 20], ResolveError> {
    decode_hex20(hex).ok_or(ResolveError::BadInfohash)
}

/// Encode a 20-byte infohash/content-id as canonical lowercase hex.
pub fn infohash_hex(infohash: &[u8; 20]) -> String {
    hex::encode(&infohash[..])
}

/// Resolve an outpace raw-transport-hash identifier to a [`StreamInfo`] over an
/// already-connected peer, fetching `AceStreamTransport` metadata via BEP-9 `ut_metadata`.
///
/// `handshake_infohash` must be SHA-1 of the complete wrapped transport bytes. This convention
/// is used by outpace broadcasts; public catalog content ids are not known to follow it.
/// The returned `StreamInfo` carries the distinct descriptor-derived swarm infohash, geometry
/// and trackers. This low-level function does not apply the daemon's opt-in policy.
pub async fn resolve_via_peer<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    handshake_infohash: [u8; 20],
    identity: &Identity,
) -> Result<StreamInfo, ResolveError> {
    stream_info_from_transport(
        &transport_bytes_via_peer(session, handshake_infohash, identity).await?,
    )
}

/// Fetch the raw `AceStreamTransport` metadata bytes over a peer via BEP-9 `ut_metadata`. The
/// pure decode half is left to the caller ([`stream_info_from_transport`] for live,
/// [`vod_info_from_transport`] for VOD).
///
/// After the fetch, SHA-1 of the raw wrapped blob must equal `handshake_infohash`, rejecting
/// substitution in the outpace raw-hash namespace. This does not implement a general public
/// catalog content-id derivation, nor grant catalog provenance to peer-supplied trackers.
pub async fn transport_bytes_via_peer<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    handshake_infohash: [u8; 20],
    identity: &Identity,
) -> Result<Vec<u8>, ResolveError> {
    transport_bytes_via_peer_with_policy(session, handshake_infohash, identity, &Default::default())
        .await
}

/// Fetch metadata with the immutable outbound policy's advertised node fields.
/// The caller remains responsible for policy-checking the already-connected socket.
pub async fn transport_bytes_via_peer_with_policy<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    handshake_infohash: [u8; 20],
    identity: &Identity,
    policy: &crate::peer_policy::PeerPolicy,
) -> Result<Vec<u8>, ResolveError> {
    session
        .perform_handshake(handshake_infohash, random_peer_id())
        .await
        .map_err(|_| ResolveError::Peer("BT handshake failed"))?;

    let hs = OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: OUR_UT_METADATA_ID,
        mi: None,
        node: policy.node_fields(),
        peer_ip: None,
        metadata_size: None,
    };
    session
        .send_signed_extended_handshake(&hs, identity)
        .await
        .map_err(|_| ResolveError::Peer("send extended handshake failed"))?;

    let (peer_ut_id, metadata_size) = read_metadata_params(session).await?;
    let blob = session
        .fetch_metadata(peer_ut_id, OUR_UT_METADATA_ID as u8, metadata_size)
        .await
        .map_err(|_| ResolveError::Peer("ut_metadata fetch failed"))?;
    if !checked_transport_file_hash(&blob, handshake_infohash) {
        return Err(ResolveError::Peer("metadata hash mismatch"));
    }
    Ok(blob)
}

/// Resolve a content-id through the official signed transport catalog.
///
/// The catalog returns encrypted `AceStreamTransport` bytes. Response signature, request
/// nonce and checksum checks precede transport decoding for each host. The embedded shared key
/// matches engine verification but does not establish server-only authenticity; see protocol note 62.
pub async fn resolve_via_catalog(content_id: &str) -> Result<StreamInfo, ResolveError> {
    resolve_via_catalog_from(crate::catalog_hosts::current().endpoints(), content_id).await
}

async fn resolve_via_catalog_from(
    hosts: &[CatalogEndpoint],
    content_id: &str,
) -> Result<StreamInfo, ResolveError> {
    hex20(content_id)?;
    live_catalog_query(hosts, CatalogTiming::PRODUCTION, "pid", content_id, None).await
}

/// Resolve a swarm infohash using the engine's signed, padded-Base64 catalog query.
/// Authentication precedes decoding; the returned descriptor must bind the requested hash.
pub async fn resolve_infohash_via_catalog(infohash: &str) -> Result<StreamInfo, ResolveError> {
    resolve_infohash_via_catalog_from(crate::catalog_hosts::current().endpoints(), infohash).await
}

async fn resolve_infohash_via_catalog_from(
    hosts: &[CatalogEndpoint],
    infohash: &str,
) -> Result<StreamInfo, ResolveError> {
    let requested = hex20(infohash)?;
    let value = Base64::encode_string(&requested);
    live_catalog_query(
        hosts,
        CatalogTiming::PRODUCTION,
        "infohash",
        &value,
        Some(requested),
    )
    .await
}

/// Fetch the raw (encrypted) `AceStreamTransport` bytes for `content_id` from the signed
/// catalog. The first authenticated reply wins; its descriptor is decoded by the caller.
pub async fn catalog_transport_bytes(content_id: &str) -> Result<Vec<u8>, ResolveError> {
    hex20(content_id)?;
    catalog_lookup_from(
        crate::catalog_hosts::current().endpoints(),
        CatalogTiming::PRODUCTION,
        |endpoint| fetch_catalog_host(endpoint, "pid", content_id, Ok),
    )
    .await
}

async fn live_catalog_query(
    hosts: &[CatalogEndpoint],
    timing: CatalogTiming,
    parameter: &str,
    value: &str,
    requested: Option<[u8; 20]>,
) -> Result<StreamInfo, ResolveError> {
    catalog_lookup_from(hosts, timing, |endpoint| {
        fetch_catalog_host(endpoint, parameter, value, |transport| {
            let result = match requested {
                Some(hash) => catalog_infohash_info(&transport, hash),
                None => stream_info_from_transport(&transport),
            };
            // Retry an unusable descriptor or an identity mismatch. Other outcomes are
            // decisive, including HLS, protection errors and matching protected descriptors.
            match result {
                Err(error @ (ResolveError::Transport(_) | ResolveError::Catalog(_))) => {
                    Err(CatalogHostFailure::Rejected(error))
                }
                result => Ok(result),
            }
        })
    })
    .await?
}

/// Per-host, stagger and overall time limits for one catalog lookup.
#[derive(Clone, Copy)]
struct CatalogTiming {
    host: Duration,
    stagger: Duration,
    overall: Duration,
}

impl CatalogTiming {
    const PRODUCTION: Self = Self {
        host: CATALOG_HOST_TIMEOUT,
        stagger: CATALOG_HOST_STAGGER,
        overall: CATALOG_LOOKUP_DEADLINE,
    };
}

/// Why one catalog host gave no acceptable result.
#[derive(Debug)]
enum CatalogHostFailure {
    /// No usable reply: unreachable, timed out, or an HTTP reply that is not a readable `200`
    /// (a wrong status, broken framing, an oversized body). It says nothing about the id.
    Unavailable(ResolveError),
    /// The host replied and the reply was rejected: its verdict on this request.
    Rejected(ResolveError),
}

#[cfg(test)]
impl CatalogHostFailure {
    fn into_error(self) -> ResolveError {
        match self {
            Self::Unavailable(error) | Self::Rejected(error) => error,
        }
    }
}

/// Report an authenticated descriptor error first: it supersedes saved content-ID metadata
/// and ends resolution. Other rejections outrank outages, where a network failure takes
/// precedence over an unusable HTTP reply (#526).
fn catalog_lookup_error(failures: Vec<CatalogHostFailure>) -> ResolveError {
    let mut invalid_descriptor = None;
    let mut rejected = None;
    let mut network = None;
    let mut unavailable = None;
    for failure in failures {
        match failure {
            CatalogHostFailure::Rejected(error @ ResolveError::Transport(_)) => {
                invalid_descriptor.get_or_insert(error);
            }
            CatalogHostFailure::Rejected(error) => rejected = Some(error),
            CatalogHostFailure::Unavailable(error @ ResolveError::CatalogNetwork(_)) => {
                network.get_or_insert(error);
            }
            CatalogHostFailure::Unavailable(ResolveError::Catalog(reason)) => {
                unavailable = Some(ResolveError::CatalogUnavailable(reason));
            }
            CatalogHostFailure::Unavailable(error) => unavailable = Some(error),
        }
    }
    invalid_descriptor
        .or(rejected)
        .or(network)
        .or(unavailable)
        .unwrap_or(ResolveError::CatalogNetwork("catalog request failed"))
}

async fn catalog_lookup_from<'h, T, F, Fut>(
    hosts: &'h [CatalogEndpoint],
    timing: CatalogTiming,
    fetch: F,
) -> Result<T, ResolveError>
where
    F: Fn(&'h CatalogEndpoint) -> Fut,
    Fut: std::future::Future<Output = Result<T, CatalogHostFailure>>,
{
    let failures = match catalog_host_attempts(hosts, timing, fetch).await {
        Ok(result) => return Ok(result),
        Err(failures) => failures,
    };
    // One line per failed lookup names each host's cause. Hosts are the built-in constants or
    // validated operator configuration and causes are static strings; the requested id is
    // never logged. Hosts past the overall deadline are named as skipped.
    let mut summary = hosts
        .iter()
        .zip(&failures)
        .map(|(endpoint, failure)| format!("{endpoint}={failure:?}"))
        .collect::<Vec<_>>()
        .join(" ");
    let skipped = hosts.len() - failures.len();
    if skipped > 0 {
        summary.push_str(&format!(" ({skipped} skipped: lookup deadline)"));
    }
    crate::alog!("[catalog] lookup failed on every host: {summary}");
    Err(catalog_lookup_error(failures))
}

/// Ask the catalog hosts in order, starting each [`CatalogTiming::stagger`] after the one
/// before it, or at once when an earlier attempt fails. Earlier attempts keep running, so at
/// most one attempt per host is in flight. The first accepted result wins and drops the
/// rest. If every attempt fails, return the failures in host order, including timeouts for
/// those still in flight at the deadline. Hosts never asked are left out.
async fn catalog_host_attempts<'h, T, F, Fut>(
    hosts: &'h [CatalogEndpoint],
    timing: CatalogTiming,
    fetch: F,
) -> Result<T, Vec<CatalogHostFailure>>
where
    F: Fn(&'h CatalogEndpoint) -> Fut,
    Fut: std::future::Future<Output = Result<T, CatalogHostFailure>>,
{
    use std::future::Future;
    use std::pin::Pin;
    use std::task::Poll;
    type Attempt<Fut> = Pin<Box<tokio::time::Timeout<Fut>>>;

    let started = tokio::time::Instant::now();
    let deadline = started + timing.overall;
    // Indexed like `hosts`: the attempt in flight, then its failure once it ends.
    let mut attempts: Vec<Option<Attempt<Fut>>> = Vec::with_capacity(hosts.len());
    let mut failures: Vec<Option<CatalogHostFailure>> = Vec::with_capacity(hosts.len());
    let mut in_flight = 0usize;
    // When the next host may start without waiting for an attempt to end.
    let mut next_start = started;
    let stagger = tokio::time::sleep_until(started);
    tokio::pin!(stagger);
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let next = attempts.len();
        if next < hosts.len() && (in_flight == 0 || now >= next_start) {
            attempts.push(Some(Box::pin(tokio::time::timeout_at(
                deadline.min(now + timing.host),
                fetch(&hosts[next]),
            ))));
            failures.push(None);
            in_flight += 1;
            next_start = now + timing.stagger;
            if next + 1 < hosts.len() {
                stagger.as_mut().reset(next_start);
            }
            continue;
        }
        if in_flight == 0 {
            break;
        }
        let more = next < hosts.len();
        let ended = std::future::poll_fn(|cx| {
            for (index, slot) in attempts.iter_mut().enumerate() {
                if let Some(attempt) = slot {
                    if let Poll::Ready(result) = attempt.as_mut().poll(cx) {
                        *slot = None;
                        return Poll::Ready(Some((index, result)));
                    }
                }
            }
            if more && stagger.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await;
        let Some((index, result)) = ended else {
            continue;
        };
        in_flight -= 1;
        failures[index] = Some(match result {
            Ok(Ok(result)) => return Ok(result),
            Ok(Err(failure)) => failure,
            Err(_elapsed) => catalog_timeout(),
        });
        // A failed host frees its turn: ask the next one now rather than after the stagger.
        next_start = tokio::time::Instant::now();
    }
    // Hosts still in flight at the deadline timed out.
    Err(failures
        .into_iter()
        .map(|failure| failure.unwrap_or_else(catalog_timeout))
        .collect())
}

fn catalog_timeout() -> CatalogHostFailure {
    CatalogHostFailure::Unavailable(ResolveError::CatalogNetwork("catalog timeout"))
}

#[cfg(test)]
async fn fetch_catalog_transport(
    host: &str,
    port: u16,
    content_id: &str,
) -> Result<Vec<u8>, ResolveError> {
    fetch_catalog_transport_query(host, port, "pid", content_id).await
}

#[cfg(test)]
async fn fetch_catalog_transport_query(
    host: &str,
    port: u16,
    parameter: &str,
    value: &str,
) -> Result<Vec<u8>, ResolveError> {
    let endpoint = CatalogEndpoint::Ip(SocketAddr::new(host.parse().unwrap(), port));
    fetch_catalog_host(&endpoint, parameter, value, Ok)
        .await
        .map_err(CatalogHostFailure::into_error)
}

async fn fetch_catalog_host<T>(
    endpoint: &CatalogEndpoint,
    parameter: &str,
    value: &str,
    accept: impl FnOnce(Vec<u8>) -> Result<T, CatalogHostFailure>,
) -> Result<T, CatalogHostFailure> {
    use CatalogHostFailure::{Rejected, Unavailable};
    let request_random = {
        let mut rng = rand::rng();
        rng.random_range(1..=i64::MAX as u64)
    };
    let (version_name, version_code) = crate::engine_profile::version();
    let platform = crate::engine_profile::platform_name();
    let signature = catalog_query_signature(
        CatalogClient {
            version_name,
            version_code,
            platform,
        },
        parameter,
        value,
        request_random,
    );
    // Sign raw values, then form-encode them. In particular a Base64 '+' must not
    // become a space when the server decodes the query.
    let mut url = reqwest::Url::parse("http://catalog.example.invalid/gettorrent")
        .expect("constant catalog URL");
    url.query_pairs_mut()
        .append_pair("_n", version_name)
        .append_pair("_p", platform)
        .append_pair("_r", &request_random.to_string())
        .append_pair("_v", &version_code.to_string())
        .append_pair(parameter, value)
        .append_pair("_s", &signature);
    let path = format!("{}?{}", url.path(), url.query().expect("catalog query"));
    // `host:port`, with an IPv6 literal in brackets.
    let authority = endpoint.to_string();
    let request = catalog_request_head(crate::engine_profile::identity(), &path, &authority);

    let mut stream = crate::proxy::connect_catalog(endpoint)
        .await
        .map_err(|_| Unavailable(ResolveError::CatalogNetwork("catalog connect failed")))?;
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|_| Unavailable(ResolveError::CatalogNetwork("catalog write failed")))?;

    let mut response = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = stream
            .read(&mut buf)
            .await
            .map_err(|_| Unavailable(ResolveError::CatalogNetwork("catalog read failed")))?;
        if n == 0 {
            break;
        }
        if response.len() + n > CATALOG_RESPONSE_LIMIT {
            return Err(Unavailable(ResolveError::Catalog(
                "catalog response too large",
            )));
        }
        response.extend_from_slice(&buf[..n]);
    }

    drop(stream);
    let transport = {
        // HTTP framing and status say whether the host could answer, not what it answered.
        let body = http_response_body(&response).map_err(Unavailable)?;
        catalog_response_transport(&body, request_random).map_err(Rejected)?
    };
    drop(response);
    accept(transport)
}

/// The catalog lookup request head. It sends the shared User-Agent; camouflage also keeps
/// the engine's header order.
fn catalog_request_head(
    identity: Option<&crate::engine_profile::EngineIdentity>,
    path: &str,
    authority: &str,
) -> String {
    let user_agent = crate::user_agent::for_identity(identity);
    match identity {
        Some(_) => crate::engine_profile::engine_request_head(path, authority, user_agent),
        None => format!(
            "GET {path} HTTP/1.1\r\nHost: {authority}\r\nUser-Agent: {user_agent}\r\nAccept: */*\r\nConnection: close\r\n\r\n"
        ),
    }
}

fn catalog_infohash_info(bytes: &[u8], requested: [u8; 20]) -> Result<StreamInfo, ResolveError> {
    let info = stream_info_from_transport(bytes)?;
    if info.infohash != requested {
        return Err(ResolveError::Catalog("catalog infohash mismatch"));
    }
    Ok(info)
}

/// The client version and platform a catalog request claims and signs.
#[derive(Clone, Copy)]
struct CatalogClient<'a> {
    version_name: &'a str,
    version_code: i64,
    platform: &'a str,
}

#[cfg(test)]
const DEFAULT_CATALOG_CLIENT: CatalogClient<'static> = CatalogClient {
    version_name: "3.2.11",
    version_code: 3021100,
    platform: "linux",
};

#[cfg(test)]
fn catalog_signature(content_id: &str, request_random: u64) -> String {
    catalog_query_signature(DEFAULT_CATALOG_CLIENT, "pid", content_id, request_random)
}

fn catalog_query_signature(
    client: CatalogClient<'_>,
    parameter: &str,
    value: &str,
    request_random: u64,
) -> String {
    let mut hasher = Sha1::new();
    let CatalogClient {
        version_name,
        version_code,
        platform,
    } = client;
    let signed = format!(
        "_n={version_name}#_p={platform}#_r={request_random}#_v={version_code}#{parameter}={value}"
    );
    hasher.update(signed.as_bytes());
    hasher.update(CATALOG_SIGNING_SECRET);
    hex::encode(hasher.finalize())
}

fn catalog_response_transport(body: &[u8], request_random: u64) -> Result<Vec<u8>, ResolveError> {
    let xml = catalog_response_text(body)?;
    let document = authenticated_catalog_document(xml, request_random)?;
    let root = document.root_element();
    let field = |tag| catalog_field(root, tag)?.ok_or(ResolveError::Catalog("missing catalog tag"));
    let torrent = field("torrent")?.trim();
    let checksum = field("checksum")?.trim();
    let expected = decode_hex20(checksum).ok_or(ResolveError::Catalog("bad checksum"))?;
    let transport = Base64::decode_vec(torrent)
        .map_err(|_| ResolveError::Catalog("bad catalog torrent base64"))?;

    if !checked_transport_file_hash(&transport, expected) {
        return Err(ResolveError::Catalog("checksum mismatch"));
    }
    Ok(transport)
}

/// A catalog response body as text, within the response size bound.
pub(crate) fn catalog_response_text(body: &[u8]) -> Result<&str, ResolveError> {
    if body.len() > CATALOG_RESPONSE_LIMIT {
        return Err(ResolveError::Catalog("catalog response too large"));
    }
    std::str::from_utf8(body).map_err(|_| ResolveError::Catalog("bad catalog utf-8"))
}

/// The text of the single `tag` child of a catalog response root, `None` when absent.
/// Duplicate or nested elements are ambiguous and rejected.
pub(crate) fn catalog_field<'a>(
    root: roxmltree::Node<'a, 'a>,
    tag: &str,
) -> Result<Option<&'a str>, ResolveError> {
    let mut elements = root.children().filter(|child| child.has_tag_name(tag));
    let Some(element) = elements.next() else {
        return Ok(None);
    };
    if elements.next().is_some() || element.children().any(|child| child.is_element()) {
        return Err(ResolveError::Catalog("ambiguous catalog tag"));
    }
    element
        .text()
        .map(Some)
        .ok_or(ResolveError::Catalog("empty catalog tag"))
}

/// Parse a catalog response and authenticate it as the engine does (note 62): a `response`
/// root whose `sig` signs the exact text, and whose `r` echoes this request's nonce.
pub(crate) fn authenticated_catalog_document(
    xml: &str,
    request_random: u64,
) -> Result<roxmltree::Document<'_>, ResolveError> {
    // Parse the whole document: substring searches can mistake comments, nested elements,
    // duplicate attributes or a second root for the response being authenticated.
    let document = roxmltree::Document::parse_with_options(
        xml,
        roxmltree::ParsingOptions {
            allow_dtd: false,
            nodes_limit: 4096,
            ..Default::default()
        },
    )
    .map_err(|_| ResolveError::Catalog("bad catalog xml"))?;
    let root = document.root_element();
    if !root.has_tag_name("response") {
        return Err(ResolveError::Catalog("bad catalog response root"));
    }
    let signature = root
        .attribute_node("sig")
        .ok_or(ResolveError::Catalog("missing catalog signature"))?;
    let expected_signature = signature.value();
    if expected_signature.len() != 40
        || !expected_signature
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(ResolveError::Catalog("bad catalog signature"));
    }
    // The engine signs the original response text, removing the literal ` sig="..."`.
    // Never reserialize XML or normalize whitespace: those bytes are signed too.
    let attribute = format!(" sig=\"{expected_signature}\"");
    let range = signature.range();
    if range.start == 0 || xml.get(range.start - 1..range.end) != Some(attribute.as_str()) {
        return Err(ResolveError::Catalog("bad catalog signature attribute"));
    }
    let unsigned = xml.replace(&attribute, "");
    let mut hasher = Sha1::new();
    hasher.update(unsigned.as_bytes());
    hasher.update(CATALOG_RESPONSE_KEY);
    if hex::encode(hasher.finalize()) != expected_signature {
        return Err(ResolveError::Catalog("catalog signature mismatch"));
    }
    let response_random = root
        .attribute("r")
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or(ResolveError::Catalog("bad catalog random"))?;
    if response_random != request_random {
        return Err(ResolveError::Catalog("catalog random mismatch"));
    }
    Ok(document)
}

pub(crate) fn http_response_body(response: &[u8]) -> Result<Vec<u8>, ResolveError> {
    let header_end = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or(ResolveError::Catalog("bad catalog http response"))?;
    let headers = std::str::from_utf8(&response[..header_end])
        .map_err(|_| ResolveError::Catalog("bad catalog http headers"))?;
    let mut lines = headers.split("\r\n");
    let status = lines
        .next()
        .ok_or(ResolveError::Catalog("missing catalog http status"))?;
    if !status.starts_with("HTTP/") || !status.contains(" 200 ") {
        return Err(ResolveError::Catalog("catalog http status"));
    }
    let (mut chunked, mut gzip) = (false, false);
    for line in lines {
        let lower = line.to_ascii_lowercase();
        chunked |= lower.starts_with("transfer-encoding:") && lower.contains("chunked");
        gzip |= lower.starts_with("content-encoding:") && lower.contains("gzip");
    }
    let body = &response[header_end + 4..];
    let body = if chunked {
        decode_chunked_body(body)?
    } else {
        body.to_vec()
    };
    if gzip {
        gunzip_bounded(&body)
    } else {
        Ok(body)
    }
}

/// Inflate a gzip body (sent when we advertise `Accept-Encoding: gzip` like the engine),
/// refusing anything that expands past the catalog response limit.
fn gunzip_bounded(body: &[u8]) -> Result<Vec<u8>, ResolveError> {
    use std::io::Read;
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(body)
        .take(CATALOG_RESPONSE_LIMIT as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|_| ResolveError::Catalog("bad catalog gzip body"))?;
    if out.len() > CATALOG_RESPONSE_LIMIT {
        return Err(ResolveError::Catalog("catalog response too large"));
    }
    Ok(out)
}

fn decode_chunked_body(mut body: &[u8]) -> Result<Vec<u8>, ResolveError> {
    let mut out = Vec::new();
    loop {
        let line_end = find_crlf(body).ok_or(ResolveError::Catalog("bad chunk size"))?;
        let size_line = std::str::from_utf8(&body[..line_end])
            .map_err(|_| ResolveError::Catalog("bad chunk size"))?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        // `from_str_radix` alone would accept a sign (`+3`), so check the digits first.
        if !size_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ResolveError::Catalog("bad chunk size"));
        }
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| ResolveError::Catalog("bad chunk size"))?;
        body = &body[line_end + 2..];

        if size == 0 {
            return Ok(out);
        }
        if body.len() < size + 2 {
            return Err(ResolveError::Catalog("truncated chunk"));
        }
        out.extend_from_slice(&body[..size]);
        if &body[size..size + 2] != b"\r\n" {
            return Err(ResolveError::Catalog("bad chunk terminator"));
        }
        body = &body[size + 2..];
    }
}

fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|w| w == b"\r\n")
}

/// Read messages until the peer's extended handshake arrives; extract its `ut_metadata` ext id
/// and advertised `metadata_size`.
async fn read_metadata_params<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
) -> Result<(u8, usize), ResolveError> {
    for _ in 0..HANDSHAKE_READ_BUDGET {
        let msg = session
            .read_message()
            .await
            .map_err(|_| ResolveError::Peer("closed before extended handshake"))?;
        if let PeerMessage::Extended { ext_id: 0, payload } = msg {
            let eh = ExtendedHandshake::parse(&payload)
                .map_err(|_| ResolveError::Peer("bad extended handshake"))?;
            let ut_id = eh
                .ut_metadata_id()
                .ok_or(ResolveError::Peer("peer has no ut_metadata"))?;
            let size = eh
                .metadata_size()
                .ok_or(ResolveError::Peer("peer sent no metadata_size"))?;
            // 0 in an `m` dict means the extension is disabled.
            if !(1..=255).contains(&ut_id) {
                return Err(ResolveError::Peer("invalid ut_metadata params"));
            }
            return Ok((ut_id as u8, checked_metadata_size(size)?));
        }
    }
    Err(ResolveError::Peer("no extended handshake"))
}

/// Validate a peer-advertised `metadata_size` before it drives a BEP-9 fetch/allocation.
///
/// Rejects non-positive sizes and anything above [`MAX_METADATA_SIZE`] (a hostile peer trying
/// to force a large request fan-out / allocation before any descriptor is decoded).
fn checked_metadata_size(size: i64) -> Result<usize, ResolveError> {
    if size <= 0 || size > MAX_METADATA_SIZE as i64 {
        return Err(ResolveError::Peer("invalid ut_metadata params"));
    }
    Ok(size as usize)
}

/// Whether `blob` is the transport file identified by `expected` (SHA-1 of the raw bytes).
///
/// Catalog checksums identify the raw transport bytes, not necessarily the requested content
/// id. BEP-9 callers deliberately opt into the outpace raw-hash namespace (protocol note 63).
fn checked_transport_file_hash(blob: &[u8], expected: [u8; 20]) -> bool {
    transport_file_hash(blob) == expected
}

/// A small TTL cache of resolved `content-id → StreamInfo` so repeated `open()`s of the same
/// stream don't re-fetch metadata.
pub struct ResolveCache {
    entries: Mutex<HashMap<String, (StreamInfo, Instant)>>,
    ttl: Duration,
}

impl ResolveCache {
    pub fn new(ttl: Duration) -> Self {
        ResolveCache {
            entries: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    /// Return a cached, unexpired `StreamInfo` for `key`, if any.
    pub fn get(&self, key: &str) -> Option<StreamInfo> {
        let map = self.entries.lock().unwrap();
        map.get(key)
            .and_then(|(info, at)| (at.elapsed() < self.ttl).then(|| info.clone()))
    }

    /// Store `info` under `key` with the current time.
    pub fn put(&self, key: &str, info: StreamInfo) {
        self.entries
            .lock()
            .unwrap()
            .insert(key.to_string(), (info, Instant::now()));
    }
}

/// Verified live descriptors keyed by their swarm infohash (issue #164).
///
/// Deliberately separate from [`ResolveCache`], which is keyed by the content-id *string*:
/// content ids and infohashes share the 40-hex space, so a shared map could hand one kind of
/// id's entry to a lookup of the other. Every entry here is keyed by its own `info.infohash`,
/// which [`stream_info_from_transport`] computed from the same descriptor that supplied the
/// geometry and pubkey. The swarm infohash commits to `piece_length`, `chunk_length` and
/// `pubkey` (see [`infohash_of_decoded_transport`]), so an entry can neither pair an infohash with
/// another stream's geometry nor go stale. Entries therefore carry no TTL; the index is bounded
/// by evicting the least recently stored entry once `capacity` is reached.
pub struct InfohashIndex {
    entries: Mutex<VecDeque<StreamInfo>>,
    capacity: usize,
}

impl InfohashIndex {
    /// An empty index holding at most `capacity` descriptors (at least one).
    pub fn new(capacity: usize) -> Self {
        InfohashIndex {
            entries: Mutex::new(VecDeque::new()),
            capacity: capacity.max(1),
        }
    }

    /// Record a verified descriptor under `info.infohash`, replacing any previous entry for that
    /// infohash and evicting the least recently stored entry when full.
    pub fn put(&self, info: StreamInfo) {
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|e| e.infohash != info.infohash);
        if entries.len() >= self.capacity {
            entries.pop_front();
        }
        entries.push_back(info);
    }

    /// The verified descriptor stored for `infohash`, if any.
    pub fn get(&self, infohash: &[u8; 20]) -> Option<StreamInfo> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .find(|e| &e.infohash == infohash)
            .cloned()
    }
}

fn decode_hex20(hex: &str) -> Option<[u8; 20]> {
    // Hex digits first: byte-offset slicing below would panic inside a multi-byte character
    // (callers pass text from catalog replies), and `from_str_radix` alone would accept a
    // sign (`+f`).
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 20];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// The process-wide opt-in to fetch transport files from non-global (private/LAN/loopback)
/// hosts. Off until the engine installs `discovery.transport_allow_non_global`
/// (`OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT=1`), so the SSRF guard stays closed for normal use.
/// Intended for controlled self-hosted or test swarms on a private network, and mirrors
/// [`crate::discover::TrackerPolicy`].
static TRANSPORT_ALLOW_NON_GLOBAL: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Set the process-wide transport-fetch opt-in. Takes effect at the next transport fetch.
pub fn set_transport_allow_non_global(allow: bool) {
    TRANSPORT_ALLOW_NON_GLOBAL.store(allow, std::sync::atomic::Ordering::Relaxed);
}

/// Whether the process allows transport-file fetches from non-global hosts now.
pub fn allow_non_global_transport() -> bool {
    TRANSPORT_ALLOW_NON_GLOBAL.load(std::sync::atomic::Ordering::Relaxed)
}

// Retain the existing inline policy tests without duplicating the shared classifier.
#[cfg(test)]
async fn resolve_safe_addr(host: &str, port: u16) -> Result<SocketAddr, ResolveError> {
    let (_cancel_tx, cancel) = tokio::sync::watch::channel(false);
    http_fetch::resolve_addr(
        host,
        port,
        FetchPolicy {
            allow_non_global: allow_non_global_transport(),
        },
        cancel,
    )
    .await
    .map_err(transport_fetch_error)
}

/// Upper bound on a fetched transport-file body (bytes). Matches the descriptor ceilings the
/// catalog path and `MAX_METADATA_SIZE` already impose on the same `AceStreamTransport` dict.
pub const MAX_TRANSPORT_FILE: u64 = 1_048_576;

const TRANSPORT_URL_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TRANSPORT_URL_TOTAL_TIMEOUT: Duration = Duration::from_secs(15);

/// Retain the existing local transport tests while using the shared connector.
#[cfg(test)]
async fn fetch_transport_from(
    url: &str,
    _host: &str,
    addr: SocketAddr,
) -> Result<StreamInfo, ResolveError> {
    let parsed = FetchUrl::parse_transport(url).map_err(transport_fetch_error)?;
    let (_cancel_tx, cancel) = tokio::sync::watch::channel(false);
    let hooks = http_fetch::test_support::TestHooks::new().with_dns_answers(vec![addr]);
    let body = http_fetch::test_support::open_with(
        &parsed,
        FetchPolicy {
            allow_non_global: true,
        },
        transport_fetch_limits(),
        cancel,
        hooks,
    )
    .await
    .map_err(transport_fetch_error)?;
    let bytes = collect_transport(body).await?;
    stream_info_from_transport(&bytes)
}

fn transport_fetch_limits() -> FetchLimits {
    FetchLimits {
        connect_timeout: TRANSPORT_URL_CONNECT_TIMEOUT,
        headers_timeout: TRANSPORT_URL_TOTAL_TIMEOUT,
        source_response: false,
    }
}

fn transport_fetch_error(error: FetchError) -> ResolveError {
    ResolveError::Fetch(error)
}

fn transport_fetch_reason(error: FetchError) -> &'static str {
    match error {
        FetchError::BadUrl | FetchError::InvalidSourceUrl => "bad url",
        FetchError::UnsupportedScheme => "unsupported scheme",
        FetchError::NoHost => "no host",
        FetchError::NoPort => "no port",
        FetchError::AddressBlocked | FetchError::SourceAddressBlocked => "blocked address",
        FetchError::DnsFailed | FetchError::DnsTimeout => "dns failed",
        FetchError::ClientBuildFailed => "client build failed",
        FetchError::HttpStatus | FetchError::RedirectRejected => "http status",
        _ => "fetch failed",
    }
}

async fn collect_transport(mut response: GuardedBody) -> Result<Vec<u8>, ResolveError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.next_chunk().await.map_err(transport_fetch_error)? {
        if body.len() as u64 + chunk.len() as u64 > MAX_TRANSPORT_FILE {
            return Err(ResolveError::TransportTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Resolve a transport-file `url=` input into a [`StreamInfo`]: require an http/https scheme, run
/// the SSRF guard on the host, then fetch and decode through the shared guarded client.
/// Every failure path is fail-closed.
pub async fn stream_info_from_transport_url(url: &str) -> Result<StreamInfo, ResolveError> {
    stream_info_from_transport(&transport_bytes_from_url(url).await?)
}

/// Fetch raw `AceStreamTransport` bytes from an `http(s)` transport-file URL, applying the same
/// SSRF guard and size cap as [`stream_info_from_transport_url`]. The pure decode half is left
/// to the caller ([`vod_info_from_transport`] for VOD).
pub async fn transport_bytes_from_url(url: &str) -> Result<Vec<u8>, ResolveError> {
    let parsed = FetchUrl::parse_transport(url).map_err(transport_fetch_error)?;
    let policy = FetchPolicy {
        allow_non_global: allow_non_global_transport(),
    };
    let (_cancel_tx, cancel) = tokio::sync::watch::channel(false);
    // Shared transport mode retains the finite request/body budget after DNS;
    // source-only status/header/frame restrictions do not apply here.
    let response = http_fetch::open(&parsed, policy, transport_fetch_limits(), cancel)
        .await
        .map_err(transport_fetch_error)?;
    collect_transport(response).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cbc::cipher::{block_padding::Pkcs7, BlockModeEncrypt, KeyIvInit};

    #[test]
    fn catalog_request_head_sends_the_shared_user_agent() {
        use crate::engine_profile::{default_user_agent, EngineIdentity, Platform};
        let plain = catalog_request_head(None, "/gettorrent?id=x", "203.0.113.1:80");
        assert!(plain.starts_with("GET /gettorrent?id=x HTTP/1.1\r\nHost: 203.0.113.1:80\r\n"));
        assert!(
            plain.contains(&format!(
                "\r\nUser-Agent: {}\r\n",
                crate::user_agent::OUTPACE
            )),
            "{plain}"
        );
        let identity = EngineIdentity::new(
            ("3.2.11".into(), 3_021_100),
            Platform::Linux,
            [0; 20],
            [0; 20],
            default_user_agent(Platform::Linux, "3.2.11"),
        );
        let camouflaged =
            catalog_request_head(Some(&identity), "/gettorrent?id=x", "203.0.113.1:80");
        assert!(
            camouflaged.contains(&format!("\r\nUser-Agent: {}\r\n", identity.user_agent)),
            "{camouflaged}"
        );
    }

    fn vod_transport(pieces_bytes: usize, length: Option<i64>, multifile: bool) -> Vec<u8> {
        use ace_wire::bencode::Bencode;
        use std::collections::BTreeMap;
        let mut d = BTreeMap::new();
        d.insert(b"name".to_vec(), Bencode::Bytes(b"movie".to_vec()));
        // Fields the infohash formula requires (name/authmethod/pubkey/piece_length/
        // chunk_length/bitrate — see infohash_of_descriptor).
        d.insert(b"authmethod".to_vec(), Bencode::Bytes(b"None".to_vec()));
        d.insert(b"pubkey".to_vec(), Bencode::Bytes(vec![]));
        d.insert(b"bitrate".to_vec(), Bencode::Int(100000));
        d.insert(b"piece_length".to_vec(), Bencode::Int(131072));
        d.insert(b"chunk_length".to_vec(), Bencode::Int(16384));
        if let Some(len) = length {
            d.insert(b"length".to_vec(), Bencode::Int(len));
        }
        if pieces_bytes > 0 {
            d.insert(b"pieces".to_vec(), Bencode::Bytes(vec![7u8; pieces_bytes]));
        }
        if multifile {
            d.insert(b"files".to_vec(), Bencode::List(vec![]));
        }
        ace_wire::transport::encode_transport(&Bencode::Dict(d))
    }

    fn vod_transport_with_provider_selectors() -> Vec<u8> {
        use ace_wire::bencode::Bencode;

        let transport = vod_transport(60, Some(300000), false);
        let mut descriptor = ace_wire::transport::decode_transport(&transport)
            .expect("existing synthetic VOD fixture decodes")
            .raw;
        let Bencode::Dict(fields) = &mut descriptor else {
            unreachable!("decoded transport descriptor is a dictionary");
        };
        fields.insert(
            b"provider_key".to_vec(),
            Bencode::Bytes(b"synthetic-provider-key".to_vec()),
        );
        fields.insert(
            b"provider_sid".to_vec(),
            Bencode::Bytes(b"synthetic-provider-session".to_vec()),
        );
        ace_wire::transport::encode_transport(&descriptor)
    }

    fn independent_six_field_hash(descriptor: &ace_wire::bencode::Bencode) -> [u8; 20] {
        use ace_wire::bencode::Bencode;

        let pairs: Vec<Bencode> = [
            b"name".as_slice(),
            b"authmethod".as_slice(),
            b"pubkey".as_slice(),
            b"piece_length".as_slice(),
            b"chunk_length".as_slice(),
            b"bitrate".as_slice(),
        ]
        .iter()
        .map(|key| {
            Bencode::List(vec![
                Bencode::Bytes(key.to_vec()),
                descriptor
                    .get(key)
                    .expect("synthetic VOD has each legacy field")
                    .clone(),
            ])
        })
        .collect();
        Sha1::digest(Bencode::List(pairs).encode()).into()
    }

    fn synthetic_live_transport_with_provider_selectors() -> (Vec<u8>, ace_wire::bencode::Bencode) {
        use ace_wire::bencode::Bencode;

        let original = include_bytes!("../../../tests/vectors/transport/synthetic-live-512k.bin");
        let mut descriptor = ace_wire::transport::decode_transport(original)
            .expect("accepted synthetic live fixture decodes")
            .raw;
        let Bencode::Dict(fields) = &mut descriptor else {
            unreachable!("decoded transport descriptor is a dictionary");
        };
        fields.insert(
            b"provider_key".to_vec(),
            Bencode::Bytes(b"synthetic-provider-key".to_vec()),
        );
        fields.insert(
            b"provider_sid".to_vec(),
            Bencode::Bytes(b"synthetic-provider-session".to_vec()),
        );
        let wrapped = ace_wire::transport::encode_transport(&descriptor);
        (wrapped, descriptor)
    }

    fn independent_live_selector_hash(descriptor: &ace_wire::bencode::Bencode) -> [u8; 20] {
        use ace_wire::bencode::Bencode;

        let pairs: Vec<Bencode> = [
            b"name".as_slice(),
            b"authmethod".as_slice(),
            b"pubkey".as_slice(),
            b"piece_length".as_slice(),
            b"chunk_length".as_slice(),
            b"bitrate".as_slice(),
            b"premium".as_slice(),
            b"commerce".as_slice(),
            b"provider_key".as_slice(),
            b"provider_sid".as_slice(),
            b"access".as_slice(),
            b"sharing".as_slice(),
            b"private".as_slice(),
            b"tns".as_slice(),
            b"license".as_slice(),
        ]
        .iter()
        .filter_map(|key| {
            descriptor
                .get(key)
                .map(|value| Bencode::List(vec![Bencode::Bytes(key.to_vec()), value.clone()]))
        })
        .collect();
        Sha1::digest(Bencode::List(pairs).encode()).into()
    }

    #[test]
    fn vod_info_from_single_file_transport() {
        let tf = vod_transport(60, Some(300000), false); // 3 pieces, single-file
        let info = vod_info_from_transport(&tf).unwrap();
        assert_eq!(info.piece_hashes.len(), 3);
        assert_eq!(info.total_length, 300000);
        assert_eq!(info.piece_size(2), 300000 - 2 * 131072);
    }

    #[test]
    fn wrapped_vod_resolution_keeps_legacy_hash_with_provider_selectors() {
        let transport = vod_transport_with_provider_selectors();
        let decoded = ace_wire::transport::decode_transport(&transport).unwrap();
        assert!(
            !decoded.is_live,
            "synthetic descriptor must take the VOD path"
        );
        assert_eq!(
            decoded.pieces.len(),
            3,
            "synthetic VOD has valid piece hashes"
        );

        let expected = independent_six_field_hash(&decoded.raw);
        assert_eq!(
            vod_info_from_transport(&transport).unwrap().infohash,
            expected,
            "VOD resolver must preserve the legacy six-field identity"
        );
    }

    #[test]
    fn live_stream_info_matches_raw_and_wrapped_fifteen_field_identity() {
        let (transport, descriptor) = synthetic_live_transport_with_provider_selectors();
        let decoded = ace_wire::transport::decode_transport(&transport).unwrap();
        assert!(
            decoded.is_live,
            "synthetic descriptor must take the live path"
        );

        let expected = independent_live_selector_hash(&descriptor);
        assert_eq!(
            ace_wire::infohash::infohash_of_descriptor(&decoded.raw).unwrap(),
            expected,
            "raw live descriptor uses the extended selector"
        );
        assert_eq!(
            ace_wire::infohash::try_infohash_of_transport(&transport).unwrap(),
            expected,
            "wrapped live wire entrypoint uses the extended selector"
        );
        assert_eq!(
            stream_info_from_transport(&transport).unwrap().infohash,
            expected,
            "StreamInfo uses the same decoded live identity"
        );
    }

    #[test]
    fn stream_info_accepts_optional_bearing_wrapped_vod_with_legacy_identity() {
        let transport = vod_transport_with_provider_selectors();
        let decoded = ace_wire::transport::decode_transport(&transport).unwrap();
        assert!(
            !decoded.is_live,
            "synthetic descriptor must classify as VOD"
        );
        let expected = independent_six_field_hash(&decoded.raw);

        let info = stream_info_from_transport(&transport)
            .expect("StreamInfo path continues to accept the legacy wrapped VOD descriptor");
        assert_eq!(info.infohash, expected);
        assert_eq!(info.piece_length, decoded.piece_length);
        assert_eq!(info.chunk_length, decoded.chunk_length);
    }

    #[test]
    fn optional_bearing_live_stream_info_keeps_geometry_key_and_index_binding() {
        let (base_transport, pubkey) = synthetic_512k_transport();
        let mut descriptor = ace_wire::transport::decode_transport(&base_transport)
            .expect("synthetic 512 KiB live fixture decodes")
            .raw;
        let ace_wire::bencode::Bencode::Dict(fields) = &mut descriptor else {
            unreachable!("decoded transport descriptor is a dictionary");
        };
        fields.insert(
            b"provider_key".to_vec(),
            ace_wire::bencode::Bencode::Bytes(b"synthetic-provider-key".to_vec()),
        );
        fields.insert(
            b"provider_sid".to_vec(),
            ace_wire::bencode::Bencode::Bytes(b"synthetic-provider-session".to_vec()),
        );
        let transport = ace_wire::transport::encode_transport(&descriptor);
        let decoded = ace_wire::transport::decode_transport(&transport).unwrap();
        assert!(
            decoded.is_live,
            "synthetic descriptor must classify as live"
        );

        let expected = independent_live_selector_hash(&descriptor);
        let previous_six_field = independent_six_field_hash(&descriptor);
        assert_ne!(expected, previous_six_field);

        let info = stream_info_from_transport(&transport).unwrap();
        assert_eq!(info.infohash, expected);
        assert_eq!(info.piece_length, 524_288);
        assert_eq!(info.chunk_length, 16_384);
        assert_eq!(info.chunks_per_piece(), 32);
        assert_eq!(info.sig_len, 96);
        assert_eq!(info.source_pubkey, pubkey);

        let index = InfohashIndex::new(2);
        index.put(info.clone());
        assert_eq!(index.get(&expected), Some(info));
        assert!(index.get(&previous_six_field).is_none());
    }

    #[test]
    fn vod_info_rejects_live_transport() {
        let tf = vod_transport(0, None, false); // no pieces => live
        assert!(matches!(
            vod_info_from_transport(&tf),
            Err(ResolveError::Transport(_))
        ));
    }

    #[test]
    fn vod_info_rejects_multifile() {
        let tf = vod_transport(20, Some(1000), true);
        assert!(matches!(
            vod_info_from_transport(&tf),
            Err(ResolveError::Transport(_))
        ));
    }

    fn multi_file_metainfo() -> Vec<u8> {
        use ace_wire::bencode::Bencode;
        use std::collections::BTreeMap;
        let file = |length: i64, name: &[u8], attr: Option<&[u8]>| {
            let mut entry = BTreeMap::from([
                (b"length".to_vec(), Bencode::Int(length)),
                (
                    b"path".to_vec(),
                    Bencode::List(vec![Bencode::Bytes(name.to_vec())]),
                ),
            ]);
            if let Some(attr) = attr {
                entry.insert(b"attr".to_vec(), Bencode::Bytes(attr.to_vec()));
            }
            Bencode::Dict(entry)
        };
        let info = Bencode::Dict(BTreeMap::from([
            (
                b"files".to_vec(),
                Bencode::List(vec![
                    file(100, b"a", None),
                    file(16_284, b"pad", Some(b"p")),
                    file(16_385, b"b", None),
                ]),
            ),
            (b"name".to_vec(), Bencode::Bytes(b"synthetic".to_vec())),
            (b"piece length".to_vec(), Bencode::Int(16_384)),
            (b"pieces".to_vec(), Bencode::Bytes(vec![0x11; 60])),
        ]));
        Bencode::Dict(BTreeMap::from([(b"info".to_vec(), info)])).encode()
    }

    #[test]
    fn multi_file_metainfo_keeps_torrent_geometry_and_a_shared_file_table() {
        let bytes = multi_file_metainfo();
        let info = vod_info_from_transport(&bytes).unwrap();
        assert_eq!(info.total_length, 32_769);
        assert_eq!(info.piece_count(), 3);
        assert_eq!(
            info.peer_protocol,
            ace_wire::handshake::HandshakeProtocol::BitTorrent
        );
        let files = info.files.clone().unwrap();
        assert_eq!(
            files.as_ref(),
            [
                VodFile {
                    offset: 0,
                    length: 100,
                    padding: false
                },
                VodFile {
                    offset: 100,
                    length: 16_284,
                    padding: true
                },
                VodFile {
                    offset: 16_384,
                    length: 16_385,
                    padding: false
                },
            ]
        );
        let clone = info.clone();
        assert!(std::sync::Arc::ptr_eq(
            &files,
            clone.files.as_ref().unwrap()
        ));
    }

    #[test]
    fn whole_content_callers_keep_rejecting_multi_file_metainfo() {
        // Inspection (get_media_files, analyze_content) and live entry points must never
        // report the torrent-wide aggregate as one file's size.
        let bytes = multi_file_metainfo();
        assert!(matches!(
            inspect_descriptor(&bytes),
            Err(ResolveError::Transport("invalid single-file metainfo"))
        ));
        assert!(matches!(
            single_file_vod_info(&bytes),
            Err(ResolveError::Transport("invalid single-file metainfo"))
        ));
        assert!(matches!(
            stream_info_from_transport(&bytes),
            Err(ResolveError::Transport("invalid single-file metainfo"))
        ));
    }

    #[test]
    fn vod_info_rejects_missing_length() {
        for length in [None, Some(0), Some(-1)] {
            let tf = vod_transport(20, length, false);
            assert!(matches!(
                vod_info_from_transport(&tf),
                Err(ResolveError::Transport(_))
            ));
        }
    }

    #[test]
    fn wrapped_vod_requires_exact_piece_count_for_its_length() {
        for length in [1, 131_071, 131_072, 131_073, 262_144, 262_145, i64::MAX] {
            for count in 1..=3 {
                let bytes = vod_transport(count * 20, Some(length), false);
                let expected = count as u64 == (length as u64).div_ceil(131_072);
                let vod = vod_info_from_transport(&bytes);
                assert_eq!(vod.is_ok(), expected, "length={length}, pieces={count}");
                assert_eq!(
                    inspect_descriptor(&bytes).is_ok(),
                    expected,
                    "inspect length={length}, pieces={count}"
                );
                if !expected {
                    assert!(matches!(
                        vod,
                        Err(ResolveError::Transport(
                            "VOD piece count does not match length"
                        ))
                    ));
                }
            }
        }
    }

    #[test]
    fn malformed_wrapped_pieces_are_terminal_not_live() {
        use ace_wire::bencode::Bencode;
        for value in [
            Bencode::Bytes(vec![]),
            Bencode::Bytes(vec![0; 19]),
            Bencode::Bytes(vec![0; 21]),
            Bencode::Int(0),
            Bencode::List(vec![]),
        ] {
            let Bencode::Dict(mut raw) = decode_transport(&vod_transport(20, Some(16_384), false))
                .unwrap()
                .raw
            else {
                unreachable!()
            };
            raw.insert(b"pieces".to_vec(), value);
            let bytes = ace_wire::transport::encode_transport(&Bencode::Dict(raw));
            assert!(inspect_descriptor(&bytes).is_err());
            assert!(vod_info_from_transport(&bytes).is_err());
            assert!(stream_info_from_transport(&bytes).is_err());
        }
    }

    #[test]
    fn any_multifile_marker_is_rejected_without_live_or_single_file_fallback() {
        use ace_wire::bencode::Bencode;
        for value in [
            Bencode::List(vec![]),
            Bencode::Int(0),
            Bencode::Bytes(vec![]),
            Bencode::Dict(Default::default()),
        ] {
            for with_pieces in [false, true] {
                let Bencode::Dict(mut raw) =
                    decode_transport(&vod_transport(20, Some(16_384), false))
                        .unwrap()
                        .raw
                else {
                    unreachable!()
                };
                if !with_pieces {
                    raw.remove(b"pieces".as_slice());
                }
                raw.insert(b"files".to_vec(), value.clone());
                let bytes = ace_wire::transport::encode_transport(&Bencode::Dict(raw));
                assert!(inspect_descriptor(&bytes).is_err());
                assert!(vod_info_from_transport(&bytes).is_err());
                assert!(stream_info_from_transport(&bytes).is_err());
            }
        }
    }

    pub(super) fn hls_transport() -> Vec<u8> {
        let raw = ace_wire::bencode::Bencode::parse(
            include_bytes!("../../../tests/vectors/hls-descriptor.bencode")
                .strip_suffix(b"\n")
                .unwrap(),
        )
        .unwrap();
        ace_wire::transport::encode_transport(&raw)
    }

    #[test]
    fn hls_descriptor_resolves_to_an_origin_instead_of_swarm_geometry() {
        let bytes = hls_transport();
        let Err(ResolveError::HlsOrigin(origin)) = stream_info_from_transport(&bytes) else {
            panic!("expected HLS origin")
        };
        assert!(origin.manifest_url.ends_with("?token=a%2Fb&expires=123"));
        assert_eq!(
            origin.metadata.title.as_deref(),
            Some("Synthetic HLS fixture")
        );
        assert_eq!(origin.metadata.bitrate, None);
        assert_eq!(origin.metadata.categories, vec!["fixture"]);
        let debug = format!("{:?}", ResolveError::HlsOrigin(origin));
        assert!(!debug.contains("cdn.example.test") && !debug.contains("token"));
        assert!(matches!(
            vod_info_from_transport(&bytes),
            Err(ResolveError::Hls(_))
        ));
        assert!(matches!(
            inspect_descriptor(&bytes),
            Err(ResolveError::Hls(_))
        ));
    }

    #[test]
    fn hls_origin_accepts_http_https_and_preserves_the_url_bytes() {
        for url in [
            "http://cdn.example.test/path/master.m3u8",
            "https://cdn.example.test:8443/a%2Fb/master.m3u8?token=a%2Fb%3D&x=1&x=2",
        ] {
            assert_eq!(validate_hls_manifest_url(url), Ok(()));
        }
    }

    #[test]
    fn hls_origin_rejects_non_http_credentials_and_ambiguous_input() {
        for url in [
            "file:///etc/passwd",
            "ftp://cdn.example.test/live",
            "/relative.m3u8",
            "javascript:alert(1)",
            "http:///cdn.example.test/x",
            "http:cdn.example.test/x",
            "HTTP://cdn.example.test/x",
            "https://user:password@cdn.example.test/x",
            "https://cdn.example.test/a\rb",
            "https://cdn.example.test/a b",
            "https://cdn.example.test/a\\b",
            "http://",
        ] {
            assert!(
                matches!(validate_hls_manifest_url(url), Err(ResolveError::Hls(_))),
                "{url}"
            );
        }
    }

    #[test]
    fn infohash_hex_is_lowercase_and_zero_padded() {
        let infohash = [
            0x00, 0x01, 0x0a, 0x0f, 0x10, 0xab, 0xcd, 0xef, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70,
            0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd0,
        ];
        let encoded = infohash_hex(&infohash);

        assert_eq!(encoded, "00010a0f10abcdef2030405060708090a0b0c0d0");
        assert_eq!(hex20(&encoded).unwrap(), infohash);
    }

    #[test]
    fn ssrf_guard_rejects_unsafe_ip_literals() {
        use std::net::Ipv4Addr;
        for ip in [
            "127.0.0.1",
            "10.1.2.3",
            "192.168.0.1",
            "172.16.0.1",
            "169.254.0.1",
            "100.64.0.1",
            "0.0.0.0",
            "255.255.255.255",
            "224.0.0.1",
        ] {
            assert!(!is_safe_ip(&ip.parse().unwrap()), "{ip} must be unsafe");
        }
        for ip in ["::1", "fc00::1", "fe80::1", "::", "ff02::1"] {
            assert!(!is_safe_ip(&ip.parse().unwrap()), "{ip} must be unsafe");
        }
        // IPv4-mapped loopback must also be rejected.
        assert!(!is_safe_ip(&"::ffff:127.0.0.1".parse().unwrap()));
        // Public addresses are allowed.
        assert!(is_safe_ip(&IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))));
        assert!(is_safe_ip(&IpAddr::V6(
            "2606:2800:220:1:248:1893:25c8:1946".parse().unwrap()
        )));
    }

    #[test]
    fn non_global_transport_optin_stays_narrow() {
        // The opt-in path ANDs `is_private_or_loopback`, so these extra targets must be
        // unblocked by it (private/LAN/loopback + CGNAT)...
        for ip in [
            "127.0.0.1",
            "10.1.2.3",
            "192.168.0.1",
            "172.16.0.1",
            "172.28.0.1", // the interop harness's bridge gateway
            "100.64.0.1",
        ] {
            assert!(
                is_private_or_loopback(&ip.parse().unwrap()),
                "{ip} must be reachable under the opt-in"
            );
        }
        for ip in ["::1", "fc00::1", "::ffff:127.0.0.1"] {
            assert!(
                is_private_or_loopback(&ip.parse().unwrap()),
                "{ip} must be reachable under the opt-in"
            );
        }
        // ...but link-local (incl. the cloud metadata endpoint), unspecified, broadcast,
        // and multicast stay blocked even with the opt-in on.
        for ip in [
            "169.254.169.254",
            "169.254.0.1",
            "0.0.0.0",
            "255.255.255.255",
            "224.0.0.1",
        ] {
            assert!(
                !is_private_or_loopback(&ip.parse().unwrap()),
                "{ip} must stay blocked even under the opt-in"
            );
        }
        for ip in ["fe80::1", "::", "ff02::1"] {
            assert!(
                !is_private_or_loopback(&ip.parse().unwrap()),
                "{ip} must stay blocked even under the opt-in"
            );
        }
    }

    #[tokio::test]
    async fn ssrf_guard_rejects_loopback_host() {
        assert_eq!(
            resolve_safe_addr("127.0.0.1", 80).await,
            Err(ResolveError::Fetch(FetchError::AddressBlocked))
        );
    }

    #[tokio::test]
    async fn ssrf_guard_handles_bracketed_ipv6_literal() {
        // `Url::host_str` returns IPv6 literals bracketed; they must be parsed+validated, not
        // treated as an (always-failing) hostname. Bracketed loopback -> blocked (not dns failed).
        assert_eq!(
            resolve_safe_addr("[::1]", 80).await,
            Err(ResolveError::Fetch(FetchError::AddressBlocked))
        );
        // A bracketed public IPv6 literal resolves to a safe address.
        let ok = resolve_safe_addr("[2606:2800:220:1:248:1893:25c8:1946]", 443)
            .await
            .unwrap();
        assert_eq!(ok.port(), 443);
        assert!(ok.is_ipv6());
    }

    // Minimal one-shot HTTP/1.1 server: serves `status`+`body` to the first connection.
    async fn serve_once(status: &'static str, body: Vec<u8>) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await; // drain request headers
                let header = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(header.as_bytes()).await;
                let _ = sock.write_all(&body).await;
                let _ = sock.shutdown().await;
            }
        });
        addr
    }

    #[tokio::test]
    async fn fetch_decodes_a_valid_transport() {
        let tf = make_transport(
            b"d10:authmethod3:RSA7:bitratei100000e12:chunk_lengthi16384e4:name4:Test12:piece_lengthi1048576e6:pubkey3:abc8:trackersl18:udp://t.example:80ee",
        );
        let addr = serve_once("200 OK", tf).await;
        let url = format!("http://127.0.0.1:{}/t.bin", addr.port());
        let si = fetch_transport_from(&url, "127.0.0.1", addr).await.unwrap();
        assert_eq!(si.piece_length, 1_048_576);
        assert_eq!(si.infohash[0], 0x92);
    }

    #[tokio::test]
    async fn fetch_rejects_oversized_body() {
        let addr = serve_once("200 OK", vec![b'x'; (MAX_TRANSPORT_FILE + 1) as usize]).await;
        let url = format!("http://127.0.0.1:{}/big.bin", addr.port());
        assert_eq!(
            fetch_transport_from(&url, "127.0.0.1", addr).await,
            Err(ResolveError::TransportTooLarge)
        );
    }

    #[tokio::test]
    async fn fetch_rejects_non_transport_body() {
        let addr = serve_once("200 OK", b"not a transport".to_vec()).await;
        let url = format!("http://127.0.0.1:{}/x", addr.port());
        assert!(matches!(
            fetch_transport_from(&url, "127.0.0.1", addr).await,
            Err(ResolveError::Transport(_))
        ));
    }

    #[tokio::test]
    async fn fetch_rejects_non_200_status() {
        let addr = serve_once("404 Not Found", b"nope".to_vec()).await;
        let url = format!("http://127.0.0.1:{}/missing", addr.port());
        assert_eq!(
            fetch_transport_from(&url, "127.0.0.1", addr).await,
            Err(ResolveError::Fetch(FetchError::HttpStatus))
        );
    }

    #[tokio::test]
    async fn transport_url_rejects_unsupported_scheme() {
        assert_eq!(
            stream_info_from_transport_url("file:///etc/passwd").await,
            Err(ResolveError::Fetch(FetchError::UnsupportedScheme))
        );
        assert_eq!(
            stream_info_from_transport_url("ftp://example.com/x").await,
            Err(ResolveError::Fetch(FetchError::UnsupportedScheme))
        );
    }

    #[tokio::test]
    #[ignore = "network: fetches a real public transport-file URL"]
    async fn live_transport_url_fetch() {
        // Replace with a known public/free transport-file URL when validating live.
        let url =
            std::env::var("OUTPACE_TEST_TRANSPORT_URL").expect("set OUTPACE_TEST_TRANSPORT_URL");
        let si = stream_info_from_transport_url(&url).await.unwrap();
        assert_ne!(si.infohash, [0u8; 20]);
    }

    // Wrap raw bencode into a transport file under the global key/IV (mirrors transport.rs).
    pub(super) fn make_transport(plaintext: &[u8]) -> Vec<u8> {
        type Enc = cbc::Encryptor<aes::Aes128>;
        let body = Enc::new_from_slices(
            &ace_wire::transport::TRANSPORT_KEY,
            &ace_wire::transport::TRANSPORT_IV,
        )
        .unwrap()
        .encrypt_padded_vec::<Pkcs7>(plaintext);
        let mut out = b"AceStreamTransport\x00\x02".to_vec();
        out.extend_from_slice(&body);
        out
    }

    #[test]
    fn protected_raw_metainfo_is_terminal_even_on_live_entry() {
        use ace_wire::bencode::Bencode;
        let fixture =
            include_bytes!("../../../tests/vectors/metainfo/single-file-unsorted.torrent");
        let mut descriptor = Bencode::parse(fixture).unwrap();
        let Bencode::Dict(root) = &mut descriptor else {
            unreachable!()
        };
        let Bencode::Dict(info) = root.get_mut(b"info".as_slice()).unwrap() else {
            unreachable!()
        };
        info.insert(b"premium".to_vec(), Bencode::Int(1));
        let bytes = descriptor.encode();
        assert_eq!(
            stream_info_from_transport(&bytes),
            Err(ResolveError::ProtectedContent)
        );
        assert_eq!(
            vod_info_from_transport(&bytes).unwrap().ensure_playable(),
            Err(ResolveError::ProtectedContent)
        );
        assert_eq!(
            inspect_descriptor(&bytes).unwrap().protection,
            ace_wire::protection::Protection::Protected
        );
    }

    #[test]
    fn protection_inspection_survives_resolution_and_cache() {
        use ace_wire::protection::Protection;
        for (premium, expected) in [
            ("", Protection::Public),
            ("7:premiumi0e", Protection::Public),
            ("7:premiumi1e", Protection::Protected),
        ] {
            let bytes = make_transport(format!("d10:authmethod3:RSA7:bitratei100e12:chunk_lengthi16384e4:name9:synthetic12:piece_lengthi65536e6:pubkey3:abc{premium}e").as_bytes());
            let info = stream_info_from_transport(&bytes).unwrap();
            assert_eq!(info.protection, Some(expected));
            let cache = ResolveCache::new(Duration::from_secs(10));
            cache.put("synthetic", info);
            let cached = cache.get("synthetic").unwrap();
            assert_eq!(cached.protection, Some(expected));
            assert_eq!(
                cached.ensure_playable(),
                if expected == Protection::Protected {
                    Err(ResolveError::ProtectedContent)
                } else {
                    Ok(())
                }
            );
        }
        for premium in ["i2e", "i-1e", "1:1", "le"] {
            let bytes = make_transport(
                format!("d12:chunk_lengthi16384e12:piece_lengthi65536e7:premium{premium}e")
                    .as_bytes(),
            );
            assert_eq!(
                stream_info_from_transport(&bytes),
                Err(ResolveError::InvalidProtection)
            );
        }
    }

    #[test]
    fn transport_yields_stream_info() {
        let tf = make_transport(
            b"d10:authmethod3:RSA7:bitratei100000e12:chunk_lengthi16384e4:name4:Test12:piece_lengthi1048576e6:pubkey3:abc8:trackersl18:udp://t.example:80ee",
        );
        let si = stream_info_from_transport(&tf).unwrap();
        assert_eq!(si.piece_length, 1_048_576);
        assert_eq!(si.chunk_length, 16_384);
        assert_eq!(si.chunks_per_piece(), 64);
        assert_eq!(si.trackers, vec!["udp://t.example:80".to_string()]);
        assert_eq!(si.metadata.title.as_deref(), Some("Test"));
        assert_eq!(si.metadata.bitrate, Some(100_000));
        assert!(si.metadata.categories.is_empty());
        assert_eq!(
            si.infohash,
            [
                0x92, 0x6e, 0x81, 0x18, 0x33, 0x4d, 0xfa, 0x31, 0xa4, 0x5d, 0x5b, 0xd9, 0x02, 0x30,
                0x6d, 0x42, 0xae, 0xa7, 0xf8, 0x8c,
            ]
        );
    }

    #[test]
    fn transport_preserves_categories_in_stream_metadata() {
        let tf = make_transport(
            b"d10:authmethod3:RSA7:bitratei100000e10:categoriesl6:sports4:livee12:chunk_lengthi16384e4:name4:Test12:piece_lengthi1048576e6:pubkey3:abce",
        );
        let si = stream_info_from_transport(&tf).unwrap();

        assert_eq!(si.metadata.categories, vec!["sports", "live"]);
    }

    #[test]
    fn rejects_oversized_piece_length() {
        // 100 MiB pieces would force a huge per-piece reassembly buffer at stream start;
        // reject the untrusted geometry before it becomes a StreamInfo.
        let tf = make_transport(b"d12:chunk_lengthi16384e12:piece_lengthi104857600ee");
        assert_eq!(
            stream_info_from_transport(&tf),
            Err(ResolveError::Transport("piece_length too large"))
        );
    }

    #[test]
    fn rejects_unexpected_chunk_length() {
        // The wire codec's chunk size is the fixed Acestream protocol constant (16 KiB).
        let tf = make_transport(b"d12:chunk_lengthi8192e12:piece_lengthi65536ee");
        assert_eq!(
            stream_info_from_transport(&tf),
            Err(ResolveError::Transport("unexpected chunk_length"))
        );
    }

    #[test]
    fn rejects_piece_length_not_multiple_of_chunk() {
        // A piece that isn't a whole number of chunks makes chunk request generation
        // inconsistent with the descriptor.
        let tf = make_transport(b"d12:chunk_lengthi16384e12:piece_lengthi65537ee");
        assert_eq!(
            stream_info_from_transport(&tf),
            Err(ResolveError::Transport(
                "piece_length not a multiple of chunk_length"
            ))
        );
    }

    #[test]
    fn accepts_broadcast_geometry() {
        // 64 KiB pieces / 16 KiB chunks — the source-node geometry outpace itself mints.
        let tf = make_transport(
            b"d10:authmethod3:RSA7:bitratei8375e12:chunk_lengthi16384e4:name4:Test12:piece_lengthi65536e6:pubkey3:abce",
        );
        let si = stream_info_from_transport(&tf).unwrap();
        assert_eq!(si.piece_length, 65_536);
        assert_eq!(si.chunk_length, 16_384);
        assert_eq!(si.chunks_per_piece(), 4);
    }

    #[test]
    fn bad_infohash_rejected() {
        assert_eq!(hex20("xyz"), Err(ResolveError::BadInfohash));
        assert_eq!(hex20(&"z".repeat(40)), Err(ResolveError::BadInfohash));
    }

    #[test]
    fn catalog_signature_matches_engine_vectors() {
        let cid = "2123456789abcdef0123456789abcdef01234567";
        assert_eq!(
            catalog_signature(cid, 4_245_094_384_320_117_676),
            "ee6c8422795ced4cd5c1fb80f10276801ab636c6"
        );
        assert_eq!(
            catalog_signature(cid, 2_142_790_664_659_308_268),
            "08c4ba548457e883f8711d3f3cb846c20058d912"
        );
        assert_eq!(
            catalog_signature(cid, 3_472_462_845_767_567_311),
            "c7c3cd3c7268be1a48144653cdbd7912991cb337"
        );
    }

    #[test]
    fn catalog_response_rejects_substitution_even_with_updated_checksum() {
        let body = include_bytes!("../../../tests/vectors/catalog/substituted.xml");
        assert!(catalog_response_transport(body, 123).is_err());
    }

    #[test]
    fn catalog_response_rejects_missing_or_invalid_signature() {
        let body = include_str!("../../../tests/vectors/catalog/response.xml");
        let sig_start = body.find(" sig=\"").unwrap();
        let sig_end = sig_start + " sig=\"".len() + 40 + 1;
        let mut unsigned = body.to_string();
        unsigned.replace_range(sig_start..sig_end, "");
        assert!(catalog_response_transport(unsigned.as_bytes(), 123).is_err());
        let mut invalid = body.to_string();
        invalid.replace_range(sig_start + 6..sig_end - 1, &"0".repeat(40));
        assert!(catalog_response_transport(invalid.as_bytes(), 123).is_err());
    }

    #[test]
    fn catalog_response_accepts_engine_verified_synthetic_descriptor() {
        let body = include_bytes!("../../../tests/vectors/catalog/response.xml");
        let transport = catalog_response_transport(body, 123).unwrap();
        let info = stream_info_from_transport(&transport).unwrap();
        assert_eq!(info.piece_length, 65_536);
        assert_eq!(info.trackers, ["http://tracker.example.invalid/announce"]);
    }

    #[test]
    fn decode_hex20_rejects_non_ascii_without_panicking() {
        let placeholder = "0123456789abcdef0123456789abcdef01234567";
        assert!(decode_hex20(placeholder).is_some());
        // 40 bytes of UTF-8, but a multi-byte character straddles a two-byte boundary.
        let wide = format!("\u{20ac}{}", "0".repeat(37));
        assert_eq!(wide.len(), 40);
        assert_eq!(decode_hex20(&wide), None);
        assert!(hex20(&wide).is_err());
    }

    #[test]
    fn decode_hex20_rejects_signed_digit_pairs() {
        // `u8::from_str_radix` accepts a leading `+`, so `+f` once decoded to 0x0f.
        let placeholder = "0123456789abcdef0123456789abcdef01234567";
        for at in [0, 2, 38] {
            let mut signed = placeholder.to_string();
            signed.replace_range(at..at + 2, "+f");
            assert_eq!(signed.len(), 40);
            assert_eq!(decode_hex20(&signed), None, "{signed}");
            assert!(hex20(&signed).is_err(), "{signed}");
        }
        let all_signed = "+f".repeat(20);
        assert_eq!(decode_hex20(&all_signed), None);
        assert_eq!(decode_hex20(&"-f".repeat(20)), None);
        assert_eq!(decode_hex20(&" f".repeat(20)), None);
    }

    #[test]
    fn catalog_response_rejects_replay_for_a_different_request() {
        let body = include_bytes!("../../../tests/vectors/catalog/response.xml");
        assert_eq!(
            catalog_response_transport(body, 124),
            Err(ResolveError::Catalog("catalog random mismatch"))
        );
    }

    pub(super) fn signed_catalog_response(unsigned: &str) -> String {
        let mut hasher = Sha1::new();
        hasher.update(unsigned.as_bytes());
        hasher.update(CATALOG_RESPONSE_KEY);
        let signature = hex::encode(hasher.finalize());
        unsigned.replacen("<response", &format!("<response sig=\"{signature}\""), 1)
    }

    #[test]
    fn catalog_infohash_rejects_authenticated_descriptor_for_another_swarm() {
        let body = include_bytes!("../../../tests/vectors/catalog/response.xml");
        let bytes = catalog_response_transport(body, 123).unwrap();
        let expected = stream_info_from_transport(&bytes).unwrap();
        assert_eq!(
            catalog_infohash_info(&bytes, expected.infohash).unwrap(),
            expected
        );
        assert_eq!(
            catalog_infohash_info(&bytes, [0; 20]),
            Err(ResolveError::Catalog("catalog infohash mismatch"))
        );
    }

    #[tokio::test]
    async fn catalog_infohash_query_encodes_base64_but_signs_raw_value() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
            String::from_utf8(request).unwrap()
        });
        let value = Base64::encode_string(&[0xfb; 20]);
        let _ = fetch_catalog_transport_query("127.0.0.1", port, "infohash", &value).await;
        let request = server.await.unwrap();
        let path = request.split_whitespace().nth(1).unwrap();
        let url = reqwest::Url::parse(&format!("http://catalog.example.invalid{path}")).unwrap();
        let params: HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(params.get("infohash"), Some(&value));
        assert!(!params.contains_key("pid"));
        for escape in ["%2B", "%2F", "%3D"] {
            assert!(path.contains(escape), "missing Base64 URL escape {escape}");
        }
        let signed = format!(
            "_n=3.2.11#_p=linux#_r={}#_v=3021100#infohash={value}",
            params["_r"]
        );
        let mut hasher = Sha1::new();
        hasher.update(signed.as_bytes());
        hasher.update(CATALOG_SIGNING_SECRET);
        assert_eq!(params["_s"], hex::encode(hasher.finalize()));
    }

    #[test]
    fn catalog_response_still_requires_checksum_after_authentication() {
        let body = signed_catalog_response(
            "<response r=\"123\"><torrent>YWJj</torrent><checksum>0000000000000000000000000000000000000000</checksum></response>",
        );
        assert_eq!(
            catalog_response_transport(body.as_bytes(), 123),
            Err(ResolveError::Catalog("checksum mismatch"))
        );
    }

    #[test]
    fn catalog_response_rejects_malformed_or_ambiguous_xml() {
        for unsigned in [
            "<wrapper><response r=\"123\"/></wrapper>",
            "<response r=\"123\"/><response r=\"123\"/>",
            "<response r=\"123\" r=\"124\"/>",
            "<response sig=\"abc\" r=\"123\"/>",
            "<!DOCTYPE response [<!ENTITY nonce '123'>]><response r=\"&nonce;\"/>",
            "<response/>",
            "<response r=\"not-a-number\"/>",
            "<response r=\"123\"><wrapper><torrent>YWJj</torrent></wrapper></response>",
            "<response r=\"123\"><torrent>YWJj</torrent><torrent>ZGVm</torrent></response>",
            "<response r=\"123\"><torrent><nested/></torrent></response>",
        ] {
            let body = signed_catalog_response(unsigned);
            assert!(
                catalog_response_transport(body.as_bytes(), 123).is_err(),
                "{unsigned}"
            );
        }
    }

    #[test]
    fn catalog_response_authenticates_original_bytes_and_bounds_input() {
        let body = include_str!("../../../tests/vectors/catalog/response.xml");
        // XML-equivalent whitespace changes must invalidate a signature over the raw text.
        let modified = body.replace("</torrent>", "</torrent>\n");
        assert_eq!(
            catalog_response_transport(modified.as_bytes(), 123),
            Err(ResolveError::Catalog("catalog signature mismatch"))
        );
        assert!(catalog_response_transport(&[0xff], 123).is_err());
        assert!(catalog_response_transport(&vec![b' '; CATALOG_RESPONSE_LIMIT + 1], 123).is_err());
    }

    #[tokio::test]
    async fn catalog_http_fetch_binds_response_to_its_generated_nonce() {
        use tokio::net::TcpListener;

        for replay in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(request).unwrap();
                let random: u64 = request
                    .split("_r=")
                    .nth(1)
                    .unwrap()
                    .split('&')
                    .next()
                    .unwrap()
                    .parse()
                    .unwrap();
                let response_random = if replay { random + 1 } else { random };
                let body = signed_catalog_response(&format!(
                    "<response r=\"{response_random}\"><torrent>YWJj</torrent><checksum>a9993e364706816aba3e25717850c26c9cd0d89d</checksum></response>",
                ));
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            });
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                fetch_catalog_transport(
                    "127.0.0.1",
                    port,
                    "0123456789abcdef0123456789abcdef01234567",
                ),
            )
            .await
            .unwrap();
            server.await.unwrap();
            if replay {
                assert_eq!(
                    result,
                    Err(ResolveError::Catalog("catalog random mismatch"))
                );
            } else {
                assert_eq!(result.unwrap(), b"abc");
            }
        }
    }

    #[test]
    fn http_response_body_inflates_gzip_and_bounds_it() {
        use std::io::Write;
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(b"<xml/>").unwrap();
        let mut response = b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\n\r\n".to_vec();
        response.extend_from_slice(&gz.finish().unwrap());
        assert_eq!(http_response_body(&response).unwrap(), b"<xml/>");

        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        gz.write_all(&vec![0u8; CATALOG_RESPONSE_LIMIT + 1])
            .unwrap();
        let mut response = b"HTTP/1.1 200 OK\r\ncontent-encoding: gzip\r\n\r\n".to_vec();
        response.extend_from_slice(&gz.finish().unwrap());
        assert!(http_response_body(&response).is_err());
    }

    #[test]
    fn http_response_body_decodes_chunked_catalog_response() {
        let response = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n4\r\ndefg\r\n0\r\n\r\n";
        assert_eq!(http_response_body(response).unwrap(), b"abcdefg");
    }

    #[test]
    fn http_response_body_rejects_signed_chunk_size() {
        let response =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n+3\r\nabc\r\n0\r\n\r\n";
        assert!(http_response_body(response).is_err());
    }

    #[test]
    fn metadata_size_accepts_plausible_values() {
        assert_eq!(checked_metadata_size(1), Ok(1));
        assert_eq!(checked_metadata_size(4096), Ok(4096));
        assert_eq!(
            checked_metadata_size(MAX_METADATA_SIZE as i64),
            Ok(MAX_METADATA_SIZE)
        );
    }

    #[test]
    fn metadata_size_rejects_non_positive() {
        assert_eq!(
            checked_metadata_size(0),
            Err(ResolveError::Peer("invalid ut_metadata params"))
        );
        assert_eq!(
            checked_metadata_size(-1),
            Err(ResolveError::Peer("invalid ut_metadata params"))
        );
    }

    #[test]
    fn metadata_size_rejects_oversize() {
        // A hostile peer advertising a huge metadata_size would force a large BEP-9 request
        // fan-out and a `vec![0u8; metadata_size]` allocation before any descriptor is decoded.
        assert_eq!(
            checked_metadata_size(MAX_METADATA_SIZE as i64 + 1),
            Err(ResolveError::Peer("invalid ut_metadata params"))
        );
        assert_eq!(
            checked_metadata_size(i64::MAX),
            Err(ResolveError::Peer("invalid ut_metadata params"))
        );
    }

    #[test]
    fn cache_returns_stored_value_then_expires() {
        let c = ResolveCache::new(Duration::from_millis(40));
        let info = StreamInfo {
            protection: None,
            infohash: [7; 20],
            piece_length: 1,
            chunk_length: 1,
            trackers: vec![],
            metadata: StreamMetadata::default(),
            sig_len: 0,
            source_pubkey: vec![],
        };
        assert_eq!(c.get("k"), None);
        c.put("k", info.clone());
        assert_eq!(c.get("k"), Some(info));
        std::thread::sleep(Duration::from_millis(55));
        assert_eq!(c.get("k"), None, "entry expires after the TTL");
    }

    fn indexed_info(infohash: [u8; 20], piece_length: u64) -> StreamInfo {
        StreamInfo {
            protection: None,
            infohash,
            piece_length,
            chunk_length: 16_384,
            trackers: vec![],
            metadata: StreamMetadata::default(),
            sig_len: 0,
            source_pubkey: vec![],
        }
    }

    #[test]
    fn infohash_index_returns_only_the_entry_for_that_infohash() {
        let index = InfohashIndex::new(4);
        assert_eq!(index.get(&[1; 20]), None);
        index.put(indexed_info([1; 20], 524_288));
        index.put(indexed_info([2; 20], 65_536));
        assert_eq!(index.get(&[1; 20]).unwrap().piece_length, 524_288);
        assert_eq!(index.get(&[2; 20]).unwrap().piece_length, 65_536);
        assert_eq!(index.get(&[3; 20]), None);
    }

    #[test]
    fn infohash_index_replaces_an_entry_and_evicts_the_oldest_when_full() {
        let index = InfohashIndex::new(2);
        index.put(indexed_info([1; 20], 1));
        index.put(indexed_info([2; 20], 2));
        // Re-storing [1] replaces it in place and makes it the newest entry.
        index.put(indexed_info([1; 20], 10));
        index.put(indexed_info([3; 20], 3));
        assert_eq!(index.get(&[2; 20]), None, "the oldest entry is evicted");
        assert_eq!(index.get(&[1; 20]).unwrap().piece_length, 10);
        assert_eq!(index.get(&[3; 20]).unwrap().piece_length, 3);
    }

    /// A synthetic live transport with 512 KiB pieces and a freshly generated RSA source key,
    /// built with outpace's own encoder (#164). Nothing here comes from a real stream.
    fn synthetic_512k_transport() -> (Vec<u8>, Vec<u8>) {
        use ace_wire::bencode::Bencode;
        let pubkey = ace_wire::live_auth::LiveSourceAuth::generate().pubkey_der();
        let mut d = std::collections::BTreeMap::new();
        d.insert(b"name".to_vec(), Bencode::Bytes(b"Synthetic Live".to_vec()));
        d.insert(b"piece_length".to_vec(), Bencode::Int(524_288));
        d.insert(b"chunk_length".to_vec(), Bencode::Int(16_384));
        d.insert(b"bitrate".to_vec(), Bencode::Int(1_000_000));
        d.insert(b"authmethod".to_vec(), Bencode::Bytes(b"RSA".to_vec()));
        d.insert(b"pubkey".to_vec(), Bencode::Bytes(pubkey.clone()));
        d.insert(
            b"trackers".to_vec(),
            Bencode::List(vec![Bencode::Bytes(b"udp://tracker.invalid:80".to_vec())]),
        );
        (
            ace_wire::transport::encode_transport(&Bencode::Dict(d)),
            pubkey,
        )
    }

    #[test]
    fn synthetic_512k_descriptor_keeps_geometry_and_pubkey_through_the_index() {
        let (transport, pubkey) = synthetic_512k_transport();
        let info = stream_info_from_transport(&transport).unwrap();
        // The infohash is computed at test time, never written down.
        assert_eq!(
            info.infohash,
            ace_wire::infohash::infohash_of_transport(&transport)
        );
        assert_eq!(info.piece_length, 524_288);
        assert_eq!(info.chunk_length, 16_384);
        assert_eq!(info.chunks_per_piece(), 32);
        assert_eq!(
            info.sig_len, 96,
            "768-bit source key => 96-byte signature tail"
        );
        assert_eq!(info.source_pubkey, pubkey);

        let index = InfohashIndex::new(8);
        index.put(info.clone());
        assert_eq!(index.get(&info.infohash), Some(info));
    }
}

#[cfg(test)]
#[tokio::test]
async fn private_metadata_wire_does_not_advertise_inbound_port() {
    for private in [false, true] {
        let payload = tokio::time::timeout(Duration::from_secs(2), async {
            let (client, remote) = tokio::io::duplex(8192);
            let policy = if private {
                crate::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234")).unwrap()
            } else {
                Default::default()
            };
            let identity = Identity::generate();
            let mut client = PeerSession::new(client);
            let fetch =
                transport_bytes_via_peer_with_policy(&mut client, [0; 20], &identity, &policy);
            let capture = async {
                let mut remote = PeerSession::new(remote);
                remote
                    .accept_handshake(random_peer_id(), |hash| hash == &[0; 20])
                    .await
                    .unwrap();
                let PeerMessage::Extended { ext_id: 0, payload } =
                    remote.read_message().await.unwrap()
                else {
                    panic!("signed metadata extension")
                };
                payload
            };
            let (result, payload) = tokio::join!(fetch, capture);
            assert!(
                result.is_err(),
                "capture peer deliberately closes before metadata"
            );
            payload
        })
        .await
        .expect("bounded metadata capture");
        crate::peer_policy::assert_signed_listen_port(&payload, if private { 0 } else { 8621 });
    }
}

#[cfg(test)]
mod failure_cause_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A local catalog host. `None` accepts and never answers; `Some` answers every request.
    async fn local_catalog(reply: Option<&'static [u8]>) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let Some(reply) = reply else {
                    held.push(socket);
                    continue;
                };
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    match socket.read_u8().await {
                        Ok(byte) => request.push(byte),
                        Err(_) => break,
                    }
                }
                let _ = socket.write_all(reply).await;
                let _ = socket.shutdown().await;
            }
        });
        (port, task)
    }

    const NOT_FOUND: &[u8] =
        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const BAD_XML: &[u8] =
        b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot <xml>";
    const ID: &str = "0123456789abcdef0123456789abcdef01234567";

    pub(super) fn local(port: u16) -> CatalogEndpoint {
        CatalogEndpoint::Ip(SocketAddr::from(([127, 0, 0, 1], port)))
    }

    /// A per-host timeout of `host_ms`, with an overall deadline that never binds first.
    pub(super) fn timing(host_ms: u64) -> CatalogTiming {
        CatalogTiming {
            host: Duration::from_millis(host_ms),
            stagger: CATALOG_HOST_STAGGER,
            overall: Duration::from_secs(60),
        }
    }

    async fn lookup(
        hosts: &[CatalogEndpoint],
        timing: CatalogTiming,
    ) -> Result<Vec<u8>, ResolveError> {
        catalog_lookup_from(hosts, timing, |endpoint| {
            fetch_catalog_host(endpoint, "pid", ID, Ok)
        })
        .await
    }

    #[tokio::test]
    async fn timeouts_then_a_non_200_host_report_a_network_failure() {
        // #526: hosts that time out, then one that answers every request with a non-200
        // status. The lookup must report the unreachable catalog, not a rejection.
        let (silent_a, a) = local_catalog(None).await;
        let (silent_b, b) = local_catalog(None).await;
        let (status, c) = local_catalog(Some(NOT_FOUND)).await;
        let hosts = [local(silent_a), local(silent_b), local(status)];
        let error = lookup(&hosts, timing(150)).await.unwrap_err();
        assert_eq!(format!("{error:?}"), "Catalog(\"catalog timeout\")");
        assert_eq!(error.failure_kind(), ResolveFailureKind::Network);
        for task in [a, b, c] {
            task.abort();
        }
    }

    #[tokio::test]
    async fn a_rejected_reply_outranks_unavailable_hosts() {
        let (silent, a) = local_catalog(None).await;
        let (rejecting, b) = local_catalog(Some(BAD_XML)).await;
        let (status, c) = local_catalog(Some(NOT_FOUND)).await;
        let hosts = [local(silent), local(rejecting), local(status)];
        let error = lookup(&hosts, timing(150)).await.unwrap_err();
        assert_eq!(format!("{error:?}"), "Catalog(\"bad catalog xml\")");
        assert_eq!(error.failure_kind(), ResolveFailureKind::RejectedMetadata);
        for task in [a, b, c] {
            task.abort();
        }
    }

    enum CatalogReply {
        Signed(Vec<u8>),
        Http(&'static [u8]),
    }

    /// Each signed reply is bound to the nonce of the actual request.
    async fn reply_to_catalog_request(
        mut socket: tokio::net::TcpStream,
        reply: &CatalogReply,
    ) -> String {
        let mut request = Vec::new();
        let mut buf = [0; 1024];
        while !request.ends_with(b"\r\n\r\n") {
            let read = socket.read(&mut buf).await.unwrap();
            assert_ne!(read, 0, "catalog request ended before its headers");
            request.extend_from_slice(&buf[..read]);
        }
        let request = String::from_utf8(request).unwrap();
        match reply {
            CatalogReply::Signed(transport) => {
                let random = request
                    .split("_r=")
                    .nth(1)
                    .unwrap()
                    .split('&')
                    .next()
                    .unwrap();
                let torrent = Base64::encode_string(transport);
                let checksum = hex::encode(Sha1::digest(transport));
                let body = super::tests::signed_catalog_response(&format!(
                    "<response r=\"{random}\"><torrent>{torrent}</torrent><checksum>{checksum}</checksum></response>",
                ));
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
            CatalogReply::Http(response) => socket.write_all(response).await.unwrap(),
        }
        socket.shutdown().await.unwrap();
        request
    }

    async fn one_request_catalog(
        bind: &str,
        reply: CatalogReply,
    ) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<String>)> {
        let listener = tokio::net::TcpListener::bind(bind).await?;
        let address = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            reply_to_catalog_request(socket, &reply).await
        });
        Ok((address, task))
    }

    const HEALTHY_TRANSPORT: &[u8] =
        include_bytes!("../../../tests/vectors/transport/synthetic-live-512k.bin");
    const MALFORMED_TRANSPORT: &[u8] = b"malformed descriptor";
    // A backup can start only after an earlier attempt is rejected.
    const FAILURE_TRIGGERED: CatalogTiming = CatalogTiming {
        stagger: CATALOG_LOOKUP_DEADLINE.saturating_add(Duration::from_secs(1)),
        ..CatalogTiming::PRODUCTION
    };

    async fn two_catalogs(
        first: CatalogReply,
        second: CatalogReply,
    ) -> ([CatalogEndpoint; 2], [tokio::task::JoinHandle<String>; 2]) {
        let (first_addr, first_task) = one_request_catalog("127.0.0.1:0", first).await.unwrap();
        let (second_addr, second_task) = one_request_catalog("127.0.0.1:0", second).await.unwrap();
        (
            [
                CatalogEndpoint::Ip(first_addr),
                CatalogEndpoint::Ip(second_addr),
            ],
            [first_task, second_task],
        )
    }

    async fn assert_catalog_query(task: tokio::task::JoinHandle<String>, parameter: &str) {
        let request = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("catalog host was contacted")
            .unwrap();
        assert!(
            request.contains(parameter),
            "catalog query used the expected parameter"
        );
    }

    #[tokio::test]
    async fn live_content_id_skips_an_authenticated_malformed_descriptor() {
        use CatalogReply::Signed;
        let (hosts, [first, second]) = two_catalogs(
            Signed(MALFORMED_TRANSPORT.to_vec()),
            Signed(HEALTHY_TRANSPORT.to_vec()),
        )
        .await;
        let result = live_catalog_query(&hosts, FAILURE_TRIGGERED, "pid", ID, None).await;
        assert_eq!(result.map(|info| info.piece_length), Ok(524_288));
        assert_catalog_query(first, "&pid=").await;
        assert_catalog_query(second, "&pid=").await;
    }

    #[tokio::test]
    async fn live_infohash_skips_an_authenticated_descriptor_for_another_swarm() {
        use CatalogReply::Signed;
        // A syntactically valid descriptor with protection set. Its identity must be checked
        // before any playability decision for the requested swarm.
        let other_swarm = super::tests::make_transport(
            b"d10:authmethod3:RSA7:bitratei100e12:chunk_lengthi16384e4:name9:synthetic12:piece_lengthi65536e6:pubkey3:abc7:premiumi1ee",
        );
        let other = stream_info_from_transport(&other_swarm).unwrap();
        assert_eq!(other.ensure_playable(), Err(ResolveError::ProtectedContent));
        let requested = stream_info_from_transport(HEALTHY_TRANSPORT)
            .unwrap()
            .infohash;
        assert_ne!(other.infohash, requested);
        let (hosts, [first, second]) =
            two_catalogs(Signed(other_swarm), Signed(HEALTHY_TRANSPORT.to_vec())).await;
        let value = Base64::encode_string(&requested);
        let result = live_catalog_query(
            &hosts,
            FAILURE_TRIGGERED,
            "infohash",
            &value,
            Some(requested),
        )
        .await;
        assert_eq!(result.map(|info| info.infohash), Ok(requested));
        assert_catalog_query(first, "&infohash=").await;
        assert_catalog_query(second, "&infohash=").await;
    }

    #[tokio::test]
    async fn exhausted_live_content_id_reports_malformed_descriptor_over_catalog_rejection() {
        use CatalogReply::{Http, Signed};
        // A rejected envelope would otherwise classify the whole lookup as ordinary not-found.
        // Keep the authenticated descriptor failure so playback evicts a saved copy and stops.
        for (first, second) in [
            (Signed(MALFORMED_TRANSPORT.to_vec()), Http(BAD_XML)),
            (Http(BAD_XML), Signed(MALFORMED_TRANSPORT.to_vec())),
            (Signed(MALFORMED_TRANSPORT.to_vec()), Http(NOT_FOUND)),
        ] {
            let (hosts, tasks) = two_catalogs(first, second).await;
            let error = resolve_via_catalog_from(&hosts, ID).await.unwrap_err();
            assert!(matches!(error, ResolveError::Transport(_)), "{error:?}");
            assert!(!error.is_catalog_outage());
            for task in tasks {
                assert_catalog_query(task, "&pid=").await;
            }
        }
    }

    #[tokio::test]
    async fn exhausted_live_infohash_preserves_mismatch_over_outage() {
        use CatalogReply::{Http, Signed};
        let requested = hex20(ID).unwrap();
        assert_ne!(
            stream_info_from_transport(HEALTHY_TRANSPORT)
                .unwrap()
                .infohash,
            requested
        );
        let (hosts, tasks) =
            two_catalogs(Signed(HEALTHY_TRANSPORT.to_vec()), Http(NOT_FOUND)).await;
        let error = resolve_infohash_via_catalog_from(&hosts, ID)
            .await
            .unwrap_err();
        assert_eq!(error, ResolveError::Catalog("catalog infohash mismatch"));
        assert!(!error.is_catalog_outage());
        for task in tasks {
            assert_catalog_query(task, "&infohash=").await;
        }
    }

    #[tokio::test]
    async fn live_catalog_keeps_hls_and_protection_results_terminal() {
        use CatalogReply::Signed;
        let hls = super::tests::hls_transport();
        let invalid_hls = super::tests::make_transport(b"d4:type3:hlse");
        let invalid_protection = super::tests::make_transport(
            b"d12:chunk_lengthi16384e12:piece_lengthi65536e7:premiumi2ee",
        );
        let protected = super::tests::make_transport(
            b"d10:authmethod3:RSA7:bitratei100e12:chunk_lengthi16384e4:name9:synthetic12:piece_lengthi65536e6:pubkey3:abc7:premiumi1ee",
        );
        let responses = [
            (hls, None),
            (
                invalid_hls,
                Some(ResolveError::Hls("missing or invalid HLS manifest_url")),
            ),
            (invalid_protection, Some(ResolveError::InvalidProtection)),
            (protected, Some(ResolveError::ProtectedContent)),
        ];
        for (transport, expected) in responses {
            let (first_addr, first) = one_request_catalog("127.0.0.1:0", Signed(transport))
                .await
                .unwrap();
            let backup = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let hosts = [
                CatalogEndpoint::Ip(first_addr),
                CatalogEndpoint::Ip(backup.local_addr().unwrap()),
            ];
            let error = live_catalog_query(&hosts, FAILURE_TRIGGERED, "pid", ID, None)
                .await
                .and_then(|info| info.ensure_playable())
                .unwrap_err();
            if let Some(expected) = expected {
                assert_eq!(error, expected);
            } else {
                assert!(matches!(error, ResolveError::HlsOrigin(_)), "{error:?}");
            }
            assert_catalog_query(first, "&pid=").await;
            assert!(
                tokio::time::timeout(Duration::from_millis(20), backup.accept())
                    .await
                    .is_err(),
                "a terminal first reply must not contact the backup"
            );
        }
    }

    #[tokio::test]
    #[ignore = "bounded release-mode benchmark with signed loopback catalog replies"]
    async fn healthy_catalog_lookup_measurement() {
        const WARMUP: usize = 256;
        const SAMPLES: usize = 4096;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let healthy = CatalogEndpoint::Ip(listener.local_addr().unwrap());
        let backups = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backup = CatalogEndpoint::Ip(backups.local_addr().unwrap());
        let hosts = [healthy, backup.clone(), backup.clone(), backup];
        let server = tokio::spawn(async move {
            let reply = CatalogReply::Signed(HEALTHY_TRANSPORT.to_vec());
            for _ in 0..2 * (SAMPLES + WARMUP) {
                let (socket, _) = listener.accept().await.unwrap();
                reply_to_catalog_request(socket, &reply).await;
            }
        });
        let infohash = stream_info_from_transport(HEALTHY_TRANSPORT)
            .unwrap()
            .infohash;
        let hash = hex::encode(infohash);
        for by_hash in [false, true] {
            let mut timings = Vec::with_capacity(SAMPLES);
            for index in 0..WARMUP + SAMPLES {
                let started = std::time::Instant::now();
                let info = if by_hash {
                    resolve_infohash_via_catalog_from(&hosts, &hash).await
                } else {
                    resolve_via_catalog_from(&hosts, ID).await
                }
                .unwrap();
                let elapsed = started.elapsed();
                assert_eq!(info.infohash, infohash);
                if index >= WARMUP {
                    timings.push(elapsed);
                }
            }
            let mean = timings.iter().sum::<Duration>() / SAMPLES as u32;
            timings.sort_unstable();
            let label = if by_hash { "infohash" } else { "content-id" };
            println!(
                "{label}: {SAMPLES} lookups, mean {mean:?}, p50 {:?}, p95 {:?}",
                timings[SAMPLES / 2],
                timings[SAMPLES * 95 / 100]
            );
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn lookup_fails_over_in_order_to_a_signed_reply() {
        // #575: an unreachable host, then one whose reply is rejected, then a valid one. A
        // rejection is about that host's reply, so the lookup still tries the next host.
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_port = closed.local_addr().unwrap().port();
        drop(closed);
        let (rejecting, rejecting_task) = local_catalog(Some(BAD_XML)).await;
        let (valid, valid_task) =
            one_request_catalog("127.0.0.1:0", CatalogReply::Signed(b"abc".to_vec()))
                .await
                .unwrap();
        let hosts = [
            local(closed_port),
            local(rejecting),
            CatalogEndpoint::Ip(valid),
        ];
        let transport = lookup(&hosts, timing(1000)).await.unwrap();
        assert_eq!(transport, b"abc");
        let request = valid_task.await.unwrap();
        assert!(
            request.contains(&format!("\r\nHost: {valid}\r\n")),
            "{request}"
        );
        rejecting_task.abort();
    }

    #[tokio::test]
    async fn ipv6_endpoints_send_a_bracketed_host_authority() {
        let Ok((address, task)) =
            one_request_catalog("[::1]:0", CatalogReply::Signed(b"abc".to_vec())).await
        else {
            eprintln!("skipping ipv6_endpoints_send_a_bracketed_host_authority: no IPv6 loopback");
            return;
        };
        let hosts = [CatalogEndpoint::Ip(address)];
        let transport = lookup(&hosts, timing(1000)).await.unwrap();
        assert_eq!(transport, b"abc");
        let request = task.await.unwrap();
        let expected = format!("\r\nHost: [::1]:{}\r\n", address.port());
        assert!(request.contains(&expected), "{request}");
    }

    #[tokio::test]
    async fn the_overall_deadline_skips_the_remaining_hosts() {
        // The first silent host takes its full per-host timeout, the second only what remains
        // of the overall deadline, and the third is never dialed.
        let (silent_a, a) = local_catalog(None).await;
        let (silent_b, b) = local_catalog(None).await;
        let untried = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hosts = [
            local(silent_a),
            local(silent_b),
            local(untried.local_addr().unwrap().port()),
        ];
        let timing = CatalogTiming {
            host: Duration::from_millis(150),
            stagger: CATALOG_HOST_STAGGER,
            overall: Duration::from_millis(200),
        };
        let started = tokio::time::Instant::now();
        let error = lookup(&hosts, timing).await.unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(format!("{error:?}"), "Catalog(\"catalog timeout\")");
        assert_eq!(error.failure_kind(), ResolveFailureKind::Network);
        // A dial would have completed in the kernel backlog even without an accept.
        let dialed = tokio::time::timeout(Duration::from_millis(50), untried.accept()).await;
        assert!(dialed.is_err(), "the host past the deadline was dialed");
        for task in [a, b] {
            task.abort();
        }
    }

    #[test]
    fn lookup_error_precedence_is_rejected_then_network_then_unavailable() {
        use CatalogHostFailure::{Rejected, Unavailable};
        let status = || Unavailable(ResolveError::Catalog("catalog http status"));
        let timeout = || Unavailable(ResolveError::CatalogNetwork("catalog timeout"));
        let connect = || Unavailable(ResolveError::CatalogNetwork("catalog connect failed"));
        let rejected = || Rejected(ResolveError::Catalog("bad catalog xml"));
        let debug = |failures| format!("{:?}", catalog_lookup_error(failures));
        assert_eq!(
            debug(vec![timeout(), timeout(), timeout(), status()]),
            "Catalog(\"catalog timeout\")"
        );
        assert_eq!(
            debug(vec![connect(), timeout()]),
            "Catalog(\"catalog connect failed\")"
        );
        assert_eq!(
            debug(vec![status(), rejected(), timeout()]),
            "Catalog(\"bad catalog xml\")"
        );
        assert_eq!(
            catalog_lookup_error(vec![status(), status()]).failure_kind(),
            ResolveFailureKind::RejectedMetadata
        );
        assert_eq!(
            catalog_lookup_error(Vec::new()).failure_kind(),
            ResolveFailureKind::Network
        );
        // Outages (#562): no host said anything about the id. A rejection is never one.
        let unusable = catalog_lookup_error(vec![status(), status()]);
        assert_eq!(format!("{unusable:?}"), "Catalog(\"catalog http status\")");
        assert!(unusable.is_catalog_outage());
        assert!(catalog_lookup_error(vec![timeout(), status()]).is_catalog_outage());
        assert!(!catalog_lookup_error(vec![status(), rejected()]).is_catalog_outage());
    }
    #[tokio::test]
    async fn catalog_connect_failure_retains_network_cause_before_formatting() {
        let error = tokio::time::timeout(
            Duration::from_secs(1),
            fetch_catalog_transport_query(
                "127.0.0.1",
                0,
                "pid",
                "0123456789abcdef0123456789abcdef01234567",
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(format!("{error:?}"), "Catalog(\"catalog connect failed\")");
        assert_eq!(error.failure_kind(), ResolveFailureKind::Network);
    }

    #[test]
    fn fetch_failure_causes_survive_identical_legacy_diagnostics() {
        let rejected = transport_fetch_error(FetchError::RedirectRejected);
        let unavailable = transport_fetch_error(FetchError::HttpStatus);
        assert_eq!(format!("{rejected:?}"), "Url(\"http status\")");
        assert_eq!(format!("{unavailable:?}"), "Url(\"http status\")");
        assert_eq!(rejected.failure_kind(), ResolveFailureKind::SafetyRefusal);
        assert_eq!(unavailable.failure_kind(), ResolveFailureKind::Network);
    }

    #[test]
    fn guarded_fetch_causes_are_classified_without_message_matching() {
        for (error, expected) in [
            (FetchError::BadUrl, ResolveFailureKind::InvalidSelector),
            (
                FetchError::AddressBlocked,
                ResolveFailureKind::SafetyRefusal,
            ),
            (FetchError::ConnectTimeout, ResolveFailureKind::Network),
            (FetchError::BodyFailed, ResolveFailureKind::Network),
            (
                FetchError::BodyFrameTooLarge,
                ResolveFailureKind::RejectedMetadata,
            ),
            (FetchError::Cancelled, ResolveFailureKind::Cancelled),
        ] {
            assert_eq!(transport_fetch_error(error).failure_kind(), expected);
        }
        assert_eq!(
            ResolveError::ProtectedContent.failure_kind(),
            ResolveFailureKind::ProtectedContent
        );
        assert_eq!(
            ResolveError::InvalidProtection.failure_kind(),
            ResolveFailureKind::InvalidProtection
        );
    }
}

/// The staggered schedule against in-process fake hosts, on paused time.
#[cfg(test)]
mod stagger_tests {
    use super::failure_cause_tests::local;
    use super::*;
    use std::cell::RefCell;
    use tokio::time::Instant;

    const MS: Duration = Duration::from_millis(1);

    #[derive(Clone, Copy)]
    enum Fake {
        /// Never answers, like a host whose packets are dropped.
        Silent,
        /// A signed transport after this many milliseconds.
        Valid(u64),
        /// A refused or reset connection after this many milliseconds.
        Unavailable(u64),
        /// A reply that fails validation after this many milliseconds.
        Rejected(u64),
    }

    async fn fake(behaviour: Fake) -> Result<Vec<u8>, CatalogHostFailure> {
        let after = |ms| tokio::time::sleep(Duration::from_millis(ms));
        match behaviour {
            Fake::Silent => std::future::pending().await,
            Fake::Valid(ms) => {
                after(ms).await;
                Ok(b"abc".to_vec())
            }
            Fake::Unavailable(ms) => {
                after(ms).await;
                Err(CatalogHostFailure::Unavailable(
                    ResolveError::CatalogNetwork("catalog connect failed"),
                ))
            }
            Fake::Rejected(ms) => {
                after(ms).await;
                Err(CatalogHostFailure::Rejected(ResolveError::Catalog(
                    "bad catalog xml",
                )))
            }
        }
    }

    struct Run {
        result: Result<Vec<u8>, Vec<CatalogHostFailure>>,
        elapsed: Duration,
        /// When each asked host started, in the order asked.
        starts: Vec<Duration>,
    }

    async fn lookup(behaviour: &[Fake], timing: CatalogTiming) -> Run {
        let hosts: Vec<_> = (1..=behaviour.len() as u16).map(local).collect();
        let begin = Instant::now();
        let starts = RefCell::new(Vec::new());
        let result = catalog_host_attempts(&hosts, timing, |endpoint| {
            let CatalogEndpoint::Ip(address) = endpoint else {
                unreachable!()
            };
            starts.borrow_mut().push(begin.elapsed());
            fake(behaviour[usize::from(address.port()) - 1])
        })
        .await;
        Run {
            result,
            elapsed: begin.elapsed(),
            starts: starts.into_inner(),
        }
    }

    fn failed(run: Run) -> Vec<CatalogHostFailure> {
        run.result.expect_err("every host failed")
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_host_delays_a_working_later_host_by_at_most_the_stagger() {
        let run = lookup(&[Fake::Silent, Fake::Valid(30)], CatalogTiming::PRODUCTION).await;
        assert_eq!(run.result.unwrap(), b"abc");
        assert_eq!(run.elapsed, CATALOG_HOST_STAGGER + 30 * MS);

        // An operator host listed after four blocked hosts is reached, well inside the
        // deadline that used to skip it.
        let blocked = [Fake::Silent; 4];
        let run = lookup(
            &[&blocked[..], &[Fake::Valid(30)]].concat(),
            CatalogTiming::PRODUCTION,
        )
        .await;
        assert_eq!(run.result.unwrap(), b"abc");
        assert_eq!(run.elapsed, 4 * CATALOG_HOST_STAGGER + 30 * MS);
        let expected: Vec<_> = (0..5).map(|i| i * CATALOG_HOST_STAGGER).collect();
        assert_eq!(run.starts, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_host_starts_the_next_without_waiting_for_the_stagger() {
        let run = lookup(
            &[Fake::Unavailable(5), Fake::Unavailable(5), Fake::Valid(30)],
            CatalogTiming::PRODUCTION,
        )
        .await;
        assert_eq!(run.result.unwrap(), b"abc");
        assert_eq!(run.starts, [Duration::ZERO, 5 * MS, 10 * MS]);
        assert_eq!(run.elapsed, 40 * MS);
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_valid_reply_wins_and_earlier_attempts_keep_running() {
        // The first host is slow but not dead: the hedge answers first, and the first host's
        // reply is not waited for.
        let run = lookup(
            &[Fake::Valid(2000), Fake::Valid(100)],
            CatalogTiming::PRODUCTION,
        )
        .await;
        assert_eq!(run.result.unwrap(), b"abc");
        assert_eq!(run.elapsed, CATALOG_HOST_STAGGER + 100 * MS);
        // An earlier attempt that is still running answers after a later host fails.
        let run = lookup(
            &[Fake::Valid(1000), Fake::Unavailable(10)],
            CatalogTiming::PRODUCTION,
        )
        .await;
        assert_eq!(run.result.unwrap(), b"abc");
        assert_eq!(run.elapsed, 1000 * MS);
    }

    #[tokio::test(start_paused = true)]
    async fn silent_hosts_all_start_and_time_out_without_the_deadline() {
        let run = lookup(&[Fake::Silent; 8], CatalogTiming::PRODUCTION).await;
        // Six hosts start on the stagger; the first two timeouts (4 and 4.75 s) start the
        // last two at once, and the last of them times out at 8.75 s.
        let expected = [0, 1, 2, 3, 4, 5].map(|i| i * CATALOG_HOST_STAGGER);
        assert_eq!(run.starts[..6], expected);
        assert_eq!(
            run.starts[6..],
            [
                CATALOG_HOST_TIMEOUT,
                CATALOG_HOST_TIMEOUT + CATALOG_HOST_STAGGER
            ]
        );
        assert_eq!(run.elapsed, 8750 * MS);
        assert!(run.elapsed < CATALOG_LOOKUP_DEADLINE);
        let failures = failed(run);
        assert_eq!(failures.len(), 8, "every host is asked once");
        let error = catalog_lookup_error(failures);
        assert_eq!(format!("{error:?}"), "Catalog(\"catalog timeout\")");
        assert!(error.is_catalog_outage());
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_bounds_a_lookup_and_counts_hosts_in_flight() {
        let timing = CatalogTiming {
            host: Duration::from_secs(10),
            stagger: CATALOG_HOST_STAGGER,
            overall: Duration::from_secs(2),
        };
        let run = lookup(&[Fake::Silent; 8], timing).await;
        assert_eq!(run.elapsed, timing.overall);
        // Three hosts started before the deadline (0, 0.75 and 1.5 s): all three are reported
        // as timed out, and the other five as never asked.
        assert_eq!(run.starts.len(), 3);
        let failures = failed(run);
        assert_eq!(failures.len(), 3);
        assert_eq!(
            format!("{:?}", catalog_lookup_error(failures)),
            "Catalog(\"catalog timeout\")"
        );

        // A host that would answer after the deadline does not extend it.
        let run = lookup(&[Fake::Silent, Fake::Valid(5000)], timing).await;
        assert_eq!(run.elapsed, timing.overall);
        assert_eq!(failed(run).len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn staggering_keeps_the_failure_classification() {
        // #526: a rejected reply wins over network failures and unusable replies, whatever
        // order the attempts end in.
        let status = || Fake::Unavailable(1);
        for hosts in [
            vec![Fake::Silent, Fake::Rejected(10), status()],
            vec![Fake::Rejected(3000), Fake::Silent, status()],
            vec![status(), Fake::Silent, Fake::Rejected(10)],
        ] {
            let error =
                catalog_lookup_error(failed(lookup(&hosts, CatalogTiming::PRODUCTION).await));
            assert_eq!(format!("{error:?}"), "Catalog(\"bad catalog xml\")");
            assert_eq!(error.failure_kind(), ResolveFailureKind::RejectedMetadata);
            assert!(!error.is_catalog_outage());
        }
        // #575: a rejection is about one host's reply; a later valid reply still wins.
        let run = lookup(
            &[Fake::Rejected(10), Fake::Silent, Fake::Valid(100)],
            CatalogTiming::PRODUCTION,
        )
        .await;
        assert_eq!(run.result.unwrap(), b"abc");
        assert_eq!(
            run.starts,
            [Duration::ZERO, 10 * MS, 10 * MS + CATALOG_HOST_STAGGER]
        );
    }
}
