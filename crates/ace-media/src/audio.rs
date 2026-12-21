//! Conservative, single-packet PSI normalization for live HLS only.
//! Unsupported PSI disables selection; malformed/non-current tables never replace good metadata.
use crate::mpegts::{mpeg_crc32, ts_payload_offset, ts_pid, ts_timing};

const N: usize = 188;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AudioCodec {
    AdtsAac,
    LatmAac,
    MpegAudio,
    Ac3,
    Eac3,
    Dts,
}

/// Strict normalization policy, independent of the legacy packet filter.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum LayoutDecision {
    #[default]
    Pending,
    Supported(TransportLayout),
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedAudio {
    pub pid: u16,
    pub codec: AudioCodec,
}

/// A requested ISO 639-2 audio language: exactly three ASCII letters, compared
/// case-insensitively. The twenty bibliographic (B) codes are folded to their terminology (T)
/// synonyms, so `ger` matches a track tagged `deu` and `fre` one tagged `fra`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AudioLanguage([u8; 3]);

/// ISO 639-2 B -> T synonyms; every other code has a single form.
const BIBLIOGRAPHIC: [(&[u8; 3], &[u8; 3]); 20] = [
    (b"alb", b"sqi"),
    (b"arm", b"hye"),
    (b"baq", b"eus"),
    (b"bur", b"mya"),
    (b"chi", b"zho"),
    (b"cze", b"ces"),
    (b"dut", b"nld"),
    (b"fre", b"fra"),
    (b"geo", b"kat"),
    (b"ger", b"deu"),
    (b"gre", b"ell"),
    (b"ice", b"isl"),
    (b"mac", b"mkd"),
    (b"mao", b"mri"),
    (b"may", b"msa"),
    (b"per", b"fas"),
    (b"rum", b"ron"),
    (b"slo", b"slk"),
    (b"tib", b"bod"),
    (b"wel", b"cym"),
];

impl AudioLanguage {
    /// Parse a request value. Anything other than exactly three ASCII letters is `None`.
    pub fn parse(value: &str) -> Option<Self> {
        Self::from_code(value.as_bytes())
    }

    fn from_code(code: &[u8]) -> Option<Self> {
        let code: [u8; 3] = code.try_into().ok()?;
        if !code.iter().all(u8::is_ascii_alphabetic) {
            return None;
        }
        let code = code.map(|c| c.to_ascii_lowercase());
        Some(Self(
            BIBLIOGRAPHIC
                .iter()
                .find(|(b, _)| **b == code)
                .map_or(code, |(_, t)| **t),
        ))
    }

    /// The normalized lowercase (terminology) code.
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap_or("und")
    }

    /// Whether an elementary stream's descriptor loop carries an ISO_639_language_descriptor
    /// (tag 0x0a) entry for this language. The whole loop is validated before a match counts:
    /// a truncated descriptor anywhere, or an ISO 639 body that is not a whole number of 4-byte
    /// entries, means no match. Descriptors with several language entries are supported.
    pub fn tagged(&self, mut descriptors: &[u8]) -> bool {
        let mut matched = false;
        while !descriptors.is_empty() {
            let [tag, len, rest @ ..] = descriptors else {
                return false;
            };
            let Some(body) = rest.get(..*len as usize) else {
                return false;
            };
            if *tag == 0x0a {
                let (entries, extra) = body.as_chunks::<4>();
                if !extra.is_empty() {
                    return false;
                }
                matched |= entries
                    .iter()
                    .any(|entry| Self::from_code(&entry[..3]) == Some(*self));
            }
            descriptors = &rest[*len as usize..];
        }
        matched
    }
}

/// Track preference: ADTS AAC, then MPEG audio or AC-3, then other recognized audio.
/// Ties keep PMT order.
fn codec_rank(codec: AudioCodec) -> u8 {
    match codec {
        AudioCodec::AdtsAac => 0,
        AudioCodec::MpegAudio | AudioCodec::Ac3 => 1,
        _ => 2,
    }
}

/// Best `language` track among `(pid, codec, descriptors)` entries ranked at most `max_rank`.
fn language_track<'a>(
    tracks: impl Iterator<Item = (u16, Option<AudioCodec>, &'a [u8])>,
    language: AudioLanguage,
    max_rank: u8,
) -> Option<u16> {
    let mut best: Option<(u8, u16)> = None;
    for (pid, codec, desc) in tracks {
        let Some(rank) = codec.map(codec_rank) else {
            continue;
        };
        if rank <= max_rank && best.is_none_or(|(b, _)| rank < b) && language.tagged(desc) {
            best = Some((rank, pid));
        }
    }
    best.map(|(_, pid)| pid)
}

/// What one native HLS selection keeps, beyond the default policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AudioPreference {
    /// The first ADTS AAC track, or passthrough without one.
    #[default]
    Default,
    /// The best track tagged with this language; otherwise the default.
    Language(AudioLanguage),
    /// Exactly this elementary PID, which must be a recognized audio track. Without it the
    /// selection keeps nothing and [`LiveAudioSelection::track_lost`] reports the loss.
    Track(u16),
}

/// Native live HLS selection: the first ADTS AAC track, or `None` to pass audio through.
/// A preferred language picks a matching ADTS AAC track instead; when the program has no ADTS
/// AAC (so native HLS would pass every track through), any recognized matching track is kept
/// alone. Without a match, the default selection stands.
fn native_selection(
    entries: &[(usize, usize, u16, Option<AudioCodec>)],
    s: &[u8],
    preference: AudioPreference,
) -> Option<u16> {
    let language = match preference {
        AudioPreference::Track(pid) => {
            return entries
                .iter()
                .find(|e| e.2 == pid && e.3.is_some())
                .map(|e| e.2);
        }
        AudioPreference::Language(language) => Some(language),
        AudioPreference::Default => None,
    };
    let default = entries
        .iter()
        .find(|e| e.3 == Some(AudioCodec::AdtsAac))
        .map(|e| e.2);
    let Some(language) = language else {
        return default;
    };
    let max_rank = if default.is_some() { 0 } else { 2 };
    let tracks = entries.iter().map(|e| (e.2, e.3, &s[e.0 + 5..e.1]));
    language_track(tracks, language, max_rank).or(default)
}

/// Reorder one viewer's PMT so the best `language` audio track becomes the program's first
/// audio entry, then recompute the CRC. Every elementary stream, descriptor, PID and the
/// version are kept, so players that start the first audio track start the requested one and
/// can still switch. Only a complete, CRC-valid, single-packet current PMT for `program` (the
/// current PAT program) with a well-formed program descriptor loop is rewritten; any other
/// packet, including a delayed PMT of a previous program, or one already in the preferred
/// order, is left untouched (`false`). Works in place without allocating.
pub fn prefer_audio_track(packet: &mut [u8], language: AudioLanguage, program: u16) -> bool {
    let Ok(packet) = <&mut [u8; N]>::try_from(packet) else {
        return false;
    };
    let Ok(s) = section(packet, 2, 13, Some(program)) else {
        return false;
    };
    let len = s.len();
    let end = len - 4;
    let begin = 12 + ((((s[10] & 15) as usize) << 8) | s[11] as usize);
    // The program descriptor loop must fit program_info_length and parse completely.
    if begin > end || descriptors(&s[12..begin]).is_none() {
        return false;
    }
    let mut pos = begin;
    let mut first_audio = None;
    let mut best: Option<(u8, usize, usize)> = None;
    while pos < end {
        let Some(h) = s.get(pos..pos + 5).filter(|_| pos + 5 <= end) else {
            return false;
        };
        let next = pos + 5 + ((((h[3] & 15) as usize) << 8) | h[4] as usize);
        if next > end {
            return false;
        }
        let desc = &s[pos + 5..next];
        if let Some(codec) = audio_codec(h[0], desc).and_then(|c| c.first) {
            first_audio.get_or_insert(pos);
            let rank = codec_rank(codec);
            if best.is_none_or(|(b, _, _)| rank < b) && language.tagged(desc) {
                best = Some((rank, pos, next));
            }
        }
        pos = next;
    }
    let (Some(first), Some((_, start, stop))) = (first_audio, best) else {
        return false;
    };
    if first == start {
        return false;
    }
    let off = ts_payload_offset(packet).expect("a validated section has a payload");
    let at = off + 1 + packet[off] as usize;
    let sec = &mut packet[at..at + len];
    sec[first..stop].rotate_right(stop - start);
    let crc = mpeg_crc32(&sec[..end]);
    sec[end..].copy_from_slice(&crc.to_be_bytes());
    true
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportLayout {
    pub transport_stream_id: u16,
    pub program_id: u16,
    pub pmt_pid: u16,
    pub pcr_pid: u16,
    pub video_pid: u16,
    pub video_type: u8,
    pub audio: Option<SelectedAudio>,
    /// Source PSI semantics, excluding version, CRC and packet framing/continuity.
    pub semantic_identity: Vec<u8>,
}

#[derive(Default)]
struct DescriptorCodecs {
    // Native selection historically uses the first recognized signal.
    first: Option<AudioCodec>,
    invalid_for_normalization: bool,
    /// A private stream carried an audio descriptor this selector does not decode.
    unrecognized_audio: bool,
    /// EN 300 468 AAC descriptor (tag 0x7c). It agrees with ADTS and LATM.
    aac_descriptor: bool,
}

/// Validate once, retaining the native first match and evidence of invalid audio signaling.
fn descriptors(mut bytes: &[u8]) -> Option<DescriptorCodecs> {
    let mut codec = None;
    let mut invalid_for_normalization = false;
    let mut unrecognized_audio = false;
    let mut aac_descriptor = false;
    while !bytes.is_empty() {
        let len = *bytes.get(1)? as usize;
        let body = bytes.get(2..2 + len)?;
        let signal = match bytes[0] {
            0x6a if body
                .first()
                .is_some_and(|flags| body.len() > (flags & 0xf0).count_ones() as usize) =>
            {
                Some(AudioCodec::Ac3)
            }
            0x7a if body
                .first()
                .is_some_and(|flags| body.len() > (flags & 0xf7).count_ones() as usize) =>
            {
                Some(AudioCodec::Eac3)
            }
            0x7b if body.len() >= 5 => Some(AudioCodec::Dts),
            0x05 if body.len() >= 4 => match &body[..4] {
                b"AC-3" => Some(AudioCodec::Ac3),
                b"EAC3" => Some(AudioCodec::Eac3),
                b"DTS1" | b"DTS2" | b"DTS3" => Some(AudioCodec::Dts),
                b"Opus" | b"AC-4" | b"DTSH" | b"DTS-" => {
                    unrecognized_audio = true;
                    None
                }
                _ => None,
            },
            // DVB AAC descriptor (EN 300 468 tag 0x7c). On ADTS or LATM it
            // describes that stream. On a private PES it names AAC this
            // selector does not decode.
            0x7c => {
                aac_descriptor = true;
                None
            }
            // Extension descriptor (tag 0x7f). The first selector byte is the
            // extension identifier (EN 300 468 table 109). Only identifiers that
            // name an audio codec count. 0x20 is TTML subtitles (EN 303 560),
            // and other extensions are private data.
            0x7f => {
                if matches!(body.first().copied(), Some(0x0e | 0x0f | 0x15 | 0x21)) {
                    unrecognized_audio = true;
                }
                None
            }
            0x05 | 0x6a | 0x7a | 0x7b => {
                invalid_for_normalization = true;
                None
            }
            _ => None,
        };
        if let Some(signal) = signal {
            invalid_for_normalization |= codec.is_some_and(|first| first != signal);
            codec = codec.or(Some(signal));
        }
        bytes = &bytes[2 + len..];
    }
    Some(DescriptorCodecs {
        first: codec,
        invalid_for_normalization,
        unrecognized_audio,
        aac_descriptor,
    })
}

/// ATSC A/53 stream types that name their codec directly. FFmpeg's default
/// MPEG-TS mux writes AC3 as 0x81 (the DVB 0x06 route needs `system_b`).
fn atsc_audio(ty: u8) -> Option<AudioCodec> {
    match ty {
        0x81 => Some(AudioCodec::Ac3),
        0x87 => Some(AudioCodec::Eac3),
        _ => None,
    }
}

fn audio_codec(ty: u8, desc: &[u8]) -> Option<DescriptorCodecs> {
    let mut private = descriptors(desc)?;
    let explicit = match ty {
        0x0f => Some(AudioCodec::AdtsAac),
        0x11 => Some(AudioCodec::LatmAac),
        0x03 | 0x04 => Some(AudioCodec::MpegAudio),
        0x06 => {
            private.unrecognized_audio |= private.aac_descriptor;
            return Some(private);
        }
        _ => atsc_audio(ty),
    };
    private.invalid_for_normalization |= private
        .first
        .is_some_and(|signal| explicit.is_some_and(|codec| signal != codec));
    // Opus, AC-4, and DTS-HD registrations do not set `first`, so the comparison
    // above cannot see them contradict a stream type that already names its codec.
    private.invalid_for_normalization |= explicit.is_some() && private.unrecognized_audio;
    // The AAC descriptor matches ADTS and LATM. On another named type it conflicts.
    private.invalid_for_normalization |= private.aac_descriptor
        && explicit
            .is_some_and(|codec| !matches!(codec, AudioCodec::AdtsAac | AudioCodec::LatmAac));
    private.first = explicit;
    Some(private)
}

#[derive(Debug)]
enum PsiError {
    Invalid,
    Unsupported,
}

fn section(packet: &[u8; N], id: u8, min: usize, program: Option<u16>) -> Result<&[u8], PsiError> {
    use PsiError::*;
    if packet[0] != 0x47 || packet[1] & 0x80 != 0 || packet[3] & 0xc0 != 0 {
        return Err(Invalid);
    }
    let off = ts_payload_offset(packet).ok_or(Invalid)?;
    if packet[1] & 0x40 == 0 {
        return Err(Unsupported);
    }
    let start = off + 1 + packet[off] as usize;
    let header = packet.get(start..start + 3).ok_or(Invalid)?;
    if header[0] != id || header[1] & 0xf0 != 0xb0 {
        return Err(Invalid);
    }
    let len = (((header[1] & 15) as usize) << 8) | header[2] as usize;
    if len < min || len > 1021 {
        return Err(Invalid);
    }
    // Reject a header for another program or a future table before classifying a fragment as
    // unsupported. Neither is evidence that our current program changed transport layout.
    if packet.get(start + 5).is_none_or(|flags| flags & 1 == 0) {
        return Err(Invalid);
    }
    if let Some(program) = program {
        let bytes = packet.get(start + 3..start + 5).ok_or(Invalid)?;
        if u16::from_be_bytes([bytes[0], bytes[1]]) != program {
            return Err(Invalid);
        }
    }
    let end = start + 3 + len;
    let s = packet.get(start..end).ok_or(Unsupported)?;
    if s[5] & 1 == 0 || mpeg_crc32(s) != 0 {
        return Err(Invalid);
    }
    if s[6] != 0 || s[7] != 0 || packet[off] != 0 || packet[end..].iter().any(|b| *b != 0xff) {
        return Err(Unsupported);
    }
    Ok(s)
}

fn pid(bytes: &[u8]) -> u16 {
    ((bytes[0] as u16 & 31) << 8) | bytes[1] as u16
}

pub(crate) fn complete_pat(packet: &[u8]) -> bool {
    packet
        .try_into()
        .is_ok_and(|packet| section(packet, 0x00, 9, None).is_ok())
}

/// True when a PMT elementary stream entry describes a recognized audio codec.
pub(crate) fn is_pmt_audio_stream(stream_type: u8, desc: &[u8]) -> bool {
    audio_codec(stream_type, desc)
        .is_some_and(|codec| codec.first.is_some() && !codec.unrecognized_audio)
}

/// First recognized audio PID in a complete PMT whose entries can all be identified as audio.
/// An unknown stream type may carry video, so it cannot establish an audio-only program.

pub(crate) fn audio_only_pmt_pid(packet: &[u8], program: u16) -> Option<u16> {
    let section = section(packet.try_into().ok()?, 0x02, 13, Some(program)).ok()?;
    let start = 12 + ((((section[10] & 15) as usize) << 8) | section[11] as usize);
    let mut entries = section.get(start..section.len() - 4)?;
    descriptors(&section[12..start])?;
    let mut audio_pid = None;
    while !entries.is_empty() {
        let [ty, pid_hi, pid_lo, len_hi, len_lo, rest @ ..] = entries else {
            return None;
        };
        let len = (((len_hi & 15) as usize) << 8) | *len_lo as usize;
        let (desc, remaining) = rest.split_at_checked(len)?;
        let codec = audio_codec(*ty, desc)?;
        let pid = pid(&[*pid_hi, *pid_lo]);
        if codec.first.is_none()
            || codec.invalid_for_normalization
            || !(0x20..0x1fff).contains(&pid)
        {
            return None;
        }
        audio_pid.get_or_insert(pid);
        entries = remaining;
    }
    audio_pid
}

/// Result of observing one source packet. `changed` requires discarding an unfinished HLS run
/// and refreshing the video/table cache from `tables` before accepting another access point.
pub struct AudioPacket {
    pub packet: Option<[u8; N]>,
    pub changed: bool,
    /// Tables went from unknown to known (a usable PMT, or PSI that disables selection), so
    /// [`LiveAudioSelection::selection_for`] stopped returning `None`. Only that transition
    /// sets it; repeated tables stay silent.
    pub resolved: bool,
}

#[derive(Default)]
pub struct LiveAudioSelection {
    layout: LayoutDecision,
    mapping: Option<(u16, u16)>,
    transport_stream_id: Option<u16>,
    pat: Option<[u8; N]>,
    pmt: Option<[u8; N]>,
    source_pmt: Option<Vec<u8>>,
    removed: Vec<u16>,
    pcr: Option<u16>,
    effective: Option<Vec<u8>>,
    version: u8,
    rewrite: bool,
    output_cc: u8,
    /// Native selection for one HLS variant; survives [`Self::reset`].
    preference: AudioPreference,
    /// The PID the current PMT's native selection kept, if any.
    selected: Option<u16>,
    /// Selected ADTS PID when every elementary stream in the source PMT is audio.
    adts_access_pid: Option<u16>,
    /// PAT/PMT evidence that disables native selection (several programs, unsupported PSI).
    /// Kept apart from the stricter normalization `layout`, which other packets (scrambling,
    /// reserved PMT PIDs) can mark unsupported without telling native selection anything.
    native_disabled: bool,
}

impl LiveAudioSelection {
    /// Native selection that prefers `language` (see [`Self::selection_for`]).
    pub fn with_language(language: AudioLanguage) -> Self {
        Self::with_preference(AudioPreference::Language(language))
    }

    pub fn with_preference(preference: AudioPreference) -> Self {
        Self {
            preference,
            ..Self::default()
        }
    }

    /// Whether native selection has decided: a usable PMT, or PAT/PMT that disables it.
    fn tables_known(&self) -> bool {
        self.source_pmt.is_some() || self.native_disabled
    }

    /// For an [`AudioPreference::Track`] selection: known tables no longer offer that PID as
    /// a recognized audio track (or disable selection), so the output cannot carry it.
    pub fn track_lost(&self) -> bool {
        match self.preference {
            AudioPreference::Track(pid) => self.tables_known() && self.selected != Some(pid),
            _ => false,
        }
    }

    pub fn layout(&self) -> LayoutDecision {
        self.layout.clone()
    }

    pub fn reset(&mut self) {
        *self = Self {
            preference: self.preference,
            ..Self::default()
        };
    }

    /// The audio PID native selection keeps under the current PMT for `language` (`None` is
    /// the default policy): `None` while no usable PMT is known yet, `Some(None)` when audio
    /// passes through unchanged (no ADTS AAC and no match, or PSI that disables selection).
    pub fn selection_for(&self, language: Option<AudioLanguage>) -> Option<Option<u16>> {
        let Some(s) = self.source_pmt.as_deref() else {
            return self.native_disabled.then_some(None);
        };
        let begin = 12 + ((((s[10] & 15) as usize) << 8) | s[11] as usize);
        let mut entries = Vec::new();
        let mut pos = begin;
        while pos + 5 <= s.len() {
            let next = pos + 5 + ((((s[pos + 3] & 15) as usize) << 8) | s[pos + 4] as usize);
            if next > s.len() {
                break;
            }
            let codec = audio_codec(s[pos], &s[pos + 5..next]).and_then(|c| c.first);
            entries.push((pos, next, pid(&s[pos + 1..]), codec));
            pos = next;
        }
        let preference = language.map_or(AudioPreference::Default, AudioPreference::Language);
        Some(native_selection(&entries, s, preference))
    }

    pub fn pcr_pid(&self) -> Option<u16> {
        self.pcr
    }

    /// A clean MPEG audio PES start on the selected ADTS PID of a confirmed audio-only program.
    pub fn is_adts_access_point(&self, packet: &[u8; N]) -> bool {
        let Some(pid) = self.adts_access_pid else {
            return false;
        };
        if packet[0] != 0x47
            || packet[1] & 0xc0 != 0x40
            || packet[3] & 0xc0 != 0
            || ts_pid(packet) != pid
        {
            return false;
        }
        ts_payload_offset(packet)
            .and_then(|offset| packet.get(offset..offset + 4))
            .is_some_and(|prefix| matches!(prefix, [0, 0, 1, 0xc0..=0xdf]))
    }

    pub fn tables(&self) -> impl Iterator<Item = &[u8; N]> {
        self.pat.iter().chain(self.pmt.iter())
    }

    fn disable(&mut self) -> bool {
        let changed = self.pmt.is_some() || !self.removed.is_empty();
        self.pmt = None;
        self.source_pmt = None;
        self.removed.clear();
        self.pcr = None;
        self.effective = None;
        self.rewrite = false;
        self.selected = None;
        self.adts_access_pid = None;
        changed
    }

    pub fn observe(&mut self, mut packet: [u8; N]) -> AudioPacket {
        // Inspect the original packet, including payload on PIDs the native filter drops.
        // This metadata never changes the legacy packet return value or rewrite rules.
        let mut resolved = false;
        if packet[3] & 0xc0 != 0 {
            // Normalization evidence only: native selection still waits for PAT/PMT.
            self.layout = LayoutDecision::Unsupported;
        }
        let source_pid = ts_pid(&packet);
        let mut changed = false;
        if source_pid == 0 {
            let known = self.tables_known();
            match section(&packet, 0, 9, None) {
                Ok(s) => {
                    let entries = &s[8..s.len() - 4];
                    if entries.len() % 4 != 0 {
                        return AudioPacket {
                            packet: None,
                            changed: false,
                            resolved,
                        };
                    }
                    let programs: Vec<_> = entries
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .filter(|e| e[0] != 0 || e[1] != 0)
                        .map(|e| (u16::from_be_bytes([e[0], e[1]]), pid(&e[2..])))
                        .collect();
                    if programs.len() != 1 {
                        self.layout = LayoutDecision::Unsupported;
                        changed = self.disable();
                        self.native_disabled = true;
                        self.mapping = None;
                        self.transport_stream_id = None;
                        self.pat = None;
                    } else {
                        let transport_stream_id = u16::from_be_bytes([s[3], s[4]]);
                        if self.mapping != Some(programs[0])
                            || self.transport_stream_id != Some(transport_stream_id)
                        {
                            self.layout = LayoutDecision::Pending;
                            changed = self.disable();
                            self.native_disabled = false;
                            self.mapping = Some(programs[0]);
                            self.transport_stream_id = Some(transport_stream_id);
                        }
                        self.pat = Some(packet);
                        if programs[0].1 < 0x20 || programs[0].1 == 0x1fff {
                            // No usable PMT can arrive on a reserved PID: selection is off.
                            self.layout = LayoutDecision::Unsupported;
                            self.native_disabled = true;
                        }
                    }
                }
                Err(PsiError::Unsupported) => {
                    self.layout = LayoutDecision::Unsupported;
                    changed = self.disable();
                    self.native_disabled = true;
                    self.mapping = None;
                    self.transport_stream_id = None;
                    self.pat = None;
                }
                Err(PsiError::Invalid) => {
                    // Preserve legacy passthrough until strict PSI has been established.
                    if self.pat.is_some() {
                        return AudioPacket {
                            packet: None,
                            changed: false,
                            resolved,
                        };
                    }
                }
            }
            resolved |= !known && self.tables_known();
        } else if self.mapping.is_some_and(|(_, p)| p == source_pid)
            && ts_payload_offset(&packet).is_some()
        {
            let known = self.tables_known();
            match self.update_pmt(&packet) {
                Ok(different) => {
                    changed = different;
                    self.native_disabled = false;
                    if let Some(pmt) = self.pmt {
                        packet = pmt;
                    }
                }
                Err(PsiError::Unsupported) => {
                    self.layout = LayoutDecision::Unsupported;
                    changed = self.disable();
                    self.native_disabled = true;
                }
                Err(PsiError::Invalid) => {
                    return AudioPacket {
                        packet: None,
                        changed: false,
                        resolved,
                    };
                }
            }
            resolved |= !known && self.tables_known();
        } else if self.removed.contains(&source_pid) {
            let timing = ts_timing(&packet);
            if Some(source_pid) == self.pcr && (timing.pcr.is_some() || timing.discontinuity) {
                // Retain the full bounded adaptation field, replacing PES with stuffing.
                let len = packet[4] as usize;
                if packet[3] & 0x20 == 0 || len == 0 || len > 183 {
                    return AudioPacket {
                        packet: None,
                        changed,
                        resolved,
                    };
                }
                packet[1] &= !0x40;
                packet[3] = 0x20;
                packet[4] = 183;
                packet[5 + len..].fill(0xff);
            } else {
                return AudioPacket {
                    packet: None,
                    changed,
                    resolved,
                };
            }
        }
        AudioPacket {
            packet: Some(packet),
            changed,
            resolved,
        }
    }

    fn update_pmt(&mut self, packet: &[u8; N]) -> Result<bool, PsiError> {
        use PsiError::*;
        let s = section(packet, 2, 13, self.mapping.map(|m| m.0))?;
        if Some(u16::from_be_bytes([s[3], s[4]])) != self.mapping.map(|m| m.0) {
            return Err(Invalid);
        }
        let end = s.len() - 4;
        let info = (((s[10] & 15) as usize) << 8) | s[11] as usize;
        let begin = 12 + info;
        if begin > end {
            return Err(Invalid);
        }
        let mut invalid_audio = descriptors(s.get(12..begin).ok_or(Invalid)?)
            .ok_or(Invalid)?
            .invalid_for_normalization;
        let mut unrecognized_private_audio = false;
        let mut pos = begin;
        let mut entries = Vec::new();
        while pos < end {
            let h = s
                .get(pos..pos + 5)
                .filter(|_| pos + 5 <= end)
                .ok_or(Invalid)?;
            let len = (((h[3] & 15) as usize) << 8) | h[4] as usize;
            let next = pos + 5 + len;
            if next > end {
                return Err(Invalid);
            }
            let codec = audio_codec(h[0], &s[pos + 5..next]).ok_or(Invalid)?;
            invalid_audio |= codec.invalid_for_normalization;
            let es_pid = pid(&h[1..]);
            unrecognized_private_audio |= h[0] == 0x06 && codec.unrecognized_audio;
            if entries.iter().any(|(_, _, p, _)| *p == es_pid) {
                return Err(Unsupported);
            }
            entries.push((pos, next, es_pid, codec.first));
            pos = next;
        }
        self.layout = if invalid_audio {
            LayoutDecision::Unsupported
        } else {
            self.decide_layout(s, &entries, unrecognized_private_audio)
        };
        let selected = native_selection(&entries, s, self.preference);
        // Unknown stream types may carry video. Only enable audio access when the source
        // PMT positively identifies every elementary stream as audio.
        self.adts_access_pid = selected.filter(|&pid| {
            !invalid_audio
                && (0x20..0x1fff).contains(&pid)
                && pid != ts_pid(packet)
                && entries.iter().all(|entry| entry.3.is_some())
                && entries
                    .iter()
                    .any(|entry| entry.2 == pid && entry.3 == Some(AudioCodec::AdtsAac))
        });
        let removed: Vec<_> = entries
            .iter()
            .filter(|e| selected.is_some() && e.3.is_some() && Some(e.2) != selected)
            .map(|e| e.2)
            .collect();
        let mut out = s[..begin].to_vec();
        for (a, b, p, _) in entries {
            if !removed.contains(&p) {
                out.extend_from_slice(&s[a..b]);
            }
        }
        let len = out.len() + 1; // excludes first three bytes, includes CRC
        out[1] = 0xb0 | ((len >> 8) as u8 & 15);
        out[2] = len as u8;
        let upstream_version = (s[5] >> 1) & 31;
        out[5] &= 0xc1; // effective content comparison excludes upstream version and CRC
        let mut source_content = s[..end].to_vec();
        source_content[5] &= 0xc1;
        let different = self.source_pmt.as_ref() != Some(&source_content);
        if self.effective.as_ref() != Some(&out) {
            self.version = if self.effective.is_some() {
                (self.version + 1) & 31
            } else {
                (upstream_version + u8::from(!removed.is_empty())) & 31
            };
        }
        self.effective = Some(out.clone());
        self.rewrite = selected.is_some();
        if !self.rewrite {
            // Passthrough restores the source version too; use it as the baseline if AAC returns.
            self.version = upstream_version;
        }
        out[5] |= self.version << 1;
        let crc = mpeg_crc32(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        let mut rewritten = [0xff; N];
        rewritten[..4].copy_from_slice(&packet[..4]);
        rewritten[3] = (rewritten[3] & 0x0f) | 0x10;
        rewritten[4] = 0;
        rewritten[5..5 + out.len()].copy_from_slice(&out);
        self.pmt = Some(if self.rewrite { rewritten } else { *packet });
        self.source_pmt = Some(source_content);
        self.removed = removed;
        self.selected = selected;
        self.pcr = Some(pid(&s[8..]));
        Ok(different)
    }

    /// Consume the same validated descriptor/ES parse as the native rewriter.
    fn decide_layout(
        &self,
        s: &[u8],
        entries: &[(usize, usize, u16, Option<AudioCodec>)],
        unrecognized_private_audio: bool,
    ) -> LayoutDecision {
        use LayoutDecision::*;
        let (Some((program_id, pmt_pid)), Some(transport_stream_id)) =
            (self.mapping, self.transport_stream_id)
        else {
            return Pending;
        };
        if pmt_pid < 0x20 || pmt_pid == 0x1fff {
            return Unsupported;
        }
        let pcr_pid = pid(&s[8..]);
        if !entries.iter().any(|e| e.2 == pcr_pid)
            || entries
                .iter()
                .any(|e| e.2 < 0x20 || e.2 == 0x1fff || e.2 == pmt_pid)
        {
            return Unsupported;
        }
        let mut video = None;
        let mut audio = None;
        let mut best_rank = u8::MAX;
        let mut has_dts = false;
        for &(a, _, es_pid, codec) in entries {
            let ty = s[a];
            if matches!(ty, 0x02 | 0x1b | 0x24) {
                if video.replace((es_pid, ty)).is_some() {
                    return Unsupported;
                }
            } else if !matches!(ty, 0x03 | 0x04 | 0x06 | 0x0f | 0x11 | 0x81 | 0x87
                | 0x05 | 0x0a..=0x0e | 0x15..=0x19)
            {
                // Only known audio or data (private sections, DSM-CC, auxiliary,
                // metadata) may accompany video. Unknown types can contain A/V.
                return Unsupported;
            }
            match codec {
                Some(AudioCodec::Dts) => has_dts = true,
                Some(codec) => {
                    let rank = codec_rank(codec);
                    if rank < best_rank {
                        best_rank = rank;
                        audio = Some(SelectedAudio { pid: es_pid, codec });
                    }
                }
                None => {} // Includes private PES without an audio descriptor.
            }
        }
        let Some((video_pid, video_type)) = video else {
            return Unsupported;
        };
        // DTS and private audio we cannot decode are skipped when a supported
        // track remains, and reject the program when they are the only audio.
        if audio.is_none() && (has_dts || unrecognized_private_audio) {
            return Unsupported;
        }
        let mut semantic_identity = Vec::with_capacity(s.len() + 4);
        semantic_identity.extend_from_slice(&transport_stream_id.to_be_bytes());
        semantic_identity.extend_from_slice(&pmt_pid.to_be_bytes());
        semantic_identity.extend_from_slice(&s[..s.len() - 4]);
        semantic_identity[9] &= 0xc1; // PMT byte 5, after the four identity bytes
        Supported(TransportLayout {
            transport_stream_id,
            program_id,
            pmt_pid,
            pcr_pid,
            video_pid,
            video_type,
            audio,
            semantic_identity,
        })
    }

    /// Assign continuity to actual emitted PMT payloads, including injected prefixes.
    pub fn emitted(&mut self, bytes: &mut [u8]) {
        if !self.rewrite {
            return;
        }
        for packet in bytes.as_chunks_mut::<N>().0 {
            if self.mapping.is_some_and(|(_, p)| p == ts_pid(packet)) {
                let cc = if packet[3] & 0x10 != 0 {
                    let cc = self.output_cc;
                    self.output_cc = (self.output_cc + 1) & 15;
                    cc
                } else {
                    self.output_cc.wrapping_sub(1) & 15
                };
                packet[3] = (packet[3] & 0xf0) | cc;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestEntries<'a> = &'a [(u8, u16, &'a [u8])];
    type AudioSelectionCase<'a> = (TestEntries<'a>, u16, AudioCodec);
    type RejectionCase<'a> = (&'a str, TestEntries<'a>);

    fn table(pid: u16, mut s: Vec<u8>) -> [u8; N] {
        let len = s.len() + 1;
        s[1] = 0xb0 | (len >> 8) as u8;
        s[2] = len as u8;
        s.extend_from_slice(&mpeg_crc32(&s).to_be_bytes());
        let mut p = [0xff; N];
        p[..5].copy_from_slice(&[0x47, 0x40 | (pid >> 8) as u8, pid as u8, 0x10, 0]);
        p[5..5 + s.len()].copy_from_slice(&s);
        p
    }
    fn pat(program: u16, pmt: u16) -> [u8; N] {
        table(
            0,
            vec![
                0,
                0xb0,
                0,
                0,
                1,
                0xc1,
                0,
                0,
                (program >> 8) as u8,
                program as u8,
                0xe0 | (pmt >> 8) as u8,
                pmt as u8,
            ],
        )
    }
    fn pmt(version: u8, entries: &[(u8, u16, &[u8])]) -> [u8; N] {
        let mut s = vec![
            2,
            0xb0,
            0,
            0,
            1,
            0xc1 | version << 1,
            0,
            0,
            0xe1,
            1,
            0xf0,
            3,
            0x52,
            1,
            0xab,
        ];
        for (ty, p, d) in entries {
            s.extend_from_slice(&[*ty, 0xe0 | (p >> 8) as u8, *p as u8, 0xf0, d.len() as u8]);
            s.extend_from_slice(d);
        }
        table(256, s)
    }
    fn source() -> [u8; N] {
        pmt(
            31,
            &[
                (0x1b, 257, &[]),
                (3, 258, &[]),
                (15, 259, &[0x0a, 4, b'e', b'n', b'g', 0]),
            ],
        )
    }
    fn state() -> LiveAudioSelection {
        let mut st = LiveAudioSelection::default();
        st.observe(pat(1, 256));
        st.observe(source());
        st
    }
    fn es_pids(packet: &[u8; N]) -> Vec<u16> {
        let s = section(packet, 2, 13, None).unwrap();
        let mut pos = 12 + (((s[10] & 15) as usize) << 8 | s[11] as usize);
        let mut out = Vec::new();
        while pos < s.len() - 4 {
            out.push(pid(&s[pos + 1..]));
            pos += 5 + (((s[pos + 3] & 15) as usize) << 8 | s[pos + 4] as usize);
        }
        out
    }
    fn elementary(pid: u16) -> [u8; N] {
        let mut p = [0xff; N];
        p[..4].copy_from_slice(&[0x47, (pid >> 8) as u8, pid as u8, 0x10]);
        p
    }
    fn repair(mut p: [u8; N]) -> [u8; N] {
        let end = 8 + (((p[6] & 15) as usize) << 8 | p[7] as usize);
        let crc = mpeg_crc32(&p[5..end - 4]);
        p[end - 4..end].copy_from_slice(&crc.to_be_bytes());
        p
    }

    #[test]
    fn pat_transport_switch_invalidates_selection_but_version_repeat_does_not() {
        let mut st = state();
        let cached = st.pmt;
        let mut repeated = pat(1, 256);
        repeated[10] = 0xc7;
        repeated = repair(repeated);
        assert!(!st.observe(repeated).changed);
        assert_eq!(st.pmt, cached);
        let mut switched = repeated;
        switched[9] = 2; // same program/PMT mapping, different transport_stream_id
        switched = repair(switched);
        assert!(st.observe(switched).changed);
        assert!(st.pmt.is_none());
        assert_eq!(st.pcr_pid(), None);
        assert_eq!(st.tables().copied().collect::<Vec<_>>(), vec![switched]);
        let audio = elementary(258);
        assert_eq!(st.observe(audio).packet, Some(audio));
        let fresh = pmt(17, &[(0x1b, 257, &[]), (3, 258, &[])]);
        assert_eq!(st.observe(fresh).packet, Some(fresh));
        assert_eq!(
            st.tables().copied().collect::<Vec<_>>(),
            vec![switched, fresh]
        );
    }

    #[test]
    fn losing_adts_restores_original_pmt_adaptation_version_and_es_passthrough() {
        let mut st = state();
        let plain = pmt(
            17,
            &[
                (0x1b, 257, &[]),
                (3, 258, &[]),
                (0x11, 259, &[]),
                (6, 260, &[]),
            ],
        );
        let mut original = [0xff; N];
        original[..4].copy_from_slice(&plain[..4]);
        original[3] = 0x39;
        original[4] = 2;
        original[5] = 0;
        original[7..].copy_from_slice(&plain[4..N - 3]);
        let result = st.observe(original);
        assert!(result.changed);
        assert_eq!(result.packet, Some(original));
        assert_eq!(st.pmt, Some(original));
        let mut emitted = original;
        st.emitted(&mut emitted);
        assert_eq!(emitted, original);
        let repeat = st.observe(original);
        assert!(!repeat.changed);
        assert_eq!(repeat.packet, Some(original));
        for pid in [258, 259, 260] {
            let audio = elementary(pid);
            assert_eq!(st.observe(audio).packet, Some(audio));
        }
    }

    #[test]
    fn selection_preserves_program_and_retained_es_descriptors() {
        let mut st = state();
        let out = st.observe(source()).packet.unwrap();
        assert_eq!(es_pids(&out), vec![257, 259]);
        let s = section(&out, 2, 13, None).unwrap();
        assert_eq!(&s[12..15], &[0x52, 1, 0xab]);
        assert_eq!(&s[25..31], &[0x0a, 4, b'e', b'n', b'g', 0]);
        assert_eq!((s[5] >> 1) & 31, 0);
        assert!(st.observe(elementary(258)).packet.is_none());
        assert!(st.observe(elementary(259)).packet.is_some());
    }

    #[test]
    fn private_descriptor_signals_are_bounded_and_unknown_private_survives() {
        let cases: &[(u8, &[u8], bool)] = &[
            (6, &[], true),
            (6, &[0x6a, 0], true),
            (6, &[0x6a, 1, 0], false),
            (6, &[0x7a, 1, 0], false),
            (6, &[0x7b, 5, 0, 0, 0, 0, 0], false),
            (6, &[5, 4, b'A', b'C', b'-', b'3'], false),
            (6, &[5, 4, b'E', b'A', b'C', b'3'], false),
            (6, &[5, 4, b'D', b'T', b'S', b'1'], false),
            (6, &[5, 4, b'N', b'O', b'N', b'E'], true),
            (0x11, &[], false),
            (0x81, &[], false),
            (0x81, &[0x0a, 4, b'e', b'n', b'g', 0], false),
            (0x87, &[], false),
        ];
        for (ty, desc, retained) in cases {
            let mut st = LiveAudioSelection::default();
            st.observe(pat(1, 256));
            let out = st
                .observe(pmt(0, &[(15, 259, &[]), (*ty, 258, desc)]))
                .packet
                .unwrap();
            assert_eq!(
                es_pids(&out).contains(&258),
                *retained,
                "descriptor {desc:?}"
            );
        }
    }

    #[test]
    fn invalid_tables_cannot_replace_known_good_selection() {
        let mutations: &[fn(&mut [u8; N])] = &[
            |p| p[25] ^= 1, // CRC corruption
            |p| {
                p[9] = 2;
                *p = repair(*p);
            }, // wrong program
            |p| {
                p[10] &= !1;
                *p = repair(*p);
            }, // not current
            |p| p[4] = 184, // pointer outside packet
            |p| {
                p[18] = 180;
                *p = repair(*p);
            }, // program descriptor bounds
            |p| {
                p[34] = 255;
                *p = repair(*p);
            }, // ES descriptor length bounds
        ];
        for (i, mutate) in mutations.iter().enumerate() {
            let mut st = state();
            let before = st.pmt;
            let mut bad = source();
            mutate(&mut bad);
            let result = st.observe(bad);
            assert!(!result.changed, "mutation {i}");
            assert_eq!(st.pmt, before);
            assert!(st.observe(elementary(258)).packet.is_none());
        }
    }

    #[test]
    fn unsupported_psi_disables_filter_and_drops_cached_rewrite() {
        let mutations: &[fn(&mut [u8; N])] = &[
            |p| p[1] &= !0x40, // continuation
            |p| {
                p[7] = 200;
            }, // fragmented section
            |p| {
                p[11] = 1;
                *p = repair(*p);
            }, // section_number
            |p| {
                p[12] = 1;
                *p = repair(*p);
            }, // last_section_number
            |p| {
                let end = 8 + p[7] as usize;
                p[end] = 0;
            }, // another section after CRC
        ];
        for mutate in mutations {
            let mut st = state();
            let mut bad = source();
            mutate(&mut bad);
            assert!(st.observe(bad).changed);
            assert!(st.pmt.is_none());
            assert!(st.observe(elementary(258)).packet.is_some());
        }
        let mut st = state();
        let multiple = table(
            0,
            vec![0, 0xb0, 0, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0, 0, 2, 0xe2, 0],
        );
        assert!(st.observe(multiple).changed);
        assert!(st.mapping.is_none());
        assert!(st.pmt.is_none());
    }

    #[test]
    fn remap_and_program_change_require_fresh_matching_pmt() {
        for mapping in [(1, 300), (2, 256)] {
            let mut st = state();
            assert!(st.observe(pat(mapping.0, mapping.1)).changed);
            assert!(st.pmt.is_none());
            assert!(st.removed.is_empty());
            st.observe(source());
            assert!(st.pmt.is_none());
        }
    }

    #[test]
    fn repeats_keep_version_and_content_changes_increment_modulo_32() {
        let mut st = state();
        let first = st.pmt.unwrap();
        assert!(!st.observe(source()).changed);
        assert_eq!(st.pmt.unwrap(), first);
        let changed = pmt(31, &[(0x1b, 257, &[]), (3, 258, &[]), (15, 260, &[])]);
        assert!(st.observe(changed).changed);
        assert_eq!((st.pmt.unwrap()[10] >> 1) & 31, 1);
        let version_only = pmt(0, &[(0x1b, 257, &[]), (3, 258, &[]), (15, 260, &[])]);
        assert!(!st.observe(version_only).changed);
        assert_eq!((st.pmt.unwrap()[10] >> 1) & 31, 1);
        let removed = pmt(1, &[(0x1b, 257, &[]), (3, 258, &[])]);
        assert!(st.observe(removed).changed);
        assert!(st.removed.is_empty());
        assert_eq!(es_pids(&st.pmt.unwrap()), vec![257, 258]);
    }

    #[test]
    fn wrong_program_or_noncurrent_fragment_cannot_disable_known_good_selection() {
        for noncurrent in [false, true] {
            let mut st = state();
            let before = st.pmt;
            let mut bad = source();
            bad[7] = 200; // unsupported fragmented length
            if noncurrent {
                bad[10] &= !1;
            } else {
                bad[9] = 2;
            }
            let result = st.observe(bad);
            assert!(!result.changed);
            assert_eq!(st.pmt, before);
            assert!(st.observe(elementary(258)).packet.is_none());
        }
    }

    #[test]
    fn single_adts_track_still_counts_injected_pmt_payloads() {
        let mut st = LiveAudioSelection::default();
        st.observe(pat(1, 256));
        let original = pmt(7, &[(0x1b, 257, &[]), (15, 259, &[])]);
        let normalized = st.observe(original).packet.unwrap();
        assert_eq!((normalized[10] >> 1) & 31, 7); // unchanged content retains source version
        let mut emitted = normalized.repeat(2);
        st.emitted(&mut emitted);
        assert_eq!(emitted[N + 3] & 15, 1);
    }

    #[test]
    fn no_audio_or_no_adts_keeps_original_table_and_es_packets() {
        for entries in [
            vec![(0x1b, 257, &[][..])],
            vec![(0x11, 258, &[][..]), (3, 259, &[][..]), (6, 260, &[][..])],
        ] {
            let mut st = LiveAudioSelection::default();
            st.observe(pat(1, 256));
            let original = pmt(3, &entries);
            assert_eq!(st.observe(original).packet, Some(original));
            for (_, pid, _) in entries {
                let input = elementary(pid);
                assert_eq!(st.observe(input).packet, Some(input));
            }
        }
    }

    #[test]
    fn pmt_adaptation_only_packets_hold_last_emitted_payload_counter() {
        let mut st = state();
        let mut payload = st.pmt.unwrap();
        st.emitted(&mut payload);
        let mut adaptation = elementary(256);
        adaptation[3] = 0x29;
        adaptation[4] = 183;
        adaptation[5] = 0;
        st.emitted(&mut adaptation);
        assert_eq!(adaptation[3] & 15, 0);
        let mut next = st.pmt.unwrap();
        st.emitted(&mut next);
        assert_eq!(next[3] & 15, 1);
    }

    #[test]
    fn emitted_prefix_and_repeated_pmt_share_payload_continuity() {
        let mut st = state();
        let p = st.pmt.unwrap();
        let mut out = p.repeat(18);
        st.emitted(&mut out);
        let cc: Vec<_> = out.as_chunks::<N>().0.iter().map(|p| p[3] & 15).collect();
        assert_eq!(
            cc,
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 0, 1]
        );
        let mut next = p;
        st.emitted(&mut next);
        assert_eq!(next[3] & 15, 2);
    }

    fn layout_state(entries: &[(u8, u16, &[u8])]) -> LiveAudioSelection {
        let mut st = LiveAudioSelection::default();
        st.observe(pat(1, 256));
        st.observe(pmt(0, entries));
        st
    }

    fn normalization_policy_layout(entries: &[(u8, u16, &[u8])]) -> LayoutDecision {
        layout_state(entries).layout()
    }

    #[test]
    fn normalization_policy_selects_aac_then_first_supported_audio() {
        let cases: &[AudioSelectionCase<'_>] = &[
            (
                &[
                    (0x1b, 257, &[]),
                    (3, 258, &[]),
                    (6, 260, &[0x6a, 1, 0]),
                    (15, 259, &[]),
                ],
                259,
                AudioCodec::AdtsAac,
            ),
            // With no AAC, choose the first supported entry in PMT order.
            (
                &[(0x1b, 257, &[]), (3, 258, &[]), (6, 260, &[0x6a, 1, 0])],
                258,
                AudioCodec::MpegAudio,
            ),
            (
                &[(0x1b, 257, &[]), (6, 260, &[0x6a, 1, 0]), (3, 258, &[])],
                260,
                AudioCodec::Ac3,
            ),
        ];
        for (entries, selected_pid, codec) in cases {
            let LayoutDecision::Supported(layout) = normalization_policy_layout(entries) else {
                panic!("expected supported layout for {entries:?}");
            };
            assert_eq!(
                layout.audio,
                Some(SelectedAudio {
                    pid: *selected_pid,
                    codec: *codec
                })
            );
        }
    }

    #[test]
    fn normalization_policy_maps_both_mpeg_stream_types_without_layer_claims() {
        for ty in [0x03, 0x04] {
            let LayoutDecision::Supported(layout) =
                normalization_policy_layout(&[(0x1b, 257, &[]), (ty, 258, &[])])
            else {
                panic!("expected MPEG audio stream type {ty:#x} to be supported");
            };
            assert_eq!(
                layout.audio,
                Some(SelectedAudio {
                    pid: 258,
                    codec: AudioCodec::MpegAudio
                })
            );
        }
    }

    #[test]
    fn normalization_policy_accepts_video_only_with_known_video() {
        let LayoutDecision::Supported(layout) = normalization_policy_layout(&[(0x1b, 257, &[])])
        else {
            panic!("known H.264 video without audio should be supported");
        };
        assert_eq!(layout.video_pid, 257);
        assert_eq!(layout.video_type, 0x1b);
        assert_eq!(layout.audio, None);
    }

    #[test]
    fn normalization_policy_accepts_each_supported_video_stream_type() {
        for video_type in [0x02, 0x1b, 0x24] {
            let LayoutDecision::Supported(layout) =
                normalization_policy_layout(&[(video_type, 257, &[]), (15, 258, &[])])
            else {
                panic!("known video stream type {video_type:#x} should be supported");
            };
            assert_eq!(layout.video_type, video_type);
        }
    }

    #[test]
    fn normalization_policy_accepts_private_pids_and_new_audio_vectors() {
        for (vector, codec) in [
            (
                include_bytes!("../../../tests/vectors/media/pmt-aac-private-pids.ts"),
                AudioCodec::AdtsAac,
            ),
            (
                include_bytes!("../../../tests/vectors/media/pmt-eac3-atsc.ts"),
                AudioCodec::Eac3,
            ),
            (
                include_bytes!("../../../tests/vectors/media/pmt-eac3-dvb.ts"),
                AudioCodec::Eac3,
            ),
            (
                include_bytes!("../../../tests/vectors/media/pmt-latm-aac.ts"),
                AudioCodec::LatmAac,
            ),
        ] {
            let mut st = LiveAudioSelection::default();
            for packet in vector.as_chunks::<N>().0 {
                st.observe(*packet);
            }
            let LayoutDecision::Supported(layout) = st.layout() else {
                panic!(
                    "expected a supported {codec:?} layout, got {:?}",
                    st.layout()
                );
            };
            assert_eq!(layout.video_pid, 256);
            assert_eq!(layout.audio, Some(SelectedAudio { pid: 257, codec }));
        }
    }

    #[test]
    fn normalization_policy_allows_private_pes_without_audio() {
        let LayoutDecision::Supported(layout) =
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x06, 258, &[])])
        else {
            panic!("video with an unmarked private PID should be supported");
        };
        assert_eq!(layout.audio, None);
        let language = [0x0a, 4, b'e', b'n', b'g', 0];
        let LayoutDecision::Supported(layout) =
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x06, 258, &language)])
        else {
            panic!("a language descriptor is not an audio descriptor");
        };
        assert_eq!(layout.audio, None);
    }

    #[test]
    fn normalization_policy_treats_non_audio_extension_descriptors_as_private_data() {
        // EN 303 560 TTML subtitles are descriptor 0x7f, extension 0x20.
        // EN 300 468 URI linkage is extension 0x13. Neither names an audio codec.
        for desc in [&[0x7f, 1, 0x20][..], &[0x7f, 1, 0x13][..]] {
            let LayoutDecision::Supported(layout) =
                normalization_policy_layout(&[(0x1b, 257, &[]), (0x06, 258, desc)])
            else {
                panic!("{desc:?} is not an audio codec");
            };
            assert!(layout.audio.is_none(), "{desc:?}");
        }
    }

    #[test]
    fn normalization_policy_rejects_unrecognized_private_audio_when_it_is_the_only_track() {
        let cases: &[(&str, &[u8])] = &[
            ("DVB AAC", &[0x7c, 2, 0x40, 0x15]),
            ("Opus registration", &[0x05, 4, b'O', b'p', b'u', b's']),
            ("DTS-HD", &[0x7f, 1, 0x0e]),
            ("DTS Neural", &[0x7f, 1, 0x0f]),
            ("AC-4", &[0x7f, 2, 0x15, 0x00]),
            ("DTS-UHD", &[0x7f, 1, 0x21]),
        ];
        for (label, desc) in cases {
            assert_eq!(
                normalization_policy_layout(&[(0x1b, 257, &[]), (0x06, 258, desc)]),
                LayoutDecision::Unsupported,
                "{label} must not be treated as video-only"
            );
        }
    }

    #[test]
    fn normalization_policy_skips_unrecognized_private_audio_beside_a_supported_track() {
        let opus = [0x05, 4, b'O', b'p', b'u', b's'];
        let LayoutDecision::Supported(layout) =
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x0f, 258, &[]), (0x06, 259, &opus)])
        else {
            panic!("Opus beside ADTS AAC should stay supported");
        };
        assert_eq!(
            layout.audio,
            Some(SelectedAudio {
                pid: 258,
                codec: AudioCodec::AdtsAac
            })
        );
    }

    #[test]
    fn normalization_policy_prefers_adts_over_eac3_and_latm() {
        let eac3_registration = [0x05, 4, b'E', b'A', b'C', b'3'];
        let eac3 = (0x06, 258, eac3_registration.as_slice());
        let latm = (0x11, 259, &[][..]);
        let adts = (0x0f, 260, &[][..]);
        for (entries, pid, codec) in [
            (vec![eac3, latm, adts], 260, AudioCodec::AdtsAac),
            (vec![eac3, latm], 258, AudioCodec::Eac3),
            (vec![latm, eac3], 259, AudioCodec::LatmAac),
        ] {
            let mut program = vec![(0x1b, 257, &[][..])];
            program.extend(entries);
            let LayoutDecision::Supported(layout) = normalization_policy_layout(&program) else {
                panic!("expected a supported layout for {program:?}");
            };
            assert_eq!(layout.audio, Some(SelectedAudio { pid, codec }));
        }
    }

    #[test]
    fn normalization_policy_rejects_malformed_private_audio_descriptors() {
        let vector = include_bytes!("../../../tests/vectors/media/pmt-malformed-private-audio.ts");
        let mut st = LiveAudioSelection::default();
        for packet in vector.as_chunks::<N>().0 {
            st.observe(*packet);
        }
        assert_eq!(st.layout(), LayoutDecision::Unsupported);

        for desc in [
            &[0x6a, 0][..],
            &[0x7a, 0],
            &[0x7b, 4, 0, 0, 0, 0],
            &[0x05, 3, b'A', b'C', b'-'],
        ] {
            assert_eq!(
                normalization_policy_layout(&[(0x1b, 257, &[]), (0x06, 258, desc)]),
                LayoutDecision::Unsupported,
                "{desc:?}"
            );
        }
    }

    #[test]
    fn normalization_policy_rejects_unusable_or_ambiguous_layouts() {
        let cases: &[RejectionCase<'_>] = &[
            (
                "DTS",
                &[(0x1b, 257, &[]), (6, 258, &[0x7b, 5, 0, 0, 0, 0, 0])],
            ),
            ("audio only", &[(15, 258, &[])]),
            ("multiple videos", &[(0x1b, 257, &[]), (0x02, 261, &[])]),
        ];
        for (label, entries) in cases {
            assert_eq!(
                normalization_policy_layout(entries),
                LayoutDecision::Unsupported,
                "{label}"
            );
        }

        let mut multi_program = LiveAudioSelection::default();
        multi_program.observe(table(
            0,
            vec![0, 0xb0, 0, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0, 0, 2, 0xe2, 0],
        ));
        assert_eq!(multi_program.layout(), LayoutDecision::Unsupported);

        let mut invalid_pcr = layout_state(&[(0x1b, 257, &[]), (15, 258, &[])]);
        let mut bad = pmt(0, &[(0x1b, 257, &[]), (15, 258, &[])]);
        bad[13] = 0xe1; // PMT PCR PID points at an undeclared elementary stream.
        bad[14] = 99;
        bad = repair(bad);
        invalid_pcr.observe(bad);
        assert_eq!(invalid_pcr.layout(), LayoutDecision::Unsupported);

        // PID 259 is a known but excluded subtitle/data stream beside selected AAC.
        let mut scrambled = layout_state(&[(0x1b, 257, &[]), (15, 258, &[]), (0x59, 259, &[])]);
        let mut packet = elementary(259);
        packet[3] |= 0x80;
        scrambled.observe(packet);
        assert_eq!(scrambled.layout(), LayoutDecision::Unsupported);
    }

    #[test]
    fn normalization_policy_rejects_unsupported_audio_stream_type() {
        // The fixture retains declared video PCR; 0x1c is MPEG-4 audio.
        assert_eq!(
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x1c, 258, &[])]),
            LayoutDecision::Unsupported,
            "unsupported MPEG-4 audio must not be mistaken for video-only input"
        );
    }

    #[test]
    fn normalization_policy_rejects_additional_unsupported_video_stream_type() {
        // The fixture retains declared video PCR; 0x20 is an additional MVC video.
        assert_eq!(
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x20, 258, &[])]),
            LayoutDecision::Unsupported,
            "additional MVC video must not be mistaken for data"
        );
    }

    #[test]
    fn normalization_policy_allows_known_private_sections_as_data() {
        // Private sections (0x05) are a known non-audio/data stream type.
        assert!(matches!(
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x05, 258, &[])]),
            LayoutDecision::Supported(_)
        ));
        assert!(matches!(
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x05, 258, &[]), (15, 259, &[])]),
            LayoutDecision::Supported(_)
        ));
        assert_eq!(
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x05, 258, &[]), (0x1c, 259, &[]),]),
            LayoutDecision::Unsupported,
            "unclassified audio alongside known private sections must still reject"
        );
    }

    #[test]
    fn normalization_policy_rejects_conflicting_private_codec_signals_in_any_order() {
        let ac3 = [0x6a, 1, 0];
        let eac3 = [0x7a, 1, 0];
        let dts = [0x7b, 5, 0, 0, 0, 0, 0];
        let ac3_registration = [0x05, 4, b'A', b'C', b'-', b'3'];
        let eac3_registration = [0x05, 4, b'E', b'A', b'C', b'3'];

        let contradictory_descriptors = [
            [ac3.as_slice(), eac3.as_slice()].concat(),
            [eac3.as_slice(), ac3.as_slice()].concat(),
            [ac3.as_slice(), dts.as_slice()].concat(),
            [dts.as_slice(), ac3.as_slice()].concat(),
            [ac3.as_slice(), eac3_registration.as_slice()].concat(),
            [eac3_registration.as_slice(), ac3.as_slice()].concat(),
        ];
        let mut accepted_conflicts = Vec::new();
        for desc in &contradictory_descriptors {
            let without_aac = normalization_policy_layout(&[(0x1b, 257, &[]), (6, 258, desc)]);
            if without_aac != LayoutDecision::Unsupported {
                accepted_conflicts.push(format!("without AAC: {desc:?} => {without_aac:?}"));
            }
            let with_aac =
                normalization_policy_layout(&[(0x1b, 257, &[]), (15, 259, &[]), (6, 258, desc)]);
            if with_aac != LayoutDecision::Unsupported {
                accepted_conflicts.push(format!("with preferred AAC: {desc:?} => {with_aac:?}"));
            }
        }
        assert!(
            accepted_conflicts.is_empty(),
            "conflicting descriptor and registration signals must reject in every order: {accepted_conflicts:?}"
        );

        // Identical AC3 evidence from a registration and AC3 descriptor agrees.
        let agreeing = [ac3_registration.as_slice(), ac3.as_slice()].concat();
        let LayoutDecision::Supported(layout) =
            normalization_policy_layout(&[(0x1b, 257, &[]), (6, 258, &agreeing)])
        else {
            panic!("agreeing AC3 descriptor and registration should be accepted");
        };
        assert_eq!(
            layout.audio,
            Some(SelectedAudio {
                pid: 258,
                codec: AudioCodec::Ac3,
            })
        );
    }

    #[test]
    fn atsc_ac3_stream_type_is_selected_without_descriptors() {
        // FFmpeg's default MPEG-TS mux and ATSC A/53 signal AC3 as 0x81, often with
        // only an ISO 639 language descriptor and no AC-3 descriptor or registration.
        let language = [0x0a, 4, b'e', b'n', b'g', 0];
        let ac3 = [0x6a, 1, 0];
        let ac3_registration = [0x05, 4, b'A', b'C', b'-', b'3'];
        let cases: &[AudioSelectionCase<'_>] = &[
            (&[(0x1b, 257, &[]), (0x81, 258, &[])], 258, AudioCodec::Ac3),
            (
                &[(0x1b, 257, &[]), (0x81, 258, &language)],
                258,
                AudioCodec::Ac3,
            ),
            (&[(0x1b, 257, &[]), (0x81, 258, &ac3)], 258, AudioCodec::Ac3),
            (
                &[(0x1b, 257, &[]), (0x81, 258, &ac3_registration)],
                258,
                AudioCodec::Ac3,
            ),
            // AAC is still preferred over ATSC AC3.
            (
                &[(0x1b, 257, &[]), (0x81, 258, &[]), (15, 259, &[])],
                259,
                AudioCodec::AdtsAac,
            ),
            // Keep the existing AC-3 preference when E-AC-3 is also available.
            (
                &[(0x1b, 257, &[]), (0x87, 259, &[]), (0x81, 258, &[])],
                258,
                AudioCodec::Ac3,
            ),
        ];
        for (entries, selected_pid, codec) in cases {
            let LayoutDecision::Supported(layout) = normalization_policy_layout(entries) else {
                panic!("expected supported layout for {entries:?}");
            };
            assert_eq!(
                layout.audio,
                Some(SelectedAudio {
                    pid: *selected_pid,
                    codec: *codec
                }),
                "{entries:?}"
            );
        }
    }

    #[test]
    fn atsc_ac3_vector_with_language_descriptor_only_is_supported() {
        // Synthetic PAT+PMT shaped like FFmpeg's default mux: PMT 4096, PCR/video 256 (H.264),
        // AC3 on 257 as stream type 0x81 with only an ISO 639 descriptor.
        let vector = include_bytes!("../../../tests/vectors/media/pmt-ac3-atsc.ts");
        let mut st = LiveAudioSelection::default();
        for packet in vector.as_chunks::<N>().0 {
            st.observe(*packet);
        }
        let LayoutDecision::Supported(layout) = st.layout() else {
            panic!("ATSC AC3 vector should be supported, got {:?}", st.layout());
        };
        assert_eq!(
            (
                layout.pmt_pid,
                layout.pcr_pid,
                layout.video_pid,
                layout.video_type
            ),
            (4096, 256, 256, 0x1b)
        );
        assert_eq!(
            layout.audio,
            Some(SelectedAudio {
                pid: 257,
                codec: AudioCodec::Ac3
            })
        );
    }

    #[test]
    fn explicit_audio_stream_types_reject_contradicting_descriptors() {
        let ac3 = [0x6a, 1, 0];
        let eac3 = [0x7a, 1, 0];
        let dts = [0x7b, 5, 0, 0, 0, 0, 0];
        let eac3_registration = [0x05, 4, b'E', b'A', b'C', b'3'];
        let opus = [0x05, 4, b'O', b'p', b'u', b's'];
        let aac_descriptor = [0x7c, 2, 0x40, 0x15];
        let cases: &[RejectionCase<'_>] = &[
            (
                "AC3 type, E-AC3 descriptor",
                &[(0x1b, 257, &[]), (0x81, 258, &eac3)],
            ),
            (
                "AC3 type, DTS descriptor",
                &[(0x1b, 257, &[]), (0x81, 258, &dts)],
            ),
            (
                "AC3 type, E-AC3 registration",
                &[(0x1b, 257, &[]), (0x81, 258, &eac3_registration)],
            ),
            (
                "AC3 type, E-AC3 descriptor, beside AAC",
                &[(0x1b, 257, &[]), (15, 259, &[]), (0x81, 258, &eac3)],
            ),
            (
                "E-AC3 type, AC3 descriptor",
                &[(0x1b, 257, &[]), (0x87, 258, &ac3)],
            ),
            (
                "LATM-AAC type, E-AC-3 descriptor",
                &[(0x1b, 257, &[]), (0x11, 258, &eac3)],
            ),
            (
                "LATM-AAC type, Opus registration",
                &[(0x1b, 257, &[]), (0x11, 258, &opus)],
            ),
            (
                "AC3 type, AAC descriptor",
                &[(0x1b, 257, &[]), (0x81, 258, &aac_descriptor)],
            ),
        ];
        for (label, entries) in cases {
            assert_eq!(
                normalization_policy_layout(entries),
                LayoutDecision::Unsupported,
                "{label}"
            );
        }
        // An E-AC3 descriptor agreeing with the E-AC3 stream type is not a conflict:
        // AAC beside it is still selected.
        let LayoutDecision::Supported(layout) =
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x87, 258, &eac3), (15, 259, &[])])
        else {
            panic!("agreeing E-AC3 signal beside AAC should be supported");
        };
        assert_eq!(layout.audio.map(|a| a.pid), Some(259));
        let LayoutDecision::Supported(layout) =
            normalization_policy_layout(&[(0x1b, 257, &[]), (0x11, 258, &[])])
        else {
            panic!("LATM without a contradicting registration should be supported");
        };
        assert_eq!(
            layout.audio,
            Some(SelectedAudio {
                pid: 258,
                codec: AudioCodec::LatmAac
            })
        );
        for (label, ty, codec) in [
            ("ADTS", 0x0f, AudioCodec::AdtsAac),
            ("LATM", 0x11, AudioCodec::LatmAac),
        ] {
            let LayoutDecision::Supported(layout) = normalization_policy_layout(&[
                (0x1b, 257, &[][..]),
                (ty, 258, &aac_descriptor[..]),
            ]) else {
                panic!("{label} with a DVB AAC descriptor should be supported");
            };
            assert_eq!(
                layout.audio,
                Some(SelectedAudio { pid: 258, codec }),
                "{label}"
            );
        }
    }

    #[test]
    fn normalization_policy_rejects_fragmented_current_psi() {
        let mut st = LiveAudioSelection::default();
        st.observe(pat(1, 256));
        let mut fragment = pmt(0, &[(0x1b, 257, &[]), (15, 258, &[])]);
        fragment[7] = 200;
        // Legacy disabled-mode PSI passthrough remains intact; strict layout policy is
        // evaluated independently above and must reject the fragmented evidence.
        assert_eq!(st.observe(fragment).packet, Some(fragment));
        assert_eq!(st.layout(), LayoutDecision::Unsupported);
    }

    #[test]
    fn normalization_policy_invalid_noncurrent_and_wrong_program_preserve_layout() {
        let mut st = layout_state(&[(0x1b, 257, &[]), (15, 258, &[])]);
        let before = st.layout();
        let mutations: [fn(&mut [u8; N]); 3] = [
            |p: &mut [u8; N]| p[25] ^= 1,
            |p: &mut [u8; N]| {
                p[10] &= !1;
                *p = repair(*p);
            },
            |p: &mut [u8; N]| {
                p[9] = 2;
                *p = repair(*p);
            },
        ];
        for mutate in mutations {
            let mut bad = pmt(0, &[(0x1b, 257, &[]), (15, 258, &[])]);
            mutate(&mut bad);
            st.observe(bad);
            assert_eq!(st.layout(), before);
        }

        let mut malformed_descriptor = pmt(0, &[(0x1b, 257, &[]), (6, 258, &[0x6a, 1, 0])]);
        malformed_descriptor[31] = 4; // AC3 descriptor claims more bytes than its loop contains.
        malformed_descriptor = repair(malformed_descriptor);
        st.observe(malformed_descriptor);
        assert_eq!(st.layout(), before);
    }

    #[test]
    fn normalization_policy_current_unsupported_evidence_is_unsupported() {
        let mut st = layout_state(&[(0x1b, 257, &[]), (15, 258, &[])]);
        // 0x11 is LATM-AAC and is supported. 0x1c is MPEG-4 audio and is not.
        st.observe(pmt(1, &[(0x1b, 257, &[]), (0x1c, 258, &[])]));
        assert_eq!(st.layout(), LayoutDecision::Unsupported);
    }

    #[test]
    fn normalization_policy_identity_ignores_version_but_tracks_semantic_changes() {
        let baseline =
            layout_state(&[(0x1b, 257, &[]), (15, 258, &[0x0a, 4, b'e', b'n', b'g', 0])]);
        let mut version_only = LiveAudioSelection::default();
        let mut version_pat = pat(1, 256);
        version_pat[10] = 0xc3; // PAT version 1, current, same program map.
        version_pat = repair(version_pat);
        version_pat[3] = 0x11; // Continuity counter is not part of layout identity.
        version_only.observe(version_pat);
        version_only.observe(pmt(
            17,
            &[(0x1b, 257, &[]), (15, 258, &[0x0a, 4, b'e', b'n', b'g', 0])],
        ));
        let mut version_pmt = pmt(
            17,
            &[(0x1b, 257, &[]), (15, 258, &[0x0a, 4, b'e', b'n', b'g', 0])],
        );
        version_pmt[3] = 0x13;
        version_only.observe(version_pmt);
        assert_eq!(version_only.layout(), baseline.layout());
        for changed in [
            layout_state(&[(0x1b, 257, &[]), (15, 258, &[0x0a, 4, b's', b'p', b'a', 0])]),
            layout_state(&[(0x1b, 257, &[]), (15, 259, &[])]),
            layout_state(&[(0x02, 257, &[]), (15, 258, &[])]),
        ] {
            assert_ne!(changed.layout(), baseline.layout());
        }
        let mut pcr_changed = LiveAudioSelection::default();
        pcr_changed.observe(pat(1, 256));
        let mut different_pcr = pmt(0, &[(0x1b, 257, &[]), (15, 258, &[])]);
        different_pcr[14] = 2;
        different_pcr = repair(different_pcr);
        pcr_changed.observe(different_pcr);
        assert_ne!(
            pcr_changed.layout(),
            layout_state(&[(0x1b, 257, &[]), (15, 258, &[])]).layout()
        );
        let ac3_descriptor = [0x6a, 1, 0];
        let ac3 = layout_state(&[(0x1b, 257, &[]), (6, 258, &ac3_descriptor)]);
        let LayoutDecision::Supported(ac3_layout) = ac3.layout() else {
            panic!("validated AC3 registration with declared video PCR should be supported");
        };
        assert_eq!(
            ac3_layout.audio,
            Some(SelectedAudio {
                pid: 258,
                codec: AudioCodec::Ac3
            })
        );
        assert_ne!(ac3.layout(), baseline.layout());
        let LayoutDecision::Supported(layout) = baseline.layout() else {
            panic!("expected baseline");
        };
        assert_eq!(layout.transport_stream_id, 1);
        assert_eq!(layout.program_id, 1);
        assert_eq!(layout.pmt_pid, 256);
        assert_eq!(layout.pcr_pid, 257); // fixture's PMT PCR field
        assert!(!layout.semantic_identity.is_empty());
    }

    #[test]
    fn normalization_policy_disabled_observe_keeps_legacy_bytes_and_passthrough() {
        let mut st = LiveAudioSelection::default();
        let pat = pat(1, 256);
        assert_eq!(st.observe(pat).packet, Some(pat));
        let original = source();
        let normalized = st.observe(original).packet.unwrap();
        assert_eq!(es_pids(&normalized), vec![257, 259]);
        let expected = st.pmt.unwrap();
        assert_eq!(normalized, expected);

        let legacy = pmt(3, &[(0x1b, 257, &[]), (0x11, 258, &[]), (6, 260, &[])]);
        let passthrough = st.observe(legacy).packet.unwrap();
        assert_eq!(passthrough, legacy);
        for pid in [258, 260] {
            let packet = elementary(pid);
            assert_eq!(st.observe(packet).packet, Some(packet));
        }
    }

    #[test]
    fn normalization_policy_disabled_conflicts_and_unknown_types_keep_legacy_filtering() {
        let ac3 = [0x6a, 1, 0];
        let eac3 = [0x7a, 1, 0];
        for descriptors in [
            [ac3.as_slice(), eac3.as_slice()].concat(),
            [eac3.as_slice(), ac3.as_slice()].concat(),
        ] {
            // Without AAC, legacy selection leaves the source PMT byte-for-byte intact.
            let mut st = LiveAudioSelection::default();
            let program = pat(1, 256);
            assert_eq!(st.observe(program).packet, Some(program));
            let source_pmt = pmt(3, &[(0x1b, 257, &[]), (0x06, 258, &descriptors)]);
            assert_eq!(st.observe(source_pmt).packet, Some(source_pmt));

            // With AAC present, the legacy native filter removes the recognized competitor.
            let mut st = LiveAudioSelection::default();
            st.observe(pat(1, 256));
            let source_pmt = pmt(
                3,
                &[
                    (0x1b, 257, &[]),
                    (0x06, 258, &descriptors),
                    (0x0f, 259, &[]),
                ],
            );
            let rewritten = st.observe(source_pmt).packet.unwrap();
            assert_eq!(es_pids(&rewritten), vec![257, 259]);
            assert!(st.observe(elementary(258)).packet.is_none());
            assert_eq!(st.observe(elementary(259)).packet, Some(elementary(259)));
        }

        // Stream types that strict policy cannot classify remain legacy passthrough bytes.
        let mut st = LiveAudioSelection::default();
        st.observe(pat(1, 256));
        let unknown_types = pmt(3, &[(0x1b, 257, &[]), (0x1c, 258, &[]), (0x20, 260, &[])]);
        assert_eq!(st.observe(unknown_types).packet, Some(unknown_types));
        for pid in [258, 260] {
            let packet = elementary(pid);
            assert_eq!(st.observe(packet).packet, Some(packet));
        }
    }

    #[test]
    fn normalization_policy_reset_returns_to_pending() {
        let mut st = layout_state(&[(0x1b, 257, &[]), (15, 258, &[])]);
        assert!(matches!(st.layout(), LayoutDecision::Supported(_)));
        st.reset();
        assert_eq!(st.layout(), LayoutDecision::Pending);
    }

    const ENG: &[u8] = &[0x0a, 4, b'e', b'n', b'g', 0];
    const RUS: &[u8] = &[0x0a, 4, b'r', b'u', b's', 0];
    const SPA: &[u8] = &[0x0a, 4, b's', b'p', b'a', 0];

    fn lang(code: &str) -> AudioLanguage {
        AudioLanguage::parse(code).unwrap()
    }

    fn multi_language() -> [u8; N] {
        pmt(
            0,
            &[
                (0x1b, 257, &[]),
                (15, 258, ENG),
                (15, 259, RUS),
                (3, 260, SPA),
            ],
        )
    }

    fn selected(language: Option<&str>, table: [u8; N]) -> (Vec<u16>, Option<Option<u16>>) {
        let mut st = match language {
            Some(code) => LiveAudioSelection::with_language(lang(code)),
            None => LiveAudioSelection::default(),
        };
        st.observe(pat(1, 256));
        let out = st.observe(table).packet.unwrap();
        (es_pids(&out), st.selection_for(language.map(lang)))
    }

    #[test]
    fn audio_language_parses_three_letters_case_insensitively_and_folds_bibliographic_codes() {
        assert_eq!(lang("RuS").as_str(), "rus");
        assert_eq!(lang("ger"), lang("deu"));
        assert_eq!(lang("FRE").as_str(), "fra");
        for bad in ["", "ru", "russ", "r1s", "rü", "r s", "ру"] {
            assert_eq!(AudioLanguage::parse(bad), None, "{bad:?}");
        }
        assert!(lang("deu").tagged(&[0x0a, 4, b'G', b'E', b'R', 1]));
        // A dual-language descriptor matches either entry; other descriptors are skipped.
        let dual = [
            0x52, 1, 7, 0x0a, 8, b'e', b'n', b'g', 0, b'r', b'u', b's', 0,
        ];
        assert!(lang("rus").tagged(&dual) && lang("eng").tagged(&dual));
        assert!(!lang("spa").tagged(&dual));
        // Truncated loops never match.
        assert!(!lang("rus").tagged(&[0x0a, 8, b'r', b'u', b's', 0]));
        assert!(!lang("rus").tagged(&[0x0a]));
    }

    #[test]
    fn native_selection_honors_a_matching_aac_language_and_falls_back_otherwise() {
        // Omitted: the first ADTS AAC wins, as before.
        assert_eq!(
            selected(None, multi_language()),
            (vec![257, 258], Some(Some(258)))
        );
        // A matching ADTS AAC track replaces the default, case-insensitively.
        assert_eq!(
            selected(Some("rus"), multi_language()),
            (vec![257, 259], Some(Some(259)))
        );
        assert_eq!(selected(Some("RUS"), multi_language()).0, vec![257, 259]);
        // With ADTS AAC present, native HLS never switches to another codec.
        assert_eq!(
            selected(Some("spa"), multi_language()),
            (vec![257, 258], Some(Some(258)))
        );
        // No match keeps the default.
        assert_eq!(
            selected(Some("fra"), multi_language()),
            (vec![257, 258], Some(Some(258)))
        );
    }

    #[test]
    fn native_selection_without_aac_keeps_only_a_matching_track_or_passes_through() {
        let table = pmt(
            0,
            &[
                (0x1b, 257, &[]),
                (3, 258, ENG),
                (0x81, 259, RUS),
                (3, 260, RUS),
            ],
        );
        assert_eq!(
            selected(None, table),
            (vec![257, 258, 259, 260], Some(None))
        );
        // Among matches MPEG audio and AC-3 rank equally, so PMT order decides.
        assert_eq!(
            selected(Some("rus"), table),
            (vec![257, 259], Some(Some(259)))
        );
        assert_eq!(
            selected(Some("eng"), table),
            (vec![257, 258], Some(Some(258)))
        );
        assert_eq!(
            selected(Some("spa"), table),
            (vec![257, 258, 259, 260], Some(None))
        );
        let st = {
            let mut st = LiveAudioSelection::with_language(lang("rus"));
            st.observe(pat(1, 256));
            st.observe(table);
            st
        };
        assert_eq!(st.removed, vec![258, 260]);
    }

    #[test]
    fn language_preference_survives_reset_and_selection_waits_for_tables() {
        let mut st = LiveAudioSelection::with_language(lang("rus"));
        assert_eq!(st.selection_for(Some(lang("rus"))), None);
        st.observe(pat(1, 256));
        assert_eq!(st.selection_for(None), None, "PMT still pending");
        st.observe(multi_language());
        st.reset();
        assert_eq!(st.selection_for(None), None);
        st.observe(pat(1, 256));
        assert_eq!(
            es_pids(&st.observe(multi_language()).packet.unwrap()),
            vec![257, 259]
        );
        assert!(st.observe(elementary(258)).packet.is_none());
        assert!(st.observe(elementary(259)).packet.is_some());
        // A multi-program PAT disables selection: resolution is immediate passthrough.
        let mut multi = LiveAudioSelection::default();
        multi.observe(table(
            0,
            vec![0, 0xb0, 0, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0, 0, 2, 0xe1, 1],
        ));
        assert_eq!(multi.selection_for(Some(lang("rus"))), Some(None));
    }

    #[test]
    fn preferred_track_is_moved_to_the_first_audio_entry_with_a_valid_crc() {
        let source = multi_language();
        let mut packet = source;
        assert!(prefer_audio_track(&mut packet, lang("rus"), 1));
        assert_eq!(es_pids(&packet), vec![257, 259, 258, 260]);
        let s = section(&packet, 2, 13, None).expect("CRC-valid current PMT");
        let original = section(&source, 2, 13, None).unwrap();
        assert_eq!(s.len(), original.len());
        assert_eq!(
            s[..12],
            original[..12],
            "header, version and program info kept"
        );
        // Descriptors travel with their elementary stream.
        let sorted = |p: &[u8; N]| {
            let s = section(p, 2, 13, None).unwrap().to_vec();
            let mut bytes = s[15..s.len() - 4].to_vec();
            bytes.sort_unstable();
            bytes
        };
        assert_eq!(sorted(&packet), sorted(&source));
        assert_eq!(packet[..4], source[..4], "header and continuity untouched");

        // Codec rank applies among matches: an AAC match beats an earlier MPEG match.
        let mut packet = pmt(
            0,
            &[
                (0x1b, 257, &[]),
                (15, 258, ENG),
                (3, 259, RUS),
                (15, 260, RUS),
            ],
        );
        assert!(prefer_audio_track(&mut packet, lang("rus"), 1));
        assert_eq!(es_pids(&packet), vec![257, 260, 258, 259]);

        for (code, table) in [
            ("eng", source),                                     // already first
            ("fra", source),                                     // no match
            ("rus", pmt(0, &[(0x1b, 257, &[]), (6, 258, RUS)])), // tagged but not audio
        ] {
            let mut packet = table;
            assert!(!prefer_audio_track(&mut packet, lang(code), 1), "{code}");
            assert_eq!(packet, table);
        }
        let mut corrupt = source;
        corrupt[30] ^= 1;
        let before = corrupt;
        assert!(!prefer_audio_track(&mut corrupt, lang("rus"), 1));
        assert_eq!(
            corrupt, before,
            "CRC-invalid tables are forwarded untouched"
        );
        let mut short = [0x47; 100];
        assert!(!prefer_audio_track(&mut short, lang("rus"), 1));
    }

    #[test]
    fn pmt_rewrite_requires_the_current_program_and_a_valid_program_info_loop() {
        let source = multi_language();
        // Another program's PMT is left untouched.
        let mut packet = source;
        assert!(!prefer_audio_track(&mut packet, lang("rus"), 2));
        assert_eq!(packet, source);
        // `multi_language` carries one well-formed program descriptor and is rewritten.
        let mut packet = source;
        assert!(prefer_audio_track(&mut packet, lang("rus"), 1));
        // A CRC-valid PMT whose program descriptor overruns program_info_length, or whose
        // descriptor header is truncated, is forwarded unchanged.
        let entries = |info: &[u8]| {
            let mut s = vec![
                2,
                0xb0,
                0,
                0,
                1,
                0xc1,
                0,
                0,
                0xe1,
                1,
                0xf0,
                info.len() as u8,
            ];
            s.extend_from_slice(info);
            for (ty, p, d) in [(0x1b, 257u16, &[][..]), (15, 258, ENG), (15, 259, RUS)] {
                s.extend_from_slice(&[ty, 0xe0 | (p >> 8) as u8, p as u8, 0xf0, d.len() as u8]);
                s.extend_from_slice(d);
            }
            table(256, s)
        };
        let mut valid = entries(&[0x52, 1, 0xab]);
        assert!(prefer_audio_track(&mut valid, lang("rus"), 1));
        for info in [&[0x52, 2, 0xab][..], &[0x52, 1, 0xab, 0x05][..]] {
            let table = entries(info);
            let mut packet = table;
            assert!(!prefer_audio_track(&mut packet, lang("rus"), 1), "{info:?}");
            assert_eq!(packet, table);
        }
        let vector = include_bytes!("../../../tests/vectors/media/pmt-malformed-program-info.ts");
        let mut packet: [u8; N] = vector[N..].try_into().unwrap();
        assert!(
            section(&packet, 2, 13, Some(1)).is_ok(),
            "the vector is CRC-valid"
        );
        assert!(!prefer_audio_track(&mut packet, lang("rus"), 1));
        assert_eq!(packet[..], vector[N..]);
    }

    #[test]
    fn multi_language_vectors_match_the_independent_generator() {
        let source = include_bytes!("../../../tests/vectors/media/pmt-multi-language.ts");
        let expected =
            include_bytes!("../../../tests/vectors/media/pmt-multi-language-prefer-rus.ts");
        assert_eq!(&source[..N], &crate::test_stream::pat());
        assert_eq!(
            &source[N..],
            &crate::test_stream::pmt(&crate::test_stream::AUDIO)
        );
        let mut packet: [u8; N] = source[N..].try_into().unwrap();
        assert!(prefer_audio_track(&mut packet, lang("rus"), 1));
        assert_eq!(&packet, &expected[N..]);
        let mut st = LiveAudioSelection::with_language(lang("rus"));
        st.observe(source[..N].try_into().unwrap());
        st.observe(source[N..].try_into().unwrap());
        assert_eq!(st.selection_for(Some(lang("rus"))), Some(Some(0x102)));
        assert_eq!(st.selection_for(Some(lang("spa"))), Some(Some(0x101)));
    }

    #[test]
    fn track_preference_keeps_its_pid_across_language_moves_and_reports_loss() {
        let mut st = LiveAudioSelection::with_preference(AudioPreference::Track(259));
        assert!(!st.track_lost(), "unknown tables are not a loss");
        st.observe(pat(1, 256));
        assert_eq!(
            es_pids(&st.observe(multi_language()).packet.unwrap()),
            vec![257, 259]
        );
        assert!(!st.track_lost());
        // `rus` moves to 260 while 259 stays as another language: the PID, not the language, wins.
        let moved = pmt(
            1,
            &[
                (0x1b, 257, &[]),
                (15, 258, ENG),
                (15, 259, SPA),
                (15, 260, RUS),
            ],
        );
        assert_eq!(es_pids(&st.observe(moved).packet.unwrap()), vec![257, 259]);
        assert!(!st.track_lost());
        // The PID leaves the PMT: nothing is selected, and the loss is reported.
        let gone = pmt(2, &[(0x1b, 257, &[]), (15, 258, ENG), (15, 260, RUS)]);
        assert!(st.observe(gone).changed);
        assert!(st.track_lost());
        // A reset forgets the tables (not a loss) but keeps the pinned PID.
        st.reset();
        assert!(!st.track_lost());
        st.observe(pat(1, 256));
        st.observe(multi_language());
        assert!(!st.track_lost());
        assert!(st.observe(elementary(258)).packet.is_none());
        // PSI that disables selection is a loss too.
        st.observe(table(
            0,
            vec![0, 0xb0, 0, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0, 0, 2, 0xe1, 1],
        ));
        assert!(st.track_lost());
    }

    #[test]
    fn resolved_fires_once_on_the_transition_to_known_tables() {
        let multi = table(
            0,
            vec![0, 0xb0, 0, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0, 0, 2, 0xe1, 1],
        );
        // Unsupported PSI with no PMT: `changed` stays false, `resolved` fires once.
        let mut st = LiveAudioSelection::default();
        let first = st.observe(multi);
        assert!(!first.changed && first.resolved);
        assert_eq!(st.selection_for(None), Some(None));
        for _ in 0..3 {
            assert!(
                !st.observe(multi).resolved,
                "repeated unsupported PSI stays silent"
            );
        }
        // A normal program: the PAT alone resolves nothing, the first PMT does, repeats do not.
        let mut st = LiveAudioSelection::default();
        assert!(!st.observe(pat(1, 256)).resolved);
        assert!(st.observe(multi_language()).resolved);
        assert!(!st.observe(multi_language()).resolved);
        assert!(!st.observe(elementary(258)).resolved);
        // A scrambled packet is normalization evidence only: native selection stays pending.
        let mut st = LiveAudioSelection::default();
        let mut scrambled = elementary(300);
        scrambled[3] |= 0x80;
        assert!(!st.observe(scrambled).resolved);
        assert_eq!(st.layout(), LayoutDecision::Unsupported);
        assert_eq!(st.selection_for(None), None, "still waiting for PAT/PMT");
        st.observe(pat(1, 256));
        assert!(st.observe(multi_language()).resolved);
    }

    #[test]
    fn a_pat_mapping_the_pmt_to_a_reserved_pid_disables_native_selection_at_once() {
        for reserved in [0x10, 0x1fff] {
            let mut st = LiveAudioSelection::with_preference(AudioPreference::Track(259));
            assert!(st.observe(pat(1, reserved)).resolved);
            assert_eq!(st.selection_for(Some(lang("rus"))), Some(None));
            assert!(st.track_lost());
        }
    }

    #[test]
    fn unrelated_scrambling_before_the_first_pmt_is_not_a_pinned_track_loss() {
        let mut st = LiveAudioSelection::with_preference(AudioPreference::Track(259));
        let mut scrambled = elementary(300);
        scrambled[3] |= 0x80;
        st.observe(scrambled);
        assert!(!st.track_lost(), "no PSI has spoken about PID 259 yet");
        st.observe(pat(1, 256));
        assert_eq!(
            es_pids(&st.observe(multi_language()).packet.unwrap()),
            vec![257, 259]
        );
        assert!(!st.track_lost());
        // A usable PMT without the PID, or PSI that disables native selection, still is.
        st.observe(pmt(1, &[(0x1b, 257, &[]), (15, 258, ENG)]));
        assert!(st.track_lost());
        let mut st = LiveAudioSelection::with_preference(AudioPreference::Track(259));
        st.observe(scrambled);
        st.observe(table(
            0,
            vec![0, 0xb0, 0, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0, 0, 2, 0xe1, 1],
        ));
        assert!(st.track_lost());
    }

    #[test]
    fn malformed_language_descriptors_never_match() {
        let rus = lang("rus");
        // Valid single and multi-entry bodies, before or after other descriptors.
        assert!(rus.tagged(&[0x0a, 4, b'r', b'u', b's', 0]));
        assert!(rus.tagged(&[0x0a, 8, b'e', b'n', b'g', 0, b'r', b'u', b's', 1]));
        assert!(rus.tagged(&[0x52, 1, 7, 0x0a, 4, b'r', b'u', b's', 0, 0x6a, 1, 0]));
        // A body that is not a whole number of 4-byte entries, even with a full match inside.
        assert!(!rus.tagged(&[0x0a, 5, b'r', b'u', b's', 0, 9]));
        assert!(!rus.tagged(&[0x0a, 3, b'r', b'u', b's']));
        // A match followed by a truncated header or body is rejected: the whole loop is checked.
        assert!(!rus.tagged(&[0x0a, 4, b'r', b'u', b's', 0, 0x52]));
        assert!(!rus.tagged(&[0x0a, 4, b'r', b'u', b's', 0, 0x52, 3, 1]));
        // A malformed ISO 639 descriptor elsewhere in the loop also voids an earlier match.
        assert!(!rus.tagged(&[0x0a, 4, b'r', b'u', b's', 0, 0x0a, 2, b'e', b'n']));
        // Native selection and the TS reorder both ignore such a track.
        let bad: &[u8] = &[0x0a, 5, b'r', b'u', b's', 0, 0];
        let table = pmt(0, &[(0x1b, 257, &[]), (15, 258, ENG), (15, 259, bad)]);
        assert_eq!(selected(Some("rus"), table).0, vec![257, 258]);
        let mut packet = table;
        assert!(!prefer_audio_track(&mut packet, rus, 1));
        assert_eq!(packet, table);
    }

    #[test]
    fn malformed_language_vector_falls_back_to_the_default_track() {
        let vector = include_bytes!("../../../tests/vectors/media/pmt-malformed-language.ts");
        let table: [u8; N] = vector[N..].try_into().unwrap();
        let mut st = LiveAudioSelection::with_language(lang("rus"));
        st.observe(vector[..N].try_into().unwrap());
        st.observe(table);
        // The CRC-valid PMT is used, but its malformed `rus` tag is not a match.
        assert_eq!(st.selection_for(Some(lang("rus"))), Some(Some(0x101)));
        let mut packet = table;
        assert!(!prefer_audio_track(&mut packet, lang("rus"), 1));
        assert_eq!(packet, table);
    }
}
