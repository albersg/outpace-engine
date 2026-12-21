//! Offline invariants over production protocol and media parsers.
//! The same functions replay committed seeds under `cargo test` and run under libFuzzer
//! from `fuzz/` (see `docs/testing/fuzzing.md`).

use ace_media::audio::{AudioCodec, LayoutDecision, LiveAudioSelection};
use ace_media::mpegts::{self, KeyframeGate, SelectedPcrClock, TsResync, TS_PACKET_LEN};
use ace_media::repeat::RepeatFilter;
use ace_wire::bencode::Bencode;
use ace_wire::handshake::{Handshake, HandshakeProtocol};
use ace_wire::message::PeerMessage;
use ace_wire::metainfo::decode_metainfo;
use ace_wire::peer_exchange::{
    parse_peer_announce, parse_peer_exchange, parse_peer_exchange_detailed, rank_by_window_coverage,
};
use ace_wire::ut_metadata::{self, MetadataMessage};

pub const MAX_INPUT: usize = 16 * 1024;

pub fn metadata(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    if let Ok((value, consumed)) = Bencode::parse_prefix(data) {
        assert!(consumed > 0 && consumed <= data.len());
        assert_eq!(Bencode::parse(&data[..consumed]), Ok(value.clone()));
        let encoded = value.encode();
        assert!(encoded.len() <= data.len());
        assert_eq!(Bencode::parse(&encoded), Ok(value));
        assert_eq!(Bencode::parse(data).is_ok(), consumed == data.len());
    }
    if let Ok(value) = decode_metainfo(data) {
        assert!(value.piece_length > 0 && value.piece_length <= 8 * 1024 * 1024);
        assert!(value.piece_length.is_multiple_of(16_384));
        assert!(value.total_length > 0);
        assert_eq!(
            value.piece_hashes.len() as u64,
            value.total_length.div_ceil(value.piece_length)
        );
        assert!(value.piece_hashes.len() <= data.len() / 20);
        assert!(value.trackers.len() <= 128);
        if let Some(files) = &value.files {
            assert!(!files.is_empty() && files.len() <= ace_wire::metainfo::MAX_FILES);
            let mut offset = 0u64;
            for file in files {
                assert_eq!(file.offset, offset);
                assert!(!file.path.is_empty());
                offset += file.length;
            }
            assert_eq!(offset, value.total_length);
        }
        // Never allocate from advertised geometry or fetch any tracker.
        assert_eq!(decode_metainfo(data), Ok(value));
    }
}

pub fn peer_frames(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    if let Ok(Some((message, consumed))) = PeerMessage::decode(data) {
        assert!((4..=data.len()).contains(&consumed));
        let encoded = message.encode();
        assert_eq!(encoded, data[..consumed]);
        assert_eq!(PeerMessage::decode(&encoded), Ok(Some((message, consumed))));
        // An otherwise-valid frame must not be emitted before its last byte.
        assert_eq!(PeerMessage::decode(&data[..consumed - 1]), Ok(None));
    }
    for protocol in [HandshakeProtocol::AceStream, HandshakeProtocol::BitTorrent] {
        if let Ok(handshake) = Handshake::decode_with_protocol(data, protocol) {
            let encoded = handshake.encode_with_protocol(protocol);
            assert!(encoded.len() <= data.len());
            assert_eq!(encoded, data[..encoded.len()]);
            assert_eq!(
                Handshake::decode_with_protocol(&encoded, protocol),
                Ok(handshake)
            );
        }
    }
}

pub fn peer_extensions(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    if let Some(message) = MetadataMessage::parse(data) {
        let (control, consumed) = Bencode::parse_prefix(data).unwrap();
        match message {
            MetadataMessage::Request { piece } => {
                let encoded = ut_metadata::request_piece(piece);
                assert_eq!(
                    MetadataMessage::parse(&encoded),
                    Some(MetadataMessage::Request { piece })
                );
            }
            MetadataMessage::Data {
                piece,
                total_size,
                data: payload,
            } => {
                assert_eq!(payload, data[consumed..]);
                assert_eq!(control.get(b"piece").and_then(Bencode::as_int), Some(piece));
                if let Some(total) = total_size {
                    let encoded = ut_metadata::data_piece(piece, total, &payload);
                    assert_eq!(
                        MetadataMessage::parse(&encoded),
                        Some(MetadataMessage::Data {
                            piece,
                            total_size,
                            data: payload,
                        })
                    );
                }
            }
            MetadataMessage::Reject { piece } => {
                assert_eq!(control.get(b"piece").and_then(Bencode::as_int), Some(piece));
            }
        }
    }
    let peers = parse_peer_exchange_detailed(data);
    assert!(peers.len() <= data.len() / 17);
    assert_eq!(
        parse_peer_exchange(data),
        peers.iter().map(|peer| peer.addr).collect::<Vec<_>>()
    );
    for peer in &peers {
        assert!(!peer.addr.ip().is_unspecified() && peer.addr.port() != 0);
        if let Some(window) = peer.window {
            assert!(window.min > 0 && window.min <= window.max && window.max < u32::MAX as u64);
            assert!(window.covers(window.min) && window.covers(window.max));
        }
    }
    let cursor = data
        .get(..4)
        .map(|bytes| u32::from_be_bytes(bytes.try_into().unwrap()))
        .unwrap_or(0) as u64;
    let ranked = rank_by_window_coverage(&peers, cursor);
    let expected: Vec<_> = [0, 1, 2]
        .into_iter()
        .flat_map(|rank| {
            peers
                .iter()
                .filter(move |peer| {
                    let actual = match peer.window {
                        Some(window) if window.covers(cursor) => 0,
                        None => 1,
                        Some(_) => 2,
                    };
                    actual == rank
                })
                .map(|peer| peer.addr)
        })
        .collect();
    assert_eq!(ranked, expected);
    if let Some(peer) = parse_peer_announce(data) {
        assert!(!peer.ip().is_unspecified() && peer.port() != 0);
    }
}

fn resync(data: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut parser = TsResync::new();
    let mut output = Vec::new();
    let mut discarded = 0;
    for chunk in data.chunks(chunk_size) {
        let report = parser.push_report(chunk);
        assert!(report.bytes.is_empty() || mpegts::is_aligned(&report.bytes));
        assert_eq!(
            report
                .boundaries
                .iter()
                .map(|boundary| boundary.discarded_bytes)
                .sum::<usize>(),
            report.discarded_bytes
        );
        let mut last = 0;
        for boundary in report.boundaries {
            assert!(boundary.output_offset >= last && boundary.output_offset <= report.bytes.len());
            assert!(boundary.output_offset.is_multiple_of(TS_PACKET_LEN));
            assert!(boundary.discarded_bytes > 0);
            last = boundary.output_offset;
        }
        discarded += report.discarded_bytes;
        output.extend(report.bytes);
        assert!(output.len() + discarded <= data.len());
    }
    output
}

fn gate(data: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut gate = KeyframeGate::with_max_scan_packets(8);
    let mut output = Vec::new();
    for piece in data.chunks(chunk_size) {
        let bytes = gate.push(piece);
        assert!(bytes.is_empty() || mpegts::is_aligned(&bytes));
        output.extend(bytes);
    }
    // At most one PAT/PMT prefix is inserted by an untitled gate.
    assert!(output.len() <= data.len() + 2 * TS_PACKET_LEN);
    output
}

/// Whatever the packets say, the filter only removes whole runs of them: what it keeps is in
/// order, accounted for, and nothing disappears unless it reports a repeat.
fn repeats(data: &[u8], chunk_size: usize, jump: Option<usize>) {
    let (mut parser, mut filter) = (TsResync::new(), RepeatFilter::new());
    let now = std::time::Instant::now();
    let mut pending = Vec::new();
    for (index, chunk) in data.chunks(chunk_size).enumerate() {
        if jump == Some(index) {
            // A piece skip: alignment starts again and held data is gone.
            parser = TsResync::new();
            filter.reset();
            pending.clear();
        }
        let report = parser.push_report(chunk);
        pending.extend_from_slice(&report.bytes);
        let was_skipping = filter.skipping();
        let output = filter.push(report, now);
        assert!(output.consumed <= pending.len());
        let (mut last, mut kept) = (0, Vec::new());
        for range in &output.selected {
            assert!(range.start >= last && range.end <= output.consumed);
            assert!(range.start.is_multiple_of(TS_PACKET_LEN));
            kept.extend_from_slice(&pending[range.clone()]);
            last = range.end;
        }
        if let Some(at) = output.marked {
            assert!(at.is_multiple_of(TS_PACKET_LEN));
            kept[at + 5] |= 0x80;
        }
        assert_eq!(kept, output.bytes);
        if let Some(at) = output.rejoined {
            assert!(jump.is_some_and(|jump| index >= jump));
            assert!(at <= kept.len() && at.is_multiple_of(TS_PACKET_LEN));
        }
        let mut last = 0;
        for boundary in &output.boundaries {
            assert!(boundary.output_offset >= last && boundary.output_offset <= kept.len());
            assert!(boundary.output_offset.is_multiple_of(TS_PACKET_LEN));
            last = boundary.output_offset;
        }
        let skipped = was_skipping || filter.skipping() || !output.skipped.is_empty();
        assert!(skipped || kept.len() == output.consumed);
        pending.drain(..output.consumed);
    }
}

pub fn media_resync(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    let whole = resync(data, MAX_INPUT);
    // Packet cuts, a one-byte prefix and arbitrary short chunks model read boundaries.
    let chunk_size = 1 + usize::from(data.first().copied().unwrap_or(0));
    assert_eq!(whole, resync(data, chunk_size));
    assert_eq!(whole, resync(data, TS_PACKET_LEN));
    repeats(data, MAX_INPUT, None);
    repeats(data, chunk_size, None);
    repeats(data, TS_PACKET_LEN, None);
    repeats(
        data,
        TS_PACKET_LEN,
        Some(usize::from(data.last().copied().unwrap_or(0))),
    );
    let mut clock = SelectedPcrClock::new();
    let mut selection = LiveAudioSelection::default();
    for packet in data.as_chunks::<TS_PACKET_LEN>().0 {
        let timing = mpegts::ts_timing(packet);
        assert!(timing.pid < 8192);
        assert!(timing.pcr.is_none_or(|value| value < (1 << 33)));
        clock.observe(timing);
        if timing.discontinuity {
            selection.reset();
        }
        if let Some(packet) = selection
            .observe(*packet)
            .packet
            .filter(|packet| selection.is_adts_access_point(packet))
        {
            assert_eq!(selection.tables().count(), 2);
            assert_eq!(packet[1] & 0xc0, 0x40);
            assert_ne!(packet[3] & 0x10, 0);
        }
        if let LayoutDecision::Supported(layout) = selection.layout() {
            assert_ne!(layout.video_pid, layout.pmt_pid);
            if let Some(audio) = layout.audio {
                assert_ne!(audio.pid, layout.video_pid);
                assert_ne!(audio.pid, layout.pmt_pid);
                assert_ne!(audio.codec, AudioCodec::Dts);
            }
        }
    }
    if let Some(elapsed) = clock.elapsed() {
        assert!(elapsed.as_secs() < (1 << 32) / 90_000 + 1);
    }
    if !whole.is_empty() {
        assert_eq!(gate(&whole, MAX_INPUT), gate(&whole, chunk_size));
        let parts = ace_media::hls::segment(&whole, 1 + chunk_size % 16).unwrap();
        assert!(parts.iter().all(|part| mpegts::is_aligned(part)));
        assert_eq!(parts.concat(), whole);
    }
}
