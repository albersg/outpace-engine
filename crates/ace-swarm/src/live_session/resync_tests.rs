//! Synthetic transport regressions use the real provider output path.
use super::*;
use ace_media::mpegts::{ts_pid, TS_PACKET_LEN};

const PMT: u16 = 0x100;
const VIDEO: u16 = 0x101;

fn continuity() -> Continuity {
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 2,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    Continuity::fresh(
        &info,
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    )
    .0
}

fn packet(pid: u16, marker: u8, rai: bool) -> Vec<u8> {
    let mut p = vec![marker; TS_PACKET_LEN];
    p[..4].copy_from_slice(&[0x47, ((pid >> 8) as u8 & 0x1f) | 0x40, pid as u8, 0x10]);
    if rai {
        p[3] = 0x30;
        p[4] = 1;
        p[5] = 0x40;
    }
    p
}

fn psi(pid: u16, section: &[u8]) -> Vec<u8> {
    let mut p = packet(pid, 0xff, false);
    p[4] = 0;
    p[5..5 + section.len()].copy_from_slice(section);
    p
}

fn pat(pmt: u16) -> Vec<u8> {
    psi(
        0,
        &[
            0,
            0xb0,
            13,
            0,
            1,
            0xc1,
            0,
            0,
            0,
            1,
            0xe0 | (pmt >> 8) as u8,
            pmt as u8,
            0,
            0,
            0,
            0,
        ],
    )
}

fn pmt(pmt: u16, video: u16, codec: u8) -> Vec<u8> {
    psi(
        pmt,
        &[
            2,
            0xb0,
            18,
            0,
            1,
            0xc1,
            0,
            0,
            0xe0 | (video >> 8) as u8,
            video as u8,
            0xf0,
            0,
            codec,
            0xe0 | (video >> 8) as u8,
            video as u8,
            0xf0,
            0,
            0,
            0,
            0,
            0,
        ],
    )
}

fn markers(bytes: &[u8]) -> Vec<u8> {
    bytes
        .as_chunks::<TS_PACKET_LEN>()
        .0
        .iter()
        .filter(|p| ts_pid(p.as_slice()) == VIDEO && p[3] & 0x10 != 0)
        .map(|p| p[20])
        .collect()
}

fn output_bytes(output: Vec<LiveOutput>) -> Vec<u8> {
    output
        .into_iter()
        .flat_map(|chunk| chunk.bytes.to_vec())
        .collect()
}

fn prime(c: &mut Continuity) {
    let opening = [
        pat(PMT),
        pmt(PMT, VIDEO, 0x1b),
        packet(VIDEO, b'a', true),
        packet(VIDEO, b'b', false),
    ]
    .concat();
    assert_eq!(markers(&output_bytes(c.resync_output(&opening))), b"a");
}

#[test]
fn resync_handles_multiple_losses_in_one_batch_in_order() {
    let mut c = continuity();
    prime(&mut c);
    let mixed = [
        packet(VIDEO, b'c', false),
        vec![0; 8],
        packet(VIDEO, b'x', false),
        packet(VIDEO, b'r', true),
        packet(VIDEO, b'e', false),
        vec![0; 12],
        packet(VIDEO, b'z', false),
        packet(VIDEO, b't', true),
        packet(VIDEO, b'u', false),
    ]
    .concat();
    let chunks = c.resync_output(&mixed);
    assert_eq!(chunks.len(), 3);
    assert_eq!(markers(&chunks[0].bytes), b"bc");
    assert!(!chunks[0].discontinuity);
    assert_eq!(markers(&chunks[1].bytes), b"re");
    assert!(chunks[1].discontinuity);
    assert_eq!(markers(&chunks[2].bytes), b"t");
    assert!(chunks[2].discontinuity);
}

#[test]
fn resync_pending_losses_keep_cache_and_accumulate_withholding() {
    let mut c = continuity();
    prime(&mut c);
    let first = [
        vec![0; 8],
        packet(VIDEO, b'x', false),
        packet(VIDEO, b'y', false),
        packet(VIDEO, b'w', false),
    ]
    .concat();
    let prefix = c.resync_output(&first);
    assert_eq!(markers(&prefix[0].bytes), b"b");
    assert!(!prefix[0].discontinuity);
    let pending = c.transport_recovery.as_ref().unwrap();
    assert_eq!((pending.discarded_bytes, pending.withheld_bytes), (8, 376));
    let second = [
        vec![0; 12],
        packet(VIDEO, b'z', false),
        packet(VIDEO, b't', true),
        packet(VIDEO, b'u', false),
    ]
    .concat();
    let resumed = c.resync_output(&second);
    assert_eq!(resumed.len(), 1);
    assert_eq!(markers(&resumed[0].bytes), b"t");
    assert!(resumed[0].discontinuity);
    assert!(c.transport_recovery.is_none());
    // The operational resume event must report 20 discarded and 752 withheld bytes,
    // loss_events=2. This focused test's --nocapture output also verifies that accounting.
}

#[test]
fn resync_split_pushes_preserve_prefix_and_first_access_point() {
    let mixed = [
        packet(VIDEO, b'c', false),
        packet(VIDEO, b'd', false),
        vec![0; 8],
        packet(VIDEO, b'x', false),
        packet(VIDEO, b'r', true),
        packet(VIDEO, b's', false),
        packet(VIDEO, b't', false),
    ]
    .concat();
    for split in 0..=mixed.len() {
        let mut c = continuity();
        prime(&mut c);
        let mut chunks = c.resync_output(&mixed[..split]);
        chunks.extend(c.resync_output(&mixed[split..]));
        assert_eq!(
            chunks.iter().filter(|o| o.discontinuity).count(),
            1,
            "split={split}"
        );
        for chunk in &chunks {
            if chunk.discontinuity {
                assert_eq!(markers(&chunk.bytes)[0], b'r', "split={split}");
            }
        }
        assert_eq!(markers(&output_bytes(chunks)), b"bcdrs", "split={split}");
    }
}

#[test]
fn resync_tail_loss_arms_only_after_its_valid_prefix() {
    let mut c = continuity();
    prime(&mut c);
    let mixed = [packet(VIDEO, b'c', false), vec![0; 1024]].concat();
    let prefix = c.resync_output(&mixed);
    assert_eq!(markers(&output_bytes(prefix)), b"bc");
    assert!(c.output_gate_armed());
    let resumed = c.resync_output(
        &[
            packet(VIDEO, b'x', false),
            packet(VIDEO, b'r', true),
            packet(VIDEO, b's', false),
        ]
        .concat(),
    );
    assert_eq!(resumed.len(), 1);
    assert!(resumed[0].discontinuity);
    assert_eq!(markers(&resumed[0].bytes), b"r");
}

#[test]
fn resync_preserves_every_pre_loss_packet_in_mixed_batch() {
    let mut c = continuity();
    prime(&mut c);
    let mixed = [
        packet(VIDEO, b'c', false),
        packet(VIDEO, b'd', false),
        vec![0; 8],
        pat(PMT),
        pmt(PMT, VIDEO, 0x1b),
        packet(VIDEO, b'x', false),
        packet(VIDEO, b'r', true),
        packet(VIDEO, b's', false),
    ]
    .concat();
    assert_eq!(
        markers(&output_bytes(c.resync_output(&mixed))),
        b"bcdr",
        "complete pre-loss packets must precede first resumed RAI"
    );
}

#[test]
fn resync_uses_cached_psi_at_first_post_loss_rai() {
    let mut c = continuity();
    prime(&mut c);
    let mixed = [
        vec![0; 8],
        packet(VIDEO, b'x', false),
        packet(VIDEO, b'r', true),
        packet(VIDEO, b's', false),
    ]
    .concat();
    assert_eq!(
        markers(&output_bytes(c.resync_output(&mixed))),
        b"br",
        "no new PAT/PMT is needed to resume"
    );
}

#[test]
fn resync_synthetic_vector_keeps_prefix_and_resumes_without_new_psi() {
    let vector = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/vectors/media/transport-resync.ts"
    ));
    let mut c = continuity();
    let output = c.resync_output(vector);
    assert_eq!(output.len(), 2);
    assert_eq!(markers(&output[0].bytes), b"abcd");
    assert!(!output[0].discontinuity);
    assert_eq!(markers(&output[1].bytes), b"rs");
    assert!(output[1].discontinuity);
}

pub(in crate::live_session) mod repeats {
    use super::*;

    const FRAME: u64 = 3_600;

    /// One group of pictures of `frames`: tables, then frames of four packets. The first
    /// carries a random access indicator, the decode time and the frame number.
    fn group(frames: std::ops::Range<u64>, marker: u8) -> Vec<u8> {
        let mut out = [pat(PMT), pmt(PMT, VIDEO, 0x1b)].concat();
        for n in frames.clone() {
            for part in 0..4u8 {
                let mut p = packet(VIDEO, marker ^ part ^ (n as u8), n == frames.start);
                let payload = if n == frames.start { 6 } else { 4 };
                if part == 0 {
                    let t = n * FRAME;
                    p[payload..payload + 14].copy_from_slice(&[
                        0,
                        0,
                        1,
                        0xe0,
                        0,
                        0,
                        0x80,
                        0x80,
                        5,
                        0x21 | ((t >> 29) as u8 & 0x0e),
                        (t >> 22) as u8,
                        (t >> 14) as u8 | 1,
                        (t >> 7) as u8,
                        (t << 1) as u8 | 1,
                    ]);
                } else {
                    p[1] &= !0x40;
                    if n == frames.start {
                        p[5] = 0;
                    }
                }
                p[40..48].copy_from_slice(&n.to_be_bytes());
                out.extend(p);
            }
        }
        out
    }

    #[test]
    fn media_held_for_a_video_frame_gets_out_before_the_session_is_stale() {
        let mut c = continuity();
        c.live_recovery.stale_upstream_timeout_ms = 300;
        c.skip_repeats();
        c.resync_output(&stream(0..4));
        // The clock restarts at a known time with another picture, and no video follows it.
        let picture = &group(25..50, 0x12)[2 * TS_PACKET_LEN..6 * TS_PACKET_LEN];
        let first = output_bytes(c.resync_output(picture));
        assert!(first.len() <= TS_PACKET_LEN, "the frame is undecided");
        std::thread::sleep(Duration::from_millis(160));
        let later = output_bytes(c.resync_output(&packet(0x1ff, 1, false).repeat(2)));
        assert!(later.len() >= 4 * TS_PACKET_LEN, "{} bytes", later.len());
    }

    pub(in crate::live_session) fn stream(groups: std::ops::Range<u64>) -> Vec<u8> {
        groups
            .flat_map(|g| group(g * 25..(g + 1) * 25, 0x55))
            .collect()
    }

    fn filtering() -> Continuity {
        let mut c = continuity();
        c.skip_repeats();
        c
    }

    /// The stream, cut inside a packet, and the bytes the emitter sends after the cut.
    fn repeated() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        let s = stream(0..20);
        let group = s.len() / 20;
        let cut = group * 12 + 50 * TS_PACKET_LEN + 52;
        (s[..cut].to_vec(), s[group * 3..].to_vec(), s)
    }

    #[test]
    fn a_repeat_is_left_out_without_a_discontinuity() {
        let (before, after, whole) = repeated();
        let mut c = filtering();
        let mut out = c.resync_output(&before);
        out.extend(c.resync_output(&after));
        assert!(out.iter().all(|chunk| !chunk.discontinuity));
        assert!(output_bytes(out) == output_bytes(filtering().resync_output(&whole)));
        assert!(!c.output_gate_armed());
    }

    #[test]
    fn a_repeat_on_a_restarted_clock_does_not_wait_for_a_keyframe() {
        let (before, _, whole) = repeated();
        // The same media from group 3 on, with timestamps that start at 0 again.
        let mut after = whole[whole.len() / 20 * 3..].to_vec();
        for p in after.as_chunks_mut::<TS_PACKET_LEN>().0 {
            let at = if p[3] & 0x20 != 0 { 6 } else { 4 };
            if ts_pid(p) == VIDEO && p[at..at + 4] == [0, 0, 1, 0xe0] {
                let n = u64::from_be_bytes(p[40..48].try_into().unwrap());
                let t = (n - 75) * FRAME;
                p[at + 9..at + 14].copy_from_slice(&[
                    0x21 | ((t >> 29) as u8 & 0x0e),
                    (t >> 22) as u8,
                    (t >> 14) as u8 | 1,
                    (t >> 7) as u8,
                    (t << 1) as u8 | 1,
                ]);
            }
        }
        let numbers = |bytes: &[u8]| -> Vec<u64> {
            let packets = bytes.as_chunks::<TS_PACKET_LEN>().0.iter();
            packets
                .filter(|p| ts_pid(p.as_slice()) == VIDEO)
                .map(|p| u64::from_be_bytes(p[40..48].try_into().unwrap()))
                .collect()
        };
        let mut c = filtering();
        let mut out = c.resync_output(&before);
        out.extend(c.resync_output(&after));
        assert!(out.iter().all(|chunk| !chunk.discontinuity));
        let want = output_bytes(filtering().resync_output(&whole));
        assert_eq!(numbers(&output_bytes(out)), numbers(&want));
    }

    #[test]
    fn a_repeat_passes_when_the_setting_is_off() {
        let (before, after, whole) = repeated();
        let mut c = continuity();
        let mut out = c.resync_output(&before);
        out.extend(c.resync_output(&after));
        assert!(out.iter().any(|chunk| chunk.discontinuity));
        assert!(output_bytes(out).len() > whole.len());
    }

    #[test]
    fn a_piece_skip_forgets_the_held_frame() {
        let s = stream(0..20);
        let group = s.len() / 20;
        let mut c = filtering();
        c.resync_output(&s[..group * 10]);
        // The clock goes back; the first frame of the copy is held.
        c.resync_output(&s[group * 2..group * 2 + 6 * TS_PACKET_LEN]);
        c.arm_output_gate();
        let out = c.resync_output(&s[group * 12..]);
        assert!(out[0].discontinuity);
        let first = out[0].bytes.as_chunks::<TS_PACKET_LEN>().0;
        let video = first
            .iter()
            .find(|p| ts_pid(p.as_slice()) == VIDEO)
            .unwrap();
        assert_eq!(video[40..48], (12 * 25u64).to_be_bytes());
    }

    /// After a stall the copy arrives in a burst, and the engine skips ahead into it.
    #[test]
    fn a_piece_skip_into_the_copy_goes_on_where_the_output_stopped() {
        let (before, after, whole) = repeated();
        let want = output_bytes(filtering().resync_output(&whole));
        let group = whole.len() / 20;
        for stopped in [
            before.len(),
            before.len() - 7 * TS_PACKET_LEN - 9,
            group * 11,
        ] {
            for landed in [group, group * 4 + 33 * TS_PACKET_LEN + 70, group * 7] {
                let mut c = filtering();
                let mut out = c.resync_output(&before[..stopped]);
                c.arm_output_gate();
                out.extend(c.resync_output(&after[landed..]));
                let label = format!("stopped {stopped} landed {landed}");
                assert!(out.iter().all(|chunk| !chunk.discontinuity), "{label}");
                assert!(output_bytes(out) == want, "{label}");
                assert!(!c.output_gate_armed());
            }
        }
    }

    #[test]
    fn piece_skips_within_the_copy_go_on_where_the_output_stopped() {
        let (before, after, whole) = repeated();
        let want = output_bytes(filtering().resync_output(&whole));
        let group = whole.len() / 20;
        let mut c = filtering();
        let mut out = c.resync_output(&before);
        out.extend(c.resync_output(&after[..group * 2 + 500]));
        c.arm_output_gate();
        out.extend(c.resync_output(&after[group * 4 + 70..group * 5]));
        c.arm_output_gate();
        out.extend(c.resync_output(&after[group * 6 + 900..]));
        assert!(out.iter().all(|chunk| !chunk.discontinuity));
        assert!(output_bytes(out) == want);
    }

    #[test]
    fn new_video_withheld_after_a_piece_skip_is_not_taken_for_shown() {
        let (before, _, whole) = repeated();
        let group = whole.len() / 20;
        let mut c = filtering();
        c.resync_output(&before);
        c.arm_output_gate();
        // New video without a keyframe, so the gate withholds it, and then a copy of it all.
        let landed = group * 14 + 20 * TS_PACKET_LEN;
        let cut = group * 14 + 60 * TS_PACKET_LEN;
        let withheld = c.resync_output(&whole[landed..cut]);
        assert!(withheld.is_empty());
        let out = c.resync_output(&whole[group * 5..]);
        assert!(out[0].discontinuity, "the skip is still reported");
    }

    #[test]
    fn credit_follows_the_bytes_that_play() {
        let (before, after, _) = repeated();
        let group = (stream(0..20)).len() / 20;
        let credit = |port| {
            Arc::new(OutputCredit {
                producer: SocketAddrV4::new([127, 0, 0, 1].into(), port),
                kind: CandidateKind::Discovered,
                inbound: false,
                credited: std::sync::atomic::AtomicBool::new(false),
            })
        };
        let mut c = filtering();
        c.resync_output_credited(&before, Some(credit(1)));
        c.pending_credit.clear();
        let copy = group * 5;
        assert!(c
            .resync_output_credited(&after[..copy], Some(credit(2)))
            .iter()
            .all(|out| out.bytes.len() < 4 * TS_PACKET_LEN));
        c.pending_credit.clear();
        let out = c.resync_output_credited(&after[copy..], Some(credit(3)));
        assert!(!out.is_empty());
        assert_eq!(out.len(), c.pending_credit.len());
        let ports: Vec<_> = c
            .pending_credit
            .iter()
            .flatten()
            .map(|c| c.producer.port())
            .collect();
        assert!(ports.iter().all(|&port| port == 3), "{ports:?}");
    }
}
