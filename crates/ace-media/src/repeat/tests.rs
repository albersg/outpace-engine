use super::*;
use crate::mpegts::{TsResync, TS_PACKET_LEN as PKT};

const FRAME: u64 = 3_600; // 25 fps
const VIDEO: u16 = 0x100;
const AUDIO: u16 = 0x101;

/// Synthetic program: PAT/PMT before each keyframe, video frames of several packets and
/// one audio packet per frame. Every packet's content is unique to its frame and `seed`.
struct Source {
    cc: [u8; 4],
    seed: u64,
}

impl Source {
    fn new(seed: u64) -> Self {
        Self { cc: [0; 4], seed }
    }

    fn packet(&mut self, slot: usize, pid: u16, start: bool, head: &[u8], salt: u64) -> Vec<u8> {
        let mut p = vec![
            0x47,
            (pid >> 8) as u8 | if start { 0x40 } else { 0 },
            pid as u8,
        ];
        p.push(0x10 | self.cc[slot]);
        self.cc[slot] = (self.cc[slot] + 1) & 15;
        p.extend_from_slice(head);
        let mut x = (salt ^ self.seed.rotate_left(40)).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        while p.len() < PKT {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            // Never a sync byte, so a cut packet cannot lock by accident.
            p.push((x as u8) & 0x3f);
        }
        p
    }

    /// Frames `range`, with their clock shifted by `offset`.
    fn frames(&mut self, range: std::ops::Range<u64>, offset: u64) -> Vec<u8> {
        let mut out = Vec::new();
        for n in range {
            if n % 25 == 0 {
                out.extend(self.packet(0, 0, true, &[0], 1));
                out.extend(self.packet(1, 0x1000, true, &[0], 2));
            }
            let dts = offset + n * FRAME;
            let packets = if n % 25 == 0 { 20 } else { 5 };
            for i in 0..packets {
                let head = if i == 0 { pes(0xe0, dts) } else { vec![] };
                out.extend(self.packet(2, VIDEO, i == 0, &head, n * 64 + i + 10));
            }
            out.extend(self.packet(3, AUDIO, true, &pes(0xc0, dts), n * 64 + 60));
        }
        out
    }
}

fn pes(id: u8, dts: u64) -> Vec<u8> {
    let mut p = vec![0, 0, 1, id, 0, 0, 0x80, 0xc0, 10];
    for (tag, t) in [(0x31, dts + 2 * FRAME), (0x11, dts)] {
        p.extend([
            tag | ((t >> 29) as u8 & 0x0e),
            (t >> 22) as u8,
            (t >> 14) as u8 | 1,
            (t >> 7) as u8,
            (t << 1) as u8 | 1,
        ]);
    }
    p
}

struct Run {
    bytes: Vec<u8>,
    gaps: Vec<usize>,
    skipped: Vec<SkippedRepeat>,
}

/// The production order: raw bytes, packet alignment, then the filter.
fn run_at(raw: &[u8], chunk: usize, mut clock: impl FnMut(usize) -> Duration) -> Run {
    let (mut resync, mut filter) = (TsResync::new(), RepeatFilter::new());
    let start = Instant::now();
    let mut run = Run {
        bytes: vec![],
        gaps: vec![],
        skipped: vec![],
    };
    for (i, part) in raw.chunks(chunk).enumerate() {
        let aligned = resync.push_report(part);
        let out = filter.push(aligned, start + clock(i * chunk));
        for b in &out.boundaries {
            assert!(b.output_offset <= out.bytes.len() && b.output_offset % PKT == 0);
            run.gaps.push(run.bytes.len() + b.output_offset);
        }
        assert_eq!(
            out.selected.iter().map(|r| r.len()).sum::<usize>(),
            out.bytes.len()
        );
        run.bytes.extend(out.bytes);
        run.skipped.extend(out.skipped);
    }
    run
}

fn run(raw: &[u8]) -> Run {
    run_at(raw, 1 << 20, |_| Duration::ZERO)
}

/// What an uninterrupted stream looks like after alignment (one packet stays buffered).
fn aligned(raw: &[u8]) -> Vec<u8> {
    TsResync::new().push(raw)
}

/// Aligned packets without any loss.
fn whole(packets: &[u8]) -> crate::mpegts::TsResyncOutput {
    crate::mpegts::TsResyncOutput {
        selected: vec![],
        consumed: packets.len(),
        bytes: packets.to_vec(),
        discarded_bytes: 0,
        boundaries: vec![],
        lost_sync: false,
    }
}

/// Byte offset of the packet that opens the program tables before keyframe `n`.
fn key(frames: u64) -> usize {
    assert_eq!(frames % 25, 0);
    Source::new(1).frames(0..frames, 0).len()
}

fn assert_same(got: &[u8], want: &[u8]) {
    let at = got.iter().zip(want).position(|(a, b)| a != b);
    assert!(
        got == want,
        "{} packets instead of {}, first difference in packet {:?}",
        got.len() / PKT,
        want.len() / PKT,
        at.map(|at| at / PKT)
    );
}

#[test]
fn a_stream_without_repeats_is_unchanged() {
    let s = Source::new(1).frames(0..500, 0);
    let got = run(&s);
    assert_same(&got.bytes, &aligned(&s));
    assert!(got.gaps.is_empty() && got.skipped.is_empty());
}

#[test]
fn a_repeat_cut_between_packets_is_left_out() {
    let s = Source::new(1).frames(0..1000, 0);
    let cut = key(750) + 40 * PKT;
    let raw = [&s[..cut], &s[key(100)..]].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&s));
    assert!(
        got.gaps.is_empty(),
        "the stream goes on without a discontinuity"
    );
    assert_eq!(got.skipped.len(), 1);
    assert_eq!(got.skipped[0].duration.as_secs(), 26);
}

#[test]
fn a_repeat_cut_inside_a_packet_goes_on_at_the_cut_byte_at_any_read_size() {
    let s = Source::new(1).frames(0..1000, 0);
    for within in [1, 52, 136, 187] {
        let cut = key(750) + 40 * PKT + within;
        let raw = [&s[..cut], &s[key(100)..]].concat();
        for chunk in [1 << 20, 65_536, 7_777, PKT * 3] {
            let got = run_at(&raw, chunk, |_| Duration::ZERO);
            assert_same(&got.bytes, &aligned(&s));
            assert!(got.gaps.is_empty());
            assert_eq!(got.skipped.len(), 1);
        }
    }
}

#[test]
fn two_copies_in_a_row_are_both_left_out() {
    let s = Source::new(1).frames(0..1000, 0);
    let cut = key(750) + 40 * PKT + 70;
    let raw = [&s[..cut], &s[key(100)..cut], &s[key(100)..]].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&s));
    assert!(got.gaps.is_empty());
}

#[test]
fn a_copy_that_stops_short_and_sends_the_rest_again_is_left_out() {
    let s = Source::new(1).frames(0..1000, 0);
    let cut = key(750) + 40 * PKT + 70;
    let short = key(750) - 30 * PKT;
    let raw = [&s[..cut], &s[key(100)..short + 90], &s[short..]].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&s));
    assert!(got.gaps.is_empty());
}

#[test]
fn a_clock_restart_with_new_video_passes_through() {
    for within in [0, 52] {
        let a = Source::new(1).frames(0..1000, 0);
        let b = Source::new(2).frames(0..500, 0);
        // Straight back over timestamps already sent, with different pictures.
        let raw = [&a[..key(750) + 40 * PKT + within], &b[..]].concat();
        let got = run(&raw);
        let want = TsResync::new().push_report(&raw);
        assert_same(&got.bytes, &want.bytes);
        let losses: Vec<_> = want.boundaries.iter().map(|b| b.output_offset).collect();
        assert_eq!(
            got.gaps, losses,
            "losses are still reported where they were"
        );
        assert!(got.skipped.is_empty());
    }
}

#[test]
fn the_recorded_sequence_keeps_only_new_video() {
    // A live capture: 27.6 s again, then the clock 1058 s back with new video, then that
    // clock's first 3 s again. Every splice falls inside a packet.
    let far = 2_000 * 90_000;
    let a = Source::new(1).frames(0..1000, far);
    let b = Source::new(2).frames(0..400, far - 1_018 * 90_000);
    let (cut, end) = (key(750) + 40 * PKT + 52, key(775) + 31 * PKT + 64);
    let restart = key(75) + 4 * PKT + 32;
    let raw = [&a[..cut], &a[key(50)..end], &b[..restart], &b[..]].concat();
    let got = run(&raw);
    let new = [&a[..end], &b[..]].concat();
    assert_same(&got.bytes, &TsResync::new().push(&new));
    assert_eq!(
        got.gaps.len(),
        1,
        "only the clock restart is a discontinuity"
    );
    assert_eq!(got.skipped.len(), 2);
}

#[test]
fn a_repeat_from_before_the_first_frame_is_left_out_from_the_first_known_frame() {
    let s = Source::new(1).frames(0..1000, 0);
    let (joined, cut) = (key(400), key(750) + 40 * PKT + 70);
    let raw = [&s[joined..cut], &s[key(100)..]].concat();
    let got = run(&raw);
    assert_eq!(got.skipped.len(), 1);
    let unseen = key(400) - key(100);
    // Frames 400..750 arrive once, the unseen 100..400 once, and then what is new.
    let want = aligned(&s[joined..]).len() + unseen;
    let (got_packets, want) = (got.bytes.len() / PKT, want / PKT);
    assert!(
        got_packets.abs_diff(want) <= 4,
        "{got_packets} packets instead of {want}: {:?} {:?}",
        got.skipped,
        got.gaps.iter().map(|g| g / PKT).collect::<Vec<_>>()
    );
    assert!(
        !got.gaps.is_empty(),
        "going back to the cut is a discontinuity"
    );
}

#[test]
fn new_video_after_a_partial_copy_is_kept() {
    let s = Source::new(1).frames(0..800, 0);
    let b = Source::new(2).frames(300..700, 0);
    let cut = key(750) + 40 * PKT;
    let raw = [&s[..cut], &s[key(100)..key(300)], &b[..]].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&[&s[..cut], &b[..]].concat()));
    assert_eq!(got.gaps, vec![cut]);
}

#[test]
fn a_stream_that_only_loops_is_shown_again_after_a_while() {
    let s = Source::new(1).frames(0..250, 0);
    let raw = s.repeat(20);
    let rate = s.len() as f64 / 10.0; // real time
    let got = run_at(&raw, 64 * PKT, |at| {
        Duration::from_secs_f64(at as f64 / rate)
    });
    let shown = got.bytes.len() as f64 / s.len() as f64;
    assert!((15.0..18.0).contains(&shown), "{shown} of 20 loops");
}

#[test]
fn frames_without_decode_times_pass_through() {
    // B-frames with only a presentation time look like a clock going back every time.
    let mut src = Source::new(1);
    let mut s = Vec::new();
    for n in 0..400u64 {
        let pts = [2, 0, 1, 5, 3, 4][(n % 6) as usize] + n / 6 * 6;
        let mut head = pes(0xe0, pts * FRAME);
        head[7] = 0x80;
        for i in 0..5 {
            let head = if i == 0 { head.clone() } else { vec![] };
            s.extend(src.packet(2, VIDEO, i == 0, &head, n * 64 + i));
        }
    }
    let got = run(&s);
    assert_same(&got.bytes, &aligned(&s));
    assert!(got.gaps.is_empty() && got.skipped.is_empty());
}

#[test]
fn held_data_is_bounded() {
    let s = Source::new(1).frames(0..500, 0);
    let mut src = Source::new(1);
    // A known timestamp whose frame never ends.
    let mut endless = src.packet(2, VIDEO, true, &pes(0xe0, 100 * FRAME), 1);
    for i in 0..60_000 {
        endless.extend(src.packet(2, VIDEO, false, &[], i));
    }
    let raw = [&s[..], &endless[..]].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&raw));
}

#[test]
fn reset_drops_what_was_held_and_still_finds_the_next_repeat() {
    let s = Source::new(1).frames(0..1000, 0);
    let mut filter = RepeatFilter::new();
    let now = Instant::now();
    let cut = key(500);
    filter.push(whole(&s[..cut]), now);
    let held = filter.push(whole(&s[key(100)..key(100) + 6 * PKT]), now);
    assert!(
        held.bytes.len() <= 2 * PKT,
        "tables may pass, the frame is held"
    );
    filter.reset();
    let later = filter.push(whole(&s[key(525)..key(600)]), now);
    assert_same(&later.bytes, &s[key(525)..key(600)]);
    let again = filter.push(whole(&s[key(550)..key(625)]), now);
    assert_eq!(again.skipped.len(), 1);
}

#[test]
fn every_cut_position_within_a_group_of_pictures_is_seamless() {
    let s = Source::new(1).frames(0..450, 0);
    let want = aligned(&s);
    let first = key(325);
    for packet in 0..(key(350) - first) / PKT {
        let cut = first + packet * PKT + packet * 37 % PKT;
        let raw = [&s[..cut], &s[key(100)..]].concat();
        let got = run(&raw);
        assert_same(&got.bytes, &want);
        assert!(got.gaps.is_empty(), "packet {packet}");
    }
}

/// `REPEAT_CAPTURE=<file.ts> cargo test -p ace-media replay_capture -- --ignored --nocapture`
#[test]
#[ignore = "replays a private capture named by REPEAT_CAPTURE"]
fn replay_capture() {
    let Some(path) = std::env::var_os("REPEAT_CAPTURE") else {
        eprintln!("skipping: REPEAT_CAPTURE is not set");
        return;
    };
    let raw = std::fs::read(&path).expect("readable capture");
    let got = run(&raw);
    println!(
        "{} of {} packets kept, gaps at {:?}, skipped {:?}",
        got.bytes.len() / PKT,
        raw.len() / PKT,
        got.gaps.iter().map(|gap| gap / PKT).collect::<Vec<_>>(),
        got.skipped
    );
    if let Some(out) = std::env::var_os("REPEAT_OUTPUT") {
        std::fs::write(out, got.bytes).expect("writable output");
    }
}

/// Audio and video packets only.
fn media(bytes: &[u8]) -> Vec<&[u8]> {
    let packets = bytes.chunks(PKT);
    packets
        .filter(|p| [VIDEO, AUDIO].contains(&ts_pid(p)))
        .collect()
}

/// `REPEAT_ROUNDS` runs a longer campaign.
#[test]
fn random_cuts_copies_and_read_sizes_leave_the_original_stream() {
    let rounds = std::env::var("REPEAT_ROUNDS").map_or(60, |n| n.parse().unwrap());
    let s = Source::new(1).frames(0..600, 0);
    let want = aligned(&s);
    let mut x = 0x2545_f491_4f6c_dd1d_u64;
    let mut random = |below: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x as usize % below
    };
    for round in 0..rounds {
        let cut = key(300) + random(key(500) - key(300));
        // Half of the copies start with a frame, as recorded ones do, half at any packet.
        let any = (cut / PKT - 200 - random(key(275) / PKT - 400)) * PKT;
        let whole_frames = round % 2 == 0;
        let from = if whole_frames {
            let starts = |at: &usize| s[at + 1] == 0x41 && s[at + 2] == 0;
            (0..=any).rev().step_by(PKT).find(starts).unwrap()
        } else {
            any
        };
        let chunk = [1 << 20, 100_000, 4_096, 1 + random(50_000)][random(4)];
        let raw = [&s[..cut], &s[from..]].concat();
        let got = run_at(&raw, chunk, |_| Duration::ZERO);
        let label = format!("round {round}: cut {cut} from {from} chunk {chunk}");
        assert_eq!(got.skipped.len(), 1, "{label}");
        let extra = (got.bytes.len() as i64 - want.len() as i64) / PKT as i64;
        // One cut in 256 puts a byte equal to the sync byte where the next packet is expected.
        // Alignment then notices a packet late and the exact cut is not found either.
        let late = raw.get(cut - cut % PKT + PKT) == Some(&0x47) && !cut.is_multiple_of(PKT);
        if whole_frames && !late {
            // Program tables sent just before a cut may come twice; media may not.
            assert!((0..=2).contains(&extra), "{label}: {extra} packets");
            assert!(media(&got.bytes) == media(&want), "{label}");
        } else {
            // Packets before the copy's first whole frame may leave, and hide the exact cut:
            // the stream then goes on at the next new frame.
            assert!((-30..=30).contains(&extra), "{label}: {extra} packets");
            assert!(
                got.bytes
                    .ends_with(&s[cut + 40 * PKT - cut % PKT..want.len()]),
                "{label}"
            );
        }
    }
}
