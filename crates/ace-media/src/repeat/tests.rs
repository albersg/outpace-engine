use super::*;
use crate::mpegts::{TsResync, TS_PACKET_LEN as PKT};

const FRAME: u64 = 3_600; // 25 fps
const VIDEO: u16 = 0x100;
const AUDIO: u16 = 0x101;

/// Synthetic program: PAT/PMT before each keyframe, video frames of several packets and
/// one audio packet per frame. Every packet's content is unique to its frame and `seed`.
pub(crate) struct Source {
    cc: [u8; 4],
    seed: u64,
}

impl Source {
    pub(crate) fn new(seed: u64) -> Self {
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
    pub(crate) fn frames(&mut self, range: std::ops::Range<u64>, offset: u64) -> Vec<u8> {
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
                if i == 0 && n % 2 == 0 {
                    let head = [&pcr(dts)[..], &head].concat();
                    out.extend(self.packet(2, VIDEO, true, &head, n * 64 + 10));
                    let start = out.len() - PKT;
                    out[start + 3] |= 0x20;
                    continue;
                }
                out.extend(self.packet(2, VIDEO, i == 0, &head, n * 64 + i + 10));
            }
            out.extend(self.packet(3, AUDIO, true, &pes(0xc0, dts), n * 64 + 60));
        }
        out
    }
}

/// An adaptation field with a program clock reference.
fn pcr(dts: u64) -> [u8; 8] {
    let t = dts & ((1 << 33) - 1);
    let [a, b, c, d] = ((t >> 1) as u32).to_be_bytes();
    [7, 0x10, a, b, c, d, (t as u8) << 7 | 0x7e, 0]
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

/// Clear the marks the filter puts on a restarted clock, and return where they were.
fn unmark(bytes: &mut [u8], source: &[u8]) -> Vec<usize> {
    let mut marked = vec![];
    for (i, (got, want)) in bytes.chunks_mut(PKT).zip(source.chunks(PKT)).enumerate() {
        if has_pcr(got) && got[5] != want[5] {
            assert_eq!(got[5], want[5] | 0x80);
            got[5] = want[5];
            marked.push(i);
        }
    }
    marked
}

#[test]
fn a_repeat_on_a_restarted_clock_is_left_out_and_goes_on_at_the_cut() {
    // The new clock is far back, near, or so far back that it wraps to look ahead.
    for old in [2_000 * 90_000, 0, 15 * 3_600 * 90_000] {
        for within in [0, 52] {
            let a = Source::new(1).frames(0..1000, old);
            let cut = key(750) + 40 * PKT + within;
            // Sent again from frame 500, whose time is now 0.
            let b = Source::new(1).frames(0..1000, (1 << 33) - 500 * FRAME);
            let raw = [&a[..cut], &b[key(500)..]].concat();
            for chunk in [1 << 20, 7_777, PKT * 3] {
                if within == 0 && chunk == PKT * 3 {
                    // Tables read before the frame that goes back get out ahead of it.
                    continue;
                }
                let mut got = run_at(&raw, chunk, |_| Duration::ZERO);
                let cut = cut / PKT * PKT;
                let want = [&a[..cut], &aligned(&b)[cut..]].concat();
                let marked = unmark(&mut got.bytes, &want);
                assert_same(&got.bytes, &want);
                assert!(got.gaps.is_empty(), "no wait for a keyframe");
                assert_eq!(got.skipped.len(), 1);
                assert_eq!(marked.len(), 1, "the new clock is announced once");
                assert!((0..12).contains(&(marked[0] - cut / PKT)));
            }
        }
    }
}

#[test]
fn a_repeat_on_a_restarted_clock_is_left_out_every_time_it_is_sent() {
    // As recorded: the copy itself is sent twice, and later the new clock goes back to
    // video that was only shown on the old one.
    let a = Source::new(1).frames(0..1000, 2_000 * 90_000);
    let b = Source::new(1).frames(0..1000, (1 << 33) - 500 * FRAME);
    let (cut, short) = (key(750) + 40 * PKT, key(725) + 9 * PKT + 24);
    let raw = [
        &a[..cut],
        &b[key(500)..short],
        &b[key(500)..key(775)],
        &b[key(600)..],
    ]
    .concat();
    let mut got = run(&raw);
    let want = [&a[..cut], &aligned(&b)[cut..]].concat();
    assert_eq!(unmark(&mut got.bytes, &want).len(), 1);
    assert_same(&got.bytes, &want);
    assert!(got.gaps.is_empty());
    assert_eq!(got.skipped.len(), 2);
}

#[test]
fn a_restarted_clock_after_a_still_picture_passes_through() {
    // Every group of pictures is the same, so the first frame says nothing about a repeat.
    let still = |groups: u64, from: u64| {
        let groups = (0..groups).map(|g| Source::new(1).frames(0..25, from + g * 25 * FRAME));
        groups.collect::<Vec<_>>().concat()
    };
    let raw = [still(10, 2_000 * 90_000), still(10, 0)].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&raw));
    assert!(got.skipped.is_empty());
}

#[test]
fn new_video_after_a_partial_copy_on_a_restarted_clock_is_kept() {
    let a = Source::new(1).frames(0..750, 2_000 * 90_000);
    let copy = Source::new(1).frames(0..600, (1 << 33) - 500 * FRAME);
    let b = Source::new(2).frames(100..400, 0);
    let raw = [&a[..], &copy[key(500)..], &b].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&[&a[..], &b].concat()));
    assert_eq!(got.gaps, vec![a.len()]);
    assert_eq!(got.skipped.len(), 1);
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
fn a_frame_too_large_to_hold_passes_at_any_read_size() {
    let mut src = Source::new(1);
    let mut s = Vec::new();
    for n in 0..4u64 {
        let packets = if n == 1 { MAX_HELD / PKT + 10 } else { 5 };
        for i in 0..packets as u64 {
            let head = if i == 0 { pes(0xe0, n * FRAME) } else { vec![] };
            s.extend(src.packet(2, VIDEO, i == 0, &head, n << 32 | i));
        }
    }
    // Goes back to the large frame.
    let raw = [&s[..], &s[5 * PKT..]].concat();
    let by_piece = run(&raw);
    let at_once = run_at(&raw, raw.len(), |_| Duration::ZERO);
    assert_same(&at_once.bytes, &by_piece.bytes);
    assert!(at_once.bytes.len() >= 2 * MAX_HELD);
}

#[test]
fn new_video_is_kept_when_many_audio_tracks_came_first() {
    let mut raw = Vec::new();
    let mut src = Source::new(1);
    for pid in 0x200..0x208 {
        raw.extend(src.packet(0, pid, true, &pes(0xc0, 0), u64::from(pid)));
    }
    raw.extend(src.frames(0..250, 0));
    raw.extend(Source::new(2).frames(0..250, 0));
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&raw));
    assert!(got.skipped.is_empty());
}

/// Frames where every second video PES has no timestamp.
fn half_timed(seed: u64, range: std::ops::Range<u64>) -> Vec<u8> {
    let mut src = Source::new(seed);
    let mut out = Vec::new();
    for n in range {
        for i in 0..5 {
            let mut head = if i == 0 { pes(0xe0, n * FRAME) } else { vec![] };
            if i == 0 && n % 2 == 1 {
                head = vec![0, 0, 1, 0xe0, 0, 0, 0x80, 0, 0];
            }
            out.extend(src.packet(2, VIDEO, i == 0, &head, n * 64 + i));
        }
    }
    out
}

#[test]
fn video_without_timestamps_is_compared_with_the_frame_before_it() {
    let s = half_timed(1, 0..400);
    let frame = 5 * PKT;
    let raw = [&s[..300 * frame], &s[100 * frame..]].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&s));
    assert_eq!(got.skipped.len(), 1);
    // A copy, then new untimed video, then a clock far ahead.
    let new = &half_timed(2, 0..400)[121 * frame..122 * frame];
    let far = half_timed(1, 2_000..2_010);
    let raw = [&s[..300 * frame], &s[100 * frame..121 * frame], new, &far].concat();
    let got = run(&raw);
    let found = got
        .bytes
        .chunks(PKT)
        .filter(|p| new.chunks(PKT).any(|n| n[4..] == p[4..]));
    assert_eq!(found.count(), 5, "new video is not dropped");
}

#[test]
fn a_loss_that_hides_the_cut_is_a_discontinuity() {
    let s = Source::new(1).frames(0..1000, 0);
    let cut = key(750) + 40 * PKT;
    // The copy breaks off and the stream goes on a little after the cut.
    let raw = [&s[..cut], &s[key(100)..key(725) + 70], &s[key(775)..]].concat();
    let got = run(&raw);
    let new = aligned(&s[key(775) + PKT..]);
    assert!(got.bytes.starts_with(&s[..cut]) && got.bytes.ends_with(&new));
    // The packet spliced at the loss may get out; the keyframe gate removes it.
    assert!(got.bytes.len() <= cut + PKT + new.len());
    assert_eq!(got.gaps, vec![cut]);
}

#[test]
fn a_different_frame_at_the_cut_is_kept() {
    let s = Source::new(1).frames(0..761, 0);
    let other = Source::new(2).frames(760..800, 0);
    // Frames up to 760 were shown. The copy stops before 760, and other pictures follow.
    let last = 6 * PKT;
    let raw = [&s[..], &s[key(100)..s.len() - last], &other[..]].concat();
    let got = run(&raw);
    assert_same(&got.bytes, &aligned(&[&s[..], &other[..]].concat()));
    assert_eq!(got.gaps, vec![s.len()]);
}

#[test]
fn an_unreported_splice_at_the_cut_still_joins() {
    // Alignment can miss the cut, and then the spliced packet looks like any other.
    let s = Source::new(1).frames(0..1000, 0);
    let cut = key(750) + 14 * PKT;
    let mut shown = s[..cut].to_vec();
    shown[cut - 60..].fill(0x3a);
    let now = Instant::now();
    let mut filter = RepeatFilter::new();
    let first = filter.push(whole(&shown), now);
    let rest = filter.push(whole(&s[key(100)..]), now);
    assert_same(&first.bytes, &shown);
    assert_eq!(rest.skipped.len(), 1);
    assert!(rest.boundaries.is_empty(), "{:?}", rest.boundaries);
    // The damaged frame stays, and new frames follow it.
    assert!(rest.bytes.ends_with(&s[key(750) + 23 * PKT..]));
    assert!(rest.bytes.len() <= s.len() - key(750));
}

#[test]
fn audio_is_not_held_for_long_while_video_is_missing() {
    let s = Source::new(1).frames(0..250, 0);
    let mut src = Source::new(2);
    let mut filter = RepeatFilter::new();
    let start = Instant::now();
    filter.push(whole(&s), start);
    // The clock restarts with a new picture, and then only audio follows.
    let mut sent = src.packet(2, VIDEO, true, &pes(0xe0, 10 * FRAME), 1);
    let mut got = filter.push(whole(&sent), start).bytes;
    for i in 0..10u64 {
        let audio = src.packet(3, AUDIO, true, &pes(0xc0, (10 + i) * FRAME), i);
        got.extend(
            filter
                .push(whole(&audio), start + Duration::from_secs(i))
                .bytes,
        );
        sent.extend(audio);
    }
    assert_same(&got, &sent);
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

/// All packets without their continuity counters. Program tables in a row count once per
/// kind, because those before a copy can get out ahead of it.
fn uncounted(bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut packets: Vec<Vec<u8>> = vec![];
    for packet in bytes.chunks(PKT) {
        let mut packet = packet.to_vec();
        packet[3] &= 0xf0;
        let is_table = |p: &[u8]| ![VIDEO, AUDIO].contains(&ts_pid(p));
        let mut row = packets.iter().rev().take_while(|p| is_table(p));
        if !is_table(&packet) || row.all(|p| *p != packet) {
            packets.push(packet);
        }
    }
    packets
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
        // Nothing new is lost, whatever the cut. Where alignment saw no loss, packets of the
        // copy's first, partial frame get out before its clock shows that it is old.
        let mut kept = media(&got.bytes).into_iter();
        let in_order = media(&want).into_iter().all(|w| kept.any(|k| k == w));
        // One cut in 256 puts a byte equal to the sync byte where the next packet is expected,
        // and alignment then reports the loss a packet late.
        let late = raw.get(cut - cut % PKT + PKT) == Some(&0x47) && !cut.is_multiple_of(PKT);
        assert!((in_order && got.gaps.is_empty()) || late, "{label}");
        let extra = (got.bytes.len() as i64 - want.len() as i64) / PKT as i64;
        let seen_loss = !cut.is_multiple_of(PKT) && !late;
        // Program tables sent just before a cut may come twice.
        let most = if whole_frames || seen_loss { 2 } else { 24 };
        assert!((0..=most).contains(&extra), "{label}: {extra} packets");
    }
}

/// The input jumps ahead into the copy, at any byte, sometimes twice.
#[test]
fn random_jumps_into_the_copy_rejoin_where_the_output_stopped() {
    let rounds = std::env::var("REPEAT_ROUNDS").map_or(60, |n| n.parse().unwrap());
    let s = Source::new(1).frames(0..600, 0);
    let want = media(&s[..s.len() - 2 * PKT]);
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x as usize % below
    };
    let now = Instant::now();
    for round in 0..rounds {
        let stopped = key(300) + random(key(400) - key(300));
        let (mut resync, mut filter) = (TsResync::new(), RepeatFilter::new());
        let mut got = filter.push(resync.push_report(&s[..stopped]), now).bytes;
        let mut landed = key(100) + random(key(250) - key(100));
        if round % 3 == 0 {
            filter.reset();
            let until = landed + random(key(25));
            let out = filter.push(TsResync::new().push_report(&s[landed..until]), now);
            assert!(out.rejoined.is_none());
            landed = until + random(key(25));
        }
        filter.reset();
        resync = TsResync::new();
        let chunk = [1 << 20, 100_000, 1 + random(50_000)][random(3)];
        let mut rejoined = 0;
        for part in s[landed..].chunks(chunk) {
            let out = filter.push(resync.push_report(part), now);
            match out.rejoined {
                Some(at) => {
                    rejoined += 1;
                    assert!(out.boundaries.is_empty());
                    got.extend(&out.bytes[at..]);
                }
                None if rejoined > 0 => got.extend(out.bytes),
                None => assert!(out.bytes.len() < key(25), "only a partial frame"),
            }
        }
        let label = format!("round {round}: stopped {stopped} landed {landed} chunk {chunk}");
        assert_eq!(rejoined, 1, "{label}");
        assert!(media(&got).starts_with(&want), "{label}");
    }
}

#[test]
fn every_cut_position_is_seamless_on_a_restarted_clock() {
    let a = Source::new(1).frames(0..450, 2_000 * 90_000);
    let b = Source::new(1).frames(0..450, (1 << 33) - 100 * FRAME);
    let first = key(325);
    for packet in 0..(key(350) - first) / PKT {
        let at = first + packet * PKT;
        let raw = [&a[..at + packet * 37 % PKT], &b[key(100)..]].concat();
        let mut got = run(&raw);
        let want = [&a[..at], &aligned(&b)[at..]].concat();
        unmark(&mut got.bytes, &want);
        assert_eq!(got.bytes.len(), want.len(), "packet {packet}");
        // A cut frame may keep its old timestamp or program tables.
        let media = |bytes: &[u8]| -> Vec<Vec<u8>> {
            media(bytes).iter().map(|p| p[60..].to_vec()).collect()
        };
        assert!(media(&got.bytes) == media(&want), "packet {packet}");
        assert!(got.gaps.is_empty() && got.skipped.len() == 1);
    }
}

#[test]
fn every_restarted_clock_in_one_read_is_announced() {
    let part = |range, clock| Source::new(1).frames(range, clock);
    let raw = [
        part(0..100, 2_000 * 90_000),
        part(50..150, 1_000 * 90_000),
        part(100..200, 0),
    ]
    .concat();
    for chunk in [raw.len(), 7_777] {
        let mut got = run_at(&raw, chunk, |_| Duration::ZERO);
        let want = [
            part(0..100, 2_000 * 90_000),
            part(100..150, 1_000 * 90_000),
            part(150..200, 0),
        ]
        .concat();
        assert_eq!(unmark(&mut got.bytes, &want).len(), 2, "reads of {chunk}");
        assert!(uncounted(&got.bytes) == uncounted(&aligned(&want)));
        assert_eq!(got.skipped.len(), 2);
        assert!(got.gaps.is_empty());
    }
}

#[test]
fn a_clock_that_restarts_again_within_the_copy_is_followed() {
    let part = |range, clock| Source::new(1).frames(range, clock);
    let a = part(0..200, 2_000 * 90_000);
    let new = part(200..300, 0);
    // The first copy stops at frame 125, and the next one has yet another clock.
    let raw = [&a[..], &part(50..125, 1_000 * 90_000), &part(75..300, 0)].concat();
    let mut got = run(&raw);
    let want = [&a[..], &new].concat();
    assert_eq!(unmark(&mut got.bytes, &want).len(), 1);
    assert!(uncounted(&got.bytes) == uncounted(&aligned(&want)));
    assert!(got.gaps.is_empty());
    assert_eq!(got.skipped.len(), 1);
    // New video on another clock ends the copy as before.
    let b = Source::new(2).frames(0..100, 0);
    let got = run(&[&a[..], &part(50..125, 1_000 * 90_000), &b].concat());
    assert_same(&got.bytes, &aligned(&[&a[..], &b].concat()));
    assert_eq!((got.gaps, got.skipped.len()), (vec![a.len()], 1));
}

#[test]
fn an_adaptation_field_longer_than_the_packet_has_no_clock() {
    let mut packet = [0u8; PKT];
    for (length, clock) in [(6, false), (7, true), (183, true), (184, false)] {
        packet[3..6].copy_from_slice(&[0x30, length, 0x10]);
        assert_eq!(has_pcr(&packet), clock, "{length}");
    }
}

#[test]
fn a_loop_that_restarts_its_clock_is_shown_again_after_a_while() {
    // Ten seconds of video, or one frame, sent over and over with another clock each time.
    for (frames, loops) in [(0..250, 20), (50..51, 3_000)] {
        let part = |n: u64, frames| Source::new(1).frames(frames, (n % 2) * 1_000 * 90_000);
        let first = Source::new(1).frames(0..250, 2_000 * 90_000);
        let seconds = (frames.end - frames.start) as f64 / 25.0;
        let one = part(0, frames.clone()).len();
        let again: Vec<u8> = (0..loops).flat_map(|n| part(n, frames.clone())).collect();
        let raw = [&first[..], &again].concat();
        let got = run_at(&raw, PKT * 4, |at| {
            Duration::from_secs_f64(at.saturating_sub(first.len()) as f64 / one as f64 * seconds)
        });
        let shown = (got.bytes.len() - first.len()) as f64 / one as f64 * seconds;
        let left_out = loops as f64 * seconds - shown;
        assert!((29.0..45.0).contains(&left_out), "{left_out} s left out");
    }
}
