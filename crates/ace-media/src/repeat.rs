//! Leaves out stretches of a live stream that its emitter sent before (#826).
//!
//! Some emitters, after their own source stalls, send the last seconds of the stream again
//! as a byte copy and then go on from the byte where they had stopped. The copy travels in
//! new, correctly signed pieces, so only the media shows that it is old.
//!
//! [`RepeatFilter`] reads aligned packets between [`TsResync`](crate::mpegts::TsResync) and
//! the keyframe gate. A repeat starts where the video decode clock goes back to a frame
//! already sent *and* that whole frame is identical: an encoder that restarts its clock
//! also reaches old timestamps, with new pictures. The copy is dropped one verified frame at
//! a time until the packets that preceded the cut come by again, and the stream goes on
//! right after them. Whatever cannot be shown to be a copy passes through.
//!
//! Nothing is held back while the clock advances. One frame is held while a copy is being
//! checked, and the packets around a loss until the next video frame starts, because
//! emitters cut inside a packet and that is how a repeat usually begins.

use crate::mpegts::{ts_payload_offset, ts_pid, TsResyncBoundary, TsResyncOutput, TS_PACKET_LEN};
use std::collections::VecDeque;
use std::ops::Range;
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// Frames remembered: 68 s at 60 fps, about 64 KiB.
const MAX_FRAMES: usize = 4096;
/// A clock that goes back further has restarted. Recorded repeats went back up to 54 s.
const MAX_BACK: i64 = 60 * 90_000;
/// After a copy that never reached the cut, a first new frame within this distance follows
/// on from what was shown.
const MAX_STEP: i64 = 90_000;
/// Repeats arrive in a burst. A stream still repeating after this long is a loop, and
/// showing it is better than showing nothing.
const MAX_SKIPPING: Duration = Duration::from_secs(30);
/// Most data held back while one frame is checked.
const MAX_HELD: usize = 8 << 20;
/// Elementary-stream packets that identify the cut.
const TAIL: usize = 8;
const CLOCK_BITS: u32 = 33;

/// A repeat that was left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkippedRepeat {
    /// Video frames verified and dropped.
    pub frames: u32,
    /// How far back the repeat started.
    pub duration: Duration,
}

/// Result of one [`RepeatFilter::push`].
#[derive(Debug, Default)]
pub struct RepeatOutput {
    pub bytes: Vec<u8>,
    /// The ranges `bytes` was taken from, in the previously held tail followed by this input.
    pub selected: Vec<Range<usize>>,
    /// Prefix decided in that combined input; the rest stays held.
    pub consumed: usize,
    /// Points in `bytes` that do not follow on from the data before them. Zero discarded
    /// bytes marks a join made here rather than a loss reported by the caller.
    pub boundaries: Vec<TsResyncBoundary>,
    /// Repeats that ended in this push.
    pub skipped: Vec<SkippedRepeat>,
}

impl RepeatOutput {
    /// Accept undecided input up to `end`, with the losses recorded inside it.
    fn keep_to(&mut self, end: usize, losses: &mut Vec<(usize, usize)>) {
        for (at, discarded) in losses.drain(..) {
            self.take(at);
            self.mark(discarded);
        }
        self.take(end);
    }

    fn take(&mut self, end: usize) {
        if end <= self.consumed {
            return;
        }
        match self.selected.last_mut() {
            Some(last) if last.end == self.consumed => last.end = end,
            _ => self.selected.push(self.consumed..end),
        }
        self.consumed = end;
    }

    fn drop_to(&mut self, end: usize, losses: &mut Vec<(usize, usize)>) {
        losses.clear();
        self.consumed = self.consumed.max(end);
    }

    fn mark(&mut self, discarded_bytes: usize) {
        let output_offset = self.selected.iter().map(Range::len).sum();
        match self.boundaries.last_mut() {
            Some(last) if last.output_offset == output_offset => {
                last.discarded_bytes += discarded_bytes;
            }
            _ => self.boundaries.push(TsResyncBoundary {
                output_offset,
                discarded_bytes,
            }),
        }
    }
}

struct Frame {
    dts: u64,
    /// `None` when a loss damaged it, so nothing can be compared with it.
    hash: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// Forwarded as it arrives.
    New,
    /// Held: a copy if the whole frame hashes to this.
    Copy(u64),
    /// Held: part of a copy that cannot be compared (the frame that was cut).
    Rest,
}

struct Current {
    dts: u64,
    hash: u64,
    damaged: bool,
    expect: Expect,
}

/// Where the stream was when it went back.
#[derive(Clone, Copy)]
struct Cut {
    dts: u64,
    tail: Option<[u64; TAIL]>,
}

/// The stream is at or before frames already sent.
struct Behind {
    cut: Cut,
    /// Set while a verified copy is being dropped.
    skipping: Option<SkippedRepeat>,
    /// Frames were forwarded after the cut, so going on from it is a discontinuity.
    forwarded: bool,
    looping: bool,
}

/// Hashes of the latest elementary-stream packets.
#[derive(Default)]
struct Tail {
    hashes: [u64; TAIL],
    len: usize,
}

impl Tail {
    fn push(&mut self, hash: u64) {
        self.hashes[self.len % TAIL] = hash;
        self.len += 1;
    }

    /// The last [`TAIL`] packets, oldest first.
    fn last(&self) -> Option<[u64; TAIL]> {
        let start = self.len.checked_sub(TAIL)?;
        Some(std::array::from_fn(|i| self.hashes[(start + i) % TAIL]))
    }
}

/// See the [module documentation](self).
#[derive(Default)]
pub struct RepeatFilter {
    held: Vec<u8>,
    holding: bool,
    /// Losses inside the undecided data: position and discarded bytes.
    losses: Vec<(usize, usize)>,
    /// State at a loss, until the next video frame tells whether a repeat follows.
    loss_cut: Option<Cut>,
    frames: VecDeque<Frame>,
    current: Option<Current>,
    last_dts: Option<u64>,
    behind: Option<Behind>,
    /// When the first repeat since the last new frame was found.
    repeating_since: Option<Instant>,
    tail: Tail,
    /// End of the last elementary-stream packet, in the undecided data.
    stream_end: usize,
    video_pid: Option<u16>,
    stream_pids: [u16; 8],
    stream_pid_count: usize,
}

impl RepeatFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Forget held data after a jump in the input. What was sent stays known.
    pub fn reset(&mut self) {
        self.held.clear();
        self.holding = false;
        self.losses.clear();
        self.loss_cut = None;
        self.current = None;
        self.behind = None;
        self.repeating_since = None;
        self.tail = Tail::default();
        self.stream_end = 0;
    }

    /// Filter what [`TsResync`](crate::mpegts::TsResync) aligned.
    pub fn push(&mut self, input: TsResyncOutput, now: Instant) -> RepeatOutput {
        let TsResyncOutput {
            bytes: input,
            boundaries: losses,
            lost_sync,
            ..
        } = input;
        let base = self.held.len();
        let data = if base == 0 {
            input
        } else {
            let mut data = std::mem::take(&mut self.held);
            data.extend_from_slice(&input);
            data
        };
        let mut out = RepeatOutput::default();
        let mut losses = losses.into_iter().peekable();
        let mut at = base;
        loop {
            while let Some(loss) = losses.next_if(|loss| base + loss.output_offset <= at) {
                self.cut(&mut out);
                if !self.skipping() {
                    self.losses.push((at, loss.discarded_bytes));
                }
            }
            let Some(packet) = data.get(at..at + TS_PACKET_LEN) else {
                break;
            };
            let next = at + TS_PACKET_LEN;
            let followed_by_loss = match losses.peek() {
                Some(loss) => base + loss.output_offset == next,
                None => lost_sync && next == data.len(),
            };
            if followed_by_loss {
                // Cut short and completed with foreign bytes: not worth reading.
                self.cut(&mut out);
            } else {
                self.packet(packet, at, now, &mut out);
            }
            at = next;
        }
        if self.holding && data.len() - out.consumed > MAX_HELD {
            self.forward_held(data.len(), &mut out);
            if let Some(current) = &mut self.current {
                current.expect = Expect::New;
            }
        }
        if !self.holding {
            out.keep_to(data.len(), &mut self.losses);
        }
        for loss in &mut self.losses {
            loss.0 -= out.consumed;
        }
        self.stream_end = self.stream_end.saturating_sub(out.consumed);
        self.held = data[out.consumed..].to_vec();
        out.bytes = match out.selected.as_slice() {
            [all] if *all == (0..data.len()) => data,
            ranges => {
                let mut bytes = Vec::with_capacity(ranges.iter().map(Range::len).sum());
                for range in ranges {
                    bytes.extend_from_slice(&data[range.clone()]);
                }
                bytes
            }
        };
        out
    }

    /// The stream was cut after the last packet read. Hold what follows until the next video
    /// frame shows whether the emitter went back.
    fn cut(&mut self, out: &mut RepeatOutput) {
        if let Some(current) = &mut self.current {
            current.damaged = true;
        }
        if self.holding || self.video_pid.is_none() {
            return;
        }
        if let Some(dts) = self.last_dts {
            self.loss_cut = Some(Cut {
                dts,
                tail: self.tail.last(),
            });
            // Tables after the last stream packet come again with the copy.
            out.keep_to(self.stream_end, &mut self.losses);
            self.holding = true;
        }
    }

    fn packet(&mut self, packet: &[u8], at: usize, now: Instant, out: &mut RepeatOutput) {
        // Scrambled and payload-free packets carry nothing to compare.
        let Some(payload) = ts_payload_offset(packet).filter(|_| packet[3] & 0xc0 == 0) else {
            return;
        };
        let pid = ts_pid(packet);
        if packet[1] & 0x40 != 0 {
            if let [0, 0, 1, id @ 0xbd..=0xfd, rest @ ..] = &packet[payload..] {
                self.learn(pid, *id);
                if self.video_pid == Some(pid) {
                    self.frame(decode_time(rest), at, now, out);
                }
            }
        }
        if !self.stream_pids[..self.stream_pid_count].contains(&pid) {
            return;
        }
        let hash = packet_hash(packet);
        self.tail.push(hash);
        self.stream_end = at + TS_PACKET_LEN;
        if let Some(current) = self
            .current
            .as_mut()
            .filter(|_| self.video_pid == Some(pid))
        {
            current.hash = mix(current.hash, hash);
        }
        if self.back_at_cut() {
            out.drop_to(at + TS_PACKET_LEN, &mut self.losses);
            self.end_skip(false, out);
            if let Some(current) = &mut self.current {
                current.expect = Expect::New;
            }
        }
    }

    fn learn(&mut self, pid: u16, stream_id: u8) {
        if self.video_pid.is_none() && (0xe0..=0xef).contains(&stream_id) {
            self.video_pid = Some(pid);
        }
        let count = self.stream_pid_count;
        if count < self.stream_pids.len() && !self.stream_pids[..count].contains(&pid) {
            self.stream_pids[count] = pid;
            self.stream_pid_count += 1;
        }
    }

    /// Whether a verified copy is being dropped.
    pub fn skipping(&self) -> bool {
        self.behind.as_ref().is_some_and(|b| b.skipping.is_some())
    }

    /// Whether the copy has just reached the last packets sent before the cut.
    fn back_at_cut(&self) -> bool {
        let (Some(behind), Some(current)) = (&self.behind, &self.current) else {
            return false;
        };
        behind.skipping.is_some()
            // The cut can fall in a frame's first packet, so its tail is the frame before.
            && (0..=MAX_STEP).contains(&clock_delta(current.dts, behind.cut.dts))
            && behind.cut.tail.is_some()
            && self.tail.last() == behind.cut.tail
    }

    /// Stop dropping: the data from here on is forwarded.
    fn end_skip(&mut self, gap: bool, out: &mut RepeatOutput) {
        self.holding = false;
        let Some(behind) = self.behind.take() else {
            return;
        };
        if gap || behind.forwarded {
            out.mark(0);
        }
        out.skipped.extend(behind.skipping);
    }

    /// Forward what is held because it is not a copy.
    fn forward_held(&mut self, at: usize, out: &mut RepeatOutput) {
        if let Some(behind) = &mut self.behind {
            if let Some(skipped) = behind.skipping.take() {
                out.mark(0);
                out.skipped.push(skipped);
            }
            behind.forwarded = true;
        }
        out.keep_to(at, &mut self.losses);
        self.holding = false;
        self.loss_cut = None;
    }

    /// A video frame starts at `at`.
    fn frame(&mut self, dts: Option<u64>, at: usize, now: Instant, out: &mut RepeatOutput) {
        self.finish_frame(at, now, out);
        let Some(dts) = dts else {
            if !self.skipping() {
                self.forward_held(at, out);
            }
            return;
        };
        let previous = self.last_dts.replace(dts);
        let went_back = previous.is_some_and(|previous| clock_delta(previous, dts) < 0);
        let loss_cut = self.loss_cut.take();
        if went_back && !self.skipping() {
            // Everything up to here was shown, so this is where a repeat would go back from.
            let looping = self.behind.as_ref().is_some_and(|b| b.looping);
            self.behind = previous.map(|previous| Behind {
                cut: loss_cut.unwrap_or_else(|| Cut {
                    dts: previous,
                    tail: self.tail.last(),
                }),
                skipping: None,
                forwarded: false,
                looping,
            });
        }
        if self.behind.is_some() && !self.holding {
            // Program tables sent ahead of the frame belong with it.
            out.keep_to(self.stream_end, &mut self.losses);
        }
        let expect = self.classify(dts, at, now, out);
        self.holding = expect != Expect::New;
        self.current = Some(Current {
            dts,
            hash: 0,
            damaged: false,
            expect,
        });
    }

    /// Decide about the frame that ends at `at`.
    fn finish_frame(&mut self, at: usize, now: Instant, out: &mut RepeatOutput) {
        let Some(current) = self.current.take() else {
            return;
        };
        let hash = (!current.damaged).then_some(current.hash);
        match current.expect {
            Expect::New => {}
            Expect::Rest => {
                out.drop_to(self.stream_end, &mut self.losses);
                return;
            }
            // A loss inside a copy already under way is the emitter stopping short.
            Expect::Copy(sent) if hash == Some(sent) || (hash.is_none() && self.skipping()) => {
                // Program tables after it may belong to new video.
                out.drop_to(self.stream_end, &mut self.losses);
                if let Some(behind) = &mut self.behind {
                    let back = clock_delta(current.dts, behind.cut.dts).max(0) as u64;
                    let skipped = behind.skipping.get_or_insert(SkippedRepeat {
                        frames: 0,
                        duration: Duration::from_millis(back / 90),
                    });
                    self.repeating_since.get_or_insert(now);
                    skipped.frames += 1;
                }
                return;
            }
            Expect::Copy(_) => {
                self.forward_held(at, out);
                if hash.is_some() {
                    // Old timestamps with new pictures: the clock restarted.
                    self.behind = None;
                }
            }
        }
        if self.frames.len() == MAX_FRAMES {
            self.frames.pop_front();
        }
        self.frames.push_back(Frame {
            dts: current.dts,
            hash,
        });
    }

    /// Place the frame starting at `at` relative to what was sent.
    fn classify(&mut self, dts: u64, at: usize, now: Instant, out: &mut RepeatOutput) -> Expect {
        let Some(behind) = &mut self.behind else {
            if self.holding {
                self.forward_held(at, out);
            }
            self.repeating_since = None;
            return Expect::New;
        };
        let ahead = clock_delta(behind.cut.dts, dts);
        let skipping = behind.skipping.is_some();
        if !(-MAX_BACK..=0).contains(&ahead) {
            if skipping {
                out.drop_to(self.stream_end, &mut self.losses);
                self.end_skip(!(0..=MAX_STEP).contains(&ahead), out);
            } else {
                self.forward_held(at, out);
                self.behind = None;
            }
            return Expect::New;
        }
        if self
            .repeating_since
            .is_some_and(|since| now.saturating_duration_since(since) > MAX_SKIPPING)
        {
            behind.looping = true;
        }
        let sent = if behind.looping {
            None
        } else if ahead == 0 {
            // The frame that was cut: only the copy has all of it.
            Some(None)
        } else {
            // Latest first: after a clock restart the newer frame is the one on screen.
            let frames = self.frames.iter().rev();
            frames.clone().find(|f| f.dts == dts).map(|f| f.hash)
        };
        match sent {
            Some(Some(hash)) => Expect::Copy(hash),
            Some(None) if skipping => Expect::Rest,
            _ => {
                self.forward_held(at, out);
                Expect::New
            }
        }
    }
}

/// Signed distance between two 33-bit clock values.
fn clock_delta(from: u64, to: u64) -> i64 {
    let shift = 64 - CLOCK_BITS;
    ((to.wrapping_sub(from) << shift) as i64) >> shift
}

/// Decode time of a PES packet, from the bytes after its stream id. A frame without one is
/// decoded at its presentation time.
fn decode_time(header: &[u8]) -> Option<u64> {
    let [_, _, marker, flags, length, rest @ ..] = header else {
        return None;
    };
    let at = match flags >> 6 {
        0b10 => 0,
        0b11 => 5,
        _ => return None,
    };
    if marker & 0xc0 != 0x80 || usize::from(*length) < at + 5 {
        return None;
    }
    let t: &[u8; 5] = rest.get(at..at + 5)?.try_into().ok()?;
    Some(
        (u64::from(t[0] >> 1) & 7) << 30
            | u64::from(t[1]) << 22
            | u64::from(t[2] >> 1) << 15
            | u64::from(t[3]) << 7
            | u64::from(t[4] >> 1),
    )
}

fn mix(a: u64, b: u64) -> u64 {
    let wide = u128::from(a ^ 0x9e37_79b9_7f4a_7c15) * u128::from(b ^ 0xe703_7ed1_a0b4_28db);
    (wide as u64) ^ (wide >> 64) as u64
}

/// Hash of a packet except its continuity counter. The input is signed by the emitter, so
/// this only has to separate different media, not resist crafted collisions.
fn packet_hash(packet: &[u8]) -> u64 {
    let head = [packet[1], packet[2], packet[3] & 0xf0, 0];
    let mut hash = u64::from(u32::from_le_bytes(head));
    let (pairs, rest) = packet[4..].as_chunks::<16>();
    for pair in pairs {
        let pair = u128::from_le_bytes(*pair);
        hash = mix(hash ^ pair as u64, (pair >> 64) as u64);
    }
    for byte in rest.as_chunks::<8>().0 {
        hash = mix(hash, u64::from_le_bytes(*byte));
    }
    hash
}
