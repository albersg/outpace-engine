//! Full-pool replacement policy. The playback cursor and received edge limit how far
//! we trust the corroborated head. A lagging incumbent stays active while the pool
//! examines candidates one at a time, and only a fresher unchoked peer can take its slot.

use super::*;
use crate::live_session::continuity::within_received;

/// Allow new upstreams time to unchoke and deliver.
pub(super) const MIN_UPSTREAM_TENURE: Duration = Duration::from_secs(20);
/// Grace period before a peer that has never unchoked us or produced output may
/// be replaced when the pool is full and another producing peer covers the cursor.
pub(super) const CHOKED_REPLACE_GRACE: Duration = Duration::from_secs(6);
pub(super) const EVICTION_INTERVAL: Duration = Duration::from_secs(10);
const MAX_EVICTION_INTERVAL: Duration = Duration::from_secs(320);
const STRETCHED_EVICTION_INTERVALS: [Duration; 2] =
    [Duration::from_secs(640), Duration::from_secs(960)];
const NOTHING_FRESHER_STREAK: u8 = 2;
const LAG_PIECES: u64 = 5;
pub(super) const LAGGING_PEER_COOLDOWN: Duration = Duration::from_secs(30);
/// Bound a round even if every candidate is quickly rejected. A dial has its own cap;
/// the shorter control budget starts once we have its window and are writing Interested.
pub(super) const PROBE_ROUND_BUDGET: Duration = Duration::from_secs(15);
pub(super) const PROBE_CONTROL_BUDGET: Duration = Duration::from_secs(2);
pub(super) const MAX_PROBE_ATTEMPTS: usize = 16;

/// The cursor and corroborated head one decision is made against.
#[derive(Debug, Clone, Copy)]
pub(super) struct Freshness {
    pub(super) next_needed: u64,
    /// [`Continuity::trusted_head`], never the single highest claim.
    pub(super) head: u64,
}

impl Freshness {
    pub(super) fn of(continuity: &Continuity) -> Self {
        Self::new(
            continuity.reasm.next_needed(),
            continuity.trusted_head(),
            continuity.received_edge(),
        )
    }

    /// The trusted head is believed no further than the highest received piece: a window
    /// ending within `lag` pieces of that piece is never lagging and a peer at it is
    /// always admitted, so hosts that corroborate an inflated head cannot get honest
    /// upstreams at the real edge evicted (#606). Requests already run up to each window's
    /// end, so in a working pool the highest received piece is close to the real edge.
    /// Never behind the piece before our cursor, as the trusted head itself.
    pub(super) fn new(next_needed: u64, trusted_head: u64, received_edge: u64) -> Self {
        Self {
            next_needed,
            head: within_received(trusted_head, received_edge, 0)
                .max(next_needed.saturating_sub(1)),
        }
    }

    /// The lowest window end of an upstream that is not lagging: at least `lag` pieces
    /// past our cursor, or less than `lag` pieces behind the corroborated head.
    pub(super) fn eviction_floor(&self) -> u64 {
        self.next_needed
            .saturating_add(LAG_PIECES)
            .min(self.head.saturating_add(1).saturating_sub(LAG_PIECES))
    }

    /// The lowest window end a replacement must reach: twice the cursor lead, or half the
    /// head gap, of [`Self::eviction_floor`], so never below it. Never above the trusted
    /// head either, so a peer at the corroborated edge is always admitted.
    pub(super) fn admission_floor(&self) -> u64 {
        self.next_needed
            .saturating_add(LAG_PIECES * 2)
            .min(self.head.saturating_add(1).saturating_sub(LAG_PIECES / 2))
    }
}

/// What the eviction decision needs from one active upstream.
#[derive(Debug, Clone, Copy)]
pub(super) struct UpstreamView {
    pub(super) id: u64,
    pub(super) min_piece: u64,
    pub(super) max_piece: u64,
    pub(super) in_flight: usize,
    /// The peer has unchoked us.
    pub(super) unchoked: bool,
    /// The peer has ever unchoked us during this admission.
    pub(super) ever_unchoked: bool,
    /// The peer has contributed to our contiguous output.
    pub(super) produced_output: bool,
    /// Request timeouts in a row without a new chunk from this peer.
    pub(super) unanswered_timeouts: u32,
}

impl UpstreamView {
    pub(super) fn is_choked_zero_output(&self) -> bool {
        !self.ever_unchoked && !self.produced_output
    }

    pub(super) fn is_unresponsive(&self) -> bool {
        self.unanswered_timeouts >= crate::scheduler::UNANSWERED_TIMEOUT_LIMIT
    }

    /// The peer does not serve the window it advertises, so its slot is worth more to a peer
    /// that does, even one whose window is no newer.
    pub(super) fn serves_nothing(&self) -> bool {
        self.is_choked_zero_output() || self.is_unresponsive()
    }

    /// The peer delivers at the cursor, so another one may be replaced. A peer that stopped
    /// answering does not vouch for a swap, whatever it delivered before.
    pub(super) fn covers(self, freshness: Freshness) -> bool {
        self.covers_at(freshness.next_needed, freshness.eviction_floor())
    }

    fn covers_at(&self, next_needed: u64, floor: u64) -> bool {
        self.unchoked
            && self.produced_output
            && !self.is_unresponsive()
            && self.max_piece >= floor
            && self.max_piece >= next_needed
            && self.min_piece <= next_needed
    }
}

/// Pacing survives a pool rebuild without retaining any sockets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RefreshBackoff {
    last_round: Option<Instant>,
    interval: Duration,
    last_stalled_round: Option<Instant>,
    nothing_fresher: u8,
}

impl Default for RefreshBackoff {
    fn default() -> Self {
        Self {
            last_round: None,
            interval: EVICTION_INTERVAL,
            last_stalled_round: None,
            nothing_fresher: 0,
        }
    }
}

impl RefreshBackoff {
    /// A probe round found no fresh peer: double the interval up to the cap. `lagging`
    /// says whether every inspected window was itself lagging (`None` if no window
    /// was observed). Consecutive lagging-only rounds stretch the interval past the cap.
    /// A successful swap resets it.
    fn back_off(&mut self, lagging: Option<bool>) {
        match lagging {
            Some(true) => self.nothing_fresher = self.nothing_fresher.saturating_add(1),
            Some(false) => self.nothing_fresher = 0,
            None => (),
        }
        let doubled = self.interval.saturating_mul(2).min(MAX_EVICTION_INTERVAL);
        let stretched = match self.nothing_fresher.checked_sub(NOTHING_FRESHER_STREAK) {
            None => Duration::ZERO,
            Some(0) => STRETCHED_EVICTION_INTERVALS[0],
            Some(_) => STRETCHED_EVICTION_INTERVALS[1],
        };
        self.interval = self.interval.max(doubled).max(stretched);
    }

    fn reset(&mut self) {
        self.interval = EVICTION_INTERVAL;
        self.nothing_fresher = 0;
    }
}

pub(super) enum ProbeOutcome {
    Swapped,
    Exhausted,
    Abandoned,
}

pub(super) struct ProbeRound {
    pub(super) victim: u64,
    pub(super) started: Instant,
    pub(super) deadline: Instant,
    pub(super) attempts: usize,
    /// The round owns a new dial itself so expiry cannot leave a receipt queued after
    /// a full actor stops reading. Existing ordinary receipts stay under their owner.
    pub(super) dial: Option<super::probe::Dial>,
    pub(super) stalled_pool: bool,
    all_lagging: Option<bool>,
}

impl ProbeRound {
    pub(super) fn note_window(&mut self, lagging: bool) {
        self.all_lagging = Some(self.all_lagging.unwrap_or(true) && lagging);
    }

    pub(super) fn exhausted(&self, now: Instant) -> bool {
        now >= self.deadline || self.attempts >= MAX_PROBE_ATTEMPTS
    }
}

pub(in crate::live_session) struct UpstreamRefresh {
    /// Upstreams from initial selection count from `started`.
    admitted: Vec<(u64, Instant)>,
    started: Instant,
    backoff: RefreshBackoff,
    next_check: Instant,
    pub(super) probe: Option<ProbeRound>,
    #[cfg(test)]
    pub(super) evictions: usize,
}

impl Default for UpstreamRefresh {
    fn default() -> Self {
        Self::resuming(Instant::now(), RefreshBackoff::default())
    }
}

impl UpstreamRefresh {
    pub(in crate::live_session) fn resuming(now: Instant, backoff: RefreshBackoff) -> Self {
        Self {
            admitted: Vec::new(),
            started: now,
            backoff,
            next_check: now,
            probe: None,
            #[cfg(test)]
            evictions: 0,
        }
    }

    #[cfg(test)]
    pub(super) fn starting(now: Instant) -> Self {
        Self::resuming(now, RefreshBackoff::default())
    }

    pub(super) fn backoff(&self) -> RefreshBackoff {
        self.backoff
    }

    #[cfg(test)]
    pub(super) fn interval(&self) -> Duration {
        self.backoff.interval
    }

    pub(super) fn note_admitted(&mut self, id: u64, now: Instant, active: impl Fn(u64) -> bool) {
        self.admitted.retain(|&(id, _)| active(id));
        self.admitted.push((id, now));
    }

    pub(super) fn check_due(&self, now: Instant) -> bool {
        now >= self.next_check
    }

    /// Scan no more often than one request-check interval, and respect probe pacing.
    pub(super) fn due(&mut self, now: Instant, check: Duration, stalled_pool: bool) -> bool {
        if now < self.next_check {
            return false;
        }
        self.next_check = now + check;
        let (last_round, interval) = if stalled_pool {
            (self.backoff.last_stalled_round, EVICTION_INTERVAL)
        } else {
            (self.backoff.last_round, self.backoff.interval)
        };
        last_round.is_none_or(|last| now.saturating_duration_since(last) >= interval)
    }

    pub(super) fn start_probe(&mut self, now: Instant, victim: u64, stalled_pool: bool) {
        if stalled_pool {
            self.backoff.last_stalled_round = Some(now);
        }
        self.probe = Some(ProbeRound {
            victim,
            started: now,
            deadline: now + PROBE_ROUND_BUDGET,
            attempts: 0,
            dial: None,
            stalled_pool,
            all_lagging: None,
        });
    }

    pub(super) fn finish_probe(&mut self, now: Instant, outcome: ProbeOutcome) {
        let Some(probe) = self.probe.take() else {
            return;
        };
        if probe.stalled_pool {
            self.backoff.last_stalled_round = Some(now);
        } else {
            self.backoff.last_round = Some(now);
        }
        match outcome {
            ProbeOutcome::Swapped => {
                self.backoff.last_round = Some(now);
                self.backoff.reset();
                #[cfg(test)]
                {
                    self.evictions += 1;
                }
            }
            ProbeOutcome::Exhausted if !probe.stalled_pool => {
                self.backoff.back_off(probe.all_lagging)
            }
            ProbeOutcome::Abandoned if !probe.stalled_pool => self.backoff.back_off(None),
            ProbeOutcome::Exhausted | ProbeOutcome::Abandoned => (),
        }
    }

    fn eligible_victim(&self, now: Instant, floor: u64, peer: &UpstreamView) -> bool {
        let tenure = now.saturating_duration_since(self.tenure_start(peer.id));
        (peer.max_piece < floor && tenure >= MIN_UPSTREAM_TENURE)
            || (peer.serves_nothing() && tenure >= CHOKED_REPLACE_GRACE)
    }

    pub(super) fn victim_lags(
        &self,
        now: Instant,
        freshness: Freshness,
        victim: &UpstreamView,
    ) -> bool {
        self.eligible_victim(now, freshness.eviction_floor(), victim)
    }

    fn tenure_start(&self, id: u64) -> Instant {
        self.admitted
            .iter()
            .find(|&&(admitted, _)| admitted == id)
            .map_or(self.started, |&(_, at)| at)
    }

    /// The lagging upstream to replace, if any, among those past their minimum tenure:
    /// one that leaves requests unanswered first, since each request it holds costs a timeout,
    /// then any other that serves nothing, then one that chokes us, then one with nothing in
    /// flight, then the oldest window end, the fewest requests in flight and the lowest id.
    /// Only while another upstream that is not lagging, has unchoked us, has produced output
    /// and still answers covers the cursor, so replacement never removes our only working
    /// source of the next needed piece, and a window nobody has delivered from cannot make
    /// the others look behind. When the whole pool goes quiet, nobody vouches for a swap.
    pub(super) fn lagging_victim(
        &mut self,
        now: Instant,
        freshness: Freshness,
        peers: &[UpstreamView],
    ) -> Option<u64> {
        self.admitted
            .retain(|&(id, _)| peers.iter().any(|peer| peer.id == id));
        let floor = freshness.eviction_floor();
        let victim = peers
            .iter()
            .filter(|peer| self.eligible_victim(now, floor, peer))
            .min_by_key(|peer| {
                (
                    !peer.is_unresponsive(),
                    !peer.serves_nothing(),
                    peer.unchoked,
                    peer.in_flight > 0,
                    peer.max_piece,
                    peer.in_flight,
                    peer.id,
                )
            })?;
        peers
            .iter()
            .any(|peer| peer.id != victim.id && peer.covers_at(freshness.next_needed, floor))
            .then_some(victim.id)
    }
}

/// Choose a victim for a stalled pool, an unresponsive one first and then a choked one,
/// retaining at least one existing outbound upstream.
pub(super) fn stalled_victim(peers: &[UpstreamView], inbound: Option<u64>) -> Option<u64> {
    peers
        .iter()
        .filter(|peer| {
            peers
                .iter()
                .any(|other| other.id != peer.id && Some(other.id) != inbound)
        })
        .min_by_key(|peer| {
            (
                !peer.is_unresponsive(),
                peer.unchoked,
                peer.max_piece,
                peer.id,
            )
        })
        .map(|peer| peer.id)
}

/// A replacement must offer a newer window. For an exhausted pool its window can
/// start ahead of the cursor, but admission still requires a complete piece.
pub(super) fn covers_for_swap(
    freshness: Freshness,
    victim_max: u64,
    window: &WireLivePosition,
    can_skip: bool,
) -> bool {
    let (Ok(min), Ok(max)) = (
        u64::try_from(window.min_piece),
        u64::try_from(window.max_piece),
    ) else {
        return false;
    };
    min <= max
        && (can_skip || min <= freshness.next_needed)
        && max >= freshness.next_needed.max(freshness.admission_floor())
        && max > victim_max
        && max <= u32::MAX as u64
}

/// Check whether a probed replacement may take over the slot of a peer that serves nothing:
/// a persistent choked zero-output or an unresponsive one. Unlike a lagging incumbent, such a
/// peer does not serve its advertised window, so the replacement only needs to cover the cursor
/// and reach the admission floor.
pub(super) fn covers_for_choked_swap(freshness: Freshness, window: &WireLivePosition) -> bool {
    let (Ok(min), Ok(max)) = (
        u64::try_from(window.min_piece),
        u64::try_from(window.max_piece),
    ) else {
        return false;
    };
    min <= max
        && min <= freshness.next_needed
        && max >= freshness.next_needed.max(freshness.admission_floor())
        && max <= u32::MAX as u64
}
