//! Bounded, session-local upstream knowledge and retry timing.

use std::collections::HashSet;
use std::net::SocketAddrV4;
use std::time::{Duration, Instant};

pub(super) const MAX_CANDIDATES: usize = 1024;
// A stream normally has one source. Bound priority announcements so bad sources cannot
// place an arbitrarily long run of timeouts in front of healthy PEX/discovery peers.
const MAX_SOURCES: usize = 8;
/// How long an admitted upstream that dropped without ever unchoking us or
/// producing output stays behind other candidates before retry.
pub(super) const CHOKED_DROP_COOLDOWN: Duration = Duration::from_secs(45);
/// How long a peer proven to send bytes failing the source signature (#561) stays out
/// of reconnect and refill selection.
pub(super) const REJECTED_PEER_COOLDOWN: Duration = Duration::from_secs(120);
/// Rejection deadlines kept apart from the evictable candidate entries. Past this many
/// concurrently rejected peers, the one whose cooldown ends first is forgotten.
const MAX_REJECTIONS: usize = 64;

/// Whether a gossip referral (`id=12` PEX or `id=36` source announce) of `target` from
/// `sender` may be learned. Globally routable senders may only refer globally routable
/// destinations, preventing public peers from steering reconnects toward loopback,
/// private, link-local, CGNAT, or other non-global addresses. Non-global senders keep
/// non-global targets so local and LAN deployments continue to work: a loopback or LAN
/// peer is trusted to refer other local addresses.
pub(super) fn referral_allowed(sender: SocketAddrV4, target: SocketAddrV4) -> bool {
    if super::warm_peers::endpoint_allowed(sender, false) {
        super::warm_peers::endpoint_allowed(target, false)
    } else {
        true
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum CandidateKind {
    Source,
    Pex,
    Discovered,
}

struct Candidate {
    addr: SocketAddrV4,
    kind: CandidateKind,
    failures: u32,
    admissions: u64,
    explorations: u64,
    last_probe: Option<Instant>,
    retry_at: Instant,
    /// Set for a peer that served bytes failing source verification; no later
    /// retry bookkeeping may make it eligible before this.
    rejected_until: Option<Instant>,
    /// Set by [`SessionCandidates::cool_down`] (#601): a window behind the live edge.
    /// Like a rejection, later retry bookkeeping (a productive-output reset, say) cannot
    /// make the peer eligible before it.
    held_until: Option<Instant>,
    /// `held_until` comes from [`SessionCandidates::cool_down_choked`] alone, so refill may
    /// lift it when nothing else is left to dial.
    choked_hold: bool,
    /// The live-edge part of `held_until` (#601), which releasing a choked hold must keep.
    edge_until: Option<Instant>,
    /// End of the ordinary failure backoff set by [`SessionCandidates::failed`], kept apart
    /// from the holds so releasing a choked hold cannot cut it short.
    backoff_until: Option<Instant>,
    /// How the address was first learned. Reported only (#700): later upgrades of `kind`
    /// and the source-announce limit never change it, and it never ranks the peer.
    origin: super::PeerSource,
}

impl Candidate {
    fn retry_after(&mut self, at: Instant) {
        let at = self.rejected_until.map_or(at, |until| at.max(until));
        self.retry_at = self.held_until.map_or(at, |until| at.max(until));
    }

    /// Source-signature rejection (#561) or an explicit live-edge cooldown (#601).
    /// Both outrank ordinary failure backoff and stay until their deadline.
    fn protected(&self, now: Instant) -> bool {
        self.rejected_until.is_some_and(|until| until > now)
            || self.held_until.is_some_and(|until| until > now)
    }
}

#[derive(Default)]
pub(super) struct SessionCandidates {
    entries: Vec<Candidate>,
    /// Source-signature rejections (#561), so eviction and re-learning cannot drop them.
    rejections: Vec<(SocketAddrV4, Instant)>,
    policy: crate::peer_policy::PeerPolicy,
}

impl SessionCandidates {
    pub(super) fn with_policy(policy: crate::peer_policy::PeerPolicy) -> Self {
        Self {
            entries: Vec::new(),
            rejections: Vec::new(),
            policy,
        }
    }

    pub(super) fn policy(&self) -> &crate::peer_policy::PeerPolicy {
        &self.policy
    }

    /// Remember `addr`. Returns whether it was not known before and is now stored.
    pub(super) fn learn(&mut self, addr: SocketAddrV4, mut kind: CandidateKind) -> bool {
        let origin = match kind {
            CandidateKind::Source => super::PeerSource::SourceAnnounce,
            CandidateKind::Pex => super::PeerSource::Pex,
            CandidateKind::Discovered => super::PeerSource::Discovery,
        };
        if !self.policy.permits(addr)
            || addr.port() == 0
            || addr.ip().is_unspecified()
            || addr.ip().is_multicast()
            || addr.ip().is_broadcast()
        {
            return false;
        }
        if kind == CandidateKind::Source
            && self
                .entries
                .iter()
                .filter(|c| c.kind == kind && c.addr != addr)
                .count()
                >= MAX_SOURCES
        {
            // Preserve excess announcements as ordinary learned peers, without priority.
            kind = CandidateKind::Pex;
        }
        if let Some(candidate) = self.entries.iter_mut().find(|c| c.addr == addr) {
            candidate.kind = candidate.kind.min(kind);
            return false; // Repeated gossip must not reset a failed connection's cooldown.
        }
        if self.entries.len() == MAX_CANDIDATES {
            // A strictly lower-priority kind is evicted first. When every slot is the
            // same kind, a failed entry can still make room for a new eligible address
            // (#734). An active rejection or explicit cooldown is not that entry.
            let now = Instant::now();
            let Some(index) = self.eviction_index(kind, addr, now) else {
                return false;
            };
            self.entries.remove(index);
        }
        let now = Instant::now();
        let rejected_until = self
            .rejections
            .iter()
            .find(|&&(rejected, until)| rejected == addr && until > now)
            .map(|&(_, until)| until);
        self.entries.push(Candidate {
            addr,
            kind,
            failures: 0,
            admissions: 0,
            explorations: 0,
            last_probe: None,
            retry_at: rejected_until.unwrap_or(now),
            rejected_until,
            held_until: None,
            choked_hold: false,
            edge_until: None,
            backoff_until: None,
            origin,
        });
        true
    }

    /// Who loses a slot at [`MAX_CANDIDATES`]. Lower priority wins; otherwise the failed
    /// same-kind entry with the most failures, then the latest retry. A new address that
    /// is itself under a source-signature rejection does not take a same-kind slot.
    fn eviction_index(
        &self,
        kind: CandidateKind,
        addr: SocketAddrV4,
        now: Instant,
    ) -> Option<usize> {
        let lower_priority = self
            .entries
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, candidate)| candidate.kind > kind)
            .max_by_key(|(_, candidate)| candidate.kind)
            .map(|(index, _)| index);
        // An active rejection is not an eligible arrival, so it cannot displace a
        // same-kind failure. A lower-priority slot is still released, as before.
        if lower_priority.is_some() || self.rejection_active(addr, now) {
            return lower_priority;
        }
        self.entries
            .iter()
            .enumerate()
            .filter(|(_, candidate)| {
                candidate.kind == kind && candidate.failures > 0 && !candidate.protected(now)
            })
            .max_by_key(|(_, candidate)| (candidate.failures, candidate.retry_at))
            .map(|(index, _)| index)
    }

    fn rejection_active(&self, addr: SocketAddrV4, now: Instant) -> bool {
        self.rejections
            .iter()
            .any(|&(rejected, until)| rejected == addr && until > now)
    }

    /// [`learn`](Self::learn) a warm-peer cache hint, remembering that origin when the
    /// address is new to the session.
    pub(super) fn learn_warm(&mut self, addr: SocketAddrV4, kind: CandidateKind) {
        let known = self.entries.iter().any(|c| c.addr == addr);
        self.learn(addr, kind);
        if !known {
            if let Some(candidate) = self.entries.iter_mut().find(|c| c.addr == addr) {
                candidate.origin = super::PeerSource::WarmCache;
            }
        }
    }

    /// How the session learned `addr`, for per-peer statistics (#700).
    pub(super) fn peer_source(&self, addr: SocketAddrV4) -> super::PeerSource {
        self.entries
            .iter()
            .find(|candidate| candidate.addr == addr)
            .map_or(super::PeerSource::Discovery, |candidate| candidate.origin)
    }

    pub(super) fn eligible(&self, now: Instant) -> Vec<SocketAddrV4> {
        let mut eligible: Vec<_> = self.entries.iter().filter(|c| c.retry_at <= now).collect();
        eligible.sort_by_key(|c| (c.explorations, c.kind, c.admissions));
        eligible.into_iter().map(|c| c.addr).collect()
    }

    pub(super) fn eligible_learned(&self, now: Instant) -> Vec<SocketAddrV4> {
        self.eligible_kind(now, false)
    }

    pub(super) fn eligible_discovered(&self, now: Instant) -> Vec<SocketAddrV4> {
        self.eligible_kind(now, true)
    }

    fn eligible_kind(&self, now: Instant, discovered: bool) -> Vec<SocketAddrV4> {
        let mut eligible: Vec<_> = self
            .entries
            .iter()
            .filter(|c| c.retry_at <= now && (c.kind == CandidateKind::Discovered) == discovered)
            .collect();
        eligible.sort_by_key(|c| (c.explorations, c.kind, c.admissions));
        eligible.into_iter().map(|c| c.addr).collect()
    }

    pub(super) fn exploration_cohort(
        &self,
        now: Instant,
        active: &HashSet<SocketAddrV4>,
        pending: &HashSet<SocketAddrV4>,
    ) -> Option<u64> {
        self.entries
            .iter()
            .filter(|c| {
                !active.contains(&c.addr) && (c.retry_at <= now || pending.contains(&c.addr))
            })
            .map(|c| c.explorations)
            .min()
    }

    pub(super) fn into_learned(self) -> Vec<(SocketAddrV4, CandidateKind)> {
        self.entries.into_iter().map(|c| (c.addr, c.kind)).collect()
    }

    pub(super) fn learn_gossip(&mut self, learned: Self) {
        for candidate in learned.entries {
            self.learn(candidate.addr, candidate.kind);
        }
    }

    pub(super) fn all(&self) -> Vec<SocketAddrV4> {
        self.entries.iter().map(|c| c.addr).collect()
    }

    pub(super) fn kind(&self, addr: SocketAddrV4) -> CandidateKind {
        self.entries
            .iter()
            .find(|candidate| candidate.addr == addr)
            .map_or(CandidateKind::Discovered, |candidate| candidate.kind)
    }

    pub(super) fn explorations(&self, addr: SocketAddrV4) -> u64 {
        self.entries
            .iter()
            .find(|c| c.addr == addr)
            .map_or(0, |c| c.explorations)
    }

    #[cfg(test)]
    pub(super) fn failure_snapshot(&self, addr: SocketAddrV4) -> Option<(u32, Instant)> {
        self.entries
            .iter()
            .find(|c| c.addr == addr)
            .map(|c| (c.failures, c.retry_at))
    }

    // A completed opportunity advances exploration even when its window is stale.
    // Cancelled, duplicate and unselected transports consume no opportunity.
    pub(super) fn explored(&mut self, addr: SocketAddrV4) {
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            c.explorations = c.explorations.saturating_add(1);
        }
    }

    pub(super) fn admitted(&mut self, addr: SocketAddrV4) {
        self.explored(addr);
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            c.admissions = c.admissions.saturating_add(1);
        }
    }

    pub(super) fn attempting(&mut self, addr: SocketAddrV4, until: Instant) {
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            c.retry_after(until);
        }
    }

    /// Keep a reachable peer out of selection until `until` without counting a failure:
    /// its window was behind the live edge (#601), which says nothing about the link.
    pub(super) fn cool_down(&mut self, addr: SocketAddrV4, until: Instant) {
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            c.choked_hold = false;
            c.edge_until = Some(c.edge_until.map_or(until, |old| old.max(until)));
            c.held_until = Some(c.held_until.map_or(until, |old| old.max(until)));
            c.retry_after(c.retry_at);
        }
    }

    /// [`Self::cool_down`] for a peer that dropped without ever unchoking us or producing
    /// output. Unlike a live-edge cooldown, refill lifts it with
    /// [`Self::release_choked_holds`] when no other candidate is left to dial.
    pub(super) fn cool_down_choked(&mut self, addr: SocketAddrV4, until: Instant) {
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            // A longer hold already there keeps the flag only if it is a choked hold too: a
            // live-edge cooldown clears it and is never lifted early.
            c.choked_hold = c.held_until.is_none_or(|old| old <= until || c.choked_hold);
            c.held_until = Some(c.held_until.map_or(until, |old| old.max(until)));
            c.retry_after(c.retry_at);
        }
    }

    /// Lift every hold set only by [`Self::cool_down_choked`]: the alternative that justified
    /// it is gone, and waiting would leave the pool with nothing to dial. Returns whether
    /// any hold was lifted; a live-edge cooldown or failure backoff beneath it still runs.
    pub(super) fn release_choked_holds(&mut self, now: Instant) -> bool {
        let mut released = false;
        for c in &mut self.entries {
            if c.choked_hold && c.held_until.is_some_and(|until| until > now) {
                // A live-edge cooldown under the choked hold still runs to its end.
                c.held_until = c.edge_until.filter(|until| *until > now);
                c.choked_hold = false;
                // Only the hold goes: a failure backoff still running stays.
                c.retry_after(c.backoff_until.map_or(now, |until| until.max(now)));
                released = true;
            }
        }
        released
    }

    /// True when at least one other candidate is immediately ready to dial.
    /// Checking `retry_at <= now` excludes failure backoff, `rejected_until`,
    /// `held_until`, and in-flight `attempting()` reservations in one invariant,
    /// so an unreachable failing peer cannot trigger cooldown on the sole live peer.
    /// `active` names the endpoints already connected, which refill never dials either.
    pub(super) fn has_ready_alternative(
        &self,
        addr: SocketAddrV4,
        now: Instant,
        active: impl Fn(SocketAddrV4) -> bool,
    ) -> bool {
        self.entries
            .iter()
            .any(|c| c.addr != addr && c.retry_at <= now && !active(c.addr))
    }

    /// Full-pool exploration survives productive output, which resets ordinary refill
    /// exploration. Try the least recently probed independent endpoint first.
    pub(super) fn next_probe(
        &self,
        now: Instant,
        round_start: Instant,
        inactive_host: impl Fn(SocketAddrV4) -> bool,
    ) -> Option<SocketAddrV4> {
        self.entries
            .iter()
            .filter(|c| {
                c.retry_at <= now
                    && c.last_probe.is_none_or(|last| last < round_start)
                    && self.policy.permits(c.addr)
                    && inactive_host(c.addr)
            })
            .min_by_key(|c| (c.last_probe, c.kind))
            .map(|c| c.addr)
    }

    pub(super) fn mark_probed(&mut self, addr: SocketAddrV4, now: Instant) {
        if let Some(candidate) = self.entries.iter_mut().find(|c| c.addr == addr) {
            candidate.last_probe = Some(now);
        }
    }

    pub(super) fn failed(&mut self, addr: SocketAddrV4, now: Instant) {
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            c.failures = c.failures.saturating_add(1);
            let cap = if c.kind == CandidateKind::Source {
                4
            } else {
                8
            };
            let until =
                now + Duration::from_secs((1u64 << c.failures.saturating_sub(1).min(3)).min(cap));
            c.backoff_until = Some(until);
            c.retry_after(until);
        }
    }

    /// The peer was proven to send bytes failing the source signature: keep it out of
    /// selection for [`REJECTED_PEER_COOLDOWN`], whatever later bookkeeping happens.
    pub(super) fn rejected(&mut self, addr: SocketAddrV4, now: Instant) {
        let until = now + REJECTED_PEER_COOLDOWN;
        self.rejections
            .retain(|&(rejected, old)| rejected != addr && old > now);
        if self.rejections.len() >= MAX_REJECTIONS {
            if let Some(soonest) = (0..self.rejections.len()).min_by_key(|&i| self.rejections[i].1)
            {
                self.rejections.swap_remove(soonest);
            }
        }
        self.rejections.push((addr, until));
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            c.rejected_until = Some(c.rejected_until.map_or(until, |old| old.max(until)));
            c.retry_after(until);
        }
    }

    pub(super) fn productive(&mut self, addr: SocketAddrV4) {
        // Real contiguous output ends nonproductive exploration. Restore source priority
        // for the next outage without resetting any other peer's failure/cooldown history.
        for candidate in &mut self.entries {
            candidate.admissions = 0;
            candidate.explorations = 0;
        }
        if let Some(c) = self.entries.iter_mut().find(|c| c.addr == addr) {
            c.failures = 0;
            c.backoff_until = None;
            c.retry_after(Instant::now());
        }
    }

    // Refreshing an obsolete active source window is neither a network failure nor a
    // new exploration. Preserve failure history while allowing fresh window validation.
    pub(super) fn refresh_stale_transport(&mut self, addr: SocketAddrV4, now: Instant) {
        if let Some(candidate) = self.entries.iter_mut().find(|c| c.addr == addr) {
            candidate.retry_after(now);
        }
    }

    pub(super) fn retry_delay(&self, now: Instant) -> Duration {
        self.entries
            .iter()
            .map(|c| c.retry_at.saturating_duration_since(now))
            .min()
            .unwrap_or(Duration::from_secs(1))
    }

    pub(super) fn is_only_cooling(&self, addr: SocketAddrV4, now: Instant) -> bool {
        matches!(self.entries.as_slice(), [c] if c.addr == addr && c.retry_at > now)
    }

    /// The next eligibility transition not yet observed by the active scheduler.
    /// Keeping an observation watermark instead of filtering against `now` preserves
    /// a deadline that passed during another event, without repeatedly waking for it.
    pub(super) fn retry_deadline_after(
        &self,
        observed: Instant,
        active: &HashSet<SocketAddrV4>,
        pending: &HashSet<SocketAddrV4>,
    ) -> Option<Instant> {
        self.entries
            .iter()
            .filter(|c| {
                c.retry_at > observed && !active.contains(&c.addr) && !pending.contains(&c.addr)
            })
            .map(|c| c.retry_at)
            .min()
    }

    pub(super) fn learned_counts(&self) -> (usize, usize) {
        (
            self.entries
                .iter()
                .filter(|c| c.kind == CandidateKind::Source)
                .count(),
            self.entries
                .iter()
                .filter(|c| c.kind == CandidateKind::Pex)
                .count(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn addr(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
    }

    #[test]
    fn probes_skip_active_cooling_and_already_tested_peers_after_output() {
        let now = Instant::now() + Duration::from_secs(1);
        let other = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 7000);
        let alternative = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2), 7000);
        let mut candidates = SessionCandidates::default();
        candidates.learn(addr(2), CandidateKind::Pex);
        candidates.learn(other, CandidateKind::Source);
        candidates.learn(alternative, CandidateKind::Pex);
        let inactive = |addr: SocketAddrV4| *addr.ip() != Ipv4Addr::LOCALHOST;
        assert_eq!(candidates.next_probe(now, now, inactive), Some(other));
        candidates.mark_probed(other, now);
        candidates.productive(other);
        assert_eq!(candidates.next_probe(now, now, inactive), Some(alternative));
        let next = now + Duration::from_secs(1);
        assert_eq!(
            candidates.next_probe(next, next, inactive),
            Some(alternative)
        );
        candidates.cool_down(alternative, next + Duration::from_secs(5));
        assert_eq!(candidates.next_probe(next, next, inactive), Some(other));
    }

    #[test]
    fn productive_output_does_not_lift_a_lagging_cooldown() {
        // Media credited to an evicted lagging peer can still reach the consumer after
        // the eviction; that reset must not make it dialable before its cooldown ends.
        let mut candidates = SessionCandidates::default();
        candidates.learn(addr(2), CandidateKind::Pex);
        let until = Instant::now() + Duration::from_secs(30);
        candidates.cool_down(addr(2), until);
        candidates.productive(addr(2));
        let (_, retry_at) = candidates.failure_snapshot(addr(2)).unwrap();
        assert!(retry_at >= until);
        candidates.failed(addr(2), Instant::now());
        let (_, retry_at) = candidates.failure_snapshot(addr(2)).unwrap();
        assert!(retry_at >= until);
    }

    #[test]
    fn priority_dedup_upgrade_and_announcement_preserve_cooldown() {
        let mut candidates = SessionCandidates::default();
        candidates.learn(addr(1), CandidateKind::Discovered);
        candidates.learn(addr(2), CandidateKind::Pex);
        candidates.learn(addr(3), CandidateKind::Source);
        candidates.learn(addr(1), CandidateKind::Source);
        let now = Instant::now();
        assert_eq!(candidates.eligible(now), vec![addr(1), addr(3), addr(2)]);
        candidates.failed(addr(1), now);
        candidates.learn(addr(1), CandidateKind::Source);
        assert_eq!(candidates.eligible(now), vec![addr(3), addr(2)]);
        assert_eq!(
            candidates.eligible(now + Duration::from_secs(1)),
            vec![addr(1), addr(3), addr(2)]
        );
        for step in 1..10 {
            candidates.failed(addr(1), now + Duration::from_secs(step));
        }
        assert_eq!(
            candidates.entries[0].retry_at,
            now + Duration::from_secs(13)
        );
    }

    #[test]
    fn rejected_peer_stays_out_of_selection_through_later_bookkeeping() {
        let mut candidates = SessionCandidates::default();
        candidates.learn(addr(1), CandidateKind::Source);
        candidates.learn(addr(2), CandidateKind::Discovered);
        let now = Instant::now();
        candidates.failed(addr(1), now);
        candidates.rejected(addr(1), now);
        // Neither a later short failure backoff, a productive reset, nor a stale-window
        // refresh may shorten the cooldown.
        candidates.failed(addr(1), now + Duration::from_secs(1));
        candidates.productive(addr(1));
        candidates.refresh_stale_transport(addr(1), now);
        candidates.attempting(addr(1), now);
        let before = now + REJECTED_PEER_COOLDOWN - Duration::from_millis(1);
        assert_eq!(candidates.eligible(before), vec![addr(2)]);
        assert_eq!(
            candidates.eligible(now + REJECTED_PEER_COOLDOWN),
            vec![addr(1), addr(2)]
        );
    }

    #[test]
    fn rejection_survives_eviction_and_applies_to_unknown_peers() {
        let mut candidates = SessionCandidates::default();
        let now = Instant::now();
        let filler = |i: usize| {
            SocketAddrV4::new(
                std::net::Ipv4Addr::new(10, 1, (i >> 8) as u8, i as u8),
                6881,
            )
        };
        // Rejected before it was ever learned: the cooldown applies once it is.
        let mut unknown = SessionCandidates::default();
        unknown.rejected(addr(7), now);
        unknown.learn(addr(7), CandidateKind::Discovered);
        unknown.learn(addr(8), CandidateKind::Discovered);
        assert_eq!(unknown.eligible(Instant::now()), vec![addr(8)]);
        // Rejected, then evicted by a better announcement and re-learned later.
        candidates.learn(addr(1), CandidateKind::Discovered);
        candidates.rejected(addr(1), now);
        for i in 0..MAX_CANDIDATES {
            candidates.learn(filler(i), CandidateKind::Discovered);
        }
        candidates.learn(addr(2), CandidateKind::Source);
        assert_eq!(candidates.failure_snapshot(addr(1)), None, "evicted");
        candidates.learn(addr(1), CandidateKind::Source);
        assert!(candidates.failure_snapshot(addr(1)).is_some(), "re-learned");
        let eligible = candidates.eligible(Instant::now());
        assert!(eligible.contains(&addr(2)));
        assert!(
            !eligible.contains(&addr(1)),
            "a re-learned rejected peer keeps its cooldown"
        );
        assert!(candidates
            .eligible(now + REJECTED_PEER_COOLDOWN)
            .contains(&addr(1)));
    }

    #[test]
    fn candidates_are_bounded_and_source_can_replace_discovery() {
        let mut candidates = SessionCandidates::default();
        for port in 1..=MAX_CANDIDATES as u16 {
            candidates.learn(addr(port), CandidateKind::Discovered);
        }
        candidates.learn(addr(2000), CandidateKind::Pex);
        candidates.learn(addr(2001), CandidateKind::Source);
        candidates.learn(
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 1),
            CandidateKind::Source,
        );
        candidates.learn(
            SocketAddrV4::new(Ipv4Addr::BROADCAST, 1),
            CandidateKind::Source,
        );
        candidates.learn(
            SocketAddrV4::new(Ipv4Addr::new(224, 0, 0, 1), 1),
            CandidateKind::Source,
        );
        candidates.learn(addr(0), CandidateKind::Source);
        assert_eq!(candidates.entries.len(), MAX_CANDIDATES);
        assert_eq!(
            &candidates.eligible(Instant::now())[..2],
            &[addr(2001), addr(2000)]
        );
        for port in 3000..3020 {
            candidates.learn(addr(port), CandidateKind::Source);
        }
        assert_eq!(
            candidates
                .entries
                .iter()
                .filter(|c| c.kind == CandidateKind::Source)
                .count(),
            MAX_SOURCES
        );
    }

    #[test]
    fn full_table_replaces_a_failed_same_kind_entry() {
        #[derive(Clone, Copy, Debug)]
        enum Protect {
            None,
            Rejection,
            Cooldown,
        }
        let now = Instant::now();
        let mut candidates = SessionCandidates::default();
        for port in 1..=MAX_CANDIDATES as u16 {
            candidates.learn(addr(port), CandidateKind::Discovered);
            candidates.failed(addr(port), now);
        }
        let rejected = addr(1);
        let cooled = addr(2);
        let repeated = addr(3);
        candidates.rejected(rejected, now);
        candidates.cool_down(cooled, now + Duration::from_secs(60));
        let rejected_snapshot = candidates.failure_snapshot(rejected);
        let cooled_snapshot = candidates.failure_snapshot(cooled);
        let repeated_snapshot = candidates.failure_snapshot(repeated);
        // Gossip for an address already present upgrades kind and must not clear cooldown
        // or free a slot for someone else.
        let occupied = candidates.all();
        candidates.learn(repeated, CandidateKind::Source);
        assert_eq!(candidates.all(), occupied);
        assert_eq!(candidates.kind(repeated), CandidateKind::Source);
        assert_eq!(candidates.failure_snapshot(repeated), repeated_snapshot);
        assert_eq!(candidates.entries.len(), MAX_CANDIDATES);

        let fresh = addr(4000);
        candidates.learn(fresh, CandidateKind::Discovered);
        assert_eq!(candidates.entries.len(), MAX_CANDIDATES);
        assert!(candidates.all().contains(&fresh));
        assert!(candidates.all().contains(&repeated));
        assert_eq!(candidates.kind(repeated), CandidateKind::Source);
        assert!(!candidates.all().contains(&addr(MAX_CANDIDATES as u16)));
        assert_eq!(candidates.failure_snapshot(rejected), rejected_snapshot);
        assert_eq!(candidates.failure_snapshot(cooled), cooled_snapshot);
        let checked = Instant::now();
        assert!(candidates.eligible(checked).contains(&fresh));
        assert!(!candidates.eligible(checked).contains(&rejected));
        assert!(!candidates.eligible(checked).contains(&cooled));

        // Another hundred arrivals stay inside the cap by replacing further failures.
        for port in 4001..4100 {
            candidates.learn(addr(port), CandidateKind::Discovered);
            assert!(candidates.entries.len() <= MAX_CANDIDATES);
        }
        assert_eq!(candidates.entries.len(), MAX_CANDIDATES);
        assert_eq!(candidates.failure_snapshot(rejected), rejected_snapshot);
        assert_eq!(candidates.failure_snapshot(cooled), cooled_snapshot);

        // A rejected address is not an eligible replacement, so it takes no failed slot.
        let blocked = addr(7000);
        candidates.rejected(blocked, now);
        candidates.learn(blocked, CandidateKind::Discovered);
        assert!(!candidates.all().contains(&blocked));
        assert_eq!(candidates.entries.len(), MAX_CANDIDATES);

        // Same-kind Pex failures are replaceable too, once nothing lower-priority remains.
        let mut pex = SessionCandidates::default();
        for port in 1..=MAX_CANDIDATES as u16 {
            pex.learn(addr(port), CandidateKind::Pex);
            pex.failed(addr(port), now);
        }
        pex.learn(addr(4100), CandidateKind::Pex);
        assert_eq!(pex.entries.len(), MAX_CANDIDATES);
        assert!(pex.all().contains(&addr(4100)));
        assert_eq!(pex.kind(addr(4100)), CandidateKind::Pex);

        // Unfailed entries, and failures that are only a rejection or an explicit
        // cooldown, do not make room for another address of the same kind.
        for protect in [Protect::None, Protect::Rejection, Protect::Cooldown] {
            let mut held = SessionCandidates::default();
            for port in 1..=MAX_CANDIDATES as u16 {
                held.learn(addr(port), CandidateKind::Discovered);
                match protect {
                    Protect::None => {}
                    Protect::Rejection => held.rejected(addr(port), now),
                    Protect::Cooldown => {
                        held.failed(addr(port), now);
                        held.cool_down(addr(port), now + Duration::from_secs(30));
                    }
                }
            }
            let extra = addr(8000);
            held.learn(extra, CandidateKind::Discovered);
            assert_eq!(held.entries.len(), MAX_CANDIDATES);
            assert!(
                !held.all().contains(&extra),
                "protect {protect:?} must keep the full table"
            );
            assert!(held.failure_snapshot(addr(1)).is_some());
        }
    }

    #[test]
    fn referral_allowed_blocks_non_global_targets_from_global_senders_only() {
        let global_sender: SocketAddrV4 = "93.184.216.34:8621".parse().unwrap();
        for rejected in [
            "127.0.0.1:8642",
            "192.168.1.5:8621",
            "10.0.0.5:8621",
            "172.16.0.1:8621",
            "100.64.0.1:8621",
            "169.254.1.1:8621",
            "198.18.0.1:8621",
            "0.0.0.1:8621",
            "240.0.0.1:8621",
            "224.0.0.1:8621",
            "255.255.255.255:8621",
            "198.51.100.1:8621",
            "192.0.0.8:8621",
            "192.88.99.1:8621",
            "8.8.8.8:0",
        ] {
            assert!(
                !referral_allowed(global_sender, rejected.parse().unwrap()),
                "global sender must not refer {rejected}"
            );
        }
        for accepted in ["8.8.8.8:8621", "1.2.3.4:8621"] {
            assert!(referral_allowed(global_sender, accepted.parse().unwrap()));
        }
        for local_sender in ["127.0.0.1:8621", "10.0.0.2:8621", "192.168.1.2:8621"] {
            let sender = local_sender.parse().unwrap();
            assert!(referral_allowed(sender, "127.0.0.1:8642".parse().unwrap()));
            assert!(referral_allowed(sender, "10.0.0.9:8621".parse().unwrap()));
            assert!(referral_allowed(sender, "8.8.8.8:8621".parse().unwrap()));
        }
    }

    #[test]
    fn learn_returns_true_only_when_newly_stored() {
        let mut candidates = SessionCandidates::default();
        let target: SocketAddrV4 = "1.2.3.4:8621".parse().unwrap();
        assert!(!candidates.learn(addr(0), CandidateKind::Source));
        assert!(candidates.learn(target, CandidateKind::Source));
        assert!(!candidates.learn(target, CandidateKind::Source));
        assert!(!candidates.learn(target, CandidateKind::Pex));
    }
}

#[cfg(test)]
mod private_policy_tests {
    use super::*;
    #[test]
    fn private_candidates_reject_poisoned_source_pex_and_discovery() {
        let allowed = "127.0.0.1:1234".parse().unwrap();
        let denied = "127.0.0.1:4321".parse().unwrap();
        let policy =
            crate::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234")).unwrap();
        let mut candidates = SessionCandidates::with_policy(policy);
        for kind in [
            CandidateKind::Source,
            CandidateKind::Pex,
            CandidateKind::Discovered,
        ] {
            candidates.learn(denied, kind);
        }
        candidates.learn(allowed, CandidateKind::Discovered);
        assert_eq!(candidates.eligible(Instant::now()), vec![allowed]);
    }

    #[test]
    fn only_a_choked_hold_is_lifted_when_nothing_else_can_be_dialled() {
        let a: SocketAddrV4 = "198.51.100.1:8622".parse().unwrap();
        let b: SocketAddrV4 = "198.51.100.2:8622".parse().unwrap();
        let mut candidates = SessionCandidates::default();
        candidates.learn(a, CandidateKind::Pex);
        candidates.learn(b, CandidateKind::Pex);
        let now = Instant::now();
        candidates.cool_down_choked(a, now + CHOKED_DROP_COOLDOWN);
        candidates.cool_down(b, now + Duration::from_secs(30));
        assert!(candidates.eligible(now).is_empty());
        assert!(candidates.release_choked_holds(now));
        assert_eq!(candidates.eligible(now), vec![a]);
        assert!(
            !candidates.release_choked_holds(now),
            "the live-edge hold stays"
        );
        // A live-edge cooldown on a choked-held peer makes its hold a regular one.
        candidates.cool_down_choked(a, now + CHOKED_DROP_COOLDOWN);
        candidates.cool_down(a, now + Duration::from_secs(10));
        assert!(!candidates.release_choked_holds(now));
    }

    #[test]
    fn releasing_a_choked_hold_keeps_a_shorter_live_edge_cooldown() {
        let a: SocketAddrV4 = "198.51.100.1:8622".parse().unwrap();
        let mut candidates = SessionCandidates::default();
        candidates.learn(a, CandidateKind::Pex);
        let now = Instant::now();
        candidates.cool_down(a, now + Duration::from_secs(10));
        candidates.cool_down_choked(a, now + CHOKED_DROP_COOLDOWN);
        assert!(candidates.release_choked_holds(now));
        assert!(candidates.eligible(now + Duration::from_secs(9)).is_empty());
        assert_eq!(candidates.eligible(now + Duration::from_secs(10)), vec![a]);
    }

    #[test]
    fn a_shorter_choked_hold_over_a_longer_one_stays_releasable() {
        let a: SocketAddrV4 = "198.51.100.1:8622".parse().unwrap();
        let mut candidates = SessionCandidates::default();
        candidates.learn(a, CandidateKind::Pex);
        let now = Instant::now();
        candidates.cool_down_choked(a, now + CHOKED_DROP_COOLDOWN);
        candidates.cool_down_choked(a, now + Duration::from_secs(1));
        assert!(candidates.release_choked_holds(now));
        assert_eq!(candidates.eligible(now), vec![a]);
    }

    #[test]
    fn releasing_a_choked_hold_keeps_the_failure_backoff() {
        let a: SocketAddrV4 = "198.51.100.1:8622".parse().unwrap();
        let mut candidates = SessionCandidates::default();
        candidates.learn(a, CandidateKind::Pex);
        let now = Instant::now();
        candidates.cool_down_choked(a, now + CHOKED_DROP_COOLDOWN);
        candidates.failed(a, now);
        assert!(candidates.release_choked_holds(now));
        assert!(
            candidates.eligible(now).is_empty(),
            "the one-second failure backoff still runs"
        );
        assert_eq!(candidates.eligible(now + Duration::from_secs(1)), vec![a]);
    }

    #[test]
    fn an_active_peer_is_not_a_ready_alternative() {
        // Two connected peers and no standby: losing one has no replacement to dial.
        let a: SocketAddrV4 = "198.51.100.1:8622".parse().unwrap();
        let b: SocketAddrV4 = "198.51.100.2:8622".parse().unwrap();
        let c: SocketAddrV4 = "198.51.100.3:8622".parse().unwrap();
        let mut candidates = SessionCandidates::default();
        candidates.learn(a, CandidateKind::Pex);
        candidates.learn(b, CandidateKind::Pex);
        let now = Instant::now();
        assert!(!candidates.has_ready_alternative(a, now, |addr| addr == b));
        candidates.learn(c, CandidateKind::Pex);
        let now = Instant::now();
        assert!(candidates.has_ready_alternative(a, now, |addr| addr == b));
    }

    #[test]
    fn has_ready_alternative_excludes_cooldowns_failures_rejections_and_attempts() {
        let a: SocketAddrV4 = "198.51.100.1:8622".parse().unwrap();
        let b: SocketAddrV4 = "198.51.100.2:8622".parse().unwrap();
        let mut candidates = SessionCandidates::default();
        candidates.learn(a, CandidateKind::Pex);
        let now = Instant::now();
        assert!(!candidates.has_ready_alternative(a, now, |_| false));

        // Ready alternative.
        candidates.learn(b, CandidateKind::Pex);
        let now = Instant::now();
        assert!(candidates.has_ready_alternative(a, now, |_| false));

        // Explicit cooldown (held_until).
        candidates.cool_down(b, now + Duration::from_secs(10));
        assert!(!candidates.has_ready_alternative(a, now, |_| false));
        assert!(candidates.has_ready_alternative(a, now + Duration::from_secs(10), |_| false));

        // Failure backoff (retry_at > now, held_until == None).
        let mut failing = SessionCandidates::default();
        failing.learn(a, CandidateKind::Pex);
        failing.learn(b, CandidateKind::Pex);
        let now = Instant::now();
        failing.failed(b, now);
        assert!(!failing.has_ready_alternative(a, now, |_| false));
        assert!(failing.has_ready_alternative(a, now + Duration::from_secs(1), |_| false));

        // Rejection cooldown (rejected_until).
        let mut rejected = SessionCandidates::default();
        rejected.learn(a, CandidateKind::Pex);
        rejected.learn(b, CandidateKind::Pex);
        let now = Instant::now();
        rejected.rejected(b, now);
        assert!(!rejected.has_ready_alternative(a, now, |_| false));
        assert!(rejected.has_ready_alternative(a, now + REJECTED_PEER_COOLDOWN, |_| false));

        // In-flight attempt reservation (attempting).
        let mut in_flight = SessionCandidates::default();
        in_flight.learn(a, CandidateKind::Pex);
        in_flight.learn(b, CandidateKind::Pex);
        let now = Instant::now();
        in_flight.attempting(b, now + Duration::from_secs(5));
        assert!(!in_flight.has_ready_alternative(a, now, |_| false));
        assert!(in_flight.has_ready_alternative(a, now + Duration::from_secs(5), |_| false));
    }
}
