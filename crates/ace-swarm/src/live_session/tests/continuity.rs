use super::*;

#[test]
fn resume_cursor_matches_existing_window_policy_at_edges() {
    let (mut continuity, _) = Continuity::fresh(
        &info(),
        10,
        20,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let agrees = |continuity: &Continuity, window: WireLivePosition| {
        let snapshot = continuity.resume_cursor();
        assert_eq!(
            snapshot.window_can_resume(&window),
            continuity.window_can_resume(&window),
            "snapshot and continuity predicates must agree for {window:?}"
        );
        snapshot.window_can_resume(&window)
    };

    assert!(agrees(&continuity, win(12, 12)), "ordinary covering window");
    assert!(!agrees(&continuity, win(1, 11)), "ordinary stale window");
    assert!(
        agrees(&continuity, win(13, 14)),
        "future minimum may resync forward"
    );

    // Caught up: the cursor (12, the fresh start) waits on the piece after the head.
    continuity.reasm.skip_to(12);
    continuity.head = 11;
    assert!(agrees(&continuity, win(1, 11)), "caught-up edge fallback");
    assert!(!agrees(&continuity, win(1, 10)), "below caught-up head");

    continuity.reasm.skip_to(u64::MAX);
    continuity.head = u64::MAX;
    assert!(
        agrees(&continuity, win(0, i64::MAX),),
        "cursor and head saturate to i64::MAX"
    );
    assert!(
        !agrees(&continuity, win(0, i64::MAX - 1),),
        "saturated cursor still rejects a lower maximum"
    );
    continuity.head = u64::MAX - 1;
    assert!(
        !agrees(&continuity, win(0, i64::MAX - 1),),
        "saturated cursor/head preserve the existing fallback comparison"
    );
}

// Note: the "no peers -> Backend error" path is intentionally not unit-tested, since
// discovery now always consults the live DHT (network). It's exercised by the live
// capture path instead.

#[test]
fn first_request_after_unchoke_covers_the_prefetch_window() {
    let mut scheduler = Scheduler::new(default_live_recovery().max_piece_advance as usize);
    let mut active = single_active_peer(100, 109);
    let pieces = schedule_piece_requests(&mut scheduler, &mut active, 100, 109);
    assert_eq!(pieces, (100..=109).collect::<Vec<_>>());
}

#[test]
fn caught_up_requests_nothing() {
    // The reassembler cursor is already past the head -> nothing new yet (the loop
    // keeps waiting for window updates to advance it).
    let mut scheduler = Scheduler::new(default_live_recovery().max_piece_advance as usize);
    let mut active = single_active_peer(100, 109);
    assert!(schedule_piece_requests(&mut scheduler, &mut active, 110, 109).is_empty());
}

#[test]
fn window_update_drives_a_forward_request() {
    // The head advanced by one piece -> request exactly that new piece. This is the
    // step the pre-fix loop never took (it only advanced on a `Have` that never came).
    let mut one = Scheduler::new(default_live_recovery().max_piece_advance as usize);
    let mut one_active = single_active_peer(100, 110);
    assert_eq!(
        schedule_piece_requests(&mut one, &mut one_active, 110, 110),
        vec![110]
    );

    let mut many = Scheduler::new(default_live_recovery().max_piece_advance as usize);
    let mut many_active = single_active_peer(100, 113);
    assert_eq!(
        schedule_piece_requests(&mut many, &mut many_active, 110, 113),
        vec![110, 111, 112, 113]
    );
}

#[test]
fn forward_request_is_bounded_against_a_bogus_head() {
    // A garbled window update claiming a wildly-advanced head can't burst-request the
    // whole range; it's clamped, and subsequent updates catch up.
    let mut scheduler = Scheduler::new(default_live_recovery().max_piece_advance as usize);
    let mut active = single_active_peer(0, 10_000_000);
    let pieces = schedule_piece_requests(&mut scheduler, &mut active, 101, 10_000_000);
    assert_eq!(pieces.first(), Some(&101));
    assert_eq!(
        pieces.len() as u64,
        default_live_recovery().max_piece_advance
    );
}

#[test]
fn continuity_uses_configured_live_recovery_bounds() {
    let info = StreamInfo {
        protection: None,
        infohash: [0x01; 20],
        piece_length: 1_048_576,
        chunk_length: 16_384,
        trackers: vec![],
        metadata: StreamMetadata::default(),
        sig_len: 96,
        source_pubkey: vec![],
    };
    let policy = LiveRecoveryConfig {
        max_piece_advance: 7,
        max_reasm_pieces_ahead: 9,
        ..LiveRecoveryConfig::default()
    };
    let (mut c, start) = Continuity::fresh(&info, 10, 20, 2, policy);

    assert_eq!(start, 18);
    c.register_active_peer(
        1,
        "127.0.0.1:1".parse().unwrap(),
        WireLivePosition {
            min_piece: 10,
            max_piece: 100,
            position: -1,
            distance_from_source: 1,
        },
    );
    c.head = 100;
    c.set_peer_unchoked(1, true);

    let pieces = schedule_piece_assignments(
        &mut c.scheduler,
        &mut c.active_peers,
        c.reasm.next_needed(),
        c.head,
    );

    assert_eq!(pieces.len(), 7);
}

#[test]
fn stale_upstream_budget_expires_after_no_forward_progress() {
    let now = std::time::Instant::now();
    let timeout = default_live_recovery().stale_upstream_timeout();
    assert_eq!(
        stale_upstream_budget(now, now + Duration::from_secs(3), timeout),
        Some(timeout - Duration::from_secs(3))
    );
    assert_eq!(stale_upstream_budget(now, now + timeout, timeout), None);
    assert_eq!(
        stale_upstream_budget(now, now + timeout + Duration::from_millis(1), timeout),
        None
    );
}

#[test]
fn pool_progress_budget_waits_for_corroboration_then_grants_full_interval() {
    let base = Instant::now();
    let gate = base + Duration::from_secs(1);
    let mut first_output_deadline = None;

    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            0,
            Some(gate),
            base,
            base + Duration::from_millis(400),
            Duration::from_millis(200),
        ),
        Some(Duration::from_millis(600)),
        "pending corroboration keeps its remaining absolute gate"
    );
    assert_eq!(first_output_deadline, None);

    // Release scheduling has completed and the gate is cleared; even though T is shorter
    // than the gate, this new pool budget starts with the full configured interval.
    let after_release_scheduling = gate + Duration::from_millis(25);
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            0,
            None,
            gate,
            after_release_scheduling,
            Duration::from_millis(200),
        ),
        Some(Duration::from_millis(200))
    );
    assert_eq!(
        first_output_deadline,
        Some(after_release_scheduling + Duration::from_millis(200))
    );
}

#[test]
fn pool_progress_budget_startup_activity_cannot_slide_deadline() {
    let base = Instant::now();
    let timeout = Duration::from_secs(2);
    let deadline = base + timeout;
    let mut first_output_deadline = None;
    let mut last_progress = base;
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            0,
            None,
            last_progress,
            base,
            timeout
        ),
        Some(timeout)
    );
    assert_eq!(first_output_deadline, Some(deadline));

    for elapsed in [300, 700, 1_100, 1_600, 1_999] {
        let activity_at = base + Duration::from_millis(elapsed);
        assert!(should_refresh_stale_deadline(0, false, true));
        last_progress = activity_at;
        let budget = pool_progress_budget(
            &mut first_output_deadline,
            0,
            Some(activity_at + Duration::from_secs(1)),
            last_progress,
            activity_at,
            timeout,
        );
        assert_eq!(
            first_output_deadline,
            Some(deadline),
            "new head/peer activity at {elapsed} ms cannot move the original deadline"
        );
        assert_eq!(
            budget,
            Some(deadline.duration_since(activity_at)),
            "armed deadline ignores last_progress and later corroboration values"
        );
    }
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            0,
            None,
            last_progress,
            deadline - Duration::from_nanos(1),
            timeout,
        ),
        Some(Duration::from_nanos(1)),
        "one tick before expiry remains usable"
    );
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            0,
            None,
            last_progress,
            deadline,
            timeout
        ),
        None,
        "deadline equality expires"
    );
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            0,
            None,
            last_progress,
            deadline + Duration::from_nanos(1),
            timeout,
        ),
        None,
        "later activity cannot revive an expired deadline"
    );
}

#[test]
fn pool_progress_budget_first_output_restores_existing_stale_policy() {
    let base = Instant::now();
    let timeout = Duration::from_secs(2);
    let mut first_output_deadline = Some(base + Duration::from_secs(1));
    let now = base + Duration::from_millis(1_500);
    let last_progress = base + Duration::from_secs(1);
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            1,
            None,
            last_progress,
            now,
            timeout,
        ),
        stale_upstream_budget(last_progress, now, timeout),
        "first output delegates exactly to the existing sliding policy"
    );
    assert_eq!(first_output_deadline, None);
    assert!(!should_refresh_stale_deadline(1, false, true));
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            1,
            None,
            last_progress,
            last_progress + timeout,
            timeout,
        ),
        None,
        "post-output chatter cannot refresh last_progress"
    );
    assert_eq!(first_output_deadline, None);
}

#[test]
fn pool_progress_budget_new_unemitted_pool_gets_one_fresh_interval() {
    let base = Instant::now();
    let timeout = Duration::from_secs(2);
    let mut prior_pool_deadline = None;
    assert_eq!(
        pool_progress_budget(&mut prior_pool_deadline, 0, None, base, base, timeout),
        Some(timeout)
    );
    let rebuilt_at = base + Duration::from_millis(1_500);
    assert_eq!(
        pool_progress_budget(
            &mut prior_pool_deadline,
            0,
            None,
            rebuilt_at,
            rebuilt_at,
            timeout,
        ),
        Some(Duration::from_millis(500)),
        "the existing pool keeps its original expiry"
    );

    // A rebuilt never-emitted pool owns a new local Option and a full fresh T.
    let mut rebuilt_pool_deadline = None;
    assert_eq!(
        pool_progress_budget(
            &mut rebuilt_pool_deadline,
            0,
            None,
            rebuilt_at,
            rebuilt_at,
            timeout,
        ),
        Some(timeout)
    );
    assert_eq!(rebuilt_pool_deadline, Some(rebuilt_at + timeout));
    assert_eq!(prior_pool_deadline, Some(base + timeout));
}

#[test]
fn pool_progress_budget_resumed_emitted_continuity_never_arms() {
    let base = Instant::now();
    let timeout = Duration::from_secs(2);
    let last_progress = base;
    let mut first_output_deadline = None;
    assert!(!should_refresh_stale_deadline(1, false, true));
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            1,
            Some(base + Duration::from_secs(1)),
            last_progress,
            base + Duration::from_millis(500),
            timeout,
        ),
        Some(Duration::from_millis(1_500)),
        "emitted continuity uses the existing stale budget, even with a gate argument"
    );
    assert_eq!(first_output_deadline, None);
    assert_eq!(
        pool_progress_budget(
            &mut first_output_deadline,
            1,
            None,
            last_progress,
            base + timeout,
            timeout,
        ),
        None
    );
    assert_eq!(first_output_deadline, None);
}

#[test]
fn timed_out_requests_returns_only_aged_pieces_and_prunes_passed_ones() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        5,
        15,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    ); // next_needed = 7
    let base = EffectiveInstant(Instant::now());
    c.requested_at.insert(4, base); // below cursor -> pruned, not returned
    c.requested_at.insert(8, base); // aged
    let request_timeout = default_live_recovery().request_timeout();
    c.requested_at.insert(9, base + request_timeout); // fresh
    let now = base + request_timeout;
    let mut out = c.timed_out_requests(now);
    out.sort_unstable();
    assert_eq!(out, vec![8]);
    assert!(!c.requested_at.contains_key(&4), "passed piece pruned");
}

#[test]
fn skip_evicted_gap_jumps_to_lowest_covered_when_cursor_is_stranded() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        110,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    ); // next_needed = 102
    c.register_active_peer(1, test_addr(), win(105, 120)); // evicted 102..104
    c.set_peer_unchoked(1, true);
    // Not stuck long enough yet.
    assert_eq!(c.skip_evicted_gap(c.next_needed_since), None);
    // Stuck past the timeout with no peer covering 102 -> skip to 105.
    let now = c.next_needed_since + default_live_recovery().request_timeout();
    let observer = continuity_test_observer();
    c.observer = Some(observer.clone());
    assert_eq!(c.skip_evicted_gap(now), Some(105));
    assert_eq!(c.reasm.next_needed(), 105);
    assert!(
        c.request_floor.load(Ordering::Relaxed) >= 105,
        "queued requests for skipped pieces must stop"
    );
    assert_eq!(
        observer.snapshot().recovery_events,
        vec![RecoveryEvent::SkippedEvictedGap]
    );
}

#[test]
fn skip_far_behind_live_resyncs_forward_even_when_peers_cover_the_cursor() {
    // Reproduces the production wedge: the cursor is stuck on a piece a peer's window still
    // covers (so `skip_evicted_gap` refuses to skip), while the live edge has raced far ahead.
    let lr = LiveRecoveryConfig {
        max_reasm_pieces_ahead: 16,
        ..LiveRecoveryConfig::default()
    };
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, lr); // next=102, head=110
    c.register_active_peer(1, test_addr(), win(100, 10_000)); // still "covers" 102
    c.set_peer_unchoked(1, true);
    // Live edge is now well beyond next + max_reasm_pieces_ahead (102 + 16).
    c.head = 5_000;
    // `skip_evicted_gap` would never fire here (a peer covers the cursor).
    assert_eq!(
        c.skip_evicted_gap(c.next_needed_since + Duration::from_secs(60)),
        None
    );
    // The live-edge re-sync jumps forward to head - prefetch regardless of coverage.
    let target = c.skip_far_behind_live(c.next_needed_since);
    assert_eq!(target, Some(5_000 - PREFETCH_PIECES));
    assert_eq!(c.reasm.next_needed(), 5_000 - PREFETCH_PIECES);
}

#[test]
fn skip_far_behind_live_stays_put_within_the_lookahead_window() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        110,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    ); // next=102, head=110, lag=8 << max_reasm_pieces_ahead
    assert_eq!(c.skip_far_behind_live(c.next_needed_since), None);
    assert_eq!(c.reasm.next_needed(), 102);
}

#[test]
fn skip_evicted_gap_does_not_skip_while_a_peer_still_covers_the_cursor() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        110,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    ); // next_needed = 102
    c.register_active_peer(1, test_addr(), win(100, 120)); // still covers 102
    c.set_peer_unchoked(1, true);
    let now = c.next_needed_since + default_live_recovery().request_timeout() * 3;
    assert_eq!(c.skip_evicted_gap(now), None);
    assert_eq!(c.reasm.next_needed(), 102);
}

#[test]
fn stale_deadline_refreshes_only_for_output_after_playback_starts() {
    assert!(
        should_refresh_stale_deadline(0, false, true),
        "startup can stay alive on handshake/window/chunk activity before first output"
    );
    assert!(
        should_refresh_stale_deadline(1024, true, false),
        "contiguous MPEG-TS output is real playback progress"
    );
    assert!(
        !should_refresh_stale_deadline(1024, false, true),
        "after playback starts, non-output activity must not mask a visible stall"
    );
}

#[test]
fn acestream_have_payload_decodes_to_the_head_piece() {
    // The captured live HAVE (note 22): `[u32 stream=0][u32 piece]`. We read the piece
    // at bytes [4..8]; this exact payload was `head -> 5360483` in the operator's log.
    let payload = [0x00, 0x00, 0x00, 0x00, 0x00, 0x51, 0xcb, 0x63];
    let piece = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]) as u64;
    assert_eq!(piece, 5_360_483);
}

#[test]
fn advance_head_only_when_window_moves_forward() {
    // A myinfo update past the head advances it; one at/behind the head is ignored.
    let ahead = b"d9:max_piecei210ee";
    let behind = b"d9:max_piecei150ee";
    assert_eq!(advance_head_from_window(ahead, 200), Some(210));
    assert_eq!(advance_head_from_window(behind, 200), None);
    assert_eq!(advance_head_from_window(b"not-a-window", 200), None);
}

#[test]
fn prefetch_start_honors_configured_depth() {
    // window 100..=200, prefetch 32 -> start 168 (not 200 - 8)
    assert_eq!(prefetch_start(100, 200, 32), 168);
    // clamps to min_piece when the window is shorter than prefetch
    assert_eq!(prefetch_start(195, 200, 32), 195);
}

#[test]
fn fresh_starts_prefetch_pieces_behind_head_clamped_to_min() {
    let (c, start) = Continuity::fresh(
        &info(),
        100,
        200,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    assert_eq!(start, 200 - PREFETCH_PIECES);
    assert_eq!(c.head, 200);
    assert_eq!(c.scheduler.in_flight_count(), 0);
    assert_eq!(c.reasm.next_needed(), start);
}

#[test]
fn fresh_clamps_start_to_min_piece_on_a_narrow_window() {
    // min_piece is closer to head than PREFETCH_PIECES allows -> clamp, don't request
    // an evicted piece.
    let (_c, start) = Continuity::fresh(
        &info(),
        198,
        200,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    assert_eq!(start, 198);
}

#[test]
fn resume_continues_seamlessly_when_the_new_window_still_covers_our_position() {
    // We'd already emitted through piece 150; the new peer's window still covers the
    // next needed piece, so resume exactly there.
    let (mut c, start) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    for piece in start..=150 {
        c.reasm.add_block(piece, 0, &[1, 1]).unwrap();
        c.reasm.add_block(piece, 2, &[2, 2]).unwrap();
    }
    assert_eq!(c.reasm.take_ready().len(), ((150 - start + 1) * 4) as usize);
    assert_eq!(c.reasm.next_needed(), 151);
    let observer = continuity_test_observer();
    c.observer = Some(observer.clone());
    let addr: SocketAddrV4 = "1.2.3.4:8621".parse().unwrap();
    let resume = c.resume(addr, 100, 160);
    assert_eq!(
        resume, 151,
        "continues right after what we've actually emitted"
    );
    assert_eq!(c.head, 160);
    assert_eq!(c.reasm.next_needed(), 151);
    assert!(observer.snapshot().recovery_events.is_empty());
}

#[test]
fn resume_retries_from_the_reassembler_cursor_not_the_old_request_frontier() {
    // In-flight scheduler entries only mean "asked the previous peer", not "received".
    // If that peer dies before delivery, the next peer must be asked for the first
    // still-missing piece rather than skipping past the old request frontier.
    let (mut c, start) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    c.active_peers = single_active_peer(100, 150);
    let assigned = c.active_peers.assign(&mut c.scheduler, start, 150);
    assert!(!assigned.is_empty());
    assert!(c.scheduler.in_flight_count() > 0);
    let addr: SocketAddrV4 = "1.2.3.4:8621".parse().unwrap();

    let resume = c.resume(addr, 100, 160);

    assert_eq!(resume, start);
    assert_eq!(c.reasm.next_needed(), start);
    assert_eq!(
        c.scheduler.in_flight_count(),
        0,
        "pieces requested from the dropped peer must be requeueable"
    );
}

#[test]
fn peer_window_must_cover_the_next_needed_piece_on_reconnect() {
    let (c, start) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let stale = WireLivePosition {
        min_piece: 100,
        max_piece: (start - 1) as i64,
        position: (start - 1) as i64,
        distance_from_source: 1,
    };
    let covering = WireLivePosition {
        min_piece: 100,
        max_piece: start as i64,
        position: start as i64,
        distance_from_source: 1,
    };

    assert!(!c.window_can_resume(&stale));
    assert!(c.window_can_resume(&covering));
}

#[test]
fn live_edge_peer_stays_usable_while_the_next_needed_piece_does_not_exist_yet() {
    let (mut c, _start) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    // Caught up to the live edge: the piece we want next is one past the newest piece the
    // source has produced, so no peer in the swarm can advertise it yet.
    c.reasm.skip_to(150);
    assert_eq!(c.reasm.next_needed(), 150);
    assert_eq!(c.head, 149);

    let at_live_edge = WireLivePosition {
        min_piece: 100,
        max_piece: 149,
        position: 149,
        distance_from_source: 1,
    };
    let lagging = WireLivePosition {
        min_piece: 100,
        max_piece: 120,
        position: 120,
        distance_from_source: 1,
    };

    assert!(
        c.window_can_resume(&at_live_edge),
        "a peer current with the live edge must stay usable while we wait on the next piece"
    );
    assert!(
        !c.window_can_resume(&lagging),
        "a peer far behind the live edge still cannot serve the piece we need"
    );
}

#[test]
fn resume_skips_forward_over_an_unrecoverable_eviction_gap() {
    // We were disconnected long enough that the new peer's window no longer has the
    // piece we needed next (min_piece has advanced past it) — must skip, not stall.
    let (mut c, _start) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let observer = continuity_test_observer();
    c.observer = Some(observer.clone());
    let addr: SocketAddrV4 = "1.2.3.4:8621".parse().unwrap();
    let resume = c.resume(addr, 500, 600); // min_piece way ahead of 151
    assert_eq!(resume, 500);
    assert_eq!(
        c.reasm.next_needed(),
        500,
        "reassembler cursor jumped past the gap"
    );
    assert_eq!(c.scheduler.in_flight_count(), 0);
    assert_eq!(
        observer.snapshot().recovery_events,
        vec![RecoveryEvent::SkippedEvictedGap]
    );
}

fn continuity_test_observer() -> Arc<TestObserver> {
    TestObserver::new(
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU32::new(0)),
        Arc::new(AtomicU32::new(0)),
    )
}

#[test]
fn fresh_and_head_catchup_do_not_count_evicted_gap_recovery() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        110,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let observer = continuity_test_observer();
    c.observer = Some(observer.clone());
    assert_eq!(c.skip_evicted_gap(c.next_needed_since), None);
    c.register_active_peer(1, test_addr(), win(100, 120));
    c.set_peer_unchoked(1, true);
    assert_eq!(
        c.skip_evicted_gap(c.next_needed_since + default_live_recovery().request_timeout()),
        None
    );
    c.head = 150;
    assert_eq!(c.skip_far_behind_live(c.next_needed_since), Some(142));
    assert_eq!(c.reasm.next_needed(), 142);
    assert!(observer.snapshot().recovery_events.is_empty());
}

#[test]
fn resume_gap_arms_output_keyframe_gate() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    assert!(!c.output_gate_armed());

    c.resume("127.0.0.1:1".parse().unwrap(), 170, 200);

    assert!(c.output_gate_armed());
}

#[test]
fn armed_output_gate_resumes_mpeg2_at_the_next_i_picture() {
    use ace_media::mpegts::TS_PACKET_LEN;

    let input = include_bytes!("../../../../../tests/vectors/media/mpeg2-keyframes.ts");
    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    c.arm_output_gate();

    // Resync retains one packet of lookahead. Include a packet after the I-picture.
    assert!(c
        .resync_output(&input[8 * TS_PACKET_LEN..17 * TS_PACKET_LEN])
        .is_empty());
    let output = c.resync_output(&input[17 * TS_PACKET_LEN..19 * TS_PACKET_LEN]);
    assert_eq!(output.len(), 1);
    assert!(output[0].discontinuity);
    assert!(output[0]
        .bytes
        .ends_with(&input[17 * TS_PACKET_LEN..18 * TS_PACKET_LEN]));
}

#[test]
fn arming_output_gate_discards_buffered_pre_gap_ts_bytes() {
    const TS_PACKET: usize = 188;

    fn packet(fill: u8) -> Vec<u8> {
        let mut bytes = vec![fill; TS_PACKET];
        bytes[0] = 0x47;
        bytes
    }

    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    assert!(
        c.resync.push(&packet(0x11)).is_empty(),
        "one packet is buffered until lookahead confirms sync"
    );

    c.arm_output_gate();
    let post_gap = [packet(0x22), packet(0x33)].concat();
    let aligned = c.resync.push(&post_gap);

    assert_eq!(aligned.len(), TS_PACKET);
    assert_eq!(aligned[1], 0x22);
}

#[test]
fn resync_boundary_loss_marks_one_discontinuity_and_rearms_output_gate() {
    const TS_PACKET: usize = 188;
    fn packet(fill: u8) -> Vec<u8> {
        let mut bytes = vec![fill; TS_PACKET];
        bytes[0] = 0x47;
        bytes
    }

    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        149,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let initial = [packet(1), packet(2), packet(3)].concat();
    assert!(!c.resync_output(&initial).is_empty());
    assert!(!c.take_discontinuity());

    let boundary = [vec![0; 96], packet(4), packet(5), packet(6)].concat();
    let prefix = c.resync_output(&boundary);
    assert_eq!(prefix.len(), 1);
    assert!(!prefix[0].discontinuity);
    assert_eq!(prefix[0].bytes[1], 3);
    assert!(c.output_gate_armed());
    assert!(c.take_discontinuity());
    assert!(!c.take_discontinuity());
}

#[test]
fn skip_evicted_gap_arms_output_keyframe_gate() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        100,
        110,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    c.register_active_peer(1, test_addr(), win(105, 120));
    c.set_peer_unchoked(1, true);
    assert!(!c.output_gate_armed());

    let now = c.next_needed_since + default_live_recovery().request_timeout();
    assert_eq!(c.skip_evicted_gap(now), Some(105));

    assert!(c.output_gate_armed());
}

#[test]
fn resume_head_never_regresses() {
    let (mut c, _start) = Continuity::fresh(
        &info(),
        100,
        200,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let addr: SocketAddrV4 = "1.2.3.4:8621".parse().unwrap();
    c.resume(addr, 100, 150); // a new peer with a "smaller" (staler) window
    assert_eq!(c.head, 200, "head must not go backward");
}

#[test]
fn prefetch_start_bounds_huge_depth_and_peer_window() {
    assert_eq!(prefetch_start(180, 200, 64), 180);
    assert_eq!(prefetch_start(0, 20, u64::MAX), 0);
}

#[test]
fn publication_batch_freezes_all_cursor_paths_and_bounds_duplicate_metadata() {
    let config = LiveRecoveryConfig {
        max_reasm_pieces_ahead: 16,
        ..LiveRecoveryConfig::default()
    };
    let (mut c, start) = Continuity::fresh(&info(), 10, 10, PREFETCH_PIECES, config);
    for piece in start..start + 16 {
        c.reasm.add_live_chunk(piece, 0, 2, [0; 8], b"ab").unwrap();
        c.reasm.add_live_chunk(piece, 1, 2, [0; 8], b"cd").unwrap();
        c.publication
            .entry(piece)
            .or_insert(PublicationStatus::Needed);
    }
    let floor = c.request_floor.load(Ordering::Relaxed);
    let addr = SocketAddrV4::new([127, 0, 0, 1].into(), 1);
    for head in 100..1000 {
        c.head = head;
        assert_eq!(
            c.skip_far_behind_live(c.output_clock.now(Instant::now())),
            None
        );
        assert_eq!(c.skip_evicted_gap(c.output_clock.now(Instant::now())), None);
        assert_eq!(c.resume(addr, head, head), start);
        assert_eq!(c.request_floor.load(Ordering::Relaxed), floor);
        let duplicate = c
            .reasm
            .add_live_chunk(start, u16::MAX, 0, [9; 8], b"garbage")
            .unwrap();
        assert!(!duplicate.completed && !duplicate.contributed);
        assert!(c.reasm.add_live_chunk(head, 0, 2, [0; 8], b"ab").is_err());
        assert!(take_ready_with_stats(&mut c, None, &info()).is_empty());
        assert_eq!(c.publication.len(), 16);
        assert_eq!(c.reasm.next_needed(), start);
    }
    for status in c.publication.values_mut() {
        *status = PublicationStatus::Terminal(Ok(crate::store::CompletePut::NotRetained));
    }
    assert_eq!(
        take_ready_with_stats(&mut c, None, &info()),
        b"abcd".repeat(16)
    );
    assert!(c.publication.is_empty());
    assert_eq!(c.reasm.next_needed(), start + 16);
    assert!(c
        .skip_far_behind_live(c.output_clock.now(Instant::now()))
        .is_some());
}

#[test]
fn output_partition_preserves_bytes_and_marker_offsets_with_loss_and_common_suffix() {
    fn packet(counter: u8) -> Vec<u8> {
        let mut p = vec![0x55; 188];
        p[..4].copy_from_slice(&[0x47, 0x01, 0x00, 0x10 | (counter & 15)]);
        p
    }
    fn run(parts: &[&[u8]], suffix: &[u8]) -> (Vec<u8>, Vec<usize>) {
        let (mut c, _) = Continuity::fresh(
            &info(),
            0,
            0,
            PREFETCH_PIECES,
            LiveRecoveryConfig::default(),
        );
        c.output_gate = ace_media::mpegts::KeyframeGate::with_max_scan_packets(3);
        let mut bytes = Vec::new();
        let mut markers = Vec::new();
        for part in parts.iter().copied().chain(std::iter::once(suffix)) {
            for segment in c.resync_output(part) {
                if segment.discontinuity {
                    markers.push(bytes.len());
                }
                c.emitted += segment.bytes.len() as u64;
                bytes.extend_from_slice(&segment.bytes);
            }
        }
        (bytes, markers)
    }
    let mut input: Vec<u8> = (0..6).flat_map(packet).collect();
    input.extend(vec![0x22; 803]);
    input.extend((6..14).flat_map(packet));
    input.extend(vec![0x33; 417]);
    input.extend((14..21).flat_map(packet));
    let suffix: Vec<u8> = (21..29).flat_map(packet).collect();
    let expected = run(&[&input], &suffix);
    assert!(!expected.0.is_empty());
    assert_eq!(expected.1.len(), 2);
    for split in 0..=input.len() {
        let actual = run(&[&input[..split], &input[split..]], &suffix);
        assert_eq!(actual, expected, "partition at byte {split}");
    }
    let parts: Vec<_> = input.chunks(1).collect();
    assert_eq!(run(&parts, &suffix), expected, "one-byte pieces");
}

#[test]
fn retained_output_resume_preserves_request_age() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        10,
        20,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let before = EffectiveInstant(Instant::now() - Duration::from_secs(2));
    c.requested_at.insert(c.reasm.next_needed(), before);
    c.next_needed_since = before;
    c.output_ceiling = Some(100);
    c.resume("127.0.0.1:1234".parse().unwrap(), 30, 40);
    assert_eq!(c.requested_at.get(&c.reasm.next_needed()), Some(&before));
    assert_eq!(c.next_needed_since, before);
}

/// #560: the trusted head needs a second vote once output exists; a departed peer's
/// vote leaves with it, and a lone survivor is followed within one request horizon.
#[test]
fn trusted_head_needs_corroboration_and_forgets_departed_votes() {
    let policy = LiveRecoveryConfig::default();
    let step = policy.max_piece_advance;
    let (mut c, _) = Continuity::fresh(&info(), 0, 100, PREFETCH_PIECES, policy);
    c.emitted = 1;
    // One host per peer: connections sharing a host share a vote (#598).
    let addr = |host: u8| SocketAddrV4::new([10, 0, 0, host].into(), 8621);
    c.register_active_peer(1, addr(1), win(0, 100));
    c.register_active_peer(2, addr(2), win(0, 100));
    c.update_peer_window(2, 0, 1_000_000);
    c.refresh_trusted_head();
    assert_eq!(c.head, 100, "a lone outlier does not move the trusted head");
    assert_eq!(
        c.request_head(),
        100,
        "only the actor raises the request bound"
    );

    c.update_peer_window(1, 0, 101);
    c.refresh_trusted_head();
    assert_eq!(
        c.head, 101,
        "the second-highest edge advances with honest progress"
    );

    // The honest peer leaves: the liar is now the only evidence. It moves the head at
    // most one horizon past the highest piece received (100), however often it repeats.
    c.active_peers.remove(1);
    for claim in 1_000_000..1_000_064 {
        c.update_peer_window(2, 0, claim);
        c.refresh_trusted_head();
        assert_eq!(c.head, 100 + step, "repeated lone claims must not ratchet");
    }

    // A sole honest survivor is followed exactly as its pieces arrive, never stalls.
    c.active_peers.remove(2);
    c.register_active_peer(3, addr(3), win(0, (100 + step) as i64));
    for edge in 101 + step..110 + step {
        c.complete_scheduled(edge - 1, false);
        c.update_peer_window(3, 0, edge);
        c.refresh_trusted_head();
        assert_eq!(c.head, edge);
    }

    // The head never moves backward, even when the remaining votes are lower.
    c.register_active_peer(4, addr(4), win(0, 50));
    c.refresh_trusted_head();
    assert_eq!(c.head, 109 + step);
}

/// #560 review: requests may run ahead of the trusted head, so the cursor can pass it.
/// Resume decisions must then measure candidates against the cursor, not the lagging head.
#[test]
fn a_cursor_past_the_trusted_head_rejects_windows_behind_it() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        0,
        100,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    c.emitted = 1;
    c.reasm.skip_to(181);
    assert_eq!(c.head, 100);
    assert_eq!(c.trusted_head(), 180);
    assert!(!c.window_can_resume(&win(0, 120)));
    assert!(c.window_can_resume(&win(0, 180)));
}

/// Before the first byte, a fresher independent window wins (#170, #521).
#[test]
fn trusted_head_follows_the_freshest_window_before_output() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        7,
        8,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    let addr: SocketAddrV4 = "1.2.3.4:8621".parse().unwrap();
    c.register_active_peer(1, addr, win(7, 8));
    c.register_active_peer(2, addr, win(990, 1_000));
    c.refresh_trusted_head();
    assert_eq!(c.head, 1_000);
}

/// #565 review: a peer admitted into a resumed pool widens the request bound at once,
/// while its uncorroborated edge still leaves the trusted head alone.
#[test]
fn an_admitted_peer_claim_widens_requests_but_not_the_trusted_head() {
    let (mut c, _) = Continuity::fresh(
        &info(),
        0,
        100,
        PREFETCH_PIECES,
        LiveRecoveryConfig::default(),
    );
    c.emitted = 1;
    let addr = |host: u8| SocketAddrV4::new([10, 0, 0, host].into(), 8621);
    c.register_active_peer(1, addr(1), win(0, 100));
    c.register_active_peer(2, addr(2), win(0, 200));
    c.refresh_trusted_head();
    assert_eq!(c.head, 100);
    assert_eq!(c.request_head(), 200);
}

/// #824: a due piece is left alone while the peer that holds it delivers a chunk of it or of
/// a piece below it, unless another peer can take it. A piece below the delivered one, and
/// another peer's pieces, get nothing from the chunk.
#[test]
fn a_due_piece_is_left_alone_only_while_its_holder_delivers_it_or_a_piece_below() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    c.register_active_peer(1, test_addr(), win(100, 110));
    c.set_peer_unchoked(1, true);
    let next = c.reasm.next_needed();
    let mut held: Vec<u64> = c
        .active_peers
        .assign(&mut c.scheduler, next, 110)
        .iter()
        .map(|a| a.piece)
        .collect();
    held.sort();
    assert!(held.len() >= 3, "{held:?}");
    let (below, delivered, above) = (held[0], held[1], held[2]);
    let old = c.output_clock.now(Instant::now());
    for &piece in &held {
        c.requested_at.insert(piece, old);
    }
    let timeout = c.live_recovery.request_timeout();
    let due = |c: &mut Continuity, at, room: usize| {
        let mut pieces = c.timed_out_requests(at);
        c.leave_arriving_pieces(&mut pieces, at, |_| room);
        pieces.sort();
        pieces
    };
    let at = old + timeout;
    assert_eq!(due(&mut c, at, 0), held, "nobody delivered");

    c.note_peer_chunk(1, delivered, old + timeout / 2);
    let expected: Vec<u64> = held.iter().copied().filter(|&p| p < delivered).collect();
    assert_eq!(
        due(&mut c, at, 0),
        expected,
        "the delivered piece and those above it are protected, those below are not"
    );
    assert!(expected.contains(&below) && !expected.contains(&above));
    assert!(c.chunk_at.iter().any(|e| e.0 == delivered && e.1 == 1));

    assert_eq!(
        due(&mut c, old + timeout / 2 + timeout, 0),
        held,
        "a whole timeout after its last chunk the peer is silent"
    );
    assert!(c.chunk_at.is_empty(), "stale entries are pruned");
    assert_eq!(c.requested_at[&below], old, "the clock is kept");
}

#[test]
fn a_peer_chunk_does_not_protect_another_peers_pieces() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    for id in [1, 2] {
        c.register_active_peer(id, test_addr(), win(100, 110));
        c.set_peer_unchoked(id, true);
    }
    let next = c.reasm.next_needed();
    let assigned = c.active_peers.assign(&mut c.scheduler, next, 110);
    let held_by = |id: u64| -> Vec<u64> {
        let mut pieces: Vec<u64> = assigned
            .iter()
            .filter(|a| a.peer_id == id)
            .map(|a| a.piece)
            .collect();
        pieces.sort();
        pieces
    };
    let (first, second) = (held_by(1), held_by(2));
    assert!(
        !first.is_empty() && !second.is_empty(),
        "{first:?} {second:?}"
    );
    let old = c.output_clock.now(Instant::now());
    for a in &assigned {
        c.requested_at.insert(a.piece, old);
    }
    // Peer 1 delivers its lowest piece: everything it holds is protected, peer 2's is not.
    let timeout = c.live_recovery.request_timeout();
    c.note_peer_chunk(1, first[0], old + timeout / 2);
    let at = old + timeout;
    let mut due = c.timed_out_requests(at);
    c.leave_arriving_pieces(&mut due, at, |_| 0);
    due.sort();
    assert_eq!(due, second);

    // With a peer that can take them, the protected pieces are due too: the cross-peer retry.
    let mut due = c.timed_out_requests(at);
    c.leave_arriving_pieces(&mut due, at, |_| 64);
    due.sort();
    let mut every: Vec<u64> = assigned.iter().map(|a| a.piece).collect();
    every.sort();
    assert_eq!(due, every);
}

#[test]
fn a_peer_chunk_time_does_not_outlive_its_pool() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    c.register_active_peer(1, test_addr(), win(100, 110));
    c.note_peer_chunk(1, 100, c.output_clock.now(Instant::now()));
    assert!(c.chunk_at.iter().any(|e| e.0 == 100 && e.1 == 1));
    c.resume(test_addr(), 100, 110);
    assert!(c.chunk_at.is_empty(), "peer ids restart with each pool");
}

#[test]
fn peer_chunk_times_stay_bounded_between_sweeps() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    let now = c.output_clock.now(Instant::now());
    for piece in 0..300 {
        c.note_peer_chunk(1, piece, now);
    }
    assert_eq!(c.chunk_at.len(), 64, "the oldest are forgotten");
    assert_eq!(
        c.chunk_at.back().map(|e| e.0),
        Some(299),
        "the newest is kept"
    );
}

#[test]
fn pending_retries_spend_backup_slots_in_piece_order() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    for id in [1, 2] {
        c.register_active_peer(id, test_addr(), win(100, 110));
        c.set_peer_unchoked(id, true);
    }
    let next = c.reasm.next_needed();
    let now = c.output_clock.now(Instant::now());
    for piece in next..=next + 2 {
        assert!(c.active_peers.claim(1, piece, &mut c.scheduler));
    }
    // A previous sweep could not dispatch the middle piece. Its timer and slots are gone.
    c.active_peers.reissue(&mut c.scheduler, next + 1);
    c.active_peers.release_everywhere(next + 1);
    c.note_peer_chunk(1, next, now);
    let mut due = vec![next + 2, next];
    c.leave_arriving_pieces(&mut due, now, |_| 2);
    assert_eq!(due, vec![next]);
    let mut due = vec![next + 2, next];
    c.leave_arriving_pieces(&mut due, now, |_| 3);
    assert_eq!(due, vec![next, next + 2]);
}

#[test]
fn a_previous_holder_cannot_back_up_a_retry_after_plain_fallback() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    let piece = c.reasm.next_needed();
    for id in [1, 2] {
        c.register_active_peer(id, test_addr(), win(100, 110));
        c.set_peer_unchoked(id, true);
        assert!(c.active_peers.claim(id, piece, &mut c.scheduler));
    }
    c.active_peers.reissue(&mut c.scheduler, piece);
    c.active_peers.release_everywhere(piece);
    assert!(c.active_peers.claim(1, piece, &mut c.scheduler));
    let now = c.output_clock.now(Instant::now());
    c.note_peer_chunk(1, piece, now);
    let mut due = vec![piece];
    c.leave_arriving_pieces(&mut due, now, |_| 1);
    assert!(due.is_empty());
}

/// A restarted solo piece's next owner first sends again what the last owner sent. Those
/// chunks are new to the emptied piece but are not progress, so a pool whose solo piece is
/// handed over again and again still goes stale. A chunk past the old mark is progress.
#[test]
fn a_solo_prefix_sent_again_after_a_handover_does_not_renew_the_stale_clock() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    let piece = c.reasm.next_needed() + 1;
    let start = c.output_clock.now(Instant::now());
    for chunk in 0..2 {
        assert!(
            c.reasm
                .add_live_chunk_with_progress(piece, chunk, 1, [0; 8], b"a")
                .unwrap()
                .fresh
        );
        c.note_peer_chunk(1, piece, start);
    }
    assert_eq!(c.last_chunk, Some(start));
    for handover in 1..=3u32 {
        c.restart_solo_piece(piece);
        let at = start + Duration::from_secs(3 * u64::from(handover));
        for chunk in 0..2 {
            let outcome = c
                .reasm
                .add_live_chunk_with_progress(piece, chunk, 1, [0; 8], b"a")
                .unwrap();
            assert!(outcome.fresh, "the emptied piece takes the prefix again");
            c.note_peer_chunk(u64::from(handover) + 1, piece, at);
        }
        assert_eq!(
            c.last_chunk,
            Some(start),
            "handover {handover} replayed the prefix"
        );
    }
    let later = start + Duration::from_secs(10);
    c.reasm.add_live_chunk(piece, 2, 1, [0; 8], b"a").unwrap();
    c.note_peer_chunk(4, piece, later);
    assert_eq!(
        c.last_chunk,
        Some(later),
        "a chunk past the old mark is progress"
    );
}

#[test]
fn a_parked_solo_piece_takes_its_owners_slot_before_a_backup() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    for id in [1, 2] {
        c.register_active_peer(id, test_addr(), win(100, 110));
        c.set_peer_unchoked(id, true);
    }
    let next = c.reasm.next_needed();
    let (held, parked) = (next, next + 1);
    assert!(c.active_peers.claim(1, held, &mut c.scheduler));
    let now = c.output_clock.now(Instant::now());
    // Peer 2 owns a solo piece that is not in flight: the next assignment reissues it to
    // peer 2 before any retry is placed.
    assert!(c.solo.mark(parked));
    c.solo.assign(parked, 2, test_addr(), now);
    c.note_peer_chunk(1, held, now);
    let mut due = vec![held];
    c.leave_arriving_pieces(&mut due, now, |_| 1);
    assert!(due.is_empty(), "peer 2's one slot goes to its solo piece");
    let mut due = vec![held];
    c.leave_arriving_pieces(&mut due, now, |_| 2);
    assert_eq!(due, vec![held], "with a second slot peer 2 can back it up");
}

#[test]
fn a_due_piece_that_is_also_a_pending_retry_takes_one_backup_slot() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    for id in [1, 2] {
        c.register_active_peer(id, test_addr(), win(100, 110));
        c.set_peer_unchoked(id, true);
    }
    let next = c.reasm.next_needed();
    let (orphan, arriving) = (next, next + 1);
    for piece in [orphan, arriving] {
        assert!(c.active_peers.claim(1, piece, &mut c.scheduler));
    }
    // An earlier retry of `orphan` left peer 1, and its timer outlived the holder.
    c.active_peers.reissue(&mut c.scheduler, orphan);
    c.active_peers.release_everywhere(orphan);
    let now = c.output_clock.now(Instant::now());
    c.note_peer_chunk(1, arriving, now);
    let mut due = vec![arriving, orphan];
    c.leave_arriving_pieces(&mut due, now, |_| 2);
    assert_eq!(due, vec![orphan, arriving], "peer 2 has a slot for each");
}

#[test]
fn a_due_piece_nobody_holds_takes_no_retry_slot() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    for id in [1, 2] {
        c.register_active_peer(id, test_addr(), win(100, 110));
        c.set_peer_unchoked(id, true);
    }
    let next = c.reasm.next_needed();
    let (orphan, arriving) = (next, next + 1);
    assert!(c.active_peers.claim(1, arriving, &mut c.scheduler));
    let now = c.output_clock.now(Instant::now());
    c.note_peer_chunk(1, arriving, now);
    // `orphan` has a timer but no holder and no retry history: plain assignment places it
    // after the retries.
    let mut due = vec![arriving, orphan];
    c.leave_arriving_pieces(&mut due, now, |_| 1);
    assert_eq!(due, vec![orphan, arriving]);
}

#[test]
fn a_full_chunk_clock_list_forgets_the_entry_quiet_longest() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    let now = c.output_clock.now(Instant::now());
    for piece in 0..64 {
        c.note_peer_chunk(1, piece, now);
    }
    // Piece 0 gets another chunk, so piece 1 is now the quietest.
    c.note_peer_chunk(1, 0, now + Duration::from_millis(1));
    c.note_peer_chunk(1, 64, now + Duration::from_millis(2));
    assert_eq!(c.chunk_at.len(), 64);
    assert!(c.chunk_at.iter().any(|e| e.0 == 0), "recently renewed");
    assert!(!c.chunk_at.iter().any(|e| e.0 == 1), "quiet longest");
}

#[test]
fn a_parked_solo_piece_its_owner_can_no_longer_request_takes_no_slot() {
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, Default::default());
    let next = c.reasm.next_needed();
    let (parked, held) = (next, next + 1);
    c.register_active_peer(1, test_addr(), win(next as i64, 110));
    c.set_peer_unchoked(1, true);
    // Peer 2's window has moved past its parked piece, so the reissue cannot give it back.
    c.register_active_peer(2, test_addr(), win(held as i64, 110));
    c.set_peer_unchoked(2, true);
    assert!(c.active_peers.claim(1, held, &mut c.scheduler));
    let now = c.output_clock.now(Instant::now());
    assert!(c.solo.mark(parked));
    c.solo.assign(parked, 2, test_addr(), now);
    c.note_peer_chunk(1, held, now);
    let mut due = vec![held];
    c.leave_arriving_pieces(&mut due, now, |_| 1);
    assert_eq!(due, vec![held], "peer 2's one slot is free to back it up");
}

#[test]
fn interleaved_chunks_from_every_admitted_peer_keep_one_clock_each() {
    let config = LiveRecoveryConfig {
        max_active_upstreams: 12,
        ..LiveRecoveryConfig::default()
    };
    let (mut c, _) = Continuity::fresh(&info(), 100, 110, PREFETCH_PIECES, config);
    let start = c.output_clock.now(Instant::now());
    for round in 0..20u64 {
        for peer in 0..12u64 {
            c.note_peer_chunk(peer, 100 + peer, start + Duration::from_millis(round));
        }
    }
    assert_eq!(c.chunk_at.len(), 12, "no copies of a renewed entry");
}

#[test]
fn repeated_resync_losses_rate_limit_log_lines() {
    if std::env::var_os("OUTPACE_S6_RESYNC_CHILD").is_some() {
        let packet = |b: u8| {
            let mut p = [0u8; 188];
            p[0] = 0x47;
            p[1] = b;
            p
        };
        let (mut c, _) = Continuity::fresh(
            &info(),
            100,
            149,
            PREFETCH_PIECES,
            LiveRecoveryConfig::default(),
        );
        let initial = [packet(1), packet(2), packet(3)].concat();
        let _ = c.resync_output(&initial);
        for i in 0..1000u32 {
            let mut cycle = vec![0x00u8];
            cycle.extend_from_slice(&packet((i & 0x1f) as u8));
            cycle.extend_from_slice(&packet(((i + 1) & 0x1f) as u8));
            let _ = c.resync_output(&cycle);
        }
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .env("OUTPACE_S6_RESYNC_CHILD", "1")
        .args([
            "--exact",
            "live_session::tests::continuity::repeated_resync_losses_rate_limit_log_lines",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let count = stderr
        .lines()
        .filter(|line| line.contains("[mpegts] transport resync discarded boundary bytes"))
        .count();
    assert!(
        (1..=2).contains(&count),
        "1000 resync losses wrote {count} log lines"
    );
}
