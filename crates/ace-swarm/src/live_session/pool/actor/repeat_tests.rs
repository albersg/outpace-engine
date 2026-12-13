//! Pieces that hold only an emitter's repeat (#826) are upstream progress without output.
use super::*;
use crate::live_session::resync_tests::repeats::stream;

#[tokio::test]
async fn pieces_left_out_as_a_repeat_keep_the_pool_alive() {
    let media = stream(0..20);
    let group = media.len() / 20;
    // One piece per group of pictures: groups 0..10, then 2..6 again.
    let pieces: Vec<&[u8]> = (0..10)
        .chain(2..6)
        .map(|g| &media[g * group..(g + 1) * group])
        .collect();
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: group as u64,
        chunk_length: group as u64,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: true,
        prefetch_pieces: 0,
        skip_repeats: true,
        live_recovery: LiveRecoveryConfig::default(),
        warm_peers: WarmPeerCache::memory(),
    };
    let (mut c, _) = Continuity::fresh(&info, 0, 0, 0, seed.live_recovery);
    c.startup_deadline = None;
    c.repeats = Some(ace_media::repeat::RepeatFilter::new());
    let mut candidates = SessionCandidates::default();
    let mut peers = BTreeMap::new();
    let downloaded = Arc::new(AtomicU64::new(0));
    let (tx, mut rx) = mpsc::channel(256);
    for (index, piece) in pieces.iter().enumerate() {
        let before = c.last_progress;
        std::thread::sleep(Duration::from_millis(2));
        c.reasm
            .add_live_chunk(index as u64, 0, group as u64, [0; 8], piece)
            .unwrap();
        while c.output_demand() {
            let permit = tx.clone().reserve_owned().await;
            let end = finish_output_step(
                OutputContext {
                    continuity: &mut c,
                    candidates: &mut candidates,
                    peers: &mut peers,
                    info: &info,
                    seed: &seed,
                    downloaded: &downloaded,
                    tx: &tx,
                    adopted_inbound: None,
                },
                permit,
            );
            assert!(end.is_none());
        }
        let mut sent = 0;
        while let Ok(output) = rx.try_recv() {
            sent += output.bytes.len();
        }
        // Alignment keeps one packet of lookahead, so piece 10 still sends the last one.
        assert_eq!(sent > 188, index < 10, "piece {index} sent {sent} bytes");
        assert!(
            c.last_progress.duration_since(before) >= Duration::from_millis(2),
            "piece {index} was not progress"
        );
    }
}
