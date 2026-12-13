use super::*;
use crate::provider::{SourceStats, StreamProvider, TsSource};
use crate::testprovider::TestProvider;
use async_trait::async_trait;
use tokio::sync::Notify;

fn no_peers() -> ProviderStartFailure {
    ProviderStartFailure::new(
        StartFailureKind::Discovery,
        ProviderError::NoPeers("synthetic discovery diagnostic".into()),
    )
}

#[test]
fn a_failed_open_is_recorded_only_when_no_stop_or_cancel_fenced_it() {
    use crate::start_status::{AttemptStatus, StartAttempts};
    let key: StreamKey = ("net".into(), "chan".into());
    for (fenced, cancelled, recorded) in [
        (false, false, true),
        (true, false, false),
        (false, true, false),
    ] {
        let attempts: Arc<StartAttempts> = Arc::default();
        let lifecycle = Arc::new(StdMutex::new(HlsLifecycleState::default()));
        let transition = HlsTransition::begin(lifecycle.clone(), key.clone());
        // Another generation's stop fence must not suppress this one.
        lifecycle
            .lock()
            .unwrap()
            .cancelled
            .insert((key.clone(), transition.generation + 1));
        if fenced {
            lifecycle
                .lock()
                .unwrap()
                .cancelled
                .insert((key.clone(), transition.generation));
        }
        let (_cancel_tx, cancel) = watch::channel(cancelled);
        transition.settle_failed_open(attempts.begin(key.clone()), &no_peers(), &cancel);
        let status = attempts.status(&key);
        assert_eq!(
            matches!(status, Some(AttemptStatus::Failed(_))),
            recorded,
            "fenced={fenced} cancelled={cancelled}: {status:?}"
        );
        if !recorded {
            assert!(status.is_none(), "{status:?}");
        }
    }
}

struct IdleSource;

#[async_trait]
impl TsSource for IdleSource {
    async fn next(&mut self) -> Option<bytes::Bytes> {
        std::future::pending().await
    }

    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

struct BlockingProvider {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl StreamProvider for BlockingProvider {
    fn network(&self) -> &'static str {
        "blocking"
    }

    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        if id.starts_with("fast") {
            return Ok(Box::new(IdleSource));
        }
        self.started.notify_one();
        self.release.notified().await;
        Ok(Box::new(IdleSource))
    }
}

fn blocking_manager() -> (Arc<StreamManager>, Arc<Notify>, Arc<Notify>) {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(BlockingProvider {
        started: started.clone(),
        release: release.clone(),
    }));
    (StreamManager::new(registry), started, release)
}

fn registry() -> ProviderRegistry {
    let mut r = ProviderRegistry::new();
    r.register(Arc::new(TestProvider { chunks: 1000 }));
    r
}

struct FeedSource {
    rx: tokio::sync::mpsc::UnboundedReceiver<(bool, bytes::Bytes)>,
    discontinuity: bool,
}

#[async_trait]
impl TsSource for FeedSource {
    async fn next(&mut self) -> Option<bytes::Bytes> {
        let (discontinuity, bytes) = self.rx.recv().await?;
        self.discontinuity = discontinuity;
        Some(bytes)
    }
    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity)
    }
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

struct FeedProvider(StdMutex<Option<tokio::sync::mpsc::UnboundedReceiver<(bool, bytes::Bytes)>>>);

#[async_trait]
impl StreamProvider for FeedProvider {
    fn network(&self) -> &'static str {
        "normalization-test"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Ok(Box::new(FeedSource {
            rx: self.0.lock().unwrap().take().expect("one source open"),
            discontinuity: false,
        }))
    }
}

fn task4_input(video_only: bool) -> Vec<u8> {
    let fixture = crate::hls_audio::process::test_fixtures::transport_prefix();
    let mut input = fixture[..2 * 188].to_vec();
    if video_only {
        let mut pmt = vec![
            0x02, 0xb0, 0x00, 0x00, 0x09, 0xc1, 0, 0, 0xe1, 0x00, 0xf0, 0, 0x1b, 0xe1, 0x00, 0xf0,
            0,
        ];
        let section_length = pmt.len() - 3 + 4;
        pmt[1] = 0xb0 | ((section_length >> 8) as u8 & 0x0f);
        pmt[2] = section_length as u8;
        let crc = ace_media::mpegts::mpeg_crc32(&pmt);
        pmt.extend_from_slice(&crc.to_be_bytes());
        input[188..376].copy_from_slice(&crate::hls_audio::process::test_fixtures::psi_packet(
            4096, 2, &pmt,
        ));
    }
    input.extend_from_slice(&crate::hls_audio::process::test_fixtures::video_access_packet(256));
    for pcr in [0, 108_000] {
        input.extend_from_slice(&crate::hls_audio::process::test_fixtures::pcr_packet(
            256, pcr,
        ));
    }
    input
}

fn task4_mpeg_audio_input() -> Vec<u8> {
    let mut input = crate::hls_audio::process::test_fixtures::transport_prefix();
    let section =
        crate::hls_audio::process::test_fixtures::pmt_section(9, 256, 256, 0x1b, 257, 0x03);
    input[188..376].copy_from_slice(&crate::hls_audio::process::test_fixtures::psi_packet(
        4096, 2, &section,
    ));
    input.truncate(2 * 188);
    for packet in crate::hls_audio::process::test_fixtures::mpeg_layer2_audio_packets(257) {
        input.extend_from_slice(&packet);
    }
    input.extend_from_slice(&crate::hls_audio::process::test_fixtures::video_access_packet(256));
    for pcr in [0, 108_000, 216_000] {
        input.extend_from_slice(&crate::hls_audio::process::test_fixtures::pcr_packet(
            256, pcr,
        ));
    }
    input
}

#[tokio::test]
async fn live_audio_terminal_failure_is_inherited_by_native_hls() {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
    let manager = StreamManager::with_audio_config(
        providers,
        8,
        HlsConfig::default(),
        None,
        Some(crate::hls_audio::PreparedNormalizer {
            executable: "/not/an/executable".into(),
        }),
        1,
    );
    let media = manager
        .get_or_start_hls("normalization-test", "failure")
        .await
        .unwrap();
    tx.send((false, vec![0xff; 188].into())).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        media.wait_available(Duration::from_secs(1)),
    )
    .await;
    manager.shutdown().await;
    assert_eq!(
        result,
        Ok(crate::hls::HlsStatus::Failed(
            crate::hls::HlsFailure::Unsupported
        ))
    );
}

#[tokio::test]
async fn live_audio_normalization_shares_one_source_for_ts_and_hls_in_both_creation_orders() {
    for hls_first in [false, true] {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut providers = ProviderRegistry::new();
        providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
        let hls = HlsConfig {
            segment_packets: 128,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        };
        let manager = StreamManager::with_audio_config(
            providers,
            32,
            hls,
            None,
            Some(crate::hls_audio::PreparedNormalizer {
                executable: "/not/an/executable".into(),
            }),
            1,
        );
        let media = if hls_first {
            Some(
                manager
                    .get_or_start_hls("normalization-test", "shared")
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let (session, mut subscriber) = manager
            .get_or_subscribe("normalization-test", "shared")
            .await
            .unwrap();
        let media = match media {
            Some(media) => media,
            None => manager
                .get_or_start_hls("normalization-test", "shared")
                .await
                .unwrap(),
        };
        assert!(
            session.playback_state().is_some(),
            "both creation paths must decorate"
        );
        tx.send((false, task4_input(false).into())).unwrap();
        let delivered = tokio::time::timeout(Duration::from_secs(2), subscriber.rx.recv()).await;
        let ready = tokio::time::timeout(
            Duration::from_secs(2),
            media.wait_available(Duration::from_secs(2)),
        )
        .await;
        let occupied = manager.admission_status().0;
        let session_count = manager.sessions.lock().await.len();
        manager.shutdown().await;
        assert!(matches!(
            delivered,
            Ok(Ok(crate::session::StreamEvent::NormalizedData {
                generation: 1,
                ..
            }))
        ));
        assert_eq!(ready, Ok(crate::hls::HlsStatus::Ready));
        assert_eq!(occupied, 1);
        assert_eq!(session_count, 1);
        assert_eq!(manager.admission_status().0, 0);
    }
}

#[tokio::test]
async fn shared_audio_both_options_resume_hls_after_one_fresh_segment() {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
    let prepared = crate::hls_audio::PreparedNormalizer {
        executable: "/missing-unused-normalizer".into(),
    };
    let manager = StreamManager::with_audio_config(
        providers,
        32,
        HlsConfig {
            segment_packets: 128,
            startup_segments: 2,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        Some(prepared.clone()),
        Some(prepared),
        1,
    );
    let media = manager
        .get_or_start_hls("normalization-test", "recovery")
        .await
        .unwrap();
    let mut initial = task4_input(true);
    initial.extend_from_slice(&crate::hls_audio::process::test_fixtures::pcr_packet(
        256, 216_000,
    ));
    tx.send((false, initial.into())).unwrap();
    let first = media.wait_available(Duration::from_secs(2)).await;
    let old = media.segment(0);
    tx.send((true, task4_input(true).into())).unwrap();
    let progress = tokio::time::timeout(Duration::from_secs(2), async {
        while media.segment(2).is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let playlist = media.playlist_snapshot("/synthetic/seg", false);
    let retained = media.segment(0);
    manager.shutdown().await;
    assert_eq!(first, crate::hls::HlsStatus::Ready);
    assert!(old.is_some());
    assert_eq!(progress, Ok(()));
    let playlist = playlist.unwrap();
    assert!(playlist.contains("#EXT-X-DISCONTINUITY\n"));
    assert!(playlist.ends_with("/synthetic/seg/2.ts\n"));
    assert_eq!(retained, old);
    assert_eq!(manager.admission_status().0, 0);
}

#[tokio::test]
async fn hls_audio_native_aac_and_video_only_skip_child_even_with_invalid_prepared_path() {
    let _serial = crate::hls_audio::process::test_support::process_test_lock().await;
    for (id, video_only) in [("native-aac", false), ("video-only", true)] {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut providers = ProviderRegistry::new();
        providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
        let hls = HlsConfig {
            segment_packets: 128,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 1,
            startup_timeout_ms: 5000,
        };
        let manager = StreamManager::with_normalizer(
            providers,
            32,
            hls,
            Some(crate::hls_audio::PreparedNormalizer {
                executable: std::path::PathBuf::from("__missing_task4_ffmpeg_binary__"),
            }),
        );
        let media = manager
            .get_or_start_hls("normalization-test", id)
            .await
            .unwrap();
        tx.send((false, bytes::Bytes::from(task4_input(video_only))))
            .unwrap();
        let status = tokio::time::timeout(
            Duration::from_secs(4),
            media.wait_available(Duration::from_secs(4)),
        )
        .await
        .expect("native source should become ready without invoking FFmpeg");
        assert_eq!(status, crate::hls::HlsStatus::Ready, "case {id}");
        let completed = media.segment(0).expect("completed native segment");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(4), async {
            while !media
                .playlist_with_segment_prefix("/segments")
                .contains("#EXT-X-ENDLIST")
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("source EOF must close, not stop, the native HLS playlist");
        assert_eq!(media.status(), crate::hls::HlsStatus::Ready, "case {id}");
        assert_eq!(media.segment(0).as_deref(), Some(completed.as_ref()));
        manager.shutdown().await;
        assert_eq!(media.status(), crate::hls::HlsStatus::Stopped, "case {id}");
    }
}

#[tokio::test]
async fn hls_audio_manager_source_recovery_retains_old_segment_and_emits_one_new_boundary() {
    let _serial = crate::hls_audio::process::test_support::process_test_lock().await;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
    let manager = StreamManager::with_normalizer(
        providers,
        32,
        HlsConfig {
            segment_packets: 128,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 1,
            startup_timeout_ms: 5000,
        },
        Some(crate::hls_audio::PreparedNormalizer {
            executable: std::path::PathBuf::from("__missing_task4_ffmpeg_binary__"),
        }),
    );
    let media = manager
        .get_or_start_hls("normalization-test", "recovering")
        .await
        .unwrap();
    tx.send((false, bytes::Bytes::from(task4_input(false))))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(4),
            media.wait_available(Duration::from_secs(4))
        )
        .await
        .unwrap(),
        crate::hls::HlsStatus::Ready,
        "first native segment is available",
    );
    let old = media.segment(0).expect("segment retained before recovery");

    let mut marker = [0xff; 188];
    marker[..6].copy_from_slice(&[0x47, 0x40, 0x11, 0x30, 1, 0x80]);
    tx.send((true, bytes::Bytes::copy_from_slice(&marker)))
        .unwrap(); // paired marker on filtered SDT PID before opening
    tokio::time::timeout(Duration::from_secs(2), async {
        while media.status() != crate::hls::HlsStatus::Recovering {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("source discontinuity reaches the worker before resumed packets");
    tx.send((false, bytes::Bytes::from(task4_input(false))))
        .unwrap();

    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(4),
            media.wait_available(Duration::from_secs(4))
        )
        .await
        .unwrap(),
        crate::hls::HlsStatus::Ready,
        "recovered generation becomes ready",
    );
    assert_eq!(
        media.segment(0).as_deref(),
        Some(old.as_ref()),
        "old retained sequence remains byte-identical"
    );
    let new = media.segment(1).expect("new generation segment");
    assert_eq!(
        ace_media::mpegts::ts_pid(&new[..188]),
        0,
        "new segment starts with fresh PAT"
    );
    assert_eq!(
        ace_media::mpegts::ts_pid(&new[188..376]),
        4096,
        "new segment follows with fresh PMT"
    );
    let playlist = media.playlist_with_segment_prefix("/segments");
    assert_eq!(playlist.matches("#EXT-X-DISCONTINUITY\n").count(), 1);
    manager.shutdown().await;
}

#[tokio::test]
async fn hls_audio_enabled_worker_ignores_version_repeat_then_recovers_semantic_layout_change() {
    let _serial = crate::hls_audio::process::test_support::process_test_lock().await;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
    let manager = StreamManager::with_normalizer(
        providers,
        32,
        HlsConfig {
            segment_packets: 128,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 1,
            startup_timeout_ms: 5000,
        },
        Some(crate::hls_audio::PreparedNormalizer {
            executable: std::path::PathBuf::from("__missing_task4_ffmpeg_binary__"),
        }),
    );
    let media = manager
        .get_or_start_hls("normalization-test", "layout-worker")
        .await
        .unwrap();
    tx.send((false, bytes::Bytes::from(task4_input(false))))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(3),
            media.wait_available(Duration::from_secs(3))
        )
        .await
        .unwrap(),
        crate::hls::HlsStatus::Ready,
    );

    let mut version_repeat = task4_input(false);
    version_repeat[10] = 0xc3; // PAT version 1; selected program unchanged.
    let pat_packet: &mut [u8; 188] = (&mut version_repeat[..188]).try_into().unwrap();
    crate::hls_audio::process::test_fixtures::set_psi_crc(pat_packet);
    version_repeat[188 + 10] = 0xc3; // PMT version 1; selected streams unchanged.
    let pmt_packet: &mut [u8; 188] = (&mut version_repeat[188..376]).try_into().unwrap();
    crate::hls_audio::process::test_fixtures::set_psi_crc(pmt_packet);
    let before_repeat = media.playlist_with_segment_prefix("/segments");
    let before_discontinuities = before_repeat.matches("#EXT-X-DISCONTINUITY\n").count();
    tx.send((false, bytes::Bytes::from(version_repeat)))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        media.status(),
        crate::hls::HlsStatus::Ready,
        "version-only PAT repeat must not invalidate the active worker generation"
    );
    let after_repeat = media.playlist_with_segment_prefix("/segments");
    assert_eq!(
        after_repeat.matches("#EXT-X-DISCONTINUITY\n").count(),
        before_discontinuities,
        "version-only PAT/PMT updates do not create a media boundary"
    );

    let mut semantic_change = crate::hls_audio::process::test_fixtures::transport_prefix();
    let changed_pmt =
        crate::hls_audio::process::test_fixtures::pmt_section(9, 256, 256, 0x1b, 258, 0x0f);
    semantic_change[188..376].copy_from_slice(
        &crate::hls_audio::process::test_fixtures::psi_packet(4096, 2, &changed_pmt),
    );
    tx.send((false, bytes::Bytes::from(semantic_change)))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while media.status() != crate::hls::HlsStatus::Recovering {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("semantic selected-audio PID change invalidates the active generation");
    assert_eq!(media.status(), crate::hls::HlsStatus::Recovering);
    manager.shutdown().await;
}

#[tokio::test]
async fn hls_audio_post_opening_filtered_pid_marker_is_independent_after_paired_source_recovery() {
    let _serial = crate::hls_audio::process::test_support::process_test_lock().await;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
    let manager = StreamManager::with_normalizer(
        providers,
        32,
        HlsConfig {
            segment_packets: 128,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 1,
            startup_timeout_ms: 5000,
        },
        Some(crate::hls_audio::PreparedNormalizer {
            executable: std::path::PathBuf::from("__missing_task4_ffmpeg_binary__"),
        }),
    );
    let media = manager
        .get_or_start_hls("normalization-test", "post-opening-marker")
        .await
        .unwrap();
    tx.send((false, bytes::Bytes::from(task4_input(false))))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(3),
            media.wait_available(Duration::from_secs(3))
        )
        .await
        .unwrap(),
        crate::hls::HlsStatus::Ready,
    );
    let old = media.segment(0).expect("first generation segment");

    let marker = filtered_sdt_discontinuity_packet();
    tx.send((true, bytes::Bytes::copy_from_slice(&marker)))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while media.status() != crate::hls::HlsStatus::Recovering {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("paired source event begins one replacement generation");
    tx.send((false, bytes::Bytes::from(task4_input(false))))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(3),
            media.wait_available(Duration::from_secs(3))
        )
        .await
        .unwrap(),
        crate::hls::HlsStatus::Ready,
    );
    assert_eq!(media.segment(0).as_deref(), Some(old.as_ref()));

    // The paired marker token is consumed at the accepted opening point.
    // A later marker on filtered SDT PID 0x11 must independently invalidate.
    let marker = filtered_sdt_discontinuity_packet();
    tx.send((false, bytes::Bytes::copy_from_slice(&marker)))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while media.status() != crate::hls::HlsStatus::Recovering {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("post-opening filtered-PID marker is independent");
    tx.send((false, bytes::Bytes::from(task4_input(false))))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(3),
            media.wait_available(Duration::from_secs(3))
        )
        .await
        .unwrap(),
        crate::hls::HlsStatus::Ready,
    );
    assert_eq!(media.segment(0).as_deref(), Some(old.as_ref()));
    assert!(
        media.segment(2).is_some(),
        "independent post-opening recovery publishes a third generation segment"
    );
    assert_eq!(
        media
            .playlist_with_segment_prefix("/segments")
            .matches("#EXT-X-DISCONTINUITY\n")
            .count(),
        2
    );
    manager.shutdown().await;
}

fn filtered_sdt_discontinuity_packet() -> [u8; 188] {
    let mut marker = [0xff; 188];
    marker[..6].copy_from_slice(&[0x47, 0x40, 0x11, 0x30, 1, 0x80]);
    marker
}

#[tokio::test]
async fn hls_audio_transform_recovery_limit_fences_before_fourth_child_reap() {
    let _serial = crate::hls_audio::process::test_support::process_test_lock().await;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
    let (prepared, counters) = crate::hls_audio::process::test_support::fake_prepared_child(
        crate::hls_audio::process::test_support::ChildMode::ReadyThenStall,
    );
    let manager = StreamManager::with_normalizer(
        providers,
        32,
        HlsConfig {
            segment_packets: 128,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 1,
            startup_timeout_ms: 5000,
        },
        Some(prepared),
    );
    let media = manager
        .get_or_start_hls("normalization-test", "live-transform-recovery-limit")
        .await
        .unwrap();
    let input = bytes::Bytes::from(task4_mpeg_audio_input());
    tx.send((false, input.clone())).unwrap();
    let wait_ready = || async {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if media.status() == crate::hls::HlsStatus::Ready {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("fake transform generation becomes Ready");
    };
    wait_ready().await;
    assert_eq!(counters.snapshot().children_started, 1);

    for generation_child in 2..=4 {
        tx.send((true, bytes::Bytes::new())).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while counters.snapshot().children_reaped < generation_child - 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("previous transform child is reaped before replacement");
        assert_eq!(counters.snapshot().children_started, generation_child - 1);
        tx.send((false, input.clone())).unwrap();
        wait_ready().await;
        assert_eq!(counters.snapshot().children_started, generation_child);
    }

    // This is the fourth invalidation (the initial generation is not counted).
    // The fourth child is held in ReadyThenStall while Failed must publish before
    // its cancellation/reap completes.
    tx.send((true, bytes::Bytes::new())).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let snapshot = counters.snapshot();
            if media.status()
                == crate::hls::HlsStatus::Failed(crate::hls::HlsFailure::RecoveryLimit)
                && snapshot.children_started == 4
                && snapshot.children_reaped == 3
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("fourth recovery fences Ready media before old child reap");
    manager.shutdown().await;
    let snapshot = counters.snapshot();
    assert_eq!(snapshot.children_started, 4);
    assert_eq!(snapshot.children_reaped, 4);
    assert_eq!(snapshot.pumps_started, snapshot.pumps_joined);
    assert_eq!(snapshot.active_tasks, 0);
}

#[tokio::test]
async fn hls_audio_manager_terminal_transform_failure_is_not_restarted_by_retry() {
    let _serial = crate::hls_audio::process::test_support::process_test_lock().await;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(FeedProvider(StdMutex::new(Some(rx)))));
    let manager = StreamManager::with_normalizer(
        providers,
        32,
        HlsConfig {
            startup_timeout_ms: 5000,
            ..HlsConfig::default()
        },
        Some(crate::hls_audio::PreparedNormalizer {
            executable: std::path::PathBuf::from("__missing_task4_ffmpeg_binary__"),
        }),
    );
    let media = manager
        .get_or_start_hls("normalization-test", "transform")
        .await
        .unwrap();
    tx.send((false, bytes::Bytes::from(task4_mpeg_audio_input())))
        .unwrap();
    let status = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let status = media.status();
            if matches!(status, crate::hls::HlsStatus::Failed(_)) {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("invalid transform executable should fail terminally");
    assert!(matches!(status, crate::hls::HlsStatus::Failed(_)));
    let retry = manager
        .get_or_start_hls("normalization-test", "transform")
        .await
        .unwrap();
    assert!(
        Arc::ptr_eq(&media, &retry),
        "retry shares the terminal manager entry"
    );
    assert_eq!(
        retry.status(),
        status,
        "an HTTP-style retry cannot restart a failed worker"
    );
    manager.shutdown().await;
}

async fn manager_with_blocking_worker_for_test() -> (Arc<StreamManager>, Arc<Notify>, Arc<Notify>) {
    let manager = StreamManager::new(registry());
    manager
        .get_or_start_hls("test", "slow-cleanup")
        .await
        .unwrap();
    let cleanup_started = Arc::new(Notify::new());
    let release_cleanup = Arc::new(Notify::new());
    let started = cleanup_started.clone();
    let release = release_cleanup.clone();
    let control = manager.cleanup.spawn(move |mut cancel| async move {
        while cancel.changed().await.is_ok() && !*cancel.borrow() {}
        started.notify_one();
        release.notified().await;
    });
    let media = manager.get_hls("test", "slow-cleanup").await.unwrap();
    let old = manager.packagers.lock().await.insert(
        ("test".into(), "slow-cleanup".into()),
        HlsEntry { media, control },
    );
    drop(old);
    (manager, cleanup_started, release_cleanup)
}

#[test]
fn with_buffer_sets_the_fanout_depth() {
    let reg = ProviderRegistry::new();
    let mgr = StreamManager::with_buffer(reg, 4);
    assert_eq!(mgr.buffer(), 4);
}

#[test]
fn with_config_sets_buffer_and_hls_config() {
    let reg = ProviderRegistry::new();
    let hls = HlsConfig {
        segment_packets: 64,
        window_segments: 4,
        segment_duration_ms: 1500,
        ..HlsConfig::default()
    };
    let mgr = StreamManager::with_config(reg, 8, hls);

    assert_eq!(mgr.buffer(), 8);
    assert_eq!(mgr.hls_config(), hls);
    assert_eq!(
        mgr.hls_startup_timeout(),
        Duration::from_millis(hls.startup_timeout_ms)
    );
}

#[test]
fn defaulting_constructors_share_buffer_hls_history_and_admission_defaults() {
    let history = crate::config::HlsHistoryConfig::default();
    let defaults = [
        StreamManager::new(ProviderRegistry::new()),
        StreamManager::with_session_limit(ProviderRegistry::new(), 0),
    ];
    for mgr in defaults {
        assert_eq!(mgr.buffer(), 256);
        assert_eq!(mgr.hls_config(), HlsConfig::default());
        assert_eq!(mgr.history_context().0.borrow().hls_history, history);
        assert_eq!(mgr.admission_status(), (0, None));
        assert!(mgr.session_policy().normalizer().is_none());
        assert_eq!(mgr.grace, Duration::from_secs(30));
    }

    let limited = StreamManager::with_session_limit(ProviderRegistry::new(), 3);
    assert_eq!(limited.buffer(), 256);
    assert_eq!(limited.hls_config(), HlsConfig::default());
    assert_eq!(limited.admission_status(), (0, Some(3)));

    let hls = HlsConfig {
        segment_packets: 64,
        ..HlsConfig::default()
    };
    let history = crate::config::HlsHistoryConfig {
        max_seconds: 60,
        ..history
    };
    let with_history =
        StreamManager::with_history_config(ProviderRegistry::new(), 12, hls, history);
    assert_eq!(with_history.buffer(), 12);
    assert_eq!(with_history.hls_config(), hls);
    assert_eq!(
        with_history.history_context().0.borrow().hls_history,
        history
    );
    assert_eq!(with_history.admission_status(), (0, None));
}

#[test]
fn audio_constructors_carry_each_normalizer_into_the_session_policy() {
    let prepared = |path: &str| crate::hls_audio::PreparedNormalizer {
        executable: path.into(),
    };
    let executable =
        |n: &Option<crate::hls_audio::PreparedNormalizer>| n.as_ref().map(|n| n.executable.clone());

    let hls_only = StreamManager::with_admission_config(
        ProviderRegistry::new(),
        16,
        HlsConfig::default(),
        Some(prepared("/hls-only")),
        2,
    );
    let policy = hls_only.session_policy();
    assert_eq!(
        executable(&policy.hls_normalizer),
        Some(std::path::PathBuf::from("/hls-only"))
    );
    assert!(policy.live_normalizer.is_none());
    assert_eq!(hls_only.admission_status(), (0, Some(2)));

    // Both are kept: shared TS conversion supersedes HLS-only conversion per session (a
    // converted session's packagers never convert again), so a session started before the
    // live conversion was turned on still gets HLS-only conversion.
    let both = StreamManager::with_audio_config(
        ProviderRegistry::new(),
        16,
        HlsConfig::default(),
        Some(prepared("/hls-only")),
        Some(prepared("/live")),
        0,
    );
    let policy = both.session_policy();
    assert_eq!(
        executable(&policy.live_normalizer),
        Some(std::path::PathBuf::from("/live"))
    );
    assert!(policy.hls_normalizer.is_some());

    let both_with_history = StreamManager::with_history_and_audio_config(
        ProviderRegistry::new(),
        16,
        HlsConfig::default(),
        crate::config::HlsHistoryConfig::default(),
        Some(prepared("/hls-only")),
        Some(prepared("/live")),
        5,
    );
    assert_eq!(
        executable(&both_with_history.session_policy().live_normalizer),
        Some(std::path::PathBuf::from("/live"))
    );
    assert_eq!(both_with_history.admission_status(), (0, Some(5)));
}

/// A published session policy reaches the next session and packager; running ones keep the
/// snapshot they started with (`PATCH /properties` on `stream.*`, #792).
#[tokio::test]
async fn published_session_policy_reaches_only_new_sessions_and_packagers() {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(BlockingProvider {
        started: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    }));
    let before = HlsConfig {
        startup_timeout_ms: 45_000,
        ..HlsConfig::default()
    };
    let (tx, rx) = tokio::sync::watch::channel(Arc::new(crate::session_policy::SessionPolicy {
        session_buffer: 8,
        hls: before,
        ..Default::default()
    }));
    let manager = StreamManager::with_session_policy(registry, rx, 0);
    let old = manager.get_or_start_hls("blocking", "fast").await.unwrap();
    let (old_session, _old_sub) = manager.get_or_subscribe("blocking", "fast").await.unwrap();
    assert!(old_session.playback_state().is_none());
    assert_eq!(old.startup_timeout(), Duration::from_millis(45_000));

    let after = HlsConfig {
        startup_timeout_ms: 30_000,
        ..HlsConfig::default()
    };
    tx.send_replace(Arc::new(crate::session_policy::SessionPolicy {
        session_buffer: 16,
        hls: after,
        live_normalizer: Some(crate::hls_audio::PreparedNormalizer {
            executable: "/missing-unused-normalizer".into(),
        }),
        ..Default::default()
    }));
    assert_eq!(manager.buffer(), 16);
    assert_eq!(manager.hls_startup_timeout(), Duration::from_millis(30_000));

    // The running session and its packager are untouched.
    let (same, _same_sub) = manager.get_or_subscribe("blocking", "fast").await.unwrap();
    assert!(Arc::ptr_eq(&same, &old_session));
    assert!(same.playback_state().is_none());
    let same_media = manager.get_or_start_hls("blocking", "fast").await.unwrap();
    assert!(Arc::ptr_eq(&same_media, &old));
    assert_eq!(same_media.startup_timeout(), Duration::from_millis(45_000));

    // A new session converts its audio, and its packager uses the new geometry.
    let (new_session, _new_sub) = manager
        .get_or_subscribe("blocking", "fast-2")
        .await
        .unwrap();
    assert!(new_session.playback_state().is_some());
    let new_media = manager
        .get_or_start_hls("blocking", "fast-2")
        .await
        .unwrap();
    assert_eq!(new_media.startup_timeout(), Duration::from_millis(30_000));
    assert!(
        !new_media.audio_converted(),
        "a converted session is not converted again"
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn admission_pending_refuses_until_canceled_open_finishes() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(BlockingProvider {
        started: started.clone(),
        release: release.clone(),
    }));
    let m = StreamManager::with_session_limit(registry, 1);
    let pending = tokio::spawn({
        let m = m.clone();
        async move { m.get_or_start("blocking", "slow").await }
    });
    started.notified().await;
    assert!(
        m.get_or_start("blocking", "fast").await.is_err(),
        "a pending provider open must occupy the sole slot"
    );
    pending.abort();
    let _ = pending.await;
    assert_eq!(m.admission_status().0, 1);
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), async {
        while m.admission_status().0 != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(m.get_or_start("blocking", "fast").await.is_ok());
    m.shutdown().await;
}

#[tokio::test]
async fn same_key_returns_same_session() {
    let m = StreamManager::new(registry());
    let s1 = m.get_or_start("test", "abc").await.unwrap();
    let s2 = m.get_or_start("test", "abc").await.unwrap();
    assert!(Arc::ptr_eq(&s1, &s2));
    let s3 = m.get_or_start("test", "different").await.unwrap();
    assert!(!Arc::ptr_eq(&s1, &s3));
}

#[tokio::test]
async fn support_pins_preserve_zero_viewer_source_and_share_admission() {
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(BlockingProvider {
        started: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    }));
    let manager =
        StreamManager::with_admission_config(providers, 16, HlsConfig::default(), None, 1);
    let first = manager.acquire_support("blocking", "fast").await.unwrap();
    let second = manager.acquire_support("blocking", "fast").await.unwrap();
    assert_eq!(first.session().subscriber_count(), 0);
    assert!(Arc::ptr_eq(first.session(), second.session()));
    let viewer = manager.get_or_start("blocking", "fast").await.unwrap();
    assert!(Arc::ptr_eq(first.session(), &viewer));
    assert_eq!(manager.admission_status().0, 1);
    drop(viewer);
    manager
        .reap_idle_at(Instant::now() + Duration::from_secs(60))
        .await;
    let retained = manager.get("blocking", "fast").await;
    drop(first);
    drop(second);
    assert!(manager.shutdown().await);
    assert!(
        retained.is_some(),
        "headless pins must survive idle reaping without fake viewers"
    );
    assert_eq!(manager.admission_status().0, 0);
}

fn idle_support_manager() -> Arc<StreamManager> {
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(BlockingProvider {
        started: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    }));
    StreamManager::with_admission_config(providers, 16, HlsConfig::default(), None, 1)
}

#[tokio::test]
async fn support_release_cannot_retire_a_successful_viewer_handoff() {
    let manager = idle_support_manager();
    let pin = manager.acquire_support("blocking", "fast").await.unwrap();
    let (session, mut viewer) = manager.get_or_subscribe("blocking", "fast").await.unwrap();
    assert_eq!(session.subscriber_count(), 1);
    // The successful acquisition has reached the caller, but response construction
    // has not built its response yet. Subscription ownership crosses this gap.
    let retired = manager
        .release_support("blocking", "fast", pin)
        .await
        .unwrap();
    let eof = matches!(
        viewer.rx.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Closed)
    );
    let held = manager.admission_status().0;
    drop(viewer);
    assert!(manager.shutdown().await);
    assert!(
        !retired && !eof && held == 1,
        "viewer handoff lost source: retired={retired} eof={eof} held={held}"
    );
}

#[tokio::test]
async fn queued_viewer_handoff_owns_subscription_until_delivery_or_abandonment() {
    let manager = idle_support_manager();
    let pin = manager.acquire_support("blocking", "fast").await.unwrap();
    let session = pin.session().clone();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let acquired = manager.get_or_subscribe("blocking", "fast").await.unwrap();
    assert!(sender.send(acquired).is_ok());
    let retired = manager
        .release_support("blocking", "fast", pin)
        .await
        .unwrap();
    manager
        .reap_idle_at(Instant::now() + Duration::from_secs(60))
        .await;
    let queued_count = session.subscriber_count();
    let queued_capacity = manager.admission_status().0;
    drop(receiver);
    let abandoned_count = session.subscriber_count();
    manager
        .reap_idle_at(Instant::now() + Duration::from_secs(60))
        .await;
    assert!(manager.shutdown().await);
    assert!(!retired);
    assert_eq!(queued_count, 1);
    assert_eq!(queued_capacity, 1);
    assert_eq!(abandoned_count, 0);
    assert_eq!(manager.admission_status().0, 0);
}

#[tokio::test]
async fn support_last_release_joins_source_with_retained_media_handle() {
    let manager = idle_support_manager();
    let first = manager.acquire_support("blocking", "fast").await.unwrap();
    let second = manager.acquire_support("blocking", "fast").await.unwrap();
    let retained = first.session().clone();
    assert!(!manager
        .release_support("blocking", "fast", first)
        .await
        .unwrap());
    assert_eq!(manager.admission_status().0, 1);
    let retired = manager
        .release_support("blocking", "fast", second)
        .await
        .unwrap();
    let absent = manager.get("blocking", "fast").await.is_none();
    let released = manager.admission_status().0 == 0;
    assert!(manager.shutdown().await);
    assert!(
        retired && absent && released,
        "last support owner must join actual source before returning"
    );
    assert!(matches!(
        retained.raw_receiver().recv().await,
        Err(tokio::sync::broadcast::error::RecvError::Closed)
    ));
}

#[tokio::test]
async fn support_release_preserves_actual_viewer() {
    let manager = idle_support_manager();
    let pin = manager.acquire_support("blocking", "fast").await.unwrap();
    let viewer = pin.session().subscribe();
    assert!(!manager
        .release_support("blocking", "fast", pin)
        .await
        .unwrap());
    assert!(manager.get("blocking", "fast").await.is_some());
    assert_eq!(manager.admission_status().0, 1);
    drop(viewer);
    manager.reap_idle_at(Instant::now()).await;
    assert_eq!(manager.admission_status().0, 0);
    assert!(manager.shutdown().await);
}

#[tokio::test]
async fn support_release_preserves_recent_native_hls_demand() {
    let manager = idle_support_manager();
    let pin = manager.acquire_support("blocking", "fast").await.unwrap();
    let media = manager.get_or_start_hls("blocking", "fast").await.unwrap();
    assert!(!manager
        .release_support("blocking", "fast", pin)
        .await
        .unwrap());
    assert!(manager.get("blocking", "fast").await.is_some());
    assert_eq!(manager.admission_status().0, 1);
    manager
        .reap_idle_at(Instant::now() + Duration::from_secs(60))
        .await;
    assert_eq!(manager.admission_status().0, 0);
    assert!(manager.shutdown().await);
    drop(media);
}

#[tokio::test]
async fn support_old_generation_release_cannot_retire_replacement() {
    let manager = idle_support_manager();
    let old = manager.acquire_support("blocking", "fast").await.unwrap();
    assert!(manager.stop("blocking", "fast").await);
    let replacement = manager.acquire_support("blocking", "fast").await.unwrap();
    assert!(!Arc::ptr_eq(old.session(), replacement.session()));
    assert!(!manager
        .release_support("blocking", "fast", old)
        .await
        .unwrap());
    manager.reap_idle_at(Instant::now()).await;
    assert!(Arc::ptr_eq(
        &manager.get("blocking", "fast").await.unwrap(),
        replacement.session()
    ));
    let retired = manager
        .release_support("blocking", "fast", replacement)
        .await
        .unwrap();
    assert!(manager.shutdown().await);
    assert!(retired);
}

#[tokio::test]
async fn concurrent_first_requests_start_the_session_once() {
    // A provider that counts how many times `open` is called.
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingProvider(Arc<AtomicUsize>);
    #[async_trait]
    impl StreamProvider for CountingProvider {
        fn network(&self) -> &'static str {
            "count"
        }
        async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            // A small yield so concurrent callers genuinely overlap inside `open`.
            tokio::task::yield_now().await;
            Ok(Box::new(IdleSource))
        }
    }

    let opens = Arc::new(AtomicUsize::new(0));
    let mut r = ProviderRegistry::new();
    r.register(Arc::new(CountingProvider(opens.clone())));
    let m = StreamManager::new(r);

    // Fire many concurrent first requests for the same id.
    let mut handles = Vec::new();
    for _ in 0..16 {
        let m = m.clone();
        handles.push(tokio::spawn(async move {
            m.get_or_start("count", "x")
                .await
                .map(|s| Arc::as_ptr(&s) as usize)
        }));
    }
    let mut ptrs = Vec::new();
    for h in handles {
        ptrs.push(h.await.unwrap().unwrap());
    }
    // Exactly one open, and everyone got the same session.
    assert_eq!(
        opens.load(Ordering::SeqCst),
        1,
        "session must be started exactly once"
    );
    assert!(
        ptrs.iter().all(|p| *p == ptrs[0]),
        "all callers share one session"
    );
}

/// A provider whose ids are case-insensitive, recording which spelling reached it.
struct CaseFoldProvider {
    opens: Arc<StdMutex<Vec<String>>>,
    vod_resolves: Arc<StdMutex<Vec<String>>>,
}

struct CaseFoldVod;

#[async_trait]
impl crate::provider::VodContent for CaseFoldVod {
    fn content_length(&self) -> u64 {
        0
    }
    async fn open_range(
        &self,
        _start: u64,
        _end: u64,
    ) -> Result<Box<dyn crate::provider::VodByteSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }
    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        None
    }
    async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
        Ok(())
    }
}

#[async_trait]
impl StreamProvider for CaseFoldProvider {
    fn network(&self) -> &'static str {
        "casefold"
    }
    fn canonical_id<'a>(&self, id: &'a str) -> std::borrow::Cow<'a, str> {
        std::borrow::Cow::Owned(id.to_ascii_lowercase())
    }
    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.opens.lock().unwrap().push(id.into());
        Ok(Box::new(IdleSource))
    }
    async fn resolve_vod(
        &self,
        id: &str,
    ) -> Result<Box<dyn crate::provider::VodContent>, ProviderError> {
        self.vod_resolves.lock().unwrap().push(id.into());
        Ok(Box::new(CaseFoldVod))
    }
}

#[tokio::test]
async fn spellings_of_one_canonical_id_share_session_vod_and_stop() {
    let opens = Arc::new(StdMutex::new(Vec::new()));
    let vod_resolves = Arc::new(StdMutex::new(Vec::new()));
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(CaseFoldProvider {
        opens: opens.clone(),
        vod_resolves: vod_resolves.clone(),
    }));
    let m = StreamManager::new(registry);

    let a = m.get_or_start("casefold", "Stream-A").await.unwrap();
    let b = m.get_or_start("casefold", "STREAM-a").await.unwrap();
    assert!(Arc::ptr_eq(&a, &b), "one stream, one session");
    assert_eq!(
        *opens.lock().unwrap(),
        ["stream-a"],
        "opened once, canonically"
    );
    assert!(m.get("casefold", "stream-A").await.is_some());

    let v1 = m.resolve_vod("casefold", "Vod-B").await.unwrap();
    let v2 = m.resolve_vod("casefold", "vod-b").await.unwrap();
    assert!(Arc::ptr_eq(&v1, &v2), "one VOD, one handle");
    assert_eq!(*vod_resolves.lock().unwrap(), ["vod-b"]);

    assert!(
        m.stop("casefold", "STREAM-A").await,
        "stop by another spelling"
    );
    assert!(m.get("casefold", "stream-a").await.is_none());
}

#[test]
fn ace_canonical_id_lowercases_only_hex_ids() {
    use crate::ace_provider::canonical_ace_id;
    const UPPER: &str = "0123456789ABCDEF0123456789ABCDEF01234567";
    const LOWER: &str = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        canonical_ace_id(&format!("cid:{UPPER}")),
        format!("cid:{LOWER}")
    );
    assert_eq!(canonical_ace_id(UPPER), LOWER);
    assert!(matches!(
        canonical_ace_id(LOWER),
        std::borrow::Cow::Borrowed(_)
    ));
    // Non-hex forms and malformed ids keep their exact spelling.
    for id in [
        "CID:0123456789ABCDEF0123456789ABCDEF01234567",
        "cid:ABC",
        "cid:0123456789ABCDEG0123456789ABCDEG01234567",
        "local:AbCd",
        "turl-AbCd",
        "http://Example.test/Transport.acelive",
    ] {
        assert_eq!(canonical_ace_id(id), id, "{id}");
    }
}

#[tokio::test]
async fn resolve_vod_is_cached_per_key_and_shared() {
    // A provider that counts how many times `resolve_vod` runs, so we can prove one playback's
    // manifest + segment reads resolve the descriptor once and share one resolved VOD.
    use crate::provider::{ProviderError, StreamProvider, TsSource, VodByteSource, VodContent};
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingVodProvider(Arc<AtomicUsize>);
    struct EmptyVod;
    #[async_trait]
    impl VodContent for EmptyVod {
        fn content_length(&self) -> u64 {
            0
        }
        async fn open_range(
            &self,
            _start: u64,
            _end: u64,
        ) -> Result<Box<dyn VodByteSource>, ProviderError> {
            Err(ProviderError::NotFound)
        }
        fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
            None
        }
        async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
            Ok(())
        }
    }
    #[async_trait]
    impl StreamProvider for CountingVodProvider {
        fn network(&self) -> &'static str {
            "cvod"
        }
        async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
            Err(ProviderError::NotFound)
        }
        async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(EmptyVod))
        }
    }

    let resolves = Arc::new(AtomicUsize::new(0));
    let mut r = ProviderRegistry::new();
    r.register(Arc::new(CountingVodProvider(resolves.clone())));
    let m = StreamManager::new(r);

    let a = m.resolve_vod("cvod", "x").await.unwrap();
    let b = m.resolve_vod("cvod", "x").await.unwrap();
    assert!(Arc::ptr_eq(&a, &b), "same key shares one resolved VOD");
    assert_eq!(
        resolves.load(Ordering::SeqCst),
        1,
        "resolved once for one id"
    );

    // A different id resolves independently.
    let _c = m.resolve_vod("cvod", "y").await.unwrap();
    assert_eq!(resolves.load(Ordering::SeqCst), 2);

    // Unknown network is NotFound, not a cache entry.
    assert!(matches!(
        m.resolve_vod("nope", "x").await,
        Err(ProviderError::NotFound)
    ));

    // `forget_vod` drops only the handle it was given: a stale caller can't evict the
    // replacement a concurrent request already resolved.
    m.forget_vod("cvod", "x", &a).await;
    let fresh = m.resolve_vod("cvod", "x").await.unwrap();
    assert_eq!(resolves.load(Ordering::SeqCst), 3);
    m.forget_vod("cvod", "x", &a).await;
    let again = m.resolve_vod("cvod", "x").await.unwrap();
    assert!(
        Arc::ptr_eq(&fresh, &again),
        "stale forget kept the new handle"
    );
    assert_eq!(resolves.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn get_hls_only_returns_an_already_running_packager() {
    let m = StreamManager::new(registry());
    // Nothing running yet: peeking must not start a session or packager.
    assert!(m.get_hls("test", "a").await.is_none());
    assert!(
        m.get("test", "a").await.is_none(),
        "peeking must not have started a session"
    );
    // Once the packager exists (e.g. after a playlist fetch), peeking finds it.
    m.get_or_start_hls("test", "a").await.unwrap();
    assert!(m.get_hls("test", "a").await.is_some());
}

#[tokio::test]
async fn unknown_network_is_not_found() {
    let m = StreamManager::new(registry());
    assert!(matches!(
        m.get_or_start("nope", "x").await,
        Err(ProviderError::NotFound)
    ));
}

#[tokio::test]
async fn check_openable_is_not_found_for_an_unregistered_network() {
    let manager = StreamManager::new(ProviderRegistry::new());
    assert!(matches!(
        manager.check_openable("nope", "x"),
        Err(ProviderError::NotFound)
    ));
}

#[tokio::test]
async fn check_openable_delegates_to_the_provider_default() {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(TestProvider { chunks: 1 }));
    let manager = StreamManager::new(registry);
    assert!(manager.check_openable("test", "anything").is_ok());
}

#[tokio::test]
async fn list_reports_active_sessions() {
    let m = StreamManager::new(registry());
    m.get_or_start("test", "a").await.unwrap();
    let list = m.list().await;
    assert!(list.iter().any(|(n, i, _, metadata)| {
        n == "test" && i == "a" && metadata == &ace_swarm::types::StreamMetadata::default()
    }));
}

#[tokio::test]
async fn hls_owned_stale_media_arc_does_not_keep_worker_alive_after_stop_and_reap() {
    let manager = StreamManager::new(registry());
    let stale_media = manager
        .get_or_start_hls("test", "owned-stale")
        .await
        .unwrap();
    manager.stop("test", "owned-stale").await;

    assert_eq!(stale_media.status(), crate::hls::HlsStatus::Stopped);
    tokio::time::timeout(Duration::from_secs(1), manager.shutdown())
        .await
        .expect("stale media references must not own worker cleanup");
    assert!(manager.get_hls("test", "owned-stale").await.is_none());
}

#[tokio::test]
async fn hls_owned_reap_detaches_worker_even_with_stale_media_arc() {
    let manager = StreamManager::new(registry());
    let stale_media = manager
        .get_or_start_hls("test", "reap-stale")
        .await
        .unwrap();
    manager
        .reap_idle_at(Instant::now() + manager.grace + Duration::from_secs(1))
        .await;
    assert_eq!(stale_media.status(), crate::hls::HlsStatus::Stopped);
    assert!(manager.get_hls("test", "reap-stale").await.is_none());
}

#[tokio::test]
async fn hls_owned_drop_releases_weak_reaper_reference() {
    let manager = StreamManager::new(registry());
    manager.spawn_reaper();
    let weak = Arc::downgrade(&manager);
    drop(manager);
    tokio::task::yield_now().await;
    assert!(
        weak.upgrade().is_none(),
        "reaper must not keep manager alive while sleeping"
    );
}

#[tokio::test]
async fn hls_owned_shutdown_fences_pending_initializer_before_publication() {
    let (manager, started, release) = blocking_manager();
    let initializing = {
        let manager = manager.clone();
        tokio::spawn(async move {
            manager
                .get_or_start_hls("blocking", "shutdown-pending")
                .await
        })
    };
    started.notified().await;
    let mut shutting_down = Box::pin(manager.shutdown());
    assert!(futures::poll!(shutting_down.as_mut()).is_pending());
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), shutting_down)
        .await
        .unwrap();
    assert!(initializing.await.unwrap().is_err());
    assert!(manager
        .get_hls("blocking", "shutdown-pending")
        .await
        .is_none());
}

#[tokio::test]
async fn hls_owned_native_and_compatibility_starts_share_one_entry() {
    let manager = StreamManager::new(registry());
    let native_start = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.get_or_start_hls("test", "shared-hls").await })
    };
    let compatibility_start = {
        let manager = manager.clone();
        tokio::spawn(async move {
            manager
                .get_or_start_compatibility_hls("test", "shared-hls")
                .await
        })
    };
    let native = native_start.await.unwrap().unwrap();
    let (compat, _session, _pin) = compatibility_start.await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&native, &compat));
}

#[tokio::test]
async fn hls_owned_stop_during_delayed_initialization_never_publishes_entry() {
    let (manager, started, release) = blocking_manager();
    let initializing = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.get_or_start_hls("blocking", "delayed").await })
    };
    started.notified().await;
    assert!(!manager.stop("blocking", "delayed").await);
    release.notify_one();
    assert!(initializing.await.unwrap().is_err());
    assert!(manager.get_hls("blocking", "delayed").await.is_none());
}

#[tokio::test]
async fn hls_owned_aborted_initializer_transfers_cleanup_to_manager_tracker() {
    let (manager, started, release) = blocking_manager();
    let initializing = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.get_or_start_hls("blocking", "abort-owned").await })
    };
    started.notified().await;
    initializing.abort();
    assert!(matches!(initializing.await, Err(error) if error.is_cancelled()));
    release.notify_one();

    tokio::time::timeout(Duration::from_secs(1), manager.shutdown())
        .await
        .expect("shutdown must drain cleanup transferred from an aborted initializer");
    assert!(manager.get_hls("blocking", "abort-owned").await.is_none());
}

#[tokio::test]
async fn hls_owned_shutdown_joins_reaper_and_workers_before_returning() {
    let manager = StreamManager::new(registry());
    manager.spawn_reaper();
    manager
        .get_or_start_hls("test", "shutdown-worker")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), manager.shutdown())
        .await
        .expect("shutdown must join the reaper and all owned workers");
    assert!(manager.get_hls("test", "shutdown-worker").await.is_none());
}

#[tokio::test]
async fn hls_owned_shutdown_closes_cleanup_coordinator() {
    let manager = StreamManager::new(registry());
    manager
        .get_or_start_hls("test", "shutdown-coordinator")
        .await
        .unwrap();
    manager.spawn_reaper();
    let coordinator = manager.cleanup.coordinator();

    tokio::time::timeout(Duration::from_secs(1), manager.shutdown())
        .await
        .expect("shutdown must finish before checking coordinator closure");

    assert!(
        coordinator.is_closed(),
        "cleanup coordinator channel must close after shutdown"
    );
}

#[tokio::test]
async fn hls_owned_unrelated_start_progresses_while_cleanup_waits() {
    let (manager, cleanup_started, release_cleanup) = manager_with_blocking_worker_for_test().await;
    let stopping = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.stop("test", "slow-cleanup").await })
    };
    cleanup_started.notified().await;
    tokio::task::yield_now().await;
    assert!(
        !stopping.is_finished(),
        "stop must await the detached worker join"
    );
    tokio::time::timeout(
        Duration::from_millis(100),
        manager.get_or_start_hls("test", "unrelated-fast"),
    )
    .await
    .expect("unrelated-key start must proceed outside cleanup waits")
    .unwrap();
    release_cleanup.notify_one();
    stopping.await.unwrap();
}

#[tokio::test]
async fn hls_owned_aborted_stop_leaves_join_with_manager_tracker() {
    let (manager, cleanup_started, release_cleanup) = manager_with_blocking_worker_for_test().await;
    let stopping = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.stop("test", "slow-cleanup").await })
    };
    cleanup_started.notified().await;
    assert!(
        !stopping.is_finished(),
        "stop should still be joining cleanup"
    );
    stopping.abort();
    assert!(matches!(stopping.await, Err(error) if error.is_cancelled()));
    release_cleanup.notify_one();
    tokio::time::timeout(Duration::from_secs(1), manager.shutdown())
        .await
        .expect("aborting stop must not abandon the manager-tracked join");
}

#[tokio::test]
async fn stop_removes_session_and_is_idempotent() {
    let m = StreamManager::new(registry());
    m.get_or_start("test", "a").await.unwrap();
    assert!(
        m.stop("test", "a").await,
        "first stop removes the running session"
    );
    assert!(
        m.get("test", "a").await.is_none(),
        "session is gone afterwards"
    );
    assert!(
        !m.stop("test", "a").await,
        "stopping a missing session is a no-op"
    );
}

#[tokio::test]
async fn stop_cancels_pending_hls_without_waiting_for_provider() {
    let (m, started, release) = blocking_manager();
    let start = {
        let m = m.clone();
        tokio::spawn(async move { m.get_or_start_hls("blocking", "stopped").await })
    };
    started.notified().await;

    let stopped = tokio::time::timeout(Duration::from_millis(50), m.stop("blocking", "stopped"))
        .await
        .expect("stop must not wait for pending provider work");
    assert!(!stopped);

    release.notify_one();
    assert!(start.await.unwrap().is_err());

    assert!(m.get("blocking", "stopped").await.is_none());
    assert!(m.get_hls("blocking", "stopped").await.is_none());
}

#[tokio::test]
async fn stop_cancels_only_hls_generations_already_pending() {
    let (m, started, release) = blocking_manager();
    let old_start = {
        let m = m.clone();
        tokio::spawn(async move { m.get_or_start_hls("blocking", "generation").await })
    };
    started.notified().await;
    assert!(!m.stop("blocking", "generation").await);

    let new_start = {
        let m = m.clone();
        tokio::spawn(async move { m.get_or_start_hls("blocking", "generation").await })
    };
    release.notify_one();
    assert!(old_start.await.unwrap().is_err());

    started.notified().await;
    release.notify_one();
    new_start.await.unwrap().unwrap();

    assert!(m.get("blocking", "generation").await.is_some());
    assert!(m.get_hls("blocking", "generation").await.is_some());
}

#[tokio::test]
async fn aborted_hls_start_does_not_leave_the_key_permanently_pending() {
    let (m, started, release) = blocking_manager();
    let start = {
        let m = m.clone();
        tokio::spawn(async move { m.get_or_start_hls("blocking", "aborted").await })
    };
    started.notified().await;
    start.abort();
    assert!(matches!(start.await, Err(error) if error.is_cancelled()));

    // The canceled caller no longer destroys the provider's pending future.
    // Complete that owned generation, then explicitly release the next one.
    let replacement = tokio::spawn({
        let m = m.clone();
        async move { m.get_or_start_hls("blocking", "aborted").await }
    });
    release.notify_one();
    started.notified().await;
    release.notify_one();
    let pkg = replacement.await.unwrap().unwrap();
    pkg.set_last_access_for_test(Instant::now() - m.grace - Duration::from_secs(1));
    m.reap_idle_at(Instant::now()).await;

    assert!(m.get("blocking", "aborted").await.is_none());
    assert!(m.get_hls("blocking", "aborted").await.is_none());
}

#[tokio::test]
async fn direct_and_hls_first_start_share_one_provider_open_and_session() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingBlockingProvider {
        opens: Arc<AtomicUsize>,
        first_open: Arc<Notify>,
        second_open: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl StreamProvider for CountingBlockingProvider {
        fn network(&self) -> &'static str {
            "shared-start"
        }

        async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
            let open = self.opens.fetch_add(1, Ordering::SeqCst) + 1;
            if open == 1 {
                self.first_open.notify_one();
            } else {
                self.second_open.notify_one();
            }
            self.release.notified().await;
            Ok(Box::new(IdleSource))
        }
    }

    let opens = Arc::new(AtomicUsize::new(0));
    let first_open = Arc::new(Notify::new());
    let second_open = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(CountingBlockingProvider {
        opens: opens.clone(),
        first_open: first_open.clone(),
        second_open: second_open.clone(),
        release: release.clone(),
    }));
    let m = StreamManager::new(registry);

    let direct = {
        let m = m.clone();
        tokio::spawn(async move { m.get_or_start("shared-start", "same").await })
    };
    first_open.notified().await;

    let hls_entered = Arc::new(Notify::new());
    let hls = {
        let m = m.clone();
        let hls_entered = hls_entered.clone();
        tokio::spawn(async move {
            hls_entered.notify_one();
            m.get_or_start_hls("shared-start", "same").await
        })
    };
    hls_entered.notified().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), second_open.notified())
            .await
            .is_err(),
        "same-key direct and HLS starts must not open the provider twice"
    );

    release.notify_one();
    release.notify_one();
    let direct_session = direct.await.unwrap().unwrap();
    hls.await.unwrap().unwrap();
    let managed_session = m.get("shared-start", "same").await.unwrap();

    assert_eq!(opens.load(Ordering::SeqCst), 1);
    assert!(Arc::ptr_eq(&direct_session, &managed_session));
}

#[tokio::test]
async fn recent_hls_playlist_access_survives_idle_reap() {
    let m = StreamManager::new(registry());
    let pkg = m.get_or_start_hls("test", "active-hls").await.unwrap();
    let before_access = Instant::now();
    pkg.set_last_access_for_test(before_access - m.grace);
    let _playlist = pkg.playlist("active-hls");

    m.reap_idle_at(before_access + m.grace / 2).await;

    assert!(m.get("test", "active-hls").await.is_some());
    assert!(m.get_hls("test", "active-hls").await.is_some());
}

#[tokio::test]
async fn native_hls_creation_survives_reap_before_playlist_rendering() {
    let m = StreamManager::new(registry());
    m.get_or_start_hls("test", "new-native-hls").await.unwrap();

    m.reap_idle_at(Instant::now()).await;

    assert!(m.get("test", "new-native-hls").await.is_some());
    assert!(m.get_hls("test", "new-native-hls").await.is_some());
}

#[tokio::test]
async fn unrelated_hls_start_does_not_wait_for_pending_provider() {
    let (m, started, release) = blocking_manager();
    let blocked = {
        let m = m.clone();
        tokio::spawn(async move { m.get_or_start_hls("blocking", "blocked").await })
    };
    started.notified().await;

    tokio::time::timeout(
        Duration::from_millis(50),
        m.get_or_start_hls("blocking", "fast"),
    )
    .await
    .expect("an unrelated HLS start must not wait for pending provider work")
    .unwrap();

    release.notify_one();
    blocked.await.unwrap().unwrap();
    assert!(m.get_hls("blocking", "blocked").await.is_some());
    assert!(m.get_hls("blocking", "fast").await.is_some());
}

#[tokio::test]
async fn reap_returns_while_native_hls_is_pending_then_observes_activity() {
    let (m, started, release) = blocking_manager();
    let start = {
        let m = m.clone();
        tokio::spawn(async move { m.get_or_start_hls("blocking", "native").await })
    };
    started.notified().await;

    tokio::time::timeout(Duration::from_millis(50), m.reap_idle_at(Instant::now()))
        .await
        .expect("reap must not wait for pending native provider work");

    release.notify_one();
    start.await.unwrap().unwrap();

    assert!(m.get("blocking", "native").await.is_some());
    assert!(m.get_hls("blocking", "native").await.is_some());
}

#[tokio::test]
async fn compatibility_hls_is_retained_only_by_returned_pin() {
    let m = StreamManager::new(registry());
    let (_pkg, _session, pin) = m
        .get_or_start_compatibility_hls("test", "compatibility-only-hls")
        .await
        .unwrap();

    m.reap_idle_at(Instant::now()).await;
    assert!(m.get("test", "compatibility-only-hls").await.is_some());
    assert!(m.get_hls("test", "compatibility-only-hls").await.is_some());

    drop(pin);
    m.reap_idle_at(Instant::now()).await;

    assert!(m.get("test", "compatibility-only-hls").await.is_none());
    assert!(m.get_hls("test", "compatibility-only-hls").await.is_none());
}

#[tokio::test]
async fn reap_returns_while_compatibility_hls_is_pending_then_observes_pin() {
    let (m, started, release) = blocking_manager();
    let start = {
        let m = m.clone();
        tokio::spawn(async move {
            m.get_or_start_compatibility_hls("blocking", "compatibility")
                .await
        })
    };
    started.notified().await;

    tokio::time::timeout(Duration::from_millis(50), m.reap_idle_at(Instant::now()))
        .await
        .expect("reap must not wait for pending compatibility provider work");

    release.notify_one();
    let (_pkg, _session, pin) = start.await.unwrap().unwrap();

    assert!(m.get("blocking", "compatibility").await.is_some());
    assert!(m.get_hls("blocking", "compatibility").await.is_some());

    drop(pin);
    m.reap_idle_at(Instant::now()).await;
    assert!(m.get("blocking", "compatibility").await.is_none());
    assert!(m.get_hls("blocking", "compatibility").await.is_none());
}

#[tokio::test]
async fn subscription_converts_to_a_support_pin_under_the_sessions_lock() {
    let m = StreamManager::new(registry());
    let (session, subscription) = m.get_or_subscribe("test", "convert").await.unwrap();
    // Hold the lock the demand readers (`release_support`, idle retirement) take.
    let readers = m.sessions.lock().await;
    let mut convert = Box::pin(m.subscription_to_support(&session, subscription));
    assert!(futures::poll!(&mut convert).is_pending());
    // A reader under the lock still sees the viewer: the conversion hasn't started.
    assert_eq!(session.subscriber_count(), 1);
    assert_eq!(session.support_pin_count(), 0);
    drop(readers);
    let pin = convert.await;
    assert_eq!(session.subscriber_count(), 0);
    assert_eq!(session.support_pin_count(), 1);
    m.reap_idle_at(Instant::now() + m.grace + Duration::from_secs(1))
        .await;
    assert!(m.get("test", "convert").await.is_some(), "the pin keeps it");
    drop(pin);
    m.shutdown().await;
}

#[tokio::test]
async fn inactive_hls_session_and_packager_are_reaped_together() {
    let m = StreamManager::new(registry());
    m.get_or_start_hls("test", "stale-hls").await.unwrap();

    m.reap_idle_at(Instant::now() + m.grace + Duration::from_secs(1))
        .await;

    assert!(m.get("test", "stale-hls").await.is_none());
    assert!(m.get_hls("test", "stale-hls").await.is_none());
}
