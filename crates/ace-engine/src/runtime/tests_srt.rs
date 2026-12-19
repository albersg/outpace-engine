//! SRT preflight belongs before persistent state, and listeners belong to serve cleanup.
use super::*;

#[tokio::test]
async fn srt_preflight_rejects_enabled_listener_before_identity_or_cache_mutation() {
    let dir = crate::test_dir::TestDir::absent("srt-preflight");
    let mut config = Config {
        data_dir: dir.to_path_buf(),
        cache_dir: dir.join("cache"),
        networks: vec![],
        enable_inbound: false,
        ..Config::default()
    };
    config.srt.bind = Some("127.0.0.1:0".parse().unwrap());
    let result = build_runtime(config, vec![]).await;
    let expected = if cfg!(feature = "srt") {
        "srt_passphrase_file_required"
    } else {
        "srt_feature_unavailable"
    };
    assert!(matches!(result, Err(ref error) if error.to_string() == expected));
    assert!(
        !dir.exists(),
        "SRT preflight failure cannot create identity/cache state"
    );
}

#[tokio::test]
async fn disabled_srt_does_not_read_a_configured_missing_secret() {
    let dir = crate::test_dir::TestDir::absent("srt-disabled");
    let mut config = Config {
        data_dir: dir.to_path_buf(),
        cache_dir: dir.join("cache"),
        networks: vec![],
        enable_inbound: false,
        ..Config::default()
    };
    config.srt.passphrase_file = Some(dir.join("missing-key"));
    let runtime = build_runtime(config, vec![]).await.unwrap();
    assert!(runtime.srt_config.is_none());
    assert!(runtime.manager.shutdown().await);
    runtime.broadcasts.shutdown().await.unwrap();
}

#[cfg(feature = "srt")]
#[tokio::test]
async fn srt_bind_failure_returns_through_the_real_runtime_cleanup_path() {
    use std::os::unix::fs::PermissionsExt;
    let dir = crate::test_dir::TestDir::absent("srt-bind");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let key = dir.join("key");
    std::fs::write(&key, b"synthetic-runtime-passphrase").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let occupied = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut config = Config {
        data_dir: dir.join("data"),
        cache_dir: dir.join("cache"),
        networks: vec![],
        enable_inbound: false,
        bind: "127.0.0.1:0".parse().unwrap(),
        rtmp_bind: "127.0.0.1:0".parse().unwrap(),
        ..Config::default()
    };
    config.srt.bind = Some(occupied.local_addr().unwrap());
    config.srt.passphrase_file = Some(key);
    let runtime = build_runtime(config, vec![]).await.unwrap();
    let manager = runtime.manager.clone();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        serve_http_until(runtime, std::future::pending()),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(_))),
        "SRT bind failure must not silently leave HTTP running"
    );
    assert_eq!(manager.admission_status().0, 0);
}

#[cfg(feature = "srt")]
#[tokio::test]
async fn srt_immediate_shutdown_joins_listener_without_rereading_the_secret() {
    use std::os::unix::fs::PermissionsExt;
    let dir = crate::test_dir::TestDir::absent("srt-shutdown");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let key = dir.join("key");
    std::fs::write(&key, b"synthetic-runtime-passphrase").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let occupied = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut config = Config {
        data_dir: dir.join("data"),
        cache_dir: dir.join("cache"),
        networks: vec![],
        enable_inbound: false,
        bind: "127.0.0.1:0".parse().unwrap(),
        rtmp_bind: "127.0.0.1:0".parse().unwrap(),
        ..Config::default()
    };
    config.srt.bind = Some(occupied.local_addr().unwrap());
    config.srt.passphrase_file = Some(key);
    drop(occupied);
    let address = config.srt.bind.unwrap();
    let runtime = build_runtime(config, vec![]).await.unwrap();
    std::fs::remove_file(dir.join("key")).unwrap();
    let manager = runtime.manager.clone();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        serve_http_until(runtime, async {}),
    )
    .await;
    assert!(
        matches!(result, Ok(Ok(()))),
        "SRT startup shutdown must join even after the original key file disappears"
    );
    assert_eq!(manager.admission_status().0, 0);
    // Another test can bind the released port for a moment, so retry for a while.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::net::UdpSocket::bind(address).is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "shutdown releases the native address"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn unexpected_srt_completion_wakes_shutdown_and_latches_failure() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    for closed in [false, true] {
        let (sender, completed) = tokio::sync::watch::channel(false);
        let failed = Arc::new(AtomicBool::new(false));
        let failure = failed.clone();
        let (_current, current) = tokio::sync::watch::channel(Some(completed));
        let observed = supervised_srt_shutdown(std::future::pending(), current, failure);
        if closed {
            drop(sender);
        } else {
            sender.send_replace(true);
        }
        tokio::time::timeout(std::time::Duration::from_millis(100), observed)
            .await
            .expect("unexpected service exit must wake HTTP graceful shutdown");
        assert!(failed.load(Ordering::Acquire));
    }
}

/// A reload replaces the listener: the old one's end is expected, the new one's is not.
#[tokio::test]
async fn a_replaced_srt_listener_may_end_but_its_successor_is_watched() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let (old, old_completed) = tokio::sync::watch::channel(false);
    let (current, watched) = tokio::sync::watch::channel(Some(old_completed));
    let failed = Arc::new(AtomicBool::new(false));
    let mut observed = Box::pin(supervised_srt_shutdown(
        std::future::pending(),
        watched,
        failed.clone(),
    ));
    assert!(futures::poll!(observed.as_mut()).is_pending());
    current.send_replace(None);
    old.send_replace(true);
    assert!(futures::poll!(observed.as_mut()).is_pending());
    let (new, new_completed) = tokio::sync::watch::channel(false);
    current.send_replace(Some(new_completed));
    assert!(futures::poll!(observed.as_mut()).is_pending());
    assert!(!failed.load(Ordering::Acquire));
    new.send_replace(true);
    observed.await;
    assert!(failed.load(Ordering::Acquire));
}

#[tokio::test]
async fn requested_shutdown_wins_over_ready_srt_completion() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let (_, completed) = tokio::sync::watch::channel(true);
    let failed = Arc::new(AtomicBool::new(false));
    let (_current, current) = tokio::sync::watch::channel(Some(completed));
    supervised_srt_shutdown(async {}, current, failed.clone()).await;
    assert!(!failed.load(Ordering::Acquire));
}
