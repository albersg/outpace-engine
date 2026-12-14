//! Opt-in catalog registration of announced broadcasts. The registrar is stubbed: these tests
//! never contact a catalog.

use super::{BroadcastRegistry, CatalogRegistration, RegistrarFuture};
use crate::config::CacheType;
use crate::test_dir::TestDir;
use ace_swarm::listen::SeedRegistry;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

const CATALOG_ID: [u8; 20] = [0x5a; 20];

fn temp_dir() -> TestDir {
    TestDir::new("catalog")
}

/// Transports the stub registrar was handed, in call order.
type SeenTransports = Arc<Mutex<Vec<Vec<u8>>>>;

/// A registry with a quiet announcer and a registrar answering from `results` in order
/// (the last answer repeats). Returns the call counter and the transports it was given.
fn registry_with(
    dir: &std::path::Path,
    results: Vec<Result<[u8; 20], String>>,
) -> (Arc<BroadcastRegistry>, Arc<AtomicUsize>, SeenTransports) {
    let registry = BroadcastRegistry::with_persist(dir, CacheType::Memory, PathBuf::new());
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (counter, log) = (calls.clone(), seen.clone());
    registry.set_registrar(Arc::new(move |transport| -> RegistrarFuture {
        let n = counter.fetch_add(1, Ordering::SeqCst);
        log.lock().unwrap().push(transport.as_ref().clone());
        let result = results[n.min(results.len() - 1)].clone();
        Box::pin(async move { result })
    }));
    (registry, calls, seen)
}

async fn wait_for_id(registry: &BroadcastRegistry, key: &[u8; 20]) -> [u8; 20] {
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            if let Some(id) = registry.catalog_content_id(key) {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("catalog id recorded")
}

#[tokio::test]
async fn registers_the_broadcast_transport_once() {
    let dir = temp_dir();
    let (registry, calls, seen) = registry_with(&dir, vec![Ok(CATALOG_ID)]);
    registry.set_catalog_registration(true);
    let seed = SeedRegistry::new();
    let bc = registry
        .mint("synthetic-catalog", &[], &seed, 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-catalog", port.clone())
        .await
        .unwrap();

    assert_eq!(wait_for_id(&registry, &bc.content_id).await, CATALOG_ID);
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [bc.transport_bytes.to_vec()]
    );
    // Announcing is idempotent, and so is registration.
    registry
        .ensure_announcing("synthetic-catalog", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    registry.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn retries_with_backoff_until_registered() {
    let dir = temp_dir();
    let (registry, calls, _) = registry_with(
        &dir,
        vec![
            Err("catalog down".into()),
            Err("catalog down".into()),
            Ok(CATALOG_ID),
        ],
    );
    registry.set_catalog_registration(true);
    let seed = SeedRegistry::new();
    let bc = registry
        .mint("synthetic-retry", &[], &seed, 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-retry", port)
        .await
        .unwrap();

    let started = tokio::time::Instant::now();
    assert_eq!(wait_for_id(&registry, &bc.content_id).await, CATALOG_ID);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    // 30 s, then 60 s of backoff before the third attempt.
    assert!(started.elapsed() >= Duration::from_secs(90));

    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn off_unless_enabled() {
    let dir = temp_dir();
    let (registry, calls, _) = registry_with(&dir, vec![Ok(CATALOG_ID)]);
    let seed = SeedRegistry::new();
    let bc = registry
        .mint("synthetic-off", &[], &seed, 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-off", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(registry.catalog_content_id(&bc.content_id), None);

    registry.shutdown().await.unwrap();
}

/// `broadcast.catalog_register` is live (#794): switching it on registers a broadcast that is
/// already announcing, once, and switching it off again leaves the registered id alone.
#[tokio::test]
async fn enabling_registers_broadcasts_already_announcing() {
    let dir = temp_dir();
    let (registry, calls, _) = registry_with(&dir, vec![Ok(CATALOG_ID)]);
    let seed = SeedRegistry::new();
    let bc = registry
        .mint("synthetic-live", &[], &seed, 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-live", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    registry.set_catalog_registration(true);
    assert_eq!(wait_for_id(&registry, &bc.content_id).await, CATALOG_ID);
    registry.set_catalog_registration(true);
    registry.set_catalog_registration(false);
    registry.set_catalog_registration(true);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "registered once");
    assert_eq!(
        registry.catalog_content_id(&bc.content_id),
        Some(CATALOG_ID)
    );

    registry.shutdown().await.unwrap();
}

/// A broadcast key that cannot be loaded leaves key names off, and the next change loads it.
#[test]
fn a_failed_key_load_leaves_key_names_off_until_the_next_change() {
    let dir = temp_dir();
    let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
    let config = crate::config::Config {
        data_dir: dir.to_path_buf(),
        broadcast_key_names: true,
        ..Default::default()
    };
    let seed = crate::key_names::seed_path(&dir);
    std::fs::write(&seed, "not a seed").unwrap();
    super::update_key_names(&registry, &config);
    assert!(registry.key_publisher.lock().unwrap().is_none());
    assert_eq!(
        registry.key_label("my-channel", None),
        None,
        "key names stay off"
    );

    std::fs::remove_file(&seed).unwrap();
    super::update_key_names(&registry, &config);
    assert!(registry.key_publisher.lock().unwrap().is_some());
    assert_eq!(
        registry.key_label("my-channel", None),
        Some(Some("my-channel".to_owned()))
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_a_pending_retry() {
    let dir = temp_dir();
    let (registry, calls, _) = registry_with(&dir, vec![Err("catalog down".into())]);
    registry.set_catalog_registration(true);
    let seed = SeedRegistry::new();
    registry
        .mint("synthetic-stop", &[], &seed, 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-stop", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    registry.shutdown().await.unwrap();
    tokio::time::sleep(Duration::from_secs(3600)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no retries after shutdown");
}

fn state_file(dir: &std::path::Path, name: &str) -> PathBuf {
    dir.join("broadcasts").join(format!("{name}.json"))
}

fn state_json(dir: &std::path::Path, name: &str) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(state_file(dir, name)).unwrap()).unwrap()
}

/// Wait until the saved record carries the catalog id (the save runs after the registrar).
async fn wait_for_saved_id(dir: &std::path::Path, name: &str) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let saved = state_json(dir, name);
            if saved.get("catalog_content_id").is_some() {
                return saved;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("catalog id saved")
}

/// A registrar that never answers: registration stays pending.
fn pending_registrar(registry: &BroadcastRegistry) -> Arc<AtomicUsize> {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    registry.set_registrar(Arc::new(move |_| -> RegistrarFuture {
        counter.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::pending())
    }));
    calls
}

async fn resume(dir: &std::path::Path) -> Arc<BroadcastRegistry> {
    let registry = BroadcastRegistry::with_persist(dir, CacheType::Memory, PathBuf::new());
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    registry
        .reload_persisted(&SeedRegistry::new(), 8 << 20, &Default::default())
        .await
        .unwrap();
    registry
}

#[tokio::test]
async fn saved_intent_registers_without_the_global_flag() {
    let dir = temp_dir();
    let (registry, calls, _) = registry_with(&dir, vec![Ok(CATALOG_ID)]);
    let seed = SeedRegistry::new();
    let bc = registry
        .mint("synthetic-intent", &[], &seed, 8 << 20)
        .await
        .unwrap();
    assert_eq!(
        registry
            .request_registration("synthetic-intent", false)
            .await
            .unwrap(),
        CatalogRegistration::Pending
    );
    // Saving the intent alone sends nothing; announcing starts the registration.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(state_json(&dir, "synthetic-intent")["register"], true);
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-intent", port)
        .await
        .unwrap();
    assert_eq!(wait_for_id(&registry, &bc.content_id).await, CATALOG_ID);
    let saved = wait_for_saved_id(&dir, "synthetic-intent").await;
    assert_eq!(saved["catalog_content_id"], hex::encode(CATALOG_ID));
    assert_eq!(saved["register"], true);
    assert_eq!(
        registry
            .request_registration("synthetic-intent", true)
            .await
            .unwrap(),
        CatalogRegistration::Registered(CATALOG_ID)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn intent_is_sticky_across_a_resume_without_a_new_request() {
    let dir = temp_dir();
    let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
    pending_registrar(&registry);
    registry
        .mint("synthetic-sticky", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    registry
        .request_registration("synthetic-sticky", false)
        .await
        .unwrap();
    registry.shutdown().await.unwrap();

    // Resumed twice with neither the flag nor a request: the saved intent still registers.
    for _ in 0..2 {
        let resumed = resume(&dir).await;
        let calls = pending_registrar(&resumed);
        let bc = resumed.get("synthetic-sticky").await.unwrap();
        assert!(bc.cursor.register_intent());
        let (_port_tx, port) = watch::channel(Some(4661));
        resumed
            .ensure_announcing("synthetic-sticky", port)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        resumed.shutdown().await.unwrap();
        assert_eq!(state_json(&dir, "synthetic-sticky")["register"], true);
    }
}

#[tokio::test]
async fn a_saved_catalog_id_skips_the_registration_round() {
    let dir = temp_dir();
    let (registry, _, _) = registry_with(&dir, vec![Ok(CATALOG_ID)]);
    registry.set_catalog_registration(true);
    let bc = registry
        .mint("synthetic-saved", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-saved", port.clone())
        .await
        .unwrap();
    wait_for_saved_id(&dir, "synthetic-saved").await;
    registry.shutdown().await.unwrap();

    let resumed = resume(&dir).await;
    resumed.set_catalog_registration(true);
    let calls = pending_registrar(&resumed);
    assert_eq!(resumed.catalog_content_id(&bc.content_id), Some(CATALOG_ID));
    resumed
        .ensure_announcing("synthetic-saved", port)
        .await
        .unwrap();
    assert_eq!(
        resumed
            .request_registration("synthetic-saved", true)
            .await
            .unwrap(),
        CatalogRegistration::Registered(CATALOG_ID)
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0, "no checktorrent round");
    resumed.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_old_state_file_without_catalog_fields_resumes_unregistered() {
    let dir = temp_dir();
    let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
    let bc = registry
        .mint("synthetic-old", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    registry.shutdown().await.unwrap();
    // The pre-#579 shape: exactly these keys.
    let saved = state_json(&dir, "synthetic-old");
    let mut keys: Vec<_> = saved.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "key_pkcs1_pem",
            "next_piece",
            "reserved_until",
            "transport_hex"
        ]
    );

    let resumed = resume(&dir).await;
    let calls = pending_registrar(&resumed);
    let again = resumed.get("synthetic-old").await.unwrap();
    assert_eq!(again.content_id, bc.content_id);
    assert!(!again.cursor.register_intent());
    let (_port_tx, port) = watch::channel(Some(4661));
    resumed
        .ensure_announcing("synthetic-old", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    resumed.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_invalid_saved_catalog_id_is_ignored() {
    for bad in [
        serde_json::json!("not-hex"),
        serde_json::json!("0123"),
        serde_json::json!(7),
        serde_json::json!(null),
    ] {
        let dir = temp_dir();
        let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
        let bc = registry
            .mint("synthetic-bad-id", &[], &SeedRegistry::new(), 8 << 20)
            .await
            .unwrap();
        registry.shutdown().await.unwrap();
        let mut saved = state_json(&dir, "synthetic-bad-id");
        saved["register"] = serde_json::json!(true);
        saved["catalog_content_id"] = bad.clone();
        std::fs::write(
            state_file(&dir, "synthetic-bad-id"),
            serde_json::to_vec(&saved).unwrap(),
        )
        .unwrap();

        let resumed = resume(&dir).await;
        let calls = pending_registrar(&resumed);
        assert!(resumed.get("synthetic-bad-id").await.is_some(), "{bad}");
        assert_eq!(resumed.catalog_content_id(&bc.content_id), None, "{bad}");
        let (_port_tx, port) = watch::channel(Some(4661));
        resumed
            .ensure_announcing("synthetic-bad-id", port)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "re-registers: {bad}");
        resumed.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn repeated_requests_start_one_registration() {
    let dir = temp_dir();
    let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    let calls = pending_registrar(&registry);
    registry.set_catalog_registration(true);
    registry
        .mint("synthetic-once", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    for _ in 0..3 {
        assert_eq!(
            registry
                .request_registration("synthetic-once", true)
                .await
                .unwrap(),
            CatalogRegistration::Pending
        );
    }
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-once", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        registry
            .request_registration("missing", true)
            .await
            .unwrap(),
        CatalogRegistration::Unknown
    );
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn private_mode_never_registers_a_saved_intent() {
    let dir = temp_dir();
    let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    let calls = pending_registrar(&registry);
    registry.set_catalog_registration(true);
    registry.set_catalog_allowed(false);
    registry
        .mint("synthetic-private", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    registry
        .request_registration("synthetic-private", true)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-private", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_profile_register_option_opts_the_broadcast_in() {
    let dir = temp_dir();
    let options = std::collections::BTreeMap::from([(
        "synthetic-profile".to_owned(),
        crate::broadcast_options::BroadcastOptions {
            register: true,
            ..Default::default()
        },
    )]);
    let registry = BroadcastRegistry::with_persist_and_options(
        &dir,
        CacheType::Memory,
        PathBuf::new(),
        options,
    )
    .unwrap();
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    let calls = pending_registrar(&registry);
    let bc = registry
        .mint("synthetic-profile", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    assert!(bc.cursor.register_intent());
    assert_eq!(state_json(&dir, "synthetic-profile")["register"], true);
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-profile", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    registry.shutdown().await.unwrap();

    // Dropping the profile key does not clear the saved intent.
    let resumed = resume(&dir).await;
    assert!(resumed
        .get("synthetic-profile")
        .await
        .unwrap()
        .cursor
        .register_intent());
    resumed.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_request_waits_for_announcing_before_registering() {
    let dir = temp_dir();
    let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    let calls = pending_registrar(&registry);
    registry
        .mint("synthetic-wait", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    assert_eq!(
        registry
            .request_registration("synthetic-wait", true)
            .await
            .unwrap(),
        CatalogRegistration::Pending
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0, "not announcing yet");
    // No inbound port: still not announcing, so still nothing is sent.
    let (_none_tx, none) = watch::channel(None);
    registry
        .ensure_announcing("synthetic-wait", none)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-wait", port)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    registry.shutdown().await.unwrap();
}

/// Fails every write while armed.
struct FailWrites(std::sync::atomic::AtomicBool);
impl crate::broadcast_persist::TestPersistIo for FailWrites {
    fn before(
        &self,
        operation: crate::broadcast_persist::PersistOperation,
        _: &std::path::Path,
        _: Option<&std::path::Path>,
    ) -> std::io::Result<()> {
        if operation == crate::broadcast_persist::PersistOperation::Write
            && self.0.load(Ordering::SeqCst)
        {
            return Err(std::io::Error::other("synthetic write failure"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_failed_intent_save_sets_nothing_and_starts_nothing() {
    let dir = temp_dir();
    let fail = Arc::new(FailWrites(std::sync::atomic::AtomicBool::new(false)));
    let registry = BroadcastRegistry::with_test_persist(
        crate::broadcast_persist::BroadcastPersist::with_test_io(&dir, fail.clone()),
    );
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    let calls = pending_registrar(&registry);
    let bc = registry
        .mint("synthetic-fail", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-fail", port)
        .await
        .unwrap();
    fail.0.store(true, Ordering::SeqCst);
    assert_eq!(
        registry
            .request_registration("synthetic-fail", true)
            .await
            .unwrap_err(),
        super::BroadcastError::PersistenceFailed
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!bc.cursor.register_intent(), "no in-memory intent");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "no registration started");
    assert!(state_json(&dir, "synthetic-fail").get("register").is_none());
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn private_mode_ignores_a_profile_register_key_and_hides_a_saved_id() {
    let dir = temp_dir();
    let (registry, _, _) = registry_with(&dir, vec![Ok(CATALOG_ID)]);
    registry.set_catalog_registration(true);
    let bc = registry
        .mint("synthetic-hidden", &[], &SeedRegistry::new(), 8 << 20)
        .await
        .unwrap();
    let (_port_tx, port) = watch::channel(Some(4661));
    registry
        .ensure_announcing("synthetic-hidden", port)
        .await
        .unwrap();
    wait_for_saved_id(&dir, "synthetic-hidden").await;
    registry.shutdown().await.unwrap();

    let options = std::collections::BTreeMap::from([
        (
            "synthetic-hidden".to_owned(),
            crate::broadcast_options::BroadcastOptions {
                register: true,
                ..Default::default()
            },
        ),
        (
            "synthetic-private-profile".to_owned(),
            crate::broadcast_options::BroadcastOptions {
                register: true,
                ..Default::default()
            },
        ),
    ]);
    let private = BroadcastRegistry::with_persist_and_options(
        &dir,
        CacheType::Memory,
        PathBuf::new(),
        options,
    )
    .unwrap();
    private.set_catalog_allowed(false);
    private
        .reload_persisted(&SeedRegistry::new(), 8 << 20, &Default::default())
        .await
        .unwrap();
    assert_eq!(private.catalog_content_id(&bc.content_id), None);
    let minted = private
        .mint(
            "synthetic-private-profile",
            &[],
            &SeedRegistry::new(),
            8 << 20,
        )
        .await
        .unwrap();
    assert!(!minted.cursor.register_intent());
    assert!(state_json(&dir, "synthetic-private-profile")
        .get("register")
        .is_none());
    // The saved id stays on disk for a later public run.
    assert!(state_json(&dir, "synthetic-hidden")
        .get("catalog_content_id")
        .is_some());
    private.shutdown().await.unwrap();
}
