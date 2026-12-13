use super::*;

fn broadcast_state() -> AppState {
    let mut st = state();
    st.broadcasts = Some(BroadcastState {
        peer_policy: Default::default(),
        registry: crate::broadcast::BroadcastRegistry::new(),
        seed_registry: ace_swarm::listen::SeedRegistry::new(),
        trackers: vec![],
        // Leave headroom so the next piece does not immediately evict the previous one.
        store: crate::store_policy::StorePolicy::with_seed_bytes(4 << 20),
        // No inbound listener in tests -> self-announce is a no-op (see the field doc);
        // keeps these tests offline/instant instead of hitting the network.
        inbound_peer_port: tokio::sync::watch::channel(None).1,
    });
    st
}

#[tokio::test]
async fn local_broadcast_plays_with_empty_discovery_and_inbound_disabled() {
    use crate::ace_provider::AceProvider;
    use crate::config::HlsConfig;
    use ace_swarm::resolve::infohash_hex;
    use ace_wire::identity::Identity;
    use futures::StreamExt;
    use std::sync::atomic::AtomicUsize;

    let mut st = broadcast_state();
    let broadcasts = st.broadcasts.as_ref().unwrap();
    let registry = broadcasts.registry.clone();
    let (broadcast, mut producer) = registry
        .acquire_producer(
            "synthetic-origin",
            &[],
            &broadcasts.seed_registry,
            broadcasts.store_bytes(),
            crate::broadcast::ProducerKind::RawPut,
        )
        .await
        .unwrap();
    let mut ingest = producer.open_ingest().unwrap();

    let discovery_runs = Arc::new(AtomicUsize::new(0));
    let mut provider = AceProvider::new(Arc::new(Identity::generate()), 0)
        .with_seed_registry(broadcasts.seed_registry.clone())
        .with_broadcast_registry(registry.clone());
    provider.test_live_discovery = Some(Arc::new({
        let runs = discovery_runs.clone();
        move |_, _| {
            runs.fetch_add(1, Ordering::Relaxed);
            Box::pin(async {})
        }
    }));
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(provider));
    st.manager = StreamManager::with_config(
        providers,
        32,
        HlsConfig {
            segment_duration_ms: 1,
            startup_segments: 1,
            ..Default::default()
        },
    );
    st.networks = vec!["ace".into()];
    st.experimental_ace_compat = true;
    st.resolve_content_ids_in_getstream = true;
    let manager = st.manager.clone();
    let app = router(st);

    let cid = infohash_hex(&broadcast.content_id);
    let hash = infohash_hex(&broadcast.infohash);
    tokio::time::timeout(Duration::from_secs(8), async {
        let cid_selector = format!("cid:{cid}");
        let local_ts = format!("/streams/ace/{cid_selector}.ts");

        // Open while the store is empty and deliver the first publication to the
        // already-connected viewer. The fixture fits in one short, signed piece.
        let response = send_get(&app, &local_ts).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body().into_data_stream();
        assert!(futures::poll!(body.next()).is_pending());
        ingest.push_bytes(FIXTURE).await.unwrap();
        ingest.finish().await.unwrap();
        drop(ingest);
        drop(producer);
        assert_eq!(body.next().await.unwrap().unwrap()[0], 0x47);
        drop(body);
        assert!(manager.stop("ace", &cid_selector).await);

        for (selector, manager_id, compat) in [
            (
                cid_selector.clone(),
                &cid_selector,
                format!("content_id={cid}"),
            ),
            (format!("ih:{hash}"), &hash, format!("infohash={hash}")),
        ] {
            let manifest = format!("/streams/ace/{selector}.m3u8");
            let response = send_get(&app, &manifest).await;
            assert_eq!(response.status(), StatusCode::OK);
            let playlist = response_text(response).await;
            let segment = resolved_segment_path(&manifest, &playlist);
            let response = send_get(&app, segment).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response_bytes(response).await[0], 0x47);
            assert!(manager.stop("ace", manager_id).await);

            for path in [
                format!("/streams/ace/{selector}.ts"),
                format!("/ace/getstream?{compat}"),
            ] {
                let response = send_get(&app, path).await;
                assert_eq!(response.status(), StatusCode::OK);
                let mut body = response.into_body().into_data_stream();
                assert_eq!(body.next().await.unwrap().unwrap()[0], 0x47);
                drop(body);
                assert!(manager.stop("ace", manager_id).await);
            }
        }

        let response = send_get(&app, local_ts).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body().into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap()[0], 0x47);
        registry.delete("synthetic-origin").await.unwrap();
        while let Some(chunk) = body.next().await {
            chunk.unwrap();
        }
    })
    .await
    .expect("local playback must deliver media without any peers");
    assert_eq!(discovery_runs.load(Ordering::Relaxed), 0);
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn broadcast_put_returns_404_when_disabled() {
    let resp = router(state()) // plain `state()`: broadcasts: None
        .oneshot(
            Request::put("/broadcast/x")
                .body(Body::from(vec![0u8; 4]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn broadcast_get_404s_until_minted_then_serves_the_transport_bytes() {
    let st = broadcast_state();
    let app = router(st);

    let resp = send_get(&app, "/broadcast/x").await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND, "not minted yet");

    let put_resp = app
        .clone()
        .oneshot(
            Request::put("/broadcast/x")
                .body(Body::from(vec![0x47u8; 8]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    let get_resp = app
        .oneshot(get_request("/broadcast/x", None))
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let body = response_bytes(get_resp).await;
    assert!(
        ace_wire::infohash::is_transport_file(&body),
        "GET /broadcast/{{name}} must serve real transport-file bytes"
    );
}

#[tokio::test]
async fn options51_raw_put_uses_the_named_profile() {
    let mut app_state = broadcast_state();
    let registry =
        crate::broadcast::BroadcastRegistry::new_with_options(std::collections::BTreeMap::from([
            (
                "synthetic-origin".to_owned(),
                crate::broadcast_options::BroadcastOptions {
                    title: Some("Synthetic title".to_owned()),
                    bitrate_bytes_per_sec: Some(500_000),
                    piece_length: Some(131_072),
                    quality: Some("HD".to_owned()),
                    categories: Some(vec![]),
                    register: false,
                    key_name: false,
                    key_label: None,
                },
            ),
        ]))
        .unwrap();
    app_state.broadcasts.as_mut().unwrap().registry = registry.clone();
    let app = router(app_state);
    let response = app
        .oneshot(
            Request::put("/broadcast/synthetic-origin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let broadcast = registry.get("synthetic-origin").await.unwrap();
    let decoded = ace_wire::transport::decode_transport(&broadcast.transport_bytes).unwrap();
    assert_eq!(decoded.name, "Synthetic title");
    assert_eq!(decoded.bitrate, Some(500_000));
    assert_eq!(decoded.piece_length, 131_072);
    assert_eq!(
        decoded.raw.get(b"quality").unwrap().as_bytes(),
        Some(b"HD".as_slice())
    );
    assert!(
        matches!(decoded.raw.get(b"categories"), Some(ace_wire::bencode::Bencode::List(items)) if items.is_empty())
    );
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn options51_raw_put_conflict_uses_the_existing_http_envelope() {
    let dir = crate::test_dir::TestDir::new("options51-http-conflict");
    let original = crate::broadcast::BroadcastRegistry::with_persist(
        &dir,
        crate::config::CacheType::Memory,
        std::path::PathBuf::new(),
    );
    original
        .mint(
            "synthetic-origin",
            &[],
            &ace_swarm::listen::SeedRegistry::new(),
            4 << 20,
        )
        .await
        .unwrap();
    original.shutdown().await.unwrap();

    let registry = crate::broadcast::BroadcastRegistry::with_persist_and_options(
        &dir,
        crate::config::CacheType::Memory,
        std::path::PathBuf::new(),
        std::collections::BTreeMap::from([(
            "synthetic-origin".to_owned(),
            crate::broadcast_options::BroadcastOptions {
                title: Some("Conflicting synthetic title".to_owned()),
                ..Default::default()
            },
        )]),
    )
    .unwrap();
    let mut app_state = broadcast_state();
    app_state.broadcasts.as_mut().unwrap().registry = registry.clone();
    let response = router(app_state)
        .oneshot(
            Request::put("/broadcast/synthetic-origin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let body = response_bytes(response).await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({"error":{"code":"broadcast_options_conflict"}})
    );
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn broadcast_put_mints_and_serves_via_the_shared_seed_registry() {
    let st = broadcast_state();
    let seed_registry = st.broadcasts.as_ref().unwrap().seed_registry.clone();
    // Hold the `BroadcastRegistry` Arc alive for the test's duration too: its `by_name` map
    // now anchors each broadcast's `SeedLease` (Task 5), and `app.oneshot(..)` consumes (and
    // drops) the whole router — including its `AppState` clone — after each request.
    let _registry = st.broadcasts.as_ref().unwrap().registry.clone();
    let app = router(st);

    // A run of 188-byte packets each starting with the TS sync byte (0x47) — enough of
    // them, past TsResync's one-packet lookahead, to yield >= CHUNK_LENGTH bytes of
    // sync-locked output for the chunker.
    const TS_PACKET_LEN: usize = 188;
    let packets_needed = CHUNK_LENGTH.div_ceil(TS_PACKET_LEN as u64) as usize + 1;
    let mut body = Vec::with_capacity(packets_needed * TS_PACKET_LEN);
    for i in 0..packets_needed {
        body.push(0x47);
        body.extend(std::iter::repeat_n((i % 256) as u8, TS_PACKET_LEN - 1));
    }
    let resp = app
        .oneshot(
            Request::put("/broadcast/mychan")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json: serde_json::Value = response_json(resp).await;
    let infohash_hex = json["infohash"].as_str().unwrap().to_string();
    assert_eq!(infohash_hex.len(), 40, "a 20-byte infohash, hex-encoded");
    let content_id_hex = json["content_id"].as_str().unwrap().to_string();
    assert_eq!(
        content_id_hex.len(),
        40,
        "a 20-byte content-id, hex-encoded"
    );
    assert_eq!(json["name"], "mychan");

    // The minted infohash must be immediately servable via the shared registry (S1/S2's
    // existing serve path) — confirming the wiring, not just the HTTP response shape.
    let mut infohash = [0u8; 20];
    for i in 0..20 {
        infohash[i] = u8::from_str_radix(&infohash_hex[i * 2..i * 2 + 2], 16).unwrap();
    }
    let mut content_id = [0u8; 20];
    for i in 0..20 {
        content_id[i] = u8::from_str_radix(&content_id_hex[i * 2..i * 2 + 2], 16).unwrap();
    }
    assert!(seed_registry.serves(&infohash));
    assert!(seed_registry.serves(&content_id));

    // Give the background ingest task a moment to process the body. It's short (well
    // under a full 1 MiB piece), so this reaches the store via `SigningChunker::flush`'s
    // short-final-piece path (see `ace_wire::signing_chunker`), not a full-piece `push`.
    for _ in 0..50 {
        if seed_registry
            .get(&infohash)
            .unwrap()
            .lock()
            .await
            .chunk(0, 0)
            .is_some()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        seed_registry
            .get(&infohash)
            .unwrap()
            .lock()
            .await
            .chunk(0, 0)
            .is_some(),
        "ingested bytes must reach the piece store as chunk (0, 0)"
    );
}

#[tokio::test]
async fn ingested_piece_carries_a_real_verifiable_signature() {
    // A full 1 MiB piece's worth of body (piece_length - signature_len of real TS-shaped
    // content) so the ingest goes through SigningChunker's ordinary `push` path (a
    // complete, signed piece), not the short-final-piece `flush` path the other test
    // covers. Proves the actual B0 signing crack end to end through the real HTTP ingest
    // handler, not just the unit-level SigningChunker tests.
    let st = broadcast_state();
    let seed_registry = st.broadcasts.as_ref().unwrap().seed_registry.clone();
    let registry = st.broadcasts.as_ref().unwrap().registry.clone();
    let app = router(st);

    const TS_PACKET_LEN: usize = 188;
    let payload_capacity = (PIECE_LENGTH - 96) as usize; // 96 = 768-bit RSA signature_len
    let packets_needed = payload_capacity.div_ceil(TS_PACKET_LEN) + 1;
    let mut body = Vec::with_capacity(packets_needed * TS_PACKET_LEN);
    for i in 0..packets_needed {
        body.push(0x47);
        body.extend(std::iter::repeat_n((i % 256) as u8, TS_PACKET_LEN - 1));
    }
    let resp = app
        .oneshot(
            Request::put("/broadcast/bigchan")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json: serde_json::Value = response_json(resp).await;
    let infohash_hex = json["infohash"].as_str().unwrap().to_string();
    let mut infohash = [0u8; 20];
    for i in 0..20 {
        infohash[i] = u8::from_str_radix(&infohash_hex[i * 2..i * 2 + 2], 16).unwrap();
    }

    // Wait for piece 0 to fully complete (all chunks present).
    for _ in 0..500 {
        if seed_registry
            .get(&infohash)
            .unwrap()
            .lock()
            .await
            .has_piece(0)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let store = seed_registry.get(&infohash).unwrap();
    let guard = store.lock().await;
    if !guard.has_piece(0) {
        let window = guard.window();
        panic!("piece 0 never completed; store window = {window:?}");
    }
    let piece_header = guard
        .piece_header(0)
        .expect("ingest records a live piece header");
    assert_ne!(
        piece_header, [0u8; 8],
        "broadcast-originated pieces must not serve the old zero header placeholder"
    );
    assert!(
        f64::from_be_bytes(piece_header) > 1_700_000_000.0,
        "live piece header should decode as a modern Unix timestamp"
    );
    let chunks_per_piece = guard.chunks_per_piece();
    let mut piece_bytes = Vec::with_capacity(PIECE_LENGTH as usize);
    for c in 0..chunks_per_piece {
        piece_bytes.extend_from_slice(&guard.chunk(0, c).unwrap());
    }
    drop(guard);

    let bc = registry.get("bigchan").await.unwrap();
    let sig_len = bc.auth.signature_len();
    let (payload, sig) = ace_wire::live_auth::split_piece(&piece_bytes, sig_len).unwrap();
    assert!(
        ace_wire::live_auth::verify_piece(&bc.auth.pubkey_der(), payload, sig),
        "the ingested piece's embedded signature must verify against the broadcast's own pubkey"
    );
}

#[test]
fn broadcast_name_validation_rejects_traversal_and_junk() {
    assert!(crate::broadcast::valid_broadcast_name("news"));
    assert!(crate::broadcast::valid_broadcast_name("sports-2.hd_1"));
    assert!(!crate::broadcast::valid_broadcast_name(""));
    assert!(!crate::broadcast::valid_broadcast_name("."));
    assert!(!crate::broadcast::valid_broadcast_name(".."));
    assert!(!crate::broadcast::valid_broadcast_name("../etc/passwd"));
    assert!(!crate::broadcast::valid_broadcast_name("a/b"));
    assert!(!crate::broadcast::valid_broadcast_name("has space"));
    assert!(!crate::broadcast::valid_broadcast_name(&"x".repeat(65)));
}

#[tokio::test]
async fn broadcast_put_and_delete_reject_invalid_names_with_400() {
    let app = router(broadcast_state());
    let put = app
        .clone()
        .oneshot(
            Request::put("/broadcast/bad%2Fname")
                .body(Body::from(vec![0x47u8; 8]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::BAD_REQUEST);
    let del = app
        .oneshot(
            Request::delete("/broadcast/bad%2Fname")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn broadcast_delete_purges_and_is_idempotent() {
    let st = broadcast_state();
    let seed_registry = st.broadcasts.as_ref().unwrap().seed_registry.clone();
    let app = router(st);

    // Mint it.
    let put = app
        .clone()
        .oneshot(
            Request::put("/broadcast/gone")
                .body(Body::from(vec![0x47u8; 8]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);
    let json: serde_json::Value = response_json(put).await;
    let ih_hex = json["infohash"].as_str().unwrap();
    let mut infohash = [0u8; 20];
    for i in 0..20 {
        infohash[i] = u8::from_str_radix(&ih_hex[i * 2..i * 2 + 2], 16).unwrap();
    }
    assert!(seed_registry.serves(&infohash));

    // Delete it -> 204, no longer served, GET 404s.
    let del = app
        .clone()
        .oneshot(
            Request::delete("/broadcast/gone")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::NO_CONTENT);
    assert!(
        !seed_registry.serves(&infohash),
        "no longer served after delete"
    );
    let get = send_get(&app, "/broadcast/gone").await;
    assert_eq!(get.status(), StatusCode::NOT_FOUND);

    // Deleting again is idempotent.
    let del2 = app
        .oneshot(
            Request::delete("/broadcast/gone")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del2.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn private_broadcast_never_constructs_public_announcers() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for private in [false, true] {
        let state = broadcast_state();
        let mut bs = state.broadcasts.unwrap();
        if private {
            bs.peer_policy =
                ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234"))
                    .unwrap();
        }
        bs.inbound_peer_port = tokio::sync::watch::channel(Some(1234)).1;
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        bs.registry.set_test_announcer(Arc::new(move |_, _| {
            seen.fetch_add(1, Ordering::Relaxed);
            Box::pin(std::future::pending())
        }));
        bs.mint("policy-fixture").await.unwrap();
        bs.ensure_announcing("policy-fixture").await.unwrap();
        let constructed = calls.load(Ordering::Relaxed);
        bs.close_admissions();
        tokio::time::timeout(Duration::from_secs(1), bs.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(constructed, if private { 0 } else { 2 });
    }
}

async fn post_register(app: &Router, name: &str) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(
            Request::post(format!("/broadcast/{name}/register"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    (status, response_json(response).await)
}

/// A registrar that answers `id` once `release` is set, counting its calls. Never networked.
fn gated_registrar(
    registry: &crate::broadcast::BroadcastRegistry,
    id: [u8; 20],
) -> (
    Arc<std::sync::atomic::AtomicUsize>,
    tokio::sync::watch::Sender<bool>,
) {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (release, gate) = tokio::sync::watch::channel(false);
    let counter = calls.clone();
    registry.set_registrar(Arc::new(move |_| -> crate::broadcast::RegistrarFuture {
        counter.fetch_add(1, Ordering::SeqCst);
        let mut gate = gate.clone();
        Box::pin(async move {
            let _ = gate.wait_for(|open| *open).await;
            Ok(id)
        })
    }));
    (calls, release)
}

#[tokio::test]
async fn broadcast_register_route_is_guarded_like_the_other_broadcast_routes() {
    let disabled = router(state());
    let (status, body) = post_register(&disabled, "x").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "broadcasts_disabled");

    let app = router(broadcast_state());
    let (status, body) = post_register(&app, "bad%20name").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_name");
    let (status, body) = post_register(&app, "never-minted").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "broadcast_not_found");
    let get = app
        .oneshot(get_request("/broadcast/x/register", None))
        .await
        .unwrap();
    assert_eq!(get.status(), StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn broadcast_register_saves_intent_and_waits_until_announcing() {
    // No inbound port, so the broadcast never announces: the POST only saves the intent.
    let st = broadcast_state();
    let registry = st.broadcasts.as_ref().unwrap().registry.clone();
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending())));
    let (calls, _release) = gated_registrar(&registry, [0x5a; 20]);
    let app = router(st);
    let put = app
        .clone()
        .oneshot(
            Request::put("/broadcast/synthetic-idle")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);
    let (status, body) = post_register(&app, "synthetic-idle").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body["catalog_content_id"], serde_json::Value::Null);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "not announcing: nothing sent"
    );
    assert!(registry
        .get("synthetic-idle")
        .await
        .unwrap()
        .cursor
        .register_intent());
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn broadcast_register_returns_202_then_200_and_starts_one_registration() {
    const CATALOG_ID: [u8; 20] = [0x5a; 20];
    let mut st = broadcast_state();
    // An inbound port makes the PUT start announcing, so the POST registers at once.
    st.broadcasts.as_mut().unwrap().inbound_peer_port = tokio::sync::watch::channel(Some(1234)).1;
    let registry = st.broadcasts.as_ref().unwrap().registry.clone();
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending())));
    let (calls, release) = gated_registrar(&registry, CATALOG_ID);
    let app = router(st);
    let put = app
        .clone()
        .oneshot(
            Request::put("/broadcast/synthetic-reg")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);

    for _ in 0..2 {
        let (status, body) = post_register(&app, "synthetic-reg").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(
            body,
            json!({"name": "synthetic-reg", "catalog_content_id": null})
        );
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "one registration task");

    release.send_replace(true);
    let bc = registry.get("synthetic-reg").await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while registry.catalog_content_id(&bc.content_id).is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let (status, body) = post_register(&app, "synthetic-reg").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["catalog_content_id"], hex::encode(CATALOG_ID));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // DELETE retires the identity, and with it the intent.
    let del = app
        .clone()
        .oneshot(
            Request::delete("/broadcast/synthetic-reg")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::NO_CONTENT);
    let (status, _) = post_register(&app, "synthetic-reg").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Re-creating the name mints a new identity with no saved intent and no catalog id.
    let put = app
        .clone()
        .oneshot(
            Request::put("/broadcast/synthetic-reg")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);
    let body: serde_json::Value = response_json(put).await;
    assert_eq!(body["catalog_content_id"], serde_json::Value::Null);
    let fresh = registry.get("synthetic-reg").await.unwrap();
    assert_ne!(fresh.content_id, bc.content_id, "new identity");
    assert!(!fresh.cursor.register_intent());
    assert_eq!(registry.catalog_content_id(&fresh.content_id), None);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the new identity does not register"
    );
    registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn broadcast_register_is_refused_in_private_mode() {
    let st = broadcast_state();
    let mut bs = st.broadcasts.clone().unwrap();
    bs.peer_policy =
        ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234")).unwrap();
    let (calls, _release) = gated_registrar(&bs.registry, [0x5a; 20]);
    bs.mint("synthetic-private").await.unwrap();
    let mut st = st;
    st.broadcasts = Some(bs.clone());
    let app = router(st);
    let (status, body) = post_register(&app, "synthetic-private").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], "catalog_disabled_in_private_mode");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let bc = bs.registry.get("synthetic-private").await.unwrap();
    assert!(!bc.cursor.register_intent(), "refusal saves no intent");
    bs.registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn broadcast_register_refuses_cross_site_browser_requests() {
    let mut st = broadcast_state();
    st.broadcasts.as_mut().unwrap().inbound_peer_port = tokio::sync::watch::channel(Some(1234)).1;
    let registry = st.broadcasts.as_ref().unwrap().registry.clone();
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending())));
    let (calls, _release) = gated_registrar(&registry, [0x5a; 20]);
    let bs = st.broadcasts.as_ref().unwrap();
    bs.mint("synthetic-csrf").await.unwrap();
    bs.ensure_announcing("synthetic-csrf").await.unwrap();
    let app = router(st);
    let post = |origin: Option<&'static str>| {
        let mut request = Request::post("/broadcast/synthetic-csrf/register")
            .header(header::HOST, "127.0.0.1:6878");
        if let Some(origin) = origin {
            request = request.header(header::ORIGIN, origin);
        }
        let app = app.clone();
        async move {
            let response = app
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let body = response_bytes(response).await;
            (
                status,
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            )
        }
    };

    for origin in ["http://evil.example", "null", "http://127.0.0.1:9999"] {
        let (status, body) = post(Some(origin)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{origin}");
        assert_eq!(body["error"]["code"], "cross_origin");
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0, "no registration started");
    let bc = registry.get("synthetic-csrf").await.unwrap();
    assert!(!bc.cursor.register_intent(), "refusal saves no intent");

    // Same-origin browser requests and native clients without Origin are accepted.
    let (status, _) = post(Some("http://127.0.0.1:6878")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = post(None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    registry.shutdown().await.unwrap();
}

/// Sends one request and returns the status, `Content-Type` and the exact body bytes.
async fn raw_response(
    app: &Router,
    request: Request<Body>,
) -> (StatusCode, Option<String>, axum::body::Bytes) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|v| v.to_str().unwrap().to_string());
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, content_type, body)
}

#[tokio::test]
async fn broadcast_routes_pin_exact_guard_status_codes_and_bodies() {
    fn request(method: &str, uri: &str) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    }
    let json = Some("application/json".to_string());
    let disabled_body = br#"{"error":{"code":"broadcasts_disabled"}}"#.as_slice();
    let invalid_body = br#"{"error":{"code":"invalid_name"}}"#.as_slice();
    let guarded = [
        ("PUT", "/broadcast/{}"),
        ("DELETE", "/broadcast/{}"),
        ("GET", "/broadcast/{}/key-name"),
        ("POST", "/broadcast/{}/register"),
    ];

    // Disabled: the name is validated before the enabled state.
    let disabled = router(state());
    for (method, path) in guarded {
        let (status, content_type, body) =
            raw_response(&disabled, request(method, &path.replace("{}", "x"))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
        assert_eq!(content_type, json, "{method} {path}");
        assert_eq!(&body[..], disabled_body, "{method} {path}");
        let (status, content_type, body) = raw_response(
            &disabled,
            request(method, &path.replace("{}", "bad%20name")),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {path}");
        assert_eq!(content_type, json, "{method} {path}");
        assert_eq!(&body[..], invalid_body, "{method} {path}");
    }
    // The cross-site check precedes both name and enabled checks on register.
    let (status, content_type, body) = raw_response(
        &disabled,
        Request::post("/broadcast/bad%20name/register")
            .header(header::HOST, "127.0.0.1:6878")
            .header(header::ORIGIN, "http://evil.example")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(content_type, json);
    assert_eq!(&body[..], br#"{"error":{"code":"cross_origin"}}"#);

    // The transport route is a bare 404: no name validation, no JSON, no body.
    for name in ["x", "bad%20name"] {
        let (status, content_type, body) =
            raw_response(&disabled, request("GET", &format!("/broadcast/{name}"))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{name}");
        assert_eq!(content_type, None, "{name}");
        assert!(body.is_empty(), "{name}");
    }

    let app = router(broadcast_state());
    for name in ["never-minted", "bad%20name"] {
        let (status, content_type, body) =
            raw_response(&app, request("GET", &format!("/broadcast/{name}"))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{name}");
        assert_eq!(content_type, None, "{name}");
        assert!(body.is_empty(), "{name}");
    }
    let (status, content_type, body) =
        raw_response(&app, request("GET", "/broadcast/never-minted/key-name")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(content_type, json);
    assert_eq!(&body[..], br#"{"error":{"code":"broadcast_not_found"}}"#);
    let (status, _, body) = raw_response(
        &app,
        Request::put("/broadcast/no-key")
            .body(Body::from(vec![0x47u8; 8]))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let (status, content_type, body) =
        raw_response(&app, request("GET", "/broadcast/no-key/key-name")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(content_type, json);
    assert_eq!(
        &body[..],
        br#"{"error":{"code":"key_name_not_configured"}}"#
    );
    let (status, content_type, body) =
        raw_response(&app, request("POST", "/broadcast/never-minted/register")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(content_type, json);
    assert_eq!(&body[..], br#"{"error":{"code":"broadcast_not_found"}}"#);
}

#[tokio::test]
async fn list702_disabled_answers_broadcasts_disabled() {
    let app = router(state()); // broadcasts: None
    let resp = send_get(&app, "/broadcasts").await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response_json(resp).await,
        serde_json::json!({"error":{"code":"broadcasts_disabled"}})
    );
}

#[tokio::test]
async fn list702_empty_registry_lists_nothing() {
    let app = router(broadcast_state());
    let resp = send_get(&app, "/broadcasts").await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        response_json(resp).await,
        serde_json::json!({"broadcasts": []})
    );
}

#[tokio::test]
async fn list702_private_mode_reports_catalog_disabled() {
    let st = broadcast_state();
    let bs = st.broadcasts.clone().unwrap();
    bs.registry.set_catalog_allowed(false);
    bs.mint("private-one").await.unwrap();
    let app = router(st);
    let body = response_json(send_get(&app, "/broadcasts").await).await;
    let item = &body["broadcasts"][0];
    assert_eq!(item["name"], "private-one");
    assert_eq!(item["catalog"], "disabled");
    assert_eq!(item["catalog_content_id"], serde_json::Value::Null);
    bs.registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn peers742_lists_served_peers_and_counts_them() {
    let st = broadcast_state();
    let bs = st.broadcasts.clone().unwrap();
    let b = bs.mint("served").await.unwrap();
    // One peer served under the infohash, one under the content id, as inbound admission
    // registers them.
    let by_infohash = bs.seed_registry.coordinator_for(&b.infohash, 4).unwrap();
    let by_content_id = bs.seed_registry.coordinator_for(&b.content_id, 4).unwrap();
    let (first, _rx1) = by_infohash.join();
    let uploaded = by_infohash.track(first, [192, 0, 2, 10]);
    uploaded.fetch_add(2048, std::sync::atomic::Ordering::Relaxed);
    by_infohash.set_interested(first, true);
    let (second, _rx2) = by_content_id.join();
    by_content_id.track(second, [192, 0, 2, 11]);
    let app = router(st);

    let list = response_json(send_get(&app, "/broadcasts").await).await;
    assert_eq!(list["broadcasts"][0]["peers"], 2);

    let resp = send_get(&app, "/broadcast/served/peers").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = response_json(resp).await;
    assert_eq!(body["name"], "served");
    let peers = body["peers"].as_array().unwrap();
    assert_eq!(peers.len(), 2);
    let served = peers
        .iter()
        .find(|peer| peer["address"] == "192.0.2.10")
        .expect("infohash peer");
    assert_eq!(served["uploaded"], 2048);
    assert_eq!(served["peer_interested"], true);
    assert_eq!(served["am_choking"], false);
    assert_eq!(served["upload_rate"], serde_json::Value::Null);
    assert_eq!(served["client"]["version"], serde_json::Value::Null);
    assert!(served["connected_ms"].is_u64());
    assert!(peers.iter().any(|peer| peer["address"] == "192.0.2.11"));

    bs.registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn traffic744_lists_ingested_and_uploaded_bytes() {
    let st = broadcast_state();
    let bs = st.broadcasts.clone().unwrap();
    let b = bs.mint("traffic").await.unwrap();
    b.traffic.add_ingested(9_400);
    // Served under both keys; one connection has already left, and its bytes still count.
    let by_infohash = bs.seed_registry.coordinator_for(&b.infohash, 4).unwrap();
    let by_content_id = bs.seed_registry.coordinator_for(&b.content_id, 4).unwrap();
    let (gone, _rx1) = by_infohash.join();
    by_infohash
        .track(gone, [192, 0, 2, 20])
        .fetch_add(2_048, std::sync::atomic::Ordering::Relaxed);
    by_infohash.leave(gone);
    let (here, _rx2) = by_content_id.join();
    by_content_id
        .track(here, [192, 0, 2, 21])
        .fetch_add(1_000, std::sync::atomic::Ordering::Relaxed);
    let app = router(st);

    let item = response_json(send_get(&app, "/broadcasts").await).await["broadcasts"][0].clone();
    assert_eq!(item["peers"], 1);
    assert_eq!(item["ingested"], 9_400);
    assert_eq!(item["uploaded"], 3_048);
    // The first read only takes the rate baselines.
    assert_eq!(item["ingest_rate"], serde_json::Value::Null);
    assert_eq!(item["upload_rate"], serde_json::Value::Null);

    bs.registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn traffic745_counts_broadcasts_and_keeps_them_after_delete() {
    let st = broadcast_state();
    let bs = st.broadcasts.clone().unwrap();
    let traffic = Arc::new(crate::traffic::EngineTraffic::default());
    traffic.attach(bs.seed_registry.clone(), Some(&bs.registry));
    bs.registry.set_traffic(traffic.clone());
    let no_sessions = std::iter::empty::<&crate::session::StreamSession>;
    let b = bs.mint("traffic745").await.unwrap();
    b.traffic.add_ingested(9_400);
    let coordinator = bs.seed_registry.coordinator_for(&b.content_id, 4).unwrap();
    let (peer, _rx) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 30]);
    sent.fetch_add(1_000, std::sync::atomic::Ordering::Relaxed);
    let report = traffic.read(no_sessions());
    assert_eq!(report.broadcast.downloaded, 9_400);
    assert_eq!(report.broadcast.uploaded, 1_000);
    assert_eq!(report.played.uploaded, 0);
    // More traffic, then the broadcast is deleted: its last bytes fold in once.
    b.traffic.add_ingested(600);
    sent.fetch_add(500, std::sync::atomic::Ordering::Relaxed);
    bs.registry.delete("traffic745").await.unwrap();
    let report = traffic.read(no_sessions());
    assert_eq!(report.broadcast.downloaded, 10_000);
    assert_eq!(report.broadcast.uploaded, 1_500);
    assert_eq!(report.total.uploaded, 1_500);
    b.traffic.add_ingested(1);
    assert_eq!(traffic.read(no_sessions()).broadcast.downloaded, 10_000);
    bs.registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn uptime749_reports_producer_attach_time_and_restarts_on_reconnect() {
    let st = broadcast_state();
    let bs = st.broadcasts.clone().unwrap();
    bs.mint("uptime").await.unwrap();
    let app = router(st);
    let ingesting_ms = |body: serde_json::Value| body["broadcasts"][0]["ingesting_ms"].clone();

    // Idle: no producer, no uptime.
    let body = response_json(send_get(&app, "/broadcasts").await).await;
    assert_eq!(body["broadcasts"][0]["state"], "idle");
    assert_eq!(ingesting_ms(body), serde_json::Value::Null);

    let first = bs
        .acquire_producer("uptime", crate::broadcast::ProducerKind::RawPut)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let body = response_json(send_get(&app, "/broadcasts").await).await;
    assert_eq!(body["broadcasts"][0]["state"], "ingesting");
    let attached = ingesting_ms(body).as_u64().expect("uptime while ingesting");
    assert!(attached >= 60, "uptime {attached} counts from the attach");

    // Detach: back to idle and null.
    drop(first);
    let body = response_json(send_get(&app, "/broadcasts").await).await;
    assert_eq!(body["broadcasts"][0]["state"], "idle");
    assert_eq!(ingesting_ms(body), serde_json::Value::Null);

    // A producer that reconnects starts over.
    let _second = bs
        .acquire_producer("uptime", crate::broadcast::ProducerKind::Rtmp)
        .await
        .unwrap();
    let body = response_json(send_get(&app, "/broadcasts").await).await;
    let restarted = ingesting_ms(body).as_u64().expect("uptime after reconnect");
    assert!(
        restarted < attached,
        "{restarted} restarts below {attached}"
    );

    bs.registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn peers742_hides_addresses_in_private_mode() {
    let mut st = broadcast_state();
    if let Some(bs) = st.broadcasts.as_mut() {
        bs.peer_policy =
            ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234")).unwrap();
    }
    let bs = st.broadcasts.clone().unwrap();
    let b = bs.mint("private-peers").await.unwrap();
    let coordinator = bs.seed_registry.coordinator_for(&b.infohash, 4).unwrap();
    let (id, _rx) = coordinator.join();
    coordinator.track(id, [192, 0, 2, 12]);
    let app = router(st);
    let body = response_json(send_get(&app, "/broadcast/private-peers/peers").await).await;
    assert_eq!(body["peers"][0]["address"], serde_json::Value::Null);
    bs.registry.shutdown().await.unwrap();
}

#[tokio::test]
async fn peers742_unknown_and_disabled() {
    let app = router(broadcast_state());
    let resp = send_get(&app, "/broadcast/never-minted/peers").await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response_json(resp).await,
        serde_json::json!({"error":{"code":"broadcast_not_found"}})
    );
    let resp = send_get(&router(state()), "/broadcast/x/peers").await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response_json(resp).await,
        serde_json::json!({"error":{"code":"broadcasts_disabled"}})
    );
    let resp = send_get(&app, "/broadcast/bad%20name/peers").await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}
