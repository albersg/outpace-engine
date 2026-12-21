use super::*;
use crate::cast::CastService;

fn cast_app(bind: &str) -> (Router, Arc<CastService>) {
    let cast = Arc::new(CastService::new());
    cast.set_http_bind(bind.parse().unwrap());
    let app = router_with_services(state(), None, Some(cast.clone()));
    (app, cast)
}

async fn send(
    app: &Router,
    method: &str,
    uri: &str,
    body: &str,
) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response_bytes_limited(response, usize::MAX).await;
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

#[tokio::test]
async fn cast_routes_are_absent_unless_enabled() {
    let app = router(state());
    for (method, uri) in [
        ("GET", "/cast/targets"),
        ("POST", "/cast/targets/abc/play"),
        ("POST", "/cast/targets/abc/stop"),
        ("GET", "/cast/targets/abc/status"),
        ("GET", "/cast/s/abc.ts"),
    ] {
        assert_eq!(
            send(&app, method, uri, "").await.0,
            StatusCode::NOT_FOUND,
            "{uri}"
        );
    }
}

#[tokio::test]
async fn play_on_a_loopback_bind_is_a_clear_conflict() {
    let (app, _) = cast_app("127.0.0.1:6878");
    let (status, body) = send(
        &app,
        "POST",
        "/cast/targets/abc/play",
        r#"{"network":"test","id":"x"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "loopback_bind");
    assert!(body["message"].as_str().unwrap().contains("OUTPACE_BIND"));
}

#[tokio::test]
async fn play_validates_the_request_before_contacting_a_renderer() {
    let (app, _) = cast_app("192.168.1.2:6878");
    for (body, code) in [
        ("not json", "invalid_request"),
        (r#"{"network":"nope","id":"x"}"#, "unknown_network"),
        (r#"{"network":"test","id":"../x"}"#, "invalid_id"),
        (r#"{"network":"test","id":""}"#, "invalid_id"),
    ] {
        let (status, json) = send(&app, "POST", "/cast/targets/abc/play", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(json["error"], code, "{body}");
    }
    let (status, json) = send(
        &app,
        "POST",
        "/cast/targets/abc/play",
        r#"{"network":"test","id":"x"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json["error"], "unknown_target");
    for (method, uri) in [
        ("POST", "/cast/targets/abc/stop"),
        ("GET", "/cast/targets/abc/status"),
    ] {
        let (status, json) = send(&app, method, uri, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(json["error"], "unknown_target");
    }
}

#[tokio::test]
async fn cast_stream_serves_the_shared_session_and_counts_the_fetch() {
    let (app, cast) = cast_app("192.168.1.2:6878");
    assert_eq!(
        send(&app, "GET", "/cast/s/0000.ts", "").await.0,
        StatusCode::NOT_FOUND
    );
    let renderer = crate::cast::test_support::target("t1", "127.0.0.1:9".parse().unwrap());
    let token = cast.insert_cast_for_test(renderer, "test", "abc");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/cast/s/{token}.ts"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "video/mp2t");
    assert_eq!(response.headers()["transfermode.dlna.org"], "Streaming");
    let (active, guard) = cast.open_stream(&token).unwrap();
    drop(guard);
    assert_eq!(
        active.connections(),
        1,
        "the open response holds one connection"
    );
    drop(response);
    assert_eq!(active.connections(), 0);
}

#[tokio::test]
async fn play_starts_the_stream_then_drives_the_renderer() {
    let (addr, renderer) = crate::cast::tests::fake_renderer(vec![
        (200, crate::cast::tests::OK),
        (200, crate::cast::tests::OK),
    ])
    .await;
    let (app, cast) = cast_app("192.168.1.2:6878");
    cast.insert_target_for_test(crate::cast::test_support::target("t1", addr));
    let (status, json) = send(
        &app,
        "POST",
        "/cast/targets/t1/play",
        r#"{"network":"test","id":"abc"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(json["target"], "t1");
    assert_eq!(json["network"], "test");
    assert_eq!(json["id"], "abc");
    let url = json["url"].as_str().unwrap();
    assert!(url.starts_with("http://192.168.1.2:6878/cast/s/") && url.ends_with(".ts"));
    let actions: Vec<_> = renderer
        .await
        .unwrap()
        .into_iter()
        .map(|(a, _)| a)
        .collect();
    assert_eq!(actions.len(), 2);
    assert!(actions[0].ends_with("#SetAVTransportURI\""));
    assert!(actions[1].ends_with("#Play\""));
}

/// An `ace` provider that opens any id, so a cast of a `key:` name needs no DHT.
struct AnyAceId;

#[async_trait]
impl StreamProvider for AnyAceId {
    fn network(&self) -> &'static str {
        "ace"
    }
    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        TestProvider { chunks: 1_000 }.open(id).await
    }
}

#[tokio::test]
async fn play_accepts_key_names_whose_label_has_a_dot() {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(AnyAceId));
    let mut st = state();
    st.manager = StreamManager::new(registry);
    st.networks = vec!["ace".into()];
    let cast = Arc::new(CastService::new());
    cast.set_http_bind("192.168.1.2:6878".parse().unwrap());
    let app = router_with_services(st, None, Some(cast.clone()));
    let key = hex::encode(ace_resolve::bundle::public_key(&[7; 32]));
    let route_id = format!("key:{key}~live.hd");
    // Both spellings the stream routes take: `~` and a (decoded) `/` before the label, with
    // or without the `.ts` suffix.
    for (n, id) in [
        route_id.clone(),
        format!("key:{key}/live.hd"),
        format!("key:{key}~live.hd.ts"),
    ]
    .into_iter()
    .enumerate()
    {
        let (addr, renderer) = crate::cast::tests::fake_renderer(vec![
            (200, crate::cast::tests::OK),
            (200, crate::cast::tests::OK),
        ])
        .await;
        let target = format!("t{n}");
        cast.insert_target_for_test(crate::cast::test_support::target(&target, addr));
        let body = json!({ "network": "ace", "id": id }).to_string();
        let uri = format!("/cast/targets/{target}/play");
        let (status, json) = send(&app, "POST", &uri, &body).await;
        assert_eq!(status, StatusCode::OK, "{id}: {json}");
        assert_eq!(json["id"], route_id.as_str(), "{id}");
        assert_eq!(renderer.await.unwrap().len(), 2, "{id}");
    }
    // A dot is still refused outside a key name, and a key name is still checked in full.
    for id in [
        "live.hd".to_string(),
        "../x".to_string(),
        format!("key:{key}~Live.hd"),
        format!("key:{key}~.hd"),
        format!("key:{key}/../x"),
    ] {
        let body = json!({ "network": "ace", "id": id }).to_string();
        let (status, json) = send(&app, "POST", "/cast/targets/t0/play", &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{id}");
        assert_eq!(json["error"], "invalid_id", "{id}");
    }
}

#[tokio::test]
async fn cast_stream_answers_head_and_routes_check_the_method() {
    let (app, cast) = cast_app("192.168.1.2:6878");
    let renderer = crate::cast::test_support::target("t1", "127.0.0.1:9".parse().unwrap());
    let token = cast.insert_cast_for_test(renderer, "test", "abc");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("HEAD")
                .uri(format!("/cast/s/{token}.ts"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "video/mp2t");
    drop(response);
    for (method, uri) in [
        ("GET", "/cast/targets/t1/play".to_string()),
        ("POST", "/cast/targets".to_string()),
        ("DELETE", "/cast/targets/t1/stop".to_string()),
        ("GET", format!("/cast/s/{token}")),
        ("GET", "/cast/targets/t1/play/extra".to_string()),
    ] {
        assert_eq!(
            send(&app, method, &uri, "").await.0,
            StatusCode::NOT_FOUND,
            "{method} {uri}"
        );
    }
}

#[tokio::test]
async fn renderer_control_refuses_cross_site_and_non_json_requests() {
    let (app, _) = cast_app("192.168.1.2:6878");
    let request = |origin: Option<&str>, content_type: &str, uri: &str| {
        let mut builder = Request::builder()
            .method("POST")
            .uri(uri)
            .header("host", "192.168.1.2:6878")
            .header("content-type", content_type);
        if let Some(origin) = origin {
            builder = builder.header("origin", origin);
        }
        builder
            .body(Body::from(r#"{"network":"test","id":"x"}"#))
            .unwrap()
    };
    for (origin, uri) in [
        ("http://evil.example", "/cast/targets/abc/play"),
        ("null", "/cast/targets/abc/stop"),
        ("http://192.168.1.2:9999", "/cast/targets/abc/stop"),
    ] {
        let response = app
            .clone()
            .oneshot(request(Some(origin), "application/json", uri))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{origin} {uri}");
    }
    // Same-origin (the web UI) and no Origin (native clients) pass the check.
    for origin in [Some("http://192.168.1.2:6878"), None] {
        let response = app
            .clone()
            .oneshot(request(
                origin,
                "application/json",
                "/cast/targets/abc/play",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{origin:?}");
    }
    // A form-style body never reaches the JSON parser.
    let response = app
        .clone()
        .oneshot(request(None, "text/plain", "/cast/targets/abc/play"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn typed_start_errors_map_to_cast_codes_without_diagnostics() {
    for (error, status, code) in [
        (
            ProviderError::NoPeers("d".into()),
            StatusCode::NOT_FOUND,
            "no_peers",
        ),
        (
            ProviderError::Network("d".into()),
            StatusCode::BAD_GATEWAY,
            "network",
        ),
        (
            ProviderError::UnresolvableNetwork("d".into()),
            StatusCode::BAD_GATEWAY,
            "network",
        ),
        (
            ProviderError::ResolverBusy("d".into()),
            StatusCode::SERVICE_UNAVAILABLE,
            "capacity_exhausted",
        ),
        (
            ProviderError::Backend("d".into()),
            StatusCode::NOT_FOUND,
            "stream_not_found",
        ),
    ] {
        let response = super::super::cast::stream_error(error);
        assert_eq!(response.status(), status, "{code}");
        let bytes = response_bytes_limited(response, usize::MAX).await;
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["error"], code);
        assert_ne!(json["message"], "d", "provider diagnostics stay in the log");
    }
}

#[tokio::test]
async fn stopping_a_cast_ends_its_open_stream_response() {
    use futures::StreamExt;
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(PacedFixtureProvider));
    let mut app_state = state();
    app_state.manager = StreamManager::new(registry);
    app_state.networks = vec!["fix".into()];
    let cast = Arc::new(CastService::new());
    cast.set_http_bind("192.168.1.2:6878".parse().unwrap());
    let app = router_with_services(app_state, None, Some(cast.clone()));
    // The renderer is unreachable, so `stop` fails, but it still retires the stream URL.
    let renderer = crate::cast::test_support::target("t1", "127.0.0.1:9".parse().unwrap());
    let token = cast.insert_cast_for_test(renderer, "fix", "abc");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/cast/s/{token}.ts"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(5), body.next())
        .await
        .expect("the live stream produces data");
    assert!(first.is_some());
    assert!(cast.stop("t1").await.is_err());
    let drained = tokio::time::timeout(Duration::from_secs(2), async {
        while body.next().await.is_some() {}
    })
    .await;
    assert!(
        drained.is_ok(),
        "the response ends once the cast is stopped"
    );
}
