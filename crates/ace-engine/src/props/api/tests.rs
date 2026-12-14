use super::*;
use crate::props::layers::{parse_set, parse_toml, FileLayer};
use crate::test_dir::TestDir;
use axum::body::Body;
use axum::http::{header, Request};
use std::collections::BTreeMap;
use tower::ServiceExt;

/// Secret values used below; no response may contain any of them.
const PROXY_SECRET: &str = "socks5://user:proxy-pass-sentinel@192.0.2.1:1080";
const SOURCE_SECRET: &str = "https://origin.example/live.ts?token=source-token-sentinel";
const RELAY_SECRET: &str = "relay-token-sentinel";
const SECRETS: &[&str] = &["proxy-pass-sentinel", "source-token-sentinel", RELAY_SECRET];

fn file_layer(path: &str, text: &str) -> FileLayer {
    FileLayer {
        path: PathBuf::from(path),
        exists: true,
        values: parse_toml(text).unwrap(),
        stamp: None,
    }
}

/// Every layer set: an image defaults file, a config file, two environment variables and
/// `--set`, each setting a property the next one does not override, plus secrets in each.
fn layered() -> (Layers, BTreeMap<&'static str, OsString>) {
    let image = file_layer(
        "/usr/share/outpace/image-defaults.toml",
        &format!(
            "[relay]\ntokens = [\"{RELAY_SECRET}\"]\n[stream.hls]\nwindow_segments = 6\nstartup_segments = 2\n"
        ),
    );
    let file = file_layer(
        "/nonexistent/outpace/outpace.toml",
        &format!(
            "[stream.hls]\nwindow_segments = 10\n\n[broadcast.sources.sports]\nurl = \"{SOURCE_SECRET}\"\n"
        ),
    );
    let mut cli = BTreeMap::new();
    for arg in [
        "http.bind=0.0.0.0:6878",
        "http.allowed_hosts=tv.example,*.lan",
    ] {
        let (prop, setting) = parse_set(arg).unwrap();
        cli.insert(prop.path, setting);
    }
    let layers = Layers {
        image: Some(image),
        file: Some(file),
        cli,
        ..Layers::default()
    };
    let env = BTreeMap::from([
        ("OUTPACE_HLS_WINDOW_SEGMENTS", OsString::from("12")),
        ("OUTPACE_PROXY", OsString::from(PROXY_SECRET)),
    ]);
    (layers, env)
}

fn app_with(layers: &Layers, env: &BTreeMap<&'static str, OsString>) -> Router {
    let snapshot = Snapshot::build_with(layers, &Config::default(), &|name| env.get(name).cloned());
    mount(Router::new(), snapshot)
}

fn app() -> Router {
    let (layers, env) = layered();
    app_with(&layers, &env)
}

async fn get_raw(app: Router, uri: &str) -> (StatusCode, String) {
    let response = app
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

async fn get(app: Router, uri: &str) -> (StatusCode, JsonValue) {
    let (status, text) = get_raw(app, uri).await;
    for secret in SECRETS {
        assert!(!text.contains(secret), "{uri} leaked a secret: {text}");
    }
    (status, serde_json::from_str(&text).unwrap())
}

fn keys(body: &JsonValue) -> Vec<&str> {
    body["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

#[tokio::test]
async fn lists_every_property_with_value_source_and_no_pending_state() {
    let (status, body) = get(app(), "/properties").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["revision"], 0);
    assert_eq!(body["pending"], json!({"reload": [], "restart": []}));
    assert_eq!(
        body["config_file"],
        json!({"path": "/nonexistent/outpace/outpace.toml", "exists": true, "changed_on_disk": false})
    );
    assert_eq!(keys(&body).len(), PROPS.len());
    let window = &body["properties"]["stream.hls.window_segments"];
    assert_eq!(
        window,
        &json!({"value": 12, "source": "env:OUTPACE_HLS_WINDOW_SEGMENTS", "pending": null})
    );
    // Neither meta nor layers unless asked for.
    assert!(window.get("meta").is_none() && window.get("layers").is_none());
}

#[tokio::test]
async fn values_come_from_the_layer_that_wins() {
    let (_, body) = get(app(), "/properties").await;
    let properties = &body["properties"];
    let entry = |path: &str| {
        (
            properties[path]["value"].clone(),
            properties[path]["source"].clone(),
        )
    };
    assert_eq!(entry("http.bind"), (json!("0.0.0.0:6878"), json!("cli")));
    assert_eq!(
        entry("http.allowed_hosts"),
        (json!(["tv.example", "*.lan"]), json!("cli"))
    );
    assert_eq!(
        entry("stream.hls.startup_segments"),
        (json!(2), json!("image"))
    );
    assert_eq!(
        entry("stream.hls.segment_duration_ms"),
        (
            json!(Config::default().hls.segment_duration_ms),
            json!("default")
        )
    );
    assert_eq!(entry("compat.enabled"), (json!(true), json!("default")));
    assert_eq!(
        entry("http.media_cors_origins"),
        (json!([]), json!("default"))
    );
}

#[tokio::test]
async fn prefixes_match_whole_segments() {
    let (status, body) = get(app(), "/properties?prefix=stream.hls,relay.bind").await;
    assert_eq!(status, StatusCode::OK);
    let paths = keys(&body);
    assert!(paths.contains(&"stream.hls.window_segments"));
    assert!(paths.contains(&"stream.hls.history.max_bytes"));
    assert!(paths.contains(&"relay.bind"));
    assert!(!paths.contains(&"relay.tokens"));
    assert!(paths
        .iter()
        .all(|path| path.starts_with("stream.hls.") || *path == "relay.bind"));

    // `broadcast.sources` is a leaf and does not reach `broadcast.sources_allow_non_global`.
    let (_, body) = get(app(), "/properties?prefix=broadcast.sources").await;
    assert_eq!(keys(&body), ["broadcast.sources"]);

    // A partial segment is not a prefix; an empty entry is ignored; repeated params add up.
    let (status, _) = get(app(), "/properties?prefix=stream.hl").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, body) = get(app(), "/properties?prefix=http.bind,&prefix=compat.enabled").await;
    assert_eq!(keys(&body), ["compat.enabled", "http.bind"]);
    let (_, body) = get(app(), "/properties?prefix=").await;
    assert_eq!(keys(&body).len(), PROPS.len());
}

#[tokio::test]
async fn meta_reports_registry_metadata() {
    let (_, body) = get(
        app(),
        "/properties?prefix=stream.hls.window_segments,http.host_check,http.bind,engine.data_dir,compat.enabled,http.allowed_hosts&meta=true",
    )
    .await;
    let properties = &body["properties"];
    assert_eq!(
        properties["stream.hls.window_segments"]["meta"],
        json!({
            "type": "uint", "unit": "segments", "default": 8,
            "env": "OUTPACE_HLS_WINDOW_SEGMENTS", "apply": "live",
            "effect": "new_hls_packagers", "applies": "now", "secret": false,
            "local_access": false,
            "api_writable": true, "doc": "Segments kept in the live playlist.",
        })
    );
    let host_check = &properties["http.host_check"]["meta"];
    assert_eq!(host_check["type"], "enum");
    assert_eq!(host_check["values"], json!(["default", "strict"]));
    assert_eq!(host_check["effect"], "now");
    assert_eq!(host_check["applies"], "now");
    let bind = &properties["http.bind"]["meta"];
    assert_eq!(
        (bind["apply"].clone(), bind["reload_unit"].clone()),
        (json!("reload"), json!("http"))
    );
    assert!(bind.get("effect").is_none());
    let data_dir = &properties["engine.data_dir"]["meta"];
    assert_eq!(data_dir["apply"], "restart");
    assert_eq!(data_dir["local_access"], true);
    assert!(data_dir["default"].is_string());
    assert_eq!(
        properties["compat.enabled"]["meta"]["aliases"],
        json!(["OUTPACE_EXPERIMENTAL_ACE_COMPAT"])
    );
    let hosts = &properties["http.allowed_hosts"]["meta"];
    assert_eq!(
        (hosts["type"].clone(), hosts["items"].clone()),
        (json!("list"), json!("string"))
    );
}

#[tokio::test]
async fn layers_attribute_every_source_lowest_first() {
    let (_, body) = get(app(), "/properties/stream.hls.window_segments?layers=true").await;
    assert_eq!(body["revision"], 0);
    assert_eq!(body["value"], 12);
    assert_eq!(
        body["layers"],
        json!([
            {"source": "default", "value": 8},
            {"source": "image", "value": 6, "line": 4},
            {"source": "file", "value": 10, "line": 2},
            {"source": "env:OUTPACE_HLS_WINDOW_SEGMENTS", "value": 12},
        ])
    );
    let (_, body) = get(app(), "/properties/http.bind?layers=true").await;
    assert_eq!(
        body["layers"],
        json!([
            {"source": "default", "value": "127.0.0.1:6878"},
            {"source": "cli", "value": "0.0.0.0:6878"},
        ])
    );
}

#[tokio::test]
async fn deprecated_aliases_and_service_defaults_are_attributed() {
    let mut layers = Layers::default();
    layers.set_image_default(
        &crate::props::ENGINE_DATA_DIR,
        OsString::from("/srv/outpace-data"),
        "the service default",
    );
    let env = BTreeMap::from([("OUTPACE_EXPERIMENTAL_ACE_COMPAT", OsString::from("0"))]);
    let app = app_with(&layers, &env);
    let (_, body) = get(app.clone(), "/properties/compat.enabled?layers=true").await;
    assert_eq!(body["value"], false);
    assert_eq!(body["source"], "env:OUTPACE_EXPERIMENTAL_ACE_COMPAT");
    let (_, body) = get(app.clone(), "/properties/engine.data_dir?layers=true").await;
    assert_eq!(body["value"], "/srv/outpace-data");
    assert_eq!(body["source"], "image");
    assert_eq!(body["layers"][1]["origin"], "the service default");
    let (_, body) = get(app, "/properties").await;
    assert_eq!(body["config_file"], JsonValue::Null);
}

#[tokio::test]
async fn secrets_are_redacted_in_values_layers_meta_and_defaults() {
    let (_, body) = get(
        app(),
        "/properties?prefix=proxy.url,broadcast.sources,relay.tokens,support.sources&meta=true&layers=true",
    )
    .await;
    let properties = &body["properties"];
    let proxy = &properties["proxy.url"];
    assert_eq!(proxy["value"], JsonValue::Null);
    // `set` follows the running configuration, which this test does not build from the layers.
    assert_eq!(proxy["source"], "env:OUTPACE_PROXY");
    assert_eq!(
        proxy["layers"],
        json!([
            {"source": "default", "value": null, "set": false},
            {"source": "env:OUTPACE_PROXY", "value": null, "set": true},
        ])
    );
    assert_eq!(proxy["meta"]["secret"], true);
    assert_eq!(proxy["meta"]["default"], JsonValue::Null);
    let sources = &properties["broadcast.sources"];
    assert_eq!(sources["value"], JsonValue::Null);
    assert_eq!(sources["keys"], json!(["sports"]));
    assert_eq!(
        sources["layers"][1],
        json!({"source": "file", "value": null, "set": true, "keys": ["sports"], "line": 4})
    );
    let tokens = &properties["relay.tokens"];
    assert_eq!(tokens["source"], "image");
    assert_eq!(tokens["value"], JsonValue::Null);
    assert!(tokens.get("keys").is_none());
    let support = &properties["support.sources"];
    assert_eq!(
        (support["set"].clone(), support["keys"].clone()),
        (json!(false), json!([]))
    );

    let (status, body) = get(app(), "/properties/defaults?prefix=relay,proxy.url").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["properties"]["relay.tokens"],
        json!({
            "default": {"value": null, "set": false},
            "image": {"value": null, "set": true},
        })
    );
    assert_eq!(
        body["properties"]["proxy.url"],
        json!({"default": {"value": null, "set": false}})
    );
}

#[tokio::test]
async fn the_winning_environment_variable_is_the_last_layer() {
    let env = BTreeMap::from([
        ("OUTPACE_ACE_COMPAT", OsString::from("1")),
        ("OUTPACE_EXPERIMENTAL_ACE_COMPAT", OsString::from("0")),
    ]);
    let app = app_with(&Layers::default(), &env);
    let (_, body) = get(app, "/properties/compat.enabled?layers=true").await;
    assert_eq!(body["source"], "env:OUTPACE_ACE_COMPAT");
    assert_eq!(body["value"], true);
    let layers = body["layers"].as_array().unwrap();
    let last = layers.last().unwrap();
    assert_eq!(last["source"], body["source"]);
    assert_eq!(last["value"], body["value"]);
    assert_eq!(
        layers[1],
        json!({"source": "env:OUTPACE_EXPERIMENTAL_ACE_COMPAT", "value": false})
    );
}

#[tokio::test]
async fn enum_values_are_reported_in_their_declared_spelling() {
    let env = BTreeMap::from([("OUTPACE_HOST_CHECK", OsString::from(" STRICT"))]);
    let app = app_with(&Layers::default(), &env);
    let (_, body) = get(app, "/properties/http.host_check?layers=true").await;
    assert_eq!(body["value"], "strict");
    assert_eq!(body["layers"][1]["value"], "strict");
}

#[tokio::test]
async fn an_empty_secret_variable_is_not_set() {
    let env = BTreeMap::from([("OUTPACE_PROXY", OsString::new())]);
    let app = app_with(&Layers::default(), &env);
    let (_, body) = get(app, "/properties/proxy.url?layers=true").await;
    assert_eq!(body["set"], false);
    assert_eq!(
        body["layers"][1],
        json!({"source": "env:OUTPACE_PROXY", "value": null, "set": false})
    );
}

#[tokio::test]
async fn private_peer_settings_are_secret() {
    let env = BTreeMap::from([
        ("OUTPACE_PRIVATE_PEERS", OsString::from("192.0.2.7:8621")),
        (
            "OUTPACE_PRIVATE_DESCRIPTORS",
            OsString::from(r#"{"studio":"/srv/private/studio.acelive"}"#),
        ),
    ]);
    let app = app_with(&Layers::default(), &env);
    let (_, text) = get_raw(app, "/properties?prefix=private&meta=true&layers=true").await;
    assert!(!text.contains("192.0.2.7"), "{text}");
    assert!(!text.contains("/srv/private"), "{text}");
    let body: JsonValue = serde_json::from_str(&text).unwrap();
    let peers = &body["properties"]["private.peers"];
    assert_eq!(peers["value"], JsonValue::Null);
    assert_eq!(peers["meta"]["secret"], true);
    assert_eq!(peers["layers"][1]["set"], true);
    let descriptors = &body["properties"]["private.descriptors"];
    assert_eq!(descriptors["value"], JsonValue::Null);
    assert_eq!(descriptors["keys"], json!(["studio"]));
}

#[tokio::test]
async fn set_follows_the_running_configuration() {
    let mut config = Config::default();
    config.proxy.endpoint = Some(ace_swarm::proxy::ProxyEndpoint::parse(PROXY_SECRET).unwrap());
    let snapshot = Snapshot::build_with(&Layers::default(), &config, &|_| None);
    let (_, body) = get(mount(Router::new(), snapshot), "/properties/proxy.url").await;
    assert_eq!(body["set"], true);
    assert_eq!(body["value"], JsonValue::Null);
}

#[tokio::test]
async fn defaults_report_built_in_and_image_values() {
    let (_, body) = get(app(), "/properties/defaults").await;
    let properties = &body["properties"];
    assert_eq!(keys(&body).len(), PROPS.len());
    assert_eq!(
        properties["stream.hls.window_segments"],
        json!({"default": 8, "image": 6})
    );
    assert_eq!(
        properties["http.bind"],
        json!({"default": "127.0.0.1:6878"})
    );
    assert!(properties["engine.data_dir"]["default"].is_string());
    let device = &properties["identity.acestream.device_id"];
    assert_eq!(device["default"], json!({"value": null, "set": false}));
    assert!(device["default_note"].is_string());
    let (status, body) = get(app(), "/properties/defaults?prefix=http").await;
    assert_eq!(status, StatusCode::OK);
    assert!(keys(&body).iter().all(|path| path.starts_with("http.")));
}

#[tokio::test]
async fn unknown_paths_and_prefixes_are_404_without_echoing_values() {
    let (status, body) = get(app(), "/properties/stream.hls.window_segment").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        body,
        json!({"error": {"code": "unknown_property", "errors": [
            {"path": "stream.hls.window_segment", "code": "unknown_property"}
        ]}})
    );
    // A prefix is not a property.
    let (status, _) = get(app(), "/properties/stream.hls").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Something that is not a path, such as a pasted value, is never repeated.
    let (status, text) = get_raw(app(), "/properties/Secret%20Value").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!text.contains("Secret"), "{text}");
    let (status, text) = get_raw(
        app(),
        "/properties?prefix=stream.hls,nope.one,https://secret.example/x,nope.one,stream.hlsx",
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!text.contains("secret.example"), "{text}");
    let body: JsonValue = serde_json::from_str(&text).unwrap();
    // In request order, each once.
    assert_eq!(
        body["error"]["errors"],
        json!([
            {"path": "nope.one", "code": "unknown_property"},
            {"code": "invalid_path"},
            {"path": "stream.hlsx", "code": "unknown_property"},
        ])
    );
    let (status, body) = get(app(), "/properties/defaults?prefix=nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "unknown_property");
}

#[tokio::test]
async fn malformed_requests_are_400_before_any_404() {
    let many = (0..=MAX_PREFIXES)
        .map(|index| format!("nope.p{index}"))
        .collect::<Vec<_>>()
        .join(",");
    let (status, body) = get(app(), &format!("/properties?prefix={many}")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body, json!({"error": {"code": "too_many_prefixes"}}));
    // Exactly the limit is fine.
    let limit = std::iter::repeat_n("http", MAX_PREFIXES)
        .collect::<Vec<_>>()
        .join(",");
    let (status, _) = get(app(), &format!("/properties?prefix={limit}")).await;
    assert_eq!(status, StatusCode::OK);

    for uri in [
        "/properties?prefix=nope&meta=yes",
        "/properties?prefix=nope&verbose=true",
        "/properties/nope.path?prefix=http",
        "/properties/nope.path?layers=2",
        "/properties/defaults?prefix=nope&meta=true",
    ] {
        let (status, body) = get(app(), uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(body, json!({"error": {"code": "invalid_request"}}), "{uri}");
    }
    let (status, _) = get(app(), "/properties?meta=1&layers=0").await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn host_guard_applies_and_media_cors_never_does() {
    use crate::http::host_guard::{AllowedHosts, HostCheck};
    use crate::http::media_cors::MediaCorsOrigins;
    let origins = MediaCorsOrigins::parse("https://dash.example").unwrap();
    let guarded = |app: Router| {
        let app = crate::http::media_cors::layer(app, &origins);
        crate::http::host_guard::layer(app, AllowedHosts::default(), HostCheck::Default)
    };
    for uri in [
        "/properties",
        "/properties/http.bind",
        "/properties/nope.path",
    ] {
        let response = guarded(app())
            .oneshot(
                Request::get(uri)
                    .header(header::HOST, "evil.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");

        let response = guarded(app())
            .oneshot(
                Request::get(uri)
                    .header(header::HOST, "127.0.0.1:6878")
                    .header(header::ORIGIN, "https://dash.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(response.status() == StatusCode::OK || response.status() == StatusCode::NOT_FOUND);
        assert!(response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none());
    }
}

#[tokio::test]
async fn config_file_reports_changes_on_disk() {
    let dir = TestDir::new("props-api");
    let path = dir.join("outpace.toml");
    std::fs::write(&path, "[stream.hls]\nwindow_segments = 10\n").unwrap();
    let file = crate::props::layers::read_layer(&path, "config file", true).unwrap();
    let layers = Layers {
        file: Some(file),
        ..Layers::default()
    };
    let snapshot = Arc::new(Snapshot::build_with(&layers, &Config::default(), &|_| None));
    assert_eq!(snapshot.config_file_json().await["changed_on_disk"], false);
    std::fs::write(&path, "[stream.hls]\nwindow_segments = 12\n# edited\n").unwrap();
    let json = snapshot.config_file_json().await;
    assert_eq!(json["changed_on_disk"], true);
    assert_eq!(json["exists"], true);

    // An absent file that appears later has changed too.
    let absent = dir.join("missing.toml");
    let layers = Layers {
        file: Some(crate::props::layers::absent_layer(&absent)),
        ..Layers::default()
    };
    let snapshot = Snapshot::build_with(&layers, &Config::default(), &|_| None);
    let json = snapshot.config_file_json().await;
    assert_eq!(
        (json["exists"].clone(), json["changed_on_disk"].clone()),
        (json!(false), json!(false))
    );
    std::fs::write(&absent, "").unwrap();
    assert_eq!(snapshot.config_file_json().await["changed_on_disk"], true);
}

#[test]
fn properties_routes_are_not_media_routes() {
    for path in [
        "/properties",
        "/properties/defaults",
        "/properties/http.bind",
    ] {
        assert!(!crate::http::media_cors::is_media_path(path), "{path}");
    }
}

#[test]
fn engine_json_has_revision_and_empty_pending_lists() {
    assert_eq!(
        engine_json(None),
        json!({"revision": 0, "pending": {"reload": [], "restart": []}})
    );
}
