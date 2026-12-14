use super::*;
use crate::props::layers::{absent_layer, read_layer, Setting};
use crate::props::store::Targets;
use crate::test_dir::TestDir;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use std::ffi::OsStr;
use tower::ServiceExt;

/// A proxy URL used below; no response or log-facing text may contain its password.
const PROXY_SECRET: &str = "socks5://user:proxy-pass-sentinel@192.0.2.1:1080";
const SECRET_PART: &str = "proxy-pass-sentinel";

struct Fixture {
    store: Arc<PropertyStore>,
    path: PathBuf,
    dir: TestDir,
}

/// A store whose config file is `outpace.toml` in a fresh directory holding `text` (absent
/// when `None`), over a fixed environment `extra` and `--set` values `cli`.
fn fixture(text: Option<&str>, extra: &[(&str, &str)], cli: &[&str]) -> Fixture {
    fixture_io(text, extra, cli, FileIo::default())
}

fn fixture_io(text: Option<&str>, extra: &[(&str, &str)], cli: &[&str], io: FileIo) -> Fixture {
    let dir = TestDir::new("props-save");
    let path = dir.join("conf").join("outpace.toml");
    let file = match text {
        Some(text) => {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, text).unwrap();
            read_layer(&path, "config file", true).unwrap()
        }
        None => absent_layer(&path),
    };
    let mut layers = Layers {
        file: Some(file),
        ..Layers::default()
    };
    for arg in cli {
        let (prop, setting) = crate::props::layers::parse_set(arg).unwrap();
        layers.cli.insert(prop.path, setting);
    }
    let store = store_over(layers, &dir, extra, io);
    Fixture { store, path, dir }
}

fn store_over(
    layers: Layers,
    dir: &Path,
    extra: &[(&str, &str)],
    io: FileIo,
) -> Arc<PropertyStore> {
    let mut vars: BTreeMap<String, OsString> = BTreeMap::from([(
        "OUTPACE_DATA_DIR".to_owned(),
        dir.join("data").into_os_string(),
    )]);
    for (name, value) in extra {
        vars.insert((*name).to_owned(), OsString::from(value));
    }
    let env: Env = Arc::new(move |name| vars.get(name).cloned());
    let config = check(&raws(&layers, &env)).expect("valid test configuration");
    PropertyStore::with_file_io(layers, config, env, Targets::default(), io)
}

impl Fixture {
    fn app(&self) -> Router {
        crate::props::api::mount_store(Router::new(), self.store.clone())
    }

    fn text(&self) -> String {
        std::fs::read_to_string(&self.path).unwrap()
    }

    async fn patch(&self, body: JsonValue) {
        let request = Request::patch("/properties")
            .header(header::HOST, "127.0.0.1:6878")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let (status, text) = send(self.app(), request).await;
        assert_eq!(status, StatusCode::OK, "{text}");
    }

    async fn save(&self, body: JsonValue) -> (StatusCode, JsonValue) {
        let (status, text) = send(self.app(), save_request(Some(&body))).await;
        (status, serde_json::from_str(&text).unwrap())
    }

    async fn get(&self, uri: &str) -> JsonValue {
        let request = Request::get(uri)
            .header(header::HOST, "127.0.0.1:6878")
            .body(Body::empty())
            .unwrap();
        let (status, text) = send(self.app(), request).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        serde_json::from_str(&text).unwrap()
    }

    /// No temporary file is left next to the config file.
    fn assert_no_temporary(&self) {
        let leftovers: Vec<_> = std::fs::read_dir(self.path.parent().unwrap())
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }
}

fn save_request(body: Option<&JsonValue>) -> Request<Body> {
    let builder = Request::post("/properties/save").header(header::HOST, "127.0.0.1:6878");
    match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

async fn send(app: Router, request: Request<Body>) -> (StatusCode, String) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        !text.contains(SECRET_PART),
        "response leaked a secret: {text}"
    );
    (status, text)
}

const COMMENTED: &str = "\
# Outpace settings for the living-room box.

[http]
# Keep the API on loopback.
bind = \"127.0.0.1:6878\"   # never 0.0.0.0 here

[stream.hls]
window_segments = 10          # longer DVR window
";

#[test]
fn edit_keeps_comments_and_layout() {
    let edited = edit(
        COMMENTED,
        &[
            ("stream.hls.window_segments", "12"),
            ("stream.hls.startup_segments", "4"),
        ],
        &[],
    )
    .unwrap();
    assert_eq!(
        edited,
        "\
# Outpace settings for the living-room box.

[http]
# Keep the API on loopback.
bind = \"127.0.0.1:6878\"   # never 0.0.0.0 here

[stream.hls]
window_segments = 12          # longer DVR window
startup_segments = 4
"
    );
}

#[test]
fn edit_updates_dotted_and_inline_keys_in_place() {
    let text = "stream.hls.window_segments = 10 # dotted\nhttp = { bind = \"127.0.0.1:1\" }\n";
    let edited = edit(
        text,
        &[
            ("stream.hls.window_segments", "11"),
            ("http.bind", "\"127.0.0.1:2\""),
            ("stream.hls.startup_segments", "3"),
            ("http.host_check", "\"strict\""),
        ],
        &[],
    )
    .unwrap();
    let values = parse_toml(&edited).unwrap();
    let raw = |path: &str| values[path].raw.clone().unwrap();
    assert_eq!(raw("stream.hls.window_segments"), "11");
    assert_eq!(raw("stream.hls.startup_segments"), "3");
    assert_eq!(raw("http.bind"), "127.0.0.1:2");
    assert_eq!(raw("http.host_check"), "strict");
    assert!(
        edited.contains("stream.hls.window_segments = 11 # dotted"),
        "{edited}"
    );
    assert!(!edited.contains('['), "no table header added: {edited}");
}

#[test]
fn edit_creates_missing_tables_at_the_end() {
    let text = "[stream.hls]\nwindow_segments = 10\n\n[http]\nbind = \"127.0.0.1:6878\"\n";
    let edited = edit(
        text,
        &[
            ("stream.hls.startup_segments", "4"),
            ("peer.inbound.max_connections", "64"),
            ("engine.max_sessions", "3"),
        ],
        &[],
    )
    .unwrap();
    assert_eq!(
        edited,
        "[stream.hls]\nwindow_segments = 10\nstartup_segments = 4\n\n[http]\nbind = \"127.0.0.1:6878\"\n\n\
         [peer.inbound]\nmax_connections = 64\n\n[engine]\nmax_sessions = 3\n"
    );
    parse_toml(&edited).unwrap();
}

#[test]
fn edit_removes_keys_with_their_comments() {
    let edited = edit(COMMENTED, &[], &["http.bind", "http.host_check"]).unwrap();
    assert!(!edited.contains("bind"), "{edited}");
    assert!(!edited.contains("never 0.0.0.0"), "{edited}");
    assert!(edited.contains("window_segments = 10          # longer DVR window"));
    assert!(!parse_toml(&edited).unwrap().contains_key("http.bind"));
}

#[test]
fn edit_replaces_a_map_written_as_tables() {
    let text = "[broadcast.sources.old]\nurl = \"https://a.example/x.ts\"\n\n[http]\nbind = \"127.0.0.1:6878\"\n";
    let edited = edit(
        text,
        &[(
            "broadcast.sources",
            "{ sports = { url = \"https://b.example/y.ts\" } }",
        )],
        &[],
    )
    .unwrap();
    let values = parse_toml(&edited).unwrap();
    let raw = values["broadcast.sources"].raw.clone().unwrap();
    let json: JsonValue = serde_json::from_str(raw.to_str().unwrap()).unwrap();
    assert_eq!(
        json,
        json!({ "sports": { "url": "https://b.example/y.ts" } })
    );
    assert!(!edited.contains("a.example"), "{edited}");
    assert_eq!(values["http.bind"].raw.clone().unwrap(), "127.0.0.1:6878");
}

/// Every kind of value survives the trip into the file and back to the same environment form
/// the engine reads, including a switch turned off, lists, maps and secrets.
#[test]
fn values_round_trip_through_the_file() {
    use crate::props::*;
    let cases: &[(&Prop, Option<&str>, Option<&str>)] = &[
        (&ENGINE_MAX_SESSIONS, Some("7"), Some("7")),
        (
            &HTTP_ALLOWED_HOSTS,
            Some("tv.example,box.example"),
            Some("tv.example,box.example"),
        ),
        (&HTTP_HOST_CHECK, Some("strict"), Some("strict")),
        (&COMPAT_ENABLED, Some("1"), Some("true")),
        (&COMPAT_ENABLED, Some("false"), Some("false")),
        (&DISCOVERY_TRACKER_ALLOW_NON_GLOBAL, Some("1"), Some("1")),
        (&DISCOVERY_TRACKER_ALLOW_NON_GLOBAL, None, None),
        (&PROXY_URL, Some(PROXY_SECRET), Some(PROXY_SECRET)),
        (
            &BROADCAST_SOURCES,
            Some(r#"{"sports":{"url":"https://b.example/y.ts"}}"#),
            Some(r#"{"sports":{"url":"https://b.example/y.ts"}}"#),
        ),
    ];
    for (prop, raw, expected) in cases {
        let raw = raw.map(OsString::from);
        let (text, saved) =
            toml_value(prop, raw.as_ref()).unwrap_or_else(|| panic!("{}", prop.path));
        assert_eq!(saved.as_deref(), expected.map(OsStr::new), "{}", prop.path);
        let file = edit("", &[(prop.path, &text)], &[]).unwrap();
        let values = parse_toml(&file).unwrap();
        let read = values
            .get(prop.path)
            .and_then(|setting| setting.raw.clone());
        assert_eq!(read, saved, "{}: {file}", prop.path);
    }
    // TOML integers are signed.
    assert!(toml_value(
        &ENGINE_MAX_SESSIONS,
        Some(&OsString::from(u64::MAX.to_string()))
    )
    .is_none());
}

#[tokio::test]
async fn api_values_are_saved_with_shadowed_ones_reported() {
    let fixture = fixture(
        Some(COMMENTED),
        &[("OUTPACE_HLS_STARTUP_SEGMENTS", "2")],
        &["engine.max_sessions=5"],
    );
    fixture
        .patch(json!({ "set": {
            "stream.hls.window_segments": 12,
            "stream.hls.startup_segments": 3,
            "engine.max_sessions": 4,
        } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["path"], fixture.path.to_string_lossy().as_ref());
    assert_eq!(
        body["written"],
        json!([
            "engine.max_sessions",
            "stream.hls.window_segments",
            "stream.hls.startup_segments"
        ])
    );
    assert_eq!(
        body["shadowed"],
        json!([
            { "path": "engine.max_sessions", "by": "cli" },
            { "path": "stream.hls.startup_segments", "by": "env:OUTPACE_HLS_STARTUP_SEGMENTS" },
        ])
    );
    assert_eq!(body["removed"], json!([]));
    assert_eq!(body["skipped"], json!([]));
    assert_eq!(body["revision"], 2);
    let text = fixture.text();
    assert!(
        text.contains("window_segments = 12          # longer DVR window"),
        "{text}"
    );
    assert!(text.contains("# Keep the API on loopback."), "{text}");
    assert!(text.contains("startup_segments = 3"), "{text}");
    assert!(text.contains("[engine]\nmax_sessions = 4"), "{text}");
    fixture.assert_no_temporary();

    // The API layer keeps the values (they stay effective), marked saved; nothing applies.
    let read = fixture
        .get("/properties/stream.hls.window_segments?layers=true")
        .await;
    assert_eq!(
        (read["source"].clone(), read["saved"].clone()),
        (json!("api"), json!(true))
    );
    let layers = read["layers"].as_array().unwrap();
    assert!(layers
        .iter()
        .any(|layer| layer["source"] == "file" && layer["value"] == 12));
    let list = fixture.get("/properties").await;
    assert_eq!(list["config_file"]["changed_on_disk"], false);
    assert_eq!(fixture.store.effective().max_sessions, 4);

    // Saving again writes nothing; changing a value clears its marker.
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(
        (status, body["written"].clone()),
        (StatusCode::OK, json!([]))
    );
    assert_eq!(body["revision"], 2);
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 14 } }))
        .await;
    let read = fixture.get("/properties/stream.hls.window_segments").await;
    assert_eq!(read["saved"], false);
}

#[tokio::test]
async fn the_first_save_creates_a_private_file() {
    let fixture = fixture(None, &[], &[]);
    // An empty body needs no content type.
    let (status, text) = send(fixture.app(), save_request(None)).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(!fixture.path.exists(), "nothing to write creates nothing");

    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 9 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fixture.text(), "[stream.hls]\nwindow_segments = 9\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&fixture.path)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        let dir = std::fs::metadata(fixture.path.parent().unwrap()).unwrap();
        assert_eq!(dir.permissions().mode() & 0o777, 0o700);
    }
    let list = fixture.get("/properties").await;
    assert_eq!(list["config_file"]["exists"], true);
    assert_eq!(list["config_file"]["changed_on_disk"], false);
}

#[tokio::test]
async fn a_rewrite_of_an_existing_file_makes_it_private() {
    let fixture = fixture(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fixture.path, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    fixture
        .patch(json!({ "set": { "proxy.url": PROXY_SECRET } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(
        (status, body["written"].clone()),
        (StatusCode::OK, json!(["proxy.url"]))
    );
    assert!(fixture.text().contains(PROXY_SECRET));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&fixture.path)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[tokio::test]
async fn an_external_edit_is_refused_unless_forced() {
    let fixture = fixture(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[]);
    fixture
        .patch(json!({ "set": { "stream.hls.startup_segments": 4 } }))
        .await;
    let edited = "[stream.hls]\nwindow_segments = 11 # by hand\n";
    std::fs::write(&fixture.path, edited).unwrap();
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "config_file_changed");
    assert_eq!(fixture.text(), edited);

    // `force` edits the file as it is now, keeping the hand edit.
    let (status, body) = fixture.save(json!({ "force": true })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        fixture.text(),
        "[stream.hls]\nwindow_segments = 11 # by hand\nstartup_segments = 4\n"
    );
    // The engine now holds what it wrote, so the next save is not refused.
    fixture
        .patch(json!({ "set": { "stream.hls.startup_segments": 5 } }))
        .await;
    let (status, _) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK);

    // A file that appeared after an absent one was read has changed too.
    let fixture = self::fixture(None, &[], &[]);
    fixture
        .patch(json!({ "set": { "stream.hls.startup_segments": 4 } }))
        .await;
    std::fs::create_dir_all(fixture.path.parent().unwrap()).unwrap();
    std::fs::write(&fixture.path, "").unwrap();
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(
        (status, body["error"]["code"].clone()),
        (StatusCode::CONFLICT, json!("config_file_changed"))
    );

    // A forced save over a file startup would refuse writes nothing.
    std::fs::write(&fixture.path, "[stream.hls]\nunknown_key = 1\n").unwrap();
    let (status, body) = fixture.save(json!({ "force": true })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], "config_file_invalid");
    assert_eq!(fixture.text(), "[stream.hls]\nunknown_key = 1\n");
}

#[tokio::test]
async fn secrets_are_saved_only_from_the_api() {
    let mut fixture = fixture(
        Some(""),
        &[
            ("OUTPACE_PROXY", PROXY_SECRET),
            ("OUTPACE_RESOLVER_TOKENS", "relay-token-one-0123456789"),
            ("OUTPACE_RESOLVER_BIND", "127.0.0.1:0"),
            ("OUTPACE_HLS_WINDOW_SEGMENTS", "11"),
        ],
        &["engine.max_sessions=6"],
    );
    let (status, body) = fixture.save(json!({ "mode": "effective" })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["skipped"],
        json!([
            { "path": "relay.tokens", "reason": "secret_from_env" },
            { "path": "proxy.url", "reason": "secret_from_env" },
        ])
    );
    assert_eq!(
        body["written"],
        json!([
            "engine.data_dir",
            "engine.max_sessions",
            "stream.hls.window_segments",
            "relay.bind"
        ])
    );
    let text = fixture.text();
    assert!(!text.contains("proxy"), "{text}");
    assert!(!text.contains("relay-token-one-0123456789"), "{text}");
    assert!(text.contains("window_segments = 11"), "{text}");
    assert!(text.contains("max_sessions = 6"), "{text}");
    assert_eq!(
        body["shadowed"],
        json!([
            { "path": "engine.data_dir", "by": "env:OUTPACE_DATA_DIR" },
            { "path": "engine.max_sessions", "by": "cli" },
            { "path": "stream.hls.window_segments", "by": "env:OUTPACE_HLS_WINDOW_SEGMENTS" },
            { "path": "relay.bind", "by": "env:OUTPACE_RESOLVER_BIND" },
        ])
    );

    // A secret set through the API is written, and reads `saved` only for the value this
    // process saved: setting it again (even to the same value) clears the marker.
    fixture
        .patch(json!({ "set": { "proxy.url": PROXY_SECRET } }))
        .await;
    let read = fixture.get("/properties/proxy.url").await;
    assert_eq!(read["saved"], false);
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(
        (status, body["written"].clone()),
        (StatusCode::OK, json!(["proxy.url"]))
    );
    assert_eq!(
        body["shadowed"],
        json!([{ "path": "proxy.url", "by": "env:OUTPACE_PROXY" }])
    );
    assert!(fixture.text().contains(PROXY_SECRET));
    let read = fixture.get("/properties/proxy.url").await;
    assert_eq!(
        (read["value"].clone(), read["saved"].clone()),
        (JsonValue::Null, json!(true))
    );
    fixture
        .patch(json!({ "set": { "proxy.url": PROXY_SECRET } }))
        .await;
    let read = fixture.get("/properties/proxy.url").await;
    assert_eq!(read["saved"], false);
    let (_, body) = fixture.save(json!({})).await;
    assert_eq!(
        body["written"],
        json!(["proxy.url"]),
        "a secret is never skipped as unchanged"
    );

    // A secret from `--set` or the image defaults is not copied either.
    let mut layers = Layers {
        file: Some(absent_layer(&fixture.path.with_file_name("other.toml"))),
        ..Layers::default()
    };
    let (prop, setting) =
        crate::props::layers::parse_set(&format!("proxy.url={PROXY_SECRET}")).unwrap();
    layers.cli.insert(prop.path, setting);
    layers.set_image_default(
        &crate::props::RELAY_TOKENS,
        OsString::from("image-token-0123456789"),
        "the test image",
    );
    fixture.store = store_over(
        layers,
        &fixture.dir,
        &[("OUTPACE_RESOLVER_BIND", "127.0.0.1:0")],
        FileIo::default(),
    );
    let (status, body) = fixture
        .save(json!({ "mode": "effective", "paths": ["proxy", "relay.tokens"] }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["skipped"],
        json!([
            { "path": "relay.tokens", "reason": "secret_from_image" },
            { "path": "proxy.url", "reason": "secret_from_cli" },
        ])
    );
    assert_eq!(body["written"], json!([]));
}

/// Saving a held resolver (one naming a token source) does not let it through, not even once
/// the saved value is the file's own because the API value is gone.
#[tokio::test]
async fn a_saved_resolver_with_a_token_source_still_waits_for_a_restart() {
    const TOKEN: &str = "seed-sentinel-0123456789";
    let fixture = fixture(Some(""), &[], &[]);
    let token = fixture.dir.join("key-name.ed25519");
    std::fs::write(&token, TOKEN).unwrap();
    let held = format!(
        "https://collector.example.net token-file={}",
        token.display()
    );
    fixture
        .patch(json!({ "set": { "discovery.resolvers": [held] } }))
        .await;
    let check_held = |read: &JsonValue| {
        assert_eq!(read["value"], JsonValue::Null, "{read}");
        assert_eq!(read["pending"]["reason"], "token_source", "{read}");
        assert_eq!(read["pending"]["effective_set"], false, "{read}");
        assert!(!read.to_string().contains(TOKEN), "{read}");
        assert!(!read.to_string().contains("token-file"), "{read}");
        assert!(fixture.store.effective().resolvers.resolvers.is_empty());
    };
    let read = fixture.get("/properties/discovery.resolvers").await;
    assert_eq!(read["saved"], false, "{read}");
    check_held(&read);

    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["written"], json!(["discovery.resolvers"]));
    assert!(!body.to_string().contains(TOKEN), "{body}");
    assert!(!fixture.text().contains(TOKEN));
    let read = fixture.get("/properties/discovery.resolvers").await;
    assert_eq!(
        (read["source"].clone(), read["saved"].clone()),
        (json!("api"), json!(true))
    );
    check_held(&read);

    // An unrelated write evaluates everything again.
    fixture
        .patch(json!({ "set": { "engine.max_sessions": 3 } }))
        .await;
    check_held(&fixture.get("/properties/discovery.resolvers").await);
    fixture
        .patch(json!({ "unset": ["discovery.resolvers"] }))
        .await;
    let read = fixture.get("/properties/discovery.resolvers").await;
    assert_eq!(read["source"], "file", "{read}");
    check_held(&read);
    fixture
        .patch(json!({ "set": { "engine.max_sessions": 4 } }))
        .await;
    check_held(&fixture.get("/properties/discovery.resolvers").await);
}

#[tokio::test]
async fn effective_mode_copies_values_and_paths_restrict_a_save() {
    let fixture = fixture(
        Some(""),
        &[
            ("OUTPACE_HLS_WINDOW_SEGMENTS", "11"),
            ("OUTPACE_MAX_SESSIONS", "3"),
        ],
        &[],
    );
    fixture
        .patch(json!({ "set": { "http.allowed_hosts": ["tv.example"] } }))
        .await;
    let (status, body) = fixture
        .save(json!({ "mode": "effective", "paths": ["stream.hls", "http.allowed_hosts"] }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["written"],
        json!(["http.allowed_hosts", "stream.hls.window_segments"])
    );
    let text = fixture.text();
    assert!(text.contains("allowed_hosts = [\"tv.example\"]"), "{text}");
    assert!(!text.contains("max_sessions"), "{text}");
    // Overrides mode never copies the environment.
    let (_, body) = fixture.save(json!({ "paths": ["engine"] })).await;
    assert_eq!(body["written"], json!([]));
}

#[tokio::test]
async fn remove_deletes_file_keys_and_unset_does_not() {
    let fixture = fixture(
        Some("[stream.hls]\nwindow_segments = 10\nstartup_segments = 4\n"),
        &[],
        &[],
    );
    // `unset` only drops the API value; the file value it overrode is kept by a save.
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 12 } }))
        .await;
    fixture
        .patch(json!({ "unset": ["stream.hls.window_segments"] }))
        .await;
    let (_, body) = fixture.save(json!({})).await;
    assert_eq!(body["written"], json!([]));
    assert!(fixture.text().contains("window_segments = 10"));

    let (status, body) = fixture
        .save(json!({ "remove": ["stream.hls.startup_segments", "engine.max_sessions"] }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["removed"], json!(["stream.hls.startup_segments"]));
    assert_eq!(fixture.text(), "[stream.hls]\nwindow_segments = 10\n");
    // The engine still runs the old value until restart: the removal is pending.
    let read = fixture.get("/properties/stream.hls.startup_segments").await;
    assert_eq!(read["source"], "default");
    assert_eq!(read["pending"]["needs"], "restart");
    assert_eq!(read["pending"]["effective"], 4);
}

#[tokio::test]
async fn a_save_the_next_start_would_refuse_writes_nothing() {
    let text = "[stream.hls]\nwindow_segments = 12\nstartup_segments = 10\n";
    let fixture = fixture(Some(text), &[], &[]);
    // Without the window, the default (8) is below the startup segments.
    let (status, body) = fixture
        .save(json!({ "remove": ["stream.hls.window_segments"] }))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], "validation_failed");
    assert_eq!(fixture.text(), text);
    assert_eq!(fixture.store.revision(), 0);
}

#[tokio::test]
async fn a_failed_write_leaves_the_file_and_the_engine_unchanged() {
    let io = FileIo {
        rename: |_, _| Err(io::Error::other("injected rename failure")),
        ..FileIo::default()
    };
    let text = "[stream.hls]\nwindow_segments = 10\n";
    let fixture = fixture_io(Some(text), &[], &[], io);
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 12 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["error"]["code"], "config_write_failed");
    assert_eq!(fixture.text(), text);
    fixture.assert_no_temporary();
    assert_eq!(fixture.store.revision(), 1);
    let read = fixture.get("/properties/stream.hls.window_segments").await;
    assert_eq!(read["saved"], false);
}

#[tokio::test]
async fn a_failed_directory_sync_still_records_the_save() {
    let io = FileIo {
        sync_dir: |_| Err(io::Error::other("injected sync failure")),
        ..FileIo::default()
    };
    let fixture = fixture_io(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[], io);
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 12 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["error"]["code"], "config_sync_failed");
    assert_eq!(body["written"], json!(["stream.hls.window_segments"]));
    assert_eq!(fixture.text(), "[stream.hls]\nwindow_segments = 12\n");
    // The engine does not mistake its own write for an external edit.
    let read = fixture.get("/properties/stream.hls.window_segments").await;
    assert_eq!(read["saved"], true);
    let list = fixture.get("/properties").await;
    assert_eq!(list["config_file"]["changed_on_disk"], false);
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 13 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(
        (status, body["error"]["code"].clone()),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!("config_sync_failed")
        ),
        "saving again re-runs the whole sequence"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_linked_config_file_stays_a_link() {
    let fixture = fixture(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[]);
    let real = fixture.dir.join("real.toml");
    std::fs::rename(&fixture.path, &real).unwrap();
    std::os::unix::fs::symlink(&real, &fixture.path).unwrap();
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 12 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(std::fs::symlink_metadata(&fixture.path)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(
        std::fs::read_to_string(&real).unwrap(),
        "[stream.hls]\nwindow_segments = 12\n"
    );
}

#[tokio::test]
async fn without_a_config_file_a_save_is_refused() {
    let dir = TestDir::new("props-save");
    let store = store_over(Layers::default(), &dir, &[], FileIo::default());
    let app = crate::props::api::mount_store(Router::new(), store);
    let (status, text) = send(app, save_request(Some(&json!({})))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(text.contains("config_file_disabled"), "{text}");
}

#[tokio::test]
async fn bad_save_requests_are_refused_before_anything_runs() {
    let fixture = fixture(Some(""), &[], &[]);
    let cases = [
        (json!({ "mode": "all" }), StatusCode::BAD_REQUEST),
        (json!({ "force": "yes" }), StatusCode::BAD_REQUEST),
        (json!({ "paths": "stream" }), StatusCode::BAD_REQUEST),
        (json!({ "other": 1 }), StatusCode::BAD_REQUEST),
        (json!([]), StatusCode::BAD_REQUEST),
        (json!({ "paths": ["nope"] }), StatusCode::NOT_FOUND),
        (json!({ "remove": ["stream.hls"] }), StatusCode::NOT_FOUND),
    ];
    for (body, expected) in cases {
        let (status, response) = fixture.save(body.clone()).await;
        assert_eq!(status, expected, "{body}: {response}");
    }

    // A body needs the JSON content type; a cross-site browser request is refused first.
    let request = Request::post("/properties/save")
        .header(header::HOST, "127.0.0.1:6878")
        .header(header::CONTENT_TYPE, "text/plain")
        .body(Body::from("{}"))
        .unwrap();
    let (status, _) = send(fixture.app(), request).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let request = Request::post("/properties/save")
        .header(header::HOST, "127.0.0.1:6878")
        .header(header::ORIGIN, "http://evil.example")
        .body(Body::empty())
        .unwrap();
    let (status, text) = send(fixture.app(), request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(text.contains("cross_origin"), "{text}");
    assert_eq!(fixture.text(), "");
}

#[test]
fn shadowing_names_the_layer_that_wins_at_the_next_start() {
    let env: Env = Arc::new(|name| (name == "OUTPACE_MAX_SESSIONS").then(|| "2".into()));
    let mut layers = Layers::default();
    assert_eq!(
        shadowing(&layers, &crate::props::ENGINE_MAX_SESSIONS, &env).as_deref(),
        Some("env:OUTPACE_MAX_SESSIONS")
    );
    layers.cli.insert(
        crate::props::ENGINE_MAX_SESSIONS.path,
        Setting {
            raw: Some("3".into()),
            display: "3".into(),
            line: None,
            origin: None,
        },
    );
    assert_eq!(
        shadowing(&layers, &crate::props::ENGINE_MAX_SESSIONS, &env).as_deref(),
        Some("cli")
    );
    assert_eq!(shadowing(&layers, &crate::props::HTTP_BIND, &env), None);
}

#[test]
fn edit_finds_a_key_however_the_file_spells_it() {
    // Startup reads a quoted key holding dots as the property it names.
    let quoted = "\"engine.max_sessions\" = 4 # four\n";
    assert_eq!(
        parse_toml(quoted).unwrap()["engine.max_sessions"].raw,
        Some("4".into())
    );
    let removed = edit(quoted, &[], &["engine.max_sessions"]).unwrap();
    assert!(
        !parse_toml(&removed)
            .unwrap()
            .contains_key("engine.max_sessions"),
        "{removed}"
    );
    let updated = edit(quoted, &[("engine.max_sessions", "6")], &[]).unwrap();
    assert_eq!(updated, "\"engine.max_sessions\" = 6 # four\n");

    // A quoted key under a table header.
    let text = "[stream]\n\"hls.window_segments\" = 10\n";
    let updated = edit(text, &[("stream.hls.window_segments", "11")], &[]).unwrap();
    assert_eq!(updated, "[stream]\n\"hls.window_segments\" = 11\n");
    let removed = edit(text, &[], &["stream.hls.window_segments"]).unwrap();
    assert_eq!(removed, "[stream]\n");

    // Two spellings of one property: a write keeps the first and deletes the other.
    let twice = "\"engine.max_sessions\" = 4\n\n[engine]\nmax_sessions = 5\n";
    let updated = edit(twice, &[("engine.max_sessions", "6")], &[]).unwrap();
    assert_eq!(updated.matches("max_sessions").count(), 1, "{updated}");
    assert_eq!(
        parse_toml(&updated).unwrap()["engine.max_sessions"].raw,
        Some("6".into())
    );
    let removed = edit(twice, &[], &["engine.max_sessions"]).unwrap();
    assert!(!removed.contains("max_sessions"), "{removed}");
}

#[tokio::test]
async fn a_quoted_key_is_removed_from_the_file() {
    let fixture = fixture(
        Some("\"engine.max_sessions\" = 4\nstream.hls.window_segments = 10\n"),
        &[],
        &[],
    );
    let (status, body) = fixture
        .save(json!({ "remove": ["engine.max_sessions"] }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["removed"], json!(["engine.max_sessions"]));
    assert_eq!(fixture.text(), "stream.hls.window_segments = 10\n");
}

#[tokio::test]
async fn an_api_value_equal_to_the_default_is_written() {
    let fixture = fixture(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[]);
    // 8 is the built-in default: the operator chose it over the file's 10.
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 8 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["written"], json!(["stream.hls.window_segments"]));
    assert_eq!(fixture.text(), "[stream.hls]\nwindow_segments = 8\n");
}

#[tokio::test]
async fn a_cancelled_save_still_commits_what_it_wrote() {
    let io = FileIo {
        rename: |from, to| {
            std::thread::sleep(std::time::Duration::from_millis(300));
            std::fs::rename(from, to)
        },
        ..FileIo::default()
    };
    let fixture = fixture_io(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[], io);
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 12 } }))
        .await;
    // The client goes away while the file is being replaced.
    let cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(20),
        fixture.save(json!({})),
    )
    .await;
    assert!(cancelled.is_err(), "the save outlived the timeout");
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;

    assert_eq!(fixture.text(), "[stream.hls]\nwindow_segments = 12\n");
    assert_eq!(fixture.store.revision(), 2, "the save committed");
    let read = fixture.get("/properties/stream.hls.window_segments").await;
    assert_eq!(read["saved"], true);
    // The engine does not take its own write for an external edit.
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 13 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn a_save_with_nothing_left_retries_a_failed_directory_sync() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static SYNCS: AtomicUsize = AtomicUsize::new(0);
    let io = FileIo {
        sync_dir: |_| match SYNCS.fetch_add(1, Ordering::SeqCst) {
            0 => Err(io::Error::other("injected sync failure")),
            _ => Ok(()),
        },
        ..FileIo::default()
    };
    let fixture = fixture_io(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[], io);
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 12 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(
        (status, body["error"]["code"].clone()),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!("config_sync_failed")
        )
    );
    assert_eq!(SYNCS.load(Ordering::SeqCst), 1);

    // The same request has nothing left to write, but still syncs the directory.
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["written"], json!([]));
    assert_eq!(SYNCS.load(Ordering::SeqCst), 2);
    // Once synced, a save with nothing to write does nothing.
    let (status, _) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(SYNCS.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_recorded_stamp_is_the_file_the_save_wrote() {
    let io = FileIo {
        // An editor rewrites the file, keeping its length, right after the rename.
        rename: |from, to| {
            std::fs::rename(from, to)?;
            let len = std::fs::metadata(to)?.len() as usize;
            std::fs::write(to, vec![b'#'; len])?;
            let edited = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
            std::fs::OpenOptions::new()
                .write(true)
                .open(to)?
                .set_modified(edited)
        },
        ..FileIo::default()
    };
    let fixture = fixture_io(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[], io);
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 12 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let list = fixture.get("/properties").await;
    assert_eq!(list["config_file"]["changed_on_disk"], true);
}

#[tokio::test]
async fn a_forced_save_with_nothing_to_write_adopts_the_file() {
    let fixture = fixture(Some("[stream.hls]\nwindow_segments = 10\n"), &[], &[]);
    std::fs::write(&fixture.path, "[stream.hls]\nwindow_segments = 11\n").unwrap();
    let (status, body) = fixture.save(json!({ "force": true })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["written"], json!([]));
    assert_eq!(body["revision"], 1);
    assert_eq!(fixture.text(), "[stream.hls]\nwindow_segments = 11\n");
    // Reads report the file's value, still pending until restart.
    let read = fixture.get("/properties/stream.hls.window_segments").await;
    assert_eq!(read["value"], 11);
    assert_eq!(read["source"], "file");
    assert_eq!(read["pending"]["effective"], 10);
    let list = fixture.get("/properties").await;
    assert_eq!(list["config_file"]["changed_on_disk"], false);
    // The next save is not refused.
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // A file whose configuration is invalid is not adopted.
    let invalid = "[stream.hls]\nstartup_segments = 10\n";
    std::fs::write(&fixture.path, invalid).unwrap();
    let (status, body) = fixture.save(json!({ "force": true })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], "validation_failed");
    assert_eq!(fixture.text(), invalid);
    assert_eq!(fixture.store.revision(), 1);
    let (status, _) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn a_forced_save_rewrites_a_saved_secret_the_file_lost() {
    let fixture = fixture(Some(""), &[], &[]);
    fixture
        .patch(json!({ "set": { "proxy.url": PROXY_SECRET } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(
        (status, body["written"].clone()),
        (StatusCode::OK, json!(["proxy.url"]))
    );
    // The operator deletes it by hand; the process's marker is now stale.
    std::fs::write(&fixture.path, "").unwrap();
    let (status, body) = fixture
        .save(json!({ "force": true, "paths": ["proxy.url"] }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["written"], json!(["proxy.url"]));
    assert!(fixture.text().contains(PROXY_SECRET));
    let read = fixture.get("/properties/proxy.url").await;
    assert_eq!(read["saved"], true);
}

#[tokio::test]
async fn a_save_never_writes_a_file_startup_would_refuse_as_too_large() {
    let limit = crate::props::layers::MAX_FILE_BYTES as usize;
    let table = "[stream.hls]\nwindow_segments = 10\n";
    let padding = limit - 8 - table.len() - 2;
    let text = format!("#{}\n{table}", "x".repeat(padding));
    let fixture = fixture(Some(&text), &[], &[]);
    fixture
        .patch(json!({ "set": { "stream.hls.startup_segments": 4 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], "config_file_invalid");
    assert!(fixture.text() == text, "the file is unchanged");
    assert_eq!(fixture.store.revision(), 1);
    fixture.assert_no_temporary();
}

#[tokio::test]
async fn the_first_save_syncs_the_parent_of_each_new_directory() {
    use std::sync::Mutex;
    static SYNCED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
    let io = FileIo {
        sync_dir: |dir| {
            SYNCED.lock().unwrap().push(dir.to_owned());
            Ok(())
        },
        ..FileIo::default()
    };
    let fixture = fixture_io(None, &[], &[], io);
    let conf = fixture.path.parent().unwrap().to_owned();
    assert!(!conf.exists());
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 9 } }))
        .await;
    let (status, body) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        std::mem::take(&mut *SYNCED.lock().unwrap()),
        vec![conf.parent().unwrap().to_owned(), conf.clone()]
    );

    // A save into a directory that exists syncs only that directory.
    fixture
        .patch(json!({ "set": { "stream.hls.window_segments": 10 } }))
        .await;
    let (status, _) = fixture.save(json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(*SYNCED.lock().unwrap(), vec![conf]);
}
