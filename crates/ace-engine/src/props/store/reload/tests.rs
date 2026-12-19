use super::*;
use crate::http::guards::{GuardsRx, HttpGuards};
use crate::props::layers::{parse_set, read_layer};
use crate::props::store::{raws, Env, Targets};
use crate::test_dir::TestDir;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use std::path::PathBuf;
use std::sync::Mutex;
use tokio::sync::{watch, Semaphore};
use tower::ServiceExt;

/// A relay token used below; no response may contain it.
const TOKEN: &str = "relay-token-sentinel-0001";

/// Listener units that record what they were asked to run.
struct FakeUnits {
    calls: Mutex<Vec<(&'static str, Arc<Config>)>>,
    failures: Mutex<BTreeMap<&'static str, UnitFailure>>,
    /// A permit per reload; a test takes them all to hold a reload inside a unit.
    gate: Semaphore,
    entered: Semaphore,
}

impl FakeUnits {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::default(),
            failures: Mutex::default(),
            gate: Semaphore::new(Semaphore::MAX_PERMITS),
            entered: Semaphore::new(0),
        })
    }

    fn names(&self) -> Vec<&'static str> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.0)
            .collect()
    }

    fn last(&self) -> Arc<Config> {
        self.calls.lock().unwrap().last().unwrap().1.clone()
    }

    fn fail(&self, unit: &'static str, failure: Option<UnitFailure>) {
        let mut failures = self.failures.lock().unwrap();
        match failure {
            Some(failure) => failures.insert(unit, failure),
            None => failures.remove(unit),
        };
    }

    fn hold(&self) {
        self.gate.forget_permits(Semaphore::MAX_PERMITS);
    }
}

impl Units for FakeUnits {
    fn reload(
        self: Arc<Self>,
        unit: Unit,
        config: Arc<Config>,
    ) -> BoxFuture<'static, Result<(), UnitFailure>> {
        Box::pin(async move {
            self.entered.add_permits(1);
            self.gate.acquire().await.unwrap().forget();
            let name = unit_name(unit);
            self.calls.lock().unwrap().push((name, config));
            match self.failures.lock().unwrap().get(name) {
                Some(failure) => Err(*failure),
                None => Ok(()),
            }
        })
    }
}

struct Fixture {
    store: Arc<PropertyStore>,
    units: Arc<FakeUnits>,
    guards: GuardsRx,
    path: PathBuf,
    dir: TestDir,
}

/// A store with the config file `text` and fake units, over a fixed environment.
fn fixture(text: &str) -> Fixture {
    fixture_with(text, &[], &[], |_| {})
}

fn fixture_with(
    text: &str,
    extra: &[(&str, &str)],
    cli: &[&str],
    adjust: impl FnOnce(&mut Config),
) -> Fixture {
    let dir = TestDir::new("props-reload");
    let path = dir.join("outpace.toml");
    std::fs::write(&path, text).unwrap();
    let mut layers = Layers {
        file: Some(read_layer(&path, "config file", true).unwrap()),
        ..Layers::default()
    };
    for arg in cli {
        let (prop, setting) = parse_set(arg).unwrap();
        layers.cli.insert(prop.path, setting);
    }
    let mut vars: BTreeMap<String, OsString> = BTreeMap::from([(
        "OUTPACE_DATA_DIR".to_owned(),
        dir.join("data").into_os_string(),
    )]);
    for (name, value) in extra {
        vars.insert((*name).to_owned(), OsString::from(value));
    }
    let env: Env = Arc::new(move |name| vars.get(name).cloned());
    let mut config = check(&raws(&layers, &env)).expect("valid test configuration");
    adjust(&mut config);
    let (guards_tx, guards) = watch::channel(Arc::new(HttpGuards::from_config(&config)));
    let targets = Targets {
        guards: Some(guards_tx),
        ..Targets::default()
    };
    let store = PropertyStore::new(layers, config, env, targets);
    let units = FakeUnits::new();
    let attached: Arc<dyn Units> = units.clone();
    store.attach_units(Arc::downgrade(&attached));
    Fixture {
        store,
        units,
        guards,
        path,
        dir,
    }
}

impl Fixture {
    fn app(&self) -> Router {
        crate::props::api::mount_store(Router::new(), self.store.clone())
    }

    fn write(&self, text: &str) {
        std::fs::write(&self.path, text).unwrap();
    }

    async fn send(&self, request: Request<Body>) -> (StatusCode, JsonValue) {
        send(self.app(), self.path.clone(), request).await
    }

    async fn patch(&self, body: JsonValue) -> JsonValue {
        let (status, body) = self
            .send(request("PATCH", "/properties", Some(&body)))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }

    async fn reload(&self, body: Option<JsonValue>) -> (StatusCode, JsonValue) {
        self.send(request("POST", "/engine/reload", body.as_ref()))
            .await
    }

    async fn reread(&self) -> (StatusCode, JsonValue) {
        self.reload(Some(json!({"reread_file": true}))).await
    }

    async fn get(&self, uri: &str) -> JsonValue {
        let (status, body) = self.send(request("GET", uri, None)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }
}

fn request(method: &str, uri: &str, body: Option<&JsonValue>) -> Request<Body> {
    let builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:6878");
    match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

/// Answer `request`. No response to a write names the config file or a relay token.
async fn send(app: Router, path: PathBuf, request: Request<Body>) -> (StatusCode, JsonValue) {
    let read = request.method() == "GET";
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(!text.contains(TOKEN), "{text}");
    if !read {
        assert!(!text.contains(path.to_str().unwrap()), "{text}");
    }
    (
        status,
        serde_json::from_str(&text).unwrap_or(JsonValue::Null),
    )
}

fn none_pending() -> JsonValue {
    json!({"reload": [], "restart": []})
}

#[tokio::test]
async fn a_reload_with_nothing_pending_changes_nothing() {
    let fx = fixture("");
    for body in [
        None,
        Some(json!({})),
        Some(json!({"reread_file": false})),
        Some(json!({"reread_file": true})),
    ] {
        let (status, body) = fx.reload(body).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body,
            json!({"revision": 0, "applied": [], "reloaded": [], "failed": [], "pending": none_pending()})
        );
    }
    assert!(fx.units.names().is_empty());
}

#[tokio::test]
async fn a_reload_applies_every_pending_unit_once_and_http_last() {
    let fx = fixture("");
    let before = fx.store.effective();
    let body = fx
        .patch(json!({"set": {
            "http.bind": "127.0.0.1:7000",
            "peer.listen": "127.0.0.1:7001",
            "peer.inbound.enabled": true,
            "broadcast.ingest.rtmp.bind": "127.0.0.1:7002",
            "relay.bind": "127.0.0.1:7003",
            "relay.rate_per_minute": 77,
            "cast.enabled": false
        }}))
        .await;
    // Accepted, and nothing runs it yet.
    for entry in body["pending"].as_array().unwrap() {
        if entry["apply"] == "reload" {
            assert_eq!(entry["needs"], "reload", "{entry}");
        }
    }
    assert_eq!(fx.store.effective().bind, before.bind);
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["relay", "rtmp", "peer", "http"]));
    assert_eq!(fx.units.names(), ["relay", "rtmp", "peer", "http"]);
    assert_eq!(body["pending"]["reload"], json!([]));
    assert_eq!(body["failed"], json!([]));
    let running = fx.store.effective();
    assert_eq!(running.bind.port(), 7000);
    assert_eq!(running.peer_listen.port(), 7001);
    assert_eq!(running.rtmp_bind.port(), 7002);
    assert_eq!(running.relay.as_ref().unwrap().rate_per_minute, 77);
    let read = fx.get("/properties/http.bind").await;
    assert_eq!(read["value"], "127.0.0.1:7000", "{read}");
    assert_eq!(read["pending"], JsonValue::Null, "{read}");
    // Each unit is its own revision.
    assert_eq!(body["revision"], 5);
}

#[tokio::test]
async fn a_failed_unit_stays_pending_while_the_others_reload() {
    let fx = fixture("");
    fx.units
        .fail("rtmp", Some(UnitFailure::kept("bind_failed")));
    fx.patch(json!({"set": {
        "http.bind": "127.0.0.1:7000",
        "broadcast.ingest.rtmp.bind": "127.0.0.1:7002",
    }}))
    .await;
    let running = fx.store.effective().rtmp_bind;
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(
        body,
        json!({
            "error": {"code": "reload_failed"},
            "revision": 2,
            "applied": [],
            "reloaded": ["http"],
            "failed": [{"unit": "rtmp", "code": "bind_failed", "kept": "previous"}],
            "pending": {"reload": ["broadcast.ingest.rtmp.bind"], "restart": []}
        })
    );
    assert_eq!(fx.store.effective().bind.port(), 7000);
    assert_eq!(fx.store.effective().rtmp_bind, running);
    let read = fx.get("/properties/broadcast.ingest.rtmp.bind").await;
    assert_eq!(read["value"], "127.0.0.1:7002");
    assert_eq!(read["pending"]["needs"], "reload");
    assert_eq!(read["pending"]["effective"], running.to_string());

    // Only what is still pending is tried again.
    fx.units.fail("rtmp", None);
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["rtmp"]));
    assert_eq!(fx.units.names(), ["rtmp", "http", "rtmp"]);
    assert_eq!(fx.store.effective().rtmp_bind.port(), 7002);
}

#[tokio::test]
async fn a_change_taken_back_before_the_reload_rebuilds_nothing() {
    let fx = fixture("");
    fx.patch(json!({"set": {"http.bind": "127.0.0.1:7000"}}))
        .await;
    fx.patch(json!({"unset": ["http.bind"]})).await;
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(fx.units.names().is_empty());
}

#[tokio::test]
async fn a_reload_without_listeners_fails_and_keeps_everything() {
    let dir = TestDir::new("props-reload-none");
    let data = dir.join("data").into_os_string();
    let env: Env = Arc::new(move |name| (name == "OUTPACE_DATA_DIR").then(|| data.clone()));
    let layers = Layers::default();
    let config = check(&raws(&layers, &env)).unwrap();
    let before = config.bind;
    let store = PropertyStore::new(layers, config, env, Targets::default());
    let app = crate::props::api::mount_store(Router::new(), store.clone());
    let set = json!({"set": {"http.bind": "127.0.0.1:7000"}});
    let path = dir.join("none");
    send(
        app.clone(),
        path.clone(),
        request("PATCH", "/properties", Some(&set)),
    )
    .await;
    let reload = || request("POST", "/engine/reload", None);
    let (status, body) = send(app.clone(), path.clone(), reload()).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["failed"][0]["code"], "unavailable", "{body}");
    // Attached once, then the engine stopped.
    let units: Arc<dyn Units> = FakeUnits::new();
    store.attach_units(Arc::downgrade(&units));
    drop(units);
    let (_, body) = send(app, path, reload()).await;
    assert_eq!(body["failed"][0]["code"], "shutting_down", "{body}");
    assert_eq!(store.effective().bind, before);
}

#[tokio::test]
async fn writes_saves_and_reloads_are_refused_while_one_runs() {
    let fx = fixture("");
    fx.patch(json!({"set": {"http.bind": "127.0.0.1:7000"}}))
        .await;
    fx.units.hold();
    let running = tokio::spawn({
        let (app, path) = (fx.app(), fx.path.clone());
        send(app, path, request("POST", "/engine/reload", None))
    });
    fx.units.entered.acquire().await.unwrap().forget();

    let set = json!({"set": {"engine.max_sessions": 3}});
    for refused in [
        request("PATCH", "/properties", Some(&set)),
        request("POST", "/properties/save", None),
        request("POST", "/engine/reload", None),
    ] {
        let (status, body) = fx.send(refused).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], "reload_in_progress");
    }
    // Reads are not blocked, and still show the old address running.
    let read = fx.get("/properties/http.bind").await;
    assert_eq!(read["pending"]["needs"], "reload");

    fx.units.gate.add_permits(1);
    let (status, body) = running.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    fx.units.gate.add_permits(1);
    assert_eq!(fx.store.effective().max_sessions, 0);
    fx.patch(set).await;
    assert_eq!(fx.store.effective().max_sessions, 3);
}

/// A write that waits for another one when a reload begins is refused too, not queued.
#[tokio::test]
async fn a_write_waiting_for_the_lock_is_refused_once_a_reload_begins() {
    let fx = fixture("");
    let writer = fx.store.acquire().await.unwrap();
    let waiting = fx.store.acquire();
    tokio::pin!(waiting);
    assert!(futures::poll!(&mut waiting).is_pending());
    let reload = tokio::spawn({
        let store = fx.store.clone();
        async move { store.reload(false).await }
    });
    assert!(waiting.await.is_none());
    drop(writer);
    reload.await.unwrap().unwrap();
    assert!(fx.store.acquire().await.is_some());
}

#[tokio::test]
async fn a_client_that_hangs_up_does_not_stop_its_reload() {
    let fx = fixture("");
    fx.patch(json!({"set": {
        "http.bind": "127.0.0.1:7000",
        "broadcast.ingest.rtmp.bind": "127.0.0.1:7002",
    }}))
    .await;
    fx.units.hold();
    let client = tokio::spawn({
        let (app, path) = (fx.app(), fx.path.clone());
        send(app, path, request("POST", "/engine/reload", None))
    });
    fx.units.entered.acquire().await.unwrap().forget();
    client.abort();
    assert!(client.await.unwrap_err().is_cancelled());
    fx.units.gate.add_permits(2);
    fx.store.reload_finished().await;
    assert_eq!(fx.units.names(), ["rtmp", "http"]);
    assert_eq!(fx.store.effective().bind.port(), 7000);
    assert_eq!(fx.get("/properties").await["pending"], none_pending());
}

#[tokio::test]
async fn a_reread_file_applies_live_and_listener_changes() {
    let fx = fixture("[engine]\nmax_sessions = 2\n[compat]\nenabled = true\n");
    fx.patch(json!({"set": {"engine.max_sessions": 5}})).await;
    fx.write(
        "[engine]\nmax_sessions = 9\n[compat]\nenabled = false\n[http]\nbind = \"127.0.0.1:7000\"\n",
    );
    // Without `reread_file` the file is not looked at.
    let (_, body) = fx.reload(None).await;
    assert_eq!(body["applied"], json!([]), "{body}");
    assert!(fx.units.names().is_empty());

    let (status, body) = fx.reread().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"], json!(["compat.enabled"]));
    assert_eq!(body["reloaded"], json!(["http"]));
    assert_eq!(body["pending"], none_pending());
    // The API value still wins over the file, the live change reached the running engine, and
    // the listener was given all of it.
    assert_eq!(fx.store.effective().max_sessions, 5);
    assert!(!fx.guards.borrow().compat);
    let running = fx.units.last();
    assert_eq!((running.bind.port(), running.max_sessions), (7000, 5));
    let read = fx.get("/properties/engine.max_sessions").await;
    assert_eq!(read["source"], "api");
    // The same file again changes nothing.
    let revision = fx.store.revision();
    let (_, body) = fx.reread().await;
    assert_eq!(body["reloaded"], json!([]), "{body}");
    assert_eq!(fx.store.revision(), revision);
}

#[tokio::test]
async fn a_removed_file_falls_back_to_the_layers_below_it() {
    let fx = fixture("[engine]\nmax_sessions = 2\n");
    std::fs::remove_file(&fx.path).unwrap();
    let (status, body) = fx.reread().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"], json!(["engine.max_sessions"]));
    assert_eq!(fx.store.effective().max_sessions, 0);
}

#[tokio::test]
async fn a_broken_file_changes_nothing_not_even_pending_units() {
    let fx = fixture("[engine]\nmax_sessions = 2\n");
    fx.patch(json!({"set": {"http.bind": "127.0.0.1:7000"}}))
        .await;
    let missing = fx.dir.join("no-such-key-file");
    let broken = [
        (
            "[engine\nmax_sessions = 3\n".to_owned(),
            "config_file_invalid",
        ),
        (
            "[engine]\nno_such_key = 3\n".to_owned(),
            "config_file_invalid",
        ),
        (
            "[engine]\nmax_sessions = 3\n[stream.hls]\nstartup_segments = 50\n".to_owned(),
            "validation_failed",
        ),
        // Neither the token nor the path a file names is repeated.
        (
            format!("[relay]\nbind = \"127.0.0.1:7003\"\ntokens = [\"{TOKEN}\", \"{TOKEN}\"]\n"),
            "validation_failed",
        ),
        (
            format!(
                "[relay]\nbind = \"127.0.0.1:7003\"\nattestation_key_file = {}\n",
                json!(missing)
            ),
            "validation_failed",
        ),
    ];
    for (text, code) in broken {
        fx.write(&text);
        let (status, body) = fx.reread().await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{text}: {body}");
        assert_eq!(body["error"]["code"], code, "{text}: {body}");
        assert!(!body.to_string().contains("no-such-key-file"), "{body}");
    }
    assert_eq!(fx.store.revision(), 1);
    assert_eq!(fx.store.effective().max_sessions, 2);
    assert!(fx.units.names().is_empty());
    let read = fx.get("/properties").await;
    assert_eq!(
        read["pending"],
        json!({"reload": ["http.bind"], "restart": []})
    );
}

/// A secret of a listener unit cannot be probed: it always reads as changed until a reload
/// applies it, also when it is the value already running.
#[tokio::test]
async fn a_relay_token_is_pending_until_reloaded_and_never_confirmed() {
    let fx = fixture(&format!(
        "[relay]\nbind = \"127.0.0.1:7003\"\ntokens = [\"{TOKEN}\"]\n"
    ));
    for guess in [TOKEN, "another-relay-token-0002"] {
        let body = fx.patch(json!({"set": {"relay.tokens": [guess]}})).await;
        assert_eq!(body["unchanged"], json!([]), "{body}");
        assert_eq!(body["pending"][0]["path"], "relay.tokens", "{body}");
        assert_eq!(body["pending"][0]["needs"], "reload", "{body}");
        let (status, body) = fx.reload(None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["reloaded"], json!(["relay"]), "{body}");
        assert_eq!(body["pending"], none_pending(), "{body}");
        let expected = fx.store.effective().relay.clone().unwrap();
        assert_eq!(fx.units.last().relay, Some(expected));
    }
    assert_eq!(fx.units.names(), ["relay", "relay"]);
}

/// The key file changed after the write that read it: the reload serves the new key, and then
/// nothing is pending.
#[tokio::test]
async fn a_key_file_changed_before_the_reload_is_not_pending_after_it() {
    let fx = fixture("[relay]\nbind = \"127.0.0.1:7003\"\n");
    let key = fx.dir.join("relay.key");
    let write = |byte: &str| {
        std::fs::write(&key, byte.repeat(32)).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
    };
    write("11");
    fx.patch(json!({"set": {"relay.attestation_key_file": key}}))
        .await;
    write("22");
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["relay"]), "{body}");
    assert_eq!(body["pending"], none_pending(), "{body}");
    let (_, body) = fx.reload(None).await;
    assert_eq!(body["reloaded"], json!([]), "{body}");
}

/// A resolver naming a local token source waits for a restart: a reload, which an API caller
/// can ask for, must not send the file to a resolver that caller chose.
#[tokio::test]
async fn a_resolver_with_a_token_source_stays_held_through_a_reload() {
    let fx = fixture("");
    let secret = fx.dir.join("token");
    std::fs::write(&secret, TOKEN).unwrap();
    let entry = format!(
        "https://collector.example.net token-file={}",
        secret.display()
    );
    fx.patch(json!({"set": {"discovery.resolvers": [entry], "http.bind": "127.0.0.1:7000"}}))
        .await;
    for reread in [false, true] {
        let (status, body) = fx.reload(Some(json!({"reread_file": reread}))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["applied"], json!([]), "{body}");
        assert_eq!(
            body["pending"],
            json!({"reload": [], "restart": ["discovery.resolvers"]})
        );
    }
    assert!(fx.store.effective().resolvers.is_empty());
    assert!(fx.units.last().resolvers.is_empty());
    let read = fx.get("/properties/discovery.resolvers").await;
    assert_eq!(read["pending"]["needs"], "restart");
    // The same entry arriving through the file is held as well.
    fx.patch(json!({"unset": ["discovery.resolvers"]})).await;
    fx.write(&format!("[discovery]\nresolvers = [{}]\n", json!(entry)));
    let (status, body) = fx.reread().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pending"]["restart"], json!(["discovery.resolvers"]));
    assert!(fx.store.effective().resolvers.is_empty());
}

/// Only the listener and declaration units reload; the rest waits for a restart.
#[tokio::test]
async fn properties_outside_the_units_still_need_a_restart() {
    let fx = fixture("");
    let body = fx
        .patch(json!({"set": {"store.cache.type": "disk", "broadcast.sources": {"demo": {"url": SOURCE}}}}))
        .await;
    let needs = |path: &str| {
        let entries = body["pending"].as_array().unwrap();
        let entry = entries.iter().find(|entry| entry["path"] == path).unwrap();
        entry["needs"].clone()
    };
    assert_eq!(needs("store.cache.type"), "restart");
    assert_eq!(needs("broadcast.sources"), "reload");
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["broadcast_sources"]));
    assert_eq!(
        body["pending"],
        json!({"reload": [], "restart": ["store.cache.type"]})
    );
    assert_eq!(fx.store.effective().broadcast_sources.len(), 1);
    assert_eq!(fx.units.last().broadcast_sources.len(), 1);
}

/// A source URL with a token in it.
const SOURCE: &str = "https://source.example/live.ts?token=source-token-sentinel";

/// A declaration is a secret: a guess of the running value is never confirmed, nor repeated.
#[tokio::test]
async fn a_declaration_is_pending_until_reloaded_and_never_confirmed() {
    let fx = fixture_with(
        &format!(
            "[broadcast.sources.demo]\nurl = \"{SOURCE}\"\n[support.sources]\nkept = \"0123456789abcdef0123456789abcdef01234567\"\n"
        ),
        &[],
        &[],
        |_| {},
    );
    let support = "0123456789abcdef0123456789abcdef01234567";
    for (sources, guess) in [
        (json!({"demo": {"url": SOURCE}}), json!({"kept": support})),
        (
            json!({"demo": {"url": "https://other.example/live.ts"}}),
            json!({"kept": "fedcba9876543210fedcba9876543210fedcba98"}),
        ),
    ] {
        let set = json!({"set": {"broadcast.sources": sources, "support.sources": guess}});
        let body = fx.patch(set).await;
        assert_eq!(body["unchanged"], json!([]), "{body}");
        assert_eq!(body["pending"].as_array().unwrap().len(), 2, "{body}");
        let read = fx
            .get("/properties?prefix=broadcast.sources,support.sources")
            .await;
        let text = read.to_string();
        assert!(
            !text.contains("sentinel") && !text.contains(support),
            "{text}"
        );
        let (status, body) = fx.reload(None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["reloaded"], json!(["support", "broadcast_sources"]));
        assert_eq!(body["pending"], none_pending(), "{body}");
    }
}

/// Support needs inbound serving: the two reload in the order that lets each run.
#[tokio::test]
async fn support_waits_for_inbound_serving_and_goes_before_it() {
    let fx = fixture_with("", &[("OUTPACE_ENABLE_INBOUND", "0")], &[], |_| {});
    let support = json!({"one": "0123456789abcdef0123456789abcdef01234567"});
    let body = fx
        .patch(json!({"set": {"support.sources": support, "peer.inbound.enabled": true}}))
        .await;
    let entries = body["pending"].as_array().unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry["path"] == "support.sources")
        .unwrap();
    assert_eq!(entry["needs"], "reload", "{body}");
    assert_eq!(
        entry["blocked_by"],
        json!(["peer.inbound.enabled"]),
        "{body}"
    );
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["peer", "support"]));
    // Inbound cannot go while support runs.
    let (status, body) = fx
        .send(request(
            "PATCH",
            "/properties",
            Some(&json!({"set": {"peer.inbound.enabled": false}})),
        ))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(!body.to_string().contains("0123456789abcdef"), "{body}");
    fx.patch(json!({"unset": ["support.sources", "peer.inbound.enabled"]}))
        .await;
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["support", "peer"]));
    assert!(fx.store.effective().support_sources.is_empty());
}

/// Turning private sources off together with removing them: the switch waits for the sources.
#[tokio::test]
async fn private_sources_go_before_the_switch_that_forbids_them() {
    let fx = fixture(
        "[broadcast]\nsources_allow_non_global = true\n[broadcast.sources.lan]\nurl = \"http://192.168.1.20/live.ts\"\n",
    );
    let body = fx
        .patch(json!({"set": {
            "broadcast.sources_allow_non_global": false,
            "broadcast.sources": {"web": {"url": SOURCE}},
        }}))
        .await;
    let entries = body["pending"].as_array().unwrap();
    let switch = entries
        .iter()
        .find(|entry| entry["path"] == "broadcast.sources_allow_non_global")
        .unwrap();
    assert_eq!(switch["needs"], "reload", "{body}");
    assert_eq!(switch["blocked_by"], json!(["broadcast.sources"]), "{body}");
    assert!(fx.store.effective().allow_non_global_broadcast_source);
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["broadcast_sources"]));
    assert_eq!(
        body["applied"],
        json!(["broadcast.sources_allow_non_global"])
    );
    assert_eq!(body["pending"], none_pending(), "{body}");
    assert!(!fx.store.effective().allow_non_global_broadcast_source);
}

/// A unit that applied part of a change is tried again, also once the change is taken back
/// in the file and nothing is pending.
#[tokio::test]
async fn a_partly_applied_unit_is_tried_again_with_its_old_settings() {
    let old = format!("[broadcast.sources.demo]\nurl = \"{SOURCE}\"\n");
    let fx = fixture(&old);
    let partial = UnitFailure {
        code: "producer_conflict",
        kept: "partial",
    };
    fx.units.fail("broadcast_sources", Some(partial));
    fx.write("[broadcast.sources.other]\nurl = \"https://other.example/live.ts\"\n");
    let (_, body) = fx.reread().await;
    let failure = |code, kept| json!([{"unit": "broadcast_sources", "code": code, "kept": kept}]);
    assert_eq!(body["failed"], failure("producer_conflict", "partial"));
    fx.write(&old);
    fx.units.fail(
        "broadcast_sources",
        Some(UnitFailure::kept("broadcast_stopping")),
    );
    let (_, body) = fx.reread().await;
    assert_eq!(body["pending"], none_pending(), "{body}");
    assert_eq!(body["failed"], failure("broadcast_stopping", "partial"));
    fx.units.fail("broadcast_sources", None);
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["broadcast_sources"]));
    assert!(fx.units.last().broadcast_sources.contains_key("demo"));
    let (_, body) = fx.reload(None).await;
    assert_eq!(body["reloaded"], json!([]));
}

/// Valid as configured, but not with what an embedder runs: held, and never handed to a unit.
#[tokio::test]
async fn a_unit_the_running_config_refuses_is_held() {
    let fx = fixture_with("", &[], &[], |config| {
        config.peer_policy =
            ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("192.0.2.7:8621")).unwrap();
        config.enable_inbound = false;
        config.enable_port_mapping = false;
        config.max_sessions = 4;
    });
    let body = fx
        .patch(json!({"set": {"relay.bind": "127.0.0.1:7003", "http.bind": "127.0.0.1:7000"}}))
        .await;
    let entries = body["pending"].as_array().unwrap();
    let needs = |path: &str| {
        let entry = entries.iter().find(|entry| entry["path"] == path);
        entry.unwrap()["needs"].clone()
    };
    assert_eq!(needs("http.bind"), "reload", "{body}");
    assert_eq!(needs("relay.bind"), "restart", "{body}");
    // No pending change is what it waits for, so none is named.
    assert!(!body.to_string().contains("blocked_by"), "{body}");
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fx.units.names(), ["http"]);
    assert_eq!(body["pending"]["restart"], json!(["relay.bind"]));
    assert!(fx.store.effective().relay.is_none());
    // What the embedder set without any layer survives the reload.
    let running = fx.units.last();
    assert_eq!(running.max_sessions, 4);
    assert!(running.peer_policy.is_private() && !running.enable_inbound);
}

/// A file that vanished after the change was accepted is reported, not skipped in silence.
#[tokio::test]
async fn a_change_that_no_longer_validates_fails_its_reload() {
    let fx = fixture("");
    let tokens = fx.dir.join("relay-tokens");
    std::fs::write(&tokens, TOKEN).unwrap();
    fx.patch(json!({"set": {"relay.bind": "127.0.0.1:7003", "relay.tokens_file": tokens}}))
        .await;
    std::fs::remove_file(&tokens).unwrap();
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(
        body["failed"],
        json!([{"unit": "relay", "code": "invalid_config", "kept": "previous"}])
    );
    assert!(!body.to_string().contains("relay-tokens"), "{body}");
    assert!(fx.units.names().is_empty());
    std::fs::write(&tokens, TOKEN).unwrap();
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["relay"]));
}

#[tokio::test]
async fn the_route_is_guarded_and_its_body_is_checked() {
    let fx = fixture("");
    fx.patch(json!({"set": {"http.bind": "127.0.0.1:7000"}}))
        .await;
    for body in [
        json!([]),
        json!("x"),
        json!({"reread_file": "yes"}),
        json!({"reread": true}),
    ] {
        let (status, answer) = fx.reload(Some(body.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
    }
    // A page of another site, or a form it could send without a preflight.
    let mut foreign = request("POST", "/engine/reload", None);
    foreign
        .headers_mut()
        .insert(header::ORIGIN, "http://evil.example".parse().unwrap());
    let (status, _) = fx.send(foreign).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let mut form = request("POST", "/engine/reload", Some(&json!({})));
    form.headers_mut()
        .insert(header::CONTENT_TYPE, "text/plain".parse().unwrap());
    let (status, _) = fx.send(form).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let (status, _) = fx.send(request("GET", "/engine/reload", None)).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert!(fx.units.names().is_empty());
}

#[tokio::test]
async fn a_stopped_unit_is_started_again_with_its_old_settings() {
    let fx = fixture("[relay]\nbind = \"127.0.0.1:7001\"\n");
    let failure = |code, kept| json!([{"unit": "relay", "code": code, "kept": kept}]);
    fx.units.fail(
        "relay",
        Some(UnitFailure {
            code: "start_failed",
            kept: "none",
        }),
    );
    fx.patch(json!({"set": {"relay.bind": "127.0.0.1:7002"}}))
        .await;
    let (_, body) = fx.reload(None).await;
    assert_eq!(body["failed"], failure("start_failed", "none"));

    // Nothing is pending once the old address is back, but nothing listens on it either. The
    // unit's own "previous" would name a listener that is gone.
    fx.patch(json!({"unset": ["relay.bind"]})).await;
    assert_eq!(fx.get("/properties").await["pending"], none_pending());
    fx.units
        .fail("relay", Some(UnitFailure::kept("bind_failed")));
    let (_, body) = fx.reload(None).await;
    assert_eq!(body["failed"], failure("bind_failed", "none"));

    fx.units.fail("relay", None);
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["relay"]));
    let bind = fx.units.last().relay.as_ref().unwrap().bind;
    assert_eq!(bind, "127.0.0.1:7001".parse().unwrap());

    // It runs again, so a reload leaves it alone.
    let (_, body) = fx.reload(None).await;
    assert_eq!(body["reloaded"], json!([]));
}

/// Uncovering the value the file sets must not tell whether it is the one that runs.
#[tokio::test]
async fn an_unset_relay_token_does_not_confirm_the_value_it_uncovers() {
    let fx = fixture(&format!(
        "[relay]\nbind = \"127.0.0.1:7003\"\ntokens = [\"{TOKEN}\"]\n"
    ));
    for guess in [TOKEN, "another-relay-token-0002"] {
        fx.patch(json!({"set": {"relay.tokens": [guess]}})).await;
        assert_eq!(fx.reload(None).await.0, StatusCode::OK);
        let body = fx.patch(json!({"unset": ["relay.tokens"]})).await;
        assert_eq!(body["pending"][0]["path"], "relay.tokens", "{body}");
        let (_, body) = fx.reload(None).await;
        assert_eq!(body["reloaded"], json!(["relay"]), "{body}");
        assert_eq!(body["pending"], none_pending(), "{body}");
    }
}

/// `GET /properties?layers=true` shows the file's value even where another layer wins.
#[tokio::test]
async fn a_shadowed_change_of_the_file_is_a_new_revision() {
    let fx = fixture("[engine]\nmax_sessions = 2\n");
    fx.patch(json!({"set": {"engine.max_sessions": 5}})).await;
    let before = fx.store.revision();
    fx.reread().await;
    assert_eq!(fx.store.revision(), before, "the same file");
    fx.write("[engine]\nmax_sessions = 9\n");
    let (status, body) = fx.reread().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"], json!([]));
    assert_eq!(fx.store.revision(), before + 1);
}

/// Opening a pipe nobody writes to waits forever, with the store busy.
#[cfg(unix)]
#[tokio::test]
async fn a_config_path_that_became_a_pipe_is_refused() {
    use std::os::unix::ffi::OsStrExt;
    let fx = fixture("[engine]\nmax_sessions = 2\n");
    std::fs::remove_file(&fx.path).unwrap();
    let path = std::ffi::CString::new(fx.path.as_os_str().as_bytes()).unwrap();
    // SAFETY: a valid path that outlives the call.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let limit = std::time::Duration::from_secs(10);
    let (status, body) = tokio::time::timeout(limit, fx.reread()).await.unwrap();
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], "config_file_invalid", "{body}");
    assert_eq!(fx.store.effective().max_sessions, 2);
}

/// The running relay keeps the tokens it read, so another unit does not need their file.
#[tokio::test]
async fn a_missing_file_of_one_unit_does_not_stop_another() {
    let fx = fixture("");
    let tokens = fx.dir.join("relay-tokens");
    std::fs::write(&tokens, TOKEN).unwrap();
    fx.patch(json!({"set": {
        "relay.bind": "127.0.0.1:7003",
        "relay.tokens_file": tokens,
    }}))
    .await;
    assert_eq!(fx.reload(None).await.0, StatusCode::OK);
    fx.patch(json!({"set": {"http.bind": "127.0.0.1:7000"}}))
        .await;
    std::fs::remove_file(&tokens).unwrap();
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reloaded"], json!(["http"]));
    assert!(fx.units.last().relay.is_some());
}

/// An earlier unit that reloaded does not hide that this one's file is gone.
#[cfg(feature = "srt")]
#[tokio::test]
async fn a_missing_file_is_reported_after_another_unit_reloaded() {
    use std::os::unix::fs::PermissionsExt;
    let fx = fixture("");
    let key = fx.dir.join("key");
    std::fs::write(&key, b"synthetic-runtime-passphrase").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    fx.patch(json!({"set": {
        "relay.bind": "127.0.0.1:7003",
        "broadcast.ingest.srt.bind": "127.0.0.1:7004",
        "broadcast.ingest.srt.passphrase_file": key,
    }}))
    .await;
    std::fs::remove_file(&key).unwrap();
    // Every time, not only until the reload of the relay has it on record as held.
    for reloaded in [json!(["relay"]), json!([])] {
        let (status, body) = fx.reload(None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_eq!(body["reloaded"], reloaded);
        assert_eq!(
            body["failed"],
            json!([{"unit": "srt", "code": "invalid_config", "kept": "previous"}])
        );
    }
}

/// Turning private sources on together with adding one: both apply.
#[tokio::test]
async fn the_switch_that_allows_private_sources_applies_with_them() {
    let fx = fixture(&format!("[broadcast.sources.web]\nurl = \"{SOURCE}\"\n"));
    let body = fx
        .patch(json!({"set": {
            "broadcast.sources_allow_non_global": true,
            "broadcast.sources": {"lan": {"url": "http://192.168.1.20/live.ts"}},
        }}))
        .await;
    // A permissive switch is never held: it applies at once, so the reload checks with it on.
    assert_eq!(
        body["applied"][0]["path"], "broadcast.sources_allow_non_global",
        "{body}"
    );
    let (status, body) = fx.reload(None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pending"], none_pending(), "{body}");
    assert!(fx.store.effective().allow_non_global_broadcast_source);
    let last = fx.units.last();
    assert!(last.allow_non_global_broadcast_source);
    assert!(last.broadcast_sources.contains_key("lan"));
}
