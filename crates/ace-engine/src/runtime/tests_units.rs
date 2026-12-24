//! Reloads of a running engine, over its own HTTP API and real loopback listeners.

use super::super::{build_runtime, serve_http_until, EngineRuntime};
use super::*;
use crate::healthcheck::recorded_address;
use crate::test_dir::TestDir;
use serde_json::{json, Value};
use std::future::Future;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const ANY: &str = "127.0.0.1:0";
/// Longest wait for something that must happen.
const LIMIT: Duration = Duration::from_secs(10);

struct Engine {
    http: SocketAddr,
    broadcasts: BroadcastState,
    /// What the provider and the broadcasts announce.
    announced: watch::Receiver<Option<u16>>,
    reachability: watch::Receiver<Option<Arc<ReachabilityMonitor>>>,
    stop: oneshot::Sender<()>,
    serving: tokio::task::JoinHandle<Result<(), String>>,
    dir: TestDir,
}

/// Run `test` against an engine on loopback ports with no network of its own. Afterwards the
/// engine stops cleanly and no task of it is left.
async fn with_engine<F: Future<Output = Engine>>(
    adjust: impl FnOnce(&mut Config, &TestDir),
    test: impl FnOnce(Engine) -> F,
) {
    with_runtime(adjust, |_| {}, test).await;
}

/// [`with_engine`] that also changes the built runtime before it serves.
async fn with_runtime<F: Future<Output = Engine>>(
    adjust: impl FnOnce(&mut Config, &TestDir),
    prepare: impl FnOnce(&mut EngineRuntime),
    test: impl FnOnce(Engine) -> F,
) {
    tokio::task::LocalSet::new()
        .run_until(async {
            let metrics = tokio::runtime::Handle::current().metrics();
            let before = metrics.num_alive_tasks();
            let engine = test(Engine::start(adjust, prepare).await).await;
            let (dir, http) = (engine.dir, engine.http);
            engine.stop.send(()).unwrap();
            timeout(LIMIT, engine.serving)
                .await
                .expect("shutdown must finish")
                .unwrap()
                .unwrap();
            assert!(refused(http).await, "the HTTP listener is closed");
            until(|| metrics.num_alive_tasks() <= before).await;
            drop(dir);
        })
        .await;
}

/// Wait for a condition no event announces.
async fn until(mut done: impl FnMut() -> bool) {
    timeout(LIMIT, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the condition must hold in the end");
}

impl Engine {
    async fn start(
        adjust: impl FnOnce(&mut Config, &TestDir),
        prepare: impl FnOnce(&mut EngineRuntime),
    ) -> Self {
        let dir = TestDir::new("units");
        let mut config = Config {
            bind: ANY.parse().unwrap(),
            rtmp_bind: ANY.parse().unwrap(),
            peer_listen: ANY.parse().unwrap(),
            data_dir: dir.to_path_buf(),
            cache_dir: dir.join("cache"),
            networks: vec![],
            enable_inbound: false,
            enable_port_mapping: false,
            ..Config::default()
        };
        adjust(&mut config, &dir);
        let mut runtime = build_runtime(config, vec![]).await.unwrap();
        prepare(&mut runtime);
        let broadcasts = runtime.broadcasts.clone();
        let announced = runtime.announce_port_tx.subscribe();
        let reachability = runtime.reachability_tx.subscribe();
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::task::spawn_local(async move {
            serve_http_until(runtime, async move {
                let _ = stopped.await;
            })
            .await
            .map_err(|error| error.to_string())
        });
        until(|| recorded_address(&dir).is_some()).await;
        Self {
            http: recorded_address(&dir).unwrap(),
            broadcasts,
            announced,
            reachability,
            stop,
            serving,
            dir,
        }
    }

    async fn request(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut stream = TcpStream::connect(self.http).await.unwrap();
        send(&mut stream, self.http, method, path, body, "close").await;
        read_response(&mut stream).await
    }

    async fn set(&self, set: Value) {
        let (status, body) = self
            .request("PATCH", "/properties", Some(json!({ "set": set })))
            .await;
        assert_eq!(status, 200, "{body}");
    }

    async fn reload(&self) -> (u16, Value) {
        self.request("POST", "/engine/reload", None).await
    }

    /// Set properties and reload, which must reload exactly `units`.
    async fn apply(&self, set: Value, units: Value) {
        self.set(set).await;
        let (status, body) = self.reload().await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["reloaded"], units, "{body}");
        assert_eq!(body["pending"]["reload"], json!([]), "{body}");
    }

    /// Set properties and reload, which must fail for `unit` with `code` and keep the old one.
    async fn refuse(&self, set: Value, unit: &str, code: &str) {
        self.set(set).await;
        let (status, body) = self.reload().await;
        assert_eq!(status, 500, "{body}");
        assert_eq!(body["error"]["code"], "reload_failed", "{body}");
        assert_eq!(
            body["failed"],
            json!([{"unit": unit, "code": code, "kept": "previous"}])
        );
        assert_ne!(body["pending"]["reload"], json!([]), "{body}");
    }

    async fn engine(&self) -> Value {
        let (status, body) = self.request("GET", "/engine", None).await;
        assert_eq!(status, 200);
        body
    }
}

async fn send(
    stream: &mut TcpStream,
    host: SocketAddr,
    method: &str,
    path: &str,
    body: Option<Value>,
    connection: &str,
) {
    let body = body.map(|body| body.to_string());
    let entity = match &body {
        Some(body) => format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
        None => "Content-Length: 0\r\n\r\n".to_owned(),
    };
    let request =
        format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: {connection}\r\n{entity}");
    stream.write_all(request.as_bytes()).await.unwrap();
}

/// The status and JSON body of the next response on `stream`.
async fn read_response(stream: &mut TcpStream) -> (u16, Value) {
    let head = read_until(stream, "\r\n\r\n").await;
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    let length = head
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length: ")?
                .parse()
                .ok()
        })
        .unwrap_or(0);
    let mut body = vec![0; length];
    timeout(LIMIT, stream.read_exact(&mut body))
        .await
        .unwrap()
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

async fn read_until(stream: &mut TcpStream, end: &str) -> String {
    let mut text = Vec::new();
    timeout(LIMIT, async {
        while !text.ends_with(end.as_bytes()) {
            text.push(
                stream
                    .read_u8()
                    .await
                    .expect("the connection must stay open"),
            );
        }
    })
    .await
    .expect("the response must arrive");
    String::from_utf8(text).unwrap()
}

async fn refused(address: SocketAddr) -> bool {
    TcpStream::connect(address).await.is_err()
}

/// A loopback address nothing listens on.
async fn free() -> SocketAddr {
    let probe = TcpListener::bind((own_loopback(), 0)).await.unwrap();
    probe.local_addr().unwrap()
}

/// An IP of 127.0.0.0/8 no one else asks for, so that no parallel test is given the port of an
/// address [`free`] returned before it is bound again. Only Linux answers on the whole block.
fn own_loopback() -> std::net::IpAddr {
    use std::sync::atomic::{AtomicU8, Ordering};
    static NEXT: AtomicU8 = AtomicU8::new(0);
    if !cfg!(target_os = "linux") {
        return std::net::Ipv4Addr::LOCALHOST.into();
    }
    let [.., high, low] = std::process::id().to_be_bytes();
    let host = NEXT.fetch_add(1, Ordering::Relaxed) % 250 + 2;
    std::net::Ipv4Addr::new(127, high | 1, low, host).into()
}

#[tokio::test]
async fn http_moves_while_old_connections_finish() {
    with_engine(
        |_, _| {},
        |mut engine| async move {
            let old = engine.http;
            // A response that never ends by itself, and a kept-alive connection.
            let mut feed = TcpStream::connect(old).await.unwrap();
            send(&mut feed, old, "GET", "/events", None, "close").await;
            read_until(&mut feed, "event: snapshot\n").await;

            // The reload's own answer comes back over the listener it replaces.
            engine
                .apply(
                    json!({"http.bind": ANY, "http.allowed_hosts": ["tv.example"]}),
                    json!(["http"]),
                )
                .await;
            let new = recorded_address(&engine.dir).unwrap();
            assert_ne!(new, old);
            assert!(refused(old).await, "the old listener is closed");
            // The next snapshot still reaches the old connection.
            read_until(&mut feed, "event: snapshot\n").await;

            engine.http = new;
            let summary = engine.engine().await;
            assert_eq!(summary["properties"]["pending"]["reload"], json!([]));
            crate::healthcheck::target(
                None,
                recorded_address(&engine.dir),
                Some("127.0.0.1:1"),
                old,
            )
            .map(|address| assert_eq!(address, new))
            .unwrap();
            // Shutdown ends the feed on the replaced listener too: see `with_engine`.
            drop(feed);
            engine
        },
    )
    .await;
}

#[tokio::test]
async fn shutdown_ends_a_response_of_a_replaced_http_listener() {
    with_engine(
        |_, _| {},
        |mut engine| async move {
            let old = engine.http;
            let mut feed = TcpStream::connect(old).await.unwrap();
            send(&mut feed, old, "GET", "/events", None, "close").await;
            read_until(&mut feed, "event: snapshot\n").await;
            for _ in 0..3 {
                let bind = free().await.to_string();
                engine
                    .apply(json!({ "http.bind": bind }), json!(["http"]))
                    .await;
                engine.http = recorded_address(&engine.dir).unwrap();
                assert_eq!(engine.http.to_string(), bind);
            }
            // Kept open while the engine stops.
            tokio::task::spawn_local(async move {
                let mut rest = Vec::new();
                let _ = feed.read_to_end(&mut rest).await;
            });
            engine
        },
    )
    .await;
}

#[tokio::test]
async fn an_http_address_in_use_keeps_the_old_listener() {
    with_engine(
        |_, _| {},
        |engine| async move {
            let occupied = TcpListener::bind(ANY).await.unwrap();
            let taken = occupied.local_addr().unwrap().to_string();
            engine
                .refuse(json!({ "http.bind": taken }), "http", "bind_failed")
                .await;
            assert_eq!(recorded_address(&engine.dir), Some(engine.http));
            assert_eq!(engine.engine().await["config"]["listen"]["http"], ANY);
            // Once the address is free the same pending change applies.
            drop(occupied);
            let (status, body) = engine.reload().await;
            assert_eq!(status, 200, "{body}");
            let moved = recorded_address(&engine.dir).unwrap();
            assert_eq!(moved.to_string(), taken);
            Engine {
                http: moved,
                ..engine
            }
        },
    )
    .await;
}

#[tokio::test]
async fn rtmp_moves_while_publishers_stay_connected() {
    let first = free().await;
    with_engine(
        |config, _| config.rtmp_bind = first,
        |engine| async move {
            until(|| std::net::TcpStream::connect(first).is_ok()).await;
            let mut publisher = TcpStream::connect(first).await.unwrap();
            let mut hello = vec![0u8; 1537];
            hello[0] = 3;
            publisher.write_all(&hello).await.unwrap();
            let mut answer = vec![0u8; 1 + 1536 + 1536];
            timeout(LIMIT, publisher.read_exact(&mut answer))
                .await
                .unwrap()
                .unwrap();
            publisher.write_all(&answer[1..1537]).await.unwrap();
            let app = [amf("app"), vec![2], amf("live"), vec![0, 0, 9]].concat();
            let connect = [command("connect", 1.0), vec![3], app].concat();
            let create = [command("createStream", 2.0), vec![5]].concat();
            let name = [vec![2], amf("demo"), vec![2], amf("live")].concat();
            let publish = [command("publish", 3.0), vec![5], name].concat();
            for (stream, message) in [(0, connect), (0, create), (1, publish)] {
                publisher
                    .write_all(&rtmp_command(stream, &message))
                    .await
                    .unwrap();
            }
            let publishing = || {
                let broadcasts = engine.broadcasts.clone();
                async move {
                    let kind = crate::broadcast::ProducerKind::Rtmp;
                    broadcasts.acquire_producer("demo", kind).await.is_err()
                }
            };
            wait_until(async || publishing().await).await;

            let occupied = TcpListener::bind(ANY).await.unwrap();
            let taken = occupied.local_addr().unwrap().to_string();
            engine
                .refuse(
                    json!({"broadcast.ingest.rtmp.bind": taken}),
                    "rtmp",
                    "bind_failed",
                )
                .await;
            assert!(!refused(first).await, "the old listener still serves");

            let second = free().await;
            engine
                .apply(
                    json!({"broadcast.ingest.rtmp.bind": second.to_string()}),
                    json!(["rtmp"]),
                )
                .await;
            assert!(refused(first).await && !refused(second).await);
            let listen = engine.engine().await["config"]["listen"]["rtmp"].clone();
            assert_eq!(listen, second.to_string());
            // Stopping the old listener must not use up the grace the engine stops with.
            assert!(!engine.broadcasts.registry.grace_started());
            // The reload closed the old listener, not its connection: the publisher still holds
            // its broadcast, and the engine still reads what it sends.
            assert!(publishing().await);
            let stop = [command("deleteStream", 4.0), vec![5, 0]].concat();
            let stop = [stop, 1f64.to_be_bytes().to_vec()].concat();
            publisher.write_all(&rtmp_command(0, &stop)).await.unwrap();
            wait_until(async || !publishing().await).await;
            engine
        },
    )
    .await;
}

/// [`until`] for a condition that is asked for asynchronously.
async fn wait_until(mut done: impl AsyncFnMut() -> bool) {
    timeout(LIMIT, async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the condition must hold in the end");
}

/// An AMF0 string without its type marker, as object keys are.
fn amf(text: &str) -> Vec<u8> {
    [&(text.len() as u16).to_be_bytes()[..], text.as_bytes()].concat()
}

/// The start of an AMF0 command: its name and transaction number.
fn command(name: &str, transaction: f64) -> Vec<u8> {
    let number = transaction.to_be_bytes();
    [&[2][..], &amf(name), &[0], &number].concat()
}

/// `message` as one RTMP command chunk on `stream`; it must fit the default chunk size.
fn rtmp_command(stream: u32, message: &[u8]) -> Vec<u8> {
    assert!(message.len() <= 128);
    let head = [3, 0, 0, 0, 0, 0, message.len() as u8, 20];
    [&head[..], &stream.to_le_bytes(), message].concat()
}

/// The relay's answer to an empty batch lookup: 400, or 401 when it wants a token. Nothing is
/// looked up either way.
async fn relay_lookup(address: SocketAddr) -> u16 {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let body = Some(json!({}));
    send(&mut stream, address, "POST", "/v1/resolve", body, "close").await;
    read_response(&mut stream).await.0
}

#[tokio::test]
async fn the_relay_starts_changes_moves_and_stops() {
    with_engine(
        |_, _| {},
        |engine| async move {
            let (first, second) = (free().await, free().await);
            engine
                .apply(json!({"relay.bind": first.to_string()}), json!(["relay"]))
                .await;
            assert_eq!(relay_lookup(first).await, 400);
            // Another setting, on the same address: the socket is never released.
            engine
                .apply(
                    json!({"relay.tokens": ["relay-token-0000000001"]}),
                    json!(["relay"]),
                )
                .await;
            assert_eq!(relay_lookup(first).await, 401, "the new token is required");
            // A failed move keeps the old one, tokens included.
            let occupied = TcpListener::bind(ANY).await.unwrap();
            let taken = occupied.local_addr().unwrap().to_string();
            engine
                .refuse(json!({ "relay.bind": taken }), "relay", "bind_failed")
                .await;
            assert_eq!(relay_lookup(first).await, 401);
            engine
                .apply(json!({"relay.bind": second.to_string()}), json!(["relay"]))
                .await;
            assert!(refused(first).await);
            assert_eq!(relay_lookup(second).await, 401);
            assert_eq!(engine.engine().await["features"]["resolver_relay"], true);

            let unset = json!({"unset": ["relay.bind", "relay.tokens"]});
            let (status, _) = engine.request("PATCH", "/properties", Some(unset)).await;
            assert_eq!(status, 200);
            let (status, body) = engine.reload().await;
            assert_eq!(
                (status, &body["reloaded"]),
                (200, &json!(["relay"])),
                "{body}"
            );
            assert!(refused(second).await);
            assert_eq!(engine.engine().await["features"]["resolver_relay"], false);
            engine
        },
    )
    .await;
}

/// Inbound off, on, moved and off again: the bound address, the announced port and the
/// reachability monitor always belong to the current listener.
#[tokio::test]
async fn the_peer_listener_moves_with_everything_that_names_it() {
    with_engine(
        |_, _| {},
        |engine| async move {
            let bound = |summary: &Value| -> SocketAddr {
                let bound = summary["network"]["inbound"]["bound"].as_str();
                bound.expect("inbound is on").parse().unwrap()
            };
            assert_eq!(*engine.announced.borrow(), None);
            engine
                .apply(json!({"peer.inbound.enabled": true}), json!(["peer"]))
                .await;
            let summary = engine.engine().await;
            let first = bound(&summary);
            assert_eq!(summary["network"]["inbound"]["accepting"], true);
            assert_eq!(*engine.announced.borrow(), Some(first.port()));
            let monitor = engine.reachability.borrow().clone().unwrap();

            let occupied = TcpListener::bind(ANY).await.unwrap();
            let taken = occupied.local_addr().unwrap().to_string();
            engine
                .refuse(json!({ "peer.listen": taken }), "peer", "bind_failed")
                .await;
            assert_eq!(bound(&engine.engine().await), first);
            assert!(!refused(first).await);
            assert_eq!(*engine.announced.borrow(), Some(first.port()));

            let second = free().await;
            engine
                .apply(json!({"peer.listen": second.to_string()}), json!(["peer"]))
                .await;
            assert_eq!(bound(&engine.engine().await), second);
            assert!(refused(first).await && !refused(second).await);
            assert_eq!(*engine.announced.borrow(), Some(second.port()));
            // Sessions keep reporting to the one monitor; its verdict is about the new address.
            let moved = engine.reachability.borrow().clone().unwrap();
            assert!(Arc::ptr_eq(&monitor, &moved));
            until(|| monitor.inbound_peers() > 0).await;
            until(|| monitor.is_reachable()).await;
            let peers = engine.engine().await["network"]["inbound"].clone();
            assert!(peers["accepted_total"].as_u64() > Some(0), "{peers}");

            engine
                .apply(json!({"peer.inbound.enabled": false}), json!(["peer"]))
                .await;
            assert!(refused(second).await);
            assert_eq!(
                engine.engine().await["network"]["inbound"]["enabled"],
                false
            );
            assert_eq!(*engine.announced.borrow(), None);
            assert!(engine.reachability.borrow().is_none());
            engine
        },
    )
    .await;
}

/// A mapping setting alone restarts only the mapping: the listener and its peers stay.
#[tokio::test]
async fn a_port_mapping_change_keeps_the_peer_listener() {
    with_engine(
        |config, _| {
            config.enable_inbound = true;
            // No backend: nothing leaves the machine.
            config.port_map_backend = ace_swarm::portmap::PortMapBackend::None;
        },
        |engine| async move {
            let before = engine.engine().await["network"]["inbound"]["bound"].clone();
            let mut peer = TcpStream::connect(before.as_str().unwrap()).await.unwrap();
            let monitor = engine.reachability.borrow().clone().unwrap();
            engine
                .apply(
                    json!({"peer.port_mapping.external_port": 8700}),
                    json!(["peer"]),
                )
                .await;
            let summary = engine.engine().await;
            assert_eq!(summary["network"]["inbound"]["bound"], before);
            assert_eq!(summary["config"]["peers"]["port_map_external_port"], 8700);
            assert!(Arc::ptr_eq(
                &monitor,
                &engine.reachability.borrow().clone().unwrap()
            ));
            let mut byte = [0];
            assert!(futures::poll!(Box::pin(peer.read(&mut byte))).is_pending());
            engine
        },
    )
    .await;
}

/// The cast service builds the URL a renderer fetches from the address served now.
#[tokio::test]
async fn casting_uses_the_current_http_address() {
    let dir = TestDir::new("units-cast");
    let config = Config {
        bind: ANY.parse().unwrap(),
        data_dir: dir.to_path_buf(),
        cache_dir: dir.join("cache"),
        networks: vec![],
        enable_inbound: false,
        ..Config::default()
    };
    let runtime = build_runtime(config.clone(), vec![]).await.unwrap();
    let cast = Arc::new(crate::cast::CastService::new());
    let summary = crate::engine_summary::EngineSummary::from_config(&config, vec![]);
    let units = ListenerUnits::new(
        Shared {
            broadcasts: runtime.broadcasts.clone(),
            seed_registry: runtime.seed_registry.clone(),
            identity: runtime.identity.clone(),
            announce_port: runtime.announce_port_tx.clone(),
            reachability: runtime.reachability_tx.clone(),
            relay_sources: runtime.relay_sources,
            network: summary.network(),
            cast: cast.clone(),
            data_dir: config.data_dir.clone(),
            support: crate::support::SupportService::new(
                runtime.manager.clone(),
                runtime.seed_registry.clone(),
            ),
        },
        &config,
    );
    let guards = crate::http::guards::HttpGuards::from_config(&config);
    let app = GuardedApp::new(
        axum::Router::new(),
        |app| app,
        watch::channel(Arc::new(guards)).1,
    );
    let listener = TcpListener::bind(ANY).await.unwrap();
    let first = listener.local_addr().unwrap();
    let serving = units.start_http(listener, app).await;
    assert_eq!(cast.http_bind(), Some(first));

    let next = free().await;
    let config = Arc::new(Config {
        bind: next,
        ..config
    });
    units
        .clone()
        .reload(Unit::Http, config.clone())
        .await
        .unwrap();
    assert_eq!(cast.http_bind(), Some(next));
    // The serving future is cancelled while a reload holds the units: HTTP stops accepting
    // without waiting for it.
    {
        let _reloading = units.running.lock().await;
        drop(serving);
        timeout(LIMIT, async {
            while !refused(next).await {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("HTTP must stop accepting");
    }
    units.begin_stop().await;
    let refused = units.clone().reload(Unit::Http, config).await;
    assert_eq!(refused, Err(UnitFailure::kept("shutting_down")));
    units.drain_http().await;
    units.shutdown().await.unwrap();
    runtime.broadcasts.shutdown().await.unwrap();
    assert!(runtime.manager.shutdown().await);
}

/// Several units at once and repeatedly; `with_engine` checks that no task is left behind.
#[tokio::test]
async fn repeated_reloads_leak_nothing() {
    with_engine(
        |config, _| config.enable_inbound = true,
        |mut engine| async move {
            for _ in 0..4 {
                let mut addresses = Vec::new();
                for _ in 0..4 {
                    addresses.push(free().await.to_string());
                }
                engine
                    .apply(
                        json!({
                            "http.bind": addresses[0],
                            "broadcast.ingest.rtmp.bind": addresses[1],
                            "peer.listen": addresses[2],
                            "relay.bind": addresses[3],
                        }),
                        json!(["relay", "rtmp", "peer", "http"]),
                    )
                    .await;
                engine.http = addresses[0].parse().unwrap();
            }
            engine
        },
    )
    .await;
}

#[cfg(feature = "srt")]
#[tokio::test]
async fn srt_starts_changes_in_place_moves_and_stops() {
    use std::os::unix::fs::PermissionsExt;
    fn taken(address: SocketAddr) -> bool {
        std::net::UdpSocket::bind(address).is_err()
    }
    fn free() -> SocketAddr {
        let probe = std::net::UdpSocket::bind((own_loopback(), 0)).unwrap();
        probe.local_addr().unwrap()
    }
    with_engine(
        |config, dir| {
            let key = dir.join("key");
            std::fs::write(&key, b"synthetic-runtime-passphrase").unwrap();
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
            config.srt.passphrase_file = Some(key);
        },
        |engine| async move {
            let key = engine.dir.join("key");
            let (first, second) = (free(), free());
            engine
                .apply(
                    json!({
                        "broadcast.ingest.srt.bind": first.to_string(),
                        "broadcast.ingest.srt.passphrase_file": key,
                    }),
                    json!(["srt"]),
                )
                .await;
            assert!(taken(first));
            // Same address: the new listener takes it over.
            engine
                .apply(
                    json!({"broadcast.ingest.srt.latency_ms": 200}),
                    json!(["srt"]),
                )
                .await;
            assert!(taken(first));
            let occupied = std::net::UdpSocket::bind(ANY).unwrap();
            let address = occupied.local_addr().unwrap().to_string();
            engine
                .refuse(
                    json!({"broadcast.ingest.srt.bind": address}),
                    "srt",
                    "bind_failed",
                )
                .await;
            assert!(taken(first), "the old listener still serves");
            engine
                .apply(
                    json!({"broadcast.ingest.srt.bind": second.to_string()}),
                    json!(["srt"]),
                )
                .await;
            assert!(taken(second) && !taken(first));
            let unset = json!({"unset": [
                "broadcast.ingest.srt.bind",
                "broadcast.ingest.srt.latency_ms",
                "broadcast.ingest.srt.passphrase_file",
            ]});
            let (status, body) = engine.request("PATCH", "/properties", Some(unset)).await;
            assert_eq!(status, 200, "{body}");
            let (status, body) = engine.reload().await;
            assert_eq!(
                (status, &body["reloaded"]),
                (200, &json!(["srt"])),
                "{body}"
            );
            assert!(!taken(second));
            engine
        },
    )
    .await;
}

/// A broadcast that started while inbound was off had no port to announce.
#[tokio::test]
async fn turning_inbound_on_announces_the_running_broadcasts() {
    with_engine(
        |_, _| {},
        |engine| async move {
            let registry = engine.broadcasts.registry.clone();
            let announced = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let count = announced.clone();
            registry.set_test_announcer(Arc::new(move |_, _| {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(std::future::pending::<()>())
            }));
            let kind = crate::broadcast::ProducerKind::Rtmp;
            let producer = engine.broadcasts.acquire_producer("demo", kind).await;
            let _producer = producer.unwrap_or_else(|error| panic!("{}", error.code()));
            let calls = || announced.load(std::sync::atomic::Ordering::SeqCst);
            assert_eq!(calls(), 0, "no port, nothing to announce");
            engine
                .apply(json!({"peer.inbound.enabled": true}), json!(["peer"]))
                .await;
            // The infohash and the content id.
            assert_eq!(calls(), 2);
            let next = free().await.to_string();
            engine
                .apply(json!({ "peer.listen": next }), json!(["peer"]))
                .await;
            assert_eq!(calls(), 2, "a running announcer follows the port itself");
            engine
        },
    )
    .await;
}

/// `outpace healthcheck` must be able to follow the API, so a move it could not see is refused.
#[tokio::test]
async fn http_stays_when_its_new_address_cannot_be_recorded() {
    with_engine(
        |_, _| {},
        |mut engine| async move {
            let old = engine.http;
            let obstacle = engine.dir.join(".http-addr.tmp");
            std::fs::create_dir(&obstacle).unwrap();
            let next = free().await;
            let set = json!({"http.bind": next.to_string()});
            engine.refuse(set, "http", "record_failed").await;
            assert!(refused(next).await);
            assert_eq!(recorded_address(&engine.dir), Some(old));
            std::fs::remove_dir(&obstacle).unwrap();
            let (status, body) = engine.reload().await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(recorded_address(&engine.dir), Some(next));
            engine.http = next;
            engine
        },
    )
    .await;
}

#[tokio::test]
async fn shutdown_waits_for_port_mapping_removal() {
    let dir = TestDir::new("units-unmap-shutdown");
    let config = Config {
        bind: ANY.parse().unwrap(),
        data_dir: dir.to_path_buf(),
        cache_dir: dir.join("cache"),
        networks: vec![],
        enable_inbound: false,
        ..Config::default()
    };
    let runtime = build_runtime(config.clone(), vec![]).await.unwrap();
    let cast = Arc::new(crate::cast::CastService::new());
    let summary = crate::engine_summary::EngineSummary::from_config(&config, vec![]);
    let units = ListenerUnits::new(
        Shared {
            broadcasts: runtime.broadcasts.clone(),
            seed_registry: runtime.seed_registry.clone(),
            identity: runtime.identity.clone(),
            announce_port: runtime.announce_port_tx.clone(),
            reachability: runtime.reachability_tx.clone(),
            relay_sources: runtime.relay_sources,
            network: summary.network(),
            cast,
            data_dir: config.data_dir.clone(),
            support: crate::support::SupportService::new(
                runtime.manager.clone(),
                runtime.seed_registry.clone(),
            ),
        },
        &config,
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let removed = Arc::new(AtomicBool::new(false));
    let removed_flag = removed.clone();
    let task = tokio::spawn(async move {
        let _ = shutdown_rx.await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        removed_flag.store(true, std::sync::atomic::Ordering::Release);
    });
    units.running.lock().await.mapping.handle = Some(PortMapHandle::from_shutdown_task_for_test(
        shutdown_tx,
        task,
    ));
    units.shutdown().await.unwrap();
    assert!(
        removed.load(std::sync::atomic::Ordering::Acquire),
        "ListenerUnits::shutdown must wait for the port mapping removal task"
    );
    runtime.broadcasts.shutdown().await.unwrap();
    assert!(runtime.manager.shutdown().await);
}

#[path = "tests_declarations.rs"]
mod declarations;
