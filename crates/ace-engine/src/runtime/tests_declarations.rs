//! Reloads of `support.sources` and `broadcast.sources`: only what changed starts or stops.

use super::*;
use crate::broadcast::ProducerKind;
use crate::broadcast_pull::{
    validate_source, BroadcastSourceConfig, SourceTestHooks, TestSourceBody,
};
use crate::manager::StreamManager;
use crate::provider::{ProviderRegistry, SourceStats, StreamProvider, TsSource};
use ace_swarm::http_fetch::{FetchError, FetchUrl};
use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex as StdMutex;
use tokio::sync::Notify;

/// A provider of endless silent streams that records what is open.
#[derive(Default)]
struct Streams {
    opened: StdMutex<Vec<String>>,
    open: StdMutex<Vec<String>>,
    /// While set, a source that stops waits for `release`.
    slow: AtomicBool,
    cleaning: Notify,
    release: Notify,
}

impl Streams {
    fn opened(&self, id: &str) -> usize {
        let opened = self.opened.lock().unwrap();
        opened.iter().filter(|other| *other == id).count()
    }

    fn open(&self) -> Vec<String> {
        let mut open = self.open.lock().unwrap().clone();
        open.sort();
        open
    }
}

struct Provider(Arc<Streams>);

#[async_trait]
impl StreamProvider for Provider {
    fn network(&self) -> &'static str {
        "ace"
    }

    fn check_openable(&self, id: &str) -> Result<(), ProviderError> {
        if id == "local:refused" {
            return Err(ProviderError::Unresolvable("synthetic".into()));
        }
        Ok(())
    }

    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.0.opened.lock().unwrap().push(id.to_owned());
        self.0.open.lock().unwrap().push(id.to_owned());
        Ok(Box::new(Source(self.0.clone(), id.to_owned())))
    }
}

struct Source(Arc<Streams>, String);

impl Drop for Source {
    fn drop(&mut self) {
        let mut open = self.0.open.lock().unwrap();
        let index = open.iter().position(|id| *id == self.1).unwrap();
        open.remove(index);
    }
}

#[async_trait]
impl TsSource for Source {
    async fn next(&mut self) -> Option<bytes::Bytes> {
        std::future::pending().await
    }

    async fn shutdown(&mut self) {
        if self.0.slow.load(Ordering::SeqCst) {
            self.0.cleaning.notify_one();
            self.0.release.notified().await;
        }
    }

    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

/// Make `runtime` serve `streams` as the `ace` network, with what support sources require.
fn serve(runtime: &mut EngineRuntime, streams: &Arc<Streams>) -> Arc<StreamManager> {
    let mut providers = ProviderRegistry::new();
    providers.register(Arc::new(Provider(streams.clone())));
    let manager = StreamManager::new(providers);
    runtime.manager = manager.clone();
    runtime.networks = vec!["ace".into()];
    runtime.config.networks = vec!["ace".into()];
    runtime.config.enable_inbound = true;
    manager
}

impl Engine {
    /// The `/support` entry of `name`.
    async fn support(&self, name: &str) -> Value {
        let (status, body) = self.request("GET", "/support", None).await;
        assert_eq!(status, 200, "{body}");
        let entries = body.as_array().unwrap();
        let entry = entries.iter().find(|entry| entry["name"] == name);
        entry.cloned().unwrap_or(Value::Null)
    }

    async fn supports(&self, name: &str, state: &str) {
        wait_until(async || self.support(name).await["state"] == state).await;
    }

    async fn source(&self, name: &str) -> (u16, Value) {
        let path = format!("/broadcast/{name}/source");
        self.request("GET", &path, None).await
    }
}

#[tokio::test]
async fn support_starts_changes_and_stops_only_what_changed() {
    let streams = Arc::new(Streams::default());
    let manager = std::sync::OnceLock::new();
    with_runtime(
        |_, _| {},
        |runtime| drop(manager.set(serve(runtime, &streams))),
        |engine| async {
            let set = |sources: Value| json!({ "support.sources": sources });
            let units = || json!(["support"]);
            assert_eq!(engine.request("GET", "/support", None).await.1, json!([]));
            assert_eq!(engine.engine().await["features"]["support_sources"], false);

            let first = json!({"keep": "local:keep", "swap": "local:old", "gone": "local:gone"});
            engine.apply(set(first), units()).await;
            for name in ["keep", "swap", "gone"] {
                engine.supports(name, "running").await;
            }
            let summary = engine.engine().await;
            assert_eq!(summary["features"]["support_sources"], true);
            assert_eq!(summary["config"]["support_source_count"], 3);
            let manager = manager.get().unwrap();
            let session = manager.get_or_start("ace", "local:keep").await.unwrap();
            let viewer = session.subscribe();
            let before = engine.support("keep").await;
            let swapped = engine.support("swap").await;

            let second = json!({"keep": "local:keep", "swap": "local:new", "added": "local:added"});
            engine.apply(set(second.clone()), units()).await;
            // The reload answers after what it stopped is gone.
            assert_eq!(engine.support("gone").await, Value::Null);
            assert!(!streams.open().contains(&"local:gone".to_owned()));
            assert!(!streams.open().contains(&"local:old".to_owned()));
            engine.supports("swap", "running").await;
            engine.supports("added", "running").await;
            assert!(
                engine.support("swap").await["epoch"].as_u64() > swapped["epoch"].as_u64(),
                "a restart shows in the epoch"
            );
            let after = engine.support("keep").await;
            for field in ["state", "epoch", "attempts"] {
                assert_eq!(after[field], before[field]);
            }
            let current = manager.get_or_start("ace", "local:keep").await.unwrap();
            assert!(Arc::ptr_eq(&session, &current));
            assert_eq!(streams.opened("local:keep"), 1);

            // Stopped by hand: a reload that does not change it leaves it stopped, one that
            // does starts it.
            for name in ["added", "swap"] {
                let path = format!("/support/{name}/stop");
                assert_eq!(engine.request("POST", &path, None).await.0, 202);
                engine.supports(name, "stopped").await;
            }
            let mut third = second;
            third["swap"] = "local:newer".into();
            engine.apply(set(third), units()).await;
            engine.supports("swap", "running").await;
            assert_eq!(engine.support("added").await["state"], "stopped");
            // `stopped` shows the wish; the source can still be cleaning up.
            until(|| !streams.open().contains(&"local:added".to_owned())).await;
            assert_eq!(streams.open(), ["local:keep", "local:newer"]);

            // Down to none. The viewer keeps its stream.
            engine.apply(set(json!({})), units()).await;
            assert_eq!(engine.request("GET", "/support", None).await.1, json!([]));
            assert_eq!(engine.engine().await["features"]["support_sources"], false);
            let gone = engine.request("POST", "/support/keep/start", None).await;
            assert_eq!(gone.0, 404);
            assert_eq!(streams.open(), ["local:keep"]);
            assert_eq!(streams.opened("local:keep"), 1);
            drop(viewer);

            // And up again, which the shutdown of the engine has to stop.
            engine
                .apply(set(json!({"again": "local:again"})), units())
                .await;
            engine.supports("again", "running").await;
            assert!(!engine.broadcasts.registry.grace_started());
            engine
        },
    )
    .await;
    assert_eq!(streams.open(), Vec::<String>::new());
}

#[tokio::test]
async fn a_refused_support_source_changes_nothing() {
    let streams = Arc::new(Streams::default());
    with_runtime(
        |_, _| {},
        |runtime| {
            serve(runtime, &streams);
        },
        |engine| async {
            let set = |sources: Value| json!({ "support.sources": sources });
            let first = json!({"one": "local:one", "two": "local:two"});
            engine.apply(set(first), json!(["support"])).await;
            engine.supports("one", "running").await;
            engine.supports("two", "running").await;
            let refused = json!({"new": "local:new", "one": "local:refused"});
            engine
                .refuse(set(refused), "support", "invalid_config")
                .await;
            assert_eq!(streams.open(), ["local:one", "local:two"]);
            assert_eq!(engine.support("new").await, Value::Null);
            assert_eq!(engine.engine().await["config"]["support_source_count"], 2);
            let fixed = json!({"new": "local:new", "one": "local:one"});
            engine.apply(set(fixed), json!(["support"])).await;
            engine.supports("new", "running").await;
            assert_eq!(streams.open(), ["local:new", "local:one"]);
            assert_eq!(streams.opened("local:one"), 1);
            engine
        },
    )
    .await;
}

/// Shutdown, or the end of the serving future, while a reload waits for a source to stop.
#[tokio::test]
async fn an_engine_that_stops_during_a_support_reload_starts_nothing() {
    for cancelled in [false, true] {
        tokio::task::LocalSet::new()
            .run_until(async {
                let metrics = tokio::runtime::Handle::current().metrics();
                let tasks = metrics.num_alive_tasks();
                let streams = Arc::new(Streams::default());
                let engine = Engine::start(
                    |_, _| {},
                    |runtime| {
                        serve(runtime, &streams);
                    },
                )
                .await;
                let set = |id: &str| json!({ "support.sources": { "only": id } });
                engine.apply(set("local:first"), json!(["support"])).await;
                engine.supports("only", "running").await;
                streams.slow.store(true, Ordering::SeqCst);
                engine.set(set("local:second")).await;
                // The client that asked goes away at once.
                let mut client = TcpStream::connect(engine.http).await.unwrap();
                let path = "/engine/reload";
                send(&mut client, engine.http, "POST", path, None, "close").await;
                timeout(LIMIT, streams.cleaning.notified()).await.unwrap();
                drop(client);

                let Engine { serving, stop, .. } = engine;
                if cancelled {
                    serving.abort();
                } else {
                    stop.send(()).unwrap();
                }
                // Let the shutdown reach the reload before the old source is gone.
                until(|| engine.broadcasts.registry.is_service_stopping()).await;
                streams.release.notify_one();
                let ended = timeout(LIMIT, serving).await.unwrap();
                if !cancelled {
                    ended.unwrap().unwrap();
                }
                until(|| streams.open().is_empty()).await;
                assert_eq!(streams.opened("local:second"), 0);
                drop(engine.broadcasts);
                // Cancelling the serving future leaves one task behind on `main` as well, with
                // no reload; a reload must not add to it.
                let left = tasks + usize::from(cancelled);
                until(|| metrics.num_alive_tasks() <= left).await;
            })
            .await;
    }
}

/// The network side of every pulled source of an engine: connections that stay open.
#[derive(Default)]
struct Pulls {
    opened: StdMutex<Vec<FetchUrl>>,
    open: StdMutex<Vec<FetchUrl>>,
}

impl Pulls {
    fn opened(&self, name: &str) -> usize {
        let url = fetch_url(name);
        let opened = self.opened.lock().unwrap();
        opened.iter().filter(|other| **other == url).count()
    }

    fn is_open(&self, name: &str) -> bool {
        self.open.lock().unwrap().contains(&fetch_url(name))
    }

    fn hooks(self: &Arc<Self>) -> SourceTestHooks {
        let pulls = self.clone();
        SourceTestHooks {
            open: Some(Arc::new(move |url, _, _, _| {
                let pulls = pulls.clone();
                Box::pin(async move {
                    pulls.opened.lock().unwrap().push(url.clone());
                    pulls.open.lock().unwrap().push(url.clone());
                    Ok(Box::new(Pull(pulls, url)) as Box<dyn TestSourceBody>)
                })
            })),
            ..SourceTestHooks::default()
        }
    }
}

struct Pull(Arc<Pulls>, FetchUrl);

impl Drop for Pull {
    fn drop(&mut self) {
        let mut open = self.0.open.lock().unwrap();
        let index = open.iter().position(|url| *url == self.1).unwrap();
        open.remove(index);
    }
}

#[async_trait]
impl TestSourceBody for Pull {
    async fn next_chunk(&mut self) -> Result<Option<bytes::Bytes>, FetchError> {
        std::future::pending().await
    }
}

fn url(name: &str) -> String {
    format!("https://source.invalid/{name}?token=sentinel")
}

fn fetch_url(name: &str) -> FetchUrl {
    FetchUrl::parse_source(&url(name), FetchPolicy::default()).unwrap()
}

fn pulled(name: &str) -> BroadcastSourceConfig {
    serde_json::from_value(json!({ "url": url(name) })).unwrap()
}

/// A change of `broadcast.sources` to `(broadcast, source)` pairs.
fn sources(declared: &[(&str, &str)]) -> Value {
    let map: serde_json::Map<String, Value> = declared
        .iter()
        .map(|(name, source)| ((*name).to_owned(), json!({ "url": url(source) })))
        .collect();
    json!({ "broadcast.sources": map })
}

const SOURCES: &str = "broadcast_sources";

#[tokio::test]
async fn broadcast_sources_start_change_and_stop_only_what_changed() {
    let pulls = Arc::new(Pulls::default());
    with_runtime(
        |config, _| {
            for name in ["gone", "keep", "swap"] {
                config.broadcast_sources.insert(name.into(), pulled(name));
            }
        },
        |runtime| {
            let registry = &runtime.broadcasts.registry;
            registry.set_source_test_hooks(pulls.hooks());
        },
        |engine| async {
            let registry = engine.broadcasts.registry.clone();
            until(|| {
                ["gone", "keep", "swap"]
                    .iter()
                    .all(|name| pulls.is_open(name))
            })
            .await;
            let kept = registry.get("keep").await.unwrap();
            let swapped = registry.get("swap").await.unwrap();
            let removed = registry.get("gone").await.unwrap();

            let next = sources(&[("keep", "keep"), ("swap", "other"), ("added", "added")]);
            engine.apply(next, json!([SOURCES])).await;
            assert!(!pulls.is_open("gone") && !pulls.is_open("swap"));
            until(|| pulls.is_open("other") && pulls.is_open("added")).await;
            assert_eq!(pulls.opened("keep"), 1);
            assert!(pulls.is_open("keep"));
            assert_eq!(engine.source("keep").await.1["source"]["attempts"], 1);
            assert_eq!(engine.source("gone").await.0, 404);
            // Every identity stays, the one whose source was removed too.
            for (name, before) in [("keep", kept), ("swap", swapped), ("gone", removed)] {
                let after = registry.get(name).await.unwrap();
                assert_eq!(after.infohash, before.infohash, "{name}");
            }
            assert_eq!(engine.engine().await["config"]["broadcast_source_count"], 3);
            // Detaching must not use up the grace the engine stops with.
            assert!(!registry.grace_started());

            engine
                .apply(json!({"broadcast.sources": {}}), json!([SOURCES]))
                .await;
            assert!(pulls.open.lock().unwrap().is_empty());
            assert_eq!(registry.names().await.len(), 4);
            engine
        },
    )
    .await;
}

#[tokio::test]
async fn a_name_published_otherwise_refuses_the_whole_reload() {
    let pulls = Arc::new(Pulls::default());
    with_runtime(
        |config, _| {
            let running = pulled("running");
            config.broadcast_sources.insert("running".into(), running);
        },
        |runtime| {
            let registry = &runtime.broadcasts.registry;
            registry.set_source_test_hooks(pulls.hooks());
        },
        |engine| async {
            let broadcasts = engine.broadcasts.clone();
            until(|| pulls.is_open("running")).await;
            let wanted = || sources(&[("added", "added"), ("taken", "taken")]);

            let producer = broadcasts
                .acquire_producer("taken", ProducerKind::Rtmp)
                .await;
            let producer = producer.unwrap_or_else(|error| panic!("{}", error.code()));
            engine.refuse(wanted(), SOURCES, "producer_conflict").await;
            assert!(pulls.is_open("running"));
            assert_eq!(engine.source("added").await.0, 404);
            drop(producer);

            // A source another caller attached is not replaced either.
            let mine = validate_source(pulled("mine"), FetchPolicy::default()).unwrap();
            let attached = broadcasts.attach_source("taken", mine).await;
            attached.map(|_| ()).unwrap();
            engine.refuse(wanted(), SOURCES, "source_conflict").await;
            assert!(pulls.is_open("running"));
            broadcasts.detach_source("taken").await.unwrap();
            // The same source, though, becomes the declared one.
            let same = validate_source(pulled("taken"), FetchPolicy::default()).unwrap();
            let attached = broadcasts.attach_source("taken", same).await;
            attached.map(|_| ()).unwrap();
            until(|| pulls.is_open("taken")).await;

            let (status, body) = engine.reload().await;
            assert_eq!(status, 200, "{body}");
            assert!(!pulls.is_open("running"));
            until(|| pulls.is_open("added")).await;
            assert_eq!(pulls.opened("taken"), 1);
            engine
                .apply(sources(&[("added", "added")]), json!([SOURCES]))
                .await;
            assert!(!pulls.is_open("taken"), "it is the declaration's now");
            engine
        },
    )
    .await;
}

#[tokio::test]
async fn what_the_api_did_to_a_declared_name_stays() {
    let pulls = Arc::new(Pulls::default());
    with_runtime(
        |config, _| {
            for name in ["detached", "replaced"] {
                config.broadcast_sources.insert(name.into(), pulled(name));
            }
        },
        |runtime| {
            let registry = &runtime.broadcasts.registry;
            registry.set_source_test_hooks(pulls.hooks());
        },
        |engine| async {
            let broadcasts = engine.broadcasts.clone();
            until(|| pulls.is_open("detached") && pulls.is_open("replaced")).await;
            for name in ["detached", "replaced"] {
                broadcasts.detach_source(name).await.unwrap();
            }
            let mine = validate_source(pulled("mine"), FetchPolicy::default()).unwrap();
            let attached = broadcasts.attach_source("replaced", mine).await;
            attached.map(|_| ()).unwrap();
            until(|| pulls.is_open("mine")).await;

            // Unchanged names are not touched.
            let same = [("detached", "detached"), ("replaced", "replaced")];
            let more = [same[0], same[1], ("added", "added")];
            engine.apply(sources(&more), json!([SOURCES])).await;
            until(|| pulls.is_open("added")).await;
            assert_eq!(engine.source("detached").await.0, 404);
            assert_eq!(pulls.opened("replaced"), 1);
            // Removing a declaration leaves a source that is not its own, and changing one
            // attaches it again.
            engine
                .apply(sources(&[("detached", "other")]), json!([SOURCES]))
                .await;
            until(|| pulls.is_open("other")).await;
            assert!(pulls.is_open("mine"));
            assert!(!pulls.is_open("added"));
            engine
        },
    )
    .await;
}

/// A publisher takes a name after the checks: the others are applied, and the next reload
/// tries the name again.
#[tokio::test]
async fn one_source_that_fails_to_start_leaves_the_others_applied() {
    let pulls = Arc::new(Pulls::default());
    with_runtime(
        |config, _| {
            let old = pulled("old");
            config.broadcast_sources.insert("old".into(), old);
        },
        |runtime| {
            let registry = &runtime.broadcasts.registry;
            registry.set_source_test_hooks(pulls.hooks());
        },
        |engine| async {
            let broadcasts = engine.broadcasts.clone();
            until(|| pulls.is_open("old")).await;
            // `added` is attached first, `taken` second.
            let (calls, held) = (Arc::new(AtomicUsize::new(0)), Arc::new(StdMutex::new(None)));
            let (state, rival) = (broadcasts.clone(), held.clone());
            broadcasts.registry.set_source_test_hooks(SourceTestHooks {
                before_source_gate: Some(Arc::new(move || {
                    let (state, rival) = (state.clone(), rival.clone());
                    let second = calls.fetch_add(1, Ordering::SeqCst) == 1;
                    Box::pin(async move {
                        if second {
                            let kind = ProducerKind::Rtmp;
                            let producer = state.acquire_producer("taken", kind).await;
                            *rival.lock().unwrap() = producer.ok();
                        }
                    })
                })),
                ..pulls.hooks()
            });
            let wanted = sources(&[("added", "added"), ("taken", "taken")]);
            engine.set(wanted).await;
            for code in ["producer_conflict", "producer_conflict"] {
                let (status, body) = engine.reload().await;
                assert_eq!(status, 500, "{body}");
                let failed = json!([{"unit": SOURCES, "code": code, "kept": "partial"}]);
                assert_eq!(body["failed"], failed);
                assert_eq!(body["pending"]["reload"], json!(["broadcast.sources"]));
                until(|| pulls.is_open("added")).await;
                assert!(!pulls.is_open("old"));
            }
            held.lock().unwrap().take();
            let (status, body) = engine.reload().await;
            assert_eq!(status, 200, "{body}");
            until(|| pulls.is_open("taken")).await;
            assert_eq!(pulls.opened("added"), 1);
            engine
        },
    )
    .await;
}

/// Shutdown that cuts a sources reload short after it stopped one source reports `partial`.
#[tokio::test]
async fn a_sources_reload_cut_short_after_a_change_is_partial() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let pulls = Arc::new(Pulls::default());
            let engine = Engine::start(
                |config, _| {
                    config.broadcast_sources.insert("old".into(), pulled("old"));
                },
                |runtime| {
                    let registry = &runtime.broadcasts.registry;
                    registry.set_source_test_hooks(pulls.hooks());
                },
            )
            .await;
            until(|| pulls.is_open("old")).await;
            let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let (gate_entered, gate_release) = (entered.clone(), release.clone());
            engine
                .broadcasts
                .registry
                .set_source_test_hooks(SourceTestHooks {
                    before_source_gate: Some(Arc::new(move || {
                        let (entered, release) = (gate_entered.clone(), gate_release.clone());
                        Box::pin(async move {
                            entered.notify_one();
                            release.notified().await;
                        })
                    })),
                    ..pulls.hooks()
                });
            engine.set(sources(&[("new", "new")])).await;
            let http = engine.http;
            let reload = tokio::task::spawn_local(async move {
                let mut client = TcpStream::connect(http).await.unwrap();
                send(&mut client, http, "POST", "/engine/reload", None, "close").await;
                read_response(&mut client).await
            });
            // `old` is stopped and `new` is being attached when the engine stops.
            timeout(LIMIT, entered.notified()).await.unwrap();
            assert!(!pulls.is_open("old"));
            let Engine { serving, stop, .. } = engine;
            stop.send(()).unwrap();
            let (status, body) = timeout(LIMIT, reload).await.unwrap().unwrap();
            assert_eq!(status, 500, "{body}");
            let failed = json!([{"unit": SOURCES, "code": "shutting_down", "kept": "partial"}]);
            assert_eq!(body["failed"], failed);
            release.notify_one();
            timeout(LIMIT, serving).await.unwrap().unwrap().unwrap();
            assert_eq!(pulls.opened("new"), 0);
        })
        .await;
}

/// A declared source that did not finish stopping is waited for again: putting its declaration
/// back starts it once it has stopped, rather than taking the old declaration as still running.
#[tokio::test]
async fn a_source_that_did_not_stop_in_time_is_started_again() {
    let pulls = Arc::new(Pulls::default());
    with_runtime(
        |config, _| {
            config
                .broadcast_sources
                .insert("held".into(), pulled("held"));
        },
        |runtime| {
            let registry = &runtime.broadcasts.registry;
            registry.set_source_test_hooks(pulls.hooks());
        },
        |engine| async {
            let registry = engine.broadcasts.registry.clone();
            until(|| pulls.is_open("held")).await;
            let io = registry.hold_io_for_test("held").await;
            engine.set(sources(&[])).await;
            let (status, body) = engine.reload().await;
            assert_eq!(status, 500, "{body}");
            let code = "broadcast_cleanup_timeout";
            let failed = json!([{"unit": SOURCES, "code": code, "kept": "partial"}]);
            assert_eq!(body["failed"], failed);
            // While it stops, other names still change; only its own name waits.
            engine
                .set(sources(&[("held", "held"), ("other", "other")]))
                .await;
            let (status, body) = engine.reload().await;
            assert_eq!(status, 500, "{body}");
            assert_eq!(body["failed"], failed);
            until(|| pulls.is_open("other")).await;
            assert!(!pulls.is_open("held"));
            drop(io);
            until(|| !registry.source_detach_pending("held")).await;

            engine.set(sources(&[("held", "held")])).await;
            let (status, body) = engine.reload().await;
            assert_eq!(status, 200, "{body}");
            until(|| pulls.is_open("held")).await;
            assert_eq!(pulls.opened("held"), 2);
            engine
        },
    )
    .await;
}
