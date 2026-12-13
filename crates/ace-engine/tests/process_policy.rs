//! An embedder's process-wide discovery and diagnostics settings, installed before it builds a
//! runtime, survive a default [`Config`], are what Properties reports, and yield to an explicit
//! write. One test in its own binary: it changes process-wide state.

use ace_engine::config::Config;
use ace_engine::props::layers::{api_setting, Layers};
use ace_engine::props::store::{PatchRequest, PropertyStore, Targets};
use ace_engine::props::{self, Prop};
use ace_swarm::catalog_hosts::{self, CatalogHosts};
use ace_swarm::discover::{set_tracker_allow_non_global, TrackerPolicy};
use ace_swarm::resolve::{allow_non_global_transport, set_transport_allow_non_global};
use ace_swarm::seed::{seed_debug, set_seed_debug};
use std::sync::Arc;

const SWITCHES: [&Prop; 3] = [
    &props::DISCOVERY_TRACKER_ALLOW_NON_GLOBAL,
    &props::DISCOVERY_TRANSPORT_ALLOW_NON_GLOBAL,
    &props::DIAGNOSTICS_SEED_DEBUG,
];

/// What the process uses, in [`SWITCHES`] order.
fn process() -> [bool; 3] {
    [
        TrackerPolicy::current().allow_non_global,
        allow_non_global_transport(),
        seed_debug(),
    ]
}

fn effective(store: &PropertyStore) -> [bool; 3] {
    let config = store.effective();
    [
        config.tracker_allow_non_global,
        config.transport_allow_non_global,
        config.seed_debug,
    ]
}

fn switch_all(to: bool) -> PatchRequest {
    PatchRequest {
        set: SWITCHES
            .iter()
            .map(|prop| (*prop, api_setting(prop, &to.into()).unwrap()))
            .collect(),
        ..PatchRequest::default()
    }
}

#[tokio::test]
async fn inherited_process_settings_are_kept_reported_and_overridden() {
    let dir = std::env::temp_dir().join(format!("outpace-process-policy-{}", std::process::id()));
    let hosts = CatalogHosts::parse("192.0.2.10:8081").unwrap();
    catalog_hosts::install(&hosts);
    set_tracker_allow_non_global(true);
    set_transport_allow_non_global(true);
    set_seed_debug(true);

    let runtime = ace_engine::runtime::build_runtime(
        Config {
            data_dir: dir.clone(),
            ..Config::default()
        },
        Vec::new(),
    )
    .await
    .unwrap();
    // A default `Config` takes nothing back.
    assert_eq!(catalog_hosts::current(), hosts);
    assert_eq!(process(), [true; 3]);

    let mut targets = Targets::default();
    targets.process = true;
    let data_dir = dir.clone().into_os_string();
    let store = PropertyStore::new(
        Layers::default(),
        runtime.config.clone(),
        Arc::new(move |name| (name == "OUTPACE_DATA_DIR").then(|| data_dir.clone())),
        targets,
    );
    assert_eq!(effective(&store), [true; 3], "Properties reports them");
    assert_eq!(store.effective().catalog_hosts, hosts);

    // Setting the value the engine already runs is still an explicit setting, and `false`
    // reaches the process although no layer ever said `true`.
    let outcome = store.patch(switch_all(false)).await.unwrap();
    assert_eq!(outcome.applied.len(), 3, "{outcome:?}");
    assert!(outcome.pending.is_empty() && outcome.unchanged.is_empty());
    assert_eq!(process(), [false; 3]);
    assert_eq!(effective(&store), [false; 3]);
    let outcome = store.patch(switch_all(false)).await.unwrap();
    assert_eq!(outcome.unchanged.len(), 3, "{outcome:?}");
    // The write left the embedder's hosts alone.
    assert_eq!(catalog_hosts::current(), hosts);

    store.patch(switch_all(true)).await.unwrap();
    assert_eq!(process(), [true; 3]);

    runtime.broadcasts.registry.shutdown().await.unwrap();
    runtime.manager.shutdown().await;
    drop(runtime);
    let _ = std::fs::remove_dir_all(dir);
}
