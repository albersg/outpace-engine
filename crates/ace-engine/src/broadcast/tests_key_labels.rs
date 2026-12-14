//! Who owns a `key:` label while profiles change under running broadcasts (#794). Publishing
//! goes to in-process DHT nodes on loopback.

use super::{BroadcastError, BroadcastRegistry};
use crate::broadcast_options::BroadcastOptions;
use crate::key_names::{PublishTimings, Publisher};
use ace_swarm::dht::item::testnet::Swarm;
use ace_swarm::listen::SeedRegistry;
use futures::FutureExt;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const STORE: u64 = 1 << 20;

fn labelled(label: &str) -> BroadcastOptions {
    BroadcastOptions {
        key_label: Some(label.to_owned()),
        ..Default::default()
    }
}

fn keyed() -> BroadcastOptions {
    BroadcastOptions {
        key_name: true,
        ..Default::default()
    }
}

fn profiles(list: &[(&str, BroadcastOptions)]) -> BTreeMap<String, BroadcastOptions> {
    list.iter()
        .map(|(name, options)| ((*name).to_owned(), options.clone()))
        .collect()
}

fn registry(swarm: &Swarm, list: &[(&str, BroadcastOptions)]) -> Arc<BroadcastRegistry> {
    let registry = BroadcastRegistry::new_with_options(profiles(list)).unwrap();
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending::<()>())));
    registry.set_key_publisher(
        Some(Arc::new(Publisher::new(
            [7; 32],
            swarm.start(),
            PublishTimings::DEFAULT,
        ))),
        false,
    );
    registry
}

async fn announce(registry: &BroadcastRegistry, name: &str) {
    let (_tx, port) = tokio::sync::watch::channel(Some(1));
    registry.ensure_announcing(name, port).await.unwrap();
}

/// The label `name` publishes under now, `None` when it publishes no key name.
fn publishing(registry: &BroadcastRegistry, name: &str) -> Option<String> {
    let status = registry.key_name_status(name)?;
    Some(status.name.split_once('/').unwrap().1.to_owned())
}

/// A profile changed while an admission waits for its identity: the broadcast publishes the
/// label it reserved, and the new one stays free.
#[tokio::test]
async fn the_label_reserved_at_admission_is_the_one_published() {
    let swarm = Swarm::new(1).await;
    let seeds = SeedRegistry::new();
    let registry = registry(&swarm, &[("synthetic-a", labelled("old"))]);
    let mut admission = Box::pin(registry.mint("synthetic-a", &[], &seeds, STORE));
    assert!((&mut admission).now_or_never().is_none(), "still admitting");
    registry.set_options(profiles(&[("synthetic-a", labelled("new"))]));
    admission.await.unwrap();
    announce(&registry, "synthetic-a").await;
    assert_eq!(publishing(&registry, "synthetic-a").as_deref(), Some("old"));

    registry.set_options(profiles(&[
        ("synthetic-a", labelled("other")),
        ("synthetic-b", labelled("new")),
    ]));
    registry
        .mint("synthetic-b", &[], &seeds, STORE)
        .await
        .unwrap();
    announce(&registry, "synthetic-b").await;
    assert_eq!(publishing(&registry, "synthetic-b").as_deref(), Some("new"));

    // Recreated, the broadcast takes the label its profile names by then.
    registry.delete("synthetic-a").await.unwrap();
    registry
        .mint("synthetic-a", &[], &seeds, STORE)
        .await
        .unwrap();
    announce(&registry, "synthetic-a").await;
    assert_eq!(
        publishing(&registry, "synthetic-a").as_deref(),
        Some("other")
    );
    registry.shutdown().await.unwrap();
}

/// A key name that its profile loses between admission and announcing is still published.
#[tokio::test]
async fn an_admitted_key_name_outlives_its_profile() {
    let swarm = Swarm::new(1).await;
    let seeds = SeedRegistry::new();
    let registry = registry(&swarm, &[("synthetic-a", keyed())]);
    registry
        .mint("synthetic-a", &[], &seeds, STORE)
        .await
        .unwrap();
    registry.set_options(BTreeMap::new());
    announce(&registry, "synthetic-a").await;
    assert_eq!(
        publishing(&registry, "synthetic-a").as_deref(),
        Some("synthetic-a")
    );
    registry.shutdown().await.unwrap();
}

/// An identity admitted with an explicit label keeps it when its profile drops the label and
/// another profile names it; deleting the identity frees it.
#[tokio::test]
async fn a_later_profile_cannot_take_an_explicit_label() {
    let swarm = Swarm::new(1).await;
    let seeds = SeedRegistry::new();
    let registry = registry(&swarm, &[("synthetic-a", labelled("held"))]);
    registry
        .mint("synthetic-a", &[], &seeds, STORE)
        .await
        .unwrap();
    announce(&registry, "synthetic-a").await;
    registry.set_options(profiles(&[
        ("synthetic-a", keyed()),
        ("synthetic-b", labelled("held")),
    ]));
    assert_eq!(
        registry.mint("synthetic-b", &[], &seeds, STORE).await.err(),
        Some(BroadcastError::KeyLabelInUse)
    );
    assert_eq!(
        publishing(&registry, "synthetic-a").as_deref(),
        Some("held")
    );

    registry.delete("synthetic-a").await.unwrap();
    registry
        .mint("synthetic-b", &[], &seeds, STORE)
        .await
        .unwrap();
    announce(&registry, "synthetic-b").await;
    assert_eq!(
        publishing(&registry, "synthetic-b").as_deref(),
        Some("held")
    );
    registry.shutdown().await.unwrap();
}

/// A default label still yields to an explicit one, and a holder that later names the label in
/// its own profile does not become an explicit owner without being admitted again.
#[tokio::test]
async fn an_explicit_label_takes_over_one_admitted_by_default() {
    let swarm = Swarm::new(1).await;
    let seeds = SeedRegistry::new();
    let registry = registry(&swarm, &[("held", keyed())]);
    registry.mint("held", &[], &seeds, STORE).await.unwrap();
    announce(&registry, "held").await;
    assert_eq!(publishing(&registry, "held").as_deref(), Some("held"));

    registry.set_options(profiles(&[("held", labelled("held"))]));
    registry.set_options(profiles(&[
        ("held", keyed()),
        ("synthetic-b", labelled("held")),
    ]));
    registry
        .mint("synthetic-b", &[], &seeds, STORE)
        .await
        .unwrap();
    announce(&registry, "synthetic-b").await;
    assert_eq!(
        publishing(&registry, "synthetic-b").as_deref(),
        Some("held")
    );
    assert_eq!(registry.key_name("held"), None, "one publisher per label");
    registry.shutdown().await.unwrap();
}

/// A delete whose caller goes away, and whose publishing task is aborted, still frees the label
/// and its claim once it finishes.
#[tokio::test]
async fn an_abandoned_delete_frees_the_label() {
    let swarm = Swarm::new(1).await;
    let seeds = SeedRegistry::new();
    let registry = registry(
        &swarm,
        &[("synthetic-a", labelled("held")), ("synthetic-b", keyed())],
    );
    registry
        .mint("synthetic-a", &[], &seeds, STORE)
        .await
        .unwrap();
    announce(&registry, "synthetic-a").await;
    registry.set_options(profiles(&[("synthetic-b", labelled("held"))]));

    let entry = registry.by_name.lock().unwrap()["synthetic-a"].clone();
    entry.abort_async();
    let mut delete = Box::pin(registry.delete("synthetic-a"));
    assert!((&mut delete).now_or_never().is_none(), "still deleting");
    drop(delete);

    tokio::time::timeout(Duration::from_secs(30), async {
        while registry
            .mint("synthetic-b", &[], &seeds, STORE)
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the label is freed");
    announce(&registry, "synthetic-b").await;
    assert_eq!(
        publishing(&registry, "synthetic-b").as_deref(),
        Some("held")
    );
    registry.shutdown().await.unwrap();
}
