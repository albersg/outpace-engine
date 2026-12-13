//! The DHT source against in-process BEP-44 nodes, and a broadcast publishing its `key:` name
//! end to end. Everything runs on loopback; every key comes from a fixed synthetic seed.

use super::*;
use crate::broadcast::BroadcastRegistry;
use crate::key_names::{KeyNames, PublishTimings, Publisher};
use ace_swarm::dht::item::testnet::{stored_from, Swarm};
use ace_swarm::dht::item::{put_mutable_from, Nodes};
use ace_swarm::listen::PeerListener;

const SEED: [u8; 32] = [7; 32];
const LABEL: &str = "news";

fn timings() -> PublishTimings {
    PublishTimings {
        put_budget: Duration::from_secs(3),
        ..PublishTimings::DEFAULT
    }
}

fn publisher(swarm: &Swarm) -> Publisher {
    Publisher::new(SEED, swarm.start(), timings())
}

/// A real minted live transport (it passes the payload acceptance rules) and its infohash.
async fn transport(name: &str) -> (Arc<Vec<u8>>, [u8; 20]) {
    let seed = SeedRegistry::new();
    let broadcasts = BroadcastRegistry::new();
    let bc = broadcasts.mint(name, &[], &seed, 1 << 20).await.unwrap();
    (Arc::clone(&bc.transport_bytes), bc.infohash)
}

fn client(swarm: &Swarm) -> AceProvider {
    AceProvider::new(Arc::new(Identity::generate()), 0)
        .with_key_names(Arc::new(KeyNames::new(swarm.start())))
}

/// Give the client the payload by hash, as a resolver or peer would.
fn knows(client: &AceProvider, payload: &Arc<Vec<u8>>) {
    client
        .key_names
        .remember_content(ContentHash::of(payload), Arc::clone(payload));
}

async fn put(
    swarm: &Swarm,
    publisher: &Publisher,
    payload: &[u8],
    infohash: [u8; 20],
    now: u64,
) -> i64 {
    let (item, _) = publisher
        .sign(Some(LABEL), payload, Some(infohash), now)
        .unwrap();
    let report = put_mutable_from(&swarm.start(), &item, None, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(report.acknowledged > 0);
    item.seq
}

fn name(publisher: &Publisher) -> String {
    publisher.name(Some(LABEL))
}

#[tokio::test]
async fn a_pointer_in_the_dht_resolves_with_dht_provenance() {
    let swarm = Swarm::new(3).await;
    let publisher = publisher(&swarm);
    let (payload, infohash) = transport("found").await;
    put(
        &swarm,
        &publisher,
        &payload,
        infohash,
        crate::key_names::unix_now(),
    )
    .await;
    let client = client(&swarm);
    knows(&client, &payload);
    // Either spelling.
    for id in [
        name(&publisher),
        crate::key_names::engine_id(&name(&publisher)).unwrap(),
    ] {
        let (info, provenance) = client.resolve_key_live_traced(&id).await.unwrap();
        assert_eq!(info.infohash, infohash);
        assert_eq!(provenance.source, "dht");
        assert_eq!(provenance.namespace, Some("key"));
    }
}

#[tokio::test]
async fn an_unpublished_name_is_not_found() {
    let swarm = Swarm::new(3).await;
    let client = client(&swarm);
    let error = client
        .resolve_key_live_traced(&name(&publisher(&swarm)))
        .await
        .unwrap_err();
    assert!(
        matches!(error.error, ProviderError::Unresolvable(_)),
        "{:?}",
        error.error
    );
    assert!(error.error.to_string().contains("not found"));
}

#[tokio::test]
async fn a_lower_sequence_number_never_replaces_the_held_pointer() {
    let swarm = Swarm::new(3).await;
    let publisher = publisher(&swarm);
    let (newer, newer_hash) = transport("newer").await;
    let (older, older_hash) = transport("older").await;
    let now = crate::key_names::unix_now();
    let client = client(&swarm);
    knows(&client, &newer);
    knows(&client, &older);
    let high = put(&swarm, &publisher, &newer, newer_hash, now + 100).await;
    let (info, _) = client
        .resolve_key_live_traced(&name(&publisher))
        .await
        .unwrap();
    assert_eq!(info.infohash, newer_hash);
    // Nodes that only hold an older, validly signed pointer to other content.
    let other = Publisher::new(SEED, swarm.start(), timings());
    let (stale, _) = other
        .sign(Some(LABEL), &older, Some(older_hash), now)
        .unwrap();
    assert!(stale.seq < high);
    for node in 0..3 {
        swarm.plant(node, stale.target(), stored_from(&stale));
    }
    let (info, _) = client
        .resolve_key_live_traced(&name(&publisher))
        .await
        .unwrap();
    assert_eq!(
        info.infohash, newer_hash,
        "the held higher seq stays in use"
    );
    // A fresh client with no memory would take the older pointer: rollback is bounded by
    // expiry only (spec §10).
    let fresh = self::client(&swarm);
    knows(&fresh, &older);
    let (info, _) = fresh
        .resolve_key_live_traced(&name(&publisher))
        .await
        .unwrap();
    assert_eq!(info.infohash, older_hash);
}

#[tokio::test]
async fn a_forged_signature_is_rejected() {
    let swarm = Swarm::new(3).await;
    let publisher = publisher(&swarm);
    let (payload, infohash) = transport("forged").await;
    let (mut item, _) = publisher
        .sign(
            Some(LABEL),
            &payload,
            Some(infohash),
            crate::key_names::unix_now(),
        )
        .unwrap();
    item.sig[0] ^= 1;
    for node in 0..3 {
        swarm.plant(node, item.target(), stored_from(&item));
    }
    let client = client(&swarm);
    knows(&client, &payload);
    let error = client
        .resolve_key_live_traced(&name(&publisher))
        .await
        .unwrap_err();
    assert!(
        matches!(error.error, ProviderError::UnresolvableNetwork(_)),
        "{:?}",
        error.error
    );
}

#[tokio::test]
async fn an_expired_pointer_does_not_answer() {
    let swarm = Swarm::new(3).await;
    let publisher = publisher(&swarm);
    let (payload, infohash) = transport("expired").await;
    // Signed long enough ago that `x + S` has passed.
    let then = crate::key_names::unix_now() - PublishTimings::DEFAULT.validity.as_secs() - 3_600;
    put(&swarm, &publisher, &payload, infohash, then).await;
    let client = client(&swarm);
    knows(&client, &payload);
    let error = client
        .resolve_key_live_traced(&name(&publisher))
        .await
        .unwrap_err();
    assert!(
        error.error.to_string().contains("not found"),
        "{:?}",
        error.error
    );
}

#[tokio::test]
async fn private_peer_mode_resolves_no_key_name() {
    let swarm = Swarm::new(1).await;
    let client = client(&swarm).with_peer_policy(
        ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1")).unwrap(),
    );
    let error = client
        .resolve_key_live_traced(&name(&publisher(&swarm)))
        .await
        .unwrap_err();
    assert!(error.error.to_string().contains("private_mode"));
}

/// Serve `seeds` (the broadcaster's registry) over the peer wire on loopback.
async fn listener(seeds: SeedRegistry) -> (SocketAddrV4, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let server = tokio::spawn(PeerListener::serve(
        listener,
        seeds,
        random_peer_id(),
        [0; 8],
        4,
        Arc::new(Identity::generate()),
        4,
        None,
    ));
    (addr, server)
}

/// Wait (bounded) until the broadcast's pointer at a seq above `after` was acknowledged.
async fn published(registry: &BroadcastRegistry, name: &str, after: u64) -> u64 {
    for _ in 0..200 {
        if let Some(status) = registry.key_name_status(name) {
            if let (Some(seq), Some(_)) = (status.seq, status.published_at) {
                if seq > after {
                    return seq;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the key name was not published");
}

async fn announce(registry: &BroadcastRegistry, name: &str) {
    let (_tx, port) = tokio::sync::watch::channel(Some(1));
    registry.ensure_announcing(name, port).await.unwrap();
}

/// A broadcast publishes its key name; a client with no other source resolves it through the
/// DHT and fetches the transport over BEP-9 from the broadcaster. The broadcast is then
/// recreated with a new descriptor, publishes a higher seq, and the client follows it.
#[tokio::test]
async fn a_restarted_broadcast_keeps_its_key_name() {
    let swarm = Swarm::new(3).await;
    let seeds = SeedRegistry::new();
    let registry = BroadcastRegistry::new();
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending())));
    registry.set_key_publisher(Some(Arc::new(publisher(&swarm))), true);
    let (addr, server) = listener(seeds.clone()).await;

    let first = registry
        .mint("channel", &[], &seeds, 1 << 20)
        .await
        .unwrap();
    let key_name = registry.key_name("channel").unwrap();
    assert_eq!(key_name, publisher(&swarm).name(Some("channel")));
    announce(&registry, "channel").await;
    let first_seq = published(&registry, "channel", 0).await;

    let client = client(&swarm).with_bootstrap_peers(vec![addr]);
    let started = std::time::Instant::now();
    let (info, provenance) = client.resolve_key_live_traced(&key_name).await.unwrap();
    let elapsed = started.elapsed();
    assert_eq!(info.infohash, first.infohash);
    assert_eq!(provenance.source, "dht");
    assert!(elapsed < Duration::from_secs(10), "{elapsed:?}");

    // Restart with a new descriptor: same name, higher seq.
    registry.delete("channel").await.unwrap();
    let second = registry
        .mint("channel", &[], &seeds, 1 << 20)
        .await
        .unwrap();
    assert_ne!(second.infohash, first.infohash);
    announce(&registry, "channel").await;
    let second_seq = published(&registry, "channel", first_seq).await;
    assert!(second_seq > first_seq);
    assert_eq!(registry.key_name("channel").unwrap(), key_name);

    let (info, _) = client.resolve_key_live_traced(&key_name).await.unwrap();
    assert_eq!(
        info.infohash, second.infohash,
        "the client follows the new pointer"
    );
    server.abort();
}

/// Startup latency of a key: name over in-process DHT nodes and loopback BEP-9, cold client
/// each time. `cargo test --release -p ace-engine key_name_startup_measurement -- --ignored
/// --nocapture`.
#[tokio::test]
#[ignore]
async fn key_name_startup_measurement() {
    let swarm = Swarm::new(8).await;
    let seeds = SeedRegistry::new();
    let registry = BroadcastRegistry::new();
    registry.set_test_announcer(Arc::new(|_, _| Box::pin(std::future::pending())));
    registry.set_key_publisher(Some(Arc::new(publisher(&swarm))), true);
    let (addr, server) = listener(seeds.clone()).await;
    registry
        .mint("measure", &[], &seeds, 1 << 20)
        .await
        .unwrap();
    announce(&registry, "measure").await;
    published(&registry, "measure", 0).await;
    let key_name = registry.key_name("measure").unwrap();
    let mut samples = Vec::new();
    for _ in 0..20 {
        let client = client(&swarm).with_bootstrap_peers(vec![addr]);
        let started = std::time::Instant::now();
        client.resolve_key_live_traced(&key_name).await.unwrap();
        samples.push(started.elapsed());
    }
    samples.sort();
    eprintln!(
        "key name resolution (8 in-process DHT nodes, loopback BEP-9): min {:?} median {:?} max {:?}",
        samples[0],
        samples[samples.len() / 2],
        samples[samples.len() - 1]
    );
    server.abort();
}

#[tokio::test]
async fn an_unusable_dht_is_unavailable_not_not_found() {
    // No node to ask, and a node that never answers: the DHT gave no answer at all.
    let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let std::net::SocketAddr::V4(silent_addr) = silent.local_addr().unwrap() else {
        unreachable!()
    };
    for nodes in [Nodes::Seeds(Vec::new()), Nodes::Seeds(vec![silent_addr])] {
        let client = AceProvider::new(Arc::new(Identity::generate()), 0)
            .with_key_names(Arc::new(KeyNames::new(nodes)));
        let name = Publisher::new(SEED, Nodes::Seeds(Vec::new()), timings()).name(Some(LABEL));
        let error = client.resolve_key_live_traced(&name).await.unwrap_err();
        assert!(
            matches!(error.error, ProviderError::UnresolvableNetwork(_)),
            "{:?}",
            error.error
        );
    }
}

fn keyed_registry(
    swarm: &Swarm,
    profiles: &[(&str, crate::broadcast_options::BroadcastOptions)],
    all: bool,
) -> Arc<BroadcastRegistry> {
    let registry = BroadcastRegistry::new_with_options(
        profiles
            .iter()
            .map(|(name, options)| (name.to_string(), options.clone()))
            .collect(),
    )
    .unwrap();
    registry.set_key_publisher(Some(Arc::new(publisher(swarm))), all);
    registry
}

fn labelled(label: &str) -> crate::broadcast_options::BroadcastOptions {
    crate::broadcast_options::BroadcastOptions {
        key_label: Some(label.to_owned()),
        ..Default::default()
    }
}

#[tokio::test]
async fn an_explicit_label_beats_a_default_one_whichever_comes_first() {
    let swarm = Swarm::new(1).await;
    let seeds = SeedRegistry::new();
    for explicit_first in [true, false] {
        let registry = keyed_registry(&swarm, &[("b", labelled("news"))], true);
        if explicit_first {
            registry.mint("b", &[], &seeds, 1 << 20).await.unwrap();
        }
        // `News` would default to the label `news`, which profile `b` names explicitly.
        assert_eq!(
            registry.mint("News", &[], &seeds, 1 << 20).await.err(),
            Some(crate::broadcast::BroadcastError::KeyLabelInUse)
        );
        assert_eq!(registry.key_name("News"), None);
        registry.mint("b", &[], &seeds, 1 << 20).await.unwrap();
        assert_eq!(
            registry.key_name("b"),
            Some(publisher(&swarm).name(Some("news")))
        );
        registry.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn two_default_labels_cannot_share_a_key_name() {
    let swarm = Swarm::new(1).await;
    let seeds = SeedRegistry::new();
    let registry = keyed_registry(&swarm, &[], true);
    registry.mint("Foo", &[], &seeds, 1 << 20).await.unwrap();
    assert_eq!(
        registry.key_name("Foo"),
        Some(publisher(&swarm).name(Some("foo")))
    );
    assert_eq!(
        registry.mint("foo", &[], &seeds, 1 << 20).await.err(),
        Some(crate::broadcast::BroadcastError::KeyLabelInUse)
    );
    assert_eq!(registry.key_name("foo"), None);
    assert_eq!(registry.key_name("unknown"), None);
    // Deleting the holder frees the label.
    registry.delete("Foo").await.unwrap();
    assert_eq!(registry.key_name("Foo"), None);
    registry.mint("foo", &[], &seeds, 1 << 20).await.unwrap();
    assert_eq!(
        registry.key_name("foo"),
        Some(publisher(&swarm).name(Some("foo")))
    );
    registry.shutdown().await.unwrap();

    // The same clash between two configured profiles stops startup.
    let keyed = crate::broadcast_options::BroadcastOptions {
        key_name: true,
        ..Default::default()
    };
    let profiles = [("Foo", keyed.clone()), ("foo", keyed)]
        .into_iter()
        .map(|(name, options)| (name.to_owned(), options))
        .collect();
    assert!(crate::broadcast::check_key_labels(&profiles, false).is_err());
    let profiles = [("Foo", labelled("foo")), ("foo", Default::default())]
        .into_iter()
        .map(|(name, options)| (name.to_owned(), options))
        .collect();
    assert!(
        crate::broadcast::check_key_labels(&profiles, true).is_ok(),
        "explicit beats default"
    );
}

/// A relay with no upstream and no catalog, looking `key:` names up through `client`.
fn dht_relay(client: AceProvider) -> Arc<crate::relay::Relay> {
    let settings = crate::relay::RelaySettings::new("127.0.0.1:0".parse().unwrap())
        .with_token("relay-token-0123456789")
        .unwrap();
    let resolvers = client.resolvers.current();
    let lookup = super::relay_key_lookup(Arc::new(client));
    let relay = crate::relay::Relay::with_dht(&settings, resolvers, None, lookup, None);
    Arc::new(relay)
}

async fn relay_get(relay: &Arc<crate::relay::Relay>, path: &str) -> (u16, serde_json::Value) {
    use tower::ServiceExt;
    let request = axum::http::Request::get(path)
        .header("authorization", "Bearer relay-token-0123456789")
        .body(axum::body::Body::empty())
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn a_relay_answers_a_key_name_from_the_dht_with_no_upstream() {
    let swarm = Swarm::new(3).await;
    let publisher = publisher(&swarm);
    let (payload, infohash) = transport("relayed").await;
    let seq = put(
        &swarm,
        &publisher,
        &payload,
        infohash,
        crate::key_names::unix_now(),
    )
    .await;
    let client = client(&swarm);
    knows(&client, &payload);
    let relay = dht_relay(client);
    let (_, info) = relay_get(&relay, "/v1/info").await;
    assert_eq!(info["namespaces"], serde_json::json!(["key"]));
    let (status, body) = relay_get(&relay, &format!("/v1/resolve/{}", name(&publisher))).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["chain"][0]["seq"], seq);
    // The relay's own lookup: origin `dht`, through no other relay.
    assert_eq!(body["provenance"]["origin"], "dht");
    assert_eq!(body["provenance"]["hops"], 0);
    assert!(body["ttl"].as_u64().unwrap() > 0);
    // The answer checks end to end, as a client would check it.
    let set = RecordSet::decode(body.to_string().as_bytes()).unwrap();
    let name = Name::parse(&name(&publisher)).unwrap();
    assert!(ace_resolve::record::verify_set(
        &name,
        &set,
        &TransportRules,
        crate::key_names::unix_now()
    )
    .is_ok());
    assert_eq!(set.content.payload(), payload.as_slice());
}

#[tokio::test]
async fn a_relay_answers_an_unpublished_key_name_not_found() {
    let swarm = Swarm::new(3).await;
    let relay = dht_relay(client(&swarm));
    let (status, body) =
        relay_get(&relay, &format!("/v1/resolve/{}", name(&publisher(&swarm)))).await;
    assert_eq!(status, 404, "{body}");
    assert_eq!(body["negative_ttl"], 60);
}

/// A resolver that holds `payload` by its hash only, and the resolvers asking just it.
async fn content_resolver(
    payload: &Arc<Vec<u8>>,
) -> (crate::resolvers::tests::Fake, Arc<Resolvers>) {
    use crate::resolvers::tests::{found, not_found, Fake};
    let hash = ContentHash::of(payload).name();
    let set = RecordSet {
        name: hash.clone(),
        chain: Vec::new(),
        content: ContentRecord::new(ACESTREAM_TRANSPORT, payload.as_ref().clone()),
        claim: Claim {
            origin: Origin::Dht,
            hops: 0,
        },
    };
    let wanted = format!("/v1/resolve/{hash}");
    let fake = Fake::start(move |hit| {
        if hit.path == wanted {
            found(&set, 300)
        } else {
            not_found("unknown", 60)
        }
    })
    .await;
    let resolvers = Arc::new(Resolvers::new(&fake.settings("")));
    (fake, resolvers)
}

/// `client`'s resolvers replaced by none, as `PATCH /properties` does.
fn replace_with_none(client: &AceProvider) {
    let current = client.resolvers.current();
    client.resolvers.replace(Arc::new(Resolvers::replacing(
        &Default::default(),
        &current,
    )));
}

/// A pointer in the DHT whose content only a resolver holds: no locator, so no peer has it.
async fn resolver_only_name(swarm: &Swarm, publisher: &Publisher, payload: &[u8]) {
    let now = crate::key_names::unix_now();
    let (item, _) = publisher.sign(Some(LABEL), payload, None, now).unwrap();
    let report = put_mutable_from(&swarm.start(), &item, None, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(report.acknowledged > 0);
}

/// Resolvers replaced while the DHT lookup waits: the lookup still fetches the content from the
/// ones it started with, and the next lookup uses the new ones.
#[tokio::test]
async fn a_running_lookup_fetches_content_from_the_resolvers_it_started_with() {
    use futures::FutureExt;
    let swarm = Swarm::new(3).await;
    let publisher = publisher(&swarm);
    let (payload, infohash) = transport("snapshot").await;
    resolver_only_name(&swarm, &publisher, &payload).await;
    let (_fake, resolvers) = content_resolver(&payload).await;
    let client = client(&swarm).with_resolvers(resolvers);
    let id = name(&publisher);

    let mut lookup = Box::pin(client.resolve_key_live_traced(&id));
    assert!((&mut lookup).now_or_never().is_none(), "the DHT is waiting");
    replace_with_none(&client);
    let (info, provenance) = lookup.await.unwrap();
    assert_eq!(info.infohash, infohash);
    assert_eq!(provenance.source, "dht");
    assert_eq!(client.resolvers.current().iter().count(), 0);
}

/// The relay's DHT source keeps fetching content from the resolvers the relay started with
/// after playback moved to others.
#[tokio::test]
async fn a_relay_lookup_keeps_the_startup_resolvers() {
    let swarm = Swarm::new(3).await;
    let publisher = publisher(&swarm);
    let (payload, _) = transport("relay-startup").await;
    resolver_only_name(&swarm, &publisher, &payload).await;
    let (fake, resolvers) = content_resolver(&payload).await;
    let client = Arc::new(client(&swarm).with_resolvers(resolvers));
    let lookup = super::relay_key_lookup(Arc::clone(&client));
    replace_with_none(&client);
    let key = Name::parse(&name(&publisher)).unwrap();

    // The loop guard still forbids asking any resolver.
    assert!(matches!(
        lookup(key.clone(), false).await,
        Outcome::Unavailable(_)
    ));
    assert!(fake.hits().is_empty());
    let Outcome::Found(set) = lookup(key, true).await else {
        panic!("the relay's own resolver has the content");
    };
    assert_eq!(set.content.payload(), payload.as_slice());
}
