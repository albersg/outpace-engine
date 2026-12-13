//! `PUT /v1/records/{name}` (#667, spec §5.5): what a relay accepts from publishers, and what it
//! refuses. Every key comes from a fixed synthetic seed; the payload is the spec's vector.

use super::*;
use ace_resolve::record::{pointer_value, Pointer};

/// The synthetic name owner's seed.
const SEED: [u8; 32] = [9; 32];
const LABEL: &str = "demo";

fn owner() -> [u8; 32] {
    ace_resolve::bundle::public_key(&SEED)
}

fn key_name() -> Name {
    Name::Key {
        key: owner(),
        label: Some(LABEL.into()),
    }
}

fn path() -> String {
    format!("/v1/records/{}", key_name())
}

/// A record set for the name: `payload` under a pointer with `seq`, expiring at `expires`.
fn signed(seq: u64, expires: u64, payload: &[u8]) -> RecordSet {
    let content = ContentRecord::new(ACESTREAM_TRANSPORT, payload.to_vec());
    let value = pointer_value(content.hash(), ACESTREAM_TRANSPORT, expires, None, None).unwrap();
    let pointer = Pointer::sign(&SEED, Some(LABEL), seq, value).unwrap();
    RecordSet {
        name: key_name(),
        chain: vec![ChainRecord::Pointer(pointer)],
        content,
        claim: Claim::default(),
    }
}

/// The JSON a publisher sends, optionally without `content`.
fn body(set: &RecordSet, with_content: bool) -> String {
    let mut json = set.to_json();
    if !with_content {
        json.as_object_mut().unwrap().remove("content");
    }
    json.to_string()
}

/// A relay at the fixed clock [`NOW`], with a high lookup rate so only the per-key limit
/// applies.
fn put_relay(settings: RelaySettings) -> Arc<Relay> {
    let mut settings = settings;
    settings.rate_per_minute = settings::MAX_RATE;
    Arc::new(Relay::with_clock(
        &settings,
        Arc::new(Resolvers::default().with_clock(|| NOW)),
        None,
        None,
        || NOW,
    ))
}

async fn put(relay: &Arc<Relay>, path: &str, body: String) -> Reply2 {
    call(relay, Method::PUT, path, Some(TOKEN), Some(body)).await
}

#[tokio::test]
async fn a_valid_record_is_kept_and_served_under_its_own_expiry() {
    let relay = put_relay(settings());
    let info = get(&relay, "/v1/info").await;
    assert_eq!(info.body["features"], serde_json::json!(["records-put"]));
    assert_eq!(info.body["namespaces"], serde_json::json!(["key"]));
    // Nothing held yet: not found, and worth asking again at once.
    let resolve = format!("/v1/resolve/{}", key_name());
    let missing = get(&relay, &resolve).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.body["negative_ttl"], 0);

    let expires = NOW + 2 * 24 * 60 * 60;
    let reply = put(
        &relay,
        &path(),
        body(&signed(5, expires, &vector_payload()), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT, "{}", reply.body);
    assert_eq!(header(&reply, "cache-control"), Some("no-store"));

    let found = get(&relay, &resolve).await;
    assert_eq!(found.status, StatusCode::OK, "{}", found.body);
    assert_eq!(found.body["chain"][0]["seq"], 5);
    // The owner's signature is the record's origin, whatever the sender claimed.
    assert_eq!(found.body["provenance"]["origin"], "publisher");
    assert_eq!(found.body["provenance"]["hops"], 0);
    // Fresh for a few minutes; kept until its pointer expires.
    assert_eq!(found.body["ttl"], PUT_FRESH);
    // A client checks it end to end.
    let set = RecordSet::decode(found.body.to_string().as_bytes()).unwrap();
    assert!(verify_set(&key_name(), &set, &TransportRules, NOW).is_ok());
}

#[tokio::test]
async fn content_may_be_omitted_only_when_the_relay_holds_it() {
    let relay = put_relay(settings());
    let payload = vector_payload();
    let expires = NOW + 3600;
    // Unknown content: required.
    let reply = put(&relay, &path(), body(&signed(5, expires, &payload), false)).await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.body["error"]["code"], "content_required");
    let reply = put(&relay, &path(), body(&signed(5, expires, &payload), true)).await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    // A re-signed pointer to the same content: the relay already holds it.
    let reply = put(
        &relay,
        &path(),
        body(&signed(6, expires + 60, &payload), false),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT, "{}", reply.body);
    let found = get(&relay, &format!("/v1/resolve/{}", key_name())).await;
    assert_eq!(found.body["chain"][0]["seq"], 6);
    assert_eq!(
        found.body["content"]["payload"],
        signed(6, expires, &payload).to_json()["content"]["payload"]
    );
    // A pointer to other content, without it: required again.
    let other = b"other content".to_vec();
    let reply = put(&relay, &path(), body(&signed(7, expires, &other), false)).await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.body["error"]["code"], "content_required");
}

#[tokio::test]
async fn a_sequence_number_never_goes_back() {
    let relay = put_relay(settings());
    let payload = vector_payload();
    let expires = NOW + 3600;
    let current = signed(6, expires, &payload);
    assert_eq!(
        put(&relay, &path(), body(&current, true)).await.status,
        StatusCode::NO_CONTENT
    );
    // A lower seq.
    let reply = put(&relay, &path(), body(&signed(5, expires, &payload), true)).await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.body["error"]["code"], "stale_sequence");
    // The same seq with a different value.
    let reply = put(
        &relay,
        &path(),
        body(&signed(6, expires + 1, &payload), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.body["error"]["code"], "stale_sequence");
    // The same record again is a refresh.
    let reply = put(&relay, &path(), body(&current, true)).await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    // The relay still serves seq 6.
    let found = get(&relay, &format!("/v1/resolve/{}", key_name())).await;
    assert_eq!(found.body["chain"][0]["seq"], 6);
    assert_eq!(
        found.body["chain"][0]["v"],
        current.to_json()["chain"][0]["v"]
    );
}

#[tokio::test]
async fn only_self_certifying_names_are_accepted() {
    let relay = put_relay(settings());
    let record = body(&signed(5, NOW + 3600, &vector_payload()), true);
    let hash = ContentHash::of(&vector_payload()).name();
    for name in [content_id(PLACEHOLDER_ID), hash.to_string()] {
        let reply = put(&relay, &format!("/v1/records/{name}"), record.clone()).await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{name}");
        assert_eq!(reply.body["error"]["code"], "not_self_certifying");
    }
    let reply = put(&relay, "/v1/records/key:00", record.clone()).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    assert_eq!(reply.body["error"]["code"], "invalid_name");
    let reply = put(&relay, "/v1/records/x-other:abc", record).await;
    assert_eq!(reply.body["error"]["code"], "unsupported_namespace");
}

#[tokio::test]
async fn publishing_needs_a_token() {
    let relay = put_relay(settings());
    let record = body(&signed(5, NOW + 3600, &vector_payload()), true);
    let missing = call(&relay, Method::PUT, &path(), None, Some(record.clone())).await;
    assert_eq!(missing.status, StatusCode::UNAUTHORIZED);
    assert_eq!(missing.body["error"]["code"], "unauthorized");
    let wrong = call(
        &relay,
        Method::PUT,
        &path(),
        Some(OTHER_TOKEN),
        Some(record),
    )
    .await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);
    // Nothing was kept.
    assert_eq!(relay.cache.len(), 0);
}

#[tokio::test]
async fn bodies_over_the_limit_or_failing_a_check_are_refused() {
    let relay = put_relay(settings());
    let payload = vector_payload();
    // Over 2 MiB: refused before it is decoded.
    let oversize = format!(
        "{{\"name\":\"{}\",\"pad\":\"{}\"}}",
        key_name(),
        "a".repeat(MAX_PUT_BYTES)
    );
    let reply = put(&relay, &path(), oversize).await;
    assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(reply.body["error"]["code"], "too_large");
    // Not a record set, another name, a bad signature, an expired pointer, a content record
    // that is not the one the pointer names.
    let mut forged = signed(5, NOW + 3600, &payload);
    if let ChainRecord::Pointer(pointer) = &mut forged.chain[0] {
        pointer.signature[0] ^= 1;
    }
    let mut other_name = signed(5, NOW + 3600, &payload);
    other_name.name = Name::Key {
        key: owner(),
        label: Some("other".into()),
    };
    let mut swapped = signed(5, NOW + 3600, &payload);
    swapped.content = ContentRecord::new(ACESTREAM_TRANSPORT, b"other content".to_vec());
    for bad in [
        "{}".to_owned(),
        "not json".to_owned(),
        body(&other_name, true),
        body(&forged, true),
        body(&signed(5, NOW - CLOCK_SKEW - 1, &payload), true),
        body(&signed(5, NOW - 1, &payload), true),
        body(&swapped, true),
    ] {
        let reply = put(&relay, &path(), bad.clone()).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{bad:.80}");
        assert_eq!(reply.body["error"]["code"], "invalid_request");
    }
    // The body must be declared JSON.
    let request = axum::http::Request::put(path())
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "text/plain")
        .body(Body::from(body(&signed(5, NOW + 3600, &payload), true)))
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(relay.cache.len(), 0);
}

#[tokio::test]
async fn writes_are_rate_limited_per_key() {
    let relay = put_relay(settings());
    let payload = vector_payload();
    for seq in 0..u64::from(gate::WRITES_PER_KEY) {
        let reply = put(
            &relay,
            &path(),
            body(&signed(seq, NOW + 3600, &payload), true),
        )
        .await;
        assert_eq!(reply.status, StatusCode::NO_CONTENT, "{}", reply.body);
    }
    let reply = put(
        &relay,
        &path(),
        body(&signed(99, NOW + 3600, &payload), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(header(&reply, "retry-after").is_some());
}

#[tokio::test]
async fn without_a_cache_publishing_is_not_implemented() {
    let mut settings = settings();
    settings.cache_entries = 0;
    let relay = put_relay(settings);
    let reply = put(
        &relay,
        &path(),
        body(&signed(5, NOW + 3600, &vector_payload()), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(reply.body["error"]["code"], "not_implemented");
    let info = get(&relay, "/v1/info").await;
    assert_eq!(info.body["features"], serde_json::json!([]));
}

#[cfg(unix)]
#[tokio::test]
async fn a_published_record_survives_a_restart() {
    let dir = std::env::temp_dir().join(format!(
        "outpace-relay-records-{:016x}",
        rand::random::<u64>()
    ));
    let first = Arc::new(Relay::new(&settings(), Arc::default(), None, Some(&dir)));
    let now = crate::key_names::unix_now();
    let reply = put(
        &first,
        &path(),
        body(&signed(now, now + 3600, &vector_payload()), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT, "{}", reply.body);
    first.cache.flush();
    drop(first);
    let second = reopen(&dir, None).await;
    // The kept pointer raised the new process's sequence memory: no source can bring an older
    // one back.
    assert_eq!(second.resolvers.checker().sequence(&key_name()), Some(now));
    let found = get(&second, &format!("/v1/resolve/{}", key_name())).await;
    assert_eq!(found.status, StatusCode::OK, "{}", found.body);
    assert_eq!(found.body["provenance"]["origin"], "publisher");
    drop(second);
    let _ = std::fs::remove_dir_all(&dir);
}

test_clock!(PUBLISHED_NOW);

#[tokio::test]
async fn a_published_record_answers_until_its_pointer_expires_when_nothing_newer_is_found() {
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::default().with_clock(|| NOW)),
        None,
        None,
        || PUBLISHED_NOW.load(Ordering::SeqCst),
    ));
    let expires = NOW + 3600;
    let reply = put(
        &relay,
        &path(),
        body(&signed(5, expires, &vector_payload()), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    let resolve = format!("/v1/resolve/{}", key_name());
    // Past its fresh window the relay asks its sources (none here), then answers with it.
    PUBLISHED_NOW.store(NOW + PUT_FRESH + 10, Ordering::SeqCst);
    let found = get(&relay, &resolve).await;
    assert_eq!(found.status, StatusCode::OK, "{}", found.body);
    assert_eq!(found.body["stale"], false);
    assert_eq!(found.body["ttl"], PUT_FRESH);
    // Answering as the fallback made it fresh again: the next lookup does not wait for the
    // sources.
    let kept = relay.cache.get(&key_name()).unwrap();
    assert_eq!(kept.fetched, NOW + PUT_FRESH + 10);
    assert_eq!(kept.source, PUT_SOURCE);
    // Close to its expiry, the ttl never passes it.
    PUBLISHED_NOW.store(expires - 20, Ordering::SeqCst);
    assert_eq!(get(&relay, &resolve).await.body["ttl"], 20);
    // Once expired, it is gone.
    PUBLISHED_NOW.store(expires, Ordering::SeqCst);
    let gone = get(&relay, &resolve).await;
    assert_eq!(gone.status, StatusCode::NOT_FOUND, "{}", gone.body);
}

test_clock!(SUPERSEDED_PUT_NOW);

#[tokio::test]
async fn a_published_record_never_answers_once_a_newer_pointer_was_accepted() {
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::default().with_clock(|| NOW)),
        None,
        None,
        || SUPERSEDED_PUT_NOW.load(Ordering::SeqCst),
    ));
    let payload = vector_payload();
    let reply = put(
        &relay,
        &path(),
        body(&signed(5, NOW + 3600, &payload), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    // A newer pointer reaches the daemon another way (a client lookup sharing the memory).
    relay
        .resolvers
        .checker()
        .accept(
            &key_name(),
            &signed(6, NOW + 3600, &payload),
            &TransportRules,
            NOW,
            &SourceTrust::default(),
        )
        .unwrap();
    // Past its fresh window, the older published record is not served again.
    SUPERSEDED_PUT_NOW.store(NOW + PUT_FRESH + 10, Ordering::SeqCst);
    let reply = get(&relay, &format!("/v1/resolve/{}", key_name())).await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
}

#[tokio::test]
async fn junk_under_someones_key_never_uses_up_its_write_allowance() {
    let relay = put_relay(settings());
    let payload = vector_payload();
    let mut forged = signed(5, NOW + 3600, &payload);
    if let ChainRecord::Pointer(pointer) = &mut forged.chain[0] {
        pointer.signature[0] ^= 1;
    }
    for _ in 0..gate::WRITES_PER_KEY + 10 {
        let reply = put(&relay, &path(), body(&forged, true)).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    }
    let reply = put(
        &relay,
        &path(),
        body(&signed(5, NOW + 3600, &payload), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT, "{}", reply.body);
}

#[test]
fn a_kept_pointer_is_replaced_only_by_a_newer_one() {
    let payload = vector_payload();
    let entry = |seq: u64, source: u64| {
        cache::Entry::new(
            &signed(seq, NOW + 3600, &payload),
            NOW,
            300,
            Some(NOW + 3600),
            source,
            0,
        )
    };
    // Lower never, higher always.
    assert!(!supersedes(
        &entry(5, DHT_SOURCE),
        &entry(6, DHT_SOURCE),
        NOW
    ));
    assert!(supersedes(
        &entry(7, DHT_SOURCE),
        &entry(6, PUT_SOURCE),
        NOW
    ));
    // The same pointer: a source's copy refreshes a source's copy, but a published record
    // keeps answering.
    assert!(supersedes(
        &entry(6, DHT_SOURCE),
        &entry(6, DHT_SOURCE),
        NOW
    ));
    assert!(!supersedes(
        &entry(6, DHT_SOURCE),
        &entry(6, PUT_SOURCE),
        NOW
    ));
    assert!(supersedes(
        &entry(6, PUT_SOURCE),
        &entry(6, PUT_SOURCE),
        NOW
    ));
    // An expired pointer no longer holds anything back.
    assert!(supersedes(
        &entry(5, DHT_SOURCE),
        &entry(6, PUT_SOURCE),
        NOW + 3600
    ));
}

test_clock!(FRESH_SUPERSEDED_NOW);

#[tokio::test]
async fn a_fresh_record_is_not_served_once_a_newer_pointer_was_accepted() {
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::default().with_clock(|| NOW)),
        None,
        None,
        || FRESH_SUPERSEDED_NOW.load(Ordering::SeqCst),
    ));
    let payload = vector_payload();
    let reply = put(
        &relay,
        &path(),
        body(&signed(5, NOW + 3600, &payload), true),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    let resolve = format!("/v1/resolve/{}", key_name());
    assert_eq!(get(&relay, &resolve).await.body["chain"][0]["seq"], 5);
    // Seq 6 is accepted elsewhere while the seq 5 record is still fresh.
    relay
        .resolvers
        .checker()
        .accept(
            &key_name(),
            &signed(6, NOW + 3600, &payload),
            &TransportRules,
            NOW,
            &SourceTrust::default(),
        )
        .unwrap();
    let reply = get(&relay, &resolve).await;
    assert_ne!(reply.body["chain"][0]["seq"], 5, "{}", reply.body);
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
}

/// Without a cache directory a reload has only the old relay's memory to take a record from.
#[tokio::test]
async fn a_published_record_survives_a_reload_without_a_file() {
    let old = put_relay(settings());
    let record = signed(5, NOW + 3600, &vector_payload());
    let reply = put(&old, &path(), body(&record, true)).await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    let resolve = format!("/v1/resolve/{}", key_name());

    let next = put_relay(settings());
    assert_eq!(get(&next, &resolve).await.status, StatusCode::NOT_FOUND);
    next.adopt_cache(&old);
    assert_eq!(get(&next, &resolve).await.status, StatusCode::OK);

    // Turning the cache off still drops it.
    let mut off = settings();
    off.cache_entries = 0;
    let off = put_relay(off);
    off.adopt_cache(&next);
    assert_ne!(get(&off, &resolve).await.status, StatusCode::OK);
}
