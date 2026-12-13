//! Open resolver client tests against an in-process fake resolver on loopback, using the
//! specification's synthetic vectors (`tests/vectors/open-resolver/`).

use super::*;
use ace_resolve::record::ChainRecord;
use std::collections::BTreeMap;
use std::net::SocketAddr;

pub(crate) const PLACEHOLDER_ID: &str = "0123456789abcdef0123456789abcdef01234567";
pub(crate) const VECTOR_BTIH: &str = "428c4ef147d86acbdcc1950c152190a31b023c49";
const ATTESTED: &str =
    include_str!("../../../../tests/vectors/open-resolver/acestream-attested.json");
const RESOLVER_KEY: &str = "8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394";
/// `now` for the attestation vector (§11).
const NOW: u64 = 1_796_083_200;
const TOKEN: &str = "synthetic-token-0123456789";

/// One request the fake resolver saw.
#[derive(Clone, Debug)]
pub(crate) struct Hit {
    pub(crate) path: String,
    pub(crate) authorization: Option<String>,
    pub(crate) if_none_match: Option<String>,
}

/// What the fake resolver answers.
pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(&'static str, String)>,
    pub(crate) body: Vec<u8>,
    /// Wait this long before answering.
    pub(crate) delay: Duration,
}

impl Reply {
    pub(crate) fn json(status: u16, body: serde_json::Value) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: serde_json::to_vec(&body).unwrap(),
            delay: Duration::ZERO,
        }
    }

    pub(crate) fn header(mut self, name: &'static str, value: &str) -> Self {
        self.headers.push((name, value.to_owned()));
        self
    }
}

type Script = Box<dyn Fn(&Hit) -> Reply + Send + Sync>;

/// An open resolver on 127.0.0.1 that answers every `/v1/resolve/` request with `script` and
/// `/v1/info` with a 404, recording what it saw.
pub(crate) struct Fake {
    pub(crate) addr: SocketAddr,
    hits: Arc<Mutex<Vec<Hit>>>,
}

impl Fake {
    pub(crate) async fn start(script: impl Fn(&Hit) -> Reply + Send + Sync + 'static) -> Self {
        let hits: Arc<Mutex<Vec<Hit>>> = Arc::default();
        let script: Arc<Script> = Arc::new(Box::new(script));
        let seen = Arc::clone(&hits);
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let (seen, script) = (Arc::clone(&seen), Arc::clone(&script));
            let hit = {
                let header = |name: &str| {
                    request
                        .headers()
                        .get(name)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned)
                };
                Hit {
                    path: request.uri().path().to_owned(),
                    authorization: header("authorization"),
                    if_none_match: header("if-none-match"),
                }
            };
            async move {
                let reply = if hit.path.starts_with("/v1/resolve/") {
                    seen.lock().unwrap().push(hit.clone());
                    script(&hit)
                } else {
                    Reply::json(404, serde_json::json!({"error": {"code": "not_found"}}))
                };
                tokio::time::sleep(reply.delay).await;
                let mut response = axum::response::Response::builder().status(reply.status);
                for (name, value) in reply.headers {
                    response = response.header(name, value);
                }
                response
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(reply.body))
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { addr, hits }
    }

    pub(crate) fn hits(&self) -> Vec<Hit> {
        self.hits.lock().unwrap().clone()
    }

    /// Settings naming this resolver, with `options` after its URL and the token in `T`.
    pub(crate) fn settings(&self, options: &str) -> ResolverSettings {
        ResolverSettings::parse(
            Some(&format!("http://{} {options}", self.addr)),
            None,
            &|_| None,
            &|_| Some(TOKEN.to_owned()),
        )
        .unwrap()
    }
}

/// The attested vector record set.
pub(crate) fn attested() -> RecordSet {
    RecordSet::decode(ATTESTED.trim_end().as_bytes()).unwrap()
}

/// The vector's content for `name`, with an empty chain: what a resolver the user trusts
/// answers for a content id, or any resolver for a hash name.
pub(crate) fn bare(name: &str) -> RecordSet {
    RecordSet {
        name: Name::parse(name).unwrap(),
        chain: Vec::new(),
        ..attested()
    }
}

pub(crate) fn found(set: &RecordSet, ttl: u64) -> Reply {
    let mut body = set.to_json();
    body["status"] = "found".into();
    body["ttl"] = ttl.into();
    Reply::json(200, body)
}

pub(crate) fn not_found(name: &str, negative_ttl: u64) -> Reply {
    Reply::json(
        404,
        serde_json::json!({"status": "not_found", "name": name, "negative_ttl": negative_ttl}),
    )
}

fn content_id() -> Name {
    Name::parse(&format!("acestream:{PLACEHOLDER_ID}")).unwrap()
}

async fn resolve(resolvers: &Resolvers, name: &Name) -> Outcome<Answer, Miss> {
    resolvers
        .iter()
        .next()
        .unwrap()
        .resolve(resolvers, name)
        .await
}

fn payload_of(outcome: Outcome<Answer, Miss>) -> Answer {
    match outcome {
        Outcome::Found(answer) => answer,
        Outcome::NotFound { .. } => panic!("expected found, got not found"),
        Outcome::Unavailable(miss) => panic!("expected found, got unavailable: {miss}"),
        Outcome::NotApplicable => panic!("expected found, got not applicable"),
    }
}

fn is_unavailable(outcome: &Outcome<Answer, Miss>) -> bool {
    matches!(outcome, Outcome::Unavailable(_))
}

#[tokio::test]
async fn a_trusted_resolver_answers_content_ids_and_its_answers_are_cached() {
    let name = format!("acestream:{PLACEHOLDER_ID}");
    let answer = bare(&name);
    let fake = Fake::start(move |_| found(&answer, 300).header("etag", "\"v1\"")).await;
    let resolvers = Resolvers::new(&fake.settings("token-env=T"));
    let first = payload_of(resolve(&resolvers, &content_id()).await);
    assert_eq!(first.vouch, Vouch::Source);
    assert_eq!(first.payload, attested().content.payload());
    // Within its ttl the answer is reused without asking again.
    payload_of(resolve(&resolvers, &content_id()).await);
    let hits = fake.hits();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, format!("/v1/resolve/{name}"));
    assert_eq!(
        hits[0].authorization.as_deref(),
        Some(format!("Bearer {TOKEN}").as_str())
    );
}

#[tokio::test]
async fn a_stale_cached_answer_is_revalidated_with_its_etag() {
    let name = format!("acestream:{PLACEHOLDER_ID}");
    let answer = bare(&name);
    let fake = Fake::start(move |hit| match hit.if_none_match.as_deref() {
        Some("\"v1\"") => {
            Reply::json(304, serde_json::json!({})).header("cache-control", "private, max-age=60")
        }
        _ => found(&answer, 1).header("etag", "\"v1\""),
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings(""));
    payload_of(resolve(&resolvers, &content_id()).await);
    // Real time: the fake resolver runs on real sockets.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let revalidated = payload_of(resolve(&resolvers, &content_id()).await);
    assert_eq!(revalidated.vouch, Vouch::Source);
    // The 304's max-age makes it fresh again.
    payload_of(resolve(&resolvers, &content_id()).await);
    let hits = fake.hits();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[1].if_none_match.as_deref(), Some("\"v1\""));
}

#[tokio::test]
async fn a_definitive_not_found_is_remembered_for_its_negative_ttl() {
    let name = format!("acestream:{PLACEHOLDER_ID}");
    let fake = Fake::start(move |_| not_found(&name, 300)).await;
    let resolvers = Resolvers::new(&fake.settings(""));
    for _ in 0..2 {
        let outcome = resolve(&resolvers, &content_id()).await;
        assert!(
            matches!(outcome, Outcome::NotFound { ttl: Some(ttl), .. } if ttl <= Duration::from_secs(300) && ttl > Duration::from_secs(290))
        );
    }
    assert_eq!(fake.hits().len(), 1);
}

#[tokio::test]
async fn an_unavailable_resolver_is_skipped_for_its_retry_after() {
    let fake = Fake::start(|_| {
        Reply::json(503, serde_json::json!({"status": "unavailable"})).header("retry-after", "30")
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings(""));
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
    // Remembered down: the next lookup does not ask it.
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
    assert_eq!(fake.hits().len(), 1);
}

#[tokio::test]
async fn a_retry_after_the_down_window_is_short_and_a_cancelled_one_releases_its_claim() {
    use ace_resolve::down::Remembered;
    use std::sync::atomic::AtomicUsize;
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let fake = Fake::start(move |_| {
        let mut reply = Reply::json(503, serde_json::json!({"status": "unavailable"}));
        if counted.fetch_add(1, Ordering::SeqCst) > 0 {
            // Every later request hangs past the full request deadline.
            reply.delay = Duration::from_secs(30);
        }
        reply
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings(""));
    let resolver = resolvers.iter().next().unwrap();
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
    // The window passes: the retry gets the short deadline, not the full one.
    resolver
        .down
        .age_for_test(resolver.down.backoff_for_test().unwrap());
    let began = std::time::Instant::now();
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
    let elapsed = began.elapsed();
    assert!(
        elapsed >= RETRY_DEADLINE && elapsed < REQUEST_DEADLINE,
        "{elapsed:?}"
    );
    // A retry cancelled mid-flight (another source won) releases its claim at once.
    resolver
        .down
        .age_for_test(resolver.down.backoff_for_test().unwrap());
    let cancelled = tokio::time::timeout(
        Duration::from_millis(200),
        resolve(&resolvers, &content_id()),
    )
    .await;
    assert!(cancelled.is_err());
    assert_eq!(resolver.down.remembered(), Remembered::RetryDue);
}

#[tokio::test]
async fn an_unreachable_resolver_is_unavailable() {
    // A port nothing listens on.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let settings = ResolverSettings::parse(
        Some(&format!("http://127.0.0.1:{port}")),
        None,
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let resolvers = Resolvers::new(&settings);
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
}

#[tokio::test]
async fn a_bad_token_is_unavailable_not_not_found() {
    let fake = Fake::start(|hit| {
        if hit.authorization.as_deref() == Some("Bearer the-right-token-0123") {
            not_found(&format!("acestream:{PLACEHOLDER_ID}"), 60)
        } else {
            Reply::json(401, serde_json::json!({"error": {"code": "unauthorized"}}))
                .header("www-authenticate", "Bearer error=\"invalid_token\"")
        }
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings("token-env=T"));
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
}

#[tokio::test]
async fn oversized_and_malformed_replies_are_unavailable() {
    let huge = Fake::start(|_| Reply {
        status: 200,
        headers: Vec::new(),
        body: vec![b' '; api::MAX_RESPONSE_BYTES + 1],
        delay: Duration::ZERO,
    })
    .await;
    let resolvers = Resolvers::new(&huge.settings(""));
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
    let proxy_404 = Fake::start(|_| Reply {
        status: 404,
        headers: Vec::new(),
        body: b"<html>not here</html>".to_vec(),
        delay: Duration::ZERO,
    })
    .await;
    let resolvers = Resolvers::new(&proxy_404.settings(""));
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
}

#[tokio::test]
async fn answers_that_fail_their_checks_are_rejected() {
    let name = format!("acestream:{PLACEHOLDER_ID}");
    // A content record whose payload does not match its hash.
    let mut bad_hash = bare(&name);
    let mut payload = bad_hash.content.payload().to_vec();
    payload[40] ^= 1;
    bad_hash.content = ace_resolve::record::ContentRecord::from_parts(
        *bad_hash.content.hash(),
        ACESTREAM_TRANSPORT,
        payload,
    );
    // A live descriptor whose source key does not parse (spec §11.2 negative vector shape).
    let junk_key = RecordSet {
        content: ace_resolve::record::ContentRecord::new(ACESTREAM_TRANSPORT, junk_key_transport()),
        ..bare(&name)
    };
    // An attestation whose signature was tampered with.
    let mut bad_signature = attested();
    let ChainRecord::Attestation(attestation) = &mut bad_signature.chain[0] else {
        unreachable!()
    };
    attestation.signature[5] ^= 1;
    // An answer for another name.
    let other = bare("acestream:1111111111111111111111111111111111111111");
    for set in [bad_hash, junk_key, bad_signature, other] {
        let fake = Fake::start(move |_| found(&set, 300)).await;
        let resolvers = Resolvers::new(&fake.settings("")).with_clock(|| NOW);
        assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
    }
}

/// A wrapped live transport shaped like the vector but whose `pubkey` is junk.
pub(crate) fn junk_key_transport() -> Vec<u8> {
    use ace_wire::bencode::Bencode;
    let entries: BTreeMap<Vec<u8>, Bencode> = [
        ("authmethod", Bencode::Bytes(b"RSA".to_vec())),
        ("bitrate", Bencode::Int(1_000_000)),
        ("chunk_length", Bencode::Int(16_384)),
        ("name", Bencode::Bytes(b"Synthetic".to_vec())),
        ("piece_length", Bencode::Int(65_536)),
        ("pubkey", Bencode::Bytes(b"synthetic-key".to_vec())),
    ]
    .into_iter()
    .map(|(key, value)| (key.as_bytes().to_vec(), value))
    .collect();
    ace_wire::transport::encode_transport(&Bencode::Dict(entries))
}

#[tokio::test]
async fn attestations_expire_after_the_skew_window() {
    let answer = attested();
    // Inside the skew window: accepted, but with ttl 0, so never cached.
    let fake = Fake::start(move |_| found(&answer, 300)).await;
    let resolvers = Resolvers::new(&fake.settings("")).with_clock(|| 1_796_169_601);
    payload_of(resolve(&resolvers, &content_id()).await);
    payload_of(resolve(&resolvers, &content_id()).await);
    assert_eq!(fake.hits().len(), 2, "a skew-window answer is not stored");
    // Past it: rejected.
    let resolvers = Resolvers::new(&fake.settings("")).with_clock(|| 1_796_169_901);
    assert!(is_unavailable(&resolve(&resolvers, &content_id()).await));
}

#[tokio::test]
async fn an_untrusted_resolver_needs_a_trusted_attestation() {
    let answer = attested();
    let fake = Fake::start(move |_| found(&answer, 300)).await;
    // Not trusted for content ids, and no trusted attester: no voucher.
    let untrusted = Resolvers::new(&fake.settings("trust=none")).with_clock(|| NOW);
    assert!(is_unavailable(&resolve(&untrusted, &content_id()).await));
    let resolver = untrusted.iter().next().unwrap();
    assert_eq!(resolver.trust(Namespace::AceStream), Trust::Untrusted);
    // So the chain never asks it for content ids (spec §9), only infohashes.
    assert!(!resolver.serves(Namespace::AceStream));
    assert!(resolver.serves(Namespace::Btih));
    // With the resolver's key trusted client-wide, its attestation vouches.
    let settings = ResolverSettings::parse(
        Some(&format!("http://{} trust=none", fake.addr)),
        Some(RESOLVER_KEY),
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let attested = Resolvers::new(&settings).with_clock(|| NOW);
    assert!(attested.iter().next().unwrap().serves(Namespace::AceStream));
    let answer = payload_of(resolve(&attested, &content_id()).await);
    assert!(answer.vouch.is_attested());
    // A trusted resolver pinned to another key rejects the answer.
    let other = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
    let pinned = Resolvers::new(&fake.settings(&format!("attesters={other}"))).with_clock(|| NOW);
    assert!(is_unavailable(&resolve(&pinned, &content_id()).await));
    // Unless a client-wide key vouches: attester trust applies to any source (spec §7.2).
    let settings = ResolverSettings::parse(
        Some(&format!("http://{} attesters={other}", fake.addr)),
        Some(RESOLVER_KEY),
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let both = Resolvers::new(&settings).with_clock(|| NOW);
    assert!(payload_of(resolve(&both, &content_id()).await)
        .vouch
        .is_attested());
}

#[tokio::test]
async fn infohashes_are_checked_against_the_payload() {
    let name = format!("btih:{VECTOR_BTIH}");
    let answer = bare(&name);
    let fake = Fake::start(move |_| found(&answer, 300)).await;
    let resolvers = Resolvers::new(&fake.settings("trust=none"));
    let btih = Name::parse(&name).unwrap();
    // Self-checking: answered even by a resolver not trusted for content ids.
    assert_eq!(
        payload_of(resolve(&resolvers, &btih).await).vouch,
        Vouch::SelfChecked
    );
    // The same payload does not answer another infohash.
    let wrong = format!("btih:{}", "2".repeat(40));
    let lie = bare(&wrong);
    let fake = Fake::start(move |_| found(&lie, 300)).await;
    let resolvers = Resolvers::new(&fake.settings(""));
    assert!(is_unavailable(
        &resolve(&resolvers, &Name::parse(&wrong).unwrap()).await
    ));
}

#[tokio::test]
async fn unsupported_namespaces_do_not_apply() {
    let fake = Fake::start(|_| {
        Reply::json(
            400,
            serde_json::json!({"error": {"code": "unsupported_namespace", "message": "no"}}),
        )
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings(""));
    assert!(matches!(
        resolve(&resolvers, &content_id()).await,
        Outcome::NotApplicable
    ));
}

#[test]
fn the_payload_rules_follow_the_vectors() {
    let payload = attested().content.payload().to_vec();
    assert!(TransportRules.accepts(ACESTREAM_TRANSPORT, &payload));
    assert!(!TransportRules.accepts("application/octet-stream", &payload));
    assert_eq!(
        TransportRules
            .btih(ACESTREAM_TRANSPORT, &payload)
            .map(hex::encode),
        Some(VECTOR_BTIH.to_owned())
    );
    assert_eq!(
        TransportRules
            .locator(ACESTREAM_TRANSPORT, &payload)
            .map(hex::encode)
            .as_deref(),
        Some("87c82ff192d0bc8f82be57a91ad4765562cbd6fb")
    );
    assert!(!TransportRules.accepts(ACESTREAM_TRANSPORT, &junk_key_transport()));
}

#[test]
fn settings_parse_and_reject_unsafe_entries() {
    let files = |path: &str| (path == "/run/token").then(|| format!("{TOKEN}\n"));
    let envs = |name: &str| (name == "T").then(|| TOKEN.to_owned());
    let parse = |raw: &str| ResolverSettings::parse(Some(raw), None, &files, &envs);
    let settings = parse(
        "https://resolver.example.invalid/base token-file=/run/token, http://127.0.0.1:8080 trust=none, http://[::1]:9 token-env=T, http://localhost",
    )
    .unwrap();
    assert_eq!(settings.resolvers.len(), 4);
    assert_eq!(
        settings.resolvers[0].base,
        "https://resolver.example.invalid/base/"
    );
    assert_eq!(
        settings.resolvers[0].token,
        Some(Secret(TOKEN.into())),
        "the file's trailing newline is dropped"
    );
    assert!(!settings.resolvers[1].trust.vouches);
    assert!(settings.resolvers[2].loopback && settings.resolvers[2].plain_http);
    assert!(!settings.resolvers[0].loopback && !settings.resolvers[0].plain_http);
    // Loopback follows the host, not the scheme: https://localhost is never proxied either.
    for raw in [
        "https://localhost:8443",
        "https://127.0.0.1",
        "https://[::1]:9/base",
    ] {
        let resolver = &parse(raw).unwrap().resolvers[0];
        assert!(resolver.loopback && !resolver.plain_http, "{raw}");
    }
    assert!(
        !format!("{settings:?}").contains(TOKEN),
        "Debug never shows a token"
    );
    for (raw, reason) in [
        ("http://192.0.2.1", "plain http:// is allowed only to a loopback"),
        ("http://resolver.example.invalid", "plain http:// is allowed only"),
        ("ftp://resolver.example.invalid", "expected an https:// URL"),
        ("https://user@resolver.example.invalid", "invalid URL"),
        ("https://resolver.example.invalid/?a=1", "query"),
        ("https://resolver.example.invalid token-env=MISSING", "token-env is not set"),
        ("https://resolver.example.invalid token-file=/nope", "cannot read"),
        ("https://resolver.example.invalid bogus=1", "unknown option"),
        ("https://resolver.example.invalid trust=all", "trust is acestream or none"),
        ("https://resolver.example.invalid attesters=00", "attesters are 64-hex"),
        (
            "https://resolver.example.invalid trust=none attesters=8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394",
            "drop trust=none",
        ),
        ("https://a.example.invalid, https://a.example.invalid", "listed twice"),
        ("https://a.example.invalid,", "empty entry"),
    ] {
        let error = parse(raw).unwrap_err();
        assert!(error.contains(reason), "{raw}: {error}");
        assert!(!error.contains(TOKEN));
    }
    let short = ResolverSettings::parse(
        Some("https://a.example.invalid token-env=T"),
        None,
        &files,
        &|_| Some("short".to_owned()),
    )
    .unwrap_err();
    assert!(short.contains("bearer-token"), "{short}");
    let many = (0..=MAX_RESOLVERS)
        .map(|index| format!("https://r{index}.example.invalid"))
        .collect::<Vec<_>>()
        .join(",");
    assert!(parse(&many).unwrap_err().contains("more than"));
    // Attesters need valid keys; that they need a source is checked once the imported
    // bundles are known (`with_imported`).
    assert!(ResolverSettings::parse(None, Some(RESOLVER_KEY), &files, &envs).is_ok());
    assert!(ResolverSettings::parse(
        Some("https://a.example.invalid"),
        Some("not-a-key"),
        &files,
        &envs
    )
    .is_err());
    let with_key = ResolverSettings::parse(
        Some("https://a.example.invalid"),
        Some(&RESOLVER_KEY.to_uppercase()),
        &files,
        &envs,
    )
    .unwrap();
    assert_eq!(with_key.attesters.len(), 1);
    assert_eq!(
        ResolverSettings::parse(None, None, &files, &envs),
        Ok(Default::default())
    );
}

#[tokio::test]
async fn a_relay_loop_refusal_is_never_remembered_as_down() {
    let fake = Fake::start(|_| {
        Reply::json(
            508,
            serde_json::json!({"error": {"code": "hop_limit", "message": "too many relays"}}),
        )
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings(""));
    for _ in 0..2 {
        let outcome = resolve(&resolvers, &content_id()).await;
        assert!(matches!(outcome, Outcome::Unavailable(miss) if miss == LOOP_MISS));
    }
    // Each lookup asked again: the refusal was about that lookup, not an outage.
    assert_eq!(fake.hits().len(), 2);
    assert!(!resolvers.iter().next().unwrap().down.is_remembered());
}

#[tokio::test]
async fn a_per_lookup_refusal_keeps_the_answer_to_revalidate() {
    use std::sync::atomic::AtomicUsize;
    let name = format!("acestream:{PLACEHOLDER_ID}");
    let answer = bare(&name);
    let step = Arc::new(AtomicUsize::new(0));
    let state = Arc::clone(&step);
    let fake = Fake::start(move |hit| match state.load(Ordering::SeqCst) {
        0 => found(&answer, 1).header("etag", "\"v1\""),
        1 => Reply::json(
            504,
            serde_json::json!({"status": "unavailable", "reason": "upstream_unavailable"}),
        ),
        _ if hit.if_none_match.as_deref() == Some("\"v1\"") => {
            Reply::json(304, serde_json::json!({})).header("cache-control", "private, max-age=60")
        }
        _ => Reply::json(500, serde_json::json!({})),
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings(""));
    payload_of(resolve(&resolvers, &content_id()).await);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    step.store(1, Ordering::SeqCst);
    let outcome = resolve(&resolvers, &content_id()).await;
    assert!(matches!(outcome, Outcome::Unavailable(miss) if miss == UPSTREAM_MISS));
    assert!(!resolvers.iter().next().unwrap().down.is_remembered());
    // The expired answer was kept: the next lookup revalidates it.
    step.store(2, Ordering::SeqCst);
    payload_of(resolve(&resolvers, &content_id()).await);
    assert_eq!(fake.hits()[2].if_none_match.as_deref(), Some("\"v1\""));
}

#[tokio::test]
async fn recovery_never_replaces_a_newer_cached_answer() {
    let fake = Fake::start(|_| Reply::json(503, serde_json::json!({}))).await;
    let resolvers = Resolvers::new(&fake.settings(""));
    let resolver = resolvers.iter().next().unwrap();
    let name = content_id();
    // Another lookup kept a fresh answer while this one, holding an older one, failed.
    resolver.cache.lock().unwrap().put(
        name.clone(),
        Cached::Found {
            set: Box::new(bare(&name.to_string())),
            etag: Some("\"newer\"".to_owned()),
            fresh_until: Instant::now() + Duration::from_secs(300),
            ttl: Duration::from_secs(300),
            stale_window: None,
        },
    );
    resolver.keep_for_revalidation(
        &name,
        Some((
            Box::new(bare(&name.to_string())),
            "\"older\"".to_owned(),
            Duration::from_secs(60),
            None,
        )),
    );
    let kept = resolver.cache.lock().unwrap().take(&name);
    assert!(matches!(kept, Some(Cached::Found { etag: Some(etag), .. }) if etag == "\"newer\""));
}

#[tokio::test]
async fn a_lookup_dropped_midway_puts_its_expired_answer_back() {
    let name = format!("acestream:{PLACEHOLDER_ID}");
    let answer = bare(&name);
    let slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let state = Arc::clone(&slow);
    let fake = Fake::start(move |_| {
        let mut reply = found(&answer, 1).header("etag", "\"v1\"");
        if state.load(Ordering::SeqCst) {
            reply.delay = Duration::from_secs(5);
        }
        reply
    })
    .await;
    let resolvers = Resolvers::new(&fake.settings(""));
    payload_of(resolve(&resolvers, &content_id()).await);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    slow.store(true, Ordering::SeqCst);
    // A relay's deadline drops the lookup while it waits on the resolver.
    let dropped = tokio::time::timeout(
        Duration::from_millis(200),
        resolve(&resolvers, &content_id()),
    )
    .await;
    assert!(dropped.is_err());
    let resolver = resolvers.iter().next().unwrap();
    let kept = resolver.cache.lock().unwrap().take(&content_id());
    assert!(matches!(kept, Some(Cached::Found { etag: Some(etag), .. }) if etag == "\"v1\""));
}

#[test]
fn secret_files_are_regular_bounded_and_never_block() {
    let dir = crate::test_dir::TestDir::new("secret-file");
    let token = dir.join("token");
    std::fs::write(&token, "abcdefghijklmnop\n").unwrap();
    assert_eq!(
        read_secret_file(&token, TOKEN_FILE_LIMIT).as_deref(),
        Some("abcdefghijklmnop\n")
    );
    // At the limit it is read; over it, refused rather than cut.
    let longest = "a".repeat(TOKEN_FILE_LIMIT as usize);
    std::fs::write(&token, &longest).unwrap();
    assert_eq!(read_secret_file(&token, TOKEN_FILE_LIMIT), Some(longest));
    std::fs::write(&token, "a".repeat(TOKEN_FILE_LIMIT as usize + 1)).unwrap();
    assert!(read_secret_file(&token, TOKEN_FILE_LIMIT).is_none());
    assert!(read_secret_file(&dir, TOKEN_FILE_LIMIT).is_none());
    #[cfg(unix)]
    {
        // A FIFO with no writer would block a plain open forever.
        let fifo = dir.join("fifo");
        let name = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        assert!(read_secret_file(&fifo, TOKEN_FILE_LIMIT).is_none());
    }
}

#[test]
fn replaced_resolvers_keep_the_sequence_memory() {
    let key_demo = |text: &str| RecordSet::decode(text.trim_end().as_bytes()).unwrap();
    let seq7 = key_demo(include_str!(
        "../../../../tests/vectors/open-resolver/key-demo.json"
    ));
    let seq6 = key_demo(include_str!(
        "../../../../tests/vectors/open-resolver/key-demo-seq6.json"
    ));
    let first = Resolvers::new(&ResolverSettings::default()).with_clock(|| NOW);
    let accept = |resolvers: &Resolvers, set: &RecordSet| {
        resolvers.checker().accept(
            &set.name,
            set,
            &TransportRules,
            resolvers.now(),
            &SourceTrust::default(),
        )
    };
    accept(&first, &seq7).unwrap();
    let settings = ResolverSettings::parse(None, Some(RESOLVER_KEY), &|_| None, &|_| None).unwrap();
    let second = Resolvers::replacing(&settings, &first);
    assert_eq!(second.attesters(), settings.attesters.as_slice());
    assert_eq!(second.now(), NOW, "the clock carries over");
    assert_eq!(second.checker().sequence(&seq7.name), Some(7));
    assert_eq!(accept(&second, &seq6), Err(Refused::Replay));
    // The startup resolvers (the relay's) see what the replacement accepted.
    let seq8 = key_demo(include_str!(
        "../../../../tests/vectors/open-resolver/key-demo-seq8.json"
    ));
    accept(&second, &seq8).unwrap();
    assert_eq!(first.checker().sequence(&seq7.name), Some(8));
}
