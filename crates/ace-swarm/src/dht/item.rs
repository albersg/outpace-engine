//! BEP-44 items in the mainline DHT: signed mutable items and hash-addressed immutable
//! items, fetched with `get` and stored with `put`.
//!
//! The item layer is generic BEP-44: `v` is opaque bencoded bytes. What a `key:` pointer
//! puts inside `v` (the open resolver spec, §3.4) is decoded and checked by the record
//! codec, not here.
//!
//! Every item a node returns is checked before it is used: its size, that `v` is canonical
//! bencoding nested no deeper than a KRPC message can carry, its signature over the
//! exact BEP-44 signing input (strict ed25519, rejecting small-order keys and non-canonical
//! signatures), and that it belongs to the requested target. A mutable item is only taken
//! over a held one when its `seq` is higher.
//!
//! Outpace is a lookup client, not a routing-table node: it never answers DHT queries, so it
//! never stores items for other nodes. Lookups reuse the `get_peers` walk and its bounds:
//! at most [`super::MAX_ACTIVE`] queries in flight, [`super::MAX_QUERIES`] lookup queries
//! plus one recovery round per walk, a 64-node frontier, and the caller's time budget. A
//! `get` additionally stops after [`GET_ENOUGH_REPLIES`] verified items at the highest
//! `seq` seen (or the first immutable one), and a `put` writes to at most [`PUT_FANOUT`] nodes and waits at most
//! [`PUT_ACK_WAIT`] after the walk for their answers. No background task is started.

use super::{
    dht_query_walk_with_bootstraps, distance, session_node_id, GetPeersResponse, LookupQuery,
    NodeCache, WalkStep, BOOTSTRAP, CLIENT_VERSION,
};
use crate::resolver::Resolver;
use ace_wire::bencode::Bencode;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, SocketAddrV4};
use std::time::Duration;
use tokio::net::UdpSocket;

/// BEP-44's limit on the bencoded value `v`.
pub const MAX_VALUE_LEN: usize = 1000;
/// BEP-44's limit on a mutable item's `salt`.
pub const MAX_SALT_LEN: usize = 64;
/// A `get` for a mutable item stops once this many nodes returned a verified item at the
/// highest `seq` seen: enough to see past a few stale nodes, without walking the whole neighbourhood every time.
pub const GET_ENOUGH_REPLIES: usize = 4;
/// How many of the closest token-holding nodes a `put` writes to (the BEP-5 bucket size).
pub const PUT_FANOUT: usize = 8;
/// How long a `put` waits after the walk for the written nodes to answer.
pub const PUT_ACK_WAIT: Duration = Duration::from_secs(3);
/// Candidates a `put` walk keeps for [`PUT_FANOUT`]: the closest token holders seen so far.
const PUT_CANDIDATES: usize = 2 * PUT_FANOUT;

/// Why an item, or an item operation, was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ItemError {
    /// `v` is larger than [`MAX_VALUE_LEN`].
    ValueTooLarge,
    /// `v` is not exactly one canonically bencoded value, or nests too deeply to send.
    ValueNotBencode,
    /// `salt` is longer than [`MAX_SALT_LEN`].
    SaltTooLarge,
    /// `seq` is negative.
    NegativeSeq,
    /// A field is missing or has the wrong length.
    Malformed,
    /// The public key is not a valid ed25519 point, or is of small order.
    BadKey,
    /// The signature does not verify under the key.
    BadSignature,
    /// The item is not the one requested (another key, salt or hash).
    WrongTarget,
    /// The DHT already holds this item with a higher `seq`.
    StaleSeq { held: i64 },
    /// The DHT already holds a different value under the same `seq`.
    SeqConflict,
}

impl std::fmt::Display for ItemError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ItemError::ValueTooLarge => write!(f, "value larger than {MAX_VALUE_LEN} bytes"),
            ItemError::ValueNotBencode => {
                f.write_str("value is not one canonical bencoded value of sendable depth")
            }
            ItemError::SaltTooLarge => write!(f, "salt longer than {MAX_SALT_LEN} bytes"),
            ItemError::NegativeSeq => f.write_str("negative sequence number"),
            ItemError::Malformed => f.write_str("malformed item"),
            ItemError::BadKey => f.write_str("invalid ed25519 public key"),
            ItemError::BadSignature => f.write_str("signature does not verify"),
            ItemError::WrongTarget => f.write_str("item does not match the requested target"),
            ItemError::StaleSeq { held } => {
                write!(f, "the DHT already holds sequence number {held}")
            }
            ItemError::SeqConflict => f.write_str("a different value holds this sequence number"),
        }
    }
}

impl std::error::Error for ItemError {}

/// SHA-1 of `bytes`.
fn sha1(parts: &[&[u8]]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

/// The DHT target of a mutable item: `SHA-1(public key || salt)`.
pub fn mutable_target(key: &[u8; 32], salt: &[u8]) -> [u8; 20] {
    sha1(&[key, salt])
}

/// The DHT target of an immutable item: SHA-1 of its bencoded value.
pub fn immutable_target(value: &[u8]) -> [u8; 20] {
    sha1(&[value])
}

/// The exact bytes a mutable item's signature covers:
/// `[4:salt<len>:<salt>]3:seqi<seq>e1:v<v>`, the salt part only when the salt is not empty.
pub fn signing_input(salt: &[u8], seq: i64, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(salt.len() + value.len() + 40);
    if !salt.is_empty() {
        out.extend_from_slice(b"4:salt");
        out.extend_from_slice(salt.len().to_string().as_bytes());
        out.push(b':');
        out.extend_from_slice(salt);
    }
    out.extend_from_slice(b"3:seqi");
    out.extend_from_slice(seq.to_string().as_bytes());
    out.extend_from_slice(b"e1:v");
    out.extend_from_slice(value);
    out
}

/// How deeply `v`'s own lists and dicts may nest. `v` travels inside two dicts (the KRPC
/// message and its `a` or `r`), and the bencode parser refuses a container at depth 32 or
/// more, so a value nested more than 30 deep could be signed here but never sent or read.
pub const MAX_VALUE_DEPTH: usize = 30;

/// `v` must be one canonically bencoded value (sorted, unique dict keys; no leading zeros)
/// of at most [`MAX_VALUE_LEN`] bytes, nested at most [`MAX_VALUE_DEPTH`] deep. The value is
/// never rewritten, since the signature covers its exact bytes: a non-canonical one is
/// refused, whether it is about to be signed or arrived from a node.
fn check_value(value: &[u8]) -> Result<(), ItemError> {
    if value.len() > MAX_VALUE_LEN {
        return Err(ItemError::ValueTooLarge);
    }
    let parsed = Bencode::parse(value).map_err(|_| ItemError::ValueNotBencode)?;
    if container_depth(&parsed) > MAX_VALUE_DEPTH || parsed.encode() != value {
        return Err(ItemError::ValueNotBencode);
    }
    Ok(())
}

/// How many lists and dicts nest in `value`, counting `value` itself.
fn container_depth(value: &Bencode) -> usize {
    match value {
        Bencode::List(items) => 1 + items.iter().map(container_depth).max().unwrap_or(0),
        Bencode::Dict(entries) => 1 + entries.values().map(container_depth).max().unwrap_or(0),
        _ => 0,
    }
}

/// A signed BEP-44 mutable item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutableItem {
    /// The ed25519 public key that owns the item.
    pub key: [u8; 32],
    /// The salt; empty for none.
    pub salt: Vec<u8>,
    /// The sequence number.
    pub seq: i64,
    /// The bencoded value, exactly as signed.
    pub value: Vec<u8>,
    /// The ed25519 signature over [`signing_input`].
    pub sig: [u8; 64],
}

/// How a candidate mutable item compares with the one already held for the same target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replacement {
    /// Higher `seq`: the candidate replaces the held item.
    Newer,
    /// The same `seq` and value: nothing changes.
    Same,
    /// Lower `seq`: the candidate is rejected.
    Older,
    /// The same `seq` with a different value: the held item is kept. Only the key owner can
    /// sign both, so this is evidence of key misuse.
    Conflict,
}

impl MutableItem {
    /// Sign `value` under the ed25519 key whose 32-byte secret seed is `seed`.
    pub fn sign(seed: &[u8; 32], salt: &[u8], seq: i64, value: &[u8]) -> Result<Self, ItemError> {
        if salt.len() > MAX_SALT_LEN {
            return Err(ItemError::SaltTooLarge);
        }
        if seq < 0 {
            return Err(ItemError::NegativeSeq);
        }
        check_value(value)?;
        let signing = SigningKey::from_bytes(seed);
        let sig = signing.sign(&signing_input(salt, seq, value)).to_bytes();
        Ok(Self {
            key: signing.verifying_key().to_bytes(),
            salt: salt.to_vec(),
            seq,
            value: value.to_vec(),
            sig,
        })
    }

    /// The DHT target this item is stored under.
    pub fn target(&self) -> [u8; 20] {
        mutable_target(&self.key, &self.salt)
    }

    /// Check the item on its own: sizes, `seq`, and a strict ed25519 signature.
    pub fn verify(&self) -> Result<(), ItemError> {
        if self.salt.len() > MAX_SALT_LEN {
            return Err(ItemError::SaltTooLarge);
        }
        if self.seq < 0 {
            return Err(ItemError::NegativeSeq);
        }
        check_value(&self.value)?;
        let key = VerifyingKey::from_bytes(&self.key).map_err(|_| ItemError::BadKey)?;
        if key.is_weak() {
            return Err(ItemError::BadKey);
        }
        key.verify_strict(
            &signing_input(&self.salt, self.seq, &self.value),
            &Signature::from_bytes(&self.sig),
        )
        .map_err(|_| ItemError::BadSignature)
    }

    /// Check a node's reply to a `get` for `key` and `salt`: the fields are well formed, the
    /// key is the one asked for (so the item is the requested target), and it verifies.
    pub fn from_reply(reply: &ItemReply, key: &[u8; 32], salt: &[u8]) -> Result<Self, ItemError> {
        let reply_key: [u8; 32] = reply
            .k
            .as_deref()
            .and_then(|k| k.try_into().ok())
            .ok_or(ItemError::Malformed)?;
        let sig: [u8; 64] = reply
            .sig
            .as_deref()
            .and_then(|s| s.try_into().ok())
            .ok_or(ItemError::Malformed)?;
        let seq = reply.seq.ok_or(ItemError::Malformed)?;
        if reply_key != *key {
            return Err(ItemError::WrongTarget);
        }
        let item = Self {
            key: reply_key,
            salt: salt.to_vec(),
            seq,
            value: reply.v.clone(),
            sig,
        };
        item.verify()?;
        Ok(item)
    }

    /// Compare this candidate with `held`, the item already accepted for the same target.
    pub fn replaces(&self, held: &MutableItem) -> Replacement {
        match self.seq.cmp(&held.seq) {
            std::cmp::Ordering::Greater => Replacement::Newer,
            std::cmp::Ordering::Less => Replacement::Older,
            std::cmp::Ordering::Equal if self.value == held.value => Replacement::Same,
            std::cmp::Ordering::Equal => Replacement::Conflict,
        }
    }
}

/// The item fields of one `get` reply, unverified. `v` keeps the exact bytes the node sent,
/// since the signature and the immutable hash cover those bytes, not a re-encoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemReply {
    pub v: Vec<u8>,
    pub k: Option<Vec<u8>>,
    pub seq: Option<i64>,
    pub sig: Option<Vec<u8>>,
}

impl ItemReply {
    /// Extract the item from a response `buf` whose parsed `r` dict holds a `v`.
    pub(super) fn from_response(buf: &[u8], r: &Bencode) -> Option<Self> {
        let raw_r = dict_value_span(buf, b"r")?;
        // At most one receive buffer (2 KiB); an oversized `v` is kept so the checks reject it.
        let v = dict_value_span(raw_r, b"v")?;
        Some(Self {
            v: v.to_vec(),
            k: r.get(b"k").and_then(Bencode::as_bytes).map(<[u8]>::to_vec),
            seq: r.get(b"seq").and_then(Bencode::as_int),
            sig: r
                .get(b"sig")
                .and_then(Bencode::as_bytes)
                .map(<[u8]>::to_vec),
        })
    }
}

/// The raw bytes of `key`'s value in the bencoded dict `buf`, the last one if it repeats
/// (as the parsed tree keeps). `None` if `buf` is not a dict or lacks the key.
pub(crate) fn dict_value_span<'a>(buf: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    if buf.first() != Some(&b'd') {
        return None;
    }
    let mut pos = 1;
    let mut found = None;
    while *buf.get(pos)? != b'e' {
        let (k, n) = Bencode::parse_prefix(&buf[pos..]).ok()?;
        pos += n;
        let (_, m) = Bencode::parse_prefix(&buf[pos..]).ok()?;
        if k.as_bytes() == Some(key) {
            found = Some(&buf[pos..pos + m]);
        }
        pos += m;
    }
    found
}

/// Bencode a KRPC query whose `a` dict ends with the raw value `v` (BEP-44 `put`). `v` must
/// go on the wire byte for byte as signed, so it is spliced in rather than re-encoded; it
/// sorts after every other `a` key.
fn build_query(
    method: &[u8],
    mut a: BTreeMap<Vec<u8>, Bencode>,
    v: Option<&[u8]>,
    txid: &[u8],
) -> Vec<u8> {
    a.insert(b"id".to_vec(), Bencode::Bytes(session_node_id().to_vec()));
    let mut a_bytes = Bencode::Dict(a).encode();
    if let Some(v) = v {
        a_bytes.pop();
        a_bytes.extend_from_slice(b"1:v");
        a_bytes.extend_from_slice(v);
        a_bytes.push(b'e');
    }
    let mut out = Vec::with_capacity(a_bytes.len() + 64);
    out.extend_from_slice(b"d1:a");
    out.extend_from_slice(&a_bytes);
    let mut rest: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    rest.insert(b"q".to_vec(), Bencode::Bytes(method.to_vec()));
    rest.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    rest.insert(b"v".to_vec(), Bencode::Bytes(CLIENT_VERSION.to_vec()));
    rest.insert(b"y".to_vec(), Bencode::Bytes(b"q".to_vec()));
    let rest = Bencode::Dict(rest).encode();
    // `a` sorts before `q`, `t`, `v` and `y`: drop the second dict's opening `d`.
    out.extend_from_slice(&rest[1..]);
    out
}

/// Build a BEP-44 `get` query for `target`. With `seq`, nodes omit an item that is not newer.
pub fn build_get(node_id: &[u8; 20], target: &[u8; 20], seq: Option<i64>, txid: &[u8]) -> Vec<u8> {
    let mut a: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    a.insert(b"id".to_vec(), Bencode::Bytes(node_id.to_vec()));
    if let Some(seq) = seq {
        a.insert(b"seq".to_vec(), Bencode::Int(seq));
    }
    a.insert(b"target".to_vec(), Bencode::Bytes(target.to_vec()));
    let mut d: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    d.insert(b"a".to_vec(), Bencode::Dict(a));
    d.insert(b"q".to_vec(), Bencode::Bytes(b"get".to_vec()));
    d.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    d.insert(b"v".to_vec(), Bencode::Bytes(CLIENT_VERSION.to_vec()));
    d.insert(b"y".to_vec(), Bencode::Bytes(b"q".to_vec()));
    Bencode::Dict(d).encode()
}

/// Build a BEP-44 `put` for a mutable item, echoing a node's write `token`. With `cas`, a
/// node already holding the item only overwrites it if its current `seq` equals `cas`.
pub fn build_put_mutable(
    item: &MutableItem,
    cas: Option<i64>,
    token: &[u8],
    txid: &[u8],
) -> Vec<u8> {
    let mut a: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    if let Some(cas) = cas {
        a.insert(b"cas".to_vec(), Bencode::Int(cas));
    }
    a.insert(b"k".to_vec(), Bencode::Bytes(item.key.to_vec()));
    if !item.salt.is_empty() {
        a.insert(b"salt".to_vec(), Bencode::Bytes(item.salt.clone()));
    }
    a.insert(b"seq".to_vec(), Bencode::Int(item.seq));
    a.insert(b"sig".to_vec(), Bencode::Bytes(item.sig.to_vec()));
    a.insert(b"token".to_vec(), Bencode::Bytes(token.to_vec()));
    build_query(b"put", a, Some(&item.value), txid)
}

/// Build a BEP-44 `put` for an immutable item, echoing a node's write `token`.
pub fn build_put_immutable(value: &[u8], token: &[u8], txid: &[u8]) -> Vec<u8> {
    let mut a: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    a.insert(b"token".to_vec(), Bencode::Bytes(token.to_vec()));
    build_query(b"put", a, Some(value), txid)
}

/// The outcome of a mutable-item `get`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MutableGet {
    /// The verified item with the highest `seq`, if any node held one.
    pub item: Option<MutableItem>,
    /// Replies whose item verified.
    pub verified: usize,
    /// Replies whose item failed a check (bad signature, wrong key, oversized, malformed).
    pub rejected: usize,
    /// Verified replies with the same `seq` as the kept item but a different value. A newer
    /// item resets it, so it only counts conflicts at the returned item's `seq`.
    pub conflicts: usize,
    /// Verified replies at the kept item's `seq` (the same value or a conflicting one). A
    /// newer item resets it, so stale replies never end the walk on their own.
    pub at_best: usize,
    /// Nodes that answered at all, with or without an item. Zero means the DHT could not be
    /// used (no socket, an outbound proxy, or no node answered), not that the item is absent.
    pub responded: usize,
}

impl MutableGet {
    /// Take one verified reply into account. Returns `true` once [`GET_ENOUGH_REPLIES`]
    /// replies are at the highest `seq` seen, so a few nodes serving an older item cannot
    /// stop the walk before a newer one is found.
    fn note(&mut self, item: MutableItem) -> bool {
        self.verified += 1;
        match self.item.as_ref().map(|held| item.replaces(held)) {
            None | Some(Replacement::Newer) => {
                self.item = Some(item);
                self.conflicts = 0;
                self.at_best = 1;
            }
            Some(Replacement::Conflict) => {
                self.conflicts += 1;
                self.at_best += 1;
            }
            Some(Replacement::Same) => self.at_best += 1,
            Some(Replacement::Older) => {}
        }
        self.at_best >= GET_ENOUGH_REPLIES
    }
}

/// The outcome of a `put`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutReport {
    /// `put` queries sent.
    pub sent: usize,
    /// Nodes that answered a `put` with a success response.
    pub acknowledged: usize,
    /// KRPC error codes nodes answered with (for example 301 for a `cas` mismatch or 302
    /// for a lower `seq`), at most one per node written.
    pub errors: Vec<i64>,
}

/// Where an item operation's walk starts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Nodes {
    /// The public mainline DHT, from its bootstrap routers and the process node cache.
    #[default]
    Mainline,
    /// These nodes only, for example in-process test nodes ([`testnet`]). The walk follows
    /// the nodes they return, under the same bounds.
    Seeds(Vec<SocketAddrV4>),
}

pub(super) async fn walk(
    start: Nodes,
    query: LookupQuery,
    target: &[u8; 20],
    budget: Duration,
    sock: &UdpSocket,
    on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> WalkStep,
) {
    match start {
        Nodes::Mainline => {
            dht_query_walk_with_bootstraps(
                query,
                target,
                budget,
                sock,
                BOOTSTRAP,
                Resolver::global(),
                Some(NodeCache::global()),
                true,
                on_response,
            )
            .await;
        }
        Nodes::Seeds(seeds) => {
            let mut frontier: BTreeMap<[u8; 20], SocketAddrV4> = BTreeMap::new();
            for (i, seed) in seeds.into_iter().enumerate() {
                let mut key = [0xffu8; 20];
                key[19] = i as u8;
                frontier.insert(key, seed);
            }
            super::dht_walk_owned(
                target,
                std::time::Instant::now() + budget,
                sock,
                frontier,
                Vec::new(),
                tokio::task::JoinSet::new(),
                None,
                super::MAX_QUERIES,
                query,
                false,
                on_response,
            )
            .await;
        }
    }
}

/// A socket for one operation, or `None` when the DHT must not be used (proxy).
async fn bind() -> Option<UdpSocket> {
    if crate::proxy::skip_dht() {
        return None;
    }
    UdpSocket::bind("0.0.0.0:0").await.ok()
}

/// Find the newest mutable item for `key` and `salt` in the DHT, within `budget`. With
/// `newer_than`, only an item with a higher `seq` is returned (the caller's sequence
/// memory); nodes are asked to omit older ones.
///
/// The walk stops early once [`GET_ENOUGH_REPLIES`] nodes answered at the highest `seq`
/// seen. If most of the first nodes to answer lag behind, an older item can still be
/// returned; callers that must not go backwards pass `newer_than`, which ignores older
/// items entirely. With `newer_than` and nothing newer in the DHT, no reply counts as
/// progress (nodes send only an unsigned `seq`), so the walk runs until it converges or
/// exhausts its query cap or `budget`: size the budget and polling interval for that.
pub async fn dht_get_mutable(
    key: &[u8; 32],
    salt: &[u8],
    newer_than: Option<i64>,
    budget: Duration,
) -> Result<MutableGet, ItemError> {
    get_mutable_from(&Nodes::Mainline, key, salt, newer_than, budget).await
}

/// [`dht_get_mutable`], starting from `nodes`.
pub async fn get_mutable_from(
    nodes: &Nodes,
    key: &[u8; 32],
    salt: &[u8],
    newer_than: Option<i64>,
    budget: Duration,
) -> Result<MutableGet, ItemError> {
    if salt.len() > MAX_SALT_LEN {
        return Err(ItemError::SaltTooLarge);
    }
    let Some(sock) = bind().await else {
        return Ok(MutableGet::default());
    };
    Ok(get_mutable_on(&sock, nodes.clone(), key, salt, newer_than, budget).await)
}

async fn get_mutable_on(
    sock: &UdpSocket,
    start: Nodes,
    key: &[u8; 32],
    salt: &[u8],
    newer_than: Option<i64>,
    budget: Duration,
) -> MutableGet {
    let target = mutable_target(key, salt);
    let mut out = MutableGet::default();
    let query = LookupQuery::GetItem { seq: newer_than };
    walk(start, query, &target, budget, sock, |_src, resp| {
        out.responded += 1;
        let Some(reply) = &resp.item else {
            return WalkStep::default();
        };
        let item = match MutableItem::from_reply(reply, key, salt) {
            Ok(item) => item,
            Err(_) => {
                out.rejected += 1;
                return WalkStep::default();
            }
        };
        if newer_than.is_some_and(|floor| item.seq <= floor) {
            // Verified but not newer than what the caller holds: ignored, not counted.
            return WalkStep::default();
        }
        WalkStep {
            stop: out.note(item),
            accepted: true,
        }
    })
    .await;
    if out.conflicts > 0 {
        crate::alog!(
            "[dht] {} conflicting mutable item(s) at one sequence number",
            out.conflicts
        );
    }
    out
}

/// Find an immutable item by its `target` (SHA-1 of the bencoded value), within `budget`.
/// Returns the value only if it hashes to `target`.
pub async fn dht_get_immutable(target: &[u8; 20], budget: Duration) -> Option<Vec<u8>> {
    let sock = bind().await?;
    get_immutable_on(&sock, Nodes::Mainline, target, budget).await
}

async fn get_immutable_on(
    sock: &UdpSocket,
    start: Nodes,
    target: &[u8; 20],
    budget: Duration,
) -> Option<Vec<u8>> {
    let mut found = None;
    walk(
        start,
        LookupQuery::GetItem { seq: None },
        target,
        budget,
        sock,
        |_src, resp| {
            let Some(reply) = &resp.item else {
                return WalkStep::default();
            };
            if check_value(&reply.v).is_ok() && immutable_target(&reply.v) == *target {
                found = Some(reply.v.clone());
                return WalkStep {
                    stop: true,
                    accepted: true,
                };
            }
            WalkStep::default()
        },
    )
    .await;
    found
}

/// Store a signed mutable item on the nodes closest to its target, within `budget` plus at
/// most [`PUT_ACK_WAIT`]. The item is verified first. If the walk finds a verified item with
/// a higher `seq`, or a different value under the same `seq`, nothing is written. `cas` is a
/// per-node overwrite check: a node holding the item stores the new one only if its current
/// `seq` equals `cas` and answers 301 otherwise, but a node with no item for the target
/// ignores `cas` (BEP-44) and stores it.
pub async fn dht_put_mutable(
    item: &MutableItem,
    cas: Option<i64>,
    budget: Duration,
) -> Result<PutReport, ItemError> {
    put_mutable_from(&Nodes::Mainline, item, cas, budget).await
}

/// [`dht_put_mutable`], starting from `nodes`.
pub async fn put_mutable_from(
    nodes: &Nodes,
    item: &MutableItem,
    cas: Option<i64>,
    budget: Duration,
) -> Result<PutReport, ItemError> {
    item.verify()?;
    let Some(sock) = bind().await else {
        return Ok(PutReport::default());
    };
    put_mutable_on(&sock, nodes.clone(), item, cas, budget).await
}

async fn put_mutable_on(
    sock: &UdpSocket,
    start: Nodes,
    item: &MutableItem,
    cas: Option<i64>,
    budget: Duration,
) -> Result<PutReport, ItemError> {
    let target = item.target();
    let mut candidates = Candidates::default();
    let mut refusal = None;
    // Ask without a `seq` floor: a node holding our `seq` would otherwise omit `v` (BEP-44),
    // hiding a different value signed under the same `seq`.
    let query = LookupQuery::GetItem { seq: None };
    walk(start, query, &target, budget, sock, |src, resp| {
        candidates.note(src, resp, &target);
        let Some(reply) = &resp.item else {
            return WalkStep::default();
        };
        let Ok(held) = MutableItem::from_reply(reply, &item.key, &item.salt) else {
            return WalkStep::default();
        };
        let stop = match item.replaces(&held) {
            Replacement::Older => {
                refusal = Some(ItemError::StaleSeq { held: held.seq });
                true
            }
            Replacement::Conflict => {
                refusal = Some(ItemError::SeqConflict);
                true
            }
            Replacement::Newer | Replacement::Same => false,
        };
        WalkStep {
            stop,
            accepted: true,
        }
    })
    .await;
    if let Some(refusal) = refusal {
        return Err(refusal);
    }
    Ok(send_puts(sock, candidates, |token, txid| {
        build_put_mutable(item, cas, token, txid)
    })
    .await)
}

/// Store an immutable item (`value`, bencoded) on the nodes closest to its target, within
/// `budget` plus at most [`PUT_ACK_WAIT`].
pub async fn dht_put_immutable(value: &[u8], budget: Duration) -> Result<PutReport, ItemError> {
    check_value(value)?;
    let Some(sock) = bind().await else {
        return Ok(PutReport::default());
    };
    Ok(put_immutable_on(&sock, Nodes::Mainline, value, budget).await)
}

async fn put_immutable_on(
    sock: &UdpSocket,
    start: Nodes,
    value: &[u8],
    budget: Duration,
) -> PutReport {
    let target = immutable_target(value);
    let mut candidates = Candidates::default();
    walk(
        start,
        LookupQuery::GetItem { seq: None },
        &target,
        budget,
        sock,
        |src, resp| {
            candidates.note(src, resp, &target);
            WalkStep::default()
        },
    )
    .await;
    send_puts(sock, candidates, |token, txid| {
        build_put_immutable(value, token, txid)
    })
    .await
}

/// The closest nodes that handed out a write token, at most [`PUT_CANDIDATES`].
#[derive(Default)]
struct Candidates {
    by_distance: BTreeMap<[u8; 20], (SocketAddrV4, Vec<u8>)>,
}

impl Candidates {
    fn note(&mut self, src: SocketAddrV4, resp: &GetPeersResponse, target: &[u8; 20]) {
        let (Some(id), Some(token)) = (resp.id, resp.token.as_ref()) else {
            return;
        };
        self.by_distance
            .entry(distance(&id, target))
            .or_insert_with(|| (src, token.clone()));
        while self.by_distance.len() > PUT_CANDIDATES {
            self.by_distance.pop_last();
        }
    }
}

/// Send one `put` to each of the [`PUT_FANOUT`] closest candidates and collect their
/// answers for at most [`PUT_ACK_WAIT`]. Answers are correlated by source and transaction.
async fn send_puts(
    sock: &UdpSocket,
    candidates: Candidates,
    build: impl Fn(&[u8], &[u8]) -> Vec<u8>,
) -> PutReport {
    let mut report = PutReport::default();
    if crate::proxy::active().is_some() {
        return report;
    }
    let mut pending: HashMap<SocketAddrV4, [u8; 2]> = HashMap::new();
    for (i, (addr, token)) in candidates
        .by_distance
        .into_values()
        .take(PUT_FANOUT)
        .enumerate()
    {
        // Proxy fallback can engage while the puts go out; stop before the next direct send.
        if crate::proxy::active().is_some() {
            break;
        }
        let txid = [b'p', i as u8];
        if sock
            .send_to(&build(&token, &txid), SocketAddr::V4(addr))
            .await
            .is_ok()
        {
            report.sent += 1;
            pending.insert(addr, txid);
        }
    }
    let deadline = tokio::time::Instant::now() + PUT_ACK_WAIT;
    let mut buf = [0u8; 2048];
    while !pending.is_empty() {
        let Ok(received) = tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await else {
            break;
        };
        // `timeout_at` can still hand back a datagram that was ready after the deadline.
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let Ok((n, SocketAddr::V4(src))) = received else {
            continue;
        };
        let Some(expected) = pending.get(&src) else {
            continue;
        };
        match put_answer(&buf[..n], expected) {
            Some(PutAnswer::Ok) => report.acknowledged += 1,
            Some(PutAnswer::Error(code)) => report.errors.push(code),
            None => continue,
        }
        pending.remove(&src);
    }
    crate::alog!(
        "[dht] put: sent={} acknowledged={} errors={:?}",
        report.sent,
        report.acknowledged,
        report.errors
    );
    report
}

enum PutAnswer {
    Ok,
    Error(i64),
}

/// A node's answer to a `put` carrying transaction `txid`; `None` for anything else.
fn put_answer(buf: &[u8], txid: &[u8]) -> Option<PutAnswer> {
    let msg = Bencode::parse(buf).ok()?;
    if msg.get(b"t").and_then(Bencode::as_bytes) != Some(txid) {
        return None;
    }
    match msg.get(b"y").and_then(Bencode::as_bytes)? {
        // A success names the answering node: `r.id`, 20 bytes.
        b"r" if msg
            .get(b"r")
            .and_then(|r| r.get(b"id"))
            .and_then(Bencode::as_bytes)
            .is_some_and(|id| id.len() == 20) =>
        {
            Some(PutAnswer::Ok)
        }
        b"e" => match msg.get(b"e") {
            Some(Bencode::List(e)) => match e.as_slice() {
                [Bencode::Int(code), Bencode::Bytes(_)] => Some(PutAnswer::Error(*code)),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod testnet;

#[cfg(test)]
mod tests;
