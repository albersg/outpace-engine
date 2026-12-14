//! Resolving `key:` names (#616, spec §2.5, §7): the DHT, then the user's open resolvers and
//! bundles, as one chain.
//!
//! - **DHT** (starts at once). A bounded BEP-44 `get` finds the newest pointer for the name's
//!   target, `SHA-1(key || label)`. The pointer is checked on its own (signature, `seq`,
//!   expiry), then the content it names is fetched by hash: from this daemon's own broadcasts,
//!   the content cache, open resolvers (`GET /v1/resolve/sha256:<hex>`), or peers serving the
//!   transport over BEP-9 under the pointer's `b` locator. The whole answer is then checked end
//!   to end like any other ([`ace_resolve::Checker::accept`]). Provenance `dht`.
//! - **Open resolvers** start [`RESOLVER_STAGGER`] after the DHT, one more stagger apart.
//!   For `key:` names they are untrusted caches: their answers are self-certifying and checked
//!   the same way.
//! - **Bundles** answer only once every other source ended without an answer: a bundle is a
//!   snapshot, and its pointer is probably older than the one in the DHT.
//!
//! All sources share one checker, so the highest `seq` seen for a name is kept whichever
//! source delivered it, and an older pointer from any source is never used. When the newest
//! pointer at hand is older than one already accepted, the accepted answer is used again
//! while it has not expired (spec §7.2).
//!
//! Private peer mode resolves no `key:` name: it uses neither the DHT nor resolvers.

use super::*;
use crate::key_names::{self, CONTENT_FETCH_BUDGET, DHT_LOOKUP_BUDGET, RESOLVER_STAGGER};
use crate::provider::ResolutionProvenance;
use crate::resolvers::{Resolver, Resolvers, TransportRules, MAX_SOURCES};
use ace_resolve::chain::Combined;
use ace_resolve::record::{
    check_pointer_alone, ChainRecord, Claim, ContentHash, ContentRecord, Origin, Pointer,
    PointerTarget, RecordSet, VerifyError, ACESTREAM_TRANSPORT,
};
use ace_resolve::{
    Answered, Chain, Entry, Name, Namespace, Outcome, Refused, Resolution, Source, SourceId,
    SourceTrust, Start, Trust,
};
use ace_swarm::dht::item::get_mutable_from;
use ace_swarm::resolve::ResolveFailureKind;

/// The provenance of an answer whose pointer came from the DHT (spec §7.3).
pub(crate) const DHT: SourceId = SourceId("dht");
/// The DHT, then every listed resolver and bundle.
const KEY_SLOTS: usize = MAX_SOURCES + 1;

/// Why a `key:` source gave no answer. Sources log their own reasons.
pub(super) enum KeyMiss {
    Dht,
    Resolver,
}

/// A checked payload, and its age when it is the answer accepted earlier for the name (spec
/// §7.2: a client holding a higher `seq` keeps using it), rather than one fetched now.
pub(super) struct KeyAnswer {
    payload: Arc<Vec<u8>>,
    held_age: Option<Duration>,
}

impl KeyAnswer {
    fn fresh(payload: Arc<Vec<u8>>) -> Self {
        Self {
            payload,
            held_age: None,
        }
    }
}

/// What the DHT source found for a name: a record set fetched and accepted now, or the answer
/// accepted earlier, kept because the DHT's pointer is older or the name expired there.
pub(super) enum DhtKey {
    /// The accepted set, and its payload as the content fetch returned it.
    Fresh {
        set: Arc<RecordSet>,
        payload: Arc<Vec<u8>>,
    },
    Held(KeyAnswer),
}

/// Where the DHT source may fetch the content a pointer names from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ContentFrom {
    /// Local stores, open resolvers by hash, and peers.
    Everywhere,
    /// Local stores and peers only: a relay's loop guard forbids asking resolvers.
    NoResolvers,
}

enum KeySource<'a> {
    Dht {
        provider: &'a AceProvider,
        /// The lookup's own resolvers, which its content fetch keeps to the end.
        resolvers: &'a Resolvers,
    },
    Resolver {
        resolver: &'a Resolver,
        resolvers: &'a Resolvers,
    },
}

impl Source for KeySource<'_> {
    type Answer = KeyAnswer;
    type Error = KeyMiss;

    fn id(&self) -> SourceId {
        match self {
            Self::Dht { .. } => DHT,
            Self::Resolver { resolver, .. } => resolver.source_id(),
        }
    }

    fn serves(&self, namespace: Namespace) -> bool {
        namespace == Namespace::Key
            && match self {
                Self::Dht { .. } => true,
                Self::Resolver { resolver, .. } => resolver.serves(namespace),
            }
    }

    /// `key:` answers are self-certifying: no source is trusted for them, and none needs to be.
    fn trust(&self, _namespace: Namespace) -> Trust {
        Trust::Untrusted
    }

    async fn resolve(self, name: &Name) -> Outcome<KeyAnswer, KeyMiss> {
        match self {
            Self::Dht {
                provider,
                resolvers,
            } => {
                match provider
                    .dht_key_lookup(name, ContentFrom::Everywhere, resolvers)
                    .await
                {
                    Outcome::Found(DhtKey::Fresh { payload, .. }) => {
                        Outcome::Found(KeyAnswer::fresh(payload))
                    }
                    Outcome::Found(DhtKey::Held(held)) => Outcome::Found(held),
                    Outcome::NotFound { ttl, reason } => Outcome::NotFound { ttl, reason },
                    Outcome::Unavailable(miss) => Outcome::Unavailable(miss),
                    Outcome::NotApplicable => Outcome::NotApplicable,
                }
            }
            Self::Resolver {
                resolver,
                resolvers,
            } => match resolver.resolve(resolvers, name).await {
                Outcome::Found(answer) => {
                    Outcome::Found(KeyAnswer::fresh(Arc::new(answer.payload)))
                }
                Outcome::NotFound { ttl, .. } => Outcome::NotFound {
                    ttl,
                    reason: KeyMiss::Resolver,
                },
                Outcome::Unavailable(_) => Outcome::Unavailable(KeyMiss::Resolver),
                Outcome::NotApplicable => Outcome::NotApplicable,
            },
        }
    }
}

fn key_failure(kind: ResolveFailureKind, error: ProviderError) -> ProviderStartFailure {
    ProviderStartFailure::new(StartFailureKind::Resolution(kind), error)
}

impl AceProvider {
    /// Resolve the `key:` name `id` (either spelling, [`key_names::parse_id`]) to a live
    /// descriptor, with its provenance.
    pub(super) async fn resolve_key_live_traced(
        &self,
        id: &str,
    ) -> Result<(StreamInfo, ResolutionProvenance), ProviderStartFailure> {
        let (payload, provenance) = self.resolve_key_traced(id).await?;
        match stream_info_from_transport(&payload) {
            Ok(info) => Ok((info, provenance)),
            Err(error) => Err(ProviderStartFailure::new(
                StartFailureKind::Resolution(error.failure_kind()),
                ProviderError::Backend(format!("key name descriptor is not live: {error:?}")),
            )),
        }
    }

    /// Resolve the `key:` name `id` to its checked payload (a transport file), with its
    /// provenance.
    pub(super) async fn resolve_key_traced(
        &self,
        id: &str,
    ) -> Result<(Arc<Vec<u8>>, ResolutionProvenance), ProviderStartFailure> {
        let Some(name) = key_names::parse_id(id) else {
            return Err(key_failure(
                ResolveFailureKind::InvalidSelector,
                ProviderError::Backend(
                    "a key name is key:<64 hex>[/<label>] (or key:<64 hex>~<label> in a URL path)"
                        .into(),
                ),
            ));
        };
        if self.peer_policy.is_private() {
            return Err(key_failure(
                ResolveFailureKind::SafetyRefusal,
                ProviderError::Unresolvable("key_names_disabled_in_private_mode".into()),
            ));
        }
        // One snapshot for the whole lookup, the DHT's content fetch included.
        let resolvers = self.resolvers.current();
        let mut dht = Some(Entry::new(
            KeySource::Dht {
                provider: self,
                resolvers: &resolvers,
            },
            Start::Now,
        ));
        let mut listed = resolvers.iter();
        let mut resolver_index = 0u32;
        let entries: [Option<Entry<KeySource<'_>>>; KEY_SLOTS] = std::array::from_fn(|slot| {
            if slot == 0 {
                return dht.take();
            }
            let resolver = listed.next()?;
            let start = if resolver.is_bundle() {
                Start::OnFailure
            } else {
                resolver_index += 1;
                Start::After(RESOLVER_STAGGER * resolver_index)
            };
            Some(Entry::new(
                KeySource::Resolver {
                    resolver,
                    resolvers: &resolvers,
                },
                start,
            ))
        });
        match Chain::new(&name, entries).resolve(|_, _| Ok(())).await {
            Resolution::Found(Answered { answer, provenance }) => {
                crate::alog!(
                    "[keyname] resolved a key name via {}{}",
                    provenance.source.as_str(),
                    if answer.held_age.is_some() {
                        " (the pointer accepted earlier, still valid)"
                    } else {
                        ""
                    }
                );
                Ok((
                    answer.payload,
                    ResolutionProvenance {
                        source: provenance.source.as_str(),
                        namespace: Some(Namespace::Key.token()),
                        // A held answer is a saved copy, not a fresh lookup result.
                        saved_age_secs: answer.held_age.map(|age| age.as_secs()),
                    },
                ))
            }
            Resolution::Failed(failed) => Err(match failed.combined() {
                Combined::NotFound { .. } => key_failure(
                    ResolveFailureKind::RejectedMetadata,
                    ProviderError::Unresolvable(
                        "key name not found: no source holds a current pointer for it".into(),
                    ),
                ),
                Combined::Unavailable => key_failure(
                    ResolveFailureKind::Network,
                    ProviderError::UnresolvableNetwork(
                        "key name lookup unavailable: no source gave a usable answer".into(),
                    ),
                ),
            }),
        }
    }

    /// A relay's DHT source for `key:` names (#667): this client's own bounded BEP-44 lookup
    /// and content fetch, giving the accepted record set (origin `dht`). Content is fetched
    /// from `resolvers` (the relay's own, [`relay_key_lookup`]) only when the relay's loop
    /// guard lets it forward (`forward`). A held
    /// answer (the DHT's pointer is older than one already accepted, or expired) is a saved
    /// copy, never a fresh answer for a relay to cache, so it counts as unavailable.
    pub(crate) async fn relay_key_lookup(
        &self,
        name: &Name,
        forward: bool,
        resolvers: &Resolvers,
    ) -> Outcome<RecordSet, &'static str> {
        if self.peer_policy.is_private() {
            return Outcome::NotApplicable;
        }
        let from = if forward {
            ContentFrom::Everywhere
        } else {
            ContentFrom::NoResolvers
        };
        match self.dht_key_lookup(name, from, resolvers).await {
            Outcome::Found(DhtKey::Fresh { set, .. }) => Outcome::Found(Arc::unwrap_or_clone(set)),
            Outcome::Found(DhtKey::Held(_)) => {
                Outcome::Unavailable("the DHT holds only an older or expired pointer")
            }
            Outcome::NotFound { ttl, .. } => Outcome::NotFound {
                ttl,
                reason: "not in the DHT",
            },
            Outcome::Unavailable(_) => Outcome::Unavailable("DHT unavailable"),
            Outcome::NotApplicable => Outcome::NotApplicable,
        }
    }

    /// The DHT source for `name`, checking answers against and fetching content from
    /// `resolvers`, whatever the provider's current ones are by then.
    ///
    /// Spec §7.4: a DHT the client cannot use (an outbound proxy, no socket, no node answering)
    /// is unavailable, never a not-found answer; so are replies that all failed their checks.
    async fn dht_key_lookup(
        &self,
        name: &Name,
        from: ContentFrom,
        resolvers: &Resolvers,
    ) -> Outcome<DhtKey, KeyMiss> {
        let Name::Key { key, label } = name else {
            return Outcome::NotApplicable;
        };
        if ace_swarm::proxy::active().is_some() {
            // The DHT has no proxied transport.
            return Outcome::Unavailable(KeyMiss::Dht);
        }
        let label = label.as_deref();
        let salt = label.unwrap_or_default().as_bytes();
        let got = match get_mutable_from(self.key_names.nodes(), key, salt, None, DHT_LOOKUP_BUDGET)
            .await
        {
            Ok(got) if got.responded > 0 => got,
            Ok(_) => {
                crate::alog!("[keyname] no DHT node answered the lookup");
                return Outcome::Unavailable(KeyMiss::Dht);
            }
            Err(error) => {
                crate::alog!("[keyname] DHT lookup refused: {error}");
                return Outcome::Unavailable(KeyMiss::Dht);
            }
        };
        let Some(item) = got.item else {
            if got.rejected > 0 {
                crate::alog!(
                    "[keyname] DHT nodes returned {} item(s) that failed their checks",
                    got.rejected
                );
                return Outcome::Unavailable(KeyMiss::Dht);
            }
            return Outcome::NotFound {
                ttl: None,
                reason: KeyMiss::Dht,
            };
        };
        let now = resolvers.now();
        let pointer = Pointer {
            // BEP-44 `seq` is non-negative here: the item verified.
            seq: u64::try_from(item.seq).unwrap_or(u64::MAX),
            value: item.value,
            signature: item.sig,
        };
        let target = match check_pointer_alone(key, label, &pointer, now) {
            Ok(target) => target,
            // The owner stopped re-signing: the name is not published now.
            Err(VerifyError::Expired) => {
                return match self.held_key_answer(name, now, resolvers) {
                    Some(held) => Outcome::Found(DhtKey::Held(held)),
                    None => Outcome::NotFound {
                        ttl: None,
                        reason: KeyMiss::Dht,
                    },
                }
            }
            Err(error) => {
                crate::alog!("[keyname] DHT pointer failed its checks: {error}");
                return Outcome::Unavailable(KeyMiss::Dht);
            }
        };
        // An older pointer than one already accepted: keep using the accepted answer.
        if resolvers
            .checker()
            .sequence(name)
            .is_some_and(|held| held > pointer.seq)
        {
            return match self.held_key_answer(name, now, resolvers) {
                Some(held) => Outcome::Found(DhtKey::Held(held)),
                None => Outcome::Unavailable(KeyMiss::Dht),
            };
        }
        let Some(payload) = self.key_content(&target, from, resolvers).await else {
            crate::alog!("[keyname] no source had the content the DHT pointer names");
            return Outcome::Unavailable(KeyMiss::Dht);
        };
        let set = RecordSet {
            name: name.clone(),
            chain: vec![ChainRecord::Pointer(pointer)],
            content: ContentRecord::new(&target.media_type, payload.as_ref().clone()),
            claim: Claim {
                origin: Origin::Dht,
                hops: 0,
            },
        };
        let accepted =
            resolvers
                .checker()
                .accept(name, &set, &TransportRules, now, &SourceTrust::default());
        match accepted {
            Ok(accepted) => {
                let set = Arc::new(set);
                if !accepted.checked.in_skew_window(now) {
                    self.key_names.hold(Arc::clone(&set));
                }
                Outcome::Found(DhtKey::Fresh { set, payload })
            }
            Err(Refused::Replay) => match self.held_key_answer(name, now, resolvers) {
                Some(held) => Outcome::Found(DhtKey::Held(held)),
                None => Outcome::Unavailable(KeyMiss::Dht),
            },
            Err(Refused::Conflict) => {
                crate::alog!(
                    "[keyname] DHT pointer conflicts with an accepted one at the same seq (key misuse?); keeping the accepted one"
                );
                match self.held_key_answer(name, now, resolvers) {
                    Some(held) => Outcome::Found(DhtKey::Held(held)),
                    None => Outcome::Unavailable(KeyMiss::Dht),
                }
            }
            Err(refused) => {
                crate::alog!("[keyname] DHT answer failed its checks: {refused}");
                Outcome::Unavailable(KeyMiss::Dht)
            }
        }
    }

    /// The answer last accepted for `name`, checked again now (it may have expired, or a
    /// newer one may have been accepted through another source since).
    fn held_key_answer(&self, name: &Name, now: u64, resolvers: &Resolvers) -> Option<KeyAnswer> {
        let (set, age) = self.key_names.held(name)?;
        resolvers
            .checker()
            .accept(name, &set, &TransportRules, now, &SourceTrust::default())
            .ok()?;
        Some(KeyAnswer {
            payload: Arc::new(set.content.payload().to_vec()),
            held_age: Some(age),
        })
    }

    /// The payload a pointer names, by its hash, within [`CONTENT_FETCH_BUDGET`]. Every
    /// candidate is checked against the hash before it is used or cached.
    async fn key_content(
        &self,
        target: &PointerTarget,
        from: ContentFrom,
        resolvers: &Resolvers,
    ) -> Option<Arc<Vec<u8>>> {
        if &*target.media_type != ACESTREAM_TRANSPORT {
            return None;
        }
        let hash = target.hash;
        let found = |bytes: Vec<u8>| {
            (ContentHash::of(&bytes) == hash).then(|| {
                let payload = Arc::new(bytes);
                self.key_names.remember_content(hash, Arc::clone(&payload));
                payload
            })
        };
        if let Some(payload) = self.key_names.content(&hash) {
            return Some(payload);
        }
        // This daemon's own broadcast: nothing to fetch.
        if let Some(locator) = target.locator {
            if let Some(transport) = self
                .seed_registry
                .broadcast_transport_for_content_id(&locator)
            {
                if let Some(payload) = found(transport.as_ref().clone()) {
                    return Some(payload);
                }
            }
        }
        // Everything remote at once, the first payload with the right hash wins, all within
        // one budget: resolvers by hash, and peers serving the transport under its SHA-1
        // (outpace broadcasts do), whose bytes are SHA-1 bound to the locator.
        type Fetch<'f> =
            std::pin::Pin<Box<dyn std::future::Future<Output = Option<Vec<u8>>> + Send + 'f>>;
        let mut fetches: futures::stream::FuturesUnordered<Fetch<'_>> = resolvers
            .iter()
            .filter(|resolver| from == ContentFrom::Everywhere && resolver.serves_content_hashes())
            .map(|resolver| -> Fetch<'_> {
                let name = hash.name();
                Box::pin(async move {
                    match resolver.resolve(resolvers, &name).await {
                        Outcome::Found(answer) => Some(answer.payload),
                        _ => None,
                    }
                })
            })
            .collect();
        if let Some(locator) = target.locator {
            fetches.push(Box::pin(async move {
                self.metadata_transport_via_peers(locator).await.outcome
            }));
        }
        let first = async {
            use futures::StreamExt;
            while let Some(fetched) = fetches.next().await {
                if let Some(payload) = fetched.and_then(found) {
                    return Some(payload);
                }
            }
            None
        };
        match tokio::time::timeout(CONTENT_FETCH_BUDGET, first).await {
            Ok(payload) => payload,
            Err(_) => {
                crate::alog!(
                    "[keyname] no source gave the content within {}s",
                    CONTENT_FETCH_BUDGET.as_secs()
                );
                None
            }
        }
    }
}

/// The relay's DHT source for `key:` names, backed by `provider`'s lookup. It keeps the
/// resolvers `provider` has now, the ones the relay itself starts with: a later
/// `discovery.resolvers` change reaches playback at once, and the relay when a reload of it
/// calls this again.
pub fn relay_key_lookup(provider: Arc<AceProvider>) -> crate::relay::KeyLookup {
    let resolvers = provider.resolvers.current();
    Arc::new(move |name, forward| {
        let provider = Arc::clone(&provider);
        let resolvers = Arc::clone(&resolvers);
        Box::pin(async move { provider.relay_key_lookup(&name, forward, &resolvers).await })
    })
}

#[cfg(test)]
mod tests;
