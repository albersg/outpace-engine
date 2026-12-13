//! Trust in an answer once it is valid (spec §7.1 replay and sequence memory, §7.2 trust
//! modes).
//!
//! [`record::verify_set`] says whether an answer is *valid*. A self-checking or self-certifying
//! answer is then usable from any source. A vouched (`acestream:`) answer also needs a voucher:
//!
//! - **source trust**: the delivering source is trusted for vouched names. A source may pin a
//!   key set, and then source trust needs a valid attestation by a pinned key (attester trust
//!   below still applies to that source);
//! - **attester trust**: the answer carries a valid attestation by a key in the client-wide
//!   trusted set, whatever source delivered it.
//!
//! An answer with neither is *not vouched*: the source does not apply to the name. The
//! [`Checker`] also remembers the highest pointer `seq` per `key:` name and the highest
//! attestation issue time per (name, trusted attester), in a bounded store, and rejects older
//! ones as replays. Bundles (#615) run the same [`Checker::accept`].
//!
//! [`record::verify_set`]: crate::record::verify_set

use crate::name::{Name, Namespace};
use crate::record::{verify_set, Checked, PayloadRules, RecordSet, VerifyError};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};

/// An ed25519 attestation key.
pub type AttesterKey = [u8; 32];

/// Entries the replay and sequence memory keeps. Each is about 80 bytes, so the store stays
/// under 100 KiB; the oldest entry is forgotten first.
pub const MEMORY_ENTRIES: usize = 1024;

/// How the user trusts one source for vouched (`acestream:`) names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceTrust {
    /// The source vouches for vouched names on its own.
    pub vouches: bool,
    /// With `vouches`, source trust also needs a valid attestation by one of these keys. An
    /// attestation by a client-wide trusted key still vouches through attester trust.
    pub pinned: Option<Box<[AttesterKey]>>,
}

/// What made an accepted answer usable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Vouch {
    /// A `sha256:` or `btih:` answer: the hash check alone.
    SelfChecked,
    /// A `key:` answer: the name owner's signature.
    Publisher,
    /// A vouched answer from a source trusted for it.
    Source,
    /// A vouched answer carrying a valid attestation by this trusted key (a key the source
    /// pins, or one in the client-wide set).
    Attester(AttesterKey),
}

impl Vouch {
    /// Whether an attestation by a trusted key vouched for the answer.
    pub fn is_attested(&self) -> bool {
        matches!(self, Self::Attester(_))
    }
}

/// Why an answer is not usable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// It failed a check: the source misbehaves.
    Invalid(VerifyError),
    /// Valid, but nobody the user trusts vouches for it: the source does not apply to the
    /// name. Not misbehaviour.
    NotVouched,
    /// An older pointer `seq`, or an older attestation by a trusted key, than one already
    /// accepted for the name.
    Replay,
    /// A pointer with the `seq` already accepted but a different value: evidence of key
    /// misuse. The pointer already held stays in use.
    Conflict,
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(error) => error.fmt(f),
            Self::NotVouched => f.write_str("no trusted voucher for the answer"),
            Self::Replay => f.write_str("older than an answer already accepted"),
            Self::Conflict => f.write_str("conflicting pointer for an accepted sequence"),
        }
    }
}

impl std::error::Error for Refused {}

/// A usable answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Accepted {
    pub vouch: Vouch,
    pub checked: Checked,
}

/// Checks answers against the namespace rules, the user's trust and the replay memory.
/// One replay memory per process; cheap to share. A checker for a changed attester set keeps
/// that memory ([`Checker::with_attesters`]).
pub struct Checker {
    attesters: Box<[AttesterKey]>,
    memory: Arc<Mutex<Memory>>,
}

impl fmt::Debug for Checker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Checker")
            .field("attesters", &self.attesters.len())
            .finish_non_exhaustive()
    }
}

impl Default for Checker {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl Checker {
    /// A checker whose client-wide trusted attester set is `attesters`.
    pub fn new(attesters: Vec<AttesterKey>) -> Self {
        Self {
            attesters: attesters.into(),
            memory: Arc::default(),
        }
    }

    /// A checker whose trusted attester set is `attesters` and that shares this one's replay
    /// and sequence memory, so a configuration change never makes an older pointer or
    /// attestation acceptable again. What either accepts raises the memory of both.
    pub fn with_attesters(&self, attesters: Vec<AttesterKey>) -> Self {
        Self {
            attesters: attesters.into(),
            memory: Arc::clone(&self.memory),
        }
    }

    /// The client-wide trusted attester keys.
    pub fn attesters(&self) -> &[AttesterKey] {
        &self.attesters
    }

    /// The highest pointer `seq` accepted so far for the `key:` name `name`, if remembered.
    /// A lookup uses it to skip fetching content for an older pointer.
    pub fn sequence(&self, name: &Name) -> Option<u64> {
        (name.namespace() == Namespace::Key)
            .then(|| {
                self.memory
                    .lock()
                    .unwrap()
                    .highest
                    .get(&slot(name, None))
                    .map(|(seq, _)| *seq)
            })
            .flatten()
    }

    /// Check `set` as the answer for `requested` from a source trusted as `source`, at Unix
    /// time `now`. An accepted answer raises the replay and sequence memory.
    pub fn accept(
        &self,
        requested: &Name,
        set: &RecordSet,
        rules: &impl PayloadRules,
        now: u64,
        source: &SourceTrust,
    ) -> Result<Accepted, Refused> {
        let checked = verify_set(requested, set, rules, now).map_err(Refused::Invalid)?;
        let mut memory = self.memory.lock().unwrap();
        let vouch = match requested.namespace() {
            Namespace::Sha256 | Namespace::Btih => Vouch::SelfChecked,
            Namespace::Key => {
                let (seq, digest) = checked
                    .pointer
                    .expect("a checked key: answer has a pointer");
                let slot = slot(requested, None);
                match memory.seen(&slot, seq, &digest) {
                    Seen::Older => return Err(Refused::Replay),
                    Seen::Conflict => return Err(Refused::Conflict),
                    Seen::New | Seen::Same => {}
                }
                memory.raise(slot, seq, digest);
                Vouch::Publisher
            }
            Namespace::AceStream => {
                let trusted = |key: &AttesterKey| {
                    self.attesters.contains(key)
                        || source
                            .pinned
                            .as_deref()
                            .is_some_and(|pinned| pinned.contains(key))
                };
                // Replay: any attestation by a trusted key older than one already accepted
                // rejects the whole answer, whichever mode vouches for it.
                for attested in checked.attested.iter().filter(|a| trusted(&a.key)) {
                    let slot = slot(requested, Some(&attested.key));
                    if memory.seen(&slot, attested.issued, &[0; 32]) == Seen::Older {
                        return Err(Refused::Replay);
                    }
                }
                let attested_by = |keys: &[AttesterKey]| {
                    checked
                        .attested
                        .iter()
                        .find(|a| keys.contains(&a.key))
                        .map(|a| Vouch::Attester(a.key))
                };
                let vouch = match (source.vouches, source.pinned.as_deref()) {
                    // Source trust with a pinned set fails without a pinned attestation, but
                    // attester trust still accepts a client-wide key from any source (§7.2).
                    (true, Some(pinned)) => {
                        attested_by(pinned).or_else(|| attested_by(&self.attesters))
                    }
                    (true, None) => Some(Vouch::Source),
                    (false, _) => attested_by(&self.attesters),
                };
                let vouch = vouch.ok_or(Refused::NotVouched)?;
                for attested in checked.attested.iter().filter(|a| trusted(&a.key)) {
                    memory.raise(
                        slot(requested, Some(&attested.key)),
                        attested.issued,
                        [0; 32],
                    );
                }
                vouch
            }
        };
        Ok(Accepted { vouch, checked })
    }
}

/// The memory slot of a name, or of a (name, attester) pair.
fn slot(name: &Name, attester: Option<&AttesterKey>) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(name.to_string().as_bytes());
    if let Some(key) = attester {
        hash.update([0]);
        hash.update(key);
    }
    hash.finalize().into()
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
    New,
    Same,
    Older,
    Conflict,
}

/// Highest value per slot, bounded to [`MEMORY_ENTRIES`] with the oldest slot forgotten first.
#[derive(Default)]
struct Memory {
    highest: HashMap<[u8; 32], (u64, [u8; 32])>,
    order: VecDeque<[u8; 32]>,
}

impl Memory {
    fn seen(&self, slot: &[u8; 32], value: u64, digest: &[u8; 32]) -> Seen {
        match self.highest.get(slot) {
            None => Seen::New,
            Some((held, _)) if value > *held => Seen::New,
            Some((held, _)) if value < *held => Seen::Older,
            Some((_, held)) if held == digest => Seen::Same,
            Some(_) => Seen::Conflict,
        }
    }

    fn raise(&mut self, slot: [u8; 32], value: u64, digest: [u8; 32]) {
        match self.highest.get_mut(&slot) {
            Some(held) => {
                if value > held.0 {
                    *held = (value, digest);
                }
            }
            None => {
                if self.order.len() >= MEMORY_ENTRIES {
                    if let Some(oldest) = self.order.pop_front() {
                        self.highest.remove(&oldest);
                    }
                }
                self.order.push_back(slot);
                self.highest.insert(slot, (value, digest));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::{
        unhex, VectorRules, ACESTREAM_ATTESTED, KEY_DEMO, NOW, RESOLVER_KEY,
    };
    use crate::record::{Attestation, ChainRecord, Pointer};
    use base64ct::{Base64, Encoding};

    fn set(document: &str) -> RecordSet {
        RecordSet::decode(document.trim_end().as_bytes()).unwrap()
    }

    fn trusted() -> SourceTrust {
        SourceTrust {
            vouches: true,
            pinned: None,
        }
    }

    fn untrusted() -> SourceTrust {
        SourceTrust::default()
    }

    fn older_attestation(base: &RecordSet) -> RecordSet {
        let mut replay = base.clone();
        replay.chain = vec![ChainRecord::Attestation(Attestation {
            key: unhex(RESOLVER_KEY),
            body: Base64::decode_vec("ZDE6aDMyOqiiR1kE/1TXBG0Z9rl53/MmVGEcX+QlvIwaO/vEtImrMTppaTE3OTYwNzk2MDBlMTpuNTA6YWNlc3RyZWFtOjAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVmMDEyMzQ1NjcxOm83OmNhdGFsb2cxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjE2NjAwMGVl").unwrap(),
            signature: Base64::decode_vec("Rp63dLxULV5pzb3CU3ndcvGVGKdGm+DQ+0XOZoVVQF0VFDdNvQHb2BMyJuevqVWt1C+TD+HYdOzV84274bghCQ==").unwrap().try_into().unwrap(),
        })];
        replay
    }

    #[test]
    fn a_trusted_source_vouches_for_acestream_names() {
        let set = set(ACESTREAM_ATTESTED);
        let checker = Checker::default();
        let accepted = checker
            .accept(&set.name, &set, &VectorRules, NOW, &trusted())
            .unwrap();
        assert_eq!(accepted.vouch, Vouch::Source);
        // From an untrusted source the attestation adds nothing without a trusted key.
        assert_eq!(
            checker.accept(&set.name, &set, &VectorRules, NOW, &untrusted()),
            Err(Refused::NotVouched)
        );
    }

    #[test]
    fn a_trusted_attester_vouches_through_any_source() {
        let set = set(ACESTREAM_ATTESTED);
        let checker = Checker::new(vec![unhex(RESOLVER_KEY)]);
        let accepted = checker
            .accept(&set.name, &set, &VectorRules, NOW, &untrusted())
            .unwrap();
        assert_eq!(accepted.vouch, Vouch::Attester(unhex(RESOLVER_KEY)));
        // A different trusted key accepts it only through source trust (§11.4).
        let other = Checker::new(vec![[9; 32]]);
        assert_eq!(
            other.accept(&set.name, &set, &VectorRules, NOW, &untrusted()),
            Err(Refused::NotVouched)
        );
        assert_eq!(
            other
                .accept(&set.name, &set, &VectorRules, NOW, &trusted())
                .unwrap()
                .vouch,
            Vouch::Source
        );
    }

    #[test]
    fn a_pinned_source_needs_an_attestation_by_its_keys() {
        let set = set(ACESTREAM_ATTESTED);
        let checker = Checker::default();
        let pinned = |key| SourceTrust {
            vouches: true,
            pinned: Some(vec![key].into()),
        };
        assert_eq!(
            checker
                .accept(
                    &set.name,
                    &set,
                    &VectorRules,
                    NOW,
                    &pinned(unhex(RESOLVER_KEY))
                )
                .unwrap()
                .vouch,
            Vouch::Attester(unhex(RESOLVER_KEY))
        );
        assert_eq!(
            checker.accept(&set.name, &set, &VectorRules, NOW, &pinned([9; 32])),
            Err(Refused::NotVouched)
        );
        // Attester trust applies to any source, a pinned one included (§7.2): a client-wide
        // key vouches even when the source pins other keys.
        let client_wide = Checker::new(vec![unhex(RESOLVER_KEY)]);
        assert_eq!(
            client_wide
                .accept(&set.name, &set, &VectorRules, NOW, &pinned([9; 32]))
                .unwrap()
                .vouch,
            Vouch::Attester(unhex(RESOLVER_KEY))
        );
        let bare = RecordSet {
            chain: Vec::new(),
            ..set
        };
        assert_eq!(
            checker.accept(
                &bare.name,
                &bare,
                &VectorRules,
                NOW,
                &pinned(unhex(RESOLVER_KEY))
            ),
            Err(Refused::NotVouched)
        );
    }

    #[test]
    fn older_attestations_by_trusted_keys_are_replays() {
        let newer = set(ACESTREAM_ATTESTED);
        let older = older_attestation(&newer);
        let checker = Checker::new(vec![unhex(RESOLVER_KEY)]);
        checker
            .accept(&newer.name, &newer, &VectorRules, NOW, &untrusted())
            .unwrap();
        assert_eq!(
            checker.accept(&older.name, &older, &VectorRules, NOW, &trusted()),
            Err(Refused::Replay)
        );
        // A key nobody trusts keeps no memory: its older attestation is just valid.
        let fresh = Checker::default();
        fresh
            .accept(&newer.name, &newer, &VectorRules, NOW, &trusted())
            .unwrap();
        assert!(fresh
            .accept(&older.name, &older, &VectorRules, NOW, &trusted())
            .is_ok());
    }

    #[test]
    fn pointer_sequences_never_go_back() {
        let seq7 = set(KEY_DEMO);
        let with = |seq: u64, sig: &str| {
            let ChainRecord::Pointer(pointer) = &seq7.chain[0] else {
                unreachable!()
            };
            RecordSet {
                chain: vec![ChainRecord::Pointer(Pointer {
                    seq,
                    value: pointer.value.clone(),
                    signature: Base64::decode_vec(sig).unwrap().try_into().unwrap(),
                })],
                ..seq7.clone()
            }
        };
        let seq6 = with(6, "bnuFq64WiqqhxNf2B6RTXSFlww7/aWY8nW6nvCggoWw/pzRywJYrqsjjZWpoBaUde7sM1ubZX7s95Jnsjs1RDA==");
        let seq8 = with(8, "8ctxtF969Fr7AIVshSj/qb6eQmr2Z2fhgkGFB9jBFeHKN+2ZbWgFj65TfHZ52Y4zKOgx3UK0siKkmOYAobuoBg==");
        let checker = Checker::default();
        let accept =
            |set: &RecordSet| checker.accept(&set.name, set, &VectorRules, NOW, &untrusted());
        assert_eq!(accept(&seq7).unwrap().vouch, Vouch::Publisher);
        assert_eq!(accept(&seq7).unwrap().vouch, Vouch::Publisher);
        assert_eq!(accept(&seq6), Err(Refused::Replay));
        assert!(accept(&seq8).is_ok());
        assert_eq!(accept(&seq7), Err(Refused::Replay));
    }

    #[test]
    fn a_checker_with_new_attesters_keeps_the_replay_memory() {
        let (seq6, seq7) = (set(crate::record::tests::KEY_DEMO_SEQ6), set(KEY_DEMO));
        let checker = Checker::default();
        assert!(checker
            .accept(&seq7.name, &seq7, &VectorRules, NOW, &untrusted())
            .is_ok());
        let rebuilt = checker.with_attesters(vec![unhex(RESOLVER_KEY)]);
        assert_eq!(rebuilt.attesters(), &[unhex(RESOLVER_KEY)]);
        assert_eq!(rebuilt.sequence(&seq7.name), Some(7));
        assert_eq!(
            rebuilt.accept(&seq6.name, &seq6, &VectorRules, NOW, &untrusted()),
            Err(Refused::Replay)
        );
    }

    #[test]
    fn the_sequence_vector_files_replace_and_reject_in_order() {
        use crate::record::tests::{KEY_DEMO_SEQ6, KEY_DEMO_SEQ8, PUBLISHER_SEED};
        let (seq6, seq7, seq8) = (set(KEY_DEMO_SEQ6), set(KEY_DEMO), set(KEY_DEMO_SEQ8));
        // Each file verifies on its own; a fresh client accepts any of them.
        for each in [&seq6, &seq7, &seq8] {
            assert!(Checker::default()
                .accept(&each.name, each, &VectorRules, NOW, &untrusted())
                .is_ok());
        }
        let checker = Checker::default();
        let accept =
            |set: &RecordSet| checker.accept(&set.name, set, &VectorRules, NOW, &untrusted());
        assert!(accept(&seq7).is_ok());
        assert_eq!(accept(&seq6), Err(Refused::Replay));
        assert!(accept(&seq8).is_ok(), "a higher seq replaces");
        assert_eq!(accept(&seq7), Err(Refused::Replay));
        // Another value signed under the held seq is a conflict, and the held one stays.
        let ChainRecord::Pointer(held) = &seq8.chain[0] else {
            unreachable!()
        };
        let mut value = held.value.clone();
        let x = value
            .windows(12)
            .position(|w| w == b"i1796688000e")
            .unwrap();
        value[x + 10] = b'1';
        let rival = RecordSet {
            chain: vec![ChainRecord::Pointer(
                Pointer::sign(&PUBLISHER_SEED, Some("demo"), 8, value).unwrap(),
            )],
            ..seq8.clone()
        };
        assert_eq!(accept(&rival), Err(Refused::Conflict));
        assert!(accept(&seq8).is_ok());
    }

    #[test]
    fn the_memory_is_bounded() {
        let mut memory = Memory::default();
        for index in 0..=MEMORY_ENTRIES as u64 {
            let mut slot = [0; 32];
            slot[..8].copy_from_slice(&index.to_le_bytes());
            memory.raise(slot, 1, [0; 32]);
        }
        assert_eq!(memory.highest.len(), MEMORY_ENTRIES);
        assert_eq!(
            memory.seen(&[0; 32], 0, &[0; 32]),
            Seen::New,
            "oldest forgotten"
        );
    }
}
