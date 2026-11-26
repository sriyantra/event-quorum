use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use consensus::{Hash, SecretKey, Signature, ValidatorId, ValidatorSet};
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Attestation<E> {
    pub event: E,
    pub validator: ValidatorId,
    pub signature: Signature,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Certified<E> {
    pub event: E,
    pub signers: Vec<ValidatorId>,
    pub signature: Signature,
}

pub fn event_id<E: Serialize>(event: &E) -> Hash {
    let bytes = rmp_serde::to_vec(event).expect("an event encodes");
    blake3::hash(&bytes).into()
}

fn sign_bytes(id: &Hash) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(33);
    bytes.push(4);
    bytes.extend_from_slice(id);
    bytes
}

impl<E: Serialize> Certified<E> {
    pub fn id(&self) -> Hash {
        event_id(&self.event)
    }

    pub fn verify(&self, set: &ValidatorSet) -> bool {
        set.verify_quorum(&self.signers, &sign_bytes(&self.id()), &self.signature)
    }
}

struct Entry<E> {
    event: E,
    signatures: BTreeMap<ValidatorId, Signature>,
}

pub struct Pool<E> {
    me: ValidatorId,
    key: SecretKey,
    set: Arc<ValidatorSet>,
    entries: BTreeMap<Hash, Entry<E>>,
    finished: BTreeSet<Hash>,
}

impl<E: Clone + Serialize> Pool<E> {
    pub fn new(me: ValidatorId, key: SecretKey, set: Arc<ValidatorSet>) -> Self {
        Self {
            me,
            key,
            set,
            entries: BTreeMap::new(),
            finished: BTreeSet::new(),
        }
    }

    pub fn observe(&mut self, event: E) {
        let id = event_id(&event);
        let signed = self
            .entries
            .get(&id)
            .is_some_and(|entry| entry.signatures.contains_key(&self.me));
        if signed || self.finished.contains(&id) {
            return;
        }
        let signature = self.key.sign(&sign_bytes(&id));
        self.entries
            .entry(id)
            .or_insert_with(|| Entry {
                event,
                signatures: BTreeMap::new(),
            })
            .signatures
            .insert(self.me, signature);
    }

    pub fn receive(&mut self, attestation: Attestation<E>) {
        let id = event_id(&attestation.event);
        if self.finished.contains(&id)
            || self
                .entries
                .get(&id)
                .is_some_and(|entry| entry.signatures.contains_key(&attestation.validator))
            || !self.set.verify(
                attestation.validator,
                &sign_bytes(&id),
                &attestation.signature,
            )
        {
            return;
        }
        self.entries
            .entry(id)
            .or_insert_with(|| Entry {
                event: attestation.event,
                signatures: BTreeMap::new(),
            })
            .signatures
            .insert(attestation.validator, attestation.signature);
    }

    pub fn outgoing(&self) -> Vec<Attestation<E>> {
        self.entries
            .values()
            .filter_map(|entry| {
                entry.signatures.get(&self.me).map(|signature| Attestation {
                    event: entry.event.clone(),
                    validator: self.me,
                    signature: signature.clone(),
                })
            })
            .collect()
    }

    pub fn certified(&self) -> Vec<Certified<E>> {
        self.entries
            .values()
            .filter(|entry| entry.signatures.len() >= self.set.quorum())
            .filter_map(|entry| {
                Some(Certified {
                    event: entry.event.clone(),
                    signers: entry.signatures.keys().copied().collect(),
                    signature: Signature::aggregate(entry.signatures.values())?,
                })
            })
            .collect()
    }

    pub fn finish(&mut self, id: Hash) {
        self.entries.remove(&id);
        self.finished.insert(id);
    }

    pub fn pending(&self) -> usize {
        self.entries.len()
    }
}
