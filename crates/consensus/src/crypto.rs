use blst::BLST_ERROR;
use blst::min_pk as bls;
use serde::{Deserialize, Serialize};

use crate::types::{Height, Round, ValidatorId};

const DST: &[u8] = b"BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_";
const POSSESSION_DST: &[u8] = b"BLS_POP_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_";

#[derive(Clone)]
pub struct SecretKey(bls::SecretKey);

impl SecretKey {
    pub fn from_seed(seed: &[u8; 32]) -> Self {
        Self(bls::SecretKey::key_gen(seed, &[]).expect("a 32 byte seed is long enough"))
    }

    pub fn public(&self) -> PublicKey {
        PublicKey(self.0.sk_to_pk())
    }

    pub fn sign(&self, message: &[u8]) -> Signature {
        Signature(self.0.sign(message, DST, &[]).to_bytes().to_vec())
    }

    pub fn prove_possession(&self) -> Signature {
        let key = self.public().to_bytes();
        Signature(self.0.sign(&key, POSSESSION_DST, &[]).to_bytes().to_vec())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PublicKey(bls::PublicKey);

impl PublicKey {
    pub fn to_bytes(&self) -> [u8; 48] {
        self.0.to_bytes()
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        bls::PublicKey::key_validate(bytes).ok().map(Self)
    }

    pub fn verify(&self, message: &[u8], signature: &Signature) -> bool {
        self.verify_with(message, signature, DST)
    }

    pub fn verify_possession(&self, proof: &Signature) -> bool {
        self.verify_with(&self.to_bytes(), proof, POSSESSION_DST)
    }

    fn verify_with(&self, message: &[u8], signature: &Signature, dst: &[u8]) -> bool {
        let Ok(signature) = bls::Signature::from_bytes(&signature.0) else {
            return false;
        };
        signature.verify(true, message, dst, &[], &self.0, false) == BLST_ERROR::BLST_SUCCESS
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
pub struct Signature(#[serde(with = "serde_bytes")] Vec<u8>);

impl Signature {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn aggregate<'a>(signatures: impl IntoIterator<Item = &'a Signature>) -> Option<Self> {
        let parsed: Vec<bls::Signature> = signatures
            .into_iter()
            .map(|s| bls::Signature::from_bytes(&s.0).ok())
            .collect::<Option<_>>()?;
        let refs: Vec<&bls::Signature> = parsed.iter().collect();
        let aggregate = bls::AggregateSignature::aggregate(&refs, true).ok()?;
        Some(Self(aggregate.to_signature().to_bytes().to_vec()))
    }

    pub fn verify_aggregate(&self, keys: &[&PublicKey], message: &[u8]) -> bool {
        let Ok(signature) = bls::Signature::from_bytes(&self.0) else {
            return false;
        };
        let keys: Vec<&bls::PublicKey> = keys.iter().map(|k| &k.0).collect();
        !keys.is_empty()
            && signature.fast_aggregate_verify(true, message, DST, &keys)
                == BLST_ERROR::BLST_SUCCESS
    }
}

#[derive(Clone, Debug)]
pub struct ValidatorSet {
    keys: Vec<PublicKey>,
}

impl ValidatorSet {
    pub fn new(validators: &[(PublicKey, Signature)]) -> Option<Self> {
        if validators.is_empty() || validators.len() > u16::MAX as usize {
            return None;
        }
        validators
            .iter()
            .all(|(key, proof)| key.verify_possession(proof))
            .then(|| Self {
                keys: validators.iter().map(|(key, _)| *key).collect(),
            })
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn ids(&self) -> impl Iterator<Item = ValidatorId> {
        (0..self.keys.len() as u16).map(ValidatorId)
    }

    pub fn key(&self, id: ValidatorId) -> Option<&PublicKey> {
        self.keys.get(id.0 as usize)
    }

    pub fn quorum(&self) -> usize {
        self.keys.len() * 2 / 3 + 1
    }

    pub fn one_honest(&self) -> usize {
        self.keys.len() / 3 + 1
    }

    pub fn proposer(&self, height: Height, round: Round) -> ValidatorId {
        ValidatorId(((height + round as u64) % self.keys.len() as u64) as u16)
    }

    pub fn verify(&self, id: ValidatorId, message: &[u8], signature: &Signature) -> bool {
        self.key(id)
            .is_some_and(|key| key.verify(message, signature))
    }

    pub fn verify_quorum(
        &self,
        signers: &[ValidatorId],
        message: &[u8],
        signature: &Signature,
    ) -> bool {
        if signers.len() < self.quorum() || !signers.windows(2).all(|w| w[0] < w[1]) {
            return false;
        }
        let Some(keys) = signers
            .iter()
            .map(|id| self.key(*id))
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        signature.verify_aggregate(&keys, message)
    }
}
