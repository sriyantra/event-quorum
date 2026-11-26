use serde::{Deserialize, Serialize};

use crate::crypto::{Signature, ValidatorSet};

pub type Height = u64;
pub type Round = u32;
pub type Hash = [u8; 32];

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct ValidatorId(pub u16);

pub trait Value: Clone {
    fn id(&self) -> Hash;
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub enum VoteKind {
    Prevote,
    Precommit,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Vote {
    pub height: Height,
    pub round: Round,
    pub kind: VoteKind,
    pub value: Option<Hash>,
    pub validator: ValidatorId,
    pub signature: Signature,
}

impl Vote {
    pub fn sign_bytes(
        height: Height,
        round: Round,
        kind: VoteKind,
        value: Option<Hash>,
    ) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(46);
        bytes.push(match kind {
            VoteKind::Prevote => 1,
            VoteKind::Precommit => 2,
        });
        bytes.extend_from_slice(&height.to_le_bytes());
        bytes.extend_from_slice(&round.to_le_bytes());
        match value {
            Some(id) => {
                bytes.push(1);
                bytes.extend_from_slice(&id);
            }
            None => bytes.push(0),
        }
        bytes
    }

    pub fn verify(&self, set: &ValidatorSet) -> bool {
        let bytes = Self::sign_bytes(self.height, self.round, self.kind, self.value);
        set.verify(self.validator, &bytes, &self.signature)
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Proposal<V> {
    pub height: Height,
    pub round: Round,
    pub value: V,
    pub valid_round: Option<Round>,
    pub proposer: ValidatorId,
    pub signature: Signature,
}

impl<V> Proposal<V> {
    pub fn sign_bytes(
        height: Height,
        round: Round,
        valid_round: Option<Round>,
        value: &Hash,
    ) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(50);
        bytes.push(3);
        bytes.extend_from_slice(&height.to_le_bytes());
        bytes.extend_from_slice(&round.to_le_bytes());
        match valid_round {
            Some(round) => {
                bytes.push(1);
                bytes.extend_from_slice(&round.to_le_bytes());
            }
            None => bytes.push(0),
        }
        bytes.extend_from_slice(value);
        bytes
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Message<V> {
    Proposal(Proposal<V>),
    Vote(Vote),
}

impl<V> Message<V> {
    pub fn height(&self) -> Height {
        match self {
            Message::Proposal(proposal) => proposal.height,
            Message::Vote(vote) => vote.height,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Commit {
    pub height: Height,
    pub round: Round,
    pub value: Hash,
    pub signers: Vec<ValidatorId>,
    pub signature: Signature,
}

impl Commit {
    pub fn verify(&self, set: &ValidatorSet) -> bool {
        let bytes = Vote::sign_bytes(
            self.height,
            self.round,
            VoteKind::Precommit,
            Some(self.value),
        );
        set.verify_quorum(&self.signers, &bytes, &self.signature)
    }
}
