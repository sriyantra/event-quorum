use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::crypto::{SecretKey, Signature, ValidatorSet};
use crate::types::{
    Commit, Hash, Height, Message, Proposal, Round, ValidatorId, Value, Vote, VoteKind,
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub enum Step {
    Propose,
    Prevote,
    Precommit,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Timeout {
    pub height: Height,
    pub round: Round,
    pub step: Step,
}

#[derive(Clone, Debug)]
pub enum Input<V> {
    Proposal { proposal: Proposal<V>, valid: bool },
    Vote(Vote),
    Timeout(Timeout),
    Value { round: Round, value: V },
}

#[derive(Clone, Debug)]
pub enum Output<V> {
    Broadcast(Message<V>),
    Schedule(Timeout),
    GetValue { height: Height, round: Round },
    Decided { value: V, commit: Commit },
    Equivocation(Box<Vote>, Box<Vote>),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Snapshot<V> {
    pub height: Height,
    pub round: Round,
    pub step: Step,
    pub locked: Option<(V, Round)>,
    pub valid: Option<(V, Round)>,
    pub votes: Vec<Vote>,
}

struct Received<V> {
    proposal: Proposal<V>,
    id: Hash,
    valid: bool,
}

const MAX_CONFLICTING_VOTES: usize = 4;

type Tally = BTreeMap<Round, BTreeMap<ValidatorId, Vec<Vote>>>;

pub struct Machine<V> {
    me: ValidatorId,
    key: SecretKey,
    set: Arc<ValidatorSet>,
    height: Height,
    round: Round,
    step: Step,
    locked: Option<(V, Round)>,
    valid: Option<(V, Round)>,
    decided: bool,
    awaiting_value: bool,
    proposals: BTreeMap<Round, Received<V>>,
    prevotes: Tally,
    precommits: Tally,
    prevote_timeouts: BTreeSet<Round>,
    precommit_timeouts: BTreeSet<Round>,
    polka_seen: BTreeSet<Round>,
    highest: BTreeMap<ValidatorId, Round>,
}

impl<V: Value> Machine<V> {
    pub fn new(me: ValidatorId, key: SecretKey, set: Arc<ValidatorSet>, height: Height) -> Self {
        Self::restore(
            me,
            key,
            set,
            Snapshot {
                height,
                round: 0,
                step: Step::Propose,
                locked: None,
                valid: None,
                votes: Vec::new(),
            },
        )
    }

    pub fn restore(
        me: ValidatorId,
        key: SecretKey,
        set: Arc<ValidatorSet>,
        snapshot: Snapshot<V>,
    ) -> Self {
        let mut prevotes = Tally::new();
        let mut precommits = Tally::new();
        for vote in snapshot.votes {
            let tally = match vote.kind {
                VoteKind::Prevote => &mut prevotes,
                VoteKind::Precommit => &mut precommits,
            };
            tally.entry(vote.round).or_default().insert(me, vec![vote]);
        }
        Self {
            me,
            key,
            set,
            height: snapshot.height,
            round: snapshot.round,
            step: snapshot.step,
            locked: snapshot.locked,
            valid: snapshot.valid,
            decided: false,
            awaiting_value: false,
            proposals: BTreeMap::new(),
            prevotes,
            precommits,
            prevote_timeouts: BTreeSet::new(),
            precommit_timeouts: BTreeSet::new(),
            polka_seen: BTreeSet::new(),
            highest: BTreeMap::new(),
        }
    }

    pub fn snapshot(&self) -> Snapshot<V> {
        Snapshot {
            height: self.height,
            round: self.round,
            step: self.step,
            locked: self.locked.clone(),
            valid: self.valid.clone(),
            votes: [&self.prevotes, &self.precommits]
                .into_iter()
                .flat_map(|tally| tally.values())
                .filter_map(|votes| votes.get(&self.me))
                .flatten()
                .cloned()
                .collect(),
        }
    }

    pub fn height(&self) -> Height {
        self.height
    }

    pub fn round(&self) -> Round {
        self.round
    }

    pub fn step(&self) -> Step {
        self.step
    }

    pub fn start(&mut self) -> Vec<Output<V>> {
        let mut out = Vec::new();
        match self.step {
            Step::Propose => self.start_round(self.round, &mut out),
            Step::Prevote => {
                self.prevote_timeouts.insert(self.round);
                out.push(Output::Schedule(self.timeout(Step::Prevote)));
            }
            Step::Precommit => {
                self.precommit_timeouts.insert(self.round);
                out.push(Output::Schedule(self.timeout(Step::Precommit)));
            }
        }
        out
    }

    pub fn handle(&mut self, input: Input<V>) -> Vec<Output<V>> {
        let mut out = Vec::new();
        if self.decided {
            return out;
        }
        match input {
            Input::Proposal { proposal, valid } => self.on_proposal(proposal, valid),
            Input::Vote(vote) => self.on_vote(vote, &mut out),
            Input::Timeout(timeout) => self.on_timeout(timeout, &mut out),
            Input::Value { round, value } => self.on_value(round, value, &mut out),
        }
        while self.advance(&mut out) {}
        out
    }

    pub fn retransmit(&self) -> Vec<Message<V>> {
        let mut messages = Vec::new();
        let current = self.proposals.get(&self.round);
        if let Some(received) = current {
            messages.push(Message::Proposal(received.proposal.clone()));
        }
        let mut rounds = BTreeSet::from([self.round.saturating_sub(1), self.round]);
        rounds.extend(self.locked.iter().map(|(_, round)| *round));
        rounds.extend(self.valid.iter().map(|(_, round)| *round));
        rounds.extend(current.and_then(|received| received.proposal.valid_round));
        for round in rounds {
            for tally in [&self.prevotes, &self.precommits] {
                if let Some(votes) = tally.get(&round) {
                    messages.extend(votes.values().flatten().cloned().map(Message::Vote));
                }
            }
        }
        messages
    }

    fn timeout(&self, step: Step) -> Timeout {
        Timeout {
            height: self.height,
            round: self.round,
            step,
        }
    }

    fn start_round(&mut self, round: Round, out: &mut Vec<Output<V>>) {
        self.round = round;
        self.step = Step::Propose;
        self.awaiting_value = false;
        if self.set.proposer(self.height, round) != self.me {
            out.push(Output::Schedule(self.timeout(Step::Propose)));
            return;
        }
        match self.valid.clone() {
            Some((value, valid_round)) => self.propose(value, Some(valid_round), out),
            None => {
                self.awaiting_value = true;
                out.push(Output::GetValue {
                    height: self.height,
                    round,
                });
            }
        }
    }

    fn propose(&mut self, value: V, valid_round: Option<Round>, out: &mut Vec<Output<V>>) {
        let id = value.id();
        let bytes = Proposal::<V>::sign_bytes(self.height, self.round, valid_round, &id);
        let proposal = Proposal {
            height: self.height,
            round: self.round,
            value,
            valid_round,
            proposer: self.me,
            signature: self.key.sign(&bytes),
        };
        out.push(Output::Broadcast(Message::Proposal(proposal.clone())));
        self.proposals.insert(
            self.round,
            Received {
                proposal,
                id,
                valid: true,
            },
        );
    }

    fn cast(&mut self, kind: VoteKind, value: Option<Hash>, out: &mut Vec<Output<V>>) {
        let bytes = Vote::sign_bytes(self.height, self.round, kind, value);
        let vote = Vote {
            height: self.height,
            round: self.round,
            kind,
            value,
            validator: self.me,
            signature: self.key.sign(&bytes),
        };
        let tally = match kind {
            VoteKind::Prevote => &mut self.prevotes,
            VoteKind::Precommit => &mut self.precommits,
        };
        tally
            .entry(self.round)
            .or_default()
            .insert(self.me, vec![vote.clone()]);
        self.step = match kind {
            VoteKind::Prevote => Step::Prevote,
            VoteKind::Precommit => Step::Precommit,
        };
        out.push(Output::Broadcast(Message::Vote(vote)));
    }

    fn on_proposal(&mut self, proposal: Proposal<V>, valid: bool) {
        if proposal.height != self.height
            || proposal.proposer != self.set.proposer(self.height, proposal.round)
            || self.proposals.contains_key(&proposal.round)
        {
            return;
        }
        let id = proposal.value.id();
        let bytes =
            Proposal::<V>::sign_bytes(proposal.height, proposal.round, proposal.valid_round, &id);
        if !self
            .set
            .verify(proposal.proposer, &bytes, &proposal.signature)
        {
            return;
        }
        self.saw(proposal.proposer, proposal.round);
        self.proposals.insert(
            proposal.round,
            Received {
                proposal,
                id,
                valid,
            },
        );
    }

    fn saw(&mut self, validator: ValidatorId, round: Round) {
        let highest = self.highest.entry(validator).or_insert(round);
        *highest = (*highest).max(round);
    }

    fn on_vote(&mut self, vote: Vote, out: &mut Vec<Output<V>>) {
        if vote.height != self.height {
            return;
        }
        let tally = match vote.kind {
            VoteKind::Prevote => &mut self.prevotes,
            VoteKind::Precommit => &mut self.precommits,
        };
        let votes = tally
            .entry(vote.round)
            .or_default()
            .entry(vote.validator)
            .or_default();
        if votes.iter().any(|earlier| earlier.value == vote.value)
            || votes.len() >= MAX_CONFLICTING_VOTES
            || !vote.verify(&self.set)
        {
            return;
        }
        if let Some(earlier) = votes.first() {
            out.push(Output::Equivocation(
                Box::new(earlier.clone()),
                Box::new(vote.clone()),
            ));
        }
        let (validator, round) = (vote.validator, vote.round);
        votes.push(vote);
        self.saw(validator, round);
    }

    fn on_timeout(&mut self, timeout: Timeout, out: &mut Vec<Output<V>>) {
        if timeout.height != self.height || timeout.round != self.round {
            return;
        }
        match timeout.step {
            Step::Propose if self.step == Step::Propose => {
                self.cast(VoteKind::Prevote, None, out);
            }
            Step::Prevote if self.step == Step::Prevote => {
                self.cast(VoteKind::Precommit, None, out);
            }
            Step::Precommit => self.start_round(self.round + 1, out),
            _ => {}
        }
    }

    fn on_value(&mut self, round: Round, value: V, out: &mut Vec<Output<V>>) {
        if self.awaiting_value && round == self.round && self.step == Step::Propose {
            self.awaiting_value = false;
            self.propose(value, None, out);
        }
    }

    fn count(tally: &Tally, round: Round, value: Option<Option<Hash>>) -> usize {
        tally.get(&round).map_or(0, |votes| {
            votes
                .values()
                .filter(|votes| {
                    !votes.is_empty()
                        && value.is_none_or(|wanted| votes.iter().any(|vote| vote.value == wanted))
                })
                .count()
        })
    }

    fn advance(&mut self, out: &mut Vec<Output<V>>) -> bool {
        if self.decided {
            return false;
        }
        let quorum = self.set.quorum();

        if let Some(commit) = self.find_commit(quorum) {
            let value = self.proposals[&commit.round].proposal.value.clone();
            self.decided = true;
            out.push(Output::Decided { value, commit });
            return false;
        }

        if let Some(round) = self.round_to_skip_to() {
            self.start_round(round, out);
            return true;
        }

        let round = self.round;
        let current = self
            .proposals
            .get(&round)
            .map(|r| (r.id, r.valid, r.proposal.valid_round));

        if self.step == Step::Propose
            && let Some((id, valid, valid_round)) = current
        {
            let locked = self
                .locked
                .as_ref()
                .map(|(value, round)| (value.id(), *round));
            let accept = match valid_round {
                None => Some(valid && locked.is_none_or(|(locked_id, _)| locked_id == id)),
                Some(earlier)
                    if earlier < round
                        && Self::count(&self.prevotes, earlier, Some(Some(id))) >= quorum =>
                {
                    Some(
                        valid
                            && locked.is_none_or(|(locked_id, locked_round)| {
                                locked_round <= earlier || locked_id == id
                            }),
                    )
                }
                Some(_) => None,
            };
            if let Some(accept) = accept {
                self.cast(VoteKind::Prevote, accept.then_some(id), out);
                return true;
            }
        }

        if self.step >= Step::Prevote
            && let Some((id, true, _)) = current
            && !self.polka_seen.contains(&round)
            && Self::count(&self.prevotes, round, Some(Some(id))) >= quorum
        {
            self.polka_seen.insert(round);
            let value = self.proposals[&round].proposal.value.clone();
            if self.step == Step::Prevote {
                self.locked = Some((value.clone(), round));
                self.cast(VoteKind::Precommit, Some(id), out);
            }
            self.valid = Some((value, round));
            return true;
        }

        if self.step == Step::Prevote && Self::count(&self.prevotes, round, Some(None)) >= quorum {
            self.cast(VoteKind::Precommit, None, out);
            return true;
        }

        if self.step == Step::Prevote
            && Self::count(&self.prevotes, round, None) >= quorum
            && self.prevote_timeouts.insert(round)
        {
            out.push(Output::Schedule(self.timeout(Step::Prevote)));
            return true;
        }

        if Self::count(&self.precommits, round, None) >= quorum
            && self.precommit_timeouts.insert(round)
        {
            out.push(Output::Schedule(self.timeout(Step::Precommit)));
            return true;
        }

        false
    }

    fn find_commit(&self, quorum: usize) -> Option<Commit> {
        for (round, received) in &self.proposals {
            if !received.valid {
                continue;
            }
            let Some(votes) = self.precommits.get(round) else {
                continue;
            };
            let matching: Vec<&Vote> = votes
                .values()
                .filter_map(|votes| votes.iter().find(|vote| vote.value == Some(received.id)))
                .collect();
            if matching.len() < quorum {
                continue;
            }
            let signature = Signature::aggregate(matching.iter().map(|vote| &vote.signature))?;
            return Some(Commit {
                height: self.height,
                round: *round,
                value: received.id,
                signers: matching.iter().map(|vote| vote.validator).collect(),
                signature,
            });
        }
        None
    }

    fn round_to_skip_to(&self) -> Option<Round> {
        let mut rounds: Vec<Round> = self
            .highest
            .iter()
            .filter(|(validator, _)| **validator != self.me)
            .map(|(_, round)| *round)
            .collect();
        rounds.sort_unstable_by(|a, b| b.cmp(a));
        rounds
            .get(self.set.one_honest() - 1)
            .copied()
            .filter(|round| *round > self.round)
    }
}
