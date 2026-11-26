use std::sync::Arc;

use consensus::{
    Commit, Hash, Height, Input, Machine, Message, Output, Round, SecretKey, Snapshot, Step,
    Timeout, ValidatorId, ValidatorSet, Value, Vote,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::storage::Storage;

const MAX_PENDING: usize = 4096;

pub trait App {
    type Payload: Clone + Serialize + DeserializeOwned;

    fn propose(&mut self, height: Height, time: u64) -> Self::Payload;
    fn validate(&self, height: Height, time: u64, payload: &Self::Payload) -> bool;
    fn apply(&mut self, height: Height, time: u64, payload: &Self::Payload) -> Hash;

    fn receive(&mut self, _bytes: &[u8]) {}

    fn gossip(&mut self, _now: u64) -> Vec<Vec<u8>> {
        Vec::new()
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Block<P> {
    pub height: Height,
    pub time: u64,
    pub parent: Hash,
    pub app_hash: Hash,
    pub payload: P,
}

impl<P: Clone + Serialize> Value for Block<P> {
    fn id(&self) -> Hash {
        let bytes = rmp_serde::to_vec(self).expect("a block encodes");
        blake3::hash(&bytes).into()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Msg<P> {
    Consensus(Message<Block<P>>),
    Status { height: Height },
    Decided { block: Block<P>, commit: Commit },
    App(#[serde(with = "serde_bytes")] Vec<u8>),
}

#[derive(Clone, Debug)]
pub enum Effect<P> {
    Broadcast(Msg<P>),
    Send(ValidatorId, Msg<P>),
    Timer { after_ms: u64, wake: Wake },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Wake {
    Consensus(Timeout),
    Start(Height),
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub propose_timeout_ms: u64,
    pub prevote_timeout_ms: u64,
    pub precommit_timeout_ms: u64,
    pub timeout_step_ms: u64,
    pub max_clock_drift_ms: u64,
    pub block_interval_ms: u64,
}

impl Config {
    fn timeout(&self, timeout: &Timeout) -> u64 {
        let base = match timeout.step {
            Step::Propose => self.propose_timeout_ms,
            Step::Prevote => self.prevote_timeout_ms,
            Step::Precommit => self.precommit_timeout_ms,
        };
        base + self.timeout_step_ms * timeout.round as u64
    }
}

type Persisted = (Height, Round, Step, Option<Round>, Option<Round>, usize);

pub struct Core<A: App, S> {
    me: ValidatorId,
    key: SecretKey,
    set: Arc<ValidatorSet>,
    app: A,
    storage: S,
    config: Config,
    machine: Machine<Block<A::Payload>>,
    chain: Vec<(Block<A::Payload>, Commit)>,
    tip: Hash,
    tip_time: u64,
    app_hash: Hash,
    pending: Vec<Message<Block<A::Payload>>>,
    persisted: Option<Persisted>,
    evidence: Vec<(Vote, Vote)>,
    diverged: bool,
    started: bool,
}

impl<A: App, S: Storage<A::Payload>> Core<A, S> {
    pub fn new(
        me: ValidatorId,
        key: SecretKey,
        set: Arc<ValidatorSet>,
        mut app: A,
        storage: S,
        config: Config,
    ) -> Self {
        let chain = storage.blocks();
        let mut app_hash = [0; 32];
        for (block, _) in &chain {
            app_hash = app.apply(block.height, block.time, &block.payload);
        }
        let (tip, tip_time) = chain
            .last()
            .map_or(([0; 32], 0), |(block, _)| (block.id(), block.time));
        let height = chain.len() as Height + 1;

        let snapshot = storage
            .snapshot()
            .and_then(|bytes| rmp_serde::from_slice::<Snapshot<Block<A::Payload>>>(&bytes).ok())
            .filter(|snapshot| snapshot.height == height);
        let machine = match snapshot {
            Some(snapshot) => Machine::restore(me, key.clone(), Arc::clone(&set), snapshot),
            None => Machine::new(me, key.clone(), Arc::clone(&set), height),
        };

        Self {
            me,
            key,
            set,
            app,
            storage,
            config,
            machine,
            chain,
            tip,
            tip_time,
            app_hash,
            pending: Vec::new(),
            persisted: None,
            evidence: Vec::new(),
            diverged: false,
            started: false,
        }
    }

    pub fn id(&self) -> ValidatorId {
        self.me
    }

    pub fn key(&self) -> &SecretKey {
        &self.key
    }

    pub fn validators(&self) -> &Arc<ValidatorSet> {
        &self.set
    }

    pub fn height(&self) -> Height {
        self.machine.height()
    }

    pub fn round(&self) -> Round {
        self.machine.round()
    }

    pub fn committed(&self) -> Height {
        self.chain.len() as Height
    }

    pub fn app_hash(&self) -> Hash {
        self.app_hash
    }

    pub fn app(&self) -> &A {
        &self.app
    }

    pub fn app_mut(&mut self) -> &mut A {
        &mut self.app
    }

    pub fn evidence(&self) -> &[(Vote, Vote)] {
        &self.evidence
    }

    pub fn diverged(&self) -> bool {
        self.diverged
    }

    pub fn start(&mut self, now: u64) -> Vec<Effect<A::Payload>> {
        let mut effects = Vec::new();
        self.begin(now, &mut effects);
        effects
    }

    fn begin(&mut self, now: u64, effects: &mut Vec<Effect<A::Payload>>) {
        self.started = true;
        let outputs = self.machine.start();
        self.persist();
        self.process(outputs, now, effects);
    }

    pub fn on_message(
        &mut self,
        from: ValidatorId,
        msg: Msg<A::Payload>,
        now: u64,
    ) -> Vec<Effect<A::Payload>> {
        let mut effects = Vec::new();
        if self.diverged {
            return effects;
        }
        match msg {
            Msg::Consensus(message) => self.on_consensus(message, now, &mut effects),
            Msg::Status { height } => {
                if let Some((block, commit)) = height
                    .checked_sub(1)
                    .and_then(|index| self.chain.get(index as usize))
                {
                    effects.push(Effect::Send(
                        from,
                        Msg::Decided {
                            block: block.clone(),
                            commit: commit.clone(),
                        },
                    ));
                }
            }
            Msg::Decided { block, commit } => {
                if block.height == self.machine.height()
                    && block.parent == self.tip
                    && commit.height == block.height
                    && commit.value == block.id()
                    && commit.verify(&self.set)
                {
                    self.commit(block, commit, now, &mut effects);
                }
            }
            Msg::App(bytes) => self.app.receive(&bytes),
        }
        effects
    }

    pub fn on_wake(&mut self, wake: Wake, now: u64) -> Vec<Effect<A::Payload>> {
        let mut effects = Vec::new();
        if self.diverged {
            return effects;
        }
        match wake {
            Wake::Consensus(timeout) => self.drive(Input::Timeout(timeout), now, &mut effects),
            Wake::Start(height) => {
                if height == self.machine.height() && !self.started {
                    self.begin(now, &mut effects);
                }
            }
        }
        effects
    }

    pub fn on_tick(&mut self, now: u64) -> Vec<Effect<A::Payload>> {
        let mut effects = Vec::new();
        if self.diverged {
            return effects;
        }
        effects.push(Effect::Broadcast(Msg::Status {
            height: self.machine.height(),
        }));
        for message in self.machine.retransmit() {
            effects.push(Effect::Broadcast(Msg::Consensus(message)));
        }
        for bytes in self.app.gossip(now) {
            effects.push(Effect::Broadcast(Msg::App(bytes)));
        }
        effects
    }

    fn on_consensus(
        &mut self,
        message: Message<Block<A::Payload>>,
        now: u64,
        effects: &mut Vec<Effect<A::Payload>>,
    ) {
        let height = self.machine.height();
        if message.height() == height + 1 {
            if self.pending.len() < MAX_PENDING {
                self.pending.push(message);
            }
            return;
        }
        if message.height() != height {
            return;
        }
        let input = match message {
            Message::Proposal(proposal) => {
                let valid = self.acceptable(&proposal.value, now);
                Input::Proposal { proposal, valid }
            }
            Message::Vote(vote) => Input::Vote(vote),
        };
        self.drive(input, now, effects);
    }

    fn acceptable(&self, block: &Block<A::Payload>, now: u64) -> bool {
        block.height == self.machine.height()
            && block.parent == self.tip
            && block.app_hash == self.app_hash
            && block.time > self.tip_time
            && block.time <= now + self.config.max_clock_drift_ms
            && self.app.validate(block.height, block.time, &block.payload)
    }

    fn drive(
        &mut self,
        input: Input<Block<A::Payload>>,
        now: u64,
        effects: &mut Vec<Effect<A::Payload>>,
    ) {
        let outputs = self.machine.handle(input);
        self.persist();
        self.process(outputs, now, effects);
    }

    fn persist(&mut self) {
        let snapshot = self.machine.snapshot();
        let mark = (
            snapshot.height,
            snapshot.round,
            snapshot.step,
            snapshot.locked.as_ref().map(|(_, round)| *round),
            snapshot.valid.as_ref().map(|(_, round)| *round),
            snapshot.votes.len(),
        );
        if self.persisted != Some(mark) {
            let bytes = rmp_serde::to_vec(&snapshot).expect("a snapshot encodes");
            self.storage.save_snapshot(&bytes);
            self.persisted = Some(mark);
        }
    }

    fn process(
        &mut self,
        outputs: Vec<Output<Block<A::Payload>>>,
        now: u64,
        effects: &mut Vec<Effect<A::Payload>>,
    ) {
        for output in outputs {
            match output {
                Output::Broadcast(message) => {
                    effects.push(Effect::Broadcast(Msg::Consensus(message)));
                }
                Output::Schedule(timeout) => effects.push(Effect::Timer {
                    after_ms: self.config.timeout(&timeout),
                    wake: Wake::Consensus(timeout),
                }),
                Output::GetValue { height, round } => {
                    let time = now.max(self.tip_time + 1);
                    let block = Block {
                        height,
                        time,
                        parent: self.tip,
                        app_hash: self.app_hash,
                        payload: self.app.propose(height, time),
                    };
                    self.drive(
                        Input::Value {
                            round,
                            value: block,
                        },
                        now,
                        effects,
                    );
                }
                Output::Decided { value, commit } => self.commit(value, commit, now, effects),
                Output::Equivocation(first, second) => self.evidence.push((*first, *second)),
            }
        }
    }

    fn commit(
        &mut self,
        block: Block<A::Payload>,
        commit: Commit,
        now: u64,
        effects: &mut Vec<Effect<A::Payload>>,
    ) {
        if block.app_hash != self.app_hash {
            self.diverged = true;
            return;
        }
        self.storage.append(&block, &commit);
        self.app_hash = self.app.apply(block.height, block.time, &block.payload);
        self.tip = block.id();
        self.tip_time = block.time;
        let next = block.height + 1;
        self.chain.push((block, commit));

        self.machine = Machine::new(self.me, self.key.clone(), Arc::clone(&self.set), next);
        self.started = false;
        if self.config.block_interval_ms == 0 {
            self.begin(now, effects);
        } else {
            effects.push(Effect::Timer {
                after_ms: self.config.block_interval_ms,
                wake: Wake::Start(next),
            });
        }

        for message in std::mem::take(&mut self.pending) {
            self.on_consensus(message, now, effects);
        }
    }
}
