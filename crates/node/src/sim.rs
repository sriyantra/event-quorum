use std::collections::BTreeMap;
use std::sync::Arc;

use consensus::{
    Height, Message, Proposal, SecretKey, Timeout, ValidatorId, ValidatorSet, Value, Vote,
};

use crate::core::{App, Block, Config, Core, Effect, Msg};
use crate::storage::{MemStorage, Storage};

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }

    pub fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }
}

#[derive(Clone, Debug)]
pub struct Net {
    pub drop_per_mille: u64,
    pub min_delay_ms: u64,
    pub max_delay_ms: u64,
    groups: Option<Vec<usize>>,
}

enum Event<P> {
    Deliver {
        to: usize,
        from: usize,
        msg: Msg<P>,
    },
    Timeout {
        node: usize,
        life: u32,
        timeout: Timeout,
    },
    Tick {
        node: usize,
        life: u32,
    },
}

pub fn keys(n: usize) -> (Vec<SecretKey>, Arc<ValidatorSet>) {
    let keys: Vec<SecretKey> = (0..n)
        .map(|i| {
            let mut seed = [7u8; 32];
            seed[..8].copy_from_slice(&(i as u64).to_le_bytes());
            SecretKey::from_seed(&seed)
        })
        .collect();
    let validators: Vec<_> = keys
        .iter()
        .map(|key| (key.public(), key.prove_possession()))
        .collect();
    let set = ValidatorSet::new(&validators).expect("generated keys are valid");
    (keys, Arc::new(set))
}

pub type Filter<P> = Box<dyn Fn(usize, usize, &Msg<P>) -> bool>;

pub struct Sim<A: App> {
    pub net: Net,
    pub filter: Option<Filter<A::Payload>>,
    pub rng: Rng,
    now: u64,
    seq: u64,
    tick_ms: u64,
    config: Config,
    keys: Vec<SecretKey>,
    set: Arc<ValidatorSet>,
    make_app: Box<dyn Fn(usize) -> A>,
    nodes: Vec<Option<Core<A, MemStorage<A::Payload>>>>,
    disks: Vec<MemStorage<A::Payload>>,
    lives: Vec<u32>,
    queue: BTreeMap<(u64, u64), Event<A::Payload>>,
    byzantine: Option<usize>,
    started: bool,
}

impl<A: App> Sim<A> {
    pub fn new(
        n: usize,
        seed: u64,
        config: Config,
        make_app: impl Fn(usize) -> A + 'static,
    ) -> Self {
        let (keys, set) = keys(n);
        Self {
            net: Net {
                drop_per_mille: 0,
                min_delay_ms: 1,
                max_delay_ms: 20,
                groups: None,
            },
            filter: None,
            rng: Rng::new(seed),
            now: 0,
            seq: 0,
            tick_ms: 200,
            config,
            keys,
            set,
            make_app: Box::new(make_app),
            nodes: (0..n).map(|_| None).collect(),
            disks: (0..n).map(|_| MemStorage::default()).collect(),
            lives: vec![0; n],
            queue: BTreeMap::new(),
            byzantine: None,
            started: false,
        }
    }

    pub fn now(&self) -> u64 {
        self.now
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn node(&self, node: usize) -> Option<&Core<A, MemStorage<A::Payload>>> {
        self.nodes[node].as_ref()
    }

    pub fn node_mut(&mut self, node: usize) -> Option<&mut Core<A, MemStorage<A::Payload>>> {
        self.nodes[node].as_mut()
    }

    pub fn chain(&self, node: usize) -> Vec<(Block<A::Payload>, consensus::Commit)> {
        self.disks[node].blocks()
    }

    pub fn committed(&self, node: usize) -> Height {
        self.disks[node].blocks().len() as Height
    }

    pub fn min_committed(&self) -> Height {
        (0..self.len())
            .map(|n| self.committed(n))
            .min()
            .unwrap_or(0)
    }

    pub fn max_committed(&self) -> Height {
        (0..self.len())
            .map(|n| self.committed(n))
            .max()
            .unwrap_or(0)
    }

    pub fn equivocate(&mut self, node: usize) {
        self.byzantine = Some(node);
    }

    pub fn partition(&mut self, groups: &[&[usize]]) {
        let mut of = vec![usize::MAX; self.len()];
        for (group, members) in groups.iter().enumerate() {
            for member in *members {
                of[*member] = group;
            }
        }
        self.net.groups = Some(of);
    }

    pub fn heal(&mut self) {
        self.net.groups = None;
    }

    pub fn crash(&mut self, node: usize) {
        self.nodes[node] = None;
        self.lives[node] += 1;
    }

    pub fn restart(&mut self, node: usize) {
        if self.nodes[node].is_some() {
            return;
        }
        let mut core = Core::new(
            ValidatorId(node as u16),
            self.keys[node].clone(),
            Arc::clone(&self.set),
            (self.make_app)(node),
            self.disks[node].clone(),
            self.config,
        );
        let effects = core.start(self.now);
        self.nodes[node] = Some(core);
        self.route(node, effects);
        let first_tick = self.now + self.rng.between(1, self.tick_ms);
        let life = self.lives[node];
        self.schedule(first_tick, Event::Tick { node, life });
    }

    pub fn run_for(&mut self, ms: u64) {
        let end = self.now + ms;
        self.run_until(end, |_| false);
        self.now = end;
    }

    pub fn run_until(&mut self, deadline: u64, done: impl Fn(&Self) -> bool) -> bool {
        if !self.started {
            self.started = true;
            for node in 0..self.len() {
                self.restart(node);
            }
        }
        loop {
            if done(self) {
                return true;
            }
            let Some((&(at, seq), _)) = self.queue.first_key_value() else {
                return false;
            };
            if at > deadline {
                return false;
            }
            let event = self
                .queue
                .remove(&(at, seq))
                .expect("the key was just read");
            self.now = at;
            self.step(event);
        }
    }

    pub fn check_agreement(&self) -> Result<(), String> {
        let chains: Vec<_> = self.disks.iter().map(|disk| disk.blocks()).collect();
        let longest = chains
            .iter()
            .max_by_key(|chain| chain.len())
            .expect("there is at least one node");
        for (node, chain) in chains.iter().enumerate() {
            for (index, (block, commit)) in chain.iter().enumerate() {
                if block.id() != longest[index].0.id() {
                    return Err(format!("node {node} differs at height {}", index + 1));
                }
                if !commit.verify(&self.set) || commit.value != block.id() {
                    return Err(format!(
                        "node {node} has a bad commit at height {}",
                        index + 1
                    ));
                }
            }
        }
        for (node, core) in self.nodes.iter().enumerate() {
            if core.as_ref().is_some_and(|core| core.diverged()) {
                return Err(format!("node {node} reports a different application state"));
            }
        }
        Ok(())
    }

    fn schedule(&mut self, at: u64, event: Event<A::Payload>) {
        self.seq += 1;
        self.queue.insert((at, self.seq), event);
    }

    fn step(&mut self, event: Event<A::Payload>) {
        let now = self.now;
        match event {
            Event::Deliver { to, from, msg } => {
                if let Some(core) = self.nodes[to].as_mut() {
                    let effects = core.on_message(ValidatorId(from as u16), msg, now);
                    self.route(to, effects);
                }
            }
            Event::Timeout {
                node,
                life,
                timeout,
            } => {
                if self.lives[node] == life
                    && let Some(core) = self.nodes[node].as_mut()
                {
                    let effects = core.on_timeout(timeout, now);
                    self.route(node, effects);
                }
            }
            Event::Tick { node, life } => {
                if self.lives[node] == life
                    && let Some(core) = self.nodes[node].as_mut()
                {
                    let effects = core.on_tick(now);
                    self.route(node, effects);
                    self.schedule(now + self.tick_ms, Event::Tick { node, life });
                }
            }
        }
    }

    fn route(&mut self, from: usize, effects: Vec<Effect<A::Payload>>) {
        for effect in effects {
            match effect {
                Effect::Timer { after_ms, timeout } => {
                    let life = self.lives[from];
                    self.schedule(
                        self.now + after_ms,
                        Event::Timeout {
                            node: from,
                            life,
                            timeout,
                        },
                    );
                }
                Effect::Send(to, msg) => self.send(from, to.0 as usize, msg),
                Effect::Broadcast(msg) => {
                    let forged = (self.byzantine == Some(from))
                        .then(|| self.forge(from, &msg))
                        .flatten();
                    for to in (0..self.len()).filter(|to| *to != from) {
                        let msg = match &forged {
                            Some(forged) if self.rng.below(2) == 1 => forged.clone(),
                            _ => msg.clone(),
                        };
                        self.send(from, to, msg);
                    }
                }
            }
        }
    }

    fn send(&mut self, from: usize, to: usize, msg: Msg<A::Payload>) {
        if let Some(groups) = &self.net.groups
            && groups[from] != groups[to]
        {
            return;
        }
        if self
            .filter
            .as_ref()
            .is_some_and(|deliver| !deliver(from, to, &msg))
        {
            return;
        }
        if self.rng.below(1000) < self.net.drop_per_mille {
            return;
        }
        let delay = self
            .rng
            .between(self.net.min_delay_ms, self.net.max_delay_ms);
        self.schedule(self.now + delay, Event::Deliver { to, from, msg });
    }

    fn forge(&self, node: usize, msg: &Msg<A::Payload>) -> Option<Msg<A::Payload>> {
        let key = &self.keys[node];
        let Msg::Consensus(message) = msg else {
            return None;
        };
        Some(Msg::Consensus(match message {
            Message::Vote(vote) => {
                let value = match vote.value {
                    Some(_) => None,
                    None => Some([0xbd; 32]),
                };
                let bytes = Vote::sign_bytes(vote.height, vote.round, vote.kind, value);
                Message::Vote(Vote {
                    value,
                    signature: key.sign(&bytes),
                    ..vote.clone()
                })
            }
            Message::Proposal(proposal) => {
                let value = Block {
                    time: proposal.value.time + 1,
                    ..proposal.value.clone()
                };
                let bytes = Proposal::<Block<A::Payload>>::sign_bytes(
                    proposal.height,
                    proposal.round,
                    proposal.valid_round,
                    &value.id(),
                );
                Message::Proposal(Proposal {
                    value,
                    signature: key.sign(&bytes),
                    ..proposal.clone()
                })
            }
        }))
    }
}
