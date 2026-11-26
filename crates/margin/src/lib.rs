use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use consensus::{Hash, Height, SecretKey, Signature, ValidatorId, ValidatorSet};
use cross_venue_margin::config::collateral_haircut;
use cross_venue_margin::engine::{AccountId, Engine, EngineError, Event};
use cross_venue_margin::risk::{
    CollateralRule, MarginTable, MarketId, Schedule, Side, Thresholds, Venue,
};
use cross_venue_margin::venue;
use node::App;
use node::attest::{Attestation, Certified, Pool};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub mod watch;

pub const MAX_VOTE_AGE_MS: u64 = 5_000;
pub const MAX_VOTE_AHEAD_MS: u64 = 500;
pub const MAX_EVENTS_PER_BLOCK: usize = 256;

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum External {
    AccountOpened {
        reference: String,
        collateral: Decimal,
    },
    Deposited {
        reference: String,
        account: AccountId,
        asset: String,
        amount: Decimal,
    },
    Filled {
        reference: String,
        account: AccountId,
        market: MarketId,
        side: Side,
        size: Decimal,
        px: Decimal,
    },
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct PriceVote {
    pub market: MarketId,
    pub px: Decimal,
    pub at: u64,
    pub validator: ValidatorId,
    pub signature: Signature,
}

impl PriceVote {
    fn sign_bytes(market: &MarketId, px: Decimal, at: u64) -> Vec<u8> {
        let mut bytes = vec![5];
        bytes.extend(rmp_serde::to_vec(&(market, px, at)).expect("a price vote encodes"));
        bytes
    }

    pub fn verify(&self, set: &ValidatorSet) -> bool {
        let bytes = Self::sign_bytes(&self.market, self.px, self.at);
        set.verify(self.validator, &bytes, &self.signature)
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Payload {
    pub events: Vec<Certified<External>>,
    pub marks: Vec<Vec<PriceVote>>,
}

#[derive(Serialize, Deserialize)]
enum Gossip {
    Attestation(Attestation<External>),
    Price(PriceVote),
}

pub fn markets(coins: &[String]) -> Vec<MarketId> {
    let mut markets = Vec::new();
    for coin in coins {
        markets.push(MarketId::new(Venue::Hyperliquid, coin.as_str()));
        if venue::okx::instrument(coin).is_some() {
            markets.push(MarketId::new(Venue::Okx, coin.as_str()));
        }
    }
    markets
}

pub fn engine(coins: &[String]) -> Engine {
    let mut schedule = Schedule::new();
    for market in markets(coins) {
        let (table, fee): (Option<MarginTable>, Decimal) = match market.venue {
            Venue::Hyperliquid => (
                venue::hyperliquid::maintenance_table(&market.coin).map(Into::into),
                venue::hyperliquid::TAKER_FEE,
            ),
            Venue::Okx => (
                venue::okx::maintenance_table(&market.coin).map(Into::into),
                venue::okx::TAKER_FEE,
            ),
        };
        if let Some(table) = table {
            schedule.insert(market.clone(), table);
            schedule
                .set_fee(market, fee)
                .expect("venue fees are below one");
        }
    }
    for coin in coins {
        if let Some(haircut) = collateral_haircut(coin) {
            let price = MarketId::new(Venue::Hyperliquid, coin.as_str());
            let rule = CollateralRule::new(price, haircut).expect("built-in haircuts are valid");
            schedule.insert_collateral(coin.as_str(), rule);
        }
    }
    schedule
        .set_hedge_rate(Some(Decimal::new(25, 4)))
        .expect("the hedge rate is between zero and one");
    let thresholds = Thresholds::new(Decimal::new(15, 1)).expect("the multiple is above one");
    Engine::new(schedule, thresholds)
}

fn in_window(at: u64, time: u64) -> bool {
    at + MAX_VOTE_AGE_MS >= time && at <= time + MAX_VOTE_AHEAD_MS
}

pub fn median(votes: &[PriceVote]) -> Option<Decimal> {
    let mut prices: Vec<Decimal> = votes.iter().map(|vote| vote.px).collect();
    prices.sort_unstable();
    prices.get(prices.len().checked_sub(1)? / 2).copied()
}

pub struct MarginApp {
    me: ValidatorId,
    key: SecretKey,
    set: Arc<ValidatorSet>,
    engine: Engine,
    markets: BTreeSet<MarketId>,
    pool: Pool<External>,
    votes: BTreeMap<MarketId, BTreeMap<ValidatorId, PriceVote>>,
    applied: BTreeSet<Hash>,
    marked_at: BTreeMap<(MarketId, ValidatorId), u64>,
    marks: BTreeMap<MarketId, Decimal>,
    rejected: Vec<String>,
    hash: Hash,
}

impl MarginApp {
    pub fn new(me: ValidatorId, key: SecretKey, set: Arc<ValidatorSet>, coins: &[String]) -> Self {
        Self {
            me,
            key: key.clone(),
            set: Arc::clone(&set),
            engine: engine(coins),
            markets: markets(coins).into_iter().collect(),
            pool: Pool::new(me, key, set),
            votes: BTreeMap::new(),
            applied: BTreeSet::new(),
            marked_at: BTreeMap::new(),
            marks: BTreeMap::new(),
            rejected: Vec::new(),
            hash: [0; 32],
        }
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    pub fn mark(&self, market: &MarketId) -> Option<Decimal> {
        self.marks.get(market).copied()
    }

    pub fn marks(&self) -> &BTreeMap<MarketId, Decimal> {
        &self.marks
    }

    pub fn applied(&self) -> usize {
        self.applied.len()
    }

    pub fn rejected(&self) -> &[String] {
        &self.rejected
    }

    pub fn pending(&self) -> usize {
        self.pool.pending()
    }

    pub fn observe(&mut self, event: External) {
        self.pool.observe(event);
    }

    pub fn observe_mark(&mut self, market: MarketId, px: Decimal, now: u64) {
        if !self.markets.contains(&market) || px <= Decimal::ZERO {
            return;
        }
        let signature = self.key.sign(&PriceVote::sign_bytes(&market, px, now));
        let vote = PriceVote {
            market: market.clone(),
            px,
            at: now,
            validator: self.me,
            signature,
        };
        self.votes.entry(market).or_default().insert(self.me, vote);
    }

    fn ready(&self, event: &External) -> bool {
        match event {
            External::AccountOpened { .. } => true,
            External::Deposited { account, .. } | External::Filled { account, .. } => {
                self.engine.view(*account).is_some()
            }
        }
    }

    fn execute(&mut self, event: &External, time: u64) -> Result<Vec<Event>, EngineError> {
        match event {
            External::AccountOpened { collateral, .. } => self
                .engine
                .create_account(*collateral, time)
                .map(|(_, events)| events),
            External::Deposited {
                account,
                asset,
                amount,
                ..
            } => self.engine.deposit(*account, asset, *amount, time),
            External::Filled {
                account,
                market,
                side,
                size,
                px,
                ..
            } => self
                .engine
                .record_fill(*account, market.clone(), *side, *size, *px, time),
        }
    }

    fn valid_marks(&self, group: &[PriceVote], time: u64) -> bool {
        let Some(market) = group.first().map(|vote| &vote.market) else {
            return false;
        };
        let mut validators = BTreeSet::new();
        self.markets.contains(market)
            && group.len() >= self.set.quorum()
            && group.iter().any(|vote| vote.at > self.last_vote(vote))
            && group.iter().all(|vote| {
                &vote.market == market
                    && vote.px > Decimal::ZERO
                    && in_window(vote.at, time)
                    && vote.at >= self.last_vote(vote)
                    && validators.insert(vote.validator)
                    && vote.verify(&self.set)
            })
    }

    fn last_vote(&self, vote: &PriceVote) -> u64 {
        self.marked_at
            .get(&(vote.market.clone(), vote.validator))
            .copied()
            .unwrap_or(0)
    }
}

impl App for MarginApp {
    type Payload = Payload;

    fn propose(&mut self, _height: Height, time: u64) -> Payload {
        let events = self
            .pool
            .certified()
            .into_iter()
            .filter(|certified| {
                !self.applied.contains(&certified.id()) && self.ready(&certified.event)
            })
            .take(MAX_EVENTS_PER_BLOCK)
            .collect();
        let quorum = self.set.quorum();
        let marks = self
            .votes
            .values()
            .filter_map(|votes| {
                let fresh: Vec<PriceVote> = votes
                    .values()
                    .filter(|vote| in_window(vote.at, time) && vote.at >= self.last_vote(vote))
                    .cloned()
                    .collect();
                let news = fresh.iter().any(|vote| vote.at > self.last_vote(vote));
                (fresh.len() >= quorum && news).then_some(fresh)
            })
            .collect();
        Payload { events, marks }
    }

    fn validate(&self, _height: Height, time: u64, payload: &Payload) -> bool {
        let mut events = BTreeSet::new();
        let mut markets = BTreeSet::new();
        payload.events.len() <= MAX_EVENTS_PER_BLOCK
            && payload.events.iter().all(|certified| {
                let id = certified.id();
                !self.applied.contains(&id)
                    && self.ready(&certified.event)
                    && events.insert(id)
                    && certified.verify(&self.set)
            })
            && payload.marks.iter().all(|group| {
                self.valid_marks(group, time) && markets.insert(group[0].market.clone())
            })
    }

    fn apply(&mut self, _height: Height, time: u64, payload: &Payload) -> Hash {
        let mut emitted = Vec::new();
        let mut rejected = Vec::new();
        for certified in &payload.events {
            let id = certified.id();
            match self.execute(&certified.event, time) {
                Ok(events) => emitted.extend(events),
                Err(error) => rejected.push(error.to_string()),
            }
            self.applied.insert(id);
            self.pool.finish(id);
        }
        for group in &payload.marks {
            let Some(px) = median(group) else {
                continue;
            };
            let market = group[0].market.clone();
            emitted.extend(self.engine.set_mark(market.clone(), Some(px), time));
            self.marks.insert(market.clone(), px);
            for vote in group {
                self.marked_at
                    .insert((market.clone(), vote.validator), vote.at);
            }
        }

        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.hash);
        hasher.update(&serde_json::to_vec(&emitted).expect("engine events encode"));
        hasher.update(&serde_json::to_vec(&rejected).expect("strings encode"));
        self.hash = hasher.finalize().into();
        self.rejected.extend(rejected);
        self.hash
    }

    fn receive(&mut self, bytes: &[u8]) {
        match rmp_serde::from_slice(bytes) {
            Ok(Gossip::Attestation(attestation)) => self.pool.receive(attestation),
            Ok(Gossip::Price(vote)) => {
                let newer = self
                    .votes
                    .get(&vote.market)
                    .and_then(|votes| votes.get(&vote.validator))
                    .is_none_or(|held| held.at < vote.at);
                if newer && self.markets.contains(&vote.market) && vote.verify(&self.set) {
                    self.votes
                        .entry(vote.market.clone())
                        .or_default()
                        .insert(vote.validator, vote);
                }
            }
            Err(_) => {}
        }
    }

    fn gossip(&mut self, now: u64) -> Vec<Vec<u8>> {
        let attestations = self.pool.outgoing().into_iter().map(Gossip::Attestation);
        let prices = self
            .votes
            .values()
            .filter_map(|votes| votes.get(&self.me))
            .filter(|vote| in_window(vote.at, now))
            .cloned()
            .map(Gossip::Price);
        attestations
            .chain(prices)
            .map(|message| rmp_serde::to_vec(&message).expect("gossip encodes"))
            .collect()
    }
}
