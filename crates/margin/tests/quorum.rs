use consensus::ValidatorId;
use cross_venue_margin::engine::AccountId;
use cross_venue_margin::risk::{MarketId, Side, Venue};
use margin_quorum::{External, MarginApp};
use node::Config;
use node::sim::{Sim, keys};
use rust_decimal::Decimal;
use serde_json::Value;

const NODES: usize = 4;

fn sim(seed: u64) -> Sim<MarginApp> {
    let config = Config {
        block_interval_ms: 100,
        propose_timeout_ms: 300,
        prevote_timeout_ms: 150,
        precommit_timeout_ms: 150,
        timeout_step_ms: 100,
        max_clock_drift_ms: 500,
    };
    let mut sim = Sim::new(NODES, seed, config, |node| {
        let (keys, set) = keys(NODES);
        MarginApp::new(
            ValidatorId(node as u16),
            keys[node].clone(),
            set,
            &["BTC".to_string()],
        )
    });
    sim.run_for(1);
    sim
}

fn hl() -> MarketId {
    MarketId::new(Venue::Hyperliquid, "BTC")
}

fn okx() -> MarketId {
    MarketId::new(Venue::Okx, "BTC")
}

fn observe(sim: &mut Sim<MarginApp>, nodes: &[usize], event: &External) {
    for node in nodes {
        if let Some(core) = sim.node_mut(*node) {
            core.app_mut().observe(event.clone());
        }
    }
}

fn vote(sim: &mut Sim<MarginApp>, market: &MarketId, prices: &[(usize, i64)]) {
    let now = sim.now();
    for (node, px) in prices {
        if let Some(core) = sim.node_mut(*node) {
            core.app_mut()
                .observe_mark(market.clone(), Decimal::from(*px), now);
        }
    }
}

fn vote_all(sim: &mut Sim<MarginApp>, px: i64) {
    let prices: Vec<(usize, i64)> = (0..NODES).map(|node| (node, px)).collect();
    vote(sim, &hl(), &prices);
    vote(sim, &okx(), &prices);
}

fn wait(sim: &mut Sim<MarginApp>, what: &str, done: impl Fn(&MarginApp) -> bool) {
    let deadline = sim.now() + 60_000;
    let reached = sim.run_until(deadline, |sim| {
        (0..NODES).all(|node| sim.node(node).is_none_or(|core| done(core.app())))
    });
    let state: Vec<_> = (0..NODES)
        .filter_map(|node| sim.node(node))
        .map(|core| {
            (
                core.committed(),
                core.round(),
                core.app().mark(&hl()),
                core.app().mark(&okx()),
                core.app().pending(),
            )
        })
        .collect();
    assert!(
        reached,
        "timed out waiting for {what} at {}: {state:?}",
        sim.now()
    );
}

fn account(app: &MarginApp, id: u64) -> Option<Value> {
    app.engine()
        .view(AccountId(id))
        .map(|view| serde_json::to_value(view).unwrap())
}

fn open(sim: &mut Sim<MarginApp>, reference: &str, id: u64) {
    let event = External::AccountOpened {
        reference: reference.into(),
        collateral: Decimal::from(10_000),
    };
    observe(sim, &[0, 1, 2, 3], &event);
    wait(sim, "the account", |app| account(app, id).is_some());
}

fn fill(sim: &mut Sim<MarginApp>, reference: &str, id: u64, market: MarketId, side: Side) {
    let applied = sim.node(0).unwrap().app().applied();
    let event = External::Filled {
        reference: reference.into(),
        account: AccountId(id),
        market,
        side,
        size: Decimal::ONE,
        px: Decimal::from(100_000),
    };
    observe(sim, &[0, 1, 2, 3], &event);
    wait(sim, "the fill", |app| app.applied() > applied);
}

fn assert_same_state(sim: &Sim<MarginApp>) {
    sim.check_agreement().unwrap();
    let top = sim.max_committed();
    let states: Vec<_> = (0..NODES)
        .filter(|node| sim.committed(*node) == top)
        .map(|node| {
            let core = sim.node(node).unwrap();
            (
                core.app_hash(),
                account(core.app(), 1),
                account(core.app(), 2),
            )
        })
        .collect();
    assert!(states.windows(2).all(|pair| pair[0] == pair[1]));
}

fn hedged_and_outright(sim: &mut Sim<MarginApp>) {
    vote_all(sim, 100_000);
    wait(sim, "the first marks", |app| {
        app.mark(&hl()).is_some() && app.mark(&okx()).is_some()
    });
    open(sim, "open-1", 1);
    open(sim, "open-2", 2);
    fill(sim, "hl-1", 1, hl(), Side::Long);
    fill(sim, "okx-1", 1, okx(), Side::Short);
    fill(sim, "hl-2", 2, hl(), Side::Long);

    sim.run_for(50);
    vote_all(sim, 91_000);
    wait(sim, "the lower marks", |app| {
        app.mark(&hl()) == Some(Decimal::from(91_000))
            && app.mark(&okx()) == Some(Decimal::from(91_000))
    });
}

#[test]
fn an_event_is_applied_once_a_quorum_has_seen_it() {
    let mut sim = sim(1);
    let event = External::AccountOpened {
        reference: "open-1".into(),
        collateral: Decimal::from(10_000),
    };
    observe(&mut sim, &[0, 1], &event);
    sim.run_for(5_000);
    assert!((0..NODES).all(|node| account(sim.node(node).unwrap().app(), 1).is_none()));

    observe(&mut sim, &[2], &event);
    wait(&mut sim, "the account", |app| account(app, 1).is_some());

    observe(&mut sim, &[0, 1, 2, 3], &event);
    sim.run_for(5_000);
    assert!((0..NODES).all(|node| account(sim.node(node).unwrap().app(), 2).is_none()));
    assert_same_state(&sim);
}

#[test]
fn one_wrong_price_does_not_move_the_mark() {
    let mut sim = sim(2);
    vote(
        &mut sim,
        &hl(),
        &[(0, 100_000), (1, 100_010), (2, 99_990), (3, 1)],
    );
    wait(&mut sim, "the mark", |app| app.mark(&hl()).is_some());
    let mark = sim.node(0).unwrap().app().mark(&hl()).unwrap();
    assert!(mark >= Decimal::from(99_990) && mark <= Decimal::from(100_010));
    assert_same_state(&sim);
}

#[test]
fn every_node_liquidates_the_same_account() {
    let mut sim = sim(3);
    hedged_and_outright(&mut sim);
    for node in 0..NODES {
        let app = sim.node(node).unwrap().app();
        assert_eq!(account(app, 1).unwrap()["state"], "open");
        assert_eq!(account(app, 2).unwrap()["state"], "closed");
        assert!(app.rejected().is_empty());
    }
    assert_same_state(&sim);
}

#[test]
fn the_same_holds_on_lossy_links_with_a_restart() {
    for seed in 10..15 {
        let mut sim = sim(seed);
        sim.net.drop_per_mille = 200;
        sim.net.max_delay_ms = 150;
        vote_all(&mut sim, 100_000);
        wait(&mut sim, "the first marks", |app| app.mark(&hl()).is_some());
        open(&mut sim, "open-1", 1);
        sim.crash(1);
        open(&mut sim, "open-2", 2);
        fill(&mut sim, "hl-2", 2, hl(), Side::Long);
        sim.restart(1);
        wait(&mut sim, "the restarted node", |app| {
            account(app, 2).is_some()
        });
        vote_all(&mut sim, 91_000);
        wait(&mut sim, "the liquidation", |app| {
            account(app, 2).is_some_and(|view| view["state"] == "closed")
        });
        sim.net.drop_per_mille = 0;
        sim.run_for(3_000);
        assert_same_state(&sim);
    }
}

#[test]
fn a_fill_seen_before_its_account_waits_for_it() {
    let mut sim = sim(4);
    vote_all(&mut sim, 100_000);
    let early = External::Filled {
        reference: "hl-early".into(),
        account: AccountId(1),
        market: hl(),
        side: Side::Long,
        size: Decimal::ONE,
        px: Decimal::from(100_000),
    };
    observe(&mut sim, &[0, 1, 2, 3], &early);
    sim.run_for(3_000);
    assert!((0..NODES).all(|node| sim.node(node).unwrap().app().applied() == 0));

    open(&mut sim, "open-1", 1);
    wait(&mut sim, "the early fill", |app| app.applied() == 2);
    for node in 0..NODES {
        let app = sim.node(node).unwrap().app();
        assert!(app.rejected().is_empty());
        assert_eq!(account(app, 1).unwrap()["positions"][0]["size"], "1");
    }
    assert_same_state(&sim);
}
