use consensus::{Hash, Height, Message, VoteKind};
use node::sim::Sim;
use node::{App, Config, Msg};

struct Chain {
    state: Hash,
}

impl App for Chain {
    type Payload = Vec<u64>;

    fn propose(&mut self, height: Height, time: u64) -> Vec<u64> {
        vec![height, time]
    }

    fn validate(&self, height: Height, _time: u64, payload: &Vec<u64>) -> bool {
        payload.first() == Some(&height)
    }

    fn apply(&mut self, _height: Height, _time: u64, payload: &Vec<u64>) -> Hash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.state);
        for word in payload {
            hasher.update(&word.to_le_bytes());
        }
        self.state = hasher.finalize().into();
        self.state
    }
}

fn config() -> Config {
    Config {
        propose_timeout_ms: 300,
        prevote_timeout_ms: 150,
        precommit_timeout_ms: 150,
        timeout_step_ms: 100,
        max_clock_drift_ms: 500,
        block_interval_ms: 0,
    }
}

fn sim(n: usize, seed: u64) -> Sim<Chain> {
    Sim::new(n, seed, config(), |_| Chain { state: [0; 32] })
}

fn settle(sim: &mut Sim<Chain>, more: Height, within_ms: u64) {
    sim.heal();
    sim.filter = None;
    sim.net.drop_per_mille = 0;
    sim.net.max_delay_ms = 20;
    for node in 0..sim.len() {
        sim.restart(node);
    }
    let target = sim.max_committed() + more;
    let deadline = sim.now() + within_ms;
    let reached = sim.run_until(deadline, |sim| sim.min_committed() >= target);
    sim.check_agreement().unwrap();
    let state: Vec<_> = (0..sim.len())
        .map(|node| {
            let core = sim.node(node).unwrap();
            (core.committed(), core.round())
        })
        .collect();
    assert!(
        reached,
        "target {target}, (committed, round) per node: {state:?}"
    );
    let hashes: Vec<_> = (0..sim.len())
        .filter(|node| sim.committed(*node) == sim.max_committed())
        .map(|node| sim.node(node).unwrap().app_hash())
        .collect();
    assert!(hashes.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn four_nodes_commit_the_same_chain() {
    let mut sim = sim(4, 1);
    settle(&mut sim, 20, 20_000);
}

#[test]
fn seven_nodes_commit_the_same_chain() {
    let mut sim = sim(7, 2);
    settle(&mut sim, 10, 20_000);
}

#[test]
fn an_even_split_stops_and_resumes_after_healing() {
    let mut sim = sim(4, 3);
    sim.run_for(2_000);
    sim.partition(&[&[0, 1], &[2, 3]]);
    sim.run_for(1_000);
    let before = sim.max_committed();
    sim.run_for(10_000);
    assert!(sim.max_committed() <= before + 1);
    sim.check_agreement().unwrap();
    settle(&mut sim, 5, 30_000);
}

#[test]
fn a_cut_off_node_catches_up() {
    let mut sim = sim(4, 4);
    sim.partition(&[&[0, 1, 2], &[3]]);
    sim.run_for(10_000);
    assert!(sim.committed(0) >= 10);
    assert_eq!(sim.committed(3), 0);
    settle(&mut sim, 5, 30_000);
}

#[test]
fn a_crashed_node_restarts_from_its_disk() {
    let mut sim = sim(4, 5);
    sim.run_for(3_000);
    sim.crash(2);
    sim.run_for(5_000);
    let while_down = sim.committed(2);
    assert!(sim.committed(0) > while_down + 3);
    sim.restart(2);
    settle(&mut sim, 5, 30_000);
}

#[test]
fn two_of_four_down_stops_the_chain() {
    let mut sim = sim(4, 6);
    sim.run_for(2_000);
    sim.crash(0);
    sim.crash(1);
    sim.run_for(1_000);
    let before = sim.max_committed();
    sim.run_for(10_000);
    assert_eq!(sim.max_committed(), before);
    settle(&mut sim, 5, 30_000);
}

#[test]
fn lossy_slow_links_never_fork() {
    for seed in 0..20 {
        let mut sim = sim(4, 100 + seed);
        sim.net.drop_per_mille = 300;
        sim.net.max_delay_ms = 600;
        sim.run_for(30_000);
        sim.check_agreement().unwrap();
        settle(&mut sim, 5, 60_000);
    }
}

#[test]
fn an_equivocating_validator_cannot_fork_the_rest() {
    let mut caught = 0;
    for seed in 0..20 {
        let mut sim = sim(4, 200 + seed);
        sim.equivocate((seed % 4) as usize);
        sim.net.drop_per_mille = 100;
        sim.net.max_delay_ms = 200;
        sim.run_for(30_000);
        sim.check_agreement().unwrap();
        assert!(sim.max_committed() >= 5, "seed {seed} made no progress");
        caught += (0..4)
            .filter(|node| !sim.node(*node).unwrap().evidence().is_empty())
            .count();
    }
    assert!(caught > 0);
}

#[test]
fn random_crashes_partitions_and_loss_never_fork() {
    for seed in 0..30 {
        let mut sim = sim(4, 300 + seed);
        for _ in 0..25 {
            match sim.rng.below(6) {
                0 => {
                    let node = sim.rng.below(4) as usize;
                    sim.crash(node);
                }
                1 => {
                    let node = sim.rng.below(4) as usize;
                    sim.restart(node);
                }
                2 => {
                    let alone = sim.rng.below(4) as usize;
                    let rest: Vec<usize> = (0..4).filter(|n| *n != alone).collect();
                    sim.partition(&[&[alone], &rest]);
                }
                3 => sim.partition(&[&[0, 2], &[1, 3]]),
                4 => sim.heal(),
                _ => {
                    sim.net.drop_per_mille = sim.rng.below(400);
                    sim.net.max_delay_ms = sim.rng.between(5, 500);
                }
            }
            let pause = sim.rng.between(200, 3_000);
            sim.run_for(pause);
            sim.check_agreement().unwrap();
        }
        settle(&mut sim, 5, 60_000);
    }
}

#[test]
fn locked_validators_refuse_a_different_value() {
    let mut sim = sim(4, 7);
    sim.filter = Some(Box::new(|_, to, msg| match msg {
        Msg::Consensus(Message::Proposal(_)) => to != 2,
        Msg::Consensus(Message::Vote(vote)) => match vote.kind {
            VoteKind::Prevote => to != 2 || vote.validator.0 != 3,
            VoteKind::Precommit => to == 0,
        },
        _ => false,
    }));
    sim.run_for(2_000);
    assert_eq!(sim.committed(0), 1);
    assert_eq!((1..4).map(|node| sim.committed(node)).max(), Some(0));

    sim.filter = Some(Box::new(|from, to, msg| {
        let old_prevote = matches!(
            msg,
            Msg::Consensus(Message::Vote(vote)) if vote.kind == VoteKind::Prevote && vote.round == 0
        );
        from != 0 && to != 0 && !(to == 2 && old_prevote)
    }));
    sim.run_for(10_000);
    assert!(sim.node(2).unwrap().round() >= 2);
    sim.check_agreement().unwrap();
    assert_eq!((1..4).map(|node| sim.committed(node)).max(), Some(0));
    settle(&mut sim, 3, 30_000);
}
