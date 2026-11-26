use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use consensus::{Hash, Height, ValidatorId};
use node::runtime::{self, Peer};
use node::sim::keys;
use node::{App, Config, Core, FileStorage};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

struct Chain {
    state: Hash,
}

impl App for Chain {
    type Payload = Vec<u64>;

    fn propose(&mut self, height: Height, _time: u64) -> Vec<u64> {
        vec![height]
    }

    fn validate(&self, height: Height, _time: u64, payload: &Vec<u64>) -> bool {
        payload == &vec![height]
    }

    fn apply(&mut self, height: Height, _time: u64, _payload: &Vec<u64>) -> Hash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.state);
        hasher.update(&height.to_le_bytes());
        self.state = hasher.finalize().into();
        self.state
    }
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("event-quorum-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[tokio::test(flavor = "multi_thread")]
async fn four_processes_worth_of_nodes_agree_over_tcp() {
    const NODES: usize = 4;
    let config = Config {
        propose_timeout_ms: 1_000,
        prevote_timeout_ms: 500,
        precommit_timeout_ms: 500,
        timeout_step_ms: 250,
        max_clock_drift_ms: 500,
        block_interval_ms: 20,
    };
    let (keys, set) = keys(NODES);
    let dir = scratch("network");
    let shutdown = CancellationToken::new();

    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for node in 0..NODES {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        peers.push(Peer {
            id: ValidatorId(node as u16),
            addr: listener.local_addr().unwrap().to_string(),
        });
        listeners.push(listener);
    }

    let mut handles = Vec::new();
    for (node, listener) in listeners.into_iter().enumerate() {
        let storage = FileStorage::open(dir.join(node.to_string())).unwrap();
        let core = Core::new(
            ValidatorId(node as u16),
            keys[node].clone(),
            Arc::clone(&set),
            Chain { state: [0; 32] },
            storage,
            config,
        );
        let (handle, _) = runtime::spawn(
            core,
            listener,
            peers.clone(),
            Duration::from_millis(100),
            shutdown.clone(),
        );
        handles.push(handle);
    }

    let mut stranger = TcpStream::connect(&peers[0].addr).await.unwrap();
    let mut challenge = [0u8; 32];
    stranger.read_exact(&mut challenge).await.unwrap();
    stranger.write_u16_le(1).await.unwrap();
    let forged = keys[2].sign(&challenge);
    stranger.write_all(forged.as_bytes()).await.unwrap();
    let mut rest = Vec::new();
    let closed =
        tokio::time::timeout(Duration::from_secs(5), stranger.read_to_end(&mut rest)).await;
    assert!(matches!(closed, Ok(Ok(0))));

    let mut agreed = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut seen = Vec::new();
        for handle in &handles {
            seen.push(handle.call(|core| core.committed()).await.unwrap());
        }
        if seen.iter().all(|committed| *committed >= 20) {
            agreed = true;
            break;
        }
    }
    assert!(agreed, "the nodes did not reach 20 blocks");
    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let chains: Vec<Vec<_>> = (0..NODES)
        .map(|node| {
            use node::Storage;
            FileStorage::<Vec<u64>>::open(dir.join(node.to_string()))
                .unwrap()
                .blocks()
        })
        .collect();
    let shortest = chains.iter().map(Vec::len).min().unwrap();
    assert!(shortest >= 20);
    for chain in &chains {
        for (index, (block, commit)) in chain.iter().enumerate().take(shortest) {
            assert_eq!(block, &chains[0][index].0);
            assert!(commit.verify(&set));
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
