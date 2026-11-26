# event-quorum

Several nodes agree on what happened on a trading venue before any of them
acts on it.

Each node watches the venues for itself: mark prices from Hyperliquid and
OKX, and the fills and deposits of the wallets it is told to follow. A fill
or deposit is applied only after more than two thirds of the nodes have
signed that they saw it. A mark is the median of the nodes' signed prices,
so one wrong feed cannot move it. Agreed events are ordered into blocks by a
Byzantine fault tolerant consensus protocol and applied to the
[cross-venue-margin](https://github.com/sriyantra/cross-venue-margin) risk
engine. Every node ends up with the same accounts and liquidates the same
account in the same block.

## Try it

```sh
docker compose up --build       # four nodes, APIs on ports 8080 to 8083
curl -s localhost:8080/status   # height, state hash, agreed marks
```

Report an account opening to two nodes and it stays pending. Report it to
a third and all four apply it:

```sh
EVENT='{"AccountOpened":{"reference":"transfer-1","collateral":"10000"}}'
for port in 8080 8081; do
  curl -s -H 'content-type: application/json' localhost:$port/observe -d "$EVENT"
done
curl -s -o /dev/null -w '%{http_code}\n' localhost:8083/accounts/1   # 404
curl -s -H 'content-type: application/json' localhost:8082/observe -d "$EVENT"
curl -s localhost:8083/accounts/1
```

`docker compose kill node2`, wait, `docker compose up -d node2`: the node
rebuilds its accounts from its block log, fetches the blocks it missed and
reports the same state hash as the others.

With `WATCH_WALLETS=0xabc...=1`, each node polls Hyperliquid for that
wallet's fills and deposits and reports them for account 1 by itself.

## Design

```
venue feeds, wallet watcher --> app: attestation pool, price votes
app            --signed attestations and prices--> peers
consensus      --proposals and votes-->            peers
decided block  --> block log (append, fsync) --> margin engine
```

- `crates/consensus` is the protocol as a state machine with no I/O and no
  clock: messages and timeouts in, messages and timeout requests out. It is
  the Tendermint algorithm (propose, prevote, precommit, with a lock on the
  value a node precommitted) as given in "The latest gossip on BFT
  consensus" (Buchman, Kwon, Milosevic, 2018). Votes are BLS signatures,
  and a commit is the aggregate of a quorum's precommits.
- `crates/node` runs that machine: it validates proposals, stores blocks,
  serves them to nodes that fell behind, and relays the votes a round
  depends on. One task owns all of it, and each peer has its own task and a
  bounded queue, so a slow peer loses messages instead of slowing the node.
- A block carries the hash of the state after the block before it. A node
  whose state differs stops.
- A node writes its round, its lock and its own votes to disk before it
  sends anything, so a restart cannot make it vote twice.
- `crates/margin` is the application: which events are ready for a block,
  how marks are chosen, and the calls into the margin engine.

## Tests

```sh
cargo test
```

The consensus code runs inside a deterministic simulator that drops,
delays and reorders messages, cuts the network into groups, crashes and
restarts nodes, and lets one validator sign conflicting votes and
proposals. After every step the chains must not differ, and once the
faults stop every node must make progress. A scripted test builds the one
schedule where a node that ignored its lock would fork the chain. The
margin tests check that all nodes liquidate the same account, on lossy
links and across a restart. The TCP runtime and the wallet watcher run
against local sockets and a stand-in venue.

## Configuration

| Variable            | Default          | Meaning |
| ------------------- | ---------------- | ------- |
| `NODE_ID`           | required         | This node's position in the validator list |
| `KEY_FILE`          | required         | Its key, written by `margin-quorum keygen <n> <dir>` |
| `VALIDATORS_FILE`   | required         | Public keys of every validator, from the same command |
| `PEERS`             | required         | One address per validator, in order |
| `LISTEN`            | `0.0.0.0:7000`   | Address for peers |
| `BIND`              | `127.0.0.1:8080` | Address for the API |
| `DATA_DIR`          | `data`           | Block log and vote record |
| `COINS`             | `BTC,ETH`        | Coins to track |
| `BLOCK_INTERVAL_MS` | `500`            | Pause between blocks |
| `WATCH_WALLETS`     | unset            | `address=account` pairs to watch on Hyperliquid |
| `WATCH_SINCE_MS`    | `0`              | Ignore venue events before this time |

## Limits

The validator set is fixed and every validator has one vote. Conflicting
votes are recorded but nothing is done about them. Peers prove their key
when they connect, but the connection is not encrypted. The block log is
kept whole and replayed at start, with no state snapshots. Only
Hyperliquid wallets are watched, withdrawals are ignored, and an event the
engine refuses is dropped. Nodes' clocks must agree to within half a
second.

## License

MIT
