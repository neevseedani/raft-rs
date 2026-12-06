# raft-rs

Raft consensus in Rust with a deterministic simulator for partitions, drops, delays, and clock skew.

## Design

Each peer is a `RaftNode` driven by `tick(now)` and `step(from, msg, now)`. Roles follow the Raft paper: followers time out into candidates, candidates win a majority of RequestVote replies, leaders send AppendEntries heartbeats and advance `commit_index` only for entries from the current term. Applied entries become `ApplyMsg` into a toy key-value state machine. When the uncompacted log exceeds `snapshot_threshold`, the leader installs an in-memory snapshot (`InstallSnapshot`) so storage stays bounded.

The simulator is FoundationDB-style: a seeded RNG schedules message delivery with configurable drop probability and delay, an undirected partition set drops traffic between pairs, and per-node clock offset / ppm skew warp each peer's view of time. The same seed replays the same schedule. Clients issue linearizable Get/Put by appending through the leader and waiting for commit.

Local multi-process runs use length-prefixed JSON RPC over TCP (`raft-node`) so election and failover can be measured outside the simulator.

## Results

Measured on Darwin/arm64; Apple M4. Simulator numbers from `raft-bench --nodes 5 --puts 200 --seed 42` (quiet machine). Multi-process from `raft-multiproc-bench` with 3 processes on localhost.

Simulator (5 nodes, seed 42):

| Metric | Value |
|---|---|
| Failover (isolate leader → new leader) | 230 sim ms |
| Append throughput (client Put) | 152.91 puts / sim s |
| Bytes on the wire (200 puts) | 313647 |
| Bytes per put | 1568.2 |

Local multi-process (3 nodes, TCP):

| Metric | Value |
|---|---|
| Initial election | 100 wall ms |
| 50 Puts (replies) | 50 / 50 in 12 wall ms (~4167 puts/s) |
| Failover after kill(leader) | 171 wall ms |

Chaos suite (`raft-chaos` / `tests/chaos.rs`) passes fixed seeds `1,2,3,7,11,13,17,19,23,29`: safety under partitions/drops/skew (one leader per term, log matching), liveness after heal.

## Run

```
export SDKROOT=/Library/Developer/CommandLineTools/SDKs/MacOSX26.sdk   # if linker tapi errors on macOS
cargo test
cargo run --release --bin raft-chaos -- --seeds 1,2,3,7,11,13,17,19,23,29
cargo run --release --bin raft-bench -- --nodes 5 --puts 200 --seed 42
cargo build --release --bin raft-node --bin raft-multiproc-bench
RAFT_BASE_PORT=18000 cargo run --release --bin raft-multiproc-bench
```

Manual 3-node cluster:

```
cargo build --release --bin raft-node
./target/release/raft-node --id 0 --peers '0=127.0.0.1:17000,1=127.0.0.1:17001,2=127.0.0.1:17002'
# similarly for --id 1 and --id 2
# then on the leader process stdin: STATUS | PUT key value | GET key
```

CI runs `cargo fmt --check`, `clippy -D warnings`, and `cargo test` on Linux and macOS.

## Layout

```
src/types.rs      wire messages, config
src/storage.rs    log + snapshot store
src/node.rs       Raft peer state machine
src/kv.rs         toy KV state machine
src/client.rs     linearizable Get/Put helper (simulator)
src/sim.rs        deterministic chaos simulator
src/net.rs        TCP JSON framing for multi-process
src/bin/          raft-node, raft-bench, raft-chaos, raft-multiproc-bench
tests/            basic correctness + fixed-seed chaos
.github/workflows/ci.yml
```
