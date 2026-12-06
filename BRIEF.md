# raft-rs brief

Raft consensus in Rust with a deterministic simulator for partitions and clock skew.

## Scope
- Leader election, log replication, heartbeats, commit index, ApplyMsg to a state machine.
- Snapshots / log compaction so long-running clusters stay bounded.
- Client library with linearizable Get/Put against a toy key-value state machine.
- Deterministic simulator: inject message drops, delays, partitions, and clock skew (FoundationDB-style). Seeded runs are replayable.
- Correctness: safety (one leader per term, log matching) under chaos; liveness under healed partitions.
- Benchmarks from real runs: failover time, append throughput, bytes on the wire. Machine noted.

## Done when
Chaos suite passes for fixed seeds; README has design notes, how to run, and a results table from real simulator + local multi-process runs; CI on Linux and macOS.
