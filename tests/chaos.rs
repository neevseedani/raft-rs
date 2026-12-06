//! Fixed-seed chaos suite (safety + liveness after heal).

use raft_rs::client::KvClient;
use raft_rs::sim::{SimConfig, Simulator};
use raft_rs::types::{RaftConfig, Role};
use std::collections::{HashMap, HashSet};

const SEEDS: &[u64] = &[1, 2, 3, 7, 11, 13, 17, 19, 23, 29];

fn chaos_cfg(seed: u64, n: usize) -> SimConfig {
    let mut cfg = SimConfig {
        seed,
        drop_prob: 0.1,
        delay_min_ms: 1,
        delay_max_ms: 20,
        clock_offsets: HashMap::new(),
        clock_rate_ppm: HashMap::new(),
        raft: RaftConfig {
            election_timeout_min_ms: 50,
            election_timeout_max_ms: 100,
            heartbeat_interval_ms: 20,
            snapshot_threshold: 32,
            max_entries_per_append: 16,
        },
    };
    for i in 0..n as u64 {
        cfg.clock_offsets.insert(i, (i as i64) * 3 - 5);
        cfg.clock_rate_ppm.insert(i, (i as i64) * 200 - 400);
    }
    cfg
}

fn run_seed(seed: u64) {
    let n = 5;
    let mut sim = Simulator::new(n, chaos_cfg(seed, n));
    let mut leaders_seen: HashMap<u64, HashSet<u64>> = HashMap::new();

    let leader = sim
        .wait_for_leader(5_000)
        .unwrap_or_else(|| panic!("seed {seed}: no initial leader"));
    let mut client = KvClient::new(1);
    client.leader_hint = Some(leader);
    client
        .put(&mut sim, "k", "v0", 5_000)
        .unwrap_or_else(|e| panic!("seed {seed}: put0: {e}"));

    for step in 0..40 {
        let victim = (step as u64) % (n as u64);
        sim.heal_all();
        if step % 3 == 0 {
            sim.isolate(victim);
        } else if step % 3 == 1 {
            let mid = (n / 2) as u64;
            for a in 0..mid {
                for b in mid..(n as u64) {
                    sim.partition(a, b);
                }
            }
        }
        for _ in 0..100 {
            sim.advance(1);
            for node in sim.nodes.values() {
                if node.role == Role::Leader {
                    leaders_seen
                        .entry(node.current_term)
                        .or_default()
                        .insert(node.id);
                }
            }
            assert!(
                sim.check_log_matching(),
                "seed {seed}: log matching violated"
            );
        }
        if let Some(l) = sim.leader_id() {
            client.leader_hint = Some(l);
            let _ = client.put(&mut sim, &format!("k{step}"), "x", 2_000);
        }
    }

    sim.heal_all();
    sim.cfg.drop_prob = 0.0;
    sim.advance(500);
    let leader = sim
        .wait_for_leader(15_000)
        .unwrap_or_else(|| panic!("seed {seed}: no leader after heal"));
    client.leader_hint = Some(leader);
    client
        .put(&mut sim, "final", "ok", 15_000)
        .unwrap_or_else(|e| panic!("seed {seed}: final put: {e}"));
    let got = client
        .get(&mut sim, "final", 15_000)
        .unwrap_or_else(|e| panic!("seed {seed}: final get: {e}"));
    assert_eq!(got.as_deref(), Some("ok"), "seed {seed}");
    assert!(sim.check_log_matching(), "seed {seed}: matching after heal");
    for (term, ids) in &leaders_seen {
        assert!(
            ids.len() <= 1,
            "seed {seed}: multiple leaders in term {term}: {ids:?}"
        );
    }
}

#[test]
fn chaos_fixed_seeds() {
    for &seed in SEEDS {
        run_seed(seed);
    }
}

#[test]
fn deterministic_replay() {
    fn run(seed: u64) -> Vec<u64> {
        let mut sim = Simulator::new(3, chaos_cfg(seed, 3));
        let _ = sim.wait_for_leader(3_000);
        for _ in 0..500 {
            sim.advance(1);
        }
        let mut ids: Vec<_> = sim.nodes.keys().copied().collect();
        ids.sort();
        ids.into_iter()
            .map(|id| {
                let n = &sim.nodes[&id];
                n.current_term ^ (n.commit_index << 8) ^ n.bytes_sent
            })
            .collect()
    }
    assert_eq!(run(99), run(99));
}
