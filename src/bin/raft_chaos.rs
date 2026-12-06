//! Run fixed-seed chaos scenarios and exit non-zero on safety/liveness failure.

use clap::Parser;
use raft_rs::client::KvClient;
use raft_rs::sim::{SimConfig, Simulator};
use raft_rs::types::{RaftConfig, Role};
use std::collections::{HashMap, HashSet};

#[derive(Parser, Debug)]
#[command(name = "raft-chaos")]
struct Args {
    #[arg(long, default_value = "1,2,3,7,11,13,17,19,23,29")]
    seeds: String,
    #[arg(long, default_value_t = 5)]
    nodes: usize,
}

fn run_seed(seed: u64, n: usize) -> Result<(), String> {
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
    // Clock skew: stagger offsets and rates.
    for i in 0..n as u64 {
        cfg.clock_offsets.insert(i, (i as i64) * 3 - 5);
        cfg.clock_rate_ppm.insert(i, (i as i64) * 200 - 400);
    }

    let mut sim = Simulator::new(n, cfg);
    let mut leaders_seen: HashMap<u64, HashSet<u64>> = HashMap::new();

    let leader = sim
        .wait_for_leader(5_000)
        .ok_or_else(|| format!("seed {seed}: no initial leader"))?;

    let mut client = KvClient::new(1);
    client.leader_hint = Some(leader);
    client
        .put(&mut sim, "k", "v0", 5_000)
        .map_err(|e| format!("seed {seed}: put0: {e}"))?;

    // Chaos window: random partitions + drops already in cfg.
    for step in 0..40 {
        // Isolate a rotating minority.
        let victim = (step as u64) % (n as u64);
        sim.heal_all();
        if step % 3 == 0 {
            sim.isolate(victim);
        } else if step % 3 == 1 {
            // Split roughly in half.
            let mid = (n / 2) as u64;
            for a in 0..mid {
                for b in mid..(n as u64) {
                    sim.partition(a, b);
                }
            }
        }
        // Track leaders each ms for a short window.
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
            if !sim.check_log_matching() {
                return Err(format!("seed {seed}: log matching violated"));
            }
        }
        // Client work when possible.
        if let Some(l) = sim.leader_id() {
            client.leader_hint = Some(l);
            let key = format!("k{step}");
            let _ = client.put(&mut sim, &key, "x", 2_000);
        }
    }

    // Heal, clear drops, and check liveness.
    sim.heal_all();
    sim.cfg.drop_prob = 0.0;
    sim.advance(500);
    let leader = sim
        .wait_for_leader(15_000)
        .ok_or_else(|| format!("seed {seed}: no leader after heal"))?;
    client.leader_hint = Some(leader);
    client
        .put(&mut sim, "final", "ok", 15_000)
        .map_err(|e| format!("seed {seed}: final put: {e}"))?;
    let got = client
        .get(&mut sim, "final", 15_000)
        .map_err(|e| format!("seed {seed}: final get: {e}"))?;
    if got.as_deref() != Some("ok") {
        return Err(format!("seed {seed}: final get got {got:?}"));
    }
    if !sim.check_log_matching() {
        return Err(format!("seed {seed}: log matching after heal"));
    }
    for (term, ids) in &leaders_seen {
        if ids.len() > 1 {
            return Err(format!(
                "seed {seed}: multiple leaders in term {term}: {ids:?}"
            ));
        }
    }
    Ok(())
}

fn main() {
    let args = Args::parse();
    let seeds: Vec<u64> = args
        .seeds
        .split(',')
        .map(|s| s.trim().parse().expect("seed u64"))
        .collect();
    let mut failed = 0;
    for seed in seeds {
        match run_seed(seed, args.nodes) {
            Ok(()) => println!("PASS seed={seed}"),
            Err(e) => {
                eprintln!("FAIL {e}");
                failed += 1;
            }
        }
    }
    if failed > 0 {
        std::process::exit(1);
    }
}
