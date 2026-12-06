//! Benchmarks: failover time, append throughput, bytes on the wire.

use clap::Parser;
use raft_rs::client::KvClient;
use raft_rs::kv::encode_command;
use raft_rs::kv::KvCommand;
use raft_rs::sim::{SimConfig, Simulator};
use raft_rs::types::{RaftConfig, Role};
use std::collections::HashMap;
use std::time::Instant;

#[derive(Parser, Debug)]
#[command(name = "raft-bench")]
struct Args {
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long, default_value_t = 5)]
    nodes: usize,
    #[arg(long, default_value_t = 500)]
    puts: u64,
}

fn base_cfg(seed: u64) -> SimConfig {
    SimConfig {
        seed,
        drop_prob: 0.0,
        delay_min_ms: 2,
        delay_max_ms: 5,
        clock_offsets: HashMap::new(),
        clock_rate_ppm: HashMap::new(),
        raft: RaftConfig {
            election_timeout_min_ms: 50,
            election_timeout_max_ms: 100,
            heartbeat_interval_ms: 20,
            snapshot_threshold: 64,
            max_entries_per_append: 32,
        },
    }
}

fn bench_failover(seed: u64, n: usize) -> (u64, u64) {
    let mut sim = Simulator::new(n, base_cfg(seed));
    let leader = sim.wait_for_leader(5_000).expect("leader");
    let mut client = KvClient::new(9);
    client.leader_hint = Some(leader);
    client.put(&mut sim, "warm", "1", 5_000).expect("warm");

    let old = leader;
    let kill_at = sim.now_ms;
    sim.isolate(old);
    // Wait until a different leader appears.
    let start = sim.now_ms;
    let failover_ms = loop {
        sim.advance(1);
        if sim
            .nodes
            .values()
            .any(|n| n.role == Role::Leader && n.id != old)
        {
            break sim.now_ms - start;
        }
        if sim.now_ms - start > 10_000 {
            panic!("failover timeout");
        }
    };
    let _ = kill_at;
    // Bytes during failover window roughly total node bytes.
    let bytes = sim.total_node_bytes();
    (failover_ms, bytes)
}

fn bench_throughput(seed: u64, n: usize, puts: u64) -> (f64, u64, u64) {
    let mut sim = Simulator::new(n, base_cfg(seed ^ 0xA5A5));
    let leader = sim.wait_for_leader(5_000).expect("leader");
    let mut client = KvClient::new(3);
    client.leader_hint = Some(leader);

    let bytes_before = sim.total_node_bytes();
    let t0 = sim.now_ms;
    let wall0 = Instant::now();
    for i in 0..puts {
        let key = format!("k{i}");
        client
            .put(&mut sim, &key, "v", 5_000)
            .unwrap_or_else(|e| panic!("put {i}: {e}"));
    }
    let wall_ms = wall0.elapsed().as_secs_f64() * 1000.0;
    let sim_ms = (sim.now_ms - t0).max(1) as f64;
    let bytes = sim.total_node_bytes() - bytes_before;
    let puts_per_sim_s = (puts as f64) / (sim_ms / 1000.0);
    let _ = wall_ms;
    (puts_per_sim_s, bytes, sim.now_ms - t0)
}

fn bench_direct_append(seed: u64, n: usize, puts: u64) -> (f64, u64) {
    // Measure leader propose path with no network drop, counting bytes.
    let mut sim = Simulator::new(n, base_cfg(seed ^ 0x1111));
    let leader = sim.wait_for_leader(5_000).expect("leader");
    let bytes_before = sim.total_node_bytes();
    let t0 = sim.now_ms;
    for i in 0..puts {
        let cmd = encode_command(&KvCommand::Put {
            key: format!("d{i}"),
            value: "x".into(),
        });
        let _ = sim.propose(leader, 7, i + 1, cmd);
        // Drive until committed roughly: advance until reply or a few heartbeats.
        let _ = sim.wait_reply(7, i + 1, 2_000);
    }
    let dt = (sim.now_ms - t0).max(1) as f64;
    let bytes = sim.total_node_bytes() - bytes_before;
    ((puts as f64) / (dt / 1000.0), bytes)
}

fn main() {
    let args = Args::parse();
    let machine = std::env::var("RAFT_BENCH_MACHINE").unwrap_or_else(|_| {
        let arch = std::env::consts::ARCH;
        let os = std::env::consts::OS;
        format!("{os}/{arch}")
    });

    let (failover_ms, failover_bytes) = bench_failover(args.seed, args.nodes);
    let (tps, put_bytes, put_sim_ms) = bench_throughput(args.seed, args.nodes, args.puts);
    let (direct_tps, direct_bytes) = bench_direct_append(args.seed, args.nodes, args.puts);

    println!("machine={machine}");
    println!("nodes={}", args.nodes);
    println!("seed={}", args.seed);
    println!("failover_ms={failover_ms}");
    println!("failover_bytes_approx={failover_bytes}");
    println!("append_puts={}", args.puts);
    println!("append_sim_ms={put_sim_ms}");
    println!("append_throughput_puts_per_sim_s={tps:.2}");
    println!("append_bytes={put_bytes}");
    println!("direct_throughput_puts_per_sim_s={direct_tps:.2}");
    println!("direct_bytes={direct_bytes}");
    println!(
        "bytes_per_put={:.1}",
        put_bytes as f64 / args.puts.max(1) as f64
    );
}
