use raft_rs::client::KvClient;
use raft_rs::sim::{SimConfig, Simulator};
use raft_rs::types::{RaftConfig, Role};
use std::collections::HashMap;

fn quiet_cfg(seed: u64) -> SimConfig {
    SimConfig {
        seed,
        drop_prob: 0.0,
        delay_min_ms: 1,
        delay_max_ms: 3,
        clock_offsets: HashMap::new(),
        clock_rate_ppm: HashMap::new(),
        raft: RaftConfig {
            election_timeout_min_ms: 40,
            election_timeout_max_ms: 80,
            heartbeat_interval_ms: 15,
            snapshot_threshold: 20,
            max_entries_per_append: 16,
        },
    }
}

#[test]
fn elects_single_leader() {
    let mut sim = Simulator::new(3, quiet_cfg(1));
    let leader = sim.wait_for_leader(3_000);
    assert!(leader.is_some());
    let leaders: Vec<_> = sim
        .nodes
        .values()
        .filter(|n| n.role == Role::Leader)
        .collect();
    assert_eq!(leaders.len(), 1);
}

#[test]
fn linearizable_put_get() {
    let mut sim = Simulator::new(3, quiet_cfg(2));
    let leader = sim.wait_for_leader(3_000).unwrap();
    let mut client = KvClient::new(1);
    client.leader_hint = Some(leader);
    client.put(&mut sim, "a", "1", 5_000).unwrap();
    client.put(&mut sim, "a", "2", 5_000).unwrap();
    let v = client.get(&mut sim, "a", 5_000).unwrap();
    assert_eq!(v.as_deref(), Some("2"));
}

#[test]
fn snapshot_compacts_log() {
    let mut cfg = quiet_cfg(3);
    cfg.raft.snapshot_threshold = 8;
    let mut sim = Simulator::new(3, cfg);
    let leader = sim.wait_for_leader(3_000).unwrap();
    let mut client = KvClient::new(2);
    client.leader_hint = Some(leader);
    for i in 0..30 {
        client.put(&mut sim, &format!("k{i}"), "v", 5_000).unwrap();
    }
    let any = sim.nodes.values().next().unwrap();
    assert!(
        any.log.len() < 30,
        "expected compaction, log len={}",
        any.log.len()
    );
    assert!(any.log.last_included_index() > 0);
    let v = client.get(&mut sim, "k29", 5_000).unwrap();
    assert_eq!(v.as_deref(), Some("v"));
}

#[test]
fn failover_elects_new_leader() {
    let mut sim = Simulator::new(5, quiet_cfg(4));
    let old = sim.wait_for_leader(5_000).unwrap();
    sim.isolate(old);
    let start = sim.now_ms;
    let mut new_leader = None;
    while sim.now_ms - start < 5_000 {
        sim.advance(1);
        // Isolated old leader may still believe it is leader; look for another.
        if let Some(l) = sim
            .nodes
            .values()
            .find(|n| n.role == Role::Leader && n.id != old)
            .map(|n| n.id)
        {
            new_leader = Some(l);
            break;
        }
    }
    assert!(new_leader.is_some(), "no replacement leader after isolate");
    sim.heal_all();
    let mut client = KvClient::new(5);
    client.leader_hint = new_leader;
    client.put(&mut sim, "after", "yes", 5_000).unwrap();
    assert_eq!(
        client.get(&mut sim, "after", 5_000).unwrap().as_deref(),
        Some("yes")
    );
}

#[test]
fn log_matching_under_partitions() {
    let mut cfg = quiet_cfg(5);
    cfg.drop_prob = 0.05;
    let mut sim = Simulator::new(5, cfg);
    let _ = sim.wait_for_leader(5_000);
    for round in 0..10 {
        sim.heal_all();
        let a = (round % 5) as u64;
        sim.isolate(a);
        for _ in 0..200 {
            sim.advance(1);
            assert!(sim.check_log_matching());
            let leaders: HashMap<_, _> = sim.leaders_by_term();
            for (_term, ids) in leaders {
                assert!(ids.len() <= 1, "two leaders same term: {ids:?}");
            }
        }
    }
    sim.heal_all();
    let leader = sim.wait_for_leader(10_000).unwrap();
    let mut client = KvClient::new(8);
    client.leader_hint = Some(leader);
    client.put(&mut sim, "live", "1", 10_000).unwrap();
}
