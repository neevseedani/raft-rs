//! Single Raft peer for local multi-process clusters.

use clap::Parser;
use raft_rs::kv::{decode_result, encode_command, KvCommand};
use raft_rs::net::NetworkHub;
use raft_rs::node::RaftNode;
use raft_rs::types::{Message, RaftConfig, Role};
use std::io::{self, BufRead, Write};
use std::time::{Duration, Instant};

#[derive(Parser, Debug)]
#[command(name = "raft-node")]
struct Args {
    /// This node's id (0..n-1).
    #[arg(long)]
    id: u64,
    /// Comma-separated peer list id=host:port (include self).
    #[arg(long)]
    peers: String,
    /// Election timeout min ms.
    #[arg(long, default_value_t = 150)]
    election_min: u64,
    /// Election timeout max ms.
    #[arg(long, default_value_t = 300)]
    election_max: u64,
}

fn parse_peers(s: &str) -> Vec<(u64, String)> {
    s.split(',')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (id, addr) = p.split_once('=').expect("peer as id=host:port");
            (id.parse().expect("node id"), addr.to_string())
        })
        .collect()
}

fn main() {
    let args = Args::parse();
    let peers = parse_peers(&args.peers);
    let my_addr = peers
        .iter()
        .find(|(i, _)| *i == args.id)
        .map(|(_, a)| a.clone())
        .expect("self address missing from --peers");
    let peer_ids: Vec<u64> = peers.iter().map(|(i, _)| *i).collect();

    let cfg = RaftConfig {
        election_timeout_min_ms: args.election_min,
        election_timeout_max_ms: args.election_max,
        heartbeat_interval_ms: 50,
        snapshot_threshold: 128,
        max_entries_per_append: 64,
    };
    let mut node = RaftNode::new(args.id, peer_ids, cfg, args.id.wrapping_mul(1009) + 7);
    let hub = NetworkHub::start(args.id, my_addr, peers);

    // Stdin command thread -> channel
    let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines().map_while(Result::ok) {
            let _ = cmd_tx.send(line);
        }
    });

    let start = Instant::now();
    let mut next_req = 1u64;
    eprintln!("raft-node {} listening", args.id);

    loop {
        let now = start.elapsed().as_millis() as u64;
        // Inbound RPC
        while let Some(env) = hub.try_recv() {
            let out = node.step(env.from, env.msg, now);
            for o in out {
                if o.to >= 10_000 {
                    if let Message::ClientProposeReply {
                        ok, result, req_id, ..
                    } = o.msg
                    {
                        if ok {
                            let decoded = decode_result(&result);
                            println!("REPLY {req_id} {decoded:?}");
                            let _ = io::stdout().flush();
                        } else {
                            println!("REDIRECT {req_id}");
                            let _ = io::stdout().flush();
                        }
                    }
                } else {
                    hub.send(o.to, o.msg);
                }
            }
        }

        // Local commands: PUT key value | GET key | STATUS
        while let Ok(line) = cmd_rx.try_recv() {
            let parts: Vec<_> = line.split_whitespace().collect();
            if parts.is_empty() {
                continue;
            }
            match parts[0].to_uppercase().as_str() {
                "STATUS" => {
                    println!(
                        "STATUS id={} role={:?} term={} commit={} leader={:?}",
                        node.id, node.role, node.current_term, node.commit_index, node.leader_id
                    );
                    let _ = io::stdout().flush();
                }
                "PUT" if parts.len() >= 3 => {
                    let cmd = encode_command(&KvCommand::Put {
                        key: parts[1].to_string(),
                        value: parts[2..].join(" "),
                    });
                    let req_id = next_req;
                    next_req += 1;
                    let (reply, out) = node.propose_local(1, req_id, cmd, now);
                    if let Some(Message::ClientProposeReply { ok, .. }) = reply {
                        if !ok {
                            println!("REDIRECT {req_id}");
                            let _ = io::stdout().flush();
                        }
                    }
                    for o in out {
                        if o.to >= 10_000 || o.to == node.id {
                            if let Message::ClientProposeReply {
                                ok, result, req_id, ..
                            } = o.msg
                            {
                                if ok {
                                    println!("REPLY {req_id} {:?}", decode_result(&result));
                                } else {
                                    println!("REDIRECT {req_id}");
                                }
                                let _ = io::stdout().flush();
                            }
                        } else {
                            hub.send(o.to, o.msg);
                        }
                    }
                }
                "GET" if parts.len() >= 2 => {
                    let cmd = encode_command(&KvCommand::Get {
                        key: parts[1].to_string(),
                    });
                    let req_id = next_req;
                    next_req += 1;
                    let (reply, out) = node.propose_local(1, req_id, cmd, now);
                    if let Some(Message::ClientProposeReply { ok, .. }) = reply {
                        if !ok {
                            println!("REDIRECT {req_id}");
                            let _ = io::stdout().flush();
                        }
                    }
                    for o in out {
                        if matches!(o.msg, Message::ClientProposeReply { .. }) {
                            if let Message::ClientProposeReply {
                                ok, result, req_id, ..
                            } = o.msg
                            {
                                if ok {
                                    println!("REPLY {req_id} {:?}", decode_result(&result));
                                } else {
                                    println!("REDIRECT {req_id}");
                                }
                                let _ = io::stdout().flush();
                            }
                        } else {
                            hub.send(o.to, o.msg);
                        }
                    }
                }
                _ => {
                    println!("ERR unknown command");
                    let _ = io::stdout().flush();
                }
            }
        }

        let out = node.tick(now);
        for o in out {
            if matches!(o.msg, Message::ClientProposeReply { .. }) {
                if let Message::ClientProposeReply {
                    ok, result, req_id, ..
                } = o.msg
                {
                    if ok {
                        println!("REPLY {req_id} {:?}", decode_result(&result));
                    } else {
                        println!("REDIRECT {req_id}");
                    }
                    let _ = io::stdout().flush();
                }
            } else {
                hub.send(o.to, o.msg);
            }
        }

        if node.role == Role::Leader && now % 1000 < 10 {
            // occasional status on stderr for ops
        }

        std::thread::sleep(Duration::from_millis(5));
    }
}
