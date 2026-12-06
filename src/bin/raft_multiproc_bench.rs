//! Spawn a local multi-process Raft cluster over TCP and measure put + failover.

use raft_rs::kv::{decode_result, encode_command, KvCommand};
use raft_rs::net::{read_frame, write_frame, WireEnvelope};
use raft_rs::types::{Message, NodeId};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

fn peers_arg(base_port: u16, n: usize) -> String {
    (0..n)
        .map(|i| format!("{i}=127.0.0.1:{}", base_port + i as u16))
        .collect::<Vec<_>>()
        .join(",")
}

fn spawn_node(bin: &str, id: NodeId, peers: &str) -> (Child, ChildStdin, Receiver<String>) {
    let mut child = Command::new(bin)
        .args(["--id", &id.to_string(), "--peers", peers])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn raft-node");
    let stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let (tx, rx): (Sender<String>, Receiver<String>) = mpsc::channel();
    thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    (child, stdin, rx)
}

fn drain(rx: &Receiver<String>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(line) = rx.try_recv() {
        out.push(line);
    }
    out
}

fn main() {
    let base_port: u16 = std::env::var("RAFT_BASE_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(18000);
    let n = 3usize;
    let bin = std::env::var("RAFT_NODE_BIN").unwrap_or_else(|_| {
        let mut p = std::env::current_exe().expect("exe");
        p.pop();
        p.push("raft-node");
        p.to_string_lossy().into_owned()
    });
    let peers = peers_arg(base_port, n);

    let mut children = Vec::new();
    let mut stdins = Vec::new();
    let mut rxs = Vec::new();
    for id in 0..n as u64 {
        let (child, stdin, rx) = spawn_node(&bin, id, &peers);
        stdins.push(stdin);
        rxs.push(rx);
        children.push(child);
    }
    thread::sleep(Duration::from_millis(400));

    let mut leader: Option<NodeId> = None;
    let elect_start = Instant::now();
    'elect: for _ in 0..200 {
        for stdin in &mut stdins {
            let _ = writeln!(stdin, "STATUS");
            let _ = stdin.flush();
        }
        thread::sleep(Duration::from_millis(30));
        for (id, rx) in rxs.iter().enumerate() {
            for line in drain(rx) {
                if line.contains("role=Leader") {
                    leader = Some(id as u64);
                    break 'elect;
                }
            }
        }
    }
    let elect_ms = elect_start.elapsed().as_millis();
    let leader = leader.expect("no leader in multiproc cluster");

    let puts = 50u64;
    let t0 = Instant::now();
    for i in 0..puts {
        let _ = writeln!(stdins[leader as usize], "PUT mk{i} v{i}");
        let _ = stdins[leader as usize].flush();
    }
    let mut replies = 0u64;
    let put_deadline = Instant::now() + Duration::from_secs(15);
    while replies < puts && Instant::now() < put_deadline {
        for line in drain(&rxs[leader as usize]) {
            if line.starts_with("REPLY") {
                replies += 1;
            }
        }
        if replies < puts {
            thread::sleep(Duration::from_millis(5));
        }
    }
    let put_ms = t0.elapsed().as_millis();

    let mut probe_bytes = 0u64;
    if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{}", base_port + leader as u16)) {
        stream.set_nodelay(true).ok();
        let env = WireEnvelope {
            from: 99,
            to: leader,
            msg: Message::RequestVote {
                term: 0,
                candidate_id: 99,
                last_log_index: 0,
                last_log_term: 0,
            },
        };
        let frame = raft_rs::net::encode_frame(&env);
        probe_bytes = frame.len() as u64;
        let _ = write_frame(&mut stream, &env);
        stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .ok();
        let _ = read_frame(&mut stream);
    }

    let fail_start = Instant::now();
    let _ = children[leader as usize].kill();
    let _ = children[leader as usize].wait();

    let mut new_leader: Option<NodeId> = None;
    let fail_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < fail_deadline {
        for (id, stdin) in stdins.iter_mut().enumerate() {
            if id as u64 == leader {
                continue;
            }
            let _ = writeln!(stdin, "STATUS");
            let _ = stdin.flush();
        }
        thread::sleep(Duration::from_millis(20));
        for (id, rx) in rxs.iter().enumerate() {
            if id as u64 == leader {
                continue;
            }
            for line in drain(rx) {
                if line.contains("role=Leader") {
                    new_leader = Some(id as u64);
                }
            }
        }
        if new_leader.is_some() {
            break;
        }
    }
    let failover_ms = fail_start.elapsed().as_millis();

    for (i, child) in children.iter_mut().enumerate() {
        if i as u64 != leader {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    let machine = std::env::var("RAFT_BENCH_MACHINE")
        .unwrap_or_else(|_| format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH));

    let _ = encode_command(&KvCommand::Noop);
    let _ = decode_result(&[]);

    println!("machine={machine}");
    println!("multiproc_nodes={n}");
    println!("multiproc_elect_ms={elect_ms}");
    println!("multiproc_leader={leader}");
    println!("multiproc_puts={puts}");
    println!("multiproc_replies={replies}");
    println!("multiproc_put_wall_ms={put_ms}");
    println!(
        "multiproc_puts_per_s={:.2}",
        if put_ms > 0 {
            (replies as f64) / (put_ms as f64 / 1000.0)
        } else {
            0.0
        }
    );
    println!("multiproc_failover_ms={failover_ms}");
    println!(
        "multiproc_new_leader={}",
        new_leader
            .map(|x| x.to_string())
            .unwrap_or_else(|| "none".into())
    );
    println!("multiproc_probe_frame_bytes={probe_bytes}");

    if replies < puts / 2 {
        eprintln!("warning: few replies ({replies}/{puts})");
        std::process::exit(1);
    }
    if new_leader.is_none() {
        eprintln!("warning: failover did not observe a new leader");
        std::process::exit(1);
    }
}
