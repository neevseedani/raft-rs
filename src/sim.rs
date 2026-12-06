//! Deterministic cluster simulator with drops, delays, partitions, and clock skew.

use crate::node::RaftNode;
use crate::types::{Message, NodeId, Outbound, RaftConfig, Role};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};

#[derive(Debug, Clone)]
struct ScheduledMsg {
    deliver_at: u64,
    seq: u64,
    from: NodeId,
    to: NodeId,
    msg: Message,
}

impl PartialEq for ScheduledMsg {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_at == other.deliver_at && self.seq == other.seq
    }
}
impl Eq for ScheduledMsg {}
impl PartialOrd for ScheduledMsg {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ScheduledMsg {
    fn cmp(&self, other: &Self) -> Ordering {
        // Min-heap via reverse order.
        other
            .deliver_at
            .cmp(&self.deliver_at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub seed: u64,
    pub drop_prob: f64,
    pub delay_min_ms: u64,
    pub delay_max_ms: u64,
    /// Per-node clock offset in ms (node_time ≈ sim_time + offset).
    pub clock_offsets: HashMap<NodeId, i64>,
    /// Per-node clock rate error in parts-per-million.
    pub clock_rate_ppm: HashMap<NodeId, i64>,
    pub raft: RaftConfig,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            seed: 1,
            drop_prob: 0.0,
            delay_min_ms: 1,
            delay_max_ms: 5,
            clock_offsets: HashMap::new(),
            clock_rate_ppm: HashMap::new(),
            raft: RaftConfig::default(),
        }
    }
}

#[derive(Debug)]
pub struct Simulator {
    pub cfg: SimConfig,
    pub nodes: HashMap<NodeId, RaftNode>,
    pub now_ms: u64,
    queue: BinaryHeap<ScheduledMsg>,
    seq: u64,
    rng: SmallRng,
    partitions: HashSet<(NodeId, NodeId)>,
    /// Client-facing replies when dest is a virtual client id (>= 10_000).
    pub client_replies: Vec<(NodeId, Message)>,
    pub delivered: u64,
    pub dropped: u64,
    last_tick_ms: u64,
}

impl Simulator {
    pub fn new(n: usize, mut cfg: SimConfig) -> Self {
        let peers: Vec<NodeId> = (0..n as u64).collect();
        let mut nodes = HashMap::new();
        for &id in &peers {
            nodes.insert(
                id,
                RaftNode::new(id, peers.clone(), cfg.raft, cfg.seed.wrapping_mul(31) + id),
            );
        }
        let rng = SmallRng::seed_from_u64(cfg.seed);
        if cfg.delay_max_ms < cfg.delay_min_ms {
            cfg.delay_max_ms = cfg.delay_min_ms;
        }
        Self {
            cfg,
            nodes,
            now_ms: 0,
            queue: BinaryHeap::new(),
            seq: 0,
            rng,
            partitions: HashSet::new(),
            client_replies: Vec::new(),
            delivered: 0,
            dropped: 0,
            last_tick_ms: 0,
        }
    }

    pub fn node_time(&self, id: NodeId) -> u64 {
        let offset = self.cfg.clock_offsets.get(&id).copied().unwrap_or(0);
        let ppm = self.cfg.clock_rate_ppm.get(&id).copied().unwrap_or(0);
        let drifted = (self.now_ms as i128) + (self.now_ms as i128) * (ppm as i128) / 1_000_000;
        (drifted + offset as i128).max(0) as u64
    }

    pub fn partition(&mut self, a: NodeId, b: NodeId) {
        let key = if a < b { (a, b) } else { (b, a) };
        self.partitions.insert(key);
    }

    pub fn heal(&mut self, a: NodeId, b: NodeId) {
        let key = if a < b { (a, b) } else { (b, a) };
        self.partitions.remove(&key);
    }

    pub fn heal_all(&mut self) {
        self.partitions.clear();
    }

    pub fn isolate(&mut self, id: NodeId) {
        let others: Vec<_> = self.nodes.keys().copied().filter(|&x| x != id).collect();
        for o in others {
            self.partition(id, o);
        }
    }

    fn is_partitioned(&self, a: NodeId, b: NodeId) -> bool {
        let key = if a < b { (a, b) } else { (b, a) };
        self.partitions.contains(&key)
    }

    pub fn send_all(&mut self, from: NodeId, outbound: Vec<Outbound>) {
        for o in outbound {
            self.enqueue(from, o.to, o.msg);
        }
    }

    pub fn enqueue(&mut self, from: NodeId, to: NodeId, msg: Message) {
        if to >= 10_000 {
            self.client_replies.push((to, msg));
            return;
        }
        if from != to && self.is_partitioned(from, to) {
            self.dropped += 1;
            return;
        }
        if from != to && self.rng.gen::<f64>() < self.cfg.drop_prob {
            self.dropped += 1;
            return;
        }
        let delay = if from == to {
            0
        } else if self.cfg.delay_min_ms == self.cfg.delay_max_ms {
            self.cfg.delay_min_ms
        } else {
            self.rng
                .gen_range(self.cfg.delay_min_ms..=self.cfg.delay_max_ms)
        };
        let deliver_at = self.now_ms.saturating_add(delay);
        self.seq += 1;
        self.queue.push(ScheduledMsg {
            deliver_at,
            seq: self.seq,
            from,
            to,
            msg,
        });
    }

    fn deliver_due(&mut self) {
        while let Some(top) = self.queue.peek() {
            if top.deliver_at > self.now_ms {
                break;
            }
            let m = self.queue.pop().unwrap();
            self.deliver(m);
        }
    }

    fn tick_all(&mut self) {
        let ids: Vec<_> = self.nodes.keys().copied().collect();
        for id in ids {
            let t = self.node_time(id);
            let out = {
                let node = self.nodes.get_mut(&id).unwrap();
                node.tick(t)
            };
            self.send_all(id, out);
        }
        self.last_tick_ms = self.now_ms;
    }

    /// Advance simulation by `dt_ms`, delivering due messages and ticking nodes each ms.
    pub fn advance(&mut self, dt_ms: u64) {
        let target = self.now_ms + dt_ms;
        while self.now_ms < target {
            self.deliver_due();
            if self.last_tick_ms != self.now_ms {
                self.tick_all();
                self.deliver_due();
            }
            // Jump to next interesting time if possible.
            let next_msg = self.queue.peek().map(|m| m.deliver_at);
            let next = match next_msg {
                Some(t) if t > self.now_ms && t <= target => t,
                _ => self.now_ms + 1,
            };
            if next > target {
                break;
            }
            // Ensure we tick at least once per ms when timers matter: step 1ms.
            self.now_ms = if next == self.now_ms {
                self.now_ms + 1
            } else {
                // Still tick every ms for election timeouts.
                self.now_ms + 1
            };
        }
        self.now_ms = target;
        self.deliver_due();
        if self.last_tick_ms != self.now_ms {
            self.tick_all();
            self.deliver_due();
        }
    }

    fn deliver(&mut self, m: ScheduledMsg) {
        if m.from != m.to && self.is_partitioned(m.from, m.to) {
            self.dropped += 1;
            return;
        }
        self.delivered += 1;
        let t = self.node_time(m.to);
        let out = {
            let Some(node) = self.nodes.get_mut(&m.to) else {
                return;
            };
            node.step(m.from, m.msg, t)
        };
        self.send_all(m.to, out);
    }

    pub fn wait_for_leader(&mut self, timeout_ms: u64) -> Option<NodeId> {
        let start = self.now_ms;
        while self.now_ms.saturating_sub(start) < timeout_ms {
            if let Some(id) = self.leader_id() {
                return Some(id);
            }
            self.advance(1);
        }
        self.leader_id()
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        let mut leaders: Vec<_> = self
            .nodes
            .values()
            .filter(|n| n.role == Role::Leader)
            .map(|n| (n.current_term, n.id))
            .collect();
        if leaders.is_empty() {
            return None;
        }
        leaders.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        let best_term = leaders[0].0;
        let at_best: Vec<_> = leaders
            .into_iter()
            .filter(|(t, _)| *t == best_term)
            .map(|(_, id)| id)
            .collect();
        if at_best.len() == 1 {
            Some(at_best[0])
        } else {
            None
        }
    }

    pub fn leaders_by_term(&self) -> HashMap<u64, Vec<NodeId>> {
        let mut map: HashMap<u64, Vec<NodeId>> = HashMap::new();
        for n in self.nodes.values() {
            if n.role == Role::Leader {
                map.entry(n.current_term).or_default().push(n.id);
            }
        }
        map
    }

    pub fn propose(
        &mut self,
        leader: NodeId,
        client_id: u64,
        req_id: u64,
        command: Vec<u8>,
    ) -> Option<Message> {
        let client_addr = 10_000 + client_id;
        let t = self.node_time(leader);
        let out = {
            let node = self.nodes.get_mut(&leader)?;
            node.step(
                client_addr,
                Message::ClientPropose {
                    client_id,
                    req_id,
                    command,
                },
                t,
            )
        };
        let mut immediate = None;
        let mut rest = Vec::new();
        for o in out {
            if o.to == client_addr {
                if matches!(o.msg, Message::ClientProposeReply { .. }) {
                    immediate = Some(o.msg);
                }
            } else {
                rest.push(o);
            }
        }
        self.send_all(leader, rest);
        immediate
    }

    pub fn wait_reply(&mut self, client_id: u64, req_id: u64, timeout_ms: u64) -> Option<Message> {
        let start = self.now_ms;
        let client_addr = 10_000 + client_id;
        while self.now_ms.saturating_sub(start) < timeout_ms {
            if let Some(pos) = self.client_replies.iter().position(|(to, m)| {
                *to == client_addr
                    && matches!(
                        m,
                        Message::ClientProposeReply { req_id: r, .. } if *r == req_id
                    )
            }) {
                let (_, msg) = self.client_replies.remove(pos);
                return Some(msg);
            }
            self.advance(1);
        }
        None
    }

    pub fn total_node_bytes(&self) -> u64 {
        self.nodes
            .values()
            .map(|n| n.bytes_sent + n.bytes_recv)
            .sum()
    }

    /// Committed logs agree on overlapping indices (Raft log matching property).
    pub fn check_log_matching(&self) -> bool {
        let ids: Vec<_> = self.nodes.keys().copied().collect();
        for i in 0..ids.len() {
            for j in (i + 1)..ids.len() {
                let a = &self.nodes[&ids[i]];
                let b = &self.nodes[&ids[j]];
                let up_to = a.commit_index.min(b.commit_index);
                for idx in 1..=up_to {
                    let ta = term_for(a, idx);
                    let tb = term_for(b, idx);
                    match (ta, tb) {
                        (Some(x), Some(y)) if x != y => return false,
                        _ => {}
                    }
                }
            }
        }
        true
    }
}

fn term_for(node: &RaftNode, idx: u64) -> Option<u64> {
    if idx < node.log.last_included_index() {
        return None;
    }
    if idx == node.log.last_included_index() {
        return Some(node.log.last_included_term());
    }
    node.log.term_at(idx)
}
