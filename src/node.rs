//! Raft peer state machine: election, replication, snapshots, client propose.

use crate::kv::{decode_command, encode_result, KvCommand, KvResult, KvStore};
use crate::storage::LogStore;
use crate::types::{ApplyMsg, Entry, LogIndex, Message, NodeId, Outbound, RaftConfig, Role, Term};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use std::collections::{HashMap, HashSet};

#[derive(Debug)]
pub struct RaftNode {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub cfg: RaftConfig,
    pub role: Role,
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: LogStore,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub leader_id: Option<NodeId>,
    // Leader volatile state
    next_index: HashMap<NodeId, LogIndex>,
    match_index: HashMap<NodeId, LogIndex>,
    votes: HashSet<NodeId>,
    // Timers (virtual ms)
    election_deadline: u64,
    heartbeat_due: u64,
    rng: SmallRng,
    // Pending client replies keyed by log index
    pending: HashMap<LogIndex, (u64, u64)>,
    reply_to: HashMap<LogIndex, NodeId>,
    // State machine
    pub kv: KvStore,
    // Metrics
    pub bytes_sent: u64,
    pub bytes_recv: u64,
    pub elections_started: u64,
    pub became_leader: u64,
}

impl RaftNode {
    pub fn new(id: NodeId, peers: Vec<NodeId>, cfg: RaftConfig, seed: u64) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed ^ id);
        let election_deadline =
            rng.gen_range(cfg.election_timeout_min_ms..=cfg.election_timeout_max_ms);
        Self {
            id,
            peers,
            cfg,
            role: Role::Follower,
            current_term: 0,
            voted_for: None,
            log: LogStore::new(),
            commit_index: 0,
            last_applied: 0,
            leader_id: None,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            votes: HashSet::new(),
            election_deadline,
            heartbeat_due: 0,
            rng,
            pending: HashMap::new(),
            reply_to: HashMap::new(),
            kv: KvStore::new(),
            bytes_sent: 0,
            bytes_recv: 0,
            elections_started: 0,
            became_leader: 0,
        }
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    fn majority(&self) -> usize {
        // `peers` is the full cluster membership, including self.
        self.peers.len() / 2 + 1
    }

    fn reset_election_timeout(&mut self, now: u64) {
        let span = self
            .rng
            .gen_range(self.cfg.election_timeout_min_ms..=self.cfg.election_timeout_max_ms);
        self.election_deadline = now + span;
    }

    fn become_follower(&mut self, term: Term, now: u64) {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
        }
        self.role = Role::Follower;
        self.votes.clear();
        self.reset_election_timeout(now);
    }

    fn become_candidate(&mut self, now: u64) -> Vec<Outbound> {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.leader_id = None;
        self.votes.clear();
        self.votes.insert(self.id);
        self.elections_started += 1;
        self.reset_election_timeout(now);

        let last_log_index = self.log.last_index();
        let last_log_term = self.log.last_term();
        let mut out = Vec::new();
        for &peer in &self.peers {
            if peer == self.id {
                continue;
            }
            out.push(Outbound {
                to: peer,
                msg: Message::RequestVote {
                    term: self.current_term,
                    candidate_id: self.id,
                    last_log_index,
                    last_log_term,
                },
            });
        }
        // Single-node cluster wins immediately.
        if self.votes.len() >= self.majority() {
            out.extend(self.become_leader(now));
        }
        out
    }

    fn become_leader(&mut self, now: u64) -> Vec<Outbound> {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.became_leader += 1;
        self.next_index.clear();
        self.match_index.clear();
        let next = self.log.last_index() + 1;
        for &peer in &self.peers {
            if peer == self.id {
                continue;
            }
            self.next_index.insert(peer, next);
            self.match_index.insert(peer, 0);
        }
        // Append a no-op so commit_index can advance for prior-term entries.
        let idx = self.log.last_index() + 1;
        self.log.append(Entry {
            term: self.current_term,
            index: idx,
            command: crate::kv::encode_command(&KvCommand::Noop),
        });
        self.heartbeat_due = now;
        self.broadcast_append(now)
    }

    fn log_up_to_date(&self, last_log_index: LogIndex, last_log_term: Term) -> bool {
        let my_term = self.log.last_term();
        let my_index = self.log.last_index();
        last_log_term > my_term || (last_log_term == my_term && last_log_index >= my_index)
    }

    /// Advance wall-clock / virtual time. Returns outbound messages.
    pub fn tick(&mut self, now: u64) -> Vec<Outbound> {
        let mut out = Vec::new();
        match self.role {
            Role::Follower | Role::Candidate => {
                if now >= self.election_deadline {
                    out.extend(self.become_candidate(now));
                }
            }
            Role::Leader => {
                if now >= self.heartbeat_due {
                    out.extend(self.broadcast_append(now));
                    self.heartbeat_due = now + self.cfg.heartbeat_interval_ms;
                }
            }
        }
        out.extend(self.apply_committed());
        out.extend(self.maybe_snapshot());
        out
    }

    pub fn step(&mut self, from: NodeId, msg: Message, now: u64) -> Vec<Outbound> {
        self.bytes_recv += estimate_msg_bytes(&msg);
        let mut out = match msg {
            Message::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => self.on_request_vote(from, term, candidate_id, last_log_index, last_log_term, now),
            Message::RequestVoteReply {
                term,
                vote_granted,
                voter_id,
            } => self.on_vote_reply(term, vote_granted, voter_id, now),
            Message::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => self.on_append_entries(
                from,
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                now,
            ),
            Message::AppendEntriesReply {
                term,
                success,
                match_index,
                follower_id,
                conflict_term,
                conflict_index,
            } => self.on_append_reply(
                term,
                success,
                match_index,
                follower_id,
                conflict_term,
                conflict_index,
                now,
            ),
            Message::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                data,
            } => self.on_install_snapshot(
                from,
                term,
                leader_id,
                last_included_index,
                last_included_term,
                data,
                now,
            ),
            Message::InstallSnapshotReply {
                term,
                follower_id,
                last_included_index,
            } => self.on_install_snapshot_reply(term, follower_id, last_included_index, now),
            Message::ClientPropose {
                client_id,
                req_id,
                command,
            } => self.on_client_propose(from, client_id, req_id, command, now),
            Message::ClientProposeReply { .. } => Vec::new(),
        };
        out.extend(self.apply_committed());
        out.extend(self.maybe_snapshot());
        for o in &out {
            self.bytes_sent += estimate_msg_bytes(&o.msg);
        }
        out
    }

    /// Local client propose (same process). Returns reply message if immediate redirect.
    pub fn propose_local(
        &mut self,
        client_id: u64,
        req_id: u64,
        command: Vec<u8>,
        now: u64,
    ) -> (Option<Message>, Vec<Outbound>) {
        // Virtual client address so replies are easy to distinguish from peer RPC.
        let from = 10_000 + client_id;
        let out = self.on_client_propose(from, client_id, req_id, command, now);
        let mut reply = None;
        let mut rest = Vec::new();
        for o in out {
            if matches!(o.msg, Message::ClientProposeReply { .. }) {
                reply = Some(o.msg);
            } else {
                rest.push(o);
            }
        }
        let more = self.apply_committed();
        rest.extend(more);
        rest.extend(self.maybe_snapshot());
        (reply, rest)
    }

    fn on_request_vote(
        &mut self,
        _from: NodeId,
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
        now: u64,
    ) -> Vec<Outbound> {
        if term > self.current_term {
            self.become_follower(term, now);
        }
        let mut grant = false;
        if term == self.current_term
            && (self.voted_for.is_none() || self.voted_for == Some(candidate_id))
            && self.log_up_to_date(last_log_index, last_log_term)
        {
            grant = true;
            self.voted_for = Some(candidate_id);
            self.reset_election_timeout(now);
        }
        vec![Outbound {
            to: candidate_id,
            msg: Message::RequestVoteReply {
                term: self.current_term,
                vote_granted: grant,
                voter_id: self.id,
            },
        }]
    }

    fn on_vote_reply(
        &mut self,
        term: Term,
        vote_granted: bool,
        voter_id: NodeId,
        now: u64,
    ) -> Vec<Outbound> {
        if term > self.current_term {
            self.become_follower(term, now);
            return Vec::new();
        }
        if self.role != Role::Candidate || term != self.current_term {
            return Vec::new();
        }
        if vote_granted {
            self.votes.insert(voter_id);
            if self.votes.len() >= self.majority() {
                return self.become_leader(now);
            }
        }
        Vec::new()
    }

    #[allow(clippy::too_many_arguments)]
    fn on_append_entries(
        &mut self,
        _from: NodeId,
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: LogIndex,
        now: u64,
    ) -> Vec<Outbound> {
        if term < self.current_term {
            return vec![Outbound {
                to: leader_id,
                msg: Message::AppendEntriesReply {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    follower_id: self.id,
                    conflict_term: None,
                    conflict_index: Some(self.log.last_index()),
                },
            }];
        }
        if term > self.current_term {
            self.become_follower(term, now);
        } else {
            self.role = Role::Follower;
            self.reset_election_timeout(now);
        }
        self.leader_id = Some(leader_id);

        // Consistency check
        if prev_log_index > 0 {
            match self.log.term_at(prev_log_index) {
                Some(t) if t == prev_log_term => {}
                Some(t) => {
                    // Conflict: find first index of conflicting term.
                    let conflict_index = self.log.first_index_of_term(t).unwrap_or(prev_log_index);
                    return vec![Outbound {
                        to: leader_id,
                        msg: Message::AppendEntriesReply {
                            term: self.current_term,
                            success: false,
                            match_index: 0,
                            follower_id: self.id,
                            conflict_term: Some(t),
                            conflict_index: Some(conflict_index),
                        },
                    }];
                }
                None => {
                    return vec![Outbound {
                        to: leader_id,
                        msg: Message::AppendEntriesReply {
                            term: self.current_term,
                            success: false,
                            match_index: 0,
                            follower_id: self.id,
                            conflict_term: None,
                            conflict_index: Some(self.log.last_index()),
                        },
                    }];
                }
            }
        }

        // Append new entries, truncating conflicts.
        if !entries.is_empty() {
            let mut i = 0;
            while i < entries.len() {
                let e = &entries[i];
                match self.log.term_at(e.index) {
                    Some(t) if t == e.term => {
                        i += 1;
                        continue;
                    }
                    Some(_) => {
                        self.log.truncate_and_append(e.index, &entries[i..]);
                        break;
                    }
                    None => {
                        self.log.truncate_and_append(e.index, &entries[i..]);
                        break;
                    }
                }
            }
        }

        if leader_commit > self.commit_index {
            self.commit_index = leader_commit.min(self.log.last_index());
        }

        let match_index = if entries.is_empty() {
            prev_log_index
        } else {
            entries.last().map(|e| e.index).unwrap_or(prev_log_index)
        };

        vec![Outbound {
            to: leader_id,
            msg: Message::AppendEntriesReply {
                term: self.current_term,
                success: true,
                match_index,
                follower_id: self.id,
                conflict_term: None,
                conflict_index: None,
            },
        }]
    }

    #[allow(clippy::too_many_arguments)]
    fn on_append_reply(
        &mut self,
        term: Term,
        success: bool,
        match_index: LogIndex,
        follower_id: NodeId,
        conflict_term: Option<Term>,
        conflict_index: Option<LogIndex>,
        now: u64,
    ) -> Vec<Outbound> {
        if term > self.current_term {
            self.become_follower(term, now);
            return Vec::new();
        }
        if self.role != Role::Leader || term != self.current_term {
            return Vec::new();
        }
        if success {
            let mi = self.match_index.entry(follower_id).or_insert(0);
            *mi = (*mi).max(match_index);
            let ni = self.next_index.entry(follower_id).or_insert(1);
            *ni = (*mi) + 1;
            self.advance_commit();
            Vec::new()
        } else {
            // Back off next_index using conflict hints when available.
            let ni = self.next_index.entry(follower_id).or_insert(1);
            if let Some(ci) = conflict_index {
                if let Some(ct) = conflict_term {
                    if let Some(leader_first) = self.log.first_index_of_term(ct) {
                        *ni = leader_first;
                    } else {
                        *ni = ci;
                    }
                } else {
                    *ni = ci + 1;
                }
            } else if *ni > 1 {
                *ni -= 1;
            }
            if *ni < 1 {
                *ni = 1;
            }
            // If follower is behind the snapshot, send snapshot.
            if *ni <= self.log.last_included_index() {
                return self.send_snapshot(follower_id);
            }
            self.send_append_to(follower_id)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_install_snapshot(
        &mut self,
        _from: NodeId,
        term: Term,
        leader_id: NodeId,
        last_included_index: LogIndex,
        last_included_term: Term,
        data: Vec<u8>,
        now: u64,
    ) -> Vec<Outbound> {
        if term < self.current_term {
            return vec![Outbound {
                to: leader_id,
                msg: Message::InstallSnapshotReply {
                    term: self.current_term,
                    follower_id: self.id,
                    last_included_index: self.log.last_included_index(),
                },
            }];
        }
        if term > self.current_term {
            self.become_follower(term, now);
        } else {
            self.role = Role::Follower;
            self.reset_election_timeout(now);
        }
        self.leader_id = Some(leader_id);

        if last_included_index <= self.log.last_included_index() {
            return vec![Outbound {
                to: leader_id,
                msg: Message::InstallSnapshotReply {
                    term: self.current_term,
                    follower_id: self.id,
                    last_included_index: self.log.last_included_index(),
                },
            }];
        }

        self.log
            .install_snapshot(last_included_index, last_included_term, data.clone());
        self.kv.restore(&data);
        self.last_applied = last_included_index;
        self.commit_index = self.commit_index.max(last_included_index);

        vec![Outbound {
            to: leader_id,
            msg: Message::InstallSnapshotReply {
                term: self.current_term,
                follower_id: self.id,
                last_included_index,
            },
        }]
    }

    fn on_install_snapshot_reply(
        &mut self,
        term: Term,
        follower_id: NodeId,
        last_included_index: LogIndex,
        now: u64,
    ) -> Vec<Outbound> {
        if term > self.current_term {
            self.become_follower(term, now);
            return Vec::new();
        }
        if self.role != Role::Leader {
            return Vec::new();
        }
        self.match_index.insert(follower_id, last_included_index);
        self.next_index.insert(follower_id, last_included_index + 1);
        self.advance_commit();
        self.send_append_to(follower_id)
    }

    fn on_client_propose(
        &mut self,
        from: NodeId,
        client_id: u64,
        req_id: u64,
        command: Vec<u8>,
        now: u64,
    ) -> Vec<Outbound> {
        if self.role != Role::Leader {
            return vec![Outbound {
                to: from,
                msg: Message::ClientProposeReply {
                    client_id,
                    req_id,
                    ok: false,
                    leader_hint: self.leader_id,
                    result: Vec::new(),
                },
            }];
        }
        let index = self.log.last_index() + 1;
        self.log.append(Entry {
            term: self.current_term,
            index,
            command,
        });
        self.pending.insert(index, (client_id, req_id));
        self.reply_to.insert(index, from);
        let mut out = self.broadcast_append(now);
        // Single-node: commit immediately via advance.
        self.advance_commit();
        out.extend(self.apply_committed());
        out
    }

    fn advance_commit(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let last = self.log.last_index();
        for n in (self.commit_index + 1)..=last {
            // Count replicas (including self) that have match_index >= n
            let mut count = 1; // leader
            for &peer in &self.peers {
                if peer == self.id {
                    continue;
                }
                if self.match_index.get(&peer).copied().unwrap_or(0) >= n {
                    count += 1;
                }
            }
            if count >= self.majority() && self.log.term_at(n) == Some(self.current_term) {
                self.commit_index = n;
            }
        }
    }

    fn broadcast_append(&mut self, _now: u64) -> Vec<Outbound> {
        let mut out = Vec::new();
        let peers: Vec<_> = self
            .peers
            .iter()
            .copied()
            .filter(|&p| p != self.id)
            .collect();
        for peer in peers {
            if self.next_index.get(&peer).copied().unwrap_or(1) <= self.log.last_included_index() {
                out.extend(self.send_snapshot(peer));
            } else {
                out.extend(self.send_append_to(peer));
            }
        }
        out
    }

    fn send_append_to(&mut self, peer: NodeId) -> Vec<Outbound> {
        let next = self.next_index.get(&peer).copied().unwrap_or(1);
        if next <= self.log.last_included_index() {
            return self.send_snapshot(peer);
        }
        let prev_log_index = next - 1;
        let prev_log_term = self.log.term_at(prev_log_index).unwrap_or(0);
        let entries = self.log.entries_from(next, self.cfg.max_entries_per_append);
        vec![Outbound {
            to: peer,
            msg: Message::AppendEntries {
                term: self.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            },
        }]
    }

    fn send_snapshot(&self, peer: NodeId) -> Vec<Outbound> {
        vec![Outbound {
            to: peer,
            msg: Message::InstallSnapshot {
                term: self.current_term,
                leader_id: self.id,
                last_included_index: self.log.last_included_index(),
                last_included_term: self.log.last_included_term(),
                data: self.log.snapshot_data().to_vec(),
            },
        }]
    }

    fn apply_committed(&mut self) -> Vec<Outbound> {
        let mut out = Vec::new();
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let idx = self.last_applied;
            // Snapshotted entries are already applied.
            if idx <= self.log.last_included_index() {
                continue;
            }
            let Some(entry) = self.log.entry_at(idx).cloned() else {
                break;
            };
            let result = if let Some(cmd) = decode_command(&entry.command) {
                self.kv.apply(&cmd)
            } else {
                KvResult::Ok
            };
            if let Some(&(client_id, req_id)) = self.pending.get(&idx) {
                let target = self.reply_to.remove(&idx).unwrap_or(self.id);
                self.pending.remove(&idx);
                out.push(Outbound {
                    to: target,
                    msg: Message::ClientProposeReply {
                        client_id,
                        req_id,
                        ok: true,
                        leader_hint: Some(self.id),
                        result: encode_result(&result),
                    },
                });
            }
            let _ = ApplyMsg {
                index: idx,
                term: entry.term,
                command: entry.command,
                snapshot: false,
            };
        }
        out
    }

    fn maybe_snapshot(&mut self) -> Vec<Outbound> {
        let threshold = self.cfg.snapshot_threshold as u64;
        if threshold == 0 {
            return Vec::new();
        }
        let uncompacted = self
            .log
            .last_index()
            .saturating_sub(self.log.last_included_index());
        if uncompacted < threshold {
            return Vec::new();
        }
        if self.last_applied <= self.log.last_included_index() {
            return Vec::new();
        }
        let index = self.last_applied;
        let term = self.log.term_at(index).unwrap_or(0);
        let data = self.kv.snapshot();
        self.log.compact_to(index, term, data);
        Vec::new()
    }
}

// Patch: add reply_to field - the struct above references self.reply_to.
// I need to fix the struct definition to include reply_to and fix pending_targets.

fn estimate_msg_bytes(msg: &Message) -> u64 {
    // Approximate serialized size for wire metrics.
    match msg {
        Message::RequestVote { .. } => 40,
        Message::RequestVoteReply { .. } => 24,
        Message::AppendEntries { entries, .. } => {
            48 + entries
                .iter()
                .map(|e| 16 + e.command.len() as u64)
                .sum::<u64>()
        }
        Message::AppendEntriesReply { .. } => 40,
        Message::InstallSnapshot { data, .. } => 40 + data.len() as u64,
        Message::InstallSnapshotReply { .. } => 24,
        Message::ClientPropose { command, .. } => 24 + command.len() as u64,
        Message::ClientProposeReply { result, .. } => 24 + result.len() as u64,
    }
}
