//! Shared Raft identifiers and wire types.

use serde::{Deserialize, Serialize};

pub type NodeId = u64;
pub type Term = u64;
/// Log indices are 1-based. Index 0 means "no entry".
pub type LogIndex = u64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub term: Term,
    pub index: LogIndex,
    pub command: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    RequestVote {
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteReply {
        term: Term,
        vote_granted: bool,
        voter_id: NodeId,
    },
    AppendEntries {
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: LogIndex,
    },
    AppendEntriesReply {
        term: Term,
        success: bool,
        /// Highest log index known to match when success is true; else hint for backoff.
        match_index: LogIndex,
        /// Follower's last log index (helps leader set next_index).
        follower_id: NodeId,
        conflict_term: Option<Term>,
        conflict_index: Option<LogIndex>,
    },
    InstallSnapshot {
        term: Term,
        leader_id: NodeId,
        last_included_index: LogIndex,
        last_included_term: Term,
        data: Vec<u8>,
    },
    InstallSnapshotReply {
        term: Term,
        follower_id: NodeId,
        last_included_index: LogIndex,
    },
    /// Client command destined for the leader. Payload is a serialized KvCommand.
    ClientPropose {
        client_id: u64,
        req_id: u64,
        command: Vec<u8>,
    },
    ClientProposeReply {
        client_id: u64,
        req_id: u64,
        ok: bool,
        /// Leader id if redirected; else None on success or unknown.
        leader_hint: Option<NodeId>,
        result: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outbound {
    pub to: NodeId,
    pub msg: Message,
}

/// Applied command delivered to the state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyMsg {
    pub index: LogIndex,
    pub term: Term,
    pub command: Vec<u8>,
    pub snapshot: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct RaftConfig {
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
    /// Compact when log length exceeds this many entries past the last snapshot.
    pub snapshot_threshold: usize,
    pub max_entries_per_append: usize,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            heartbeat_interval_ms: 50,
            snapshot_threshold: 64,
            max_entries_per_append: 64,
        }
    }
}
