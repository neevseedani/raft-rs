//! Raft consensus in Rust with a deterministic chaos simulator.

pub mod client;
pub mod kv;
pub mod net;
pub mod node;
pub mod sim;
pub mod storage;
pub mod types;

pub use client::KvClient;
pub use kv::{KvCommand, KvResult, KvStore};
pub use node::RaftNode;
pub use sim::{SimConfig, Simulator};
pub use types::{ApplyMsg, Entry, Message, NodeId, Outbound, RaftConfig, Role, Term};
