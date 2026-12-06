//! Toy key-value state machine used for linearizable Get/Put demos.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvCommand {
    Put {
        key: String,
        value: String,
    },
    /// Logged read for linearizability.
    Get {
        key: String,
    },
    /// No-op used for leader confirmation / padding.
    Noop,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvResult {
    Ok,
    Value(Option<String>),
}

#[derive(Debug, Clone, Default)]
pub struct KvStore {
    map: HashMap<String, String>,
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, cmd: &KvCommand) -> KvResult {
        match cmd {
            KvCommand::Put { key, value } => {
                self.map.insert(key.clone(), value.clone());
                KvResult::Ok
            }
            KvCommand::Get { key } => KvResult::Value(self.map.get(key).cloned()),
            KvCommand::Noop => KvResult::Ok,
        }
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.map.get(key)
    }

    pub fn snapshot(&self) -> Vec<u8> {
        serde_json::to_vec(&self.map).expect("kv snapshot serialize")
    }

    pub fn restore(&mut self, data: &[u8]) {
        if data.is_empty() {
            self.map.clear();
            return;
        }
        self.map = serde_json::from_slice(data).unwrap_or_default();
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

pub fn encode_command(cmd: &KvCommand) -> Vec<u8> {
    serde_json::to_vec(cmd).expect("encode KvCommand")
}

pub fn decode_command(bytes: &[u8]) -> Option<KvCommand> {
    serde_json::from_slice(bytes).ok()
}

pub fn encode_result(res: &KvResult) -> Vec<u8> {
    serde_json::to_vec(res).expect("encode KvResult")
}

pub fn decode_result(bytes: &[u8]) -> Option<KvResult> {
    serde_json::from_slice(bytes).ok()
}
