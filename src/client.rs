//! Linearizable Get/Put client against a simulated or live Raft cluster.

use crate::kv::{decode_result, encode_command, KvCommand, KvResult};
use crate::sim::Simulator;
use crate::types::{Message, NodeId};

#[derive(Debug)]
pub struct KvClient {
    pub client_id: u64,
    next_req: u64,
    pub leader_hint: Option<NodeId>,
}

impl KvClient {
    pub fn new(client_id: u64) -> Self {
        Self {
            client_id,
            next_req: 1,
            leader_hint: None,
        }
    }

    pub fn put(
        &mut self,
        sim: &mut Simulator,
        key: &str,
        value: &str,
        timeout_ms: u64,
    ) -> Result<(), String> {
        let cmd = encode_command(&KvCommand::Put {
            key: key.to_string(),
            value: value.to_string(),
        });
        match self.round_trip(sim, cmd, timeout_ms)? {
            KvResult::Ok => Ok(()),
            other => Err(format!("unexpected put result: {other:?}")),
        }
    }

    pub fn get(
        &mut self,
        sim: &mut Simulator,
        key: &str,
        timeout_ms: u64,
    ) -> Result<Option<String>, String> {
        let cmd = encode_command(&KvCommand::Get {
            key: key.to_string(),
        });
        match self.round_trip(sim, cmd, timeout_ms)? {
            KvResult::Value(v) => Ok(v),
            other => Err(format!("unexpected get result: {other:?}")),
        }
    }

    fn round_trip(
        &mut self,
        sim: &mut Simulator,
        command: Vec<u8>,
        timeout_ms: u64,
    ) -> Result<KvResult, String> {
        let req_id = self.next_req;
        self.next_req += 1;
        let deadline = sim.now_ms + timeout_ms;
        let mut attempts = 0u32;
        while sim.now_ms < deadline && attempts < 64 {
            attempts += 1;
            let leader = self
                .leader_hint
                .or_else(|| sim.leader_id())
                .ok_or_else(|| "no leader".to_string())?;
            if let Some(Message::ClientProposeReply {
                ok,
                leader_hint,
                result,
                ..
            }) = sim.propose(leader, self.client_id, req_id, command.clone())
            {
                if let Some(h) = leader_hint {
                    self.leader_hint = Some(h);
                }
                if ok {
                    return decode_result(&result).ok_or_else(|| "bad result".into());
                }
                continue;
            }
            if let Some(msg) = sim.wait_reply(self.client_id, req_id, 50.min(deadline - sim.now_ms))
            {
                if let Message::ClientProposeReply {
                    ok,
                    leader_hint,
                    result,
                    ..
                } = msg
                {
                    if let Some(h) = leader_hint {
                        self.leader_hint = Some(h);
                    }
                    if ok {
                        return decode_result(&result).ok_or_else(|| "bad result".into());
                    }
                }
            } else {
                // Retry: clear hint and wait for leader.
                self.leader_hint = None;
                let _ = sim.wait_for_leader(500);
            }
        }
        Err("timeout".into())
    }
}
