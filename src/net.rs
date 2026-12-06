//! Simple length-prefixed JSON RPC over TCP for local multi-process clusters.

use crate::types::{Message, NodeId};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireEnvelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

pub fn encode_frame(env: &WireEnvelope) -> Vec<u8> {
    let body = serde_json::to_vec(env).expect("wire encode");
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

pub fn read_frame(stream: &mut impl Read) -> std::io::Result<WireEnvelope> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    serde_json::from_slice(&body)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

pub fn write_frame(stream: &mut impl Write, env: &WireEnvelope) -> std::io::Result<()> {
    stream.write_all(&encode_frame(env))?;
    stream.flush()
}

/// Peer directory: node id -> "127.0.0.1:port"
pub type PeerMap = Vec<(NodeId, String)>;

pub struct NetworkHub {
    pub id: NodeId,
    pub addr: String,
    tx_out: Sender<WireEnvelope>,
    rx_in: Receiver<WireEnvelope>,
}

impl NetworkHub {
    pub fn start(id: NodeId, addr: String, peers: PeerMap) -> Self {
        let (tx_in, rx_in) = mpsc::channel();
        let (tx_out, rx_out) = mpsc::channel::<WireEnvelope>();

        // Accept inbound
        let listener = TcpListener::bind(&addr).unwrap_or_else(|e| {
            panic!("bind {addr}: {e}");
        });
        listener.set_nonblocking(false).expect("set blocking");
        let tx_accept = tx_in.clone();
        thread::spawn(move || {
            for conn in listener.incoming() {
                match conn {
                    Ok(mut stream) => {
                        let tx = tx_accept.clone();
                        thread::spawn(move || {
                            while let Ok(env) = read_frame(&mut stream) {
                                let _ = tx.send(env);
                            }
                        });
                    }
                    Err(_) => break,
                }
            }
        });

        // Outbound sender thread
        thread::spawn(move || {
            let mut sockets: std::collections::HashMap<NodeId, TcpStream> =
                std::collections::HashMap::new();
            while let Ok(env) = rx_out.recv() {
                if let Some(addr) = peers
                    .iter()
                    .find(|(i, _)| *i == env.to)
                    .map(|(_, a)| a.clone())
                {
                    let stream = sockets.get_mut(&env.to);
                    let ok = if let Some(s) = stream {
                        write_frame(s, &env).is_ok()
                    } else {
                        false
                    };
                    if !ok {
                        // reconnect with retries
                        for _ in 0..20 {
                            match TcpStream::connect(&addr) {
                                Ok(mut s) => {
                                    s.set_nodelay(true).ok();
                                    if write_frame(&mut s, &env).is_ok() {
                                        sockets.insert(env.to, s);
                                        break;
                                    }
                                }
                                Err(_) => thread::sleep(Duration::from_millis(20)),
                            }
                        }
                    }
                }
            }
        });

        Self {
            id,
            addr,
            tx_out,
            rx_in,
        }
    }

    pub fn send(&self, to: NodeId, msg: Message) {
        let _ = self.tx_out.send(WireEnvelope {
            from: self.id,
            to,
            msg,
        });
    }

    pub fn try_recv(&self) -> Option<WireEnvelope> {
        self.rx_in.try_recv().ok()
    }

    pub fn recv_timeout(&self, dur: Duration) -> Option<WireEnvelope> {
        self.rx_in.recv_timeout(dur).ok()
    }
}
