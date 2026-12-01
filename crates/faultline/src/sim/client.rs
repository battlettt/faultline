//! Simulated clients. Each runs one operation at a time, retries across nodes, and gives up after
//! a deadline, recording the op with an unknown outcome.

use crate::kv::{Mop, Op};
use crate::rng::Rng;
use crate::NodeId;

/// Per-attempt timeout before trying another node.
pub const ATTEMPT_US: u64 = 150_000;
/// Give up on an operation after this long.
pub const DEADLINE_US: u64 = 1_500_000;
/// Pause after a redirect before retrying.
pub const REDIRECT_BACKOFF_US: u64 = 3_000;
/// Think time between operations is uniform in `0..THINK_US`.
pub const THINK_US: u64 = 60_000;
/// A client's session `k` uses the wire id `client + k * SESSION_STRIDE` (session 0 is the
/// client's own id, so runs without expiry look as before).
pub const SESSION_STRIDE: u32 = 1 << 16;

#[derive(Clone, Debug)]
pub struct Pending {
    pub hist: usize,
    pub seq: u64,
    pub op: Op,
    pub deadline: u64,
    pub attempt_deadline: u64,
}

#[derive(Clone, Debug)]
pub struct Client {
    pub id: u32,
    pub rng: Rng,
    pub guess: NodeId,
    pub seq: u64,
    pub cur: Option<Pending>,
    pub epoch: u64,
    /// Sessions this client has started after an expiry.
    pub session: u32,
}

impl Client {
    pub fn new(id: u32, rng: Rng, nodes: u8) -> Client {
        let mut rng = rng;
        let guess = rng.below(nodes as u64) as NodeId;
        Client {
            id,
            rng,
            guess,
            seq: 0,
            cur: None,
            epoch: 0,
            session: 0,
        }
    }

    /// The id this client's requests carry in its current session.
    pub fn wire_id(&self) -> u32 {
        self.id + self.session * SESSION_STRIDE
    }

    /// Draw the next operation: 40% reads, 30% puts, 30% appends, with a value unique to this op.
    pub fn next_op(&mut self, keys: u8) -> Op {
        self.seq += 1;
        let key = format!("k{}", self.rng.below(keys.max(1) as u64));
        let value = format!("{}.{}", self.id, self.seq);
        match self.rng.below(10) {
            0..=3 => Op::Get { key },
            4..=6 => Op::Put { key, value },
            _ => Op::Append { key, value },
        }
    }

    /// Draw a list-append transaction of 1 to 4 steps, each a read (50%) or an append of a value
    /// unique to this run: `client * 1,000,000 + seq * 4 + step`.
    pub fn next_txn(&mut self, keys: u8) -> Op {
        self.seq += 1;
        let n = 1 + self.rng.below(4) as u32;
        let mops = (0..n)
            .map(|i| {
                let key = format!("k{}", self.rng.below(keys.max(1) as u64));
                if self.rng.below(2) == 0 {
                    Mop::Read { key }
                } else {
                    Mop::Append {
                        key,
                        value: self.id * 1_000_000 + self.seq as u32 * 4 + i,
                    }
                }
            })
            .collect();
        Op::Txn { mops, cont: false }
    }
}
