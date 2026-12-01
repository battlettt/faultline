//! Simulated disk. A node writes to `cur`; only [`Storage::sync`] makes a write durable. A crash
//! decides, by [`DiskMode`], what of the unsynced state survives.

use super::log::{Log, Snapshot};
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Persistent {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Log,
    pub snapshot: Arc<Snapshot>,
    /// Set by a `Corrupt` crash: the log entry at this index fails its checksum. The node finds
    /// it when it restarts and reads its log back.
    pub damaged: Option<Index>,
    /// After truncating a damaged log, the node takes no part in elections until its log holds
    /// an entry from a term above this one (kept with the term and vote, which are checksummed
    /// apart from the log).
    pub repair_term: Option<Term>,
}

/// What survives a crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskMode {
    /// The process died but the OS kept its page cache: every write survives.
    Clean,
    /// Power loss: everything not synced is gone.
    LoseUnsynced,
    /// Power loss mid-write: a random prefix of the unsynced log appends survives.
    TornUnsynced,
    /// Power loss, and one synced log entry is damaged on the platter: a random entry past the
    /// snapshot fails its checksum when the node restarts. The node must not simply truncate
    /// and carry on: it may have acknowledged the entries it lost (Alagappan et al., FAST 2018).
    Corrupt,
    /// The disk is replaced. Outside Raft's fault model: a node that forgets its vote and log
    /// can break safety, and the lab shows that it does.
    Wipe,
}

#[derive(Clone, Debug)]
pub struct Storage {
    pub cur: Persistent,
    /// Shared between copies of this storage (the model checker clones nodes) until a sync.
    durable: Arc<Persistent>,
    /// Planted bug `vote_not_persisted`: the vote is never part of what reaches disk.
    pub drop_vote: bool,
    pub syncs: u64,
}

impl Storage {
    pub fn new(config: Vec<NodeId>) -> Storage {
        let p = Persistent {
            term: 0,
            voted_for: None,
            log: Log::new(0, 0),
            snapshot: Arc::new(Snapshot {
                index: 0,
                term: 0,
                kv: Default::default(),
                config,
                joint: None,
            }),
            damaged: None,
            repair_term: None,
        };
        Storage {
            cur: p.clone(),
            durable: Arc::new(p),
            drop_vote: false,
            syncs: 0,
        }
    }

    pub fn sync(&mut self) {
        if self.cur != *self.durable {
            self.durable = Arc::new(self.cur.clone());
            self.syncs += 1;
        }
        if self.drop_vote && self.durable.voted_for.is_some() {
            Arc::make_mut(&mut self.durable).voted_for = None;
        }
    }

    pub fn durable(&self) -> &Persistent {
        &self.durable
    }

    /// Apply a crash. Returns a short description of what was lost, for the trace.
    pub fn crash(&mut self, mode: DiskMode, rng: &mut Rng) -> &'static str {
        let what = match mode {
            DiskMode::Clean => "kept page cache",
            DiskMode::LoseUnsynced => {
                self.cur = (*self.durable).clone();
                "lost unsynced writes"
            }
            DiskMode::TornUnsynced => {
                let d = &self.durable;
                let c = &self.cur;
                let extends = d.snapshot.index == c.snapshot.index
                    && d.log.snap_index == c.log.snap_index
                    && c.log.entries.len() >= d.log.entries.len()
                    && c.log.entries[..d.log.entries.len()]
                        .iter()
                        .zip(&d.log.entries)
                        .all(|(a, b)| Arc::ptr_eq(a, b) || a == b);
                if extends {
                    let extra = (c.log.entries.len() - d.log.entries.len()) as u64;
                    let keep = rng.below(extra + 1) as usize;
                    let mut log = d.log.clone();
                    log.entries
                        .extend_from_slice(&c.log.entries[d.log.entries.len()..][..keep]);
                    let mut p = (**d).clone();
                    p.log = log;
                    self.cur = p;
                } else {
                    self.cur = (*self.durable).clone();
                }
                "tore unsynced log tail"
            }
            DiskMode::Corrupt => {
                self.cur = (*self.durable).clone();
                let n = self.cur.log.entries.len() as u64;
                if n > 0 {
                    let i = self.cur.log.snap_index + 1 + rng.below(n);
                    self.cur.damaged = Some(self.cur.damaged.map_or(i, |d| d.min(i)));
                }
                "damaged a synced log entry"
            }
            DiskMode::Wipe => {
                let config = Vec::new();
                *self = Storage::new(config);
                "wiped disk"
            }
        };
        if self.drop_vote {
            self.cur.voted_for = None;
        }
        self.durable = Arc::new(self.cur.clone());
        what
    }
}
