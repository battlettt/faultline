//! Multi-Paxos messages. Requests, replies and the client table are shared with Raft.

use crate::kv::Kv;
use crate::raft::log::Entry;
use crate::{NodeId, Term};
use std::sync::Arc;

/// One log slot as an acceptor holds it: the value and the ballot it was last accepted in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slot {
    pub ballot: u64,
    pub entry: Arc<Entry>,
}

/// An acceptor's slots past its snapshot, shared between messages without copying.
pub type PaxosLog = Arc<Vec<Slot>>;

/// Which acceptors choose each slot: `(first slot, members)`, in slot order.
pub type Configs = Arc<Vec<(u64, Vec<NodeId>)>>;

/// The state machine as of a slot, and the configurations in force from the next slot on.
#[derive(Clone, Debug)]
pub struct SnapState {
    pub kv: Arc<Kv>,
    pub configs: Configs,
}

/// A snapshot as of a slot, shared without copying.
pub type SnapKv = Option<(u64, SnapState)>;

#[derive(Clone, Debug)]
pub enum Msg {
    /// Phase 1a: promise to ignore lower ballots, and say what you accepted from slot `from` on.
    /// `transfer`: the leader asked for this, so it is not held off by the sticky-leader rule.
    Prepare {
        ballot: u64,
        from: u64,
        transfer: bool,
    },
    /// Phase 1b: the slots this acceptor holds from `from` on, each with the ballot it was
    /// accepted in. If it has compacted chosen slots at or past `from`, its snapshot comes too,
    /// and `accepted` starts just after it.
    Promise {
        ballot: u64,
        from: u64,
        snap: SnapKv,
        accepted: Vec<Slot>,
    },
    /// Phase 2a, batched: accept these values in slots `start..`, and the slots up to `commit`
    /// are chosen. With no entries it is the leader's heartbeat.
    Accept {
        ballot: u64,
        start: u64,
        entries: Vec<Arc<Entry>>,
        commit: u64,
    },
    /// The leader has compacted slots this acceptor lacks: its state machine as of `index`
    /// (every slot up to there is chosen).
    Snap {
        ballot: u64,
        index: u64,
        state: SnapState,
        commit: u64,
    },
    /// Phase 2b: every slot up to `upto` holds a value accepted in `ballot` or known chosen.
    Accepted { ballot: u64, upto: u64 },
    /// Refusal: this acceptor has promised a higher ballot.
    Nack { ballot: u64, promised: u64 },
    /// Leadership transfer: the leader of `ballot` asks a caught-up acceptor to run phase 1 now.
    TimeoutNow { ballot: u64 },
    /// Answer to a Prepare from a server that no longer chooses anything: the state machine as of
    /// `index`. What is chosen stays chosen, so it needs no ballot.
    Chosen { index: u64, state: SnapState },
}

impl crate::replica::WireMsg for Msg {
    fn kind(&self) -> &'static str {
        match self {
            Msg::Prepare { .. } => "prepare",
            Msg::Promise { .. } => "promise",
            Msg::Accept { .. } => "accept",
            Msg::Snap { .. } => "snap",
            Msg::Accepted { .. } => "accepted",
            Msg::Nack { .. } => "nack",
            Msg::TimeoutNow { .. } => "timeout_now",
            Msg::Chosen { .. } => "chosen",
        }
    }

    fn term(&self) -> Term {
        match self {
            Msg::Prepare { ballot, .. }
            | Msg::Promise { ballot, .. }
            | Msg::Accept { ballot, .. }
            | Msg::Snap { ballot, .. }
            | Msg::Accepted { ballot, .. }
            | Msg::TimeoutNow { ballot } => *ballot,
            Msg::Nack { promised, .. } => *promised,
            Msg::Chosen { .. } => 0,
        }
    }

    fn describe(&self) -> String {
        match self {
            Msg::Prepare {
                ballot,
                from,
                transfer,
            } => format!(
                "Prepare b{ballot} from slot {from}{}",
                if *transfer { " (transfer)" } else { "" }
            ),
            Msg::TimeoutNow { ballot } => format!("TimeoutNow b{ballot}"),
            Msg::Chosen { index, .. } => format!("Chosen to slot {index}"),
            Msg::Promise {
                ballot,
                from,
                snap,
                accepted,
            } => {
                let (start, pre) = match snap {
                    Some((i, _)) => (i + 1, format!(" snapshot to slot {i},")),
                    None => (*from, String::new()),
                };
                if accepted.is_empty() {
                    format!("Promise b{ballot}{pre} nothing accepted from slot {start}")
                } else {
                    format!(
                        "Promise b{ballot}{pre} slots {start}..{}",
                        start + accepted.len() as u64 - 1
                    )
                }
            }
            Msg::Snap {
                ballot,
                index,
                commit,
                ..
            } => format!("Snapshot b{ballot} to slot {index} commit {commit}"),
            Msg::Accept {
                ballot,
                start,
                entries,
                commit,
            } => {
                if entries.is_empty() {
                    format!("Accept b{ballot} (heartbeat) commit {commit}")
                } else {
                    format!(
                        "Accept b{ballot} slots {start}..{} commit {commit}",
                        start + entries.len() as u64 - 1
                    )
                }
            }
            Msg::Accepted { ballot, upto } => format!("Accepted b{ballot} up to slot {upto}"),
            Msg::Nack { ballot, promised } => {
                format!("Nack b{ballot} (promised b{promised})")
            }
        }
    }
}
