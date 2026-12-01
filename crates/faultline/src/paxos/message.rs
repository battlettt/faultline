//! Multi-Paxos messages. Requests, replies and the client table are shared with Raft.

use crate::raft::log::Entry;
use crate::Term;
use std::sync::Arc;

/// One log slot as an acceptor holds it: the value and the ballot it was last accepted in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slot {
    pub ballot: u64,
    pub entry: Arc<Entry>,
}

/// An acceptor's slots from 1 on, shared between messages without copying.
pub type PaxosLog = Arc<Vec<Slot>>;

#[derive(Clone, Debug)]
pub enum Msg {
    /// Phase 1a: promise to ignore lower ballots, and say what you accepted from slot `from` on.
    Prepare { ballot: u64, from: u64 },
    /// Phase 1b: the slots this acceptor holds from `from` on, each with the ballot it was
    /// accepted in.
    Promise {
        ballot: u64,
        from: u64,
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
    /// Phase 2b: every slot up to `upto` holds a value accepted in `ballot` or known chosen.
    Accepted { ballot: u64, upto: u64 },
    /// Refusal: this acceptor has promised a higher ballot.
    Nack { ballot: u64, promised: u64 },
}

impl crate::replica::WireMsg for Msg {
    fn kind(&self) -> &'static str {
        match self {
            Msg::Prepare { .. } => "prepare",
            Msg::Promise { .. } => "promise",
            Msg::Accept { .. } => "accept",
            Msg::Accepted { .. } => "accepted",
            Msg::Nack { .. } => "nack",
        }
    }

    fn term(&self) -> Term {
        match self {
            Msg::Prepare { ballot, .. }
            | Msg::Promise { ballot, .. }
            | Msg::Accept { ballot, .. }
            | Msg::Accepted { ballot, .. } => *ballot,
            Msg::Nack { promised, .. } => *promised,
        }
    }

    fn describe(&self) -> String {
        match self {
            Msg::Prepare { ballot, from } => format!("Prepare b{ballot} from slot {from}"),
            Msg::Promise {
                ballot,
                from,
                accepted,
            } => {
                if accepted.is_empty() {
                    format!("Promise b{ballot} (nothing accepted from slot {from})")
                } else {
                    format!(
                        "Promise b{ballot} slots {from}..{}",
                        from + accepted.len() as u64 - 1
                    )
                }
            }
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
