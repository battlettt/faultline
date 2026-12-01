use super::log::{Entry, Snapshot};
use crate::kv::{Op, Response};
use crate::{Index, NodeId, Term};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub enum Msg {
    Vote {
        term: Term,
        last_index: Index,
        last_term: Term,
        /// The candidate campaigns because the leader handed over (`TimeoutNow`): voters skip
        /// leader stickiness, so the old leader's followers can elect it. The log check stays.
        transfer: bool,
    },
    VoteResp {
        term: Term,
        granted: bool,
    },
    /// PreVote (Raft thesis, section 9.6): "would you vote for me at `term`?" Neither side
    /// changes its term or its vote.
    PreVote {
        term: Term,
        last_index: Index,
        last_term: Term,
    },
    /// `term` echoes the term asked about when granted, or the responder's own when refused.
    PreVoteResp {
        term: Term,
        granted: bool,
    },
    Append {
        term: Term,
        prev_index: Index,
        prev_term: Term,
        entries: Vec<Arc<Entry>>,
        commit: Index,
        /// Heartbeat round, echoed back. Used to confirm leadership for reads.
        round: u64,
    },
    AppendResp {
        term: Term,
        success: bool,
        match_index: Index,
        conflict_index: Index,
        conflict_term: Option<Term>,
        round: u64,
    },
    /// Part `part` of `parts` of a snapshot (one part unless `RaftConfig::snapshot_parts`).
    /// The whole snapshot rides along by pointer; the receiver takes only its part of the state.
    Snap {
        term: Term,
        snap: Arc<Snapshot>,
        round: u64,
        part: u8,
        parts: u8,
    },
    SnapResp {
        term: Term,
        /// The snapshot index now installed (0: none). With `got` above 0, nothing is installed
        /// yet: the follower holds the first `got` parts of the snapshot at `index`.
        index: Index,
        got: u8,
        round: u64,
    },
    /// Leadership transfer (Raft dissertation, section 3.10): the leader tells a caught-up
    /// voter to start an election now.
    TimeoutNow {
        term: Term,
    },
    /// Follower read (dissertation, section 6.4): a follower asks the leader for a read index on
    /// behalf of client `client`'s request `seq`.
    ReadIndex {
        term: Term,
        client: u32,
        seq: u64,
    },
    /// The leader's answer, once a heartbeat round has confirmed it still leads: the follower
    /// may answer the read after applying up to `index`.
    ReadIndexResp {
        term: Term,
        client: u32,
        seq: u64,
        index: Index,
    },
}

impl Msg {
    pub fn term(&self) -> Term {
        match self {
            Msg::Vote { term, .. }
            | Msg::VoteResp { term, .. }
            | Msg::PreVote { term, .. }
            | Msg::PreVoteResp { term, .. }
            | Msg::Append { term, .. }
            | Msg::AppendResp { term, .. }
            | Msg::Snap { term, .. }
            | Msg::SnapResp { term, .. }
            | Msg::TimeoutNow { term }
            | Msg::ReadIndex { term, .. }
            | Msg::ReadIndexResp { term, .. } => *term,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Msg::Vote { .. } => "vote",
            Msg::VoteResp { .. } => "vote_resp",
            Msg::PreVote { .. } => "prevote",
            Msg::PreVoteResp { .. } => "prevote_resp",
            Msg::Append { entries, .. } if entries.is_empty() => "heartbeat",
            Msg::Append { .. } => "append",
            Msg::AppendResp { .. } => "append_resp",
            Msg::Snap { .. } => "snapshot",
            Msg::SnapResp { .. } => "snapshot_resp",
            Msg::TimeoutNow { .. } => "timeout_now",
            Msg::ReadIndex { .. } => "read_index",
            Msg::ReadIndexResp { .. } => "read_index_resp",
        }
    }

    /// One-line human description for the lab's timeline.
    pub fn describe(&self) -> String {
        match self {
            Msg::Vote {
                term,
                last_index,
                last_term,
                transfer,
            } => format!(
                "RequestVote t{term} last {last_index}@t{last_term}{}",
                if *transfer { " (transfer)" } else { "" }
            ),
            Msg::TimeoutNow { term } => format!("TimeoutNow t{term}"),
            Msg::ReadIndex { term, client, .. } => format!("ReadIndex t{term} for c{client}"),
            Msg::ReadIndexResp {
                term,
                client,
                index,
                ..
            } => format!("ReadIndex t{term} for c{client}: {index}"),
            Msg::VoteResp { term, granted } => {
                format!(
                    "Vote t{term} {}",
                    if *granted { "granted" } else { "refused" }
                )
            }
            Msg::PreVote {
                term,
                last_index,
                last_term,
            } => format!("PreVote t{term} last {last_index}@t{last_term}"),
            Msg::PreVoteResp { term, granted } => format!(
                "PreVote t{term} {}",
                if *granted { "granted" } else { "refused" }
            ),
            Msg::Append {
                term,
                prev_index,
                entries,
                commit,
                ..
            } => {
                if entries.is_empty() {
                    format!("Heartbeat t{term} prev {prev_index} commit {commit}")
                } else {
                    format!(
                        "Append t{term} [{}..{}] commit {commit}",
                        prev_index + 1,
                        prev_index + entries.len() as Index
                    )
                }
            }
            Msg::AppendResp {
                term,
                success,
                match_index,
                conflict_index,
                ..
            } => {
                if *success {
                    format!("Ack t{term} match {match_index}")
                } else {
                    format!("Nack t{term} retry from {conflict_index}")
                }
            }
            Msg::Snap {
                term,
                snap,
                part,
                parts,
                ..
            } if *parts > 1 => {
                format!(
                    "InstallSnapshot t{term} up to {}, part {} of {parts}",
                    snap.index,
                    part + 1
                )
            }
            Msg::Snap { term, snap, .. } => {
                format!("InstallSnapshot t{term} up to {}", snap.index)
            }
            Msg::SnapResp {
                term, index, got, ..
            } if *got > 0 => format!("Snapshot ack t{term}: {got} parts of {index}"),
            Msg::SnapResp { term, index, .. } => format!("Snapshot ack t{term} {index}"),
        }
    }
}

/// A message between servers. Generic so other protocols can share the simulator; Raft uses the
/// default.
#[derive(Clone, Debug)]
pub struct Envelope<M = Msg> {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: M,
}

#[derive(Clone, Debug)]
pub struct ClientRequest {
    pub client: u32,
    pub seq: u64,
    pub op: Op,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Ok(Response),
    NotLeader(Option<NodeId>),
}

#[derive(Clone, Debug)]
pub struct ClientReply {
    pub client: u32,
    pub seq: u64,
    pub from: NodeId,
    pub reply: Reply,
}
