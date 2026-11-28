//! Optional, compact recording of a run for the lab's time-travel view.

use serde::Serialize;

/// Endpoint ids in recordings: servers are `0..nodes`, client `c` is `100 + c`.
pub const CLIENT_BASE: u32 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Fate {
    Delivered,
    Dropped,
    Partitioned,
    NodeDown,
    InFlight,
}

#[derive(Clone, Debug, Serialize)]
pub struct MsgRec {
    pub from: u32,
    pub to: u32,
    pub sent: u64,
    pub at: u64,
    pub kind: &'static str,
    pub text: String,
    pub fate: Fate,
    pub dup: bool,
}

/// What a node looks like from outside, compactly: `[up, role, term, commit, last, snap,
/// applied, voted_for, leader, config_bits]`. Role: 0 follower, 1 candidate, 2 leader.
/// `voted_for` and `leader` are -1 for none.
pub type NodeView = [i64; 10];

#[derive(Clone, Debug, Serialize)]
pub struct Step {
    pub t: u64,
    /// Value of the world's event counter after this step (for replaying to it).
    pub e: u64,
    pub kind: &'static str,
    pub text: String,
    /// Index into `msgs` for message events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msg: Option<u32>,
    /// Index into the history for client events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub op: Option<u32>,
    /// Only the nodes whose view changed in this step: `(node, view)`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<(u8, NodeView)>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Recording {
    pub initial: Vec<NodeView>,
    pub steps: Vec<Step>,
    pub msgs: Vec<MsgRec>,
    #[serde(skip)]
    pub last: Vec<NodeView>,
}
