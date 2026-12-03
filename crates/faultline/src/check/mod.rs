//! Judging a run: online Raft safety invariants and offline linearizability.

pub mod core;
pub mod elle;
pub mod history;
pub mod import;
pub mod invariants;
pub mod lin;

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViolationKind {
    /// Two leaders in the same term.
    ElectionSafety,
    /// Two nodes applied different commands at the same log index.
    StateMachineSafety,
    /// The client-visible history has no legal sequential explanation.
    Linearizability,
    /// The transactions are not serializable (an Elle-style anomaly).
    Isolation,
    /// Serializable, but the order contradicts real time: a transaction missed one that had
    /// already finished before it began.
    StrictSerializability,
    /// A new leader (VR: a new primary) lacks an entry that a node had already applied in an
    /// earlier term. Checked by the model checker, for VR.
    LeaderCompleteness,
    /// After the faults settled and a grace period passed, a client operation never completed
    /// although a majority of servers was up and connected.
    Liveness,
}

impl ViolationKind {
    pub fn name(self) -> &'static str {
        match self {
            ViolationKind::ElectionSafety => "election_safety",
            ViolationKind::StateMachineSafety => "state_machine_safety",
            ViolationKind::Linearizability => "linearizability",
            ViolationKind::Isolation => "isolation",
            ViolationKind::StrictSerializability => "strict_serializability",
            ViolationKind::LeaderCompleteness => "leader_completeness",
            ViolationKind::Liveness => "liveness",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Violation {
    pub kind: ViolationKind,
    pub at_us: u64,
    pub detail: String,
}
