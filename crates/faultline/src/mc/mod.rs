//! An exhaustive model checker for the same `raft::Node` the simulator runs.
//!
//! Breadth-first search over every interleaving of message deliveries, drops, duplicates,
//! timeouts, crashes, restarts and client proposals, inside a stated bound (cluster size, highest
//! term, number of proposals, crashes, drops and duplicates, messages in flight). Nodes run in
//! `timeless` mode, so time is not part of the state. States are deduplicated by a 128-bit hash
//! of a canonical encoding, minimised over every renaming of the nodes (symmetry reduction).
//!
//! It checks Election Safety (one leader per term, ever) and State Machine Safety (no two nodes
//! apply different entries at one index, ever). Both are history properties, so the state carries
//! the history it needs: which node led each term and which entry was applied at each index.
//! Linearizability of reads is not checked here; the simulator does that.

mod explore;
mod state;

pub use explore::{check, McConfig, McReport, McViolation};
pub use state::{Action, McState};

#[cfg(test)]
mod tests;
