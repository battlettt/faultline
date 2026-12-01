//! An exhaustive model checker for the same replicas the simulator runs: `raft::Node` and
//! `vr::VrReplica`, through the `Checkable` trait.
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
//!
//! For VR it also checks Leader Completeness: a primary of view `v` holds every op some replica
//! executed in a view before `v`. A lost committed op breaks it as soon as the view change
//! installs the short log, many steps before two replicas execute different ops. VR is not
//! symmetric under renaming (the primary of view `v` is `members[v % n]`), so its states are not
//! reduced that way. Timeless VR fires a timeout whenever the explorer asks, which covers every
//! timing the timed replica can have.

mod checkable;
mod explore;
mod state;

pub use checkable::Checkable;
pub use explore::{check, check_threads, default_threads, McConfig, McReport, McViolation};
pub use state::{Action, McState};

#[cfg(test)]
mod tests;
