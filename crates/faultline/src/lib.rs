//! Faultline: a from-scratch Raft KV store, a deterministic simulator that breaks it on purpose,
//! a linearizability checker that judges the result, and a shrinker that minimises failures.
//!
//! Everything here is pure and single-threaded: no I/O, no wall clock, no global state. The same
//! [`scenario::Scenario`] always produces the same [`sim::RunReport`], natively and in WebAssembly.

pub mod bugs;
pub mod check;
pub mod config;
pub mod explain;
pub mod kv;
pub mod mc;
pub mod paxos;
pub mod raft;
pub mod replica;
pub mod rng;
pub mod scenario;
pub mod search;
pub mod shrink;
pub mod sim;
pub mod vr;

pub type NodeId = u8;
pub type Term = u64;
pub type Index = u64;

/// Upper bound on node slots in one simulated cluster.
pub const MAX_NODES: usize = 7;
