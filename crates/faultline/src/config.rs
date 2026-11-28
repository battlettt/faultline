use crate::bugs::BugSet;
use serde::{Deserialize, Serialize};

/// How the leader serves linearizable reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadMode {
    /// Record the commit index, confirm leadership with a heartbeat round, wait until applied.
    /// Correct under any clock behaviour.
    #[default]
    ReadIndex,
    /// Serve locally while a lease holds. Correct only while clock drift stays inside
    /// `drift_bound_ppm`.
    Lease,
}

/// Timing and behaviour knobs for one Raft node. All durations are in microseconds of the
/// node's own (possibly drifting) local clock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RaftConfig {
    pub heartbeat_us: u64,
    pub election_min_us: u64,
    pub election_max_us: u64,
    /// Compact the log once this many applied entries sit above the last snapshot.
    pub snapshot_threshold: u64,
    pub max_entries_per_append: usize,
    pub read_mode: ReadMode,
    /// The clock drift the lease logic assumes is never exceeded, in parts per million.
    pub drift_bound_ppm: u32,
    pub bugs: BugSet,
}

impl Default for RaftConfig {
    fn default() -> Self {
        RaftConfig {
            heartbeat_us: 50_000,
            election_min_us: 300_000,
            election_max_us: 600_000,
            snapshot_threshold: 64,
            max_entries_per_append: 32,
            read_mode: ReadMode::ReadIndex,
            drift_bound_ppm: 1_000,
            bugs: BugSet::NONE,
        }
    }
}
