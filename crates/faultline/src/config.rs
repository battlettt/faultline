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
    /// Model-checking mode: no clocks. Every `tick` fires at once (followers and candidates
    /// campaign, leaders heartbeat), there is no CheckQuorum, and leader stickiness comes only
    /// from being leader. Removing those time-based restrictions allows more behaviours, not
    /// fewer, so safety shown in this mode covers the timed node as well.
    pub timeless: bool,
    /// Run a PreVote round before every election, so a node that cannot win does not raise
    /// its term and depose a healthy leader.
    pub prevote: bool,
    /// Membership changes go through joint consensus C(old,new), then C(new) (Raft paper,
    /// section 6), which also allows replacing several servers in one change.
    pub joint: bool,
    /// A server being added first catches up as a learner (dissertation, section 4.2.1): the
    /// leader replicates to it without counting it, and proposes the change only once it has
    /// caught up within an election timeout.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub learners: bool,
    /// Followers answer reads too: they ask the leader for a read index, wait until they have
    /// applied up to it, and answer from their own state (Raft dissertation, section 6.4).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub follower_reads: bool,
    /// Snapshots go to a follower in this many parts (0 or 1: whole).
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub snapshot_parts: u8,
    /// VR only: a primary that no majority has answered for a view-change timeout starts a view
    /// change itself (the VR form of Raft's CheckQuorum). The VR papers have no such check, so it
    /// is off unless a profile asks for it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub vr_check_quorum: bool,
    /// VR only: compact applied ops into snapshots and ship snapshots to lagging or recovering
    /// replicas. Off by default so v1/v2 VR golden fingerprints hold.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub vr_snapshots: bool,
    /// Paxos only: a membership change chosen in slot `s` takes effect at slot `s + alpha`, and
    /// at most `alpha` slots are in flight (0: no membership changes).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub paxos_alpha: u64,
    /// Paxos membership changes: ballot `b` belongs to server `b % paxos_owners`.
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub paxos_owners: u8,
    /// VR membership changes (reconfiguration by epochs): how many servers exist, members or
    /// not, so a restarted replica knows whom to ask (0: no membership changes).
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub vr_nodes: u8,
    /// With `vr_nodes`: the first epoch's members are servers `0..vr_voters`, which a spare
    /// (booted with no configuration) needs to know in order to recover.
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub vr_voters: u8,
    /// Client sessions expire after this long without a command, judged by the leader's stamps
    /// in the log (Raft dissertation, section 6.3); 0 keeps them forever.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub session_ttl_us: u64,
    /// The model checker sends reads: the canonical encoding then includes everything a read
    /// depends on (heartbeat rounds, pending reads). Never set by the simulator.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub encode_reads: bool,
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
            timeless: false,
            prevote: false,
            joint: false,
            learners: false,
            follower_reads: false,
            encode_reads: false,
            session_ttl_us: 0,
            snapshot_parts: 0,
            vr_check_quorum: false,
            vr_snapshots: false,
            paxos_alpha: 0,
            paxos_owners: 0,
            vr_nodes: 0,
            vr_voters: 0,
        }
    }
}

fn is_zero_u64(x: &u64) -> bool {
    *x == 0
}

fn is_zero_u8(x: &u8) -> bool {
    *x == 0
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}
