//! Planted bugs. Each one is a small, realistic mistake that a Raft implementation could ship
//! with. They are toggled at runtime so the browser lab and the CI sweeps exercise the exact same
//! binary as the correct build.

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Bug {
    /// Grants a vote before syncing the new term and vote to disk.
    VoteNotPersisted,
    /// A follower acknowledges appended entries before syncing them.
    AckBeforeFsync,
    /// A leader commits an entry from an earlier term by counting replicas, and skips the
    /// election no-op that would otherwise mask it (Raft paper, Figure 8).
    CommitPriorTerm,
    /// A leader answers reads from its local state without confirming it is still leader.
    StaleLeaderRead,
    /// Lease reads with CheckQuorum off (a configuration etcd documents as unsafe), and the
    /// lease timed from the heartbeat ack for the maximum election timeout with no drift margin.
    LeaseFromAck,
    /// A follower installs a snapshot older than its commit index and discards its log.
    StaleSnapshot,
    /// The state machine applies a retried client command a second time.
    NoDedup,
    /// A leader proposes a membership change before committing an entry of its own term, and
    /// lets several changes be in flight at once.
    EagerConfig,
    /// A leader evaluates a transaction's reads on its applied state when the request arrives
    /// and logs only the result, so the reads and the appends happen at different moments.
    TxnReadAtReceipt,
    /// A leader logs each append of a transaction as its own entry, so other transactions
    /// interleave with its parts.
    TxnSplitApply,
    /// A Viewstamped Replication replica that restarted, and so lost its log, rejoins at its old
    /// view without running recovery and acknowledges prepares at once.
    VrSkipRecovery,
    /// Any node answers a read-only transaction from its own applied state, without asking the
    /// leader: serializable, but stale.
    TxnFollowerRead,
    /// With PreVote, a node that wins a pre-vote round takes office at once, as if pre-votes
    /// were votes. Pre-votes are not exclusive, so two nodes can win the same term.
    PrevoteAsVote,
    /// Faultline's own VR bug, as first written: a replica that learns of a view from a Prepare
    /// cuts its log to its commit number and counts itself normal in that view at once.
    VrTruncateOnPrepare,
    /// During joint consensus the leader counts only the new configuration's majority, for
    /// commits and elections, as if the change had already finished.
    JointSingleMajority,
    /// The leader commits only what every voter holds, not a majority. Every commit is still
    /// safe, but one server down stops all progress: a liveness bug, invisible to safety checks.
    CommitNeedsAll,
    /// VR: a new primary waits for a DoViewChange from every replica, not f + 1. Safe, and stuck
    /// whenever a view change starts with one replica down: VR's counterpart of `CommitNeedsAll`.
    VrViewChangeNeedsAll,
    /// Every server waits the same election timeout instead of a random one in a range. After
    /// a leader is lost, candidates time out together and split the vote, term after term.
    FixedElectionTimeout,
    /// A server that its latest configuration removes never campaigns, even before that
    /// configuration commits. If the removed leader is deposed while it alone holds C(new), the
    /// others cannot elect anyone: the leader's longer log keeps its vote from them. Found in
    /// Faultline's own correct build by the model checker's progress probe.
    RemovedNeverCampaigns,
    /// Leadership transfer: a voter grants a vote marked as a transfer without the log check,
    /// trusting that the old leader only hands over to a caught-up server. But the old leader
    /// keeps committing while `TimeoutNow` is in flight, so the target can win with a log that
    /// lacks a committed entry.
    TransferForcesVote,
    /// Faultline's own first version of leadership transfer: a leader keeps serving lease reads
    /// after sending `TimeoutNow`. Transfer votes skip the leader stickiness a lease rests on,
    /// so the target can take office and commit while the old leader, cut off, still answers
    /// reads from its lease.
    TransferKeepsLease,
    /// Follower reads: a follower answers as soon as the leader's read index arrives, from
    /// whatever it has applied, without waiting to apply up to that index.
    FollowerReadNoWait,
    /// Faultline's own ReadIndex before v14: a follower refusing an append from an older term
    /// echoes the request's heartbeat round. A leader that crashed counts rounds from zero in
    /// its next term, so an old round echoed back confirms reads it never confirmed.
    StaleRoundEcho,
    /// Learners: the leader counts the copy on a server it is still catching up toward a
    /// majority sized by the voters alone, so the leader, the learner and one voter in five
    /// "commit" an entry two of the five voters hold.
    LearnerCounts,
    /// Storage faults (Alagappan et al., FAST 2018): a node that finds a damaged log entry on
    /// restart truncates the log there and carries on as a normal voter. It may have
    /// acknowledged the entries it dropped, so it can help elect a leader that lacks a
    /// committed write.
    CorruptTruncates,
    /// Session expiry (dissertation section 6.3) judged by each server's own clock instead of
    /// the leader's stamps in the log. Servers disagree on which sessions are gone, so one
    /// applies a client's next command and another refuses it: the replicas diverge.
    SessionExpiryLocalClock,
    /// Lease reads timed on the wall clock instead of the monotonic one. A step of the leader's
    /// wall clock backwards (an NTP correction) stretches its lease past the point where the
    /// others may elect a new leader.
    LeaseWallClock,
    /// Snapshots in parts: the follower collects parts by number alone, not by which snapshot
    /// they belong to, so parts of an older and a newer snapshot can be installed as one.
    SnapshotChunksMixed,
    /// A leader never checks that a majority still answers it. Cut off in both directions it
    /// is deposed anyway, but a leader that only stops hearing keeps sending heartbeats, so the
    /// others never time out, and nothing commits while a healthy majority waits.
    NoCheckQuorum,
    /// Multi-Paxos: the promise is kept in memory; only accepted slots reach the disk. After a
    /// restart the acceptor's promise falls back to the highest ballot it accepted a value in,
    /// so it can accept a value from a ballot it had promised to ignore.
    PaxosForgetPromise,
    /// Multi-Paxos: a new leader takes, per slot, the value from the first promise that has
    /// one (by acceptor id), not the value accepted in the highest ballot.
    PaxosFirstValue,
    /// Multi-Paxos: a follower told that slots up to `c` are chosen applies whatever it holds
    /// there, even a value from an older ballot that the leader has since replaced.
    PaxosStaleLearn,
    /// Multi-Paxos: a new leader ignores the snapshot that comes with a promise and reads the
    /// slots after it as if they began where it asked, so chosen values land in lower slots.
    PaxosPromiseOffset,
    /// Leadership transfer in Multi-Paxos: the target holds every slot the leader held, so it
    /// skips phase 1 and starts proposing. No acceptor has promised to ignore the old leader,
    /// which goes on choosing values in the same slots.
    PaxosTransferSkipsPhase1,
    /// VR snapshots: in a view change, the new primary picks the longest log by entries left in
    /// memory (`log.len()`) instead of total op number (`snap + log.len()`), so a replica that
    /// compacted its log loses the view change to a lagging replica and committed ops are lost.
    VrDvcLogLen,
    /// Multi-Paxos membership changes: a leader proposes in slots a new configuration chooses
    /// without running phase 1 with a majority of it. The old and new majorities need not
    /// overlap, so it can overwrite a value an earlier leader already had chosen there.
    PaxosConfigSkipsPhase1,
    /// A Multi-Paxos acceptor that lost slots to a damaged disk goes on promising at once. A new
    /// leader takes its empty slots to mean nothing was accepted there, and replaces chosen values.
    PaxosDamagedPromises,
    /// VR reconfiguration: a replica enters the new epoch as soon as the reconfiguration op is
    /// in its log, not once it is committed. A view change in the old group can still drop the
    /// op, and then both groups take writes for the same op numbers.
    VrEpochBeforeCommit,
}

impl Bug {
    pub const ALL: [Bug; 38] = [
        Bug::VoteNotPersisted,
        Bug::AckBeforeFsync,
        Bug::CommitPriorTerm,
        Bug::StaleLeaderRead,
        Bug::LeaseFromAck,
        Bug::StaleSnapshot,
        Bug::NoDedup,
        Bug::EagerConfig,
        Bug::TxnReadAtReceipt,
        Bug::TxnSplitApply,
        Bug::TxnFollowerRead,
        Bug::VrSkipRecovery,
        Bug::PrevoteAsVote,
        Bug::VrTruncateOnPrepare,
        Bug::JointSingleMajority,
        Bug::CommitNeedsAll,
        Bug::VrViewChangeNeedsAll,
        Bug::FixedElectionTimeout,
        Bug::RemovedNeverCampaigns,
        Bug::TransferForcesVote,
        Bug::TransferKeepsLease,
        Bug::FollowerReadNoWait,
        Bug::StaleRoundEcho,
        Bug::LearnerCounts,
        Bug::CorruptTruncates,
        Bug::SessionExpiryLocalClock,
        Bug::LeaseWallClock,
        Bug::SnapshotChunksMixed,
        Bug::NoCheckQuorum,
        Bug::PaxosForgetPromise,
        Bug::PaxosFirstValue,
        Bug::PaxosStaleLearn,
        Bug::PaxosPromiseOffset,
        Bug::PaxosTransferSkipsPhase1,
        Bug::VrDvcLogLen,
        Bug::PaxosConfigSkipsPhase1,
        Bug::PaxosDamagedPromises,
        Bug::VrEpochBeforeCommit,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Bug::VoteNotPersisted => "vote_not_persisted",
            Bug::AckBeforeFsync => "ack_before_fsync",
            Bug::CommitPriorTerm => "commit_prior_term",
            Bug::StaleLeaderRead => "stale_leader_read",
            Bug::LeaseFromAck => "lease_from_ack",
            Bug::StaleSnapshot => "stale_snapshot",
            Bug::NoDedup => "no_dedup",
            Bug::EagerConfig => "eager_config",
            Bug::TxnReadAtReceipt => "txn_read_at_receipt",
            Bug::TxnSplitApply => "txn_split_apply",
            Bug::TxnFollowerRead => "txn_follower_read",
            Bug::PrevoteAsVote => "prevote_as_vote",
            Bug::VrTruncateOnPrepare => "vr_truncate_on_prepare",
            Bug::VrSkipRecovery => "vr_skip_recovery",
            Bug::JointSingleMajority => "joint_single_majority",
            Bug::CommitNeedsAll => "commit_needs_all",
            Bug::VrViewChangeNeedsAll => "vr_view_change_needs_all",
            Bug::FixedElectionTimeout => "fixed_election_timeout",
            Bug::RemovedNeverCampaigns => "removed_never_campaigns",
            Bug::TransferForcesVote => "transfer_forces_vote",
            Bug::TransferKeepsLease => "transfer_keeps_lease",
            Bug::FollowerReadNoWait => "follower_read_no_wait",
            Bug::StaleRoundEcho => "stale_round_echo",
            Bug::LearnerCounts => "learner_counts",
            Bug::CorruptTruncates => "corrupt_truncates",
            Bug::SessionExpiryLocalClock => "session_expiry_local_clock",
            Bug::LeaseWallClock => "lease_wall_clock",
            Bug::SnapshotChunksMixed => "snapshot_chunks_mixed",
            Bug::NoCheckQuorum => "no_check_quorum",
            Bug::PaxosForgetPromise => "paxos_forget_promise",
            Bug::PaxosFirstValue => "paxos_first_value",
            Bug::PaxosStaleLearn => "paxos_stale_learn",
            Bug::PaxosPromiseOffset => "paxos_promise_offset",
            Bug::PaxosTransferSkipsPhase1 => "paxos_transfer_skips_phase1",
            Bug::VrDvcLogLen => "vr_dvc_log_len",
            Bug::PaxosConfigSkipsPhase1 => "paxos_config_skips_phase1",
            Bug::PaxosDamagedPromises => "paxos_damaged_promises",
            Bug::VrEpochBeforeCommit => "vr_epoch_before_commit",
        }
    }

    pub fn from_name(s: &str) -> Option<Bug> {
        Bug::ALL.iter().copied().find(|b| b.name() == s)
    }

    fn bit(self) -> u64 {
        1 << (self as u64)
    }
}

/// A set of planted bugs. Serialised as a list of names.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(from = "Vec<Bug>", into = "Vec<Bug>")]
pub struct BugSet(u64);

impl BugSet {
    pub const NONE: BugSet = BugSet(0);

    pub fn only(bug: Bug) -> BugSet {
        BugSet(bug.bit())
    }

    #[inline]
    pub fn has(self, bug: Bug) -> bool {
        self.0 & bug.bit() != 0
    }

    pub fn insert(&mut self, bug: Bug) {
        self.0 |= bug.bit();
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub fn bits(self) -> u64 {
        self.0
    }

    pub fn iter(self) -> impl Iterator<Item = Bug> {
        Bug::ALL.into_iter().filter(move |b| self.has(*b))
    }
}

impl From<Vec<Bug>> for BugSet {
    fn from(v: Vec<Bug>) -> BugSet {
        let mut s = BugSet::NONE;
        for b in v {
            s.insert(b);
        }
        s
    }
}

impl From<BugSet> for Vec<Bug> {
    fn from(s: BugSet) -> Vec<Bug> {
        s.iter().collect()
    }
}
