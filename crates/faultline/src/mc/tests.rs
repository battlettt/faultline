use super::state::permutations;
use super::*;
use crate::bugs::{Bug, BugSet};

fn small() -> McConfig {
    McConfig {
        max_term: 2,
        proposals: 1,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        ..McConfig::default()
    }
}

#[test]
fn permutations_of_three() {
    let p = permutations(3);
    assert_eq!(p.len(), 6);
    let mut q = p.clone();
    q.sort();
    q.dedup();
    assert_eq!(q.len(), 6);
}

#[test]
fn symmetric_states_share_a_key() {
    let cfg = small();
    let perms = permutations(3);
    let s = McState::<crate::raft::Node>::initial(&cfg);
    let a = s.apply(Action::Timeout(0), &cfg).0;
    let b = s.apply(Action::Timeout(1), &cfg).0;
    assert_eq!(a.key(&perms), b.key(&perms));
    let c = a.apply(Action::Timeout(0), &cfg).0;
    assert_ne!(a.key(&perms), c.key(&perms));
}

#[test]
fn a_leader_is_reachable_and_commits() {
    let cfg = small();
    let s = McState::<crate::raft::Node>::initial(&cfg);
    // n0 campaigns, both votes arrive, n0 wins.
    let mut s = s.apply(Action::Timeout(0), &cfg).0;
    while let Some(i) = s.net.iter().position(|_| true) {
        s = s.apply(Action::Deliver(i as u16), &cfg).0;
        if s.nodes[0].as_ref().unwrap().role == crate::raft::Role::Leader {
            break;
        }
    }
    assert_eq!(s.leaders.get(&1), Some(&0));
}

#[test]
fn correct_build_is_safe_within_a_small_bound() {
    let r = check(&small());
    assert!(r.violation.is_none(), "{:?}", r.violation);
    assert!(r.complete);
    assert!(r.states > 100, "{} states", r.states);
}

#[test]
fn vote_not_persisted_is_found_with_a_short_trace() {
    let cfg = McConfig {
        bugs: BugSet::only(Bug::VoteNotPersisted),
        max_term: 2,
        proposals: 0,
        crashes: 1,
        drops: 0,
        duplicates: 0,
        max_msgs: 6,
        ..McConfig::default()
    };
    let r = check(&cfg);
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::ElectionSafety);
    assert!(v.trace.len() <= 25, "{:#?}", v.trace);
    // BFS: one action shorter finds nothing.
    let shorter = check(&McConfig {
        max_depth: v.trace.len() as u32 - 1,
        ..cfg
    });
    assert!(shorter.violation.is_none());
}

#[test]
fn ack_before_fsync_is_found() {
    let r = check(&McConfig {
        bugs: BugSet::only(Bug::AckBeforeFsync),
        drops: 0,
        duplicates: 0,
        max_msgs: 4,
        ..McConfig::default()
    });
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
    assert!(v.trace.len() <= 25, "{:#?}", v.trace);
}

/// The Raft paper's Figure 8 needs five servers when drawn by hand. Exhaustive search finds a
/// three-server version: a leader commits an entry from an earlier term by counting replicas,
/// and a later leader overwrites it.
#[test]
fn commit_prior_term_is_found_on_three_nodes() {
    let r = check(&McConfig {
        bugs: BugSet::only(Bug::CommitPriorTerm),
        max_term: 4,
        proposals: 2,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        ..McConfig::default()
    });
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
}

fn prevote_cfg(bug: Bug, max_msgs: usize) -> McConfig {
    McConfig {
        max_term: 1,
        proposals: 0,
        crashes: 1,
        drops: 0,
        duplicates: 0,
        max_msgs,
        bugs: BugSet::only(bug),
        prevote: true,
        ..McConfig::default()
    }
}

#[test]
fn prevote_taken_as_a_vote_gives_two_leaders() {
    let r = check(&prevote_cfg(Bug::PrevoteAsVote, 4));
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::ElectionSafety);
}

/// PreVote puts a round in front of every vote, so the lost-vote bug needs more messages in
/// flight: none at 4 (the bound is fully explored), found at 6.
#[test]
fn prevote_pushes_the_lost_vote_bug_deeper() {
    let r = check(&prevote_cfg(Bug::VoteNotPersisted, 4));
    assert!(r.complete && r.violation.is_none());
    let r = check(&prevote_cfg(Bug::VoteNotPersisted, 6));
    assert!(r.violation.is_some());
}

/// Sharing nodes, storage and state-machine maps between states must not change what is
/// explored: the same counts as the v2 run recorded in docs/results/mc.json.
#[test]
fn shared_states_explore_exactly_what_v2_did() {
    let r = check(&McConfig {
        max_term: 3,
        proposals: 2,
        crashes: 1,
        drops: 0,
        duplicates: 0,
        max_msgs: 4,
        bugs: BugSet::only(Bug::AckBeforeFsync),
        ..McConfig::default()
    });
    assert_eq!((r.states, r.transitions, r.depth), (70_379, 251_806, 13));
}

fn vr(bug: Option<Bug>) -> McConfig {
    McConfig {
        protocol: crate::scenario::Protocol::Vr,
        max_term: 2,
        proposals: 1,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 4,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    }
}

#[test]
fn vr_correct_build_is_safe_within_a_small_bound() {
    let r = check(&vr(None));
    assert!(r.violation.is_none(), "{:?}", r.violation);
    assert!(r.complete);
    assert_eq!(r.states, 95_367);
}

/// VR's primary is `members[view % n]`, so renaming nodes is not a symmetry: two backups that
/// start the same view change are different states.
#[test]
fn vr_states_are_not_merged_by_renaming() {
    let cfg = vr(None);
    let perms = vec![vec![0, 1, 2]];
    let s = McState::<crate::vr::VrReplica>::initial(&cfg);
    let a = s.apply(Action::Timeout(1), &cfg).0;
    let b = s.apply(Action::Timeout(2), &cfg).0;
    assert_ne!(a.key(&perms), b.key(&perms));
}

/// A restarted replica that skips recovery comes back with an empty log. Six steps: it is the
/// primary of the view it had moved to, and an op the old primary executed is gone.
#[test]
fn vr_skip_recovery_is_found_in_six_steps() {
    let r = check(&McConfig {
        max_term: 1,
        proposals: 2,
        crashes: 1,
        ..vr(Some(Bug::VrSkipRecovery))
    });
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 6);
}

/// The bug the sweep found once in 20,000 runs (seed 9112), found exhaustively: a backup learns
/// of view 1 from a Prepare, cuts its log to its stale commit number, and its empty log wins
/// the view change to view 2. Needs lost messages, so drops are unlimited (and not counted).
#[test]
fn vr_truncate_on_prepare_is_found_in_twenty_steps() {
    let r = check(&McConfig {
        proposals: 2,
        drops: super::state::UNLIMITED,
        max_msgs: 3,
        ..vr(Some(Bug::VrTruncateOnPrepare))
    });
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 20);
}

/// Leader Completeness is checked because it fails early, not because it is a stronger claim:
/// continuing the lost-op story by hand ends with two replicas executing different ops at op 1.
#[test]
fn a_vr_leader_completeness_failure_goes_on_to_diverge() {
    use crate::check::ViolationKind;
    use crate::vr::VrReplica;
    let cfg = McConfig {
        max_term: 2,
        proposals: 3,
        drops: super::state::UNLIMITED,
        max_msgs: 9,
        ..vr(Some(Bug::VrTruncateOnPrepare))
    };
    let script = [
        "put k=v1 to n0",
        "deliver n0 to n1: Prepare v0 [1..1]",
        "drop n0 to n2: Prepare v0 [1..1]",
        "deliver n1 to n0: PrepareOk v0 op 1",
        "n2 gives up on view 0",
        "deliver n2 to n1: StartViewChange v1",
        "drop n2 to n0: StartViewChange v1",
        "deliver n1 to n2: StartViewChange v1",
        "deliver n2 to n1: DoViewChange v1",
        "drop n1 to n0: StartViewChange v1",
        "drop n1 to n2: StartView v1",
        "put k=v2 to n1",
        "deliver n1 to n2: Prepare v1 [2..2]",
        "n2 gives up on view 1",
        "drop n1 to n0: Prepare v1",
        "drop n1 to n0: StartView v1",
        "drop n2 to n1: PrepareOk",
        "drop n2 to n1: StartViewChange v2",
        "deliver n2 to n0: StartViewChange v2",
        "deliver n0 to n2: StartViewChange v2",
        "deliver n0 to n2: DoViewChange v2",
        "drop n0 to n1: StartViewChange v2",
        "put k=v3 to n2",
        "deliver n2 to n0: StartView v2",
        "deliver n2 to n0: Prepare v2",
        "deliver n0 to n2: PrepareOk v2 op 1",
    ];
    let mut s = McState::<VrReplica>::initial(&cfg);
    let mut seen = Vec::new();
    for want in script {
        let a = s
            .actions(&cfg)
            .into_iter()
            .find(|a| s.describe(*a).contains(want))
            .unwrap_or_else(|| panic!("no action matches {want:?}"));
        let (t, v) = s.apply(a, &cfg);
        seen.extend(v.map(|(k, _)| k));
        s = t;
    }
    assert_eq!(seen.first(), Some(&ViolationKind::LeaderCompleteness));
    assert_eq!(seen.last(), Some(&ViolationKind::StateMachineSafety));
}

fn joint(bug: Option<Bug>) -> McConfig {
    McConfig {
        joint: true,
        reconfigs: 1,
        max_term: 2,
        proposals: 0,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    }
}

/// A leader that counts only the new majority during joint consensus: a stale term-1 leader
/// proposes {n0}, counts itself as that majority, and commits over the term-2 leader's entry.
#[test]
fn joint_single_majority_is_found_on_three_nodes() {
    let v = check(&joint(Some(Bug::JointSingleMajority)))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
    assert_eq!(v.trace.len(), 14);
}

#[test]
fn joint_consensus_is_safe_within_a_small_bound() {
    let r = check(&joint(None));
    assert!(r.violation.is_none() && r.complete, "{:?}", r.violation);
    assert_eq!(r.states, 107_551);
}

fn probed(protocol: crate::scenario::Protocol, bug: Option<Bug>) -> McReport {
    let mut cfg = McConfig {
        max_term: if protocol == crate::scenario::Protocol::Vr {
            1
        } else {
            2
        },
        proposals: 1,
        crashes: 1,
        drops: 0,
        duplicates: 0,
        max_msgs: 4,
        max_states: 60_000,
        progress: 200,
        protocol,
        ..McConfig::default()
    };
    if let Some(b) = bug {
        cfg.bugs = BugSet::only(b);
    }
    check(&cfg)
}

/// The progress probe never fires on a correct build: with the faults over and a majority up,
/// both protocols apply something new from every explored state.
#[test]
fn the_progress_probe_is_quiet_on_correct_builds() {
    use crate::scenario::Protocol;
    for p in [Protocol::Raft, Protocol::Vr] {
        let r = probed(p, None);
        assert!(r.violation.is_none(), "{p:?}: {:?}", r.violation);
        assert!(r.states > 50_000, "{p:?}: {}", r.states);
    }
}

/// Both liveness bugs are stuck one step in: a crash leaves a majority up but not everyone.
#[test]
fn the_progress_probe_finds_the_liveness_bugs_in_one_step() {
    use crate::scenario::Protocol;
    for (p, b) in [
        (Protocol::Raft, Bug::CommitNeedsAll),
        (Protocol::Vr, Bug::VrViewChangeNeedsAll),
    ] {
        let v = probed(p, Some(b)).violation.expect("stuck");
        assert_eq!(v.kind, crate::check::ViolationKind::Liveness);
        assert_eq!(v.trace.len(), 1, "{b:?}: {:?}", v.trace);
    }
}

/// Joint consensus with the probe: n0 leads, n2 crashes, and n0 proposes the voter set {n1}.
/// C(old,new) commits on n0 and n1, n0 appends C(new), and n1 times out before it arrives. n1
/// needs n0's vote in C(old), but n0's log is longer; with the bug n0, removed by its own C(new),
/// never campaigns, so nothing commits again. The correct build lets n0 campaign until C(new)
/// commits. Plain random schedules never caught it in 40,000 runs.
#[test]
fn the_progress_probe_finds_a_removed_leader_that_never_campaigns() {
    let cfg = |bug: Option<Bug>| McConfig {
        joint: true,
        reconfigs: 1,
        max_term: 2,
        proposals: 0,
        crashes: 1,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        max_states: 40_000,
        progress: 200,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    };
    let v = check(&cfg(Some(Bug::RemovedNeverCampaigns)))
        .violation
        .expect("stuck");
    assert_eq!(v.kind, crate::check::ViolationKind::Liveness);
    assert_eq!(v.trace.len(), 13, "{:?}", v.trace);
    assert!(
        v.trace[8].contains("proposes the voter set {n1}"),
        "{:?}",
        v.trace
    );
    let r = check(&cfg(None));
    assert!(r.violation.is_none(), "{:?}", r.violation);
    assert!(r.states >= 40_000, "{}", r.states);
}

/// Workers expand runs of a level in parallel and one thread merges their successors in id
/// order, so the report must not depend on the worker count: not the counts at a safety stop,
/// a probe stop or the state limit, and not the trace.
#[test]
fn the_report_does_not_depend_on_the_worker_count() {
    let probe = McConfig {
        joint: true,
        reconfigs: 1,
        max_term: 2,
        proposals: 0,
        crashes: 1,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        max_states: 40_000,
        progress: 200,
        ..McConfig::default()
    };
    let cases = [
        // A full search whose widest levels pass FULL_LEVEL, so states are rebuilt.
        McConfig {
            max_states: 400_000,
            ..small()
        },
        McConfig {
            max_term: 3,
            proposals: 2,
            crashes: 1,
            max_msgs: 4,
            bugs: BugSet::only(Bug::AckBeforeFsync),
            ..small()
        },
        McConfig {
            bugs: BugSet::only(Bug::RemovedNeverCampaigns),
            ..probe.clone()
        },
        McConfig {
            max_states: 5_000,
            ..probe
        },
    ];
    for cfg in cases {
        let one = serde_json::to_string(&check_threads(&cfg, 1)).unwrap();
        for n in [2, 3, 8] {
            let many = serde_json::to_string(&check_threads(&cfg, n)).unwrap();
            assert_eq!(one, many, "{n} workers, {cfg:?}");
        }
    }
}

/// A transfer vote granted without the log check: the old leader commits a write while
/// `TimeoutNow` is in flight, and the target wins with a log that lacks it.
#[test]
fn a_transfer_vote_without_the_log_check_loses_a_committed_write() {
    let cfg = |bug: Option<Bug>| McConfig {
        transfers: 1,
        max_term: 2,
        proposals: 1,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        max_states: 60_000,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    };
    let v = check(&cfg(Some(Bug::TransferForcesVote)))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
    assert_eq!(v.trace.len(), 20, "{:?}", v.trace);
    assert!(
        v.trace.iter().any(|t| t.contains("(transfer)")),
        "{:?}",
        v.trace
    );
    let r = check(&cfg(None));
    assert!(r.violation.is_none(), "{:?}", r.violation);
}

/// Reads in the model checker: each answer must include every write some node had applied when
/// the read began. A leader that answers from its own state without a quorum round fails.
#[test]
fn a_read_without_a_quorum_round_misses_an_applied_write() {
    let cfg = |bug: Option<Bug>| McConfig {
        reads: 1,
        max_round: 3,
        max_term: 2,
        proposals: 1,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        max_states: 3_000_000,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    };
    let v = check(&cfg(Some(Bug::StaleLeaderRead)))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::Linearizability);
    assert!(v.trace.iter().any(|t| t.contains("get k")), "{:?}", v.trace);
    let r = check(&cfg(None));
    assert!(r.complete, "{} states", r.states);
    assert!(r.violation.is_none(), "{:?}", r.violation);
}

/// Follower reads in the model checker. With `follower_read_no_wait` a follower answers as soon
/// as the leader's read index arrives, before the heartbeat that carries the commit; the read
/// misses a write the leader had applied before the read began. This needs the read state in
/// the canonical encoding: without it, a state with a read waiting at a follower and the same
/// state without one count once, and the search never meets the bug.
#[test]
fn a_follower_that_does_not_wait_to_apply_answers_stale() {
    let cfg = |bug: Option<Bug>| McConfig {
        reads: 1,
        follower_reads: true,
        max_round: 3,
        max_term: 1,
        proposals: 1,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        max_states: 1_000_000,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    };
    let v = check(&cfg(Some(Bug::FollowerReadNoWait)))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::Linearizability);
    assert_eq!(v.trace.len(), 17, "{:?}", v.trace);
    let r = check(&cfg(None));
    assert!(r.complete && r.violation.is_none(), "{:?}", r.violation);
}

/// Learners in the model checker: `learner_counts` lets the old leader commit a write with only
/// the learner's copy while a new leader, elected by the other two voters, overwrites it.
#[test]
fn a_learner_counted_toward_the_majority_loses_a_write() {
    let cfg = |bug: Option<Bug>, max_msgs: usize| McConfig {
        learners: true,
        reconfigs: 1,
        nodes: 4,
        voters: 3,
        max_term: 2,
        proposals: 1,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs,
        max_states: 2_000_000,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    };
    let v = check(&cfg(Some(Bug::LearnerCounts), 4))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
    assert_eq!(v.trace.len(), 21, "{:?}", v.trace);
    assert!(
        v.trace.iter().any(|t| t.contains("learner")),
        "{:?}",
        v.trace
    );
    let r = check(&cfg(None, 3));
    assert!(r.complete && r.violation.is_none(), "{:?}", r.violation);
}

/// Storage corruption in the model checker: with `corrupt_truncates`, a follower that acked the
/// leader's first entry loses it to a damaged disk, votes for a candidate without it, and the
/// new leader puts a different entry at that index. The correct build abstains, and is clean.
#[test]
fn a_damaged_follower_that_votes_at_once_loses_a_commit() {
    let cfg = |bug: Option<Bug>| McConfig {
        corruptions: 1,
        max_term: 2,
        proposals: 0,
        crashes: 1,
        drops: 0,
        duplicates: 0,
        max_msgs: 3,
        max_states: 2_000_000,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    };
    let v = check(&cfg(Some(Bug::CorruptTruncates)))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
    assert_eq!(v.trace.len(), 15, "{:?}", v.trace);
    assert!(
        v.trace.iter().any(|t| t.contains("damages")),
        "{:?}",
        v.trace
    );
    let r = check(&cfg(None));
    assert!(r.complete && r.violation.is_none(), "{:?}", r.violation);
    assert_eq!(r.states, 153_055);
}

/// Snapshots in parts in the model checker: with `snapshot_chunks_mixed`, a follower puts the
/// first part of a newer snapshot together with the last part of an older one. The correct build
/// asks for the first part again, and is clean.
#[test]
fn parts_of_two_snapshots_install_as_one() {
    let cfg = |bug: Option<Bug>| McConfig {
        snapshot_parts: 2,
        max_term: 1,
        proposals: 3,
        crashes: 0,
        drops: 1,
        duplicates: 0,
        max_msgs: 3,
        max_states: 2_000_000,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    };
    let v = check(&cfg(Some(Bug::SnapshotChunksMixed)))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
    assert_eq!(v.trace.len(), 23, "{:?}", v.trace);
    assert!(v.detail.contains("snapshot"), "{}", v.detail);
    let r = check(&cfg(None));
    assert!(r.complete && r.violation.is_none(), "{:?}", r.violation);
    assert_eq!(r.states, 256_247);
}

fn paxos(bug: Option<Bug>) -> McConfig {
    McConfig {
        protocol: crate::scenario::Protocol::Paxos,
        max_term: 2,
        proposals: 2,
        crashes: 0,
        drops: 0,
        duplicates: 0,
        max_msgs: 4,
        bugs: bug.map_or(BugSet::NONE, BugSet::only),
        ..McConfig::default()
    }
}

#[test]
fn paxos_correct_build_is_safe_within_a_small_bound() {
    let r = check(&McConfig {
        proposals: 1,
        ..paxos(None)
    });
    assert!(r.violation.is_none(), "{:?}", r.violation);
    assert!(r.complete);
    assert_eq!(r.states, 293_124);
}

/// One membership change, any new set of acceptors, across two ballots.
#[test]
fn paxos_membership_is_safe_within_a_small_bound() {
    let r = check(&McConfig {
        joint: true,
        reconfigs: 1,
        max_msgs: 2,
        ..paxos(None)
    });
    assert!(r.violation.is_none(), "{:?}", r.violation);
    assert!(r.complete);
}

/// VR reconfiguration: one change to any new set of replicas, across two views.
#[test]
fn vr_membership_is_safe_within_a_small_bound() {
    let r = check(&McConfig {
        joint: true,
        reconfigs: 1,
        max_msgs: 2,
        ..vr(None)
    });
    assert!(r.violation.is_none(), "{:?}", r.violation);
    assert!(r.complete);
}

/// A primary that missed a view change proposes a configuration of itself alone. With the bug
/// it starts the new epoch at once and leads it without the op the new view committed.
#[test]
fn vr_epoch_before_commit_is_found_in_thirteen_steps() {
    let r = check(&McConfig {
        joint: true,
        reconfigs: 1,
        ..vr(Some(Bug::VrEpochBeforeCommit))
    });
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 13, "{:?}", v.trace);
}

/// An acceptor that lost a chosen slot to its disk promises, and the new leader sees nothing.
#[test]
fn paxos_damaged_promises_is_found_in_twelve_steps() {
    let r = check(&McConfig {
        proposals: 1,
        crashes: 1,
        corruptions: 1,
        ..paxos(Some(Bug::PaxosDamagedPromises))
    });
    let v = r.violation.expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 12, "{:?}", v.trace);
}

/// The classic: an acceptor that forgets its promise in a restart accepts a value from the
/// ballot it promised to ignore, and the new leader, counting that promise, never sees it.
#[test]
fn paxos_forget_promise_is_found_in_eleven_steps() {
    let v = check(&McConfig {
        proposals: 1,
        crashes: 1,
        max_msgs: 5,
        ..paxos(Some(Bug::PaxosForgetPromise))
    })
    .violation
    .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 11, "{:?}", v.trace);
    assert!(v.trace.iter().any(|t| t.contains("restarts")));
}

/// A new leader that takes the first value it is shown, not the highest-ballot one, replaces a
/// chosen value. Needs a third ballot.
#[test]
fn paxos_first_value_is_found_in_eighteen_steps() {
    let v = check(&McConfig {
        max_term: 3,
        ..paxos(Some(Bug::PaxosFirstValue))
    })
    .violation
    .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 18, "{:?}", v.trace);
}

/// A follower holding an old ballot's value in a slot learns that the slot is chosen from a
/// later Accept that overtook the one carrying the new value, and applies the old one.
#[test]
fn paxos_stale_learn_is_found_in_fourteen_steps() {
    let v = check(&McConfig {
        proposals: 3,
        drops: 2,
        max_msgs: 5,
        max_states: 4_000_000,
        ..paxos(Some(Bug::PaxosStaleLearn))
    })
    .violation
    .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::StateMachineSafety);
    assert_eq!(v.trace.len(), 14, "{:?}", v.trace);
}

/// Compaction inside the bound: a new leader that ignores the snapshot in a promise puts the
/// values after it in the wrong slots. The correct build explores the same bound clean.
#[test]
fn paxos_promise_offset_is_found_in_sixteen_steps() {
    let cfg = |bug| McConfig {
        max_term: 3,
        proposals: 3,
        max_msgs: 3,
        ..paxos(bug)
    };
    let v = check(&cfg(Some(Bug::PaxosPromiseOffset)))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 16, "{:?}", v.trace);
    let r = check(&cfg(None));
    assert!(r.complete && r.violation.is_none(), "{:?}", r.violation);
    assert_eq!(r.states, 1_395_925);
}

/// A transfer target that skips phase 1 does not know what its old leader chose meanwhile. The
/// correct build is too big to finish at 4 messages here, so it runs at 3.
#[test]
fn a_paxos_transfer_that_skips_phase_1_is_found_in_eight_steps() {
    let cfg = |bug, max_msgs| McConfig {
        max_term: 3,
        proposals: 1,
        max_msgs,
        transfers: 1,
        ..paxos(bug)
    };
    let v = check(&cfg(Some(Bug::PaxosTransferSkipsPhase1), 4))
        .violation
        .expect("found");
    assert_eq!(v.kind, crate::check::ViolationKind::LeaderCompleteness);
    assert_eq!(v.trace.len(), 8, "{:?}", v.trace);
    let r = check(&cfg(None, 3));
    assert!(r.complete && r.violation.is_none(), "{:?}", r.violation);
}

/// Two nodes with different snapshots of one slot must be reported. Leader completeness skips
/// compacted slots, so under Paxos this is the only check that looks at them.
#[test]
fn paxos_snapshots_are_compared() {
    let cfg = paxos(None);
    let s = McState::<crate::paxos::PaxosReplica>::initial(&cfg);
    assert!(s.compares_snapshots());
}
