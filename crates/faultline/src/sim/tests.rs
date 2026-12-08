use super::*;
use crate::scenario::{FaultProfile, Scenario};

#[test]
fn same_seed_same_fingerprint() {
    let p = FaultProfile::default();
    for seed in 0..25 {
        let s = Scenario::random(seed, &p);
        let a = run(&s);
        let b = run(&s);
        assert_eq!(a.fingerprint, b.fingerprint, "seed {seed}");
        assert_eq!(a.events, b.events);
    }
}

#[test]
fn different_seeds_differ() {
    let p = FaultProfile::default();
    let mut fps: Vec<String> = (0..25)
        .map(|s| run(&Scenario::random(s, &p)).fingerprint)
        .collect();
    fps.sort();
    fps.dedup();
    assert_eq!(fps.len(), 25);
}

#[test]
fn fault_free_run_makes_progress() {
    let s = Scenario {
        max_ops: 300,
        horizon_us: 6_000_000,
        ..Scenario::default()
    };
    let r = run(&s);
    assert_eq!(r.verdict, Verdict::Pass, "{:?}", r.violation);
    assert!(
        r.ops_completed * 100 >= 90 * 300,
        "completed {}",
        r.ops_completed
    );
}

#[test]
fn all_nodes_crashed_still_terminates() {
    use crate::raft::storage::DiskMode;
    use crate::scenario::{Fault, TimedFault};
    let mut s = Scenario {
        horizon_us: 4_000_000,
        ..Scenario::default()
    };
    for n in 0..3 {
        s.faults.push(TimedFault {
            at_us: 1_000_000,
            fault: Fault::Crash {
                node: n,
                disk: DiskMode::LoseUnsynced,
            },
        });
    }
    let r = run(&s);
    assert_ne!(r.verdict, Verdict::Fail, "{:?}", r.violation);
    assert!(r.ops_unknown > 0);
}

#[test]
fn correct_build_survives_random_faults() {
    for name in ["mixed", "membership", "lease"] {
        let p = FaultProfile::named(name).unwrap();
        for seed in 0..40 {
            let s = Scenario::random(seed, &p);
            let r = run(&s);
            assert_ne!(
                r.verdict,
                Verdict::Fail,
                "profile {name} seed {seed}: {:?}",
                r.violation
            );
        }
    }
}

/// One seed per planted bug that the random nemesis is known to catch, found by `faultline
/// sweep`. Each must fail with the bug and pass without it.
#[test]
fn every_planted_bug_is_caught_at_a_known_seed() {
    use crate::bugs::{Bug, BugSet};
    let pinned = [
        (Bug::VoteNotPersisted, 4116),
        (Bug::AckBeforeFsync, 4),
        (Bug::CommitPriorTerm, 2179),
        (Bug::StaleLeaderRead, 5),
        (Bug::LeaseFromAck, 2),
        (Bug::StaleSnapshot, 536),
        (Bug::NoDedup, 0),
        (Bug::EagerConfig, 567),
        (Bug::TxnReadAtReceipt, 0),
        (Bug::TxnSplitApply, 3),
        (Bug::VrSkipRecovery, 0),
        (Bug::TxnFollowerRead, 0),
        (Bug::PrevoteAsVote, 2),
        (Bug::VrTruncateOnPrepare, 9112),
        (Bug::JointSingleMajority, 62),
        (Bug::CommitNeedsAll, 2),
        (Bug::VrViewChangeNeedsAll, 1),
        (Bug::FixedElectionTimeout, 3),
        // Needs the nemesis that aims at membership (`aim_membership`).
        (Bug::RemovedNeverCampaigns, 3),
        // Needs the nemesis that transfers leadership (`transfers`).
        (Bug::TransferForcesVote, 31),
        // Needs the transfer nemesis aimed at the old leader (`aim_transfer`).
        (Bug::TransferKeepsLease, 61),
        (Bug::FollowerReadNoWait, 0),
        // Needs the nemesis that bounces the leader (`aim_restart`).
        (Bug::StaleRoundEcho, 1220),
        // Needs membership changes through learners.
        (Bug::LearnerCounts, 122),
        (Bug::CorruptTruncates, 6),
        (Bug::SessionExpiryLocalClock, 0),
        (Bug::LeaseWallClock, 21),
        // Needs snapshots sent in parts (`snapshot_parts`).
        (Bug::SnapshotChunksMixed, 1),
        // Needs a leader left deaf after the settle (`liveness_one_way`).
        (Bug::NoCheckQuorum, 0),
        // Multi-Paxos. A forgotten promise needs a restart between a promise and a late Accept
        // from the older ballot: 2 in 5,000 random runs.
        (Bug::PaxosForgetPromise, 2898),
        (Bug::PaxosFirstValue, 1),
        (Bug::PaxosStaleLearn, 0),
        (Bug::PaxosPromiseOffset, 7),
        // Needs the nemesis that transfers leadership.
        (Bug::PaxosTransferSkipsPhase1, 2),
        // Needs VR snapshots (`vr_snapshots`).
        (Bug::VrDvcLogLen, 2),
        // Needs Multi-Paxos membership changes (`paxos_membership`).
        (Bug::PaxosConfigSkipsPhase1, 3),
        // Needs damaged log entries under Multi-Paxos (`paxos_corruption`).
        (Bug::PaxosDamagedPromises, 1),
        // Needs VR membership changes (`vr_membership`).
        (Bug::VrEpochBeforeCommit, 7),
    ];
    assert_eq!(pinned.len(), Bug::ALL.len());
    for (bug, seed) in pinned {
        let p = FaultProfile::for_bug(Some(bug));
        let s = Scenario::random(seed, &p);
        let r = run(&s);
        assert_eq!(
            r.verdict,
            Verdict::Fail,
            "{} seed {seed} should fail",
            bug.name()
        );
        let clean = Scenario {
            bugs: BugSet::NONE,
            ..s
        };
        let r = run(&clean);
        assert_eq!(
            r.verdict,
            Verdict::Pass,
            "{} seed {seed} without the bug: {:?}",
            bug.name(),
            r.violation
        );
    }
}

#[test]
fn shrink_preserves_violation_class() {
    use crate::bugs::Bug;
    let s = Scenario::random(4116, &FaultProfile::for_bug(Some(Bug::VoteNotPersisted)));
    let r = crate::shrink::shrink(&s, 200).expect("fails");
    assert!(r.faults_after < r.faults_before);
    let again = run(&r.minimal);
    assert_eq!(again.violation_kind(), Some(r.kind));
}

/// Seeds where the correct build once failed, kept passing.
#[test]
fn past_correct_build_failures_stay_fixed() {
    // A crashed leader's stale round, echoed back in its next term, confirmed reads it never
    // confirmed (see `a_reply_to_a_stale_term_echoes_no_round`).
    #[allow(clippy::single_element_loop)] // more seeds join this list as they are found
    for (seed, name) in [(19083, "transfer")] {
        let r = run(&Scenario::random(seed, &FaultProfile::named(name).unwrap()));
        assert_eq!(r.violation_kind(), None, "seed {seed} {name}");
    }
}

#[test]
fn golden_fingerprints_hold() {
    let golden = include_str!("../../../../docs/results/fingerprints.txt");
    assert!(golden.lines().count() >= 40);
    for line in golden.lines() {
        let f: Vec<&str> = line.split(' ').collect();
        let (seed, name) = (f[0].parse::<u64>().unwrap(), f[1]);
        let r = run(&Scenario::random(seed, &FaultProfile::named(name).unwrap()));
        assert_eq!(r.fingerprint, f[2], "seed {seed} {name}");
        assert_eq!(r.events.to_string(), f[3], "seed {seed} {name}");
    }
}

fn first_leader(sc: &Scenario) -> Option<u8> {
    let mut w = World::new(sc);
    w.record();
    w.run_to_end();
    let rec = w.recording()?;
    rec.steps
        .iter()
        .flat_map(|s| s.nodes.iter())
        .find(|(_, v)| v[1] == 2)
        .map(|(n, _)| *n)
}

#[test]
fn stall_delays_only_the_stalled_node() {
    use crate::scenario::{Fault, TimedFault};
    let mut n0_first = 0;
    for seed in 0..20 {
        let sc = Scenario {
            seed,
            horizon_us: 2_000_000,
            max_ops: 30,
            faults: vec![TimedFault {
                at_us: 1,
                fault: Fault::Stall {
                    node: 0,
                    extra_us: 400_000,
                    until_us: 2_000_000,
                },
            }],
            ..Scenario::default()
        };
        if first_leader(&sc) == Some(0) {
            n0_first += 1;
        }
    }
    assert!(n0_first <= 2, "n0 led first in {n0_first} of 20 runs");
}

#[test]
fn swarm_profiles_differ_and_keep_the_bug() {
    use crate::bugs::Bug;
    let base = FaultProfile::for_bug(Some(Bug::NoDedup));
    let a = FaultProfile::swarm(1, &base);
    let b = FaultProfile::swarm(2, &base);
    assert_eq!(a.bugs, base.bugs);
    assert!(a.kinds() != b.kinds() || a.gap_min_us != b.gap_min_us);
    for seed in 0..50 {
        assert!(!FaultProfile::swarm(seed, &base).kinds().is_empty());
    }
}

#[test]
fn pct_profiles_add_stalls() {
    use crate::scenario::Fault;
    let p = FaultProfile {
        pct: true,
        ..FaultProfile::default()
    };
    let s = Scenario::random(3, &p);
    let stalls = s
        .faults
        .iter()
        .filter(|f| matches!(f.fault, Fault::Stall { .. }))
        .count();
    assert!((1..=3).contains(&stalls));
    assert_eq!(run(&s).verdict, Verdict::Pass);
}

fn cov_count(s: &Scenario) -> u32 {
    let mut w = World::new(s);
    w.with_coverage();
    w.run_to_end();
    w.coverage().unwrap().count()
}

#[test]
fn coverage_does_not_change_the_run() {
    let s = Scenario::random(7, &FaultProfile::default());
    let mut a = World::new(&s);
    a.run_to_end();
    let mut b = World::new(&s);
    b.with_coverage();
    b.run_to_end();
    assert_eq!(a.fingerprint(), b.fingerprint());
    assert!(b.coverage().unwrap().count() > 50);
}

#[test]
fn faults_add_coverage() {
    let rough = Scenario::random(7, &FaultProfile::default());
    let calm = Scenario {
        faults: vec![],
        ..rough.clone()
    };
    assert!(cov_count(&rough) > cov_count(&calm));
}

#[test]
fn correct_build_has_no_isolation_anomalies() {
    let p = FaultProfile::named("txn").unwrap();
    for seed in 0..40 {
        let r = run(&Scenario::random(seed, &p));
        assert_eq!(r.verdict, Verdict::Pass, "seed {seed}: {:?}", r.violation);
        let e = r.elle.expect("list-append runs are checked by elle");
        assert!(e.txns > 50 && e.edges > 0, "seed {seed}: {} txns", e.txns);
    }
}

#[test]
fn isolation_failures_shrink() {
    use crate::bugs::Bug;
    let s = Scenario::random(3, &FaultProfile::for_bug(Some(Bug::TxnSplitApply)));
    let r = crate::shrink::shrink(&s, 400).expect("fails");
    assert_eq!(r.kind, ViolationKind::Isolation);
    assert!(
        r.faults_after < r.faults_before,
        "{} faults",
        r.faults_after
    );
}

/// A stale follower read is serializable, so only the real-time check catches it.
#[test]
fn follower_reads_fail_strict_serializability_only() {
    use crate::bugs::Bug;
    for seed in 0..20 {
        let s = Scenario::random(seed, &FaultProfile::for_bug(Some(Bug::TxnFollowerRead)));
        let r = run(&s);
        assert_eq!(
            r.violation.as_ref().map(|v| v.kind),
            Some(ViolationKind::StrictSerializability),
            "seed {seed}"
        );
        let e = r.elle.unwrap();
        assert!(e.anomalies.iter().all(|a| a.kind.realtime()), "{e:?}");
    }
}

/// A settle that leaves a majority down owes no progress: the run is outside the fault model,
/// not a liveness failure (mutated schedules from coverage search can produce one). The planted
/// liveness bugs show the check itself fires.
#[test]
fn a_settle_that_keeps_a_majority_down_is_out_of_model() {
    use crate::scenario::{Fault, TimedFault, LIVENESS_TAIL_US};
    let mut s = Scenario::random(1, &FaultProfile::named("calm").unwrap());
    s.nodes = 3;
    s.voters = 3;
    s.faults = vec![TimedFault {
        at_us: s.horizon_us,
        fault: Fault::Settle { down: vec![0, 1] },
    }];
    s.horizon_us += LIVENESS_TAIL_US;
    let r = run(&s);
    assert_ne!(r.verdict, Verdict::Fail, "{:?}", r.violation);
    assert!(r.out_of_model.is_some());
    // One down of three is within the model: the same settle with a minority down passes.
    s.faults[0].fault = Fault::Settle { down: vec![0] };
    let r = run(&s);
    assert_eq!(r.verdict, Verdict::Pass, "{:?}", r.violation);
    assert!(r.out_of_model.is_none());
    assert!(r.ops_completed > 0);
}

/// Recovery time counts only ops called at or after the settle, and is absent when nothing
/// recovered or nothing settled.
#[test]
fn recovery_time_starts_at_the_settle() {
    use crate::scenario::{Fault, TimedFault, LIVENESS_TAIL_US};
    let mut s = Scenario::random(1, &FaultProfile::named("calm").unwrap());
    s.nodes = 3;
    s.voters = 3;
    assert_eq!(run(&s).recovery_us, None, "no settle, no recovery time");
    let settle = s.horizon_us;
    s.faults = vec![TimedFault {
        at_us: settle,
        fault: Fault::Settle { down: vec![0] },
    }];
    s.horizon_us += LIVENESS_TAIL_US;
    let r = run(&s);
    let rec = r.recovery_us.expect("a minority down recovers");
    let first = r
        .history
        .ops
        .iter()
        .filter(|o| o.call >= settle)
        .filter_map(|o| o.ret)
        .min()
        .unwrap();
    assert_eq!(rec, first - settle);
    // An op called before the settle may return sooner; it does not count.
    assert!(r.history.ops.iter().any(|o| o.call < settle));
    s.faults[0].fault = Fault::Settle { down: vec![0, 1] };
    assert_eq!(run(&s).recovery_us, None, "a majority down never recovers");
}

/// The liveness profile with PreVote on also recovers after every settle.
#[test]
fn prevote_liveness_recovers() {
    let p = FaultProfile::named("liveness_prevote").unwrap();
    for seed in 0..20 {
        let r = run(&Scenario::random(seed, &p));
        assert_eq!(r.verdict, Verdict::Pass, "seed {seed}: {:?}", r.violation);
    }
}

/// The liveness profile on the correct build: every settle recovers, and every op called after
/// the grace period completes.
#[test]
fn the_correct_build_makes_progress_after_every_settle() {
    let p = FaultProfile::named("liveness").unwrap();
    for seed in 0..40 {
        let r = run(&Scenario::random(seed, &p));
        assert_eq!(r.verdict, Verdict::Pass, "seed {seed}: {:?}", r.violation);
    }
}

/// VR keeps nothing on disk. When a majority has lost its state by the time the faults settle,
/// VR cannot recover by design: that run is outside its model, never a liveness failure.
#[test]
fn a_vr_cluster_without_a_majority_holding_state_is_out_of_model() {
    use crate::scenario::Protocol;
    let mut p = FaultProfile::named("liveness").unwrap();
    p.protocol = Protocol::Vr;
    let mut excused = 0;
    for seed in 0..60 {
        let r = run(&Scenario::random(seed, &p));
        assert_ne!(r.verdict, Verdict::Fail, "seed {seed}: {:?}", r.violation);
        excused += r.out_of_model.is_some() as u32;
    }
    assert!(excused > 0);
}

/// A planted bug that strands VR replicas before the settle is not excused as outside the model:
/// the correct build under the same faults keeps a majority with state, so the stall is the bug's.
#[test]
fn a_bug_that_strands_vr_replicas_is_not_excused() {
    use crate::check::ViolationKind;
    let p = FaultProfile::for_bug(Some(crate::bugs::Bug::VrViewChangeNeedsAll));
    let sc = Scenario::random(3, &p);
    let r = run(&sc);
    assert_eq!(r.violation_kind(), Some(ViolationKind::Liveness), "{r:?}");
    assert!(r.out_of_model.is_none());
    let mut correct = sc.clone();
    correct.bugs = crate::bugs::BugSet::NONE;
    let c = run(&correct);
    assert_eq!(c.verdict, Verdict::Pass, "{:?}", c.violation);
    assert!(c.out_of_model.is_none());
}

/// A leader that stops hearing the others still sends heartbeats, so the followers would wait
/// for it forever. CheckQuorum makes it step down once no acks arrive, a follower is elected, and
/// writes go on through the one-way partition.
#[test]
fn a_deaf_leader_steps_down_and_writes_go_on() {
    use crate::scenario::{Fault, TimedFault};
    let mut s = Scenario {
        max_ops: 400,
        horizon_us: 6_000_000,
        ..Scenario::default()
    };
    s.faults.push(TimedFault {
        at_us: 1_000_000,
        fault: Fault::DeafenLeader,
    });
    let r = run(&s);
    assert_eq!(r.verdict, Verdict::Pass, "{:?}", r.violation);
    assert!(r.stats.leaders_elected >= 2, "{:?}", r.stats);
    // Fault-free, this scenario completes 297 writes; with the leader cut off entirely, 268.
    assert!(r.ops_completed >= 200, "completed {}", r.ops_completed);
}

/// Without PreVote, one deaf server with an up-to-date log stalls the cluster for good: it times
/// out and asks for votes in ever higher terms, the others grant them and reset their timers, and
/// it never hears the grants. Nobody else ever campaigns. PreVote fixes it, since granting a
/// pre-vote does not reset a timer. Seed 7 of `liveness_one_way` shows both.
#[test]
fn deaf_node_without_prevote_stalls_the_cluster() {
    use crate::check::ViolationKind;
    let p = FaultProfile::named("liveness_one_way").unwrap();
    let mut s = Scenario::random(7, &p);
    assert!(s.prevote);
    assert_eq!(run(&s).verdict, Verdict::Pass);
    s.prevote = false;
    let r = run(&s);
    assert_eq!(r.verdict, Verdict::Fail);
    assert_eq!(r.violation.unwrap().kind, ViolationKind::Liveness);
}

/// `PartitionOnLead` cuts the first leader off as it wins, so another server has to take over.
/// A heal before that calls it off.
#[test]
fn a_cut_aimed_at_the_next_leader_waits_for_it() {
    use crate::scenario::{Fault, TimedFault};
    let mut s = Scenario {
        max_ops: 100,
        horizon_us: 3_000_000,
        ..Scenario::default()
    };
    let l = first_leader(&s).unwrap();
    assert_eq!(run(&s).stats.leaders_elected, 1);
    s.faults.push(TimedFault {
        at_us: 1,
        fault: Fault::PartitionOnLead {
            node: l,
            groups: vec![vec![l], (0..3).filter(|&n| n != l).collect()],
        },
    });
    let r = run(&s);
    assert_eq!(r.verdict, Verdict::Pass, "{:?}", r.violation);
    assert!(r.stats.leaders_elected >= 2, "{:?}", r.stats);
    s.faults.push(TimedFault {
        at_us: 2,
        fault: Fault::Heal,
    });
    assert_eq!(run(&s).stats.leaders_elected, 1);
}
