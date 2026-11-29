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
