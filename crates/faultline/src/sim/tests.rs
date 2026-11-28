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
