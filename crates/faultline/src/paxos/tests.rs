use crate::scenario::{FaultProfile, Scenario};
use crate::sim::{self, Verdict};

fn sweep(profile: &FaultProfile, seeds: std::ops::Range<u64>) -> (u32, Vec<u64>) {
    let mut bad = Vec::new();
    let mut n = 0;
    for seed in seeds {
        n += 1;
        let sc = Scenario::random(seed, profile);
        let r = sim::run(&sc);
        if r.verdict == Verdict::Fail {
            bad.push(seed);
        }
    }
    (n, bad)
}

#[test]
fn correct_paxos_passes_a_small_sweep() {
    let p = FaultProfile::named("paxos").unwrap();
    let (_, bad) = sweep(&p, 0..60);
    assert!(bad.is_empty(), "failing seeds: {bad:?}");
}

#[test]
fn correct_paxos_makes_progress() {
    let p = FaultProfile::named("paxos").unwrap();
    let r = sim::run(&Scenario::random(1, &p));
    assert!(
        r.ops_completed > 50,
        "only {} ops completed",
        r.ops_completed
    );
}

/// A leader deaf for good after the settle: with the quorum check and the sticky-leader rule
/// the healthy pair takes over and keeps going.
#[test]
fn a_deaf_paxos_leader_is_replaced() {
    let mut p = FaultProfile::named("liveness_one_way").unwrap();
    p.protocol = crate::scenario::Protocol::Paxos;
    let (_, bad) = sweep(&p, 0..40);
    assert!(bad.is_empty(), "failing seeds: {bad:?}");
}

/// Without the sticky-leader rule the deaf server's Prepares depose every new leader; without
/// the quorum check the deaf leader is never replaced at all.
#[test]
fn a_deaf_paxos_server_stalls_without_either_guard() {
    let mut p = FaultProfile::named("liveness_one_way").unwrap();
    p.protocol = crate::scenario::Protocol::Paxos;
    let mut no_sticky = p.clone();
    no_sticky.prevote = false;
    let mut no_quorum = p.clone();
    no_quorum.vr_check_quorum = false;
    for (name, q) in [("sticky leader", no_sticky), ("quorum check", no_quorum)] {
        let (_, bad) = sweep(&q, 0..20);
        assert!(!bad.is_empty(), "no stall without the {name}");
    }
}

/// Found by the 20,000-seed sweep: the healthy pair restarted its election timers on every
/// Prepare it promised to the deaf server, so it never ran phase 1 itself.
#[test]
fn promises_to_a_deaf_server_do_not_hold_off_elections() {
    let mut p = FaultProfile::named("liveness_one_way").unwrap();
    p.protocol = crate::scenario::Protocol::Paxos;
    let r = sim::run(&Scenario::random(4073, &p));
    assert_eq!(r.verdict, Verdict::Pass, "{:?}", r.violation);
}
