use super::*;
use crate::kv::Op;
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

fn three(prevote: bool) -> Vec<PaxosReplica> {
    let cfg = RaftConfig {
        prevote,
        ..RaftConfig::default()
    };
    (0..3)
        .map(|i| {
            let disk = PaxosReplica::fresh_disk(i, &[0, 1, 2]);
            PaxosReplica::boot(i, &cfg, disk, Rng::new(i as u64 + 1), 0)
        })
        .collect()
}

/// Deliver everything in flight, except to and from the nodes in `cut`.
fn settle(nodes: &mut [PaxosReplica], now: u64, cut: &[NodeId]) {
    loop {
        let mut sent = Vec::new();
        for n in nodes.iter_mut() {
            for o in n.take_outbox() {
                if let Output::Send(e) = o {
                    if !cut.contains(&e.from) && !cut.contains(&e.to) {
                        sent.push(e);
                    }
                }
            }
        }
        if sent.is_empty() {
            return;
        }
        for e in sent {
            nodes[e.to as usize].handle_message(now, e);
        }
    }
}

fn put(nodes: &mut [PaxosReplica], leader: usize, now: u64, seq: u64) {
    nodes[leader].handle_client(
        now,
        ClientRequest {
            client: 1,
            seq,
            op: Op::Put {
                key: "k".into(),
                value: format!("v{seq}"),
            },
        },
    );
}

/// Elect n1 at time 1,000,000 and return the time.
fn elect(nodes: &mut [PaxosReplica]) -> u64 {
    let now = 1_000_000;
    nodes[1].tick(now);
    settle(nodes, now, &[]);
    assert_eq!(nodes[1].role(), Role::Leader);
    now
}

/// The acceptors heard their leader just now, so a plain Prepare would be ignored; a transfer's
/// is not.
#[test]
fn a_paxos_transfer_hands_over_past_the_sticky_leader_rule() {
    let mut n = three(true);
    let now = elect(&mut n);
    n[1].transfer_leadership(now, 2).unwrap();
    settle(&mut n, now, &[]);
    assert_eq!(n[2].role(), Role::Leader);
    assert_eq!(n[1].role(), Role::Follower);
}

#[test]
fn a_paxos_transfer_waits_for_the_target_to_catch_up() {
    let mut n = three(true);
    let now = elect(&mut n);
    put(&mut n, 1, now, 1);
    settle(&mut n, now, &[2]);
    n[1].transfer_leadership(now, 2).unwrap();
    settle(&mut n, now, &[]);
    assert_eq!(n[1].role(), Role::Leader, "n2 lacks a slot");
    n[1].tick(now + RaftConfig::default().heartbeat_us);
    settle(&mut n, now + RaftConfig::default().heartbeat_us, &[]);
    assert_eq!(n[2].role(), Role::Leader);
    assert_eq!(n[2].last_index(), 1);
}

#[test]
fn a_paxos_transfer_is_refused_by_a_follower_and_for_itself() {
    let mut n = three(false);
    let now = elect(&mut n);
    assert!(n[0].transfer_leadership(now, 2).is_err());
    assert!(n[1].transfer_leadership(now, 1).is_err());
    assert!(n[1].transfer_leadership(now, 9).is_err());
}

/// Transfers with every other guard on: the new Prepare skips the sticky rule.
#[test]
fn paxos_transfers_pass_a_small_sweep() {
    let mut p = FaultProfile::named("transfer").unwrap();
    p.protocol = crate::scenario::Protocol::Paxos;
    for guards in [false, true] {
        p.prevote = guards;
        p.vr_check_quorum = guards;
        let (_, bad) = sweep(&p, 0..40);
        assert!(bad.is_empty(), "failing seeds: {bad:?}");
    }
}
