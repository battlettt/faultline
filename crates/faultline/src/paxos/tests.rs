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
    cluster(3, prevote)
}

fn cluster(size: u8, prevote: bool) -> Vec<PaxosReplica> {
    let members: Vec<NodeId> = (0..size).collect();
    let cfg = RaftConfig {
        prevote,
        ..RaftConfig::default()
    };
    (0..size)
        .map(|i| {
            let disk = PaxosReplica::fresh_disk(i, &members);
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

/// The messages `from` has sent to one of `to`; the rest are lost.
fn sent(n: &mut PaxosReplica, to: &[NodeId]) -> Vec<Envelope<Msg>> {
    n.take_outbox()
        .into_iter()
        .filter_map(|o| match o {
            Output::Send(e) if to.contains(&e.to) => Some(e),
            _ => None,
        })
        .collect()
}

/// Run phase 1 for `c` with `helpers`, whose promises make the majority.
fn win(n: &mut [PaxosReplica], c: usize, now: u64, helpers: &[NodeId]) {
    n[c].tick(now);
    for e in sent(&mut n[c], helpers) {
        let h = e.to as usize;
        n[h].handle_message(now, e);
        for r in sent(&mut n[h], &[c as NodeId]) {
            n[c].handle_message(now, r);
        }
    }
    assert_eq!(n[c].role(), Role::Leader);
}

/// A server that leads twice must not count an answer from its first time. With three servers
/// this cannot break anything (the leader and one answer already chose the value), so neither the
/// three-server model checker nor the sweep sees it; it takes five servers.
#[test]
fn a_paxos_leader_ignores_acks_from_its_earlier_ballot() {
    let now = 1_000_000;
    let mut n = cluster(5, false);
    // n1 leads ballot 1 and its value reaches n2, whose answer is slow.
    win(&mut n, 1, now, &[2, 3]);
    sent(&mut n[1], &[]);
    put(&mut n, 1, now, 1);
    for e in sent(&mut n[1], &[2]) {
        n[2].handle_message(now, e);
    }
    let late = sent(&mut n[2], &[1]);
    assert!(!late.is_empty());
    let now = 2_000_000;
    // n3 leads ballot 3 and keeps another value to itself.
    win(&mut n, 3, now, &[4, 0]);
    sent(&mut n[3], &[]);
    put(&mut n, 3, now, 2);
    sent(&mut n[3], &[]);
    // n1 hears of ballot 3, then leads ballot 6 with n3's value, which n3 alone accepts.
    n[1].handle_message(
        now,
        Envelope {
            from: 3,
            to: 1,
            msg: Msg::Prepare {
                ballot: 3,
                from: 1,
                transfer: false,
            },
        },
    );
    sent(&mut n[1], &[]);
    let now = 3_000_000;
    win(&mut n, 1, now, &[3, 4]);
    assert_eq!(n[1].promised, 6);
    for e in sent(&mut n[1], &[3]) {
        n[3].handle_message(now, e);
    }
    for e in sent(&mut n[3], &[1]) {
        n[1].handle_message(now, e);
    }
    for e in late {
        n[1].handle_message(now, e);
    }
    assert_eq!(n[1].commit(), 0, "two of five servers hold it in ballot 6");
}

/// A new leader proposes old values again, and it must record them under its own ballot. If it
/// kept the old ballot, a rival's unchosen value with a ballot in between would look newer. That
/// takes four leaderships in a row, more than the model checker's bounds allow.
#[test]
fn a_paxos_leader_records_merged_values_in_its_own_ballot() {
    let mut n = cluster(3, false);
    // n1 leads ballot 1 and n2 leads ballot 2; each keeps a value that nobody else has seen.
    for (leader, ballot, helper) in [(1usize, 1u64, 0), (2, 2, 0)] {
        let now = ballot * 1_000_000;
        win(&mut n, leader, now, &[helper]);
        assert_eq!(n[leader].promised, ballot);
        sent(&mut n[leader], &[]);
        put(&mut n, leader, now, ballot);
        sent(&mut n[leader], &[]);
    }
    // n1 hears of ballot 2, then leads ballot 4 and gets its value chosen by n1 and n0.
    let now = 3_000_000;
    n[1].handle_message(
        now,
        Envelope {
            from: 2,
            to: 1,
            msg: Msg::Prepare {
                ballot: 2,
                from: 1,
                transfer: false,
            },
        },
    );
    sent(&mut n[1], &[]);
    let now = 4_000_000;
    win(&mut n, 1, now, &[0]);
    for e in sent(&mut n[1], &[0]) {
        n[0].handle_message(now, e);
    }
    for e in sent(&mut n[0], &[1]) {
        n[1].handle_message(now, e);
    }
    assert_eq!(n[1].commit(), 1);
    let chosen = n[1].slot(1).entry.digest();
    // n2 hears of ballot 4, then leads ballot 5 with n1 alone to ask.
    n[2].handle_message(
        now,
        Envelope {
            from: 1,
            to: 2,
            msg: Msg::Prepare {
                ballot: 4,
                from: 1,
                transfer: false,
            },
        },
    );
    sent(&mut n[2], &[]);
    win(&mut n, 2, 5_000_000, &[1]);
    assert_eq!(n[2].slot(1).entry.digest(), chosen, "a chosen value stays");
}

/// A value lost on the way goes out again with the next heartbeat. Without that nothing breaks,
/// but the value waits for the next write or the next leader.
#[test]
fn a_paxos_leader_sends_a_lost_value_again() {
    let mut n = three(false);
    let now = elect(&mut n);
    put(&mut n, 1, now, 1);
    sent(&mut n[1], &[]);
    let later = now + n[1].cfg.heartbeat_us;
    n[1].tick(later);
    let again = sent(&mut n[1], &[0]);
    assert!(
        again
            .iter()
            .any(|e| matches!(&e.msg, Msg::Accept { entries, .. } if !entries.is_empty())),
        "the first copy was lost"
    );
}

/// A restarted acceptor forgets which of its older slots were chosen, so it reports less than it
/// once did. The leader must send from there again, or that acceptor never accepts anything more.
#[test]
fn a_paxos_leader_sends_again_what_a_restarted_acceptor_forgot() {
    let mut n = three(false);
    let now = elect(&mut n);
    put(&mut n, 1, now, 1);
    put(&mut n, 1, now, 2);
    sent(&mut n[1], &[]);
    let ballot = n[1].promised;
    for upto in [2, 1] {
        n[1].handle_message(
            now,
            Envelope {
                from: 0,
                to: 1,
                msg: Msg::Accepted { ballot, upto },
            },
        );
    }
    let later = now + n[1].cfg.heartbeat_us;
    n[1].tick(later);
    assert!(
        sent(&mut n[1], &[0])
            .iter()
            .any(|e| matches!(&e.msg, Msg::Accept { start: 2, entries, .. } if entries.len() == 1)),
        "slot 2 goes out again"
    );
}

#[test]
fn correct_paxos_membership_passes_a_small_sweep() {
    for name in ["paxos_membership", "paxos_membership_liveness"] {
        let p = FaultProfile::named(name).unwrap();
        let (_, bad) = sweep(&p, 0..60);
        assert!(bad.is_empty(), "{name}, failing seeds: {bad:?}");
    }
}

/// The nemesis really does change the membership.
#[test]
fn paxos_membership_changes_happen() {
    let p = FaultProfile::named("paxos_membership").unwrap();
    let changes: u64 = (0..20)
        .map(|seed| sim::run(&Scenario::random(seed, &p)).stats.config_changes)
        .sum();
    assert!(changes > 20, "only {changes} changes in 20 runs");
}

/// A window of `alpha` open slots: a leader never proposes past it, however many clients ask.
#[test]
fn a_paxos_leader_stays_inside_its_window() {
    let mut cfg = three(false)[0].cfg.clone();
    cfg.paxos_alpha = 2;
    cfg.paxos_owners = 4;
    let mut n: Vec<PaxosReplica> = (0..3)
        .map(|i| {
            let d = PaxosReplica::fresh_disk(i, &[0, 1, 2]);
            PaxosReplica::boot(i, &cfg, d, Rng::new(i as u64), 0)
        })
        .collect();
    let now = elect(&mut n);
    for seq in 1..=5 {
        n[1].handle_client(
            now,
            ClientRequest {
                client: seq as u32,
                seq,
                op: Op::Put {
                    key: "k".into(),
                    value: "v".into(),
                },
            },
        );
    }
    assert_eq!(n[1].status, Status::Leader);
    assert_eq!(n[1].last(), n[1].commit() + 2);
}

#[test]
fn correct_paxos_passes_with_damaged_disks() {
    for name in ["paxos_corruption", "paxos_corruption_liveness"] {
        let p = FaultProfile::named(name).unwrap();
        let (_, bad) = sweep(&p, 0..60);
        assert!(bad.is_empty(), "{name}, failing seeds: {bad:?}");
    }
}

/// An acceptor that lost a slot to its disk promises nothing until it holds the slot again.
#[test]
fn a_paxos_acceptor_that_lost_slots_promises_nothing_until_they_return() {
    let mut n = three(false);
    let now = elect(&mut n);
    put(&mut n, 1, now, 1);
    for e in sent(&mut n[1], &[0]) {
        n[0].handle_message(now, e);
    }
    sent(&mut n[0], &[]);
    let (cfg, ballot) = (n[0].cfg.clone(), n[0].promised);
    let mut disk = n[0].clone().crash(DiskMode::Clean, &mut Rng::new(0));
    disk.damaged = Some(1);
    n[0] = PaxosReplica::boot(0, &cfg, disk, Rng::new(0), now);
    let prepare = |n: &mut Vec<PaxosReplica>, b: u64| {
        n[0].handle_message(
            now,
            Envelope {
                from: 2,
                to: 0,
                msg: Msg::Prepare {
                    ballot: b,
                    from: 1,
                    transfer: false,
                },
            },
        );
        sent(&mut n[0], &[2])
            .iter()
            .any(|e| matches!(e.msg, Msg::Promise { .. }))
    };
    assert!(!prepare(&mut n, ballot + 1), "slot 1 is lost");
    let entry = n[1].slot(1).entry.clone();
    n[0].handle_message(
        now,
        Envelope {
            from: 1,
            to: 0,
            msg: Msg::Accept {
                ballot,
                start: 1,
                entries: vec![entry],
                commit: 0,
            },
        },
    );
    sent(&mut n[0], &[]);
    assert!(prepare(&mut n, ballot + 1), "slot 1 is back");
}
