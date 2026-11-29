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
    let s = McState::initial(&cfg);
    let a = s.apply(Action::Timeout(0), &cfg).0;
    let b = s.apply(Action::Timeout(1), &cfg).0;
    assert_eq!(a.key(&perms), b.key(&perms));
    let c = a.apply(Action::Timeout(0), &cfg).0;
    assert_ne!(a.key(&perms), c.key(&perms));
}

#[test]
fn a_leader_is_reachable_and_commits() {
    let cfg = small();
    let s = McState::initial(&cfg);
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
