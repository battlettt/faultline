//! Hand-driven Raft tests: no simulator, messages delivered in FIFO order, time moved by hand.

use super::message::{ClientRequest, Envelope, Msg};
use super::storage::Storage;
use super::*;
use crate::config::RaftConfig;
use crate::kv::Op;
use crate::rng::Rng;
use std::collections::BTreeMap;

struct Cluster {
    nodes: Vec<Node>,
    inbox: VecDeque<Envelope>,
    now: u64,
    cut: Vec<NodeId>,
    /// index -> (digest, node) of the first entry anyone applied there.
    applied: BTreeMap<Index, (u64, NodeId)>,
    /// Set when two nodes apply different entries at one index.
    conflict: Option<(Index, NodeId, NodeId)>,
    /// Client replies, in the order nodes sent them.
    replies: Vec<ClientReply>,
}

impl Cluster {
    fn new(n: u8) -> Cluster {
        Cluster::with(n, RaftConfig::default())
    }

    fn with(n: u8, cfg: RaftConfig) -> Cluster {
        Cluster::with_voters(n, (0..n).collect(), cfg)
    }

    fn with_voters(n: u8, voters: Vec<NodeId>, cfg: RaftConfig) -> Cluster {
        let nodes = (0..n)
            .map(|i| {
                Node::new(
                    i,
                    &cfg,
                    Storage::new(voters.clone()),
                    Rng::new(7).fork(i as u64),
                    0,
                )
            })
            .collect();
        Cluster {
            nodes,
            inbox: VecDeque::new(),
            now: 0,
            cut: vec![],
            applied: BTreeMap::new(),
            conflict: None,
            replies: vec![],
        }
    }

    fn collect(&mut self, i: usize) {
        for o in self.nodes[i].take_outbox() {
            match o {
                Output::Send(e) => self.inbox.push_back(e),
                Output::Applied { index, digest, .. } => {
                    let (d0, n0) = *self.applied.entry(index).or_insert((digest, i as NodeId));
                    if d0 != digest && self.conflict.is_none() {
                        self.conflict = Some((index, n0, i as NodeId));
                    }
                }
                Output::Reply(r) => self.replies.push(r),
                Output::Snapshot { .. } => {}
            }
        }
    }

    /// Advance time and fire node `i`'s timer only (other nodes do not tick).
    fn fire(&mut self, i: usize) {
        // Leaders only move to their next heartbeat (a long jump would trip CheckQuorum);
        // everyone else jumps far enough for leader stickiness to expire.
        let jump = if self.nodes[i].role == Role::Leader {
            0
        } else {
            1_000_000
        };
        self.now = (self.now + jump).max(self.nodes[i].next_deadline());
        self.nodes[i].tick(self.now);
        self.collect(i);
        self.deliver_all();
    }

    fn deliver_all(&mut self) {
        let mut guard = 0;
        while let Some(e) = self.inbox.pop_front() {
            guard += 1;
            assert!(guard < 100_000);
            if self.cut.contains(&e.from) || self.cut.contains(&e.to) {
                continue;
            }
            let to = e.to as usize;
            self.nodes[to].handle_message(self.now, e);
            self.collect(to);
        }
    }

    /// Advance to the earliest deadline and fire it.
    fn tick(&mut self) {
        let (i, t) = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(i, _)| !self.cut.contains(&(*i as u8)))
            .map(|(i, n)| (i, n.next_deadline()))
            .min_by_key(|&(_, t)| t)
            .unwrap();
        self.now = self.now.max(t);
        self.nodes[i].tick(self.now);
        self.collect(i);
        self.deliver_all();
    }

    fn leaders(&self) -> Vec<usize> {
        (0..self.nodes.len())
            .filter(|&i| self.nodes[i].role == Role::Leader && !self.cut.contains(&(i as u8)))
            .collect()
    }

    fn elect(&mut self) -> usize {
        for _ in 0..200 {
            self.tick();
            if let [l] = self.leaders()[..] {
                return l;
            }
        }
        panic!("no leader");
    }

    fn put(&mut self, leader: usize, seq: u64, v: &str) {
        let req = ClientRequest {
            client: 1,
            seq,
            op: Op::Put {
                key: "k".into(),
                value: v.into(),
            },
        };
        self.nodes[leader].handle_client(self.now, req);
        self.collect(leader);
        self.deliver_all();
    }
}

#[test]
fn elects_exactly_one_leader() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    let term = c.nodes[l].term();
    assert!(term >= 1);
    for _ in 0..20 {
        c.tick();
    }
    assert_eq!(c.leaders(), vec![l], "leader stays stable without faults");
}

#[test]
fn replicates_and_commits() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    c.put(l, 1, "a");
    c.put(l, 2, "b");
    c.tick(); // heartbeat carries the commit index to followers
    for n in &c.nodes {
        assert_eq!(n.kv.read("k").as_deref(), Some("b"), "node {}", n.id);
        assert_eq!(n.commit, n.log().last_index());
    }
}

#[test]
fn conflicting_follower_suffix_is_truncated() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    let lone = (l + 1) % 3;
    // Isolate the leader and stuff uncommitted entries into its log.
    c.cut = vec![l as u8];
    c.put(l, 1, "lost-1");
    c.put(l, 2, "lost-2");
    let stale_len = c.nodes[l].log().last_index();
    let nl = c.elect();
    assert_ne!(nl, l);
    c.put(nl, 3, "kept");
    c.cut.clear();
    for _ in 0..30 {
        c.tick();
    }
    let old = &c.nodes[l];
    assert_eq!(old.role, Role::Follower);
    assert_eq!(old.kv.read("k").as_deref(), Some("kept"));
    assert!(old.log().last_index() < stale_len + 3);
    assert_eq!(c.nodes[lone].kv.read("k").as_deref(), Some("kept"));
}

#[test]
fn stale_term_append_is_rejected_and_leader_steps_down() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    let f = (l + 1) % 3;
    let term = c.nodes[f].term();
    // A message from an older term is refused with the current term.
    c.nodes[f].handle_message(
        c.now,
        Envelope {
            from: l as u8,
            to: f as u8,
            msg: Msg::Append {
                term: term - 1,
                prev_index: 0,
                prev_term: 0,
                entries: vec![],
                commit: 0,
                round: 0,
            },
        },
    );
    let out = c.nodes[f].take_outbox();
    assert!(out.iter().any(|o| matches!(o, Output::Send(Envelope { msg: Msg::AppendResp { success: false, term: t, .. }, .. }) if *t == term)));
    // A higher-term response makes the leader step down.
    c.nodes[l].handle_message(
        c.now,
        Envelope {
            from: f as u8,
            to: l as u8,
            msg: Msg::VoteResp {
                term: term + 5,
                granted: false,
            },
        },
    );
    assert_eq!(c.nodes[l].role, Role::Follower);
    assert_eq!(c.nodes[l].term(), term + 5);
}

#[test]
fn vote_reaches_disk_before_reply() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    for n in &c.nodes {
        if n.id as usize != l && n.voted_for().is_some() {
            assert_eq!(n.st.durable().voted_for, n.voted_for());
        }
    }
}

/// The Raft paper's Figure 8, step by step, on five nodes. "Down" is modelled by cutting a node
/// off; nothing is lost from disk. Returns the first index where two nodes applied different
/// entries, if any.
fn figure_8(bugs: crate::bugs::BugSet) -> Option<(Index, NodeId, NodeId)> {
    let cfg = RaftConfig {
        bugs,
        ..RaftConfig::default()
    };
    let mut c = Cluster::with(5, cfg);
    let (s1, s5) = (0usize, 4usize);
    c.fire(s1);
    assert_eq!(c.nodes[s1].role, Role::Leader);
    c.put(s1, 1, "a");
    c.fire(s1); // heartbeat: everyone learns the commit
                // (a) S1 replicates "x" to S2 only.
    c.cut = vec![2, 3, 4];
    c.put(s1, 2, "x");
    let x_index = c.nodes[s1].log().last_index();
    // (b) S1 and S2 are down. S5 wins with S3 and S4, then appends "y" that reaches nobody.
    c.cut = vec![0, 1];
    c.fire(s5);
    if c.nodes[s5].role != Role::Leader {
        return c.conflict;
    }
    c.cut = vec![0, 1, 2, 3];
    c.put(s5, 3, "y");
    // (c) S5 is down. S1 comes back, wins, and replicates "x" to S3: a majority.
    c.cut = vec![3, 4];
    let t5 = c.nodes[s5].term();
    for _ in 0..6 {
        if !(c.nodes[s1].role == Role::Leader && c.nodes[s1].term() > t5) {
            c.fire(s1);
        }
    }
    if !(c.nodes[s1].role == Role::Leader && c.nodes[s1].term() > t5) {
        // The correct build gets stuck here: S5's election no-op reached S3 and S4, so S1's
        // log is no longer up to date enough to win. That is the protection working.
        return c.conflict;
    }
    c.fire(s1);
    c.fire(s1);
    assert!(c.nodes[2].log().last_index() >= x_index, "x reached S3");
    // (d) S1 is down. S5 comes back and, if its log is more up to date, overwrites index 2.
    c.cut = vec![0];
    let t1 = c.nodes[s1].term();
    for _ in 0..6 {
        if !(c.nodes[s5].role == Role::Leader && c.nodes[s5].term() > t1) {
            c.fire(s5);
        }
    }
    if c.nodes[s5].role == Role::Leader {
        c.fire(s5);
        c.fire(s5);
    }
    c.conflict
}

#[test]
fn figure_8_is_caught_with_the_bug_and_safe_without_it() {
    use crate::bugs::{Bug, BugSet};
    let bad = figure_8(BugSet::only(Bug::CommitPriorTerm));
    assert!(
        bad.is_some(),
        "the planted bug should let two nodes apply different entries"
    );
    assert_eq!(figure_8(BugSet::NONE), None);
}

/// A follower cut off from the cluster times out three times, then rejoins. Without PreVote it
/// has raised its term and its reply deposes the healthy leader; with PreVote its term never
/// moved and the leader keeps its term.
#[test]
fn prevote_keeps_a_rejoining_node_from_deposing_the_leader() {
    for prevote in [false, true] {
        let cfg = RaftConfig {
            prevote,
            ..RaftConfig::default()
        };
        let mut c = Cluster::with(3, cfg);
        let l = c.elect();
        let term = c.nodes[l].term();
        let f = (l + 1) % 3;
        c.cut = vec![f as NodeId];
        // Time moves through the leader's heartbeats; f times out three times on its own.
        for _ in 0..3 {
            let d = c.nodes[f].next_deadline();
            while c.now < d {
                c.tick();
            }
            c.nodes[f].tick(c.now);
            c.collect(f);
            c.deliver_all();
        }
        c.cut.clear();
        // The leader's next heartbeats reach the rejoined node.
        for _ in 0..4 {
            c.tick();
        }
        if prevote {
            assert_eq!(c.nodes[f].term(), term);
            assert_eq!(c.leaders(), vec![l]);
            assert_eq!(c.nodes[l].term(), term);
        } else {
            // The rejoined node's higher term reached the old leader, which had to step down.
            assert!(c.nodes[f].term() > term);
            assert!(c.nodes[l].term() > term);
        }
    }
}

/// Joint consensus: with the old majority cut off, acks from the new majority alone must not
/// commit C(old,new). With `joint_single_majority` they do.
fn joint_commit_with_only_the_new_majority(bugs: crate::bugs::BugSet) -> (Index, Index) {
    let cfg = RaftConfig {
        joint: true,
        bugs,
        ..RaftConfig::default()
    };
    let mut c = Cluster::with_voters(5, vec![0, 1, 2], cfg);
    let l = c.elect();
    c.put(l, 1, "a");
    let old_others: Vec<NodeId> = [0, 1, 2].into_iter().filter(|&n| n != l as u8).collect();
    let new = ConfigChange::mask(&[l as u8, 3, 4]);
    c.cut = old_others;
    let idx = c.nodes[l]
        .propose_config(c.now, ConfigChange::Replace(new))
        .unwrap();
    c.collect(l);
    c.deliver_all();
    for _ in 0..3 {
        c.fire(l);
    }
    (idx, c.nodes[l].commit)
}

#[test]
fn joint_consensus_needs_the_old_majority_too() {
    let (idx, commit) = joint_commit_with_only_the_new_majority(crate::bugs::BugSet::NONE);
    assert!(commit < idx, "committed {commit} >= joint entry {idx}");
    let bug = crate::bugs::BugSet::only(crate::bugs::Bug::JointSingleMajority);
    let (idx, commit) = joint_commit_with_only_the_new_majority(bug);
    assert!(commit >= idx, "the bug should commit the joint entry");
}

#[test]
fn replacing_several_servers_needs_joint_consensus() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    c.put(l, 1, "a");
    let r = c.nodes[l].propose_config(c.now, ConfigChange::Replace(0b11));
    assert_eq!(r, Err("replacing several servers needs joint consensus"));
}

#[test]
fn a_joint_change_finishes_in_the_new_config() {
    let cfg = RaftConfig {
        joint: true,
        ..RaftConfig::default()
    };
    let mut c = Cluster::with_voters(5, vec![0, 1, 2], cfg);
    let l = c.elect();
    c.put(l, 1, "a");
    c.nodes[l]
        .propose_config(
            c.now,
            ConfigChange::Replace(ConfigChange::mask(&[l as u8, 3, 4])),
        )
        .unwrap();
    c.collect(l);
    c.deliver_all();
    for _ in 0..4 {
        c.fire(l);
    }
    for n in &c.nodes {
        if [l as u8, 3, 4].contains(&n.id) {
            assert_eq!(n.joint, None);
            assert_eq!(n.config, {
                let mut v = vec![l as u8, 3, 4];
                v.sort_unstable();
                v
            });
        }
    }
    assert!(c.conflict.is_none());
}

#[test]
fn leadership_transfer_hands_over_to_the_target() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    c.put(l, 1, "a");
    let term = c.nodes[l].term();
    let t = (l + 1) % 3;
    // The followers heard from the leader just now, so a plain candidate would be ignored
    // (leader stickiness); a transfer's votes are not.
    c.nodes[l].transfer_leadership(c.now, t as NodeId).unwrap();
    c.collect(l);
    c.deliver_all();
    assert_eq!(c.leaders(), vec![t]);
    assert_eq!(c.nodes[t].term(), term + 1);
    assert_eq!(c.nodes[l].role, Role::Follower);
}

#[test]
fn leadership_transfer_waits_for_the_target_to_catch_up() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    let t = (l + 1) % 3;
    c.cut = vec![t as NodeId];
    c.put(l, 1, "a");
    c.cut.clear();
    c.nodes[l].transfer_leadership(c.now, t as NodeId).unwrap();
    c.collect(l);
    // Only appends to the lagging target leave now, no TimeoutNow.
    assert!(c
        .inbox
        .iter()
        .all(|e| !matches!(e.msg, Msg::TimeoutNow { .. })));
    c.deliver_all();
    assert_eq!(c.leaders(), vec![t], "it takes over once its log matches");
    assert!(c.nodes[t].log().last_index() >= 2);
    assert!(c.conflict.is_none());
}

#[test]
fn leadership_transfer_is_refused_by_a_follower_and_for_itself() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    let f = (l + 1) % 3;
    assert!(c.nodes[f].transfer_leadership(c.now, l as NodeId).is_err());
    assert!(c.nodes[l].transfer_leadership(c.now, l as NodeId).is_err());
    assert!(c.nodes[l].transfer_leadership(c.now, 9).is_err());
}

/// Lease reads rest on voters ignoring candidates while they hear from the leader. Transfer
/// votes skip that, so once the leader has sent `TimeoutNow` its lease no longer proves anything:
/// it must not answer a read from it, even if the new leader's messages never reach it.
#[test]
fn a_leader_that_handed_over_serves_no_lease_reads() {
    let cfg = RaftConfig {
        read_mode: crate::config::ReadMode::Lease,
        ..RaftConfig::default()
    };
    let mut c = Cluster::with(3, cfg);
    let l = c.elect();
    c.put(l, 1, "a");
    c.fire(l); // a heartbeat round: the lease is now valid
    let t = (l + 1) % 3;
    c.nodes[l].transfer_leadership(c.now, t as NodeId).unwrap();
    c.collect(l);
    // TimeoutNow reaches the target; then the old leader is cut off.
    let pos = c
        .inbox
        .iter()
        .position(|e| matches!(e.msg, Msg::TimeoutNow { .. }))
        .expect("TimeoutNow sent");
    let e = c.inbox.remove(pos).unwrap();
    c.inbox.clear();
    c.nodes[t].handle_message(c.now, e);
    c.collect(t);
    c.cut = vec![l as NodeId];
    c.deliver_all();
    assert_eq!(c.nodes[t].role, Role::Leader, "the target took over");
    c.put(t, 2, "b");
    // The old leader still thinks it leads, inside its lease.
    assert_eq!(c.nodes[l].role, Role::Leader);
    let req = ClientRequest {
        client: 2,
        seq: 1,
        op: Op::Get { key: "k".into() },
    };
    c.nodes[l].handle_client(c.now, req);
    let stale = c.nodes[l].take_outbox().into_iter().any(|o| {
        matches!(o, Output::Reply(r) if matches!(&r.reply,
            message::Reply::Ok(crate::kv::Response::Value(Some(v))) if v == "a"))
    });
    assert!(
        !stale,
        "the old leader answered a stale read from its lease"
    );
}

/// A follower read: the follower gets a read index from the leader, applies up to it, and
/// answers from its own state. With `follower_read_no_wait` it answers before applying.
fn follower_read(bugs: crate::bugs::BugSet) -> (NodeId, Option<String>) {
    let cfg = RaftConfig {
        follower_reads: true,
        bugs,
        ..RaftConfig::default()
    };
    let mut c = Cluster::with(3, cfg);
    let l = c.elect();
    c.put(l, 1, "a");
    c.fire(l); // followers learn that "a" committed
    let f = (l + 1) % 3;
    // f misses the next write: committed by the leader and the third node.
    c.cut = vec![f as NodeId];
    c.put(l, 2, "b");
    c.cut.clear();
    let req = ClientRequest {
        client: 2,
        seq: 1,
        op: Op::Get { key: "k".into() },
    };
    c.nodes[f].handle_client(c.now, req);
    c.collect(f);
    // Deliver everything except appends to f, until the read index reaches it.
    c.replies.clear();
    let mut guard = 0;
    while let Some(e) = c.inbox.pop_front() {
        guard += 1;
        assert!(guard < 10_000);
        if e.to == f as NodeId && matches!(e.msg, Msg::Append { .. }) {
            continue;
        }
        let to = e.to as usize;
        c.nodes[to].handle_message(c.now, e);
        c.collect(to);
    }
    if c.replies.is_empty() {
        // The correct follower waits for the entries; let them through.
        c.fire(l);
    }
    let reply = c.replies.iter().find(|r| r.from == f as NodeId).cloned();
    let r = reply.expect("the follower answered");
    let v = match r.reply {
        message::Reply::Ok(crate::kv::Response::Value(v)) => v,
        other => panic!("{other:?}"),
    };
    (r.from, v)
}

#[test]
fn a_follower_read_waits_to_apply_the_read_index() {
    use crate::bugs::{Bug, BugSet};
    let (from, v) = follower_read(BugSet::NONE);
    let _ = from;
    assert_eq!(v.as_deref(), Some("b"));
    let (_, v) = follower_read(BugSet::only(Bug::FollowerReadNoWait));
    assert_eq!(
        v.as_deref(),
        Some("a"),
        "the bug answers before applying the write"
    );
}

/// Found by the 20,000-seed sweep (`transfer` profile, seed 19083): a leader crashed, lost its
/// round counter, and led the next term counting rounds from zero. One of its delayed
/// heartbeats from the old term, round 48, reached a follower already in the new term. The
/// follower refused it but echoed round 48, and the leader counted that as a quorum ack for
/// every round up to 48: it answered reads for half a second after it was cut off.
#[test]
fn a_reply_to_a_stale_term_echoes_no_round() {
    let mut c = Cluster::new(3);
    let l = c.elect();
    let f = (l + 1) % 3;
    let term = c.nodes[f].term();
    c.nodes[f].handle_message(
        c.now,
        Envelope {
            from: l as u8,
            to: f as u8,
            msg: Msg::Append {
                term: term - 1,
                prev_index: 0,
                prev_term: 0,
                entries: vec![],
                commit: 0,
                round: 48,
            },
        },
    );
    let out = c.nodes[f].take_outbox();
    let rounds: Vec<u64> = out
        .iter()
        .filter_map(|o| match o {
            Output::Send(Envelope {
                msg: Msg::AppendResp { round, .. },
                ..
            }) => Some(*round),
            _ => None,
        })
        .collect();
    assert_eq!(rounds, vec![0]);
}

/// Learners: an added server catches up before the change is proposed, then joins.
#[test]
fn an_added_server_catches_up_as_a_learner_then_joins() {
    let cfg = RaftConfig {
        learners: true,
        ..RaftConfig::default()
    };
    let mut c = Cluster::with_voters(4, vec![0, 1, 2], cfg);
    let l = c.elect();
    for i in 0..5 {
        c.put(l, i + 1, "x");
    }
    let r = c.nodes[l].propose_config(c.now, ConfigChange::Add(3));
    assert_eq!(r, Err("catching up"));
    assert!(
        !c.nodes[l].config.contains(&3),
        "not a voter while it catches up"
    );
    c.collect(l);
    c.deliver_all();
    assert!(c.nodes[l].config.contains(&3), "{:?}", c.nodes[l].config);
    assert_eq!(
        c.nodes[l].propose_config(c.now, ConfigChange::Add(3)),
        Err("already a member")
    );
}

/// `learner_counts`: with two voters cut off, the leader and the learner alone "commit".
#[test]
fn a_learner_counted_toward_the_majority_commits_without_one() {
    use crate::bugs::{Bug, BugSet};
    let run = |bugs: BugSet| {
        let cfg = RaftConfig {
            learners: true,
            bugs,
            ..RaftConfig::default()
        };
        let mut c = Cluster::with_voters(4, vec![0, 1, 2], cfg);
        let l = c.elect();
        c.put(l, 1, "a");
        let others: Vec<NodeId> = (0..3).filter(|&n| n != l).map(|n| n as NodeId).collect();
        c.cut = others;
        let before = c.nodes[l].commit;
        // The write goes in while the learner is still catching up.
        let _ = c.nodes[l].propose_config(c.now, ConfigChange::Add(3));
        c.put(l, 2, "b");
        c.nodes[l].commit > before
    };
    assert!(
        !run(BugSet::NONE),
        "the correct leader cannot commit with no other voter"
    );
    assert!(run(BugSet::only(Bug::LearnerCounts)));
}

/// Storage corruption: a follower helps commit "b", then restarts to find that entry damaged
/// and drops it. With the leader gone, the third node (which never got "b") asks for its vote.
/// The correct follower abstains until it holds an entry from a later term, so no leader can be
/// elected without "b"; with `corrupt_truncates` it votes, and "b" is lost.
#[test]
fn a_follower_with_a_damaged_log_abstains_until_repaired() {
    use super::storage::DiskMode;
    use crate::bugs::{Bug, BugSet};
    let run = |bugs: BugSet| {
        let cfg = RaftConfig {
            bugs,
            ..RaftConfig::default()
        };
        let mut c = Cluster::with(3, cfg.clone());
        let l = c.elect();
        c.put(l, 1, "a");
        let (f, z) = match l {
            0 => (1, 2),
            1 => (0, 2),
            _ => (0, 1),
        };
        c.cut = vec![z as NodeId];
        c.put(l, 2, "b");
        let b = c.nodes[l].log().last_index();
        assert!(c.nodes[l].commit >= b, "b committed on the leader and f");
        // f restarts; the entry holding "b" fails its checksum.
        let mut st = c.nodes[f].st.clone();
        st.crash(DiskMode::Clean, &mut Rng::new(1));
        st.cur.damaged = Some(b);
        c.nodes[f] = Node::new(f as NodeId, &cfg, st, Rng::new(3), c.now);
        assert!(c.nodes[f].log().last_index() < b);
        // The leader is gone; z campaigns.
        c.cut = vec![l as NodeId];
        for _ in 0..6 {
            c.fire(z);
        }
        c.nodes[z].role == Role::Leader
    };
    assert!(
        !run(BugSet::NONE),
        "a node that lost acknowledged entries must not vote"
    );
    assert!(run(BugSet::only(Bug::CorruptTruncates)));
}

/// After the damage, the abstaining node rejoins once a leader of a later term has sent it an
/// entry (that leader's election no-op), and it votes again.
#[test]
fn a_repaired_follower_votes_again() {
    use super::storage::DiskMode;
    let mut c = Cluster::new(3);
    let l = c.elect();
    c.put(l, 1, "a");
    let f = (l + 1) % 3;
    let z = 3 - l - f;
    let mut st = c.nodes[f].st.clone();
    st.crash(DiskMode::Clean, &mut Rng::new(1));
    st.cur.damaged = Some(c.nodes[f].log().last_index());
    c.nodes[f] = Node::new(f as NodeId, &RaftConfig::default(), st, Rng::new(3), c.now);
    assert!(c.nodes[f].repairing());
    let t = c.nodes[l].term();
    // The old leader restarts too; z wins a later term with its vote, and z's no-op reaches f.
    let st = c.nodes[l].st.clone();
    c.nodes[l] = Node::new(l as NodeId, &RaftConfig::default(), st, Rng::new(4), c.now);
    for _ in 0..6 {
        if c.nodes[z].role != Role::Leader {
            c.fire(z);
        }
    }
    assert_eq!(c.nodes[z].role, Role::Leader);
    assert!(c.nodes[z].term() > t);
    c.fire(z);
    assert!(!c.nodes[f].repairing());
    assert!(c.nodes[f].st.durable().repair_term.is_none());
}

/// Session expiry (dissertation 6.3): a follower that is cut off and catches up later applies the
/// same commands at a later time of its own. Judged by the stamps in the log it agrees with the
/// leader; judged by its own clock (`session_expiry_local_clock`) it expires a session the
/// leader kept, refuses that client's next command, and its data diverges.
#[test]
fn a_late_follower_expires_sessions_by_the_log_not_its_clock() {
    use crate::bugs::{Bug, BugSet};
    let run = |bugs: BugSet| {
        let cfg = RaftConfig {
            session_ttl_us: 400_000,
            bugs,
            ..RaftConfig::default()
        };
        let mut c = Cluster::with(3, cfg);
        let l = c.elect();
        let f = (l + 1) % 3;
        let send = |c: &mut Cluster, client: u32, seq: u64, v: &str| {
            let req = ClientRequest {
                client,
                seq,
                op: Op::Append {
                    key: "k".into(),
                    value: v.into(),
                },
            };
            c.nodes[l].handle_client(c.now, req);
            c.collect(l);
            c.deliver_all();
        };
        send(&mut c, 1, 1, "a");
        c.fire(l);
        c.fire(l);
        assert_eq!(c.nodes[f].kv.read("k").as_deref(), Some("a"));
        // f is cut off; about 250 ms later client 2 writes, and 50 ms after that client 1 again.
        c.cut = vec![f as NodeId];
        for _ in 0..3 {
            c.fire(l);
        }
        send(&mut c, 2, 1, "b");
        c.fire(l);
        send(&mut c, 1, 2, "c");
        // A second later f is back and catches up.
        for _ in 0..20 {
            c.fire(l);
        }
        c.cut = vec![];
        for _ in 0..4 {
            c.fire(l);
        }
        assert_eq!(c.nodes[l].kv.read("k").as_deref(), Some("a b c"));
        c.nodes[f].kv.read("k")
    };
    assert_eq!(run(BugSet::NONE).as_deref(), Some("a b c"));
    assert_eq!(
        run(BugSet::only(Bug::SessionExpiryLocalClock)).as_deref(),
        Some("a b")
    );
}

/// A lease is timed on the monotonic clock. With `lease_wall_clock` it is timed on the wall
/// clock: stepped back two seconds, the cut-off leader still believes its lease a second later,
/// after the others have elected a new leader and committed a write, and serves the old value.
#[test]
fn a_wall_clock_step_back_does_not_stretch_the_lease() {
    use crate::bugs::{Bug, BugSet};
    let run = |bugs: BugSet| {
        let cfg = RaftConfig {
            read_mode: crate::config::ReadMode::Lease,
            bugs,
            ..RaftConfig::default()
        };
        let mut c = Cluster::with(3, cfg);
        let l = c.elect();
        c.put(l, 1, "a");
        c.fire(l); // a heartbeat round: the lease is valid
        c.nodes[l].clock_step(-2_000_000);
        c.cut = vec![l as NodeId];
        let z = (l + 1) % 3;
        for _ in 0..6 {
            if c.nodes[z].role != Role::Leader {
                c.fire(z);
            }
        }
        assert_eq!(c.nodes[z].role, Role::Leader);
        c.put(z, 2, "b");
        let req = ClientRequest {
            client: 2,
            seq: 1,
            op: Op::Get { key: "k".into() },
        };
        c.nodes[l].handle_client(c.now, req);
        c.nodes[l].take_outbox().into_iter().any(|o| {
            matches!(o, Output::Reply(r) if matches!(&r.reply,
                message::Reply::Ok(crate::kv::Response::Value(Some(v))) if v == "a"))
        })
    };
    assert!(
        !run(BugSet::NONE),
        "the lease is over by the monotonic clock"
    );
    assert!(run(BugSet::only(Bug::LeaseWallClock)));
}

// Mistakes that every check missed when `scripts/mutants.py` made them on purpose.

fn lone(size: u8) -> Node {
    let voters: Vec<NodeId> = (0..size).collect();
    Node::new(
        0,
        &RaftConfig::default(),
        Storage::new(voters),
        Rng::new(7),
        0,
    )
}

fn tell(n: &mut Node, from: NodeId, msg: Msg) {
    let now = n.now;
    n.handle_message(now, Envelope { from, to: 0, msg });
}

fn append(term: Term, prev: (Index, Term), terms: &[Term], commit: Index) -> Msg {
    Msg::Append {
        term,
        prev_index: prev.0,
        prev_term: prev.1,
        entries: terms
            .iter()
            .map(|&t| Arc::new(Entry::new(t, EntryData::Noop)))
            .collect(),
        commit,
        round: 0,
    }
}

fn acked(term: Term, match_index: Index) -> Msg {
    Msg::AppendResp {
        term,
        success: true,
        match_index,
        conflict_index: 0,
        conflict_term: None,
        round: 0,
    }
}

/// Time out and win with the votes of `from`.
fn win(n: &mut Node, from: &[NodeId]) {
    let at = n.next_deadline();
    n.tick(at);
    let term = n.term();
    for &f in from {
        tell(
            n,
            f,
            Msg::VoteResp {
                term,
                granted: true,
            },
        );
    }
    assert_eq!(n.role, Role::Leader);
}

/// A follower's entries past what the leader just checked may be leftovers from an old leader. It
/// must neither apply them nor report that it holds them.
#[test]
fn a_follower_vouches_only_for_entries_the_leader_checked() {
    let mut n = lone(3);
    tell(&mut n, 1, append(1, (0, 0), &[1, 1], 0));
    n.take_outbox();
    tell(&mut n, 2, append(2, (1, 1), &[], 2));
    assert_eq!(n.commit, 1, "entry 2 is a leftover");
    let matched: Vec<Index> = n
        .take_outbox()
        .into_iter()
        .filter_map(|o| match o {
            Output::Send(Envelope {
                msg: Msg::AppendResp { match_index, .. },
                ..
            }) => Some(match_index),
            _ => None,
        })
        .collect();
    assert_eq!(matched, vec![1]);
}

/// A server that leads twice must not count an answer from its first time.
#[test]
fn a_leader_ignores_acks_from_its_earlier_term() {
    let mut n = lone(5);
    win(&mut n, &[1, 2]);
    assert_eq!(n.term(), 1);
    // n1 leads term 2 and replaces whatever came after entry 1.
    tell(&mut n, 1, append(2, (1, 1), &[2], 0));
    win(&mut n, &[1, 3]);
    assert_eq!((n.term(), n.log().last_index()), (3, 3));
    tell(&mut n, 1, acked(3, 3));
    tell(&mut n, 2, acked(1, 3));
    assert_eq!(n.commit, 0, "two of five hold entry 3 in term 3");
    tell(&mut n, 3, acked(3, 3));
    assert_eq!(n.commit, 3);
}

/// Copies of an old leader's entry on a majority do not make it safe (Raft paper, figure 8); an
/// entry of the new leader's own term on top of it does.
#[test]
fn a_leader_does_not_commit_an_old_entry_by_counting_copies() {
    let mut n = lone(3);
    win(&mut n, &[1]);
    tell(&mut n, 2, append(2, (0, 0), &[], 0));
    win(&mut n, &[1]);
    assert_eq!(n.term(), 3);
    tell(&mut n, 1, acked(3, 1));
    assert_eq!(n.commit, 0, "entry 1 is from term 1");
    tell(&mut n, 1, acked(3, 2));
    assert_eq!(n.commit, 2);
}

/// A late reply must not make the leader think a follower is further behind than it is. If it
/// did, the leader would send old entries again, and each reply to those could do the same.
#[test]
fn a_late_ack_does_not_make_the_leader_send_entries_again() {
    let mut n = lone(3);
    tell(&mut n, 1, append(1, (0, 0), &[1, 1], 0));
    win(&mut n, &[1]);
    assert_eq!((n.term(), n.log().last_index()), (2, 3));
    tell(&mut n, 1, acked(2, 3));
    n.take_outbox();
    tell(&mut n, 1, acked(2, 1));
    let again = n.take_outbox().into_iter().any(|o| {
        matches!(
            o,
            Output::Send(Envelope {
                msg: Msg::Append { .. },
                ..
            })
        )
    });
    assert!(!again, "n1 already holds all three entries");
}
