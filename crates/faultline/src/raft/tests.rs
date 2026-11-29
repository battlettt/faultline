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
}

impl Cluster {
    fn new(n: u8) -> Cluster {
        Cluster::with(n, RaftConfig::default())
    }

    fn with(n: u8, cfg: RaftConfig) -> Cluster {
        let voters: Vec<NodeId> = (0..n).collect();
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
                Output::Reply(_) => {}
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
