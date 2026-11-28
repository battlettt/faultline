//! Hand-driven Raft tests: no simulator, messages delivered in FIFO order, time moved by hand.

use super::message::{ClientRequest, Envelope, Msg};
use super::storage::Storage;
use super::*;
use crate::config::RaftConfig;
use crate::kv::Op;
use crate::rng::Rng;

struct Cluster {
    nodes: Vec<Node>,
    inbox: VecDeque<Envelope>,
    now: u64,
    cut: Vec<NodeId>,
}

impl Cluster {
    fn new(n: u8) -> Cluster {
        let cfg = RaftConfig::default();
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
        }
    }

    fn collect(&mut self, i: usize) {
        for o in self.nodes[i].take_outbox() {
            if let Output::Send(e) = o {
                self.inbox.push_back(e);
            }
        }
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
