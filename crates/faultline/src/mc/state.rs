//! One state of the model checker, its enabled actions, successors and canonical key.

use super::explore::McConfig;
use crate::check::ViolationKind;
use crate::kv::Op;
use crate::raft::message::{ClientRequest, Envelope};
use crate::raft::storage::Storage;
use crate::raft::{put, put_id, put_log, Node, Output, Role};
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
use std::collections::BTreeMap;
use std::rc::Rc;

/// What the explorer can do next. Message actions index `McState::net`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Deliver(u16),
    Drop(u16),
    Duplicate(u16),
    Timeout(NodeId),
    Crash(NodeId),
    Restart(NodeId),
    Propose(NodeId),
}

/// How much of each bounded action has been used on the path to this state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Used {
    pub proposals: u8,
    pub crashes: u8,
    pub drops: u8,
    pub dups: u8,
}

#[derive(Clone)]
pub struct McState {
    /// Shared between a state and its successors until a step changes one: an action touches
    /// at most one node, so the others stay one copy across the whole frontier.
    pub nodes: Vec<Option<Rc<Node>>>,
    pub down: Vec<Option<Storage>>,
    /// Messages in flight, deduplicated, in canonical order.
    pub net: Vec<Envelope>,
    /// `net[i]` encoded under the identity renaming (the sort key), kept in step with `net`.
    net_keys: Vec<std::rc::Rc<[u8]>>,
    /// Which node led each term (Election Safety history).
    pub leaders: BTreeMap<Term, NodeId>,
    /// Digest of the entry applied at each index (State Machine Safety history).
    pub applied: BTreeMap<Index, u64>,
    pub used: Used,
}

fn identity(n: usize) -> Vec<NodeId> {
    (0..n as NodeId).collect()
}

fn enc(env: &Envelope, perm: &[NodeId]) -> Vec<u8> {
    let mut v = Vec::with_capacity(64);
    env.encode(perm, &mut v);
    v
}

/// Every permutation of `0..n` (Heap's algorithm).
pub fn permutations(n: usize) -> Vec<Vec<NodeId>> {
    let mut a = identity(n);
    let mut out = vec![a.clone()];
    let mut c = vec![0usize; n];
    let mut i = 1;
    while i < n {
        if c[i] < i {
            if i % 2 == 0 {
                a.swap(0, i);
            } else {
                a.swap(c[i], i);
            }
            out.push(a.clone());
            c[i] += 1;
            i = 1;
        } else {
            c[i] = 0;
            i += 1;
        }
    }
    out
}

/// 128-bit hash over 8-byte words: two multiply-rotate lanes with different constants, then a
/// SplitMix finaliser on each.
fn hash128(bytes: &[u8]) -> u128 {
    let mut a: u64 = 0xcbf2_9ce4_8422_2325 ^ bytes.len() as u64;
    let mut b: u64 = 0x6c62_272e_07bb_0142;
    let (words, rest) = bytes.as_chunks::<8>();
    for c in words {
        let w = u64::from_le_bytes(*c);
        a = (a ^ w).wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29);
        b = (b ^ w).wrapping_mul(0xc2b2_ae3d_27d4_eb4f).rotate_left(31);
    }
    let mut tail = [0u8; 8];
    tail[..rest.len()].copy_from_slice(rest);
    let w = u64::from_le_bytes(tail);
    a = (a ^ w).wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29);
    b = (b ^ w).wrapping_mul(0xc2b2_ae3d_27d4_eb4f).rotate_left(31);
    let mix = |mut z: u64| {
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    ((mix(a ^ b.rotate_left(17)) as u128) << 64) | mix(b ^ a.rotate_left(41)) as u128
}

impl McState {
    pub fn initial(cfg: &McConfig) -> McState {
        let n = cfg.nodes as usize;
        let rc = cfg.raft();
        let voters = identity(n);
        McState {
            nodes: (0..n)
                .map(|i| {
                    Some(Rc::new(Node::new(
                        i as NodeId,
                        &rc,
                        Storage::new(voters.clone()),
                        Rng::new(i as u64),
                        0,
                    )))
                })
                .collect(),
            down: (0..n).map(|_| None).collect(),
            net: Vec::new(),
            net_keys: Vec::new(),
            leaders: BTreeMap::new(),
            applied: BTreeMap::new(),
            used: Used::default(),
        }
    }

    /// The canonical encoding under one renaming of the nodes.
    fn encode(&self, perm: &[NodeId]) -> Vec<u8> {
        let n = self.nodes.len();
        let mut slots: Vec<Vec<u8>> = vec![Vec::new(); n];
        for i in 0..n {
            let s = &mut slots[perm[i] as usize];
            match (&self.nodes[i], &self.down[i]) {
                (Some(node), _) => {
                    s.push(1);
                    node.encode(perm, s);
                }
                (None, Some(st)) => {
                    s.push(0);
                    put(s, st.cur.term);
                    put_id(s, perm, st.cur.voted_for);
                    put_log(s, &st.cur.log);
                    put(s, st.cur.snapshot.index);
                }
                (None, None) => s.push(2),
            }
        }
        let mut out = Vec::with_capacity(1024);
        for s in slots {
            put(&mut out, s.len() as u64);
            out.extend_from_slice(&s);
        }
        let mut msgs: Vec<Vec<u8>> = self.net.iter().map(|m| enc(m, perm)).collect();
        msgs.sort_unstable();
        put(&mut out, msgs.len() as u64);
        for m in msgs {
            put(&mut out, m.len() as u64);
            out.extend_from_slice(&m);
        }
        let mut leaders: Vec<(Term, NodeId)> = self
            .leaders
            .iter()
            .map(|(&t, &l)| (t, perm[l as usize]))
            .collect();
        leaders.sort_unstable();
        for (t, l) in leaders {
            put(&mut out, t);
            out.push(l);
        }
        put(&mut out, self.applied.len() as u64);
        for (i, d) in &self.applied {
            put(&mut out, *i);
            put(&mut out, *d);
        }
        out.extend_from_slice(&[
            self.used.proposals,
            self.used.crashes,
            self.used.drops,
            self.used.dups,
        ]);
        out
    }

    /// Key used to deduplicate states: the smallest hash over every renaming of the nodes, so
    /// states that differ only by which node is called what count once.
    ///
    /// Only renamings that sort the nodes by a rename-independent signature are tried; ties are
    /// enumerated. Symmetric states sort the same way, so the minimum is still canonical, and
    /// most states have few ties.
    pub fn key(&self, perms: &[Vec<NodeId>]) -> u128 {
        let sig: Vec<[u64; 7]> = (0..self.nodes.len())
            .map(|i| match (&self.nodes[i], &self.down[i]) {
                (Some(n), _) => [
                    2,
                    n.role as u64,
                    n.term(),
                    n.commit,
                    n.log().last_index(),
                    n.applied,
                    n.log().last_term(),
                ],
                (None, Some(st)) => [1, 0, st.cur.term, 0, st.cur.log.last_index(), 0, 0],
                (None, None) => [0; 7],
            })
            .collect();
        perms
            .iter()
            .filter(|p| {
                (0..p.len()).all(|i| (0..p.len()).all(|j| p[i] >= p[j] || sig[i] <= sig[j]))
            })
            .map(|p| hash128(&self.encode(p)))
            .min()
            .unwrap()
    }

    /// Actions enabled in this state, in a fixed order.
    pub fn actions(&self, cfg: &McConfig) -> Vec<Action> {
        let mut v = Vec::new();
        for (i, m) in self.net.iter().enumerate() {
            let i = i as u16;
            v.push(Action::Deliver(i));
            if self.used.drops < cfg.drops {
                v.push(Action::Drop(i));
            }
            if self.used.dups < cfg.duplicates && self.nodes[m.to as usize].is_some() {
                v.push(Action::Duplicate(i));
            }
        }
        for (i, node) in self.nodes.iter().enumerate() {
            let id = i as NodeId;
            match node {
                Some(n) => {
                    if n.role == Role::Leader || n.term() < cfg.max_term {
                        v.push(Action::Timeout(id));
                    }
                    if self.used.crashes < cfg.crashes {
                        v.push(Action::Crash(id));
                    }
                    if n.role == Role::Leader && self.used.proposals < cfg.proposals {
                        v.push(Action::Propose(id));
                    }
                }
                None => v.push(Action::Restart(id)),
            }
        }
        v
    }

    fn push_msg(&mut self, env: Envelope) {
        let id = identity(self.nodes.len());
        let e = enc(&env, &id);
        match self.net_keys.binary_search_by(|k| (**k).cmp(&e[..])) {
            Ok(_) => {}
            Err(pos) => {
                self.net.insert(pos, env);
                self.net_keys.insert(pos, e.into());
            }
        }
    }

    fn take_msg(&mut self, m: usize) -> Envelope {
        self.net_keys.remove(m);
        self.net.remove(m)
    }

    /// Run node `i` through `f`, route its outputs, and check both invariants.
    fn step(&mut self, i: usize, f: impl FnOnce(&mut Node)) -> Option<(ViolationKind, String)> {
        let node = Rc::make_mut(self.nodes[i].as_mut()?);
        f(node);
        let outs = node.take_outbox();
        let (role, term) = (node.role, node.term());
        let mut bad = None;
        for o in outs {
            match o {
                Output::Send(env) => self.push_msg(env),
                Output::Reply(_) => {}
                Output::Applied { index, digest, .. } => {
                    let d0 = *self.applied.entry(index).or_insert(digest);
                    if d0 != digest && bad.is_none() {
                        bad = Some((
                            ViolationKind::StateMachineSafety,
                            format!("n{i} applied a different entry at index {index} than another node did"),
                        ));
                    }
                }
            }
        }
        if role == Role::Leader {
            let l = *self.leaders.entry(term).or_insert(i as NodeId);
            if l != i as NodeId && bad.is_none() {
                bad = Some((
                    ViolationKind::ElectionSafety,
                    format!("n{l} and n{i} were both leader in term {term}"),
                ));
            }
        }
        bad
    }

    /// The successor after `a`, and the violation it reached, if any.
    pub fn apply(&self, a: Action, cfg: &McConfig) -> (McState, Option<(ViolationKind, String)>) {
        let mut s = self.clone();
        let v = match a {
            Action::Deliver(m) => {
                let env = s.take_msg(m as usize);
                let to = env.to as usize;
                s.step(to, |n| n.handle_message(0, env))
            }
            Action::Drop(m) => {
                s.take_msg(m as usize);
                s.used.drops += 1;
                None
            }
            Action::Duplicate(m) => {
                let env = s.net[m as usize].clone();
                s.used.dups += 1;
                let to = env.to as usize;
                s.step(to, |n| n.handle_message(0, env))
            }
            Action::Timeout(i) => s.step(i as usize, |n| n.tick(0)),
            Action::Crash(i) => {
                let n = s.nodes[i as usize].take().expect("crash an up node");
                let mut st = Rc::try_unwrap(n).map_or_else(|n| n.st.clone(), |n| n.st);
                st.crash(cfg.disk, &mut Rng::new(0));
                s.down[i as usize] = Some(st);
                s.used.crashes += 1;
                None
            }
            Action::Restart(i) => {
                let st = s.down[i as usize].take().expect("restart a down node");
                s.nodes[i as usize] = Some(Rc::new(Node::new(
                    i,
                    &cfg.raft(),
                    st,
                    Rng::new(i as u64),
                    0,
                )));
                None
            }
            Action::Propose(i) => {
                s.used.proposals += 1;
                let seq = s.used.proposals as u64;
                let req = ClientRequest {
                    client: 0,
                    seq,
                    op: Op::Put {
                        key: "k".into(),
                        value: format!("v{seq}"),
                    },
                };
                s.step(i as usize, |n| n.handle_client(0, req))
            }
        };
        (s, v)
    }

    /// Plain-words description of `a` taken from this state.
    pub fn describe(&self, a: Action) -> String {
        match a {
            Action::Deliver(m) => {
                let e = &self.net[m as usize];
                if self.nodes[e.to as usize].is_none() {
                    format!(
                        "n{} to n{} arrives at a crashed node: {}",
                        e.from,
                        e.to,
                        e.msg.describe()
                    )
                } else {
                    format!("deliver n{} to n{}: {}", e.from, e.to, e.msg.describe())
                }
            }
            Action::Drop(m) => {
                let e = &self.net[m as usize];
                format!("drop n{} to n{}: {}", e.from, e.to, e.msg.describe())
            }
            Action::Duplicate(m) => {
                let e = &self.net[m as usize];
                format!(
                    "deliver a copy of n{} to n{}: {}",
                    e.from,
                    e.to,
                    e.msg.describe()
                )
            }
            Action::Timeout(i) => match self.nodes[i as usize].as_ref() {
                Some(n) if n.role == Role::Leader => {
                    format!("n{i} (leader, term {}) sends heartbeats", n.term())
                }
                Some(n) => format!("n{i} times out and campaigns for term {}", n.term() + 1),
                None => format!("n{i} times out"),
            },
            Action::Crash(i) => format!("n{i} loses power"),
            Action::Restart(i) => format!("n{i} restarts from its disk"),
            Action::Propose(i) => {
                format!("a client sends put k=v{} to n{i}", self.used.proposals + 1)
            }
        }
    }
}
