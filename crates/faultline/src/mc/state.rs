//! One state of the model checker, its enabled actions, successors and canonical key.

use super::checkable::written_seq;
use super::checkable::Checkable;
use super::explore::McConfig;
use crate::check::ViolationKind;
use crate::kv::{Op, Response};
use crate::raft::message::{ClientRequest, Envelope, Reply};
use crate::raft::{put, Output, Role};
use crate::replica::WireMsg;
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
use std::collections::BTreeMap;
use std::sync::Arc;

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
    /// The leader proposes this voter set (a bitmask of node ids).
    Reconfigure(NodeId, u8),
    /// The leader starts handing leadership to this voter.
    Transfer(NodeId, NodeId),
    /// A client asks this node for the value of `k`.
    Read(NodeId),
    /// The leader starts adding this server, which first catches up as a learner.
    Add(NodeId, NodeId),
    /// This crashed server's disk damages the log entry at this index.
    Damage(NodeId, u64),
}

/// The client id of the model checker's reads (writes come from client 0).
const READER: u32 = 1;

/// How much of each bounded action has been used on the path to this state.
/// A `drops` bound meaning "any message may be lost".
pub const UNLIMITED: u8 = u8::MAX;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Used {
    pub proposals: u8,
    pub reconfigs: u8,
    pub transfers: u8,
    pub reads: u8,
    pub corruptions: u8,
    pub crashes: u8,
    pub drops: u8,
    pub dups: u8,
}

pub struct McState<R: Checkable> {
    /// Shared between a state and its successors until a step changes one: an action touches
    /// at most one node, so the others stay one copy across the whole frontier.
    pub nodes: Vec<Option<Arc<R>>>,
    pub down: Vec<Option<R::Disk>>,
    /// Messages in flight, deduplicated, in canonical order.
    pub net: Vec<Envelope<R::Msg>>,
    /// `net[i]` encoded under the identity renaming (the sort key), kept in step with `net`.
    net_keys: Vec<std::sync::Arc<[u8]>>,
    /// Which node led each term (Election Safety history).
    pub leaders: BTreeMap<Term, NodeId>,
    /// Digest of the entry applied at each index (State Machine Safety history).
    pub applied: BTreeMap<Index, u64>,
    /// The lowest term in which each index was applied (Leader Completeness history; kept only
    /// when the protocol checks it).
    pub applied_in: BTreeMap<Index, Term>,
    /// Reads not yet answered: (sequence number, newest write some node had applied when the
    /// read began). An answer older than that write breaks linearizability.
    pub reads: Vec<(u8, u8)>,
    pub used: Used,
    /// Reads are on, so heartbeat rounds on messages are part of the state.
    rounds: bool,
    /// State digest of every snapshot taken or installed, by index; kept only when snapshots
    /// are sent in parts and under Paxos (its leader-completeness check cannot see compacted
    /// slots), so other states hash as before.
    pub snapshots: BTreeMap<Index, u64>,
    parts: bool,
}

impl<R: Checkable> Clone for McState<R> {
    fn clone(&self) -> Self {
        McState {
            nodes: self.nodes.clone(),
            down: self.down.clone(),
            net: self.net.clone(),
            net_keys: self.net_keys.clone(),
            leaders: self.leaders.clone(),
            applied: self.applied.clone(),
            applied_in: self.applied_in.clone(),
            reads: self.reads.clone(),
            used: self.used,
            rounds: self.rounds,
            snapshots: self.snapshots.clone(),
            parts: self.parts,
        }
    }
}

fn identity(n: usize) -> Vec<NodeId> {
    (0..n as NodeId).collect()
}

fn enc<R: Checkable>(env: &Envelope<R::Msg>, perm: &[NodeId], rounds: bool) -> Vec<u8> {
    let mut v = Vec::with_capacity(64);
    R::encode_msg(env, perm, &mut v);
    if rounds {
        put(&mut v, R::msg_round(env));
    }
    v
}

/// Buffers reused by `McState::encode_into`, one set per thread.
#[derive(Default)]
struct Scratch {
    slots: Vec<Vec<u8>>,
    msg_bytes: Vec<u8>,
    msg_ranges: Vec<(usize, usize)>,
    out: Vec<u8>,
}

thread_local! {
    static SCRATCH: std::cell::RefCell<Scratch> = std::cell::RefCell::new(Scratch::default());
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

impl<R: Checkable> McState<R> {
    pub fn initial(cfg: &McConfig) -> McState<R> {
        let n = cfg.nodes as usize;
        let rc = cfg.raft();
        let voters: Vec<NodeId> = match cfg.voters {
            0 => identity(n),
            v => identity(v as usize),
        };
        let mut s = McState {
            nodes: (0..n)
                .map(|i| {
                    let id = i as NodeId;
                    let disk = R::fresh_disk(id, &voters);
                    Some(Arc::new(R::boot(id, &rc, disk, Rng::new(i as u64), 0)))
                })
                .collect(),
            down: (0..n).map(|_| None).collect(),
            net: Vec::new(),
            net_keys: Vec::new(),
            leaders: BTreeMap::new(),
            applied: BTreeMap::new(),
            applied_in: BTreeMap::new(),
            reads: Vec::new(),
            used: Used::default(),
            rounds: cfg.reads > 0,
            snapshots: BTreeMap::new(),
            parts: cfg.snapshot_parts > 1
                || cfg.protocol == crate::scenario::Protocol::Paxos
                || cfg.vr_snapshots,
        };
        for i in 0..n {
            s.step(i, |_| {});
        }
        s
    }

    /// The canonical encoding under one renaming of the nodes, written to `sc.out`. The buffers
    /// in `sc` keep their capacity between calls, so a search allocates almost nothing here.
    fn encode_into(&self, perm: &[NodeId], sc: &mut Scratch) {
        let n = self.nodes.len();
        sc.slots.resize_with(n, Vec::new);
        sc.slots.iter_mut().for_each(Vec::clear);
        for i in 0..n {
            let s = &mut sc.slots[perm[i] as usize];
            match (&self.nodes[i], &self.down[i]) {
                (Some(node), _) => {
                    s.push(1);
                    node.encode(perm, s);
                }
                (None, Some(d)) => {
                    s.push(0);
                    R::encode_disk(d, perm, s);
                }
                (None, None) => s.push(2),
            }
        }
        let out = &mut sc.out;
        out.clear();
        for s in &sc.slots[..n] {
            put(out, s.len() as u64);
            out.extend_from_slice(s);
        }
        // Messages, sorted by their encoding: all in one buffer, sorted as ranges of it.
        sc.msg_bytes.clear();
        sc.msg_ranges.clear();
        for m in &self.net {
            let from = sc.msg_bytes.len();
            R::encode_msg(m, perm, &mut sc.msg_bytes);
            if self.rounds {
                put(&mut sc.msg_bytes, R::msg_round(m));
            }
            sc.msg_ranges.push((from, sc.msg_bytes.len()));
        }
        let bytes = &sc.msg_bytes;
        sc.msg_ranges
            .sort_unstable_by(|a, b| bytes[a.0..a.1].cmp(&bytes[b.0..b.1]));
        put(out, sc.msg_ranges.len() as u64);
        for &(a, b) in &sc.msg_ranges {
            put(out, (b - a) as u64);
            out.extend_from_slice(&bytes[a..b]);
        }
        let mut leaders: Vec<(Term, NodeId)> = self
            .leaders
            .iter()
            .map(|(&t, &l)| (t, perm[l as usize]))
            .collect();
        leaders.sort_unstable();
        for (t, l) in leaders {
            put(out, t);
            out.push(l);
        }
        put(out, self.applied.len() as u64);
        for (i, d) in &self.applied {
            put(out, *i);
            put(out, *d);
        }
        // Empty unless the protocol checks Leader Completeness, so Raft states hash as before.
        for (i, t) in &self.applied_in {
            put(out, *i);
            put(out, *t);
        }
        out.extend_from_slice(&[
            self.used.proposals,
            self.used.crashes,
            self.used.drops,
            self.used.dups,
        ]);
        // Only once used, so states without membership changes hash as before.
        if self.used.reconfigs > 0 {
            out.push(self.used.reconfigs);
        }
        if self.used.transfers > 0 {
            out.push(0xFA);
            out.push(self.used.transfers);
        }
        if self.used.corruptions > 0 {
            out.push(0xF5);
            out.push(self.used.corruptions);
        }
        if !self.snapshots.is_empty() {
            out.push(0xF3);
            for (i, d) in &self.snapshots {
                put(out, *i);
                put(out, *d);
            }
        }
        if self.used.reads > 0 {
            out.push(0xF9);
            out.push(self.used.reads);
            out.push(self.reads.len() as u8);
            for &(seq, floor) in &self.reads {
                out.push(seq);
                out.push(floor);
            }
        }
    }

    /// Key used to deduplicate states: the smallest hash over every renaming of the nodes, so
    /// states that differ only by which node is called what count once.
    ///
    /// Only renamings that sort the nodes by a rename-independent signature are tried; ties are
    /// enumerated. Symmetric states sort the same way, so the minimum is still canonical, and
    /// most states have few ties.
    pub fn key(&self, perms: &[Vec<NodeId>]) -> u128 {
        if !R::SYMMETRIC {
            return SCRATCH.with_borrow_mut(|sc| {
                self.encode_into(&perms[0], sc);
                hash128(&sc.out)
            });
        }
        let sig: Vec<[u64; 7]> = (0..self.nodes.len())
            .map(|i| match (&self.nodes[i], &self.down[i]) {
                (Some(n), _) => n.signature(),
                (None, Some(d)) => R::disk_signature(d),
                (None, None) => [0; 7],
            })
            .collect();
        perms
            .iter()
            .filter(|p| {
                (0..p.len()).all(|i| (0..p.len()).all(|j| p[i] >= p[j] || sig[i] <= sig[j]))
            })
            .map(|p| {
                SCRATCH.with_borrow_mut(|sc| {
                    self.encode_into(p, sc);
                    hash128(&sc.out)
                })
            })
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
                    let leader = n.role() == Role::Leader;
                    let beat = !leader || cfg.max_round == 0 || n.round() < cfg.max_round;
                    if (leader && beat) || (!leader && n.term() % (1 << 32) < cfg.max_term) {
                        v.push(Action::Timeout(id));
                    }
                    if self.used.crashes < cfg.crashes {
                        v.push(Action::Crash(id));
                    }
                    if n.role() == Role::Leader && self.used.proposals < cfg.proposals {
                        v.push(Action::Propose(id));
                    }
                    if n.role() == Role::Leader
                        && cfg.learners
                        && self.used.reconfigs < cfg.reconfigs
                    {
                        for s in 0..self.nodes.len() as NodeId {
                            if !n.members().contains(&s) {
                                v.push(Action::Add(id, s));
                            }
                        }
                    } else if n.role() == Role::Leader && self.used.reconfigs < cfg.reconfigs {
                        let all = (1u16 << self.nodes.len()) - 1;
                        for mask in 1..=all {
                            v.push(Action::Reconfigure(id, mask as u8));
                        }
                    }
                    if (n.role() == Role::Leader || cfg.follower_reads)
                        && self.used.reads < cfg.reads
                    {
                        v.push(Action::Read(id));
                    }
                    if n.role() == Role::Leader && self.used.transfers < cfg.transfers {
                        for &t in n.members() {
                            if t != id {
                                v.push(Action::Transfer(id, t));
                            }
                        }
                    }
                }
                None => {
                    v.push(Action::Restart(id));
                    if self.used.corruptions < cfg.corruptions {
                        if let Some(d) = &self.down[i] {
                            for at in R::damageable(d) {
                                v.push(Action::Damage(id, at));
                            }
                        }
                    }
                }
            }
        }
        v
    }

    fn push_msg(&mut self, env: Envelope<R::Msg>) {
        let id = identity(self.nodes.len());
        let e = enc::<R>(&env, &id, self.rounds);
        match self.net_keys.binary_search_by(|k| (**k).cmp(&e[..])) {
            Ok(_) => {}
            Err(pos) => {
                self.net.insert(pos, env);
                self.net_keys.insert(pos, e.into());
            }
        }
    }

    fn take_msg(&mut self, m: usize) -> Envelope<R::Msg> {
        self.net_keys.remove(m);
        self.net.remove(m)
    }

    /// Run node `i` through `f`, route its outputs, and check both invariants.
    fn step(&mut self, i: usize, f: impl FnOnce(&mut R)) -> Option<(ViolationKind, String)> {
        let node = Arc::make_mut(self.nodes[i].as_mut()?);
        f(node);
        let outs = node.take_outbox();
        let (role, term) = (node.role(), node.term());
        let mut bad = None;
        for o in outs {
            match o {
                Output::Send(env) => self.push_msg(env),
                Output::Reply(r) if r.client == READER => {
                    let Some(k) = self.reads.iter().position(|&(seq, _)| seq as u64 == r.seq)
                    else {
                        continue;
                    };
                    let (seq, floor) = self.reads.remove(k);
                    if let Reply::Ok(Response::Value(v)) = &r.reply {
                        let got = written_seq(v.as_deref());
                        if got < floor as u64 && bad.is_none() {
                            bad = Some((
                                ViolationKind::Linearizability,
                                format!(
                                    "n{i} answered read {seq} with {}, but v{floor} was applied before the read began",
                                    v.as_deref().map_or("nothing".to_string(), |v| v.to_string())
                                ),
                            ));
                        }
                    }
                }
                Output::Reply(_) => {}
                Output::Snapshot { index, state } => {
                    if self.parts {
                        let d0 = *self.snapshots.entry(index).or_insert(state);
                        if d0 != state && bad.is_none() {
                            bad = Some((
                                ViolationKind::StateMachineSafety,
                                format!("n{i} holds a snapshot at index {index} whose state differs from another node's"),
                            ));
                        }
                    }
                }
                Output::Applied { index, digest, .. } => {
                    if R::CHECK_COMPLETENESS {
                        let t = self.applied_in.entry(index).or_insert(term);
                        *t = (*t).min(term);
                    }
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
        if role == Role::Leader && R::CHECK_COMPLETENESS && bad.is_none() {
            let node = self.nodes[i].as_deref()?;
            let lost = self.applied_in.iter().find(|&(&ix, &t)| {
                // A compacted index is checked by the snapshot invariant instead.
                t < term
                    && ix > node.snap_index()
                    && ix <= node.complete_to()
                    && node.entry_digest(ix) != self.applied.get(&ix).copied()
            });
            if let Some((ix, t)) = lost {
                bad = Some((
                    ViolationKind::LeaderCompleteness,
                    format!(
                        "n{i} leads {} {} without the entry at index {ix}, applied in {} {}",
                        R::TERM,
                        R::show_term(term),
                        R::TERM,
                        R::show_term(*t)
                    ),
                ));
            }
        }
        if role == Role::Leader {
            let l = *self.leaders.entry(term).or_insert(i as NodeId);
            if l != i as NodeId && bad.is_none() {
                bad = Some((
                    ViolationKind::ElectionSafety,
                    format!(
                        "n{l} and n{i} were both leader in {} {}",
                        R::TERM,
                        R::show_term(term)
                    ),
                ));
            }
        }
        bad
    }

    #[cfg(test)]
    pub fn compares_snapshots(&self) -> bool {
        self.parts
    }

    /// The successor after `a`, and the violation it reached, if any.
    pub fn apply(
        &self,
        a: Action,
        cfg: &McConfig,
    ) -> (McState<R>, Option<(ViolationKind, String)>) {
        let mut s = self.clone();
        let v = match a {
            Action::Deliver(m) => {
                let env = s.take_msg(m as usize);
                let to = env.to as usize;
                s.step(to, |n| n.handle_message(0, env))
            }
            Action::Drop(m) => {
                s.take_msg(m as usize);
                // `UNLIMITED` drops are not counted, so states that differ only in how many
                // messages were lost on the way count once.
                if cfg.drops != UNLIMITED {
                    s.used.drops += 1;
                }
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
                let n = Arc::try_unwrap(n).unwrap_or_else(|n| (*n).clone());
                s.down[i as usize] = Some(n.crash(cfg.disk, &mut Rng::new(0)));
                s.used.crashes += 1;
                None
            }
            Action::Damage(i, at) => {
                let d = s.down[i as usize]
                    .as_mut()
                    .expect("damage a down node's disk");
                R::damage(d, at);
                s.used.corruptions += 1;
                None
            }
            Action::Restart(i) => {
                let d = s.down[i as usize].take().expect("restart a down node");
                // The seed counts restarts, so a second recovery draws a fresh nonce.
                let rng = Rng::new(1_000 + s.used.crashes as u64);
                let node = R::boot(i, &cfg.raft(), d, rng, 0);
                s.nodes[i as usize] = Some(Arc::new(node));
                s.step(i as usize, |_| {})
            }
            Action::Reconfigure(i, mask) => {
                s.used.reconfigs += 1;
                let change = crate::raft::ConfigChange::Replace(mask as u64);
                s.step(i as usize, |n| {
                    let _ = n.propose_config(0, change);
                })
            }
            Action::Add(i, n) => {
                s.used.reconfigs += 1;
                s.step(i as usize, |x| {
                    let _ = x.propose_config(0, crate::raft::ConfigChange::Add(n));
                })
            }
            Action::Transfer(i, t) => {
                s.used.transfers += 1;
                s.step(i as usize, |n| {
                    let _ = n.transfer_leadership(0, t);
                })
            }
            Action::Read(i) => {
                s.used.reads += 1;
                let seq = s.used.reads;
                let floor = s
                    .nodes
                    .iter()
                    .flatten()
                    .map(|n| n.write_seen())
                    .max()
                    .unwrap_or(0);
                s.reads.push((seq, floor as u8));
                let req = ClientRequest {
                    client: READER,
                    seq: seq as u64,
                    op: Op::Get { key: "k".into() },
                };
                s.step(i as usize, |n| n.handle_client(0, req))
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

    /// Some configuration an up node knows has no majority up (or every node is down): no
    /// protocol can make progress, so the probe does not ask it to.
    fn short_of_majority(&self) -> bool {
        let up = |i: &NodeId| self.nodes.get(*i as usize).is_some_and(|x| x.is_some());
        self.nodes.iter().all(|x| x.is_none())
            || self.nodes.iter().flatten().any(|x| {
                x.quorum_sets()
                    .iter()
                    .any(|set| set.iter().filter(|i| up(i)).count() * 2 <= set.len())
            })
    }

    /// The progress probe: with the faults over, does the cluster apply something new? Runs a
    /// fixed fair schedule from this state: deliver every message in flight; with no leader, let
    /// the up nodes time out in turn; a new leader proposes once and then sends heartbeats.
    /// Returns why not, or `None` when something new was applied within `cfg.progress` steps or
    /// a majority is down (no protocol can progress then).
    pub fn stuck(&self, cfg: &McConfig) -> Option<String> {
        let n = self.nodes.len();
        if self.short_of_majority() {
            return None;
        }
        let before = self.applied.len();
        let mut s = self.clone();
        let mut proposed: Option<(NodeId, Term)> = None;
        let mut turn = 0usize;
        let mut campaigned: Option<(usize, Term)> = None;
        let mut idle = 0u32;
        let (mut leaders, mut elections) = (0u32, 0u32);
        for _ in 0..cfg.progress {
            if s.applied.len() > before {
                return None;
            }
            let a = if !s.net.is_empty() {
                Action::Deliver(0)
            } else {
                let leader = (0..n)
                    .filter_map(|i| {
                        s.nodes[i]
                            .as_ref()
                            .filter(|x| x.role() == Role::Leader)
                            .map(|x| (x.term(), i as NodeId))
                    })
                    .max();
                match leader {
                    Some((t, l)) if proposed != Some((l, t)) => {
                        proposed = Some((l, t));
                        leaders += 1;
                        Action::Propose(l)
                    }
                    // Heartbeats, and every third idle step a timeout elsewhere: a node stuck
                    // in a view change or behind a stale leader must get its turn too.
                    Some((_, l)) => {
                        idle += 1;
                        let others: Vec<usize> = (0..n)
                            .filter(|&j| j != l as usize && s.nodes[j].is_some())
                            .collect();
                        if idle.is_multiple_of(3) && !others.is_empty() {
                            let j = others[(idle / 3) as usize % others.len()];
                            Action::Timeout(j as NodeId)
                        } else {
                            Action::Timeout(l)
                        }
                    }
                    None => {
                        // One candidate at a time, like randomized timeouts would give: it keeps
                        // timing out until it campaigns in a term above every other node's, so
                        // nobody has voted in it yet. Once such a campaign has played out with no
                        // leader, the turn passes on.
                        let mut i = turn % n;
                        let done = s.nodes[i]
                            .as_ref()
                            .is_some_and(|x| campaigned == Some((i, x.term())));
                        if s.nodes[i].is_none() || done {
                            turn += 1;
                            while s.nodes[turn % n].is_none() {
                                turn += 1;
                            }
                            i = turn % n;
                        }
                        elections += 1;
                        Action::Timeout(i as NodeId)
                    }
                }
            };
            let before_term = match a {
                Action::Timeout(i) => s.nodes[i as usize].as_ref().map_or(0, |x| x.term()),
                _ => 0,
            };
            s = s.apply(a, cfg).0;
            if let Action::Timeout(i) = a {
                let i = i as usize;
                let t = s.nodes[i].as_ref().map_or(0, |x| x.term());
                let top_other = (0..n)
                    .filter(|&j| j != i)
                    .filter_map(|j| s.nodes[j].as_ref().map(|x| x.term()))
                    .max()
                    .unwrap_or(0);
                // A node that cannot campaign (removed from the configuration) also passes
                // the turn on.
                campaigned = (t > top_other || t == before_term).then_some((i, t));
            }
        }
        // A configuration that arrived during the probe (a message already in flight) may have
        // no majority up either; that is outside the model too.
        if s.short_of_majority() {
            return None;
        }
        let down: Vec<String> = (0..n)
            .filter(|&i| self.nodes[i].is_none())
            .map(|i| format!("n{i}"))
            .collect();
        Some(format!(
            "With the faults over{}, {} steps of fair scheduling ({elections} timeouts without a leader, {leaders} leaders proposing) applied nothing new",
            if down.is_empty() {
                String::new()
            } else {
                format!(" and {} down", down.join(", "))
            },
            cfg.progress
        ))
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
                Some(n) => n.describe_timeout(i),
                None => format!("n{i} times out"),
            },
            Action::Crash(i) => format!("n{i} loses power"),
            Action::Damage(i, at) => {
                format!("n{i}'s disk damages log entry {at}, which fails its checksum")
            }
            Action::Restart(i) => R::describe_restart(i),
            Action::Propose(i) => {
                format!("a client sends put k=v{} to n{i}", self.used.proposals + 1)
            }
            Action::Reconfigure(i, mask) => {
                let set: Vec<String> = crate::raft::ConfigChange::members(mask as u64)
                    .iter()
                    .map(|m| format!("n{m}"))
                    .collect();
                format!("n{i} proposes the voter set {{{}}}", set.join(","))
            }
            Action::Transfer(i, t) => format!("n{i} starts handing leadership to n{t}"),
            Action::Read(i) => format!("a client sends get k to n{i}"),
            Action::Add(i, n) => format!("n{i} starts adding n{n}, which catches up as a learner"),
        }
    }
}
