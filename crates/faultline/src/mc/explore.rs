//! Breadth-first exploration with parent pointers, so the first violation found comes with a
//! shortest trace.
//!
//! Memory: a state costs about 2 KB in full but only its 128-bit hash and a parent entry once
//! visited. So only levels up to `FULL_LEVEL` states are held in full. The states of a wider level
//! are rebuilt when they are expanded, by replaying the recorded actions from the last full level;
//! ids within a level follow their parents' order, so a per-level memo of the last rebuilt state
//! makes that about one extra `apply` per state. At 3.1 million states this cut peak memory from
//! 3.3 GB to 0.17 GB at the same speed.

use super::checkable::Checkable;
use super::state::{permutations, Action, McState};
use crate::bugs::BugSet;
use crate::check::ViolationKind;
use crate::config::RaftConfig;
use crate::raft::storage::DiskMode;
use crate::raft::Node;
use crate::scenario::Protocol;
use crate::vr::VrReplica;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// The bound. Every state reachable within it is explored unless `max_states` is hit, in which
/// case the report says the search was not complete.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct McConfig {
    pub nodes: u8,
    /// Nodes do not campaign past this term.
    pub max_term: u64,
    pub proposals: u8,
    pub crashes: u8,
    pub drops: u8,
    pub duplicates: u8,
    /// What a crash keeps.
    pub disk: DiskMode,
    pub snapshot_threshold: u64,
    /// States with more messages in flight than this are not explored.
    pub max_msgs: usize,
    pub max_states: u64,
    /// Stop after this many actions (0: no limit).
    pub max_depth: u32,
    pub bugs: BugSet,
    /// Nodes run a PreVote round before each election.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub prevote: bool,
    #[serde(skip_serializing_if = "Protocol::is_raft")]
    pub protocol: Protocol,
    /// The first `voters` nodes start as the configuration; the rest are spares (0: all).
    #[serde(skip_serializing_if = "is_zero")]
    pub voters: u8,
    /// Membership changes a leader may propose: any new voter set.
    #[serde(skip_serializing_if = "is_zero")]
    pub reconfigs: u8,
    /// Membership changes go through joint consensus.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub joint: bool,
    /// Progress probe (0: off): from every new state, stop the faults and run a fixed fair
    /// schedule for at most this many steps; if nothing new is applied, that is a liveness
    /// violation. Nodes that are down stay down, as long as a majority is up. Not combined with
    /// `reconfigs`: a removed server that keeps campaigning can hold up a fixed schedule, which
    /// is a known Raft hazard rather than a bug, and the probe cannot tell the two apart.
    #[serde(skip_serializing_if = "is_zero_u16")]
    pub progress: u16,
}

fn is_zero_u16(v: &u16) -> bool {
    *v == 0
}

fn is_zero(v: &u8) -> bool {
    *v == 0
}

impl Default for McConfig {
    fn default() -> Self {
        McConfig {
            nodes: 3,
            max_term: 3,
            proposals: 2,
            crashes: 1,
            drops: 2,
            duplicates: 1,
            disk: DiskMode::LoseUnsynced,
            snapshot_threshold: 2,
            max_msgs: 6,
            max_states: 2_000_000,
            max_depth: 0,
            bugs: BugSet::NONE,
            prevote: false,
            protocol: Protocol::Raft,
            voters: 0,
            reconfigs: 0,
            joint: false,
            progress: 0,
        }
    }
}

impl McConfig {
    pub fn raft(&self) -> RaftConfig {
        RaftConfig {
            timeless: true,
            snapshot_threshold: self.snapshot_threshold,
            bugs: self.bugs,
            prevote: self.prevote,
            joint: self.joint,
            ..RaftConfig::default()
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct McViolation {
    pub kind: ViolationKind,
    pub detail: String,
    /// The shortest path to the violation, one action per line.
    pub trace: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct McReport {
    /// Distinct states after symmetry reduction.
    pub states: u64,
    pub transitions: u64,
    /// States not explored because they had more than `max_msgs` messages in flight.
    pub pruned: u64,
    /// Length of the longest shortest path explored.
    pub depth: u32,
    /// Every state within the bound was explored.
    pub complete: bool,
    /// The most states held in full at once (the widest pair of adjacent levels).
    pub widest: u64,
    pub violation: Option<McViolation>,
}

fn trace<R: Checkable>(
    cfg: &McConfig,
    parents: &[(u32, Option<Action>)],
    mut id: u32,
    last: Action,
) -> Vec<String> {
    let mut path = vec![last];
    while let (p, Some(a)) = parents[id as usize] {
        path.push(a);
        id = p;
    }
    path.reverse();
    let mut s = McState::<R>::initial(cfg);
    let mut out = Vec::new();
    for a in path {
        out.push(s.describe(a));
        s = s.apply(a, cfg).0;
    }
    out
}

/// Explore every state within the bound, for the protocol `cfg` names.
pub fn check(cfg: &McConfig) -> McReport {
    match cfg.protocol {
        Protocol::Raft => check_with::<Node>(cfg),
        Protocol::Vr => check_with::<VrReplica>(cfg),
    }
}

/// A level wider than this is not kept in full: its states are rebuilt from the last full level
/// by replaying the actions recorded in the parent table, which costs time but no memory.
pub const FULL_LEVEL: usize = 20_000;

/// The states the search can expand: the last level held in full, plus a memo per later level of
/// the last state rebuilt there. A state id names one state, so a memo hit is always valid.
struct Frontier<R: Checkable> {
    base_start: u32,
    base: Vec<McState<R>>,
    memo: Vec<Option<(u32, McState<R>)>>,
}

impl<R: Checkable> Frontier<R> {
    fn get(&mut self, id: u32, parents: &[(u32, Option<Action>)], cfg: &McConfig) -> &McState<R> {
        let n = self.memo.len();
        if n == 0 {
            return &self.base[(id - self.base_start) as usize];
        }
        let mut want = vec![0u32; n];
        let mut i = id;
        for j in (0..n).rev() {
            want[j] = i;
            i = parents[i as usize].0;
        }
        let base_idx = (i - self.base_start) as usize;
        for j in 0..n {
            if matches!(&self.memo[j], Some((k, _)) if *k == want[j]) {
                continue;
            }
            let a = parents[want[j] as usize]
                .1
                .expect("a rebuilt state has a parent");
            let (before, after) = self.memo.split_at_mut(j);
            let parent = match j {
                0 => &self.base[base_idx],
                _ => &before[j - 1].as_ref().expect("filled above").1,
            };
            after[0] = Some((want[j], parent.apply(a, cfg).0));
        }
        &self.memo[n - 1].as_ref().expect("filled above").1
    }
}

fn check_with<R: Checkable>(cfg: &McConfig) -> McReport {
    assert!(
        cfg.progress == 0 || cfg.reconfigs == 0,
        "the progress probe does not support membership changes"
    );
    let perms = if R::SYMMETRIC {
        permutations(cfg.nodes as usize)
    } else {
        vec![(0..cfg.nodes).collect()]
    };
    let init = McState::<R>::initial(cfg);
    let mut visited: HashSet<u128> = HashSet::new();
    visited.insert(init.key(&perms));
    let mut parents: Vec<(u32, Option<Action>)> = vec![(u32::MAX, None)];
    let mut fr = Frontier {
        base_start: 0,
        base: vec![init],
        memo: Vec::new(),
    };
    let (mut lo, mut hi) = (0u32, 1u32);
    let mut rep = McReport {
        states: 1,
        transitions: 0,
        pruned: 0,
        depth: 0,
        complete: true,
        widest: 1,
        violation: None,
    };
    while lo < hi {
        if cfg.max_depth > 0 && rep.depth >= cfg.max_depth {
            rep.complete = false;
            break;
        }
        let mut next: Option<Vec<McState<R>>> = Some(Vec::new());
        let held = fr.base.len();
        for id in lo..hi {
            let s = fr.get(id, &parents, cfg);
            for a in s.actions(cfg) {
                rep.transitions += 1;
                let (t, v) = s.apply(a, cfg);
                if let Some((kind, detail)) = v {
                    rep.violation = Some(McViolation {
                        kind,
                        detail,
                        trace: trace::<R>(cfg, &parents, id, a),
                    });
                    rep.depth += 1;
                    rep.states = visited.len() as u64;
                    return rep;
                }
                if t.net.len() > cfg.max_msgs {
                    rep.pruned += 1;
                    continue;
                }
                if visited.insert(t.key(&perms)) {
                    if cfg.progress > 0 {
                        if let Some(detail) = t.stuck(cfg) {
                            rep.violation = Some(McViolation {
                                kind: ViolationKind::Liveness,
                                detail,
                                trace: trace::<R>(cfg, &parents, id, a),
                            });
                            rep.depth += 1;
                            rep.states = visited.len() as u64;
                            return rep;
                        }
                    }
                    if visited.len() as u64 > cfg.max_states {
                        rep.complete = false;
                        rep.states = visited.len() as u64;
                        return rep;
                    }
                    parents.push((id, Some(a)));
                    if let Some(n) = &mut next {
                        if n.len() < FULL_LEVEL {
                            n.push(t);
                            rep.widest = rep.widest.max((held + n.len()) as u64);
                        } else {
                            next = None;
                        }
                    }
                }
            }
        }
        if parents.len() as u32 > hi {
            rep.depth += 1;
        }
        match next {
            Some(n) => {
                fr.base = n;
                fr.base_start = hi;
                fr.memo.clear();
            }
            None => fr.memo.push(None),
        }
        lo = hi;
        hi = parents.len() as u32;
    }
    rep.states = visited.len() as u64;
    rep
}
