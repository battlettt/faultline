//! Breadth-first exploration with parent pointers, so the first violation found comes with a
//! shortest trace.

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

fn check_with<R: Checkable>(cfg: &McConfig) -> McReport {
    let perms = if R::SYMMETRIC {
        permutations(cfg.nodes as usize)
    } else {
        vec![(0..cfg.nodes).collect()]
    };
    let init = McState::<R>::initial(cfg);
    let mut visited: HashSet<u128> = HashSet::new();
    visited.insert(init.key(&perms));
    let mut parents: Vec<(u32, Option<Action>)> = vec![(u32::MAX, None)];
    let mut frontier: Vec<(u32, McState<R>)> = vec![(0, init)];
    let mut rep = McReport {
        states: 1,
        transitions: 0,
        pruned: 0,
        depth: 0,
        complete: true,
        violation: None,
    };
    while !frontier.is_empty() {
        if cfg.max_depth > 0 && rep.depth >= cfg.max_depth {
            rep.complete = false;
            break;
        }
        let mut next = Vec::new();
        for (id, s) in &frontier {
            for a in s.actions(cfg) {
                rep.transitions += 1;
                let (t, v) = s.apply(a, cfg);
                if let Some((kind, detail)) = v {
                    rep.violation = Some(McViolation {
                        kind,
                        detail,
                        trace: trace::<R>(cfg, &parents, *id, a),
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
                    if visited.len() as u64 > cfg.max_states {
                        rep.complete = false;
                        rep.states = visited.len() as u64;
                        return rep;
                    }
                    parents.push((*id, Some(a)));
                    next.push(((parents.len() - 1) as u32, t));
                }
            }
        }
        if !next.is_empty() {
            rep.depth += 1;
        }
        frontier = next;
    }
    rep.states = visited.len() as u64;
    rep
}
