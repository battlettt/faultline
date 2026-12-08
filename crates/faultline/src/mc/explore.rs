//! Breadth-first exploration with parent pointers, so the first violation found comes with a
//! shortest trace.
//!
//! Memory: a state costs about 2 KB in full but only its 128-bit hash and a parent entry once
//! visited. So only levels up to `FULL_LEVEL` states are held in full. The states of a wider level
//! are rebuilt when they are expanded, by replaying the recorded actions from the last full level;
//! ids within a level follow their parents' order, so a per-level memo of the last rebuilt state
//! makes that about one extra `apply` per state. At 3.1 million states this cut peak memory from
//! 3.3 GB to 0.17 GB at the same speed.
//!
//! Threads: a level is expanded in batches. Workers take contiguous runs of a batch's ids and
//! compute each successor and its canonical key (dropping keys visited before the batch); one
//! thread then merges their results in id order, and the progress probe runs on the new states
//! in parallel. The merge applies the same stop rules in the same order as one thread would, so
//! the report and the trace do not depend on the worker count. The browser build has no threads
//! and runs the same code on one.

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
    /// Leadership transfers a leader may start (to any other voter).
    #[serde(skip_serializing_if = "is_zero")]
    pub transfers: u8,
    /// Reads a client may send to a leader; each answer must include every write some node had
    /// applied when the read began.
    #[serde(skip_serializing_if = "is_zero")]
    pub reads: u8,
    /// Synced log entries a crashed server's disk may damage (one per fault; Raft only).
    #[serde(skip_serializing_if = "is_zero")]
    pub corruptions: u8,
    /// Snapshots go in this many parts (0 or 1: one message).
    pub snapshot_parts: u8,
    /// VR only: compact applied ops into snapshots.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub vr_snapshots: bool,
    /// Followers answer reads too, and the model checker sends reads to any up node.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub follower_reads: bool,
    /// Membership changes add one spare at a time through a learner catch-up (uses `reconfigs`).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub learners: bool,
    /// With reads, a leader sends heartbeats only while its round counter is below this
    /// (0: no limit). Rounds are part of the state once reads are on, so without a limit a
    /// search never ends.
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub max_round: u64,
    /// Membership changes go through joint consensus.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub joint: bool,
    /// Progress probe (0: off): from every new state, stop the faults and run a fixed fair
    /// schedule for at most this many steps; if nothing new is applied, that is a liveness
    /// violation. Nodes that are down stay down, as long as every configuration a node knows
    /// keeps a majority up.
    #[serde(skip_serializing_if = "is_zero_u16")]
    pub progress: u16,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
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
            transfers: 0,
            reads: 0,
            corruptions: 0,
            snapshot_parts: 0,
            vr_snapshots: false,
            follower_reads: false,
            learners: false,
            max_round: 0,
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
            follower_reads: self.follower_reads,
            encode_reads: self.reads > 0,
            learners: self.learners,
            snapshot_parts: self.snapshot_parts,
            vr_snapshots: self.vr_snapshots,
            paxos_alpha: (self.protocol == Protocol::Paxos && self.joint) as u64,
            paxos_owners: self.nodes,
            vr_nodes: if self.protocol == Protocol::Vr && self.joint {
                self.nodes
            } else {
                0
            },
            vr_voters: match (self.protocol == Protocol::Vr && self.joint, self.voters) {
                (false, _) => 0,
                (true, 0) => self.nodes,
                (true, v) => v,
            },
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

/// Explore every state within the bound, for the protocol `cfg` names, on every core.
pub fn check(cfg: &McConfig) -> McReport {
    check_threads(cfg, default_threads())
}

/// The worker count `check` uses: the machine's cores, or 1 where threads are unavailable
/// (the browser build).
pub fn default_threads() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// `check` with `threads` workers. The result does not depend on the count: workers expand
/// contiguous runs of a level, and one thread merges their successors in id order, so states,
/// transitions, counts at a stop and the trace match a single-threaded search exactly.
pub fn check_threads(cfg: &McConfig, threads: usize) -> McReport {
    match cfg.protocol {
        Protocol::Raft => check_with::<Node>(cfg, threads.max(1)),
        Protocol::Vr => check_with::<VrReplica>(cfg, threads.max(1)),
        Protocol::Paxos => check_with::<crate::paxos::PaxosReplica>(cfg, threads.max(1)),
    }
}

/// A level wider than this is not kept in full: its states are rebuilt from the last full level
/// by replaying the actions recorded in the parent table, which costs time but no memory.
pub const FULL_LEVEL: usize = 20_000;

/// Parent states one worker expands per batch. A batch holds its successors in full until they
/// are merged, so this bounds memory: about 512 x 15 successors x 2 KB per worker.
const BATCH_PER_WORKER: u32 = 512;

/// One worker's memo: per level past the last full one, the last state rebuilt there. A state
/// id names one state, so a memo hit is always valid.
type Memo<R> = Vec<Option<(u32, McState<R>)>>;

/// The state with id `id`: from the last full level (`base`, whose first id is `base_start`),
/// or rebuilt from it by replaying the actions in the parent table, reusing `memo`.
fn rebuild<'a, R: Checkable>(
    id: u32,
    base_start: u32,
    base: &'a [McState<R>],
    memo: &'a mut Memo<R>,
    parents: &[(u32, Option<Action>)],
    cfg: &McConfig,
) -> &'a McState<R> {
    let n = memo.len();
    if n == 0 {
        return &base[(id - base_start) as usize];
    }
    let mut want = vec![0u32; n];
    let mut i = id;
    for j in (0..n).rev() {
        want[j] = i;
        i = parents[i as usize].0;
    }
    let base_idx = (i - base_start) as usize;
    for j in 0..n {
        if matches!(&memo[j], Some((k, _)) if *k == want[j]) {
            continue;
        }
        let a = parents[want[j] as usize]
            .1
            .expect("a rebuilt state has a parent");
        let (before, after) = memo.split_at_mut(j);
        let parent = match j {
            0 => &base[base_idx],
            _ => &before[j - 1].as_ref().expect("filled above").1,
        };
        after[0] = Some((want[j], parent.apply(a, cfg).0));
    }
    &memo[n - 1].as_ref().expect("filled above").1
}

/// A state first met in a batch: its parent, the action, the state, and the transition and
/// pruned counts a single thread would have reported had it stopped there.
type Fresh<R> = (u32, Action, McState<R>, (u64, u64));

/// What stopped a merge: the state and action, and the safety violation (`None`: state limit).
type Stop = (u32, Action, Option<(ViolationKind, String)>);

/// What one action from one state led to.
// Successors are built and consumed in place; boxing the state would cost an allocation each.
#[allow(clippy::large_enum_variant)]
enum Outcome<R: Checkable> {
    /// A safety invariant broke.
    Violation(ViolationKind, String),
    /// Too many messages in flight.
    Pruned,
    /// A state visited before this batch began.
    Seen,
    /// A state within the bound, with its canonical key.
    State(u128, McState<R>),
}

/// What every worker reads during a batch; none of it changes until the batch is merged.
struct Shared<'a, R: Checkable> {
    cfg: &'a McConfig,
    perms: &'a [Vec<crate::NodeId>],
    /// The last level held in full, and the id of its first state.
    base: &'a [McState<R>],
    base_start: u32,
    parents: &'a [(u32, Option<Action>)],
    visited: &'a HashSet<u128>,
}

/// Expand the states `ids` in order. Stops after the first violation: a search in id order
/// never looks past it.
fn expand<R: Checkable>(
    sh: &Shared<R>,
    ids: std::ops::Range<u32>,
    memo: &mut Memo<R>,
) -> Vec<(u32, Action, Outcome<R>)> {
    let cfg = sh.cfg;
    let mut out = Vec::new();
    for id in ids {
        let s = rebuild(id, sh.base_start, sh.base, memo, sh.parents, cfg);
        for a in s.actions(cfg) {
            let (t, v) = s.apply(a, cfg);
            let o = match v {
                Some((kind, detail)) => Outcome::Violation(kind, detail),
                None if t.net.len() > cfg.max_msgs => Outcome::Pruned,
                None => match t.key(sh.perms) {
                    k if sh.visited.contains(&k) => Outcome::Seen,
                    k => Outcome::State(k, t),
                },
            };
            let stop = matches!(o, Outcome::Violation(..));
            out.push((id, a, o));
            if stop {
                return out;
            }
        }
    }
    out
}

/// Run `f` over `items` on up to `threads` scoped threads, keeping the order of the results.
fn par_map<T: Send, U: Send>(items: Vec<T>, threads: usize, f: impl Fn(T) -> U + Sync) -> Vec<U> {
    if threads <= 1 || items.len() <= 1 {
        return items.into_iter().map(f).collect();
    }
    let f = &f;
    std::thread::scope(|sc| {
        let handles: Vec<_> = items
            .into_iter()
            .map(|it| sc.spawn(move || f(it)))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("a worker panicked"))
            .collect()
    })
}

fn check_with<R: Checkable>(cfg: &McConfig, threads: usize) -> McReport {
    let perms = if R::SYMMETRIC {
        permutations(cfg.nodes as usize)
    } else {
        vec![(0..cfg.nodes).collect()]
    };
    let init = McState::<R>::initial(cfg);
    let mut visited: HashSet<u128> = HashSet::new();
    visited.insert(init.key(&perms));
    let mut parents: Vec<(u32, Option<Action>)> = vec![(u32::MAX, None)];
    let mut base_start = 0u32;
    let mut base: Vec<McState<R>> = vec![init];
    let mut memos: Vec<Memo<R>> = (0..threads).map(|_| Vec::new()).collect();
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
        let held = base.len();
        let mut start = lo;
        while start < hi {
            let end = hi.min(start + BATCH_PER_WORKER * threads as u32);
            let per = (end - start).div_ceil(threads as u32);
            // Expand the batch: worker w takes the w-th contiguous run of ids.
            let jobs: Vec<_> = memos
                .iter_mut()
                .enumerate()
                .map(|(w, m)| (start + per * w as u32, m))
                .filter(|(from, _)| *from < end)
                .map(|(from, m)| (from..end.min(from + per), m))
                .collect();
            let sh = Shared {
                cfg,
                perms: &perms,
                base: &base,
                base_start,
                parents: &parents,
                visited: &visited,
            };
            let found = par_map(jobs, threads, |(ids, m)| expand(&sh, ids, m));
            // Merge in id order, as a single thread would have met them.
            let mut fresh: Vec<Fresh<R>> = Vec::new();
            let mut stop: Option<Stop> = None;
            'merge: for (id, a, o) in found.into_iter().flatten() {
                rep.transitions += 1;
                match o {
                    Outcome::Violation(kind, detail) => {
                        stop = Some((id, a, Some((kind, detail))));
                        break 'merge;
                    }
                    Outcome::Pruned => rep.pruned += 1,
                    Outcome::Seen => {}
                    Outcome::State(k, t) => {
                        if visited.insert(k) {
                            fresh.push((id, a, t, (rep.transitions, rep.pruned)));
                            if visited.len() as u64 > cfg.max_states {
                                stop = Some((id, a, None));
                                break 'merge;
                            }
                        }
                    }
                }
            }
            // The probe, on each new state in parallel; the first stuck one in order wins, and
            // it came before whatever stopped the merge.
            let mut stuck_at = None;
            if cfg.progress > 0 {
                let chunk = fresh.len().div_ceil(threads).max(1);
                let parts: Vec<&[_]> = fresh.chunks(chunk).collect();
                let stuck = par_map(parts, threads, |p| {
                    p.iter()
                        .enumerate()
                        .find_map(|(i, (_, _, t, _))| t.stuck(cfg).map(|d| (i, d)))
                });
                stuck_at = stuck
                    .into_iter()
                    .enumerate()
                    .find_map(|(c, r)| r.map(|(i, d)| (c * chunk + i, d)));
            }
            // A single thread records a state, then probes it, then checks the limit, and only
            // then adds it to the level: so a stop leaves out the state that caused it.
            let keep = match (&stuck_at, &stop) {
                (Some((j, _)), _) => *j,
                (None, Some((_, _, None))) => fresh.len() - 1,
                _ => fresh.len(),
            };
            let total = visited.len() - fresh.len();
            let mut tail = fresh.into_iter();
            for (id, a, t, _) in tail.by_ref().take(keep) {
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
            if let Some((j, detail)) = stuck_at {
                let (id, a, _, (tr, pr)) = tail.next().expect("the stuck state");
                rep.violation = Some(McViolation {
                    kind: ViolationKind::Liveness,
                    detail,
                    trace: trace::<R>(cfg, &parents, id, a),
                });
                rep.transitions = tr;
                rep.pruned = pr;
                rep.depth += 1;
                rep.states = (total + j + 1) as u64;
                return rep;
            }
            match stop {
                Some((id, a, Some((kind, detail)))) => {
                    rep.violation = Some(McViolation {
                        kind,
                        detail,
                        trace: trace::<R>(cfg, &parents, id, a),
                    });
                    rep.depth += 1;
                    rep.states = visited.len() as u64;
                    return rep;
                }
                Some((_, _, None)) => {
                    rep.complete = false;
                    rep.states = visited.len() as u64;
                    return rep;
                }
                None => {}
            }
            start = end;
        }
        if parents.len() as u32 > hi {
            rep.depth += 1;
        }
        match next {
            Some(n) => {
                base = n;
                base_start = hi;
                memos.iter_mut().for_each(Vec::clear);
            }
            None => memos.iter_mut().for_each(|m| m.push(None)),
        }
        lo = hi;
        hi = parents.len() as u32;
    }
    rep.states = visited.len() as u64;
    rep
}
