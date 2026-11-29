//! An Elle-style isolation checker for list-append transactions.
//!
//! Every append writes a value unique to the run, and every read returns a whole list, so a read
//! reveals the order of every append before it. Per key, the longest list read is the version
//! order and every other read must be a prefix of it. From those orders the checker builds a
//! dependency graph between transactions:
//!
//! - `ww`: T1 appended the value just before T2's in a key's version order.
//! - `wr`: T2 read a list whose last element T1 appended.
//! - `rw`: T1 read a list, and T2 appended the next element after it (an anti-dependency).
//!
//! A serializable history has no cycle in this graph. Cycles are classified the way Adya does:
//! only `ww` edges is G0 (dirty write), `ww` and `wr` is G1c (circular information flow),
//! exactly one `rw` is G-single (read skew), more is G2. Without cycles it also reports G1a
//! (a read of a write from a transaction known to have failed), G1b (a read of a transaction's
//! intermediate append), lost updates (two committed transactions read the same version of a
//! key and both append to it) and incompatible orders (two reads that are not prefixes of each
//! other).
//!
//! Strict serializability adds real-time order: `rt` from T1 to T2 when T1 returned before T2
//! was called. Only when the graph without `rt` edges is acyclic does the checker add them; a
//! cycle then needs real time and is reported as the `-realtime` form of its kind (an `rt` edge
//! counts as a dependency, like `wr`). So a history that is not even serializable is reported as
//! such, and a serializable one that contradicts real time is reported apart.
//!
//! Transactions with unknown outcomes count as committed when one of their values is read, and
//! contribute no reads of their own. A value read from one of them is therefore never G1a.

use super::history::{HTxn, History};
use crate::kv::Mop;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnomalyKind {
    G0,
    G1a,
    G1b,
    G1c,
    GSingle,
    G2,
    G0Realtime,
    G1cRealtime,
    GSingleRealtime,
    G2Realtime,
    IncompatibleOrder,
    LostUpdate,
}

impl AnomalyKind {
    pub fn name(self) -> &'static str {
        match self {
            AnomalyKind::G0 => "G0",
            AnomalyKind::G1a => "G1a",
            AnomalyKind::G1b => "G1b",
            AnomalyKind::G1c => "G1c",
            AnomalyKind::GSingle => "G-single",
            AnomalyKind::G2 => "G2",
            AnomalyKind::G0Realtime => "G0-realtime",
            AnomalyKind::G1cRealtime => "G1c-realtime",
            AnomalyKind::GSingleRealtime => "G-single-realtime",
            AnomalyKind::G2Realtime => "G2-realtime",
            AnomalyKind::IncompatibleOrder => "incompatible order",
            AnomalyKind::LostUpdate => "lost update",
        }
    }

    /// Needs real-time order: serializable, but not strictly serializable.
    pub fn realtime(self) -> bool {
        matches!(
            self,
            AnomalyKind::G0Realtime
                | AnomalyKind::G1cRealtime
                | AnomalyKind::GSingleRealtime
                | AnomalyKind::G2Realtime
        )
    }

    fn with_realtime(self) -> AnomalyKind {
        match self {
            AnomalyKind::G0 => AnomalyKind::G0Realtime,
            AnomalyKind::G1c => AnomalyKind::G1cRealtime,
            AnomalyKind::GSingle => AnomalyKind::GSingleRealtime,
            AnomalyKind::G2 => AnomalyKind::G2Realtime,
            k => k,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EdgeKind {
    WW,
    WR,
    RW,
    /// Real time: the first returned before the second was called.
    RT,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Anomaly {
    pub kind: AnomalyKind,
    /// For cycles: each transaction and the edge from it to the next (the last wraps around).
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub cycle: Vec<(u32, EdgeKind)>,
    pub detail: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElleReport {
    /// At most one example per kind, most severe first.
    pub anomalies: Vec<Anomaly>,
    /// How many of each kind were found.
    pub counts: BTreeMap<AnomalyKind, u32>,
    pub txns: usize,
    pub edges: usize,
}

impl ElleReport {
    pub fn ok(&self) -> bool {
        self.anomalies.is_empty()
    }
}

/// A list, cut to its last few elements when long.
pub(crate) fn show(l: &[u32]) -> String {
    let tail: Vec<String> = l.iter().rev().take(4).rev().map(u32::to_string).collect();
    if l.len() > 4 {
        format!("[{} earlier, {}]", l.len() - 4, tail.join(", "))
    } else {
        format!("[{}]", tail.join(", "))
    }
}

/// Where a value came from: the writing transaction, and whether it was that transaction's last
/// append to the key.
#[derive(Clone, Copy)]
struct Origin {
    txn: u32,
    final_append: bool,
}

/// Each transaction's reads paired with their results.
fn reads(t: &HTxn) -> Vec<(&str, &[u32])> {
    let Some(res) = &t.results else {
        return Vec::new();
    };
    t.mops
        .iter()
        .filter(|m| m.is_read())
        .zip(res)
        .map(|(m, r)| (m.key(), r.as_slice()))
        .collect()
}

fn committed(t: &HTxn) -> bool {
    t.ret.is_some() && t.results.is_some()
}

pub fn check(h: &History) -> ElleReport {
    let txns = &h.txns;
    let mut rep = ElleReport {
        txns: txns.len(),
        ..ElleReport::default()
    };
    let mut found: Vec<Anomaly> = Vec::new();
    let mut counts: BTreeMap<AnomalyKind, u32> = BTreeMap::new();
    let mut note = |a: Anomaly, found: &mut Vec<Anomaly>| {
        let c = counts.entry(a.kind).or_insert(0);
        *c += 1;
        if *c == 1 {
            found.push(a);
        }
    };

    // Who wrote each (key, value).
    let mut origin: HashMap<(&str, u32), Origin> = HashMap::new();
    for t in txns {
        let mut last: HashMap<&str, u32> = HashMap::new();
        for m in &t.mops {
            if let Mop::Append { key, value } = m {
                last.insert(key, *value);
            }
        }
        for m in &t.mops {
            if let Mop::Append { key, value } = m {
                origin.insert(
                    (key, *value),
                    Origin {
                        txn: t.id,
                        final_append: last[key.as_str()] == *value,
                    },
                );
            }
        }
    }

    // Version order per key: the longest read; every other read must be a prefix of it.
    let mut order: BTreeMap<&str, &[u32]> = BTreeMap::new();
    for t in txns.iter().filter(|t| committed(t)) {
        for (k, l) in reads(t) {
            let cur = order.entry(k).or_insert(l);
            if l.len() > cur.len() {
                *cur = l;
            }
        }
    }
    let mut bad_keys: BTreeSet<&str> = BTreeSet::new();
    for t in txns.iter().filter(|t| committed(t)) {
        for (k, l) in reads(t) {
            let full = order[k];
            if !full.starts_with(l) {
                bad_keys.insert(k);
                note(
                    Anomaly {
                        kind: AnomalyKind::IncompatibleOrder,
                        cycle: Vec::new(),
                        detail: format!(
                            "key {k}: T{} read {}, which is not a prefix of {}",
                            t.id,
                            show(l),
                            show(full)
                        ),
                    },
                    &mut found,
                );
            }
        }
    }

    // G1a, G1b and lost updates come straight from the reads.
    let mut seen_version: HashMap<(&str, &[u32]), u32> = HashMap::new();
    for t in txns.iter().filter(|t| committed(t)) {
        let mut own: BTreeSet<&str> = BTreeSet::new();
        let mut read_ix = 0;
        let res = t.results.as_ref().unwrap();
        for m in &t.mops {
            match m {
                Mop::Append { key, .. } => {
                    own.insert(key);
                }
                _ => {
                    let k = m.key();
                    let l = res[read_ix].as_slice();
                    read_ix += 1;
                    // Lost update: read a version of k before appending to k yourself.
                    let appends_later = t
                        .mops
                        .iter()
                        .skip_while(|x| !std::ptr::eq(*x, m))
                        .any(|x| matches!(x, Mop::Append { key, .. } if key == k));
                    if appends_later && !own.contains(k) {
                        if let Some(prev) = seen_version.insert((k, l), t.id).filter(|p| *p != t.id)
                        {
                            note(
                                Anomaly {
                                    kind: AnomalyKind::LostUpdate,
                                    cycle: Vec::new(),
                                    detail: format!(
                                        "T{prev} and T{} both read {k} = {} and both appended to it",
                                        t.id,
                                        show(l)
                                    ),
                                },
                                &mut found,
                            );
                        }
                    }
                    let v = l
                        .iter()
                        .rev()
                        .find(|v| origin.get(&(k, **v)).is_none_or(|o| o.txn != t.id));
                    if let Some(o) = v.and_then(|v| origin.get(&(k, *v)).map(|o| (*v, o))) {
                        let (v, o) = o;
                        let w = &txns[o.txn as usize];
                        if w.failed {
                            note(
                                Anomaly {
                                    kind: AnomalyKind::G1a,
                                    cycle: Vec::new(),
                                    detail: format!(
                                        "T{} read {v} on {k}, written by T{} which failed",
                                        t.id, o.txn
                                    ),
                                },
                                &mut found,
                            );
                        } else if !o.final_append && l.last() == Some(&v) {
                            note(
                                Anomaly {
                                    kind: AnomalyKind::G1b,
                                    cycle: Vec::new(),
                                    detail: format!(
                                        "T{} read {k} = {}, ending in an intermediate append of T{}",
                                        t.id,
                                        show(l),
                                        o.txn
                                    ),
                                },
                                &mut found,
                            );
                        }
                    }
                }
            }
        }
    }

    // The dependency graph.
    let n = txns.len();
    let mut adj: Vec<BTreeMap<u32, BTreeSet<EdgeKind>>> = vec![BTreeMap::new(); n];
    let mut add = |a: u32, b: u32, k: EdgeKind| {
        if a != b {
            adj[a as usize].entry(b).or_default().insert(k);
        }
    };
    for (&k, &full) in &order {
        if bad_keys.contains(k) {
            continue;
        }
        let w: Vec<Option<u32>> = full
            .iter()
            .map(|v| origin.get(&(k, *v)).map(|o| o.txn))
            .collect();
        for p in w.windows(2) {
            if let [Some(a), Some(b)] = p {
                add(*a, *b, EdgeKind::WW);
            }
        }
        for t in txns.iter().filter(|t| committed(t)) {
            for (rk, l) in reads(t) {
                if rk != k {
                    continue;
                }
                // wr: from the last foreign writer in the list.
                if let Some(Some(a)) = w[..l.len()].iter().rev().find(|x| **x != Some(t.id)) {
                    add(*a, t.id, EdgeKind::WR);
                }
                // rw: to the first foreign writer after it. When that is the writer of what was
                // read, the read saw an intermediate state: G1b, not an anti-dependency.
                let read_from = w[..l.len()].iter().rev().find(|x| **x != Some(t.id));
                if let Some(Some(b)) = w[l.len()..].iter().find(|x| **x != Some(t.id)) {
                    if read_from != Some(&Some(*b)) {
                        add(t.id, *b, EdgeKind::RW);
                    }
                }
            }
        }
    }
    rep.edges = adj.iter().map(|m| m.len()).sum();

    let plain = cycles(&adj);
    if plain.is_empty() {
        // Serializable so far: does it also respect real time?
        for (a, b) in realtime_edges(txns) {
            if a != b {
                adj[a as usize].entry(b).or_default().insert(EdgeKind::RT);
            }
        }
        rep.edges = adj.iter().map(|m| m.len()).sum();
        for c in cycles(&adj) {
            note(c, &mut found);
        }
    } else {
        for c in plain {
            note(c, &mut found);
        }
    }
    found.sort_by_key(|a| a.kind);
    rep.anomalies = found;
    rep.counts = counts;
    rep
}

/// Real-time edges, transitively reduced: T1 -> T2 when T1 committed and returned before T2 was
/// called, and no T3 sits wholly between them (T1 returned before T3 was called, and T3 returned
/// before T2 was called). With `m` the latest call among transactions that returned before T2's
/// call, the sources are exactly those that returned in `[m, T2.call)`.
fn realtime_edges(txns: &[HTxn]) -> Vec<(u32, u32)> {
    let mut done: Vec<(u64, u64, u32)> = txns
        .iter()
        .filter(|t| committed(t))
        .map(|t| (t.ret.unwrap(), t.call, t.id))
        .collect();
    done.sort_unstable();
    // Prefix maximum of call times in return order.
    let mut max_call = Vec::with_capacity(done.len());
    let mut m = 0;
    for &(_, call, _) in &done {
        m = m.max(call);
        max_call.push(m);
    }
    let mut out = Vec::new();
    for t in txns {
        let k = done.partition_point(|&(ret, _, _)| ret < t.call);
        if k == 0 {
            continue;
        }
        let m = max_call[k - 1];
        let lo = done.partition_point(|&(ret, _, _)| ret < m);
        out.extend(done[lo..k].iter().map(|&(_, _, id)| (id, t.id)));
    }
    out
}

/// Strongly connected components (Tarjan, iterative).
fn sccs(adj: &[BTreeMap<u32, BTreeSet<EdgeKind>>]) -> Vec<Vec<u32>> {
    let n = adj.len();
    let mut index = vec![u32::MAX; n];
    let mut low = vec![0u32; n];
    let mut on = vec![false; n];
    let mut stack = Vec::new();
    let mut out = Vec::new();
    let mut next = 0u32;
    for s in 0..n {
        if index[s] != u32::MAX {
            continue;
        }
        let mut work: Vec<(usize, Vec<u32>, usize)> =
            vec![(s, adj[s].keys().copied().collect(), 0)];
        index[s] = next;
        low[s] = next;
        next += 1;
        stack.push(s);
        on[s] = true;
        while let Some((v, succ, i)) = work.last_mut() {
            let v = *v;
            if *i < succ.len() {
                let w = succ[*i] as usize;
                *i += 1;
                if index[w] == u32::MAX {
                    index[w] = next;
                    low[w] = next;
                    next += 1;
                    stack.push(w);
                    on[w] = true;
                    work.push((w, adj[w].keys().copied().collect(), 0));
                } else if on[w] {
                    low[v] = low[v].min(index[w]);
                }
            } else {
                work.pop();
                if let Some((p, _, _)) = work.last() {
                    low[*p] = low[*p].min(low[v]);
                }
                if low[v] == index[v] {
                    let mut comp = Vec::new();
                    loop {
                        let w = stack.pop().unwrap();
                        on[w] = false;
                        comp.push(w as u32);
                        if w == v {
                            break;
                        }
                    }
                    if comp.len() > 1 {
                        out.push(comp);
                    }
                }
            }
        }
    }
    out
}

/// Shortest path from `from` to `to` inside `comp`, using only edges `allowed` accepts. Returns
/// the nodes with the edge kind taken from each.
fn path(
    adj: &[BTreeMap<u32, BTreeSet<EdgeKind>>],
    comp: &BTreeSet<u32>,
    from: u32,
    to: u32,
    allowed: &dyn Fn(EdgeKind) -> bool,
) -> Option<Vec<(u32, EdgeKind)>> {
    let mut prev: HashMap<u32, (u32, EdgeKind)> = HashMap::new();
    let mut q = VecDeque::from([from]);
    while let Some(v) = q.pop_front() {
        for (&w, kinds) in &adj[v as usize] {
            if !comp.contains(&w) {
                continue;
            }
            let Some(&k) = kinds.iter().find(|k| allowed(**k)) else {
                continue;
            };
            if w == to {
                let mut out = vec![(v, k)];
                let mut x = v;
                while x != from {
                    let (p, pk) = prev[&x];
                    out.push((p, pk));
                    x = p;
                }
                out.reverse();
                return Some(out);
            }
            if w != from && !prev.contains_key(&w) {
                prev.insert(w, (v, k));
                q.push_back(w);
            }
        }
    }
    None
}

fn describe(kind: AnomalyKind, cycle: &[(u32, EdgeKind)]) -> String {
    let mut s = String::new();
    for (t, k) in cycle {
        s.push_str(&format!("T{t} -{}-> ", format!("{k:?}").to_lowercase()));
    }
    s.push_str(&format!("T{}", cycle[0].0));
    format!("{} cycle: {s}", kind.name())
}

/// One classified cycle per kind per strongly connected component.
fn cycles(adj: &[BTreeMap<u32, BTreeSet<EdgeKind>>]) -> Vec<Anomaly> {
    let mut out = Vec::new();
    for comp in sccs(adj) {
        let set: BTreeSet<u32> = comp.iter().copied().collect();
        let mut push = |kind: AnomalyKind, cycle: Vec<(u32, EdgeKind)>| {
            let kind = if cycle.iter().any(|(_, k)| *k == EdgeKind::RT) {
                kind.with_realtime()
            } else {
                kind
            };
            out.push(Anomaly {
                kind,
                detail: describe(kind, &cycle),
                cycle,
            })
        };
        // G0: ww only. G1c: ww and wr.
        let mut done = false;
        for (kind, ok) in [
            (
                AnomalyKind::G0,
                &(|k| k == EdgeKind::WW) as &dyn Fn(EdgeKind) -> bool,
            ),
            (AnomalyKind::G1c, &|k| k != EdgeKind::RW),
        ] {
            if let Some(c) = comp
                .iter()
                .filter_map(|&v| path(adj, &set, v, v, ok))
                .min_by_key(Vec::len)
            {
                push(kind, c);
                done = true;
                break;
            }
        }
        if done {
            continue;
        }
        // G-single: exactly one rw edge, closed by ww and wr edges.
        let mut single = None;
        for &a in &comp {
            for (&b, kinds) in &adj[a as usize] {
                if set.contains(&b) && kinds.contains(&EdgeKind::RW) {
                    if let Some(back) = path(adj, &set, b, a, &|k| k != EdgeKind::RW) {
                        let mut c = vec![(a, EdgeKind::RW)];
                        c.extend(back);
                        if single.as_ref().is_none_or(|s: &Vec<_>| c.len() < s.len()) {
                            single = Some(c);
                        }
                    }
                }
            }
        }
        if let Some(c) = single {
            push(AnomalyKind::GSingle, c);
            continue;
        }
        if let Some(c) = comp
            .iter()
            .filter_map(|&v| path(adj, &set, v, v, &|_| true))
            .min_by_key(Vec::len)
        {
            push(AnomalyKind::G2, c);
        }
    }
    out
}

#[cfg(test)]
#[path = "elle/tests.rs"]
mod tests;
