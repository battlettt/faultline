//! Linearizability checking for the KV history.
//!
//! The search is Wing and Gong's, with Lowe's improvements and the Porcupine-style cache of
//! `(set of linearized ops, model state)` pairs already explored. A KV store is P-compositional:
//! a history is linearizable iff each key's sub-history is, so every key is checked on its own,
//! which turns one exponential search into several small ones.
//!
//! Ops that never returned get a return time of infinity: they may be linearized at any point
//! after their call, including "after everything", which is the same as never taking effect.
//! Reads that never returned have no effect and no observation, so they are dropped.
//! Writes that never returned and whose value no read on their key ever saw are dropped too:
//! any order that has one take effect can leave it out instead, since nothing after it read it
//! (a put was overwritten first, an append would have shown in every later read). They are
//! exactly what blows the search up, since each may sit anywhere after its call.

use super::history::{HOp, History, OpKind};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum LinResult {
    Ok,
    Violation(LinViolation),
    /// The search budget ran out. Never reported as a pass.
    Unknown {
        key: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinViolation {
    pub key: String,
    /// The deepest valid linearization the search found: op ids in order, with the value of the
    /// key after each.
    pub partial: Vec<(u32, Option<String>)>,
    /// The op whose return the search could never get past: no order of the ops before it
    /// explains what it (or something before it) observed.
    pub stuck: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinReport {
    #[serde(flatten)]
    pub result: LinResult,
    pub keys: usize,
    pub ops: usize,
    pub steps: u64,
}

/// Check a whole history. `budget` bounds total search steps across keys.
pub fn check(history: &History, budget: u64) -> LinReport {
    // Every value any read or successful compare-and-set saw, per key: whole values and the
    // space-separated parts of an appended list (appended values never contain spaces).
    let mut seen: HashSet<(&str, &str)> = HashSet::new();
    // Values also named by a failed compare-and-set.
    let mut mentioned: HashSet<(&str, &str)> = HashSet::new();
    for op in &history.ops {
        if let (OpKind::Get | OpKind::Cas | OpKind::CasFail, Some(Some(out))) =
            (op.kind, &op.output)
        {
            mentioned.insert((op.key.as_str(), out.as_str()));
            for part in out.split(' ') {
                mentioned.insert((op.key.as_str(), part));
            }
            if op.kind != OpKind::CasFail {
                seen.insert((op.key.as_str(), out.as_str()));
                for part in out.split(' ') {
                    seen.insert((op.key.as_str(), part));
                }
            }
        }
    }
    // Per key: (key, ops without unobserved unknown writes, unobserved unknown writes).
    let mut by_key: Vec<(String, Vec<&HOp>, Vec<&HOp>)> = Vec::new();
    let mut index: HashMap<&str, usize> = HashMap::new();
    for op in &history.ops {
        if matches!(op.kind, OpKind::Get | OpKind::CasFail) && op.ret.is_none() {
            continue;
        }
        let unseen = op.ret.is_none()
            && matches!(op.kind, OpKind::Put | OpKind::Append | OpKind::Cas)
            && op
                .value
                .as_deref()
                .is_some_and(|v| !seen.contains(&(op.key.as_str(), v)));
        let k = *index.entry(op.key.as_str()).or_insert_with(|| {
            by_key.push((op.key.clone(), Vec::new(), Vec::new()));
            by_key.len() - 1
        });
        if unseen {
            by_key[k].2.push(op);
        } else {
            by_key[k].1.push(op);
        }
    }
    by_key.retain(|(_, base, _)| !base.is_empty());
    by_key.sort_by(|a, b| a.0.cmp(&b.0));
    let mut steps = 0;
    let mut ops = 0;
    let keys = by_key.len();
    for (key, base, unseen) in by_key {
        ops += base.len();
        let remaining = budget.saturating_sub(steps);
        let (r, used) = check_key(&key, &base, remaining);
        steps += used;
        let r = match r {
            KeyResult::Violation(_) if !unseen.is_empty() => {
                // Unobserved unknown writes can only rescue a key via a failed compare-and-set.
                let extra = select_unseen(&key, &base, &unseen, &mentioned);
                if extra.is_empty() {
                    r
                } else {
                    // If dropping every CasFail still violates, unobserved unknown writes cannot
                    // help either (without CasFail they are always droppable).
                    let no_cf: Vec<&HOp> = base
                        .iter()
                        .copied()
                        .filter(|o| o.kind != OpKind::CasFail)
                        .collect();
                    let (r0, u0) = check_key(&key, &no_cf, budget.saturating_sub(steps));
                    steps += u0;
                    match r0 {
                        KeyResult::Violation(_) => r,
                        KeyResult::Unknown => KeyResult::Unknown,
                        KeyResult::Ok => {
                            let mut full = base;
                            full.extend(extra);
                            let (r2, u2) = check_key(&key, &full, budget.saturating_sub(steps));
                            steps += u2;
                            r2
                        }
                    }
                }
            }
            other => other,
        };
        match r {
            KeyResult::Ok => {}
            KeyResult::Violation(v) => {
                return LinReport {
                    result: LinResult::Violation(v),
                    keys,
                    ops,
                    steps,
                }
            }
            KeyResult::Unknown => {
                return LinReport {
                    result: LinResult::Unknown { key },
                    keys,
                    ops,
                    steps,
                }
            }
        }
    }
    LinReport {
        result: LinResult::Ok,
        keys,
        ops,
        steps,
    }
}

/// Choose the minimal sound subset of unobserved unknown writes that could still help explain a
/// failed compare-and-set on `key`.
///
/// Any unknown `Put`/`Append` whose non-empty, space-free value never appears in any `Get`, `Cas`,
/// or `CasFail` moves the state into an unmatchable value where every `CasFail` succeeds and no
/// `Get`/`Cas` can match until a later `Put`. At most one such op is ever needed per `CasFail`,
/// and the earliest-called ones dominate later ones. An unmentioned unknown `Cas(old, _)` can only
/// help a `CasFail` that expects `old`, so at most one per matching `CasFail` is needed.
fn select_unseen<'a>(
    key: &str,
    base: &[&'a HOp],
    unseen: &[&'a HOp],
    mentioned: &HashSet<(&str, &str)>,
) -> Vec<&'a HOp> {
    let mut cas_fails = 0usize;
    let mut last_cf = 0u64;
    let mut by_exp: HashMap<&Option<String>, (usize, u64)> = HashMap::new();
    for &op in base {
        if op.kind == OpKind::CasFail {
            if let (Some(ret), Some(exp)) = (op.ret, &op.output) {
                cas_fails += 1;
                last_cf = last_cf.max(ret);
                by_exp
                    .entry(exp)
                    .and_modify(|(c, m)| {
                        *c += 1;
                        *m = (*m).max(ret);
                    })
                    .or_insert((1, ret));
            }
        }
    }
    if cas_fails == 0 {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut any_writes: Vec<&'a HOp> = Vec::new();
    let mut cas_by_old: HashMap<&Option<String>, Vec<&'a HOp>> = HashMap::new();
    for &op in unseen {
        if op.call > last_cf {
            continue;
        }
        let pure_unseen = op
            .value
            .as_deref()
            .is_some_and(|v| !v.is_empty() && !v.contains(' ') && !mentioned.contains(&(key, v)));
        if !pure_unseen {
            out.push(op);
            continue;
        }
        match op.kind {
            OpKind::Put | OpKind::Append => any_writes.push(op),
            OpKind::Cas => {
                if let Some(old) = &op.output {
                    if let Some(&(_, max_ret)) = by_exp.get(old) {
                        if op.call <= max_ret {
                            cas_by_old.entry(old).or_default().push(op);
                        }
                    }
                }
            }
            OpKind::Get | OpKind::CasFail => {}
        }
    }
    any_writes.sort_by_key(|o| o.call);
    any_writes.truncate(cas_fails);
    out.extend(any_writes);
    for (old, mut ops) in cas_by_old {
        let cap = by_exp[old].0;
        ops.sort_by_key(|o| o.call);
        ops.truncate(cap);
        out.extend(ops);
    }
    out
}

enum KeyResult {
    Ok,
    Violation(LinViolation),
    Unknown,
}

/// The states along a linearization that the search already found legal.
fn replay(ops: &[&HOp], order: &[usize]) -> Vec<(u32, Option<String>)> {
    let mut state = None;
    order
        .iter()
        .map(|&i| {
            state = step(&state, ops[i]).expect("a linearization the search accepted");
            (ops[i].id, state.clone())
        })
        .collect()
}

/// Model step: returns the new state if `op` is legal in `state`.
fn step(state: &Option<String>, op: &HOp) -> Option<Option<String>> {
    match op.kind {
        OpKind::Put => Some(op.value.clone()),
        OpKind::Append => {
            let v = op.value.as_deref().unwrap_or("");
            Some(Some(match state {
                Some(s) if !s.is_empty() => format!("{s} {v}"),
                _ => v.to_string(),
            }))
        }
        OpKind::Cas if op.output.as_ref() == Some(state) => Some(op.value.clone()),
        // With an unknown outcome it may also have found another value and done nothing.
        OpKind::Cas => op.ret.is_none().then(|| state.clone()),
        OpKind::CasFail => op
            .output
            .as_ref()
            .is_some_and(|exp| exp != state)
            .then(|| state.clone()),
        OpKind::Get => {
            let out = op.output.as_ref()?;
            if out == state {
                Some(state.clone())
            } else {
                None
            }
        }
    }
}

struct Ev {
    op: usize,
    is_call: bool,
    /// For a call: index of its matching return event.
    pair: usize,
}

fn check_key(key: &str, ops: &[&HOp], budget: u64) -> (KeyResult, u64) {
    let n = ops.len();
    if n == 0 {
        return (KeyResult::Ok, 0);
    }
    // Build the event list: calls sort before returns at equal times (treated as concurrent).
    let mut order: Vec<(u64, u8, usize)> = Vec::with_capacity(2 * n);
    for (i, op) in ops.iter().enumerate() {
        order.push((op.call, 0, i));
        order.push((op.ret.unwrap_or(u64::MAX), 1, i));
    }
    order.sort();
    let mut evs: Vec<Ev> = Vec::with_capacity(2 * n);
    let mut ret_pos = vec![0usize; n];
    for (pos, &(_, kind, i)) in order.iter().enumerate() {
        if kind == 1 {
            ret_pos[i] = pos;
        }
        evs.push(Ev {
            op: i,
            is_call: kind == 0,
            pair: 0,
        });
    }
    for e in evs.iter_mut() {
        if e.is_call {
            e.pair = ret_pos[e.op];
        }
    }
    // Doubly linked list over event positions with a head sentinel at index `m`.
    let m = evs.len();
    let mut next: Vec<usize> = (1..=m + 1).collect();
    let mut prev: Vec<usize> = vec![0; m + 1];
    next[m - 1] = usize::MAX;
    for (i, p) in prev.iter_mut().enumerate().take(m).skip(1) {
        *p = i - 1;
    }
    prev[0] = m;
    next.truncate(m);
    next.push(0); // head -> first event
    let head = m;

    let lift = |next: &mut Vec<usize>, prev: &mut Vec<usize>, i: usize| {
        let (p, nx) = (prev[i], next[i]);
        next[p] = nx;
        if nx != usize::MAX {
            prev[nx] = p;
        }
    };
    let unlift = |next: &mut Vec<usize>, prev: &mut Vec<usize>, i: usize| {
        let (p, nx) = (prev[i], next[i]);
        next[p] = i;
        if nx != usize::MAX {
            prev[nx] = i;
        }
    };

    // State interning keeps the cache key small.
    let mut state_ids: HashMap<Option<String>, u32> = HashMap::new();
    let mut intern = |s: &Option<String>| -> u32 {
        if let Some(&id) = state_ids.get(s) {
            return id;
        }
        let len = state_ids.len() as u32;
        state_ids.insert(s.clone(), len);
        len
    };

    // The set of linearized ops is tracked as a 128-bit Zobrist hash, updated by XOR as ops are
    // linearized and undone. Storing the hash instead of the bitset keeps every cache entry at
    // 20 bytes; a false hit needs a 128-bit collision.
    let mut zr = crate::rng::Rng::new(0x005E_ED0F_11AE);
    let zob: Vec<u128> = (0..n)
        .map(|_| ((zr.next_u64() as u128) << 64) | zr.next_u64() as u128)
        .collect();
    let mut linearized: u128 = 0;
    let mut cache: HashSet<(u128, u32)> = HashSet::new();
    let mut state: Option<String> = None;
    // Each entry: the call event, and the state before it when the op changed the state (a read
    // leaves it alone, so nothing is stored).
    let mut stack: Vec<(usize, Option<Option<String>>)> = Vec::new();
    // The deepest linearization so far, as op indices; its states are replayed only if reported.
    let mut best: Vec<usize> = Vec::new();
    let mut best_stuck: u32 = ops[evs[next[head]].op].id;
    let mut steps: u64 = 0;
    let mut cur = next[head];

    while next[head] != usize::MAX {
        steps += 1;
        if steps > budget {
            return (KeyResult::Unknown, steps);
        }
        let e = &evs[cur];
        if e.is_call {
            let op = ops[e.op];
            let mut ok = false;
            // None: illegal here. Some(None): legal, state unchanged. Some(Some(s)): new state.
            let ns = match op.kind {
                OpKind::Get => (op.output.as_ref() == Some(&state)).then_some(None),
                OpKind::CasFail => op
                    .output
                    .as_ref()
                    .is_some_and(|exp| exp != &state)
                    .then_some(None),
                _ => step(&state, op).map(Some),
            };
            if let Some(ns) = ns {
                linearized ^= zob[e.op];
                let sid = match &ns {
                    None => intern(&state),
                    Some(s) => intern(s),
                };
                if cache.insert((linearized, sid)) {
                    ok = true;
                    let old = ns.map(|s| std::mem::replace(&mut state, s));
                    stack.push((cur, old));
                    let pair = e.pair;
                    lift(&mut next, &mut prev, cur);
                    lift(&mut next, &mut prev, pair);
                    if stack.len() > best.len() {
                        best.clear();
                        best.extend(stack.iter().map(|(c, _)| evs[*c].op));
                    }
                    cur = next[head];
                } else {
                    linearized ^= zob[e.op];
                }
            }
            if !ok {
                cur = next[cur];
            }
        } else {
            // A return event: something before it had to be linearized and nothing fits.
            if stack.len() >= best.len() {
                best_stuck = ops[e.op].id;
            }
            let Some((c, old)) = stack.pop() else {
                return (
                    KeyResult::Violation(LinViolation {
                        key: key.to_string(),
                        partial: replay(ops, &best),
                        stuck: best_stuck,
                    }),
                    steps,
                );
            };
            if let Some(old) = old {
                state = old;
            }
            let opi = evs[c].op;
            linearized ^= zob[opi];
            let pair = evs[c].pair;
            unlift(&mut next, &mut prev, pair);
            unlift(&mut next, &mut prev, c);
            cur = next[c];
        }
        if next[head] == usize::MAX {
            break;
        }
        if cur == usize::MAX {
            // Ran off the end without reaching a return: only possible when every remaining
            // event is a call that failed, which means we must backtrack.
            let Some((c, old)) = stack.pop() else {
                return (
                    KeyResult::Violation(LinViolation {
                        key: key.to_string(),
                        partial: replay(ops, &best),
                        stuck: best_stuck,
                    }),
                    steps,
                );
            };
            if let Some(old) = old {
                state = old;
            }
            let opi = evs[c].op;
            linearized ^= zob[opi];
            let pair = evs[c].pair;
            unlift(&mut next, &mut prev, pair);
            unlift(&mut next, &mut prev, c);
            cur = next[c];
        }
    }
    (KeyResult::Ok, steps)
}

#[cfg(test)]
mod tests;
