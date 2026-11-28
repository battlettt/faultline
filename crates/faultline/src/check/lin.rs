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
    let mut by_key: Vec<(String, Vec<&HOp>)> = Vec::new();
    let mut index: HashMap<&str, usize> = HashMap::new();
    for op in &history.ops {
        if op.kind == OpKind::Get && op.ret.is_none() {
            continue;
        }
        let k = *index.entry(op.key.as_str()).or_insert_with(|| {
            by_key.push((op.key.clone(), Vec::new()));
            by_key.len() - 1
        });
        by_key[k].1.push(op);
    }
    by_key.sort_by(|a, b| a.0.cmp(&b.0));
    let mut steps = 0;
    let mut ops = 0;
    let keys = by_key.len();
    for (key, list) in by_key {
        ops += list.len();
        let remaining = budget.saturating_sub(steps);
        let (r, used) = check_key(&key, &list, remaining);
        steps += used;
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

enum KeyResult {
    Ok,
    Violation(LinViolation),
    Unknown,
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
        let len = state_ids.len() as u32;
        *state_ids.entry(s.clone()).or_insert(len)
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
    let mut stack: Vec<(usize, Option<String>)> = Vec::new();
    let mut best: Vec<(u32, Option<String>)> = Vec::new();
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
            if let Some(ns) = step(&state, op) {
                linearized ^= zob[e.op];
                let sid = intern(&ns);
                if cache.insert((linearized, sid)) {
                    ok = true;
                    let old = std::mem::replace(&mut state, ns);
                    stack.push((cur, old));
                    let pair = e.pair;
                    lift(&mut next, &mut prev, cur);
                    lift(&mut next, &mut prev, pair);
                    if stack.len() > best.len() {
                        best = stack
                            .iter()
                            .map(|(c, _)| ops[evs[*c].op].id)
                            .zip(
                                stack
                                    .iter()
                                    .skip(1)
                                    .map(|(_, s)| s.clone())
                                    .chain([state.clone()]),
                            )
                            .collect();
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
                        partial: best,
                        stuck: best_stuck,
                    }),
                    steps,
                );
            };
            state = old;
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
                        partial: best,
                        stuck: best_stuck,
                    }),
                    steps,
                );
            };
            state = old;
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
