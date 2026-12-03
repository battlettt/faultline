//! The few calls that make a history wrong.
//!
//! Dropping calls at random could make a correct history wrong: a read of 1 needs its write. So
//! every cut here only weakens what the history claims, and can never turn correct into wrong:
//!
//! - stop early: calls not yet answered by then become unknown;
//! - remove a read or a failed compare-and-set;
//! - forget the answer to a write or compare-and-set, so it may have happened later, or never.
//!
//! What is left is wrong, and it is wrong because of the calls that kept their answers.

use super::history::{HOp, History, OpKind};
use super::lin::{self, LinResult};

fn wrong(ops: &[HOp], budget: &mut u64) -> bool {
    let h = History {
        ops: ops.to_vec(),
        ..History::default()
    };
    let r = lin::check(&h, *budget);
    *budget = budget.saturating_sub(r.steps);
    matches!(r.result, LinResult::Violation(_))
}

/// The history as it stood at time `t`.
fn until(ops: &[HOp], t: u64) -> Vec<HOp> {
    ops.iter()
        .filter(|o| o.call <= t)
        .map(|o| HOp {
            ret: o.ret.filter(|&r| r <= t),
            ..o.clone()
        })
        .filter(|o| !matches!(o.kind, OpKind::Get | OpKind::CasFail) || o.ret.is_some())
        .collect()
}

/// Cut a wrong history of one key down. Calls that kept their answers are needed: without any
/// one of them it would not be wrong (unless `budget`, in search steps, ran out first). Calls
/// without an answer are there because some order may use them.
///
/// `None` if the history is not wrong within the budget.
pub fn core(history: &History, key: &str, mut budget: u64) -> Option<Vec<HOp>> {
    let all: Vec<HOp> = history
        .ops
        .iter()
        .filter(|o| o.key == key)
        .cloned()
        .collect();
    if !wrong(&all, &mut budget) {
        return None;
    }
    let mut times: Vec<u64> = all.iter().filter_map(|o| o.ret).collect();
    times.sort_unstable();
    times.dedup();
    // The shortest wrong prefix. `times[hi]` is always wrong.
    let (mut lo, mut hi) = (0, times.len().saturating_sub(1));
    while lo < hi {
        let mid = (lo + hi) / 2;
        if wrong(&until(&all, times[mid]), &mut budget) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let mut ops = until(&all, *times.get(hi)?);
    // Drop observations (reads and failed cas) first: each drop shrinks the search, whereas
    // forgetting a write's answer turns it unknown and can widen the search. A read needed before
    // writes are weakened stays needed afterward (weakening writes can only make a linearizable
    // history stay linearizable).
    let mut i = 0;
    while i < ops.len() {
        if !matches!(ops[i].kind, OpKind::Get | OpKind::CasFail) {
            i += 1;
            continue;
        }
        let mut next = ops.clone();
        next.remove(i);
        if wrong(&next, &mut budget) {
            ops = next;
        } else {
            i += 1;
        }
    }
    // Then forget write and cas answers, oldest first.
    for i in 0..ops.len() {
        if matches!(ops[i].kind, OpKind::Get | OpKind::CasFail) || ops[i].ret.is_none() {
            continue;
        }
        let mut next = ops.clone();
        next[i].ret = None;
        if wrong(&next, &mut budget) {
            ops = next;
        }
    }
    Some(ops)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;

    fn op(id: u32, kind: OpKind, v: u32, call: u64, ret: u64) -> HOp {
        let v = Some(v.to_string());
        let obs = matches!(kind, OpKind::Get | OpKind::CasFail);
        HOp {
            id,
            client: id,
            key: "k".into(),
            kind,
            value: if obs { None } else { v.clone() },
            output: obs.then_some(v),
            call,
            ret: Some(ret),
        }
    }

    fn history(ops: Vec<HOp>) -> History {
        History {
            ops,
            ..History::default()
        }
    }

    #[test]
    fn a_stale_read_needs_only_itself_and_the_newer_write() {
        use OpKind::{Get, Put};
        let mut ops = vec![op(0, Put, 1, 1, 2), op(1, Get, 1, 3, 4)];
        ops.extend((2..20).map(|i| op(i, Get, 1, u64::from(i) * 2 + 1, u64::from(i) * 2 + 2)));
        ops.push(op(20, Put, 2, 50, 51));
        ops.push(op(21, Get, 2, 52, 53));
        ops.push(op(22, Get, 1, 54, 55));
        ops.push(op(23, Put, 3, 56, 57));
        let c = core(&history(ops), "k", 1_000_000).unwrap();
        let answered: Vec<u32> = c.iter().filter(|o| o.ret.is_some()).map(|o| o.id).collect();
        assert!(answered.len() <= 4, "{answered:?}");
        assert!(answered.contains(&22), "{answered:?}");
        assert!(c.iter().all(|o| o.id != 23), "stops at the wrong read");
    }

    #[test]
    fn a_correct_history_has_no_core() {
        let h = history(vec![
            op(0, OpKind::Put, 1, 1, 2),
            op(1, OpKind::Get, 1, 3, 4),
        ]);
        assert_eq!(core(&h, "k", 1_000), None);
    }

    #[test]
    fn a_wrong_failed_cas_stays_in_the_core() {
        use OpKind::{CasFail, Get, Put};
        let mut ops = vec![op(0, Put, 1, 1, 2)];
        ops.extend((1..10).map(|i| op(i, Get, 1, u64::from(i) * 2 + 1, u64::from(i) * 2 + 2)));
        ops.push(op(10, CasFail, 1, 30, 31));
        ops.push(op(11, Put, 2, 32, 33));
        let c = core(&history(ops), "k", 1_000_000).unwrap();
        let answered: Vec<u32> = c.iter().filter(|o| o.ret.is_some()).map(|o| o.id).collect();
        assert_eq!(answered.len(), 2, "{answered:?}");
        assert!(answered.contains(&10), "{answered:?}");
        assert!(c.iter().all(|o| o.id != 11), "stops at the failed cas");
    }

    /// On random wrong histories the core is wrong, and no answer in it can be given up.
    #[test]
    fn every_answer_left_is_needed() {
        let mut rng = Rng::new(36);
        let mut found = 0;
        for _ in 0..2_000 {
            let n = 4 + rng.next_u64() % 8;
            let ops: Vec<HOp> = (0..n)
                .map(|i| {
                    let kind = match rng.next_u64() % 3 {
                        0 => OpKind::Get,
                        1 => OpKind::Put,
                        _ => OpKind::CasFail,
                    };
                    let call = 1 + rng.next_u64() % 40;
                    let v = (rng.next_u64() % 3) as u32;
                    op(i as u32, kind, v, call, call + 1 + rng.next_u64() % 12)
                })
                .collect();
            let Some(c) = core(&history(ops), "k", 10_000_000) else {
                continue;
            };
            found += 1;
            let mut budget = 10_000_000;
            assert!(wrong(&c, &mut budget));
            for i in (0..c.len()).filter(|&i| c[i].ret.is_some()) {
                let mut less = c.clone();
                if matches!(less[i].kind, OpKind::Get | OpKind::CasFail) {
                    less.remove(i);
                } else {
                    less[i].ret = None;
                }
                assert!(!wrong(&less, &mut budget), "{c:?} without {i}");
            }
        }
        assert!(found > 200, "{found}");
    }
}
