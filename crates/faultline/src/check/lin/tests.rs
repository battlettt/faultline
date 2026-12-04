use super::*;
use proptest::prelude::*;

fn op(
    id: u32,
    kind: OpKind,
    v: Option<&str>,
    out: Option<Option<&str>>,
    call: u64,
    ret: Option<u64>,
) -> HOp {
    HOp {
        id,
        client: id,
        key: "x".into(),
        kind,
        value: v.map(String::from),
        output: out.map(|o| o.map(String::from)),
        call,
        ret,
    }
}

fn put(id: u32, v: &str, call: u64, ret: Option<u64>) -> HOp {
    op(id, OpKind::Put, Some(v), None, call, ret)
}
fn app(id: u32, v: &str, call: u64, ret: Option<u64>) -> HOp {
    op(id, OpKind::Append, Some(v), None, call, ret)
}
fn get(id: u32, out: Option<&str>, call: u64, ret: u64) -> HOp {
    op(id, OpKind::Get, None, Some(out), call, Some(ret))
}
fn cas(id: u32, old: Option<&str>, new: &str, call: u64, ret: Option<u64>) -> HOp {
    op(id, OpKind::Cas, Some(new), Some(old), call, ret)
}
fn cas_fail(id: u32, old: Option<&str>, call: u64, ret: u64) -> HOp {
    op(id, OpKind::CasFail, None, Some(old), call, Some(ret))
}

fn run(ops: Vec<HOp>) -> LinResult {
    check(
        &History {
            ops,
            txns: Vec::new(),
        },
        1_000_000,
    )
    .result
}

#[test]
fn sequential_history_is_linearizable() {
    assert_eq!(
        run(vec![put(1, "a", 0, Some(10)), get(2, Some("a"), 20, 30)]),
        LinResult::Ok
    );
}

#[test]
fn stale_read_is_rejected() {
    let r = run(vec![
        put(1, "a", 0, Some(10)),
        put(2, "b", 20, Some(30)),
        get(3, Some("a"), 40, 50),
    ]);
    match r {
        LinResult::Violation(v) => assert_eq!(v.stuck, 3),
        other => panic!("expected violation, got {other:?}"),
    }
}

#[test]
fn concurrent_ops_may_take_either_order() {
    // put b overlaps both reads; the reads disagree but each order is explainable.
    let r = run(vec![
        put(1, "a", 0, Some(10)),
        put(2, "b", 20, Some(100)),
        get(3, Some("b"), 30, 40),
        get(4, Some("b"), 50, 60),
    ]);
    assert_eq!(r, LinResult::Ok);
    // But once a read has seen b, a later read cannot go back to a.
    let r = run(vec![
        put(1, "a", 0, Some(10)),
        put(2, "b", 20, Some(100)),
        get(3, Some("b"), 30, 40),
        get(4, Some("a"), 50, 60),
    ]);
    assert!(matches!(r, LinResult::Violation(_)));
}

#[test]
fn pending_write_may_land_late_but_values_must_exist() {
    // The client gave up on put c, yet a much later read sees it: allowed.
    let ok = run(vec![
        put(1, "a", 0, Some(10)),
        put(2, "c", 20, None),
        get(3, Some("a"), 30, 40),
        get(4, Some("c"), 500, 510),
    ]);
    assert_eq!(ok, LinResult::Ok);
    // A read of a value nobody wrote is never allowed.
    let bad = run(vec![
        put(1, "a", 0, Some(10)),
        put(2, "c", 20, None),
        get(3, Some("z"), 30, 40),
    ]);
    assert!(matches!(bad, LinResult::Violation(_)));
}

#[test]
fn duplicated_append_is_rejected() {
    let r = run(vec![
        app(1, "a", 0, Some(10)),
        app(2, "b", 20, Some(30)),
        get(3, Some("a b b"), 40, 50),
    ]);
    assert!(matches!(r, LinResult::Violation(_)));
}

/// A write that never returned and that no read saw is left out: it might as well never have
/// taken effect. Without the pruning these 30 unknown appends would cost the search millions of
/// steps.
#[test]
fn unobserved_unknown_writes_are_pruned() {
    let mut ops = vec![app(100, "a", 0, Some(10))];
    for i in 0..30 {
        ops.push(app(i, &format!("x{i}"), 5, None));
        ops.push(put(200 + i, &format!("p{i}"), 5, None));
    }
    ops.push(get(99, Some("a"), 20, 30));
    let r = check(
        &History {
            ops,
            txns: Vec::new(),
        },
        1_000,
    );
    assert_eq!(r.result, LinResult::Ok);
    assert!(r.steps < 100, "{}", r.steps);
}

#[test]
fn keys_are_checked_independently() {
    let mut y = put(2, "q", 0, Some(5));
    y.key = "y".into();
    let r = run(vec![put(1, "a", 0, Some(10)), y, get(3, Some("a"), 20, 30)]);
    assert_eq!(r, LinResult::Ok);
}

#[test]
fn budget_exhaustion_is_unknown_not_ok() {
    let mut ops = Vec::new();
    for i in 0..40 {
        ops.push(app(i, &format!("v{i}"), 0, None));
    }
    // The read saw every value (so none is pruned as unobserved), in an order no interleaving
    // can produce: the search has to try orders until the budget runs out.
    let seen: Vec<String> = (0..40).rev().map(|i| format!("v{i}")).collect();
    let seen = format!("{} nope", seen.join(" "));
    ops.push(get(99, Some(&seen), 1, 2_000));
    let r = check(
        &History {
            ops,
            txns: Vec::new(),
        },
        1_000,
    )
    .result;
    assert!(matches!(r, LinResult::Unknown { .. }), "{r:?}");
}

#[test]
fn failed_cas_rejects_matching_state_and_prunes_later_unknown_writes() {
    assert!(matches!(
        run(vec![put(1, "a", 0, Some(10)), cas_fail(2, Some("a"), 20, 30)]),
        LinResult::Violation(v) if v.stuck == 2
    ));
    // An unknown write before cas_fail can explain it.
    assert_eq!(
        run(vec![
            put(1, "a", 0, Some(10)),
            put(2, "z", 15, None),
            cas_fail(3, Some("a"), 20, 30),
            put(4, "b", 40, Some(50)),
            get(5, Some("b"), 60, 70),
        ]),
        LinResult::Ok
    );
    // Unobserved unknown writes called after the last cas_fail are still pruned.
    let mut ops = vec![put(1, "a", 0, Some(10)), cas_fail(2, Some("b"), 15, 20)];
    for i in 0..30 {
        ops.push(put(100 + i, &format!("p{i}"), 25, None));
    }
    ops.push(get(99, Some("a"), 40, 50));
    let r = check(
        &History {
            ops,
            txns: Vec::new(),
        },
        1_000,
    );
    assert_eq!(r.result, LinResult::Ok);
    assert!(r.steps < 100, "{}", r.steps);
}

/// Quorum loss before a failed cas can leave 20+ unobserved unknown writes; both passing and
/// failing histories must still finish fast instead of exploring every subset.
#[test]
fn many_unknown_writes_before_failed_cas_do_not_blow_up() {
    let mut ops = Vec::new();
    for i in 0..25 {
        ops.push(put(i, &format!("u{i}"), u64::from(i), None));
    }
    ops.push(put(100, "a", 30, Some(31)));
    ops.push(cas_fail(101, Some("b"), 32, 33));
    ops.push(get(102, Some("a"), 34, 35));
    let ok = check(
        &History {
            ops: ops.clone(),
            txns: Vec::new(),
        },
        1_000,
    );
    assert_eq!(ok.result, LinResult::Ok);
    assert!(ok.steps < 100, "{}", ok.steps);
    // A real stale read after the same 25 unknown writes must still reject fast.
    ops.push(put(103, "c", 36, Some(37)));
    ops.push(get(104, Some("a"), 38, 39));
    let bad = check(
        &History {
            ops,
            txns: Vec::new(),
        },
        1_000,
    );
    assert!(matches!(bad.result, LinResult::Violation(_)), "{bad:?}");
    assert!(bad.steps < 200, "{}", bad.steps);
}

// ---- brute force oracle -------------------------------------------------------------------

fn brute(ops: &[HOp]) -> bool {
    let ops: Vec<&HOp> = ops
        .iter()
        .filter(|o| !(matches!(o.kind, OpKind::Get | OpKind::CasFail) && o.ret.is_none()))
        .collect();
    let n = ops.len();
    let mut used = vec![false; n];
    fn rec(ops: &[&HOp], used: &mut Vec<bool>, state: Option<String>, done: usize) -> bool {
        if done == ops.len() {
            return true;
        }
        for i in 0..ops.len() {
            if used[i] {
                continue;
            }
            // i may go next only if no unused op returned strictly before i was called.
            let blocked = (0..ops.len())
                .any(|j| !used[j] && j != i && ops[j].ret.is_some_and(|r| r < ops[i].call));
            if blocked {
                continue;
            }
            if let Some(ns) = step(&state, ops[i]) {
                used[i] = true;
                if rec(ops, used, ns, done + 1) {
                    return true;
                }
                used[i] = false;
            }
        }
        false
    }
    rec(&ops, &mut used, None, 0)
}

fn arb_history() -> impl Strategy<Value = Vec<HOp>> {
    prop::collection::vec((0u8..5, 0u64..40, 1u64..25, any::<bool>(), 0u8..4), 1..7).prop_map(
        |specs| {
            specs
                .into_iter()
                .enumerate()
                .map(|(i, (kind, call, dur, returned, outsel))| {
                    let id = i as u32;
                    let ret = if returned { Some(call + dur) } else { None };
                    let pick = |sel: u8| match sel {
                        0 => None,
                        1 => Some("p1"),
                        2 => Some("a2"),
                        _ => Some("p0 a3"),
                    };
                    match kind {
                        0 => put(id, &format!("p{}", outsel), call, ret),
                        1 => app(id, &format!("a{}", outsel), call, ret),
                        2 => cas(
                            id,
                            pick(outsel),
                            &format!("p{}", (outsel + 1) % 4),
                            call,
                            ret,
                        ),
                        3 => cas_fail(id, pick(outsel), call, call + dur),
                        _ => HOp {
                            id,
                            client: id,
                            key: "x".into(),
                            kind: OpKind::Get,
                            value: None,
                            output: Some(pick(outsel).map(String::from)),
                            call,
                            ret: Some(call + dur),
                        },
                    }
                })
                .collect()
        },
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(3000))]
    #[test]
    fn matches_brute_force(ops in arb_history()) {
        let expected = brute(&ops);
        let got = run(ops.clone());
        prop_assert_eq!(matches!(got, LinResult::Ok), expected, "history {:?} got {:?}", ops, got);
    }
}

/// Found by `matches_brute_force` in CI: an unknown compare-and-set from the initial state, whose
/// value nobody saw, turns the append's `a2` into `p1 a2`, which the failed compare-and-set
/// expecting `a2` then misses. The pruning kept only unknown compare-and-sets whose expected value
/// some failed one also expected, and so reported a violation.
#[test]
fn an_unseen_cas_can_explain_a_failed_cas_that_expects_something_else() {
    let ops = vec![
        cas(0, None, "p1", 0, None),
        cas_fail(1, Some("a2"), 33, 34),
        app(2, "a2", 0, Some(1)),
    ];
    assert!(brute(&ops));
    assert!(matches!(run(ops), LinResult::Ok));
}
