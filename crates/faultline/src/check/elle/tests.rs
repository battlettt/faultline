use super::*;
use crate::check::history::{HTxn, History};
use proptest::prelude::*;

/// A step written as `("r", "x", &[1, 2])` (read returning the list) or `("a", "x", &[3])`.
type Step<'a> = (&'a str, &'a str, &'a [u32]);

fn txn(id: u32, steps: &[Step]) -> HTxn {
    let mut mops = Vec::new();
    let mut results = Vec::new();
    for (f, k, v) in steps {
        if *f == "r" {
            mops.push(Mop::Read { key: k.to_string() });
            results.push(v.to_vec());
        } else {
            mops.push(Mop::Append {
                key: k.to_string(),
                value: v[0],
            });
        }
    }
    HTxn {
        id,
        client: 0,
        mops,
        results: Some(results),
        call: id as u64 * 10,
        ret: Some(id as u64 * 10 + 5),
        failed: false,
    }
}

fn hist(txns: Vec<HTxn>) -> History {
    History {
        ops: Vec::new(),
        txns,
    }
}

fn kinds(h: &History) -> Vec<AnomalyKind> {
    check(h).anomalies.iter().map(|a| a.kind).collect()
}

#[test]
fn g0_write_cycle() {
    // T0 wrote x before T1, but T1 wrote y before T0.
    let h = hist(vec![
        txn(0, &[("a", "x", &[1]), ("a", "y", &[2])]),
        txn(1, &[("a", "x", &[3]), ("a", "y", &[4])]),
        txn(2, &[("r", "x", &[1, 3]), ("r", "y", &[4, 2])]),
    ]);
    assert_eq!(kinds(&h), vec![AnomalyKind::G0]);
    let a = &check(&h).anomalies[0];
    assert_eq!(a.cycle.len(), 2);
}

#[test]
fn g1a_aborted_read() {
    let mut t0 = txn(0, &[("a", "x", &[1])]);
    t0.failed = true;
    t0.ret = None;
    t0.results = None;
    let h = hist(vec![t0, txn(1, &[("r", "x", &[1])])]);
    assert_eq!(kinds(&h), vec![AnomalyKind::G1a]);
}

#[test]
fn indeterminate_write_is_not_g1a() {
    let mut t0 = txn(0, &[("a", "x", &[1])]);
    t0.ret = None;
    t0.results = None;
    let h = hist(vec![t0, txn(1, &[("r", "x", &[1])])]);
    assert!(check(&h).ok(), "{:?}", check(&h));
}

#[test]
fn g1b_intermediate_read() {
    let h = hist(vec![
        txn(0, &[("a", "x", &[1]), ("a", "x", &[2])]),
        txn(1, &[("r", "x", &[1])]),
        txn(2, &[("r", "x", &[1, 2])]),
    ]);
    assert_eq!(kinds(&h), vec![AnomalyKind::G1b]);
}

#[test]
fn g1c_circular_information_flow() {
    // T0 reads T1's write and T1 reads T0's write.
    let h = hist(vec![
        txn(0, &[("a", "x", &[1]), ("r", "y", &[2])]),
        txn(1, &[("a", "y", &[2]), ("r", "x", &[1])]),
    ]);
    assert_eq!(kinds(&h), vec![AnomalyKind::G1c]);
}

#[test]
fn g_single_read_skew() {
    // T1 sees T0's write to y but not to x.
    let h = hist(vec![
        txn(0, &[("a", "x", &[1]), ("a", "y", &[2])]),
        txn(1, &[("r", "x", &[]), ("r", "y", &[2])]),
        txn(2, &[("r", "x", &[1])]),
    ]);
    assert_eq!(kinds(&h), vec![AnomalyKind::GSingle]);
}

#[test]
fn g2_write_skew() {
    // Each reads the empty key the other appends to.
    let h = hist(vec![
        txn(0, &[("r", "x", &[]), ("a", "y", &[1])]),
        txn(1, &[("r", "y", &[]), ("a", "x", &[2])]),
        txn(2, &[("r", "x", &[2]), ("r", "y", &[1])]),
    ]);
    assert_eq!(kinds(&h), vec![AnomalyKind::G2]);
}

#[test]
fn lost_update() {
    let h = hist(vec![
        txn(0, &[("r", "x", &[]), ("a", "x", &[1])]),
        txn(1, &[("r", "x", &[]), ("a", "x", &[2])]),
        txn(2, &[("r", "x", &[1, 2])]),
    ]);
    // Also a G-single cycle: T1 -rw-> T0 -ww-> T1.
    assert_eq!(
        kinds(&h),
        vec![AnomalyKind::GSingle, AnomalyKind::LostUpdate]
    );
}

#[test]
fn incompatible_order() {
    let h = hist(vec![
        txn(0, &[("a", "x", &[1])]),
        txn(1, &[("a", "x", &[2])]),
        txn(2, &[("r", "x", &[1, 2])]),
        txn(3, &[("r", "x", &[2])]),
    ]);
    assert_eq!(kinds(&h), vec![AnomalyKind::IncompatibleOrder]);
}

#[test]
fn reads_of_own_writes_make_no_cycle() {
    let h = hist(vec![
        txn(0, &[("a", "x", &[1]), ("r", "x", &[1])]),
        txn(
            1,
            &[("r", "x", &[1]), ("a", "x", &[2]), ("r", "x", &[1, 2])],
        ),
    ]);
    assert!(check(&h).ok(), "{:?}", check(&h));
}

/// Random transactions run one at a time against a reference map, then given overlapping
/// client intervals. Some transactions are recorded with unknown outcomes, some of which ran.
fn serial(seed: u64) -> History {
    let mut r = crate::rng::Rng::new(seed);
    let n = 2 + r.below(30) as u32;
    let mut data: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    let mut txns = Vec::new();
    let mut val = 1;
    for id in 0..n {
        let mut mops = Vec::new();
        let mut results = Vec::new();
        for _ in 0..1 + r.below(4) {
            let key = format!("k{}", r.below(3));
            if r.below(2) == 0 {
                results.push(data.get(&key).cloned().unwrap_or_default());
                mops.push(Mop::Read { key });
            } else {
                data.entry(key.clone()).or_default().push(val);
                mops.push(Mop::Append { key, value: val });
                val += 1;
            }
        }
        let unknown = r.below(5) == 0;
        txns.push(HTxn {
            id,
            client: id % 3,
            mops,
            results: (!unknown).then_some(results),
            call: r.below(1000),
            ret: (!unknown).then(|| 1000 + r.below(1000)),
            failed: false,
        });
    }
    // Writes from transactions that never ran: unknown outcome, values never read.
    txns.push(HTxn {
        id: n,
        client: 0,
        mops: vec![Mop::Append {
            key: "k0".into(),
            value: 99_999,
        }],
        results: None,
        call: 0,
        ret: None,
        failed: false,
    });
    hist(txns)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]
    #[test]
    fn serializable_history_is_clean(seed in any::<u64>()) {
        let h = serial(seed);
        let r = check(&h);
        prop_assert!(r.ok(), "{:?}", r.anomalies);
    }
}

#[test]
fn stale_read_only_transaction_is_serializable_but_not_strict() {
    // T0 appends x=1 and returns; only then T1 starts and reads x empty. Serializable (T1 first),
    // but T1 began after T0 finished.
    // T2 reads x afterwards, which puts T0's append in the version order.
    let h = hist(vec![
        txn(0, &[("a", "x", &[1])]),
        txn(1, &[("r", "x", &[])]),
        txn(2, &[("r", "x", &[1])]),
    ]);
    let r = check(&h);
    assert_eq!(kinds(&h), vec![AnomalyKind::GSingleRealtime], "{r:?}");
    assert!(r.anomalies[0].cycle.iter().any(|(_, k)| *k == EdgeKind::RT));
    // Overlapping in time, the same history is fine.
    let mut h = h;
    h.txns[1].call = 2;
    assert!(check(&h).ok(), "{:?}", check(&h));
}

#[test]
fn plain_anomalies_are_not_relabelled_realtime() {
    // A G-single that holds whatever the timing: stays G-single.
    let h = hist(vec![
        txn(0, &[("a", "x", &[1]), ("a", "y", &[2])]),
        txn(1, &[("r", "x", &[]), ("r", "y", &[2])]),
        txn(2, &[("r", "x", &[1])]),
    ]);
    assert_eq!(kinds(&h), vec![AnomalyKind::GSingle]);
}

#[test]
fn realtime_edges_are_transitively_reduced() {
    // Three back-to-back transactions: 0 -> 1 -> 2, and no 0 -> 2.
    let t: Vec<HTxn> = (0..3).map(|i| txn(i, &[("r", "z", &[])])).collect();
    let e = realtime_edges(&t);
    assert_eq!(e, vec![(0, 1), (1, 2)]);
}

/// Random transactions run one at a time, each call after the previous return.
fn serial_in_time(seed: u64) -> History {
    let mut h = serial(seed);
    let n = h.txns.len() - 1;
    for (i, t) in h.txns[..n].iter_mut().enumerate() {
        t.call = i as u64 * 10;
        if t.ret.is_some() {
            t.ret = Some(i as u64 * 10 + 5);
        }
    }
    h
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]
    #[test]
    fn strictly_serial_history_is_clean(seed in any::<u64>()) {
        let h = serial_in_time(seed);
        let r = check(&h);
        prop_assert!(r.ok(), "{:?}", r.anomalies);
    }
}
