//! Shrinking a failing scenario to a minimal one that still fails the same way.
//!
//! The fault schedule is minimised with Zeller's ddmin. Then the workload and horizon are cut
//! down while the failure reproduces, and ddmin runs once more on what is left. A candidate only
//! counts if it fails with the *same violation kind*, so the shrinker can never trade a stale read
//! for an unrelated failure.
//!
//! This works because the simulator forks one random stream per link, node and client from the
//! seed: removing a fault changes the randomness only where that fault mattered.

use crate::check::ViolationKind;
use crate::scenario::{Scenario, TimedFault};
use crate::sim::{self, RunReport};
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct ShrinkReport {
    pub kind: ViolationKind,
    pub minimal: Scenario,
    pub faults_before: usize,
    pub faults_after: usize,
    pub events_before: u64,
    pub events_after: u64,
    pub ops_before: usize,
    pub ops_after: usize,
    pub horizon_before_us: u64,
    pub horizon_after_us: u64,
    /// Scenarios executed while shrinking.
    pub runs: u32,
}

/// One way to make a scenario smaller, or `None` if it cannot shrink further that way.
type Reducer = Box<dyn Fn(&Scenario) -> Option<Scenario>>;

struct Shrinker {
    kind: ViolationKind,
    runs: u32,
    max_runs: u32,
}

impl Shrinker {
    fn fails(&mut self, s: &Scenario) -> Option<RunReport> {
        if self.runs >= self.max_runs {
            return None;
        }
        self.runs += 1;
        let r = sim::run(s);
        (r.violation_kind() == Some(self.kind)).then_some(r)
    }

    fn ddmin(&mut self, base: &Scenario) -> Scenario {
        let mut cur = base.clone();
        let with = |faults: Vec<TimedFault>| {
            let mut s = base.clone();
            s.faults = faults;
            s
        };
        if !cur.faults.is_empty() {
            let empty = with(Vec::new());
            if self.fails(&empty).is_some() {
                return empty;
            }
        }
        let mut n = 2usize;
        while cur.faults.len() >= 2 && self.runs < self.max_runs {
            let len = cur.faults.len();
            let chunk = len.div_ceil(n);
            let mut reduced = false;
            let mut start = 0;
            while start < len {
                let end = (start + chunk).min(len);
                let mut complement = cur.faults[..start].to_vec();
                complement.extend_from_slice(&cur.faults[end..]);
                let cand = with(complement);
                if self.fails(&cand).is_some() {
                    cur = cand;
                    n = (n - 1).max(2);
                    reduced = true;
                    break;
                }
                start = end;
            }
            if !reduced {
                if n >= len {
                    break;
                }
                n = (n * 2).min(len);
            }
        }
        if cur.faults.len() == 1 {
            let cand = with(Vec::new());
            if self.fails(&cand).is_some() {
                cur = cand;
            }
        }
        cur
    }
}

/// Shrink `sc`, which must fail. Returns `None` if it does not fail at all.
pub fn shrink(sc: &Scenario, max_runs: u32) -> Option<ShrinkReport> {
    let first = sim::run(sc);
    let kind = first.violation_kind()?;
    let mut sh = Shrinker {
        kind,
        runs: 1,
        max_runs,
    };
    let mut cur = sc.clone();
    let mut last = first.clone();

    // A failure found by an online invariant needs nothing after the moment it fired.
    let cut_horizon = |s: &mut Scenario, r: &RunReport| {
        if kind != ViolationKind::Linearizability {
            if let Some(v) = &r.violation {
                s.horizon_us = s.horizon_us.min(v.at_us + 1);
                s.faults.retain(|f| f.at_us <= v.at_us);
            }
        }
    };
    cut_horizon(&mut cur, &last);

    for round in 0..2 {
        cur = sh.ddmin(&cur);
        // Fewer clients, ops and keys, and a shorter run, while it still fails.
        let tries: Vec<Reducer> = vec![
            Box::new(|s| {
                (s.clients > 1).then(|| Scenario {
                    clients: s.clients - 1,
                    ..s.clone()
                })
            }),
            Box::new(|s| {
                (s.max_ops > 4).then(|| Scenario {
                    max_ops: s.max_ops / 2,
                    ..s.clone()
                })
            }),
            Box::new(|s| {
                (s.max_ops > 4).then(|| Scenario {
                    max_ops: s.max_ops * 3 / 4,
                    ..s.clone()
                })
            }),
            Box::new(|s| {
                (s.keys > 1).then(|| Scenario {
                    keys: s.keys - 1,
                    ..s.clone()
                })
            }),
            Box::new(|s| {
                (s.horizon_us > 1_000_000).then(|| {
                    let mut c = s.clone();
                    c.horizon_us = s.horizon_us * 3 / 4;
                    c.faults.retain(|f| f.at_us < c.horizon_us);
                    c
                })
            }),
            Box::new(|s| {
                (s.nodes > s.voters).then(|| {
                    let mut c = s.clone();
                    c.nodes -= 1;
                    let gone = c.nodes;
                    c.faults.retain(|f| !fault_mentions(f, gone));
                    c
                })
            }),
        ];
        let mut progress = true;
        while progress && sh.runs < sh.max_runs {
            progress = false;
            for t in &tries {
                while let Some(cand) = t(&cur) {
                    match sh.fails(&cand) {
                        Some(r) => {
                            cur = cand;
                            cut_horizon(&mut cur, &r);
                            progress = true;
                        }
                        None => break,
                    }
                }
            }
        }
        if round == 1 {
            break;
        }
    }
    if let Some(r) = sh.fails(&cur).or_else(|| Some(sim::run(&cur))) {
        last = r;
    }
    Some(ShrinkReport {
        kind,
        faults_before: sc.faults.len(),
        faults_after: cur.faults.len(),
        events_before: first.events,
        events_after: last.events,
        ops_before: first.history.ops.len() + first.history.txns.len(),
        ops_after: last.history.ops.len() + last.history.txns.len(),
        horizon_before_us: sc.horizon_us,
        horizon_after_us: cur.horizon_us,
        runs: sh.runs,
        minimal: cur,
    })
}

fn fault_mentions(f: &TimedFault, node: u8) -> bool {
    use crate::scenario::Fault::*;
    match &f.fault {
        Partition { groups } => groups.iter().any(|g| g.contains(&node)),
        Bridge { node: b, groups } | PartitionOnLead { node: b, groups } => {
            *b == node || groups.iter().any(|g| g.contains(&node))
        }
        Isolate { node: n }
        | Crash { node: n, .. }
        | Restart { node: n }
        | Drift { node: n, .. }
        | AddServer { node: n }
        | RemoveServer { node: n } => *n == node,
        Reconfigure { members } | Settle { down: members } => members.contains(&node),
        _ => false,
    }
}
