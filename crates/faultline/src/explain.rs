//! "Why it broke": a short story of a failing run, in plain words.
//!
//! From the recorded run it keeps only what explains the failure: the faults, every change of
//! leader (or VR primary), the client operations the checker names, and the violation itself.
//! At most [`MAX_BEATS`] beats, the last ones before the violation. A shrunk run fits whole.

use crate::check::ViolationKind;
use crate::scenario::{Protocol, Scenario};
use crate::sim::{self, LIN_BUDGET};
use serde::Serialize;
use std::collections::BTreeSet;

pub const MAX_BEATS: usize = 15;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Beat {
    pub t: u64,
    /// Index into the recording's steps, for seeking (the violation beat has none).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<u32>,
    pub kind: &'static str,
    pub text: String,
}

/// The story of `sc`'s failure, or an empty list when it passes.
pub fn explain(sc: &Scenario) -> Vec<Beat> {
    let (report, rec) = sim::run_recorded(sc, LIN_BUDGET);
    let Some(v) = report.violation.clone() else {
        return Vec::new();
    };
    let vr = sc.protocol == Protocol::Vr;
    let (leader, term) = if vr {
        ("primary", "view")
    } else {
        ("leader", "term")
    };

    // The operations the checker names.
    let mut ops: BTreeSet<u32> = BTreeSet::new();
    let txns = !report.history.txns.is_empty();
    if v.kind == ViolationKind::Linearizability {
        if let Some(crate::check::lin::LinResult::Violation(lv)) =
            report.lin.as_ref().map(|l| &l.result)
        {
            ops.insert(lv.stuck);
            // The last write that finished before the stuck op began: what it should have seen.
            let h = &report.history.ops;
            let call = h[lv.stuck as usize].call;
            if let Some(w) = lv
                .partial
                .iter()
                .map(|(id, _)| &h[*id as usize])
                .filter(|o| o.key == lv.key && o.value.is_some() && o.ret.is_some_and(|r| r < call))
                .max_by_key(|o| o.ret)
            {
                ops.insert(w.id);
            }
        }
    }
    if matches!(
        v.kind,
        ViolationKind::Isolation | ViolationKind::StrictSerializability
    ) {
        if let Some(a) = report.elle.as_ref().and_then(|e| e.anomalies.first()) {
            ops.extend(a.cycle.iter().map(|(t, _)| *t));
            for w in a.detail.split(|c: char| !c.is_ascii_alphanumeric()) {
                if let Some(id) = w.strip_prefix('T').and_then(|x| x.parse().ok()) {
                    ops.insert(id);
                }
            }
        }
    }

    // The story ends where the failure shows: at the violation, or for checker verdicts at the
    // last return among the operations involved.
    let end = if ops.is_empty() {
        v.at_us
    } else if txns {
        ops.iter()
            .filter_map(|&i| report.history.txns.get(i as usize))
            .map(|t| t.ret.unwrap_or(t.call))
            .max()
            .unwrap_or(v.at_us)
    } else {
        ops.iter()
            .filter_map(|&i| report.history.ops.get(i as usize))
            .map(|o| o.ret.unwrap_or(o.call))
            .max()
            .unwrap_or(v.at_us)
    };
    let mut beats = Vec::new();
    let mut views = rec.initial.clone();
    for (i, s) in rec.steps.iter().enumerate() {
        if s.t > end {
            break;
        }
        let step = Some(i as u32);
        match s.kind {
            "fault" => beats.push(Beat {
                t: s.t,
                step,
                kind: "fault",
                text: s.text.clone(),
            }),
            "invoke" | "reply" if s.op.is_some_and(|o| ops.contains(&o)) => {
                let id = s.op.unwrap() as usize;
                let text = if txns {
                    let t = &report.history.txns[id];
                    if s.kind == "invoke" {
                        format!(
                            "c{} starts transaction T{id}: {}",
                            t.client,
                            crate::sim::describe_op(&crate::kv::Op::Txn {
                                mops: t.mops.clone(),
                                cont: false
                            })
                        )
                    } else {
                        let reads: Vec<String> = t
                            .results
                            .iter()
                            .flatten()
                            .map(|l| crate::check::elle::show(l))
                            .collect();
                        format!(
                            "c{} hears back on T{id}: read {}",
                            t.client,
                            reads.join(", ")
                        )
                    }
                } else {
                    let o = &report.history.ops[id];
                    if s.kind == "invoke" {
                        format!(
                            "c{} asks: {}",
                            o.client,
                            s.text.split(" invokes ").nth(1).unwrap_or(&s.text)
                        )
                    } else {
                        let out = match &o.output {
                            Some(Some(x)) => format!("{} = \"{x}\"", o.key),
                            Some(None) => format!("{} is empty", o.key),
                            None => "ok".into(),
                        };
                        format!(
                            "{} answers c{} (op #{id}): {out}",
                            s.text.split(' ').next().unwrap_or(""),
                            o.client
                        )
                    }
                };
                beats.push(Beat {
                    t: s.t,
                    step,
                    kind: if s.kind == "invoke" { "call" } else { "return" },
                    text,
                });
            }
            _ => {}
        }
        for (n, view) in &s.nodes {
            let before = views[*n as usize];
            // NodeView: [up, role, term, ...]; role 2 is leader.
            if view[1] == 2 && (before[1] != 2 || before[2] != view[2]) {
                beats.push(Beat {
                    t: s.t,
                    step,
                    kind: "leader",
                    text: format!("n{n} becomes {leader} of {term} {}", view[2]),
                });
            }
            views[*n as usize] = *view;
        }
    }
    // Keep every operation beat, then the latest faults and leader changes that fit.
    let room = (MAX_BEATS - 1).saturating_sub(beats.iter().filter(|b| is_op(b)).count());
    let others: Vec<usize> = (0..beats.len()).filter(|&i| !is_op(&beats[i])).collect();
    let drop: BTreeSet<usize> = others[..others.len().saturating_sub(room)]
        .iter()
        .copied()
        .collect();
    let mut i = 0;
    beats.retain(|_| {
        i += 1;
        !drop.contains(&(i - 1))
    });
    beats.truncate(MAX_BEATS - 1);
    beats.push(Beat {
        t: end,
        step: None,
        kind: "violation",
        text: format!("{}: {}", violation_name(v.kind), v.detail),
    });
    beats
}

fn is_op(b: &Beat) -> bool {
    b.kind == "call" || b.kind == "return"
}

fn violation_name(k: ViolationKind) -> &'static str {
    match k {
        ViolationKind::ElectionSafety => "Two leaders in one term",
        ViolationKind::StateMachineSafety => "Two nodes applied different entries at one index",
        ViolationKind::Linearizability => "No single copy of the data explains what clients saw",
        ViolationKind::Isolation => "The transactions are not serializable",
        ViolationKind::StrictSerializability => {
            "A transaction missed one that had finished before it began"
        }
        ViolationKind::LeaderCompleteness => "A new leader lacked an entry already applied",
        ViolationKind::Liveness => "The faults ended, but the cluster stopped making progress",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bugs::Bug;
    use crate::scenario::FaultProfile;

    #[test]
    fn stale_read_story_names_the_leaders_the_missed_write_and_the_read() {
        let sc = Scenario::random(5, &FaultProfile::for_bug(Some(Bug::StaleLeaderRead)));
        let min = crate::shrink::shrink(&sc, 400).unwrap().minimal;
        let beats = explain(&min);
        assert!(beats.len() <= MAX_BEATS);
        assert_eq!(beats.last().unwrap().kind, "violation");
        let leaders = beats.iter().filter(|b| b.kind == "leader").count();
        assert!(leaders >= 2, "{beats:#?}");
        // The missed write returns before the stale read is even called, and the read returns last.
        let returns: Vec<usize> = (0..beats.len())
            .filter(|&i| beats[i].kind == "return")
            .collect();
        let read_call = beats
            .iter()
            .position(|b| b.kind == "call" && b.text.contains("get"))
            .unwrap();
        assert!(returns.iter().any(|&i| i < read_call), "{beats:#?}");
        assert!(
            beats[*returns.last().unwrap()].text.contains('='),
            "{beats:#?}"
        );
    }

    #[test]
    fn passing_runs_have_no_story() {
        let sc = Scenario::random(5, &FaultProfile::default());
        assert!(explain(&sc).is_empty());
    }
}
