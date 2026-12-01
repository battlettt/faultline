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
    let (leader, term) = match sc.protocol {
        Protocol::Vr => ("primary", "view"),
        Protocol::Paxos => ("leader", "ballot"),
        Protocol::Raft => ("leader", "term"),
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

    // Liveness: the first op that never completed.
    let live = v.kind == ViolationKind::Liveness;
    if live {
        if let Some(id) = v
            .detail
            .strip_prefix("op #")
            .and_then(|r| r.split(',').next())
            .and_then(|x| x.parse().ok())
        {
            ops.insert(id);
        }
    }
    let settled = sc
        .faults
        .iter()
        .find(|f| matches!(f.fault, crate::scenario::Fault::Settle { .. }))
        .map(|f| f.at_us);

    // The story ends where the failure shows: at the violation, or for checker verdicts at the
    // last return among the operations involved. A liveness failure shows only at the end.
    let end = if ops.is_empty() || live {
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
    let snaps = v.kind == ViolationKind::StateMachineSafety && v.detail.contains("snapshot");
    let mut beats = Vec::new();
    let mut views = rec.initial.clone();
    // After the settle: elections started (a node turns candidate in a new term) and won.
    let (mut started, mut won, mut terms) = (0u32, 0u32, (u64::MAX, 0u64));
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
            if live && settled.is_some_and(|at| s.t >= at) {
                let fresh = before[1] != view[1] || before[2] != view[2];
                if view[1] == 1 && fresh {
                    started += 1;
                    terms = (terms.0.min(view[2] as u64), terms.1.max(view[2] as u64));
                }
                if view[1] == 2 && fresh {
                    won += 1;
                }
            }
            // NodeView: [up, role, term, ...]; role 2 is leader.
            if view[1] == 2 && (before[1] != 2 || before[2] != view[2]) {
                beats.push(Beat {
                    t: s.t,
                    step,
                    kind: "leader",
                    text: format!("n{n} becomes {leader} of {term} {}", view[2]),
                });
            }
            // When snapshots disagree: each snapshot a node installs from a leader.
            if snaps && view[0] == 1 && view[5] > before[5] && view[9] & (1 << 32) != 0 {
                beats.push(Beat {
                    t: s.t,
                    step,
                    kind: "snapshot",
                    text: format!("n{n} installs a snapshot up to index {}", view[5]),
                });
            }
            // A leader's learner catch-up (config bits 16 and up) starting and ending.
            if view[1] == 2 && before[1] == 2 && before[2] == view[2] {
                let (was, now) = (before[9] >> 16, view[9] >> 16);
                if was != now {
                    let text = if now != 0 {
                        format!(
                            "n{n} starts catching n{} up as a learner",
                            now.trailing_zeros()
                        )
                    } else {
                        let l = was.trailing_zeros();
                        if view[9] & (1 << l) != 0 {
                            format!("n{l} has caught up; n{n} makes it a voter")
                        } else {
                            format!("n{n} stops catching n{l} up")
                        }
                    };
                    beats.push(Beat {
                        t: s.t,
                        step,
                        kind: "leader",
                        text,
                    });
                }
            }
            views[*n as usize] = *view;
        }
    }
    // Keep every operation beat, then the latest faults and leader changes that fit.
    // Slots kept for the closing beats: the violation, and for liveness the election summary.
    let reserve = if live { 2 } else { 1 };
    let room = (MAX_BEATS - reserve).saturating_sub(beats.iter().filter(|b| is_op(b)).count());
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
    beats.truncate(MAX_BEATS - reserve);
    if live {
        if let Some(at) = settled {
            let text = match (started, won) {
                (0, 0) => "After the faults ended, no node started an election".to_string(),
                (_, 0) => format!(
                    "After the faults ended: {started} candidacies across {term}s {} to {}, and no {leader} won",
                    terms.0, terms.1
                ),
                _ => format!(
                    "After the faults ended: {started} candidacies, {won} won; progress still stopped"
                ),
            };
            beats.push(Beat {
                t: end.max(at),
                step: None,
                kind: "leader",
                text,
            });
        }
    }
    beats.push(Beat {
        t: end,
        step: None,
        kind: "violation",
        text: format!(
            "{}: {}",
            if snaps {
                "Two snapshots of one index hold different states"
            } else {
                violation_name(v.kind)
            },
            v.detail
        ),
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

    /// A liveness story names the op that never completed and what the elections after the
    /// settle came to.
    #[test]
    fn liveness_story_names_the_stuck_op_and_the_failed_elections() {
        let sc = Scenario::random(3, &FaultProfile::for_bug(Some(Bug::FixedElectionTimeout)));
        let beats = explain(&sc);
        assert!(beats.len() <= MAX_BEATS);
        assert_eq!(beats.last().unwrap().kind, "violation");
        assert!(beats.iter().any(|b| b.kind == "call"), "{beats:#?}");
        let summary = &beats[beats.len() - 2];
        assert!(summary.text.contains("no leader won"), "{beats:#?}");
    }

    /// Snapshots in parts mixed up: the story shows the installs and names the snapshots.
    #[test]
    fn mixed_snapshot_story_shows_the_installs() {
        let mut sc = Scenario::random(1, &FaultProfile::for_bug(Some(Bug::SnapshotChunksMixed)));
        sc.bugs = crate::bugs::BugSet::only(Bug::SnapshotChunksMixed);
        let beats = explain(&sc);
        let last = beats.last().unwrap();
        assert!(last.text.starts_with("Two snapshots"), "{beats:#?}");
        assert!(beats.iter().any(|b| b.kind == "snapshot"), "{beats:#?}");
    }

    /// The aimed membership fault names the leader it removes and then cuts off.
    #[test]
    fn removed_leader_story_names_the_leader() {
        let sc = Scenario::random(3, &FaultProfile::for_bug(Some(Bug::RemovedNeverCampaigns)));
        let beats = explain(&sc);
        assert_eq!(beats.last().unwrap().kind, "violation");
        let rm = beats
            .iter()
            .position(|b| b.text.starts_with("the leader (n") && b.text.contains("without itself"))
            .unwrap_or_else(|| panic!("{beats:#?}"));
        assert!(
            beats[rm + 1].text.starts_with("isolate the leader (n"),
            "{beats:#?}"
        );
    }

    /// A transfer names the old leader, and the story ends on the lost write.
    #[test]
    fn transfer_story_names_the_leader_that_hands_over() {
        let sc = Scenario::random(31, &FaultProfile::for_bug(Some(Bug::TransferForcesVote)));
        let beats = explain(&sc);
        assert_eq!(beats.last().unwrap().kind, "violation");
        assert!(
            beats
                .iter()
                .any(|b| b.text.starts_with("the leader (n") && b.text.contains("hands over to n")),
            "{beats:#?}"
        );
    }

    /// The old leader keeps its lease after handing over: the story shows the cut-off leader
    /// and the read it answered.
    #[test]
    fn kept_lease_story_isolates_the_leader_that_handed_over() {
        let sc = Scenario::random(61, &FaultProfile::for_bug(Some(Bug::TransferKeepsLease)));
        let beats = explain(&sc);
        assert_eq!(beats.last().unwrap().kind, "violation");
        assert!(
            beats
                .iter()
                .any(|b| b.text.contains("the leader that handed over")),
            "{beats:#?}"
        );
    }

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
    fn learner_story_shows_the_catch_up() {
        let sc = Scenario::random(122, &FaultProfile::for_bug(Some(Bug::LearnerCounts)));
        let beats = explain(&sc);
        assert_eq!(beats.last().unwrap().kind, "violation");
        assert!(
            beats.iter().any(|b| b.text.contains("as a learner")),
            "{beats:?}"
        );
    }

    #[test]
    fn corruption_story_names_the_damaged_entry() {
        let sc = Scenario::random(6, &FaultProfile::for_bug(Some(Bug::CorruptTruncates)));
        let beats = explain(&sc);
        assert_eq!(beats.last().unwrap().kind, "violation");
        assert!(
            beats.iter().any(|b| b.text.contains("damaged)")),
            "{beats:?}"
        );
    }

    #[test]
    fn passing_runs_have_no_story() {
        let sc = Scenario::random(5, &FaultProfile::default());
        assert!(explain(&sc).is_empty());
    }
}
