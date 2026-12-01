//! Bug hunting strategies, compared on equal budgets.
//!
//! - `Random`: fresh `Scenario::random` seeds, the v1 baseline.
//! - `Swarm`: each run draws its own subset of fault kinds and fault density.
//! - `Pct`: the bug's profile plus 1 to 3 stalls that make one node's messages fall behind.
//! - `Coverage`: a corpus of scenarios that reached new abstract transitions; most runs mutate a
//!   corpus entry, one in four starts fresh from a swarm profile.

use super::coverage::Bitmap;
use super::mutate::mutate;
use crate::bugs::Bug;
use crate::replica::Replica;
use crate::rng::Rng;
use crate::scenario::Protocol;
use crate::scenario::{FaultProfile, Scenario};
use crate::sim::{Sim, Verdict, LIN_BUDGET};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    Random,
    Swarm,
    Pct,
    Coverage,
}

impl Strategy {
    pub const ALL: [Strategy; 4] = [
        Strategy::Random,
        Strategy::Swarm,
        Strategy::Pct,
        Strategy::Coverage,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Strategy::Random => "random",
            Strategy::Swarm => "swarm",
            Strategy::Pct => "pct",
            Strategy::Coverage => "coverage",
        }
    }

    pub fn from_name(s: &str) -> Option<Strategy> {
        Strategy::ALL.into_iter().find(|x| x.name() == s)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct HuntResult {
    /// 1-based run number of the first failure, if any.
    pub runs_to_first_catch: Option<u32>,
    pub catches: u32,
    pub runs: u32,
    /// Corpus size at the end (coverage strategy only).
    pub corpus: u32,
    /// Coverage bits reached (every strategy measures it, so they can be compared).
    pub coverage: u32,
    pub kinds: BTreeMap<&'static str, u32>,
    /// The first failing scenario, for replay and shrinking.
    #[serde(skip)]
    pub first: Option<Scenario>,
}

/// Run one scenario with coverage on. Returns (failed, violation kind, coverage).
fn judge(sc: &Scenario) -> (bool, Option<&'static str>, Bitmap) {
    match sc.protocol {
        Protocol::Raft => judge_with::<crate::raft::Node>(sc),
        Protocol::Vr => judge_with::<crate::vr::VrReplica>(sc),
        Protocol::Paxos => judge_with::<crate::paxos::PaxosReplica>(sc),
    }
}

fn judge_with<R: Replica>(sc: &Scenario) -> (bool, Option<&'static str>, Bitmap) {
    let mut w = Sim::<R>::new(sc);
    w.with_coverage();
    w.run_to_end();
    let r = w.finish(LIN_BUDGET);
    let cov = w.coverage().cloned().unwrap_or_default();
    (
        r.verdict == Verdict::Fail,
        r.violation.as_ref().map(|v| v.kind.name()),
        cov,
    )
}

/// Hunt `bug` (or check the correct build with `None`) for `budget` runs. `trial` seeds every
/// random choice, so a hunt is reproducible and trials are independent.
pub fn hunt(bug: Option<Bug>, strategy: Strategy, budget: u32, trial: u64) -> HuntResult {
    let base = FaultProfile::for_bug(bug);
    let mut rng = Rng::new(trial).fork(0x4B17 + strategy as u64);
    let mut global = Bitmap::default();
    let mut corpus: Vec<Scenario> = Vec::new();
    // For each corpus entry, the bits it set; and how many runs hit each bit. Entries whose bits
    // are rare get picked more often (a cheap version of AFL's favoured inputs).
    let mut entry_bits: Vec<Vec<u16>> = Vec::new();
    let mut hits = vec![0u32; 1 << 16];
    let mutate_profile = FaultProfile {
        pct: true,
        ..base.clone()
    };
    let mut out = HuntResult::default();
    for i in 0..budget {
        // Seeds of different trials never overlap.
        let seed = (trial << 32) | i as u64;
        let sc = match strategy {
            Strategy::Random => Scenario::random(seed, &base),
            Strategy::Swarm => Scenario::random(seed, &FaultProfile::swarm(seed, &base)),
            Strategy::Pct => Scenario::random(
                seed,
                &FaultProfile {
                    pct: true,
                    ..base.clone()
                },
            ),
            Strategy::Coverage => {
                if corpus.is_empty() || rng.below(4) == 0 {
                    Scenario::random(seed, &FaultProfile::swarm(seed, &base))
                } else {
                    let a = &corpus[pick_rare(&entry_bits, &hits, &mut rng)];
                    let b = &corpus[rng.below(corpus.len() as u64) as usize];
                    mutate(a, Some(b), &mutate_profile, &mut rng)
                }
            }
        };
        let (failed, kind, cov) = judge(&sc);
        out.runs += 1;
        if failed {
            out.catches += 1;
            *out.kinds.entry(kind.unwrap_or("?")).or_insert(0) += 1;
            if out.runs_to_first_catch.is_none() {
                out.runs_to_first_catch = Some(i + 1);
                out.first = Some(sc.clone());
            }
        }
        let new = global.merge_new(&cov);
        if strategy == Strategy::Coverage {
            let bits = cov.ones();
            for &b in &bits {
                hits[b as usize] += 1;
            }
            if new > 0 && !failed {
                corpus.push(sc);
                entry_bits.push(bits);
            }
        }
    }
    out.corpus = corpus.len() as u32;
    out.coverage = global.count();
    out
}

/// Tournament of 6: the entry whose bits were hit least often overall.
fn pick_rare(entry_bits: &[Vec<u16>], hits: &[u32], rng: &mut Rng) -> usize {
    let score = |i: usize| -> f64 {
        entry_bits[i]
            .iter()
            .map(|&b| 1.0 / hits[b as usize].max(1) as f64)
            .sum()
    };
    let mut best = rng.below(entry_bits.len() as u64) as usize;
    let mut best_s = score(best);
    for _ in 0..5 {
        let c = rng.below(entry_bits.len() as u64) as usize;
        let cs = score(c);
        if cs > best_s {
            best = c;
            best_s = cs;
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::mutate::is_valid;
    use crate::sim::run;

    #[test]
    fn mutants_are_valid_scenarios() {
        let p = FaultProfile::default();
        let mut rng = Rng::new(9);
        for s in 0..300 {
            let a = Scenario::random(s, &p);
            let b = Scenario::random(s + 1000, &p);
            let m = mutate(&mutate(&a, Some(&b), &p, &mut rng), Some(&a), &p, &mut rng);
            assert!(is_valid(&m), "seed {s}");
            if s % 20 == 0 {
                let r = run(&Scenario { max_ops: 200, ..m });
                assert_ne!(
                    r.verdict,
                    Verdict::Fail,
                    "a mutant of the correct build failed, seed {s}"
                );
            }
        }
    }

    #[test]
    fn hunt_is_reproducible() {
        let a = hunt(Some(Bug::NoDedup), Strategy::Coverage, 60, 3);
        let b = hunt(Some(Bug::NoDedup), Strategy::Coverage, 60, 3);
        assert_eq!(a, b);
        assert!(a.catches > 0);
        assert!(a.corpus > 0);
    }

    /// The hunt runs the protocol the bug's profile names: before v4 it always built a Raft
    /// world, so a VR bug could never be caught.
    #[test]
    fn hunting_a_vr_bug_runs_vr() {
        let r = hunt(Some(Bug::VrSkipRecovery), Strategy::Random, 20, 0);
        assert!(r.catches > 10, "{} catches", r.catches);
    }

    #[test]
    fn correct_build_survives_every_strategy() {
        for s in Strategy::ALL {
            let r = hunt(None, s, 40, 1);
            assert_eq!(r.catches, 0, "{}", s.name());
        }
    }
}
