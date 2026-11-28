//! `faultline` command line: run one scenario, sweep many seeds, shrink a failure, benchmark.

use faultline::bugs::Bug;
use faultline::scenario::{FaultProfile, Scenario};
use faultline::shrink::shrink;
use faultline::sim::{self, Verdict};
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

const USAGE: &str = "\
faultline: break a Raft cluster on purpose and prove whether it stayed correct

USAGE:
  faultline run    --seed N [--profile P] [--bug B] [--json]
  faultline sweep  --seeds A..B [--profile P] [--bug B|all|none] [--shrink K] [--out FILE]
  faultline shrink --seed N [--profile P] [--bug B] [--max-runs R]
  faultline bench  [--seeds A..B]
  faultline fingerprints [--seeds A..B]   (one line per seed: seed, fingerprint, events)

PROFILES: mixed (default), membership, lease, calm, out_of_model
BUGS:     vote_not_persisted ack_before_fsync commit_prior_term stale_leader_read
          lease_from_ack stale_snapshot no_dedup eager_config";

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn seeds(args: &[String], default: (u64, u64)) -> (u64, u64) {
    match arg(args, "--seeds") {
        Some(s) => {
            let (a, b) = s.split_once("..").expect("--seeds A..B");
            (a.parse().unwrap(), b.parse().unwrap())
        }
        None => default,
    }
}

fn bug_arg(args: &[String]) -> Option<Bug> {
    arg(args, "--bug").map(|b| Bug::from_name(&b).unwrap_or_else(|| panic!("unknown bug {b}")))
}

/// The profile for a run: the named profile, adjusted so the bug (if any) is reachable.
fn profile(args: &[String], bug: Option<Bug>) -> FaultProfile {
    let name = arg(args, "--profile");
    let mut p = match &name {
        Some(n) => FaultProfile::named(n).unwrap_or_else(|| panic!("unknown profile {n}")),
        None => FaultProfile::for_bug(bug),
    };
    if let Some(b) = bug {
        let tuned = FaultProfile::for_bug(Some(b));
        p.bugs = tuned.bugs;
        if name.is_none() {
            p = tuned;
        }
    }
    p
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("run") => cmd_run(&args),
        Some("sweep") => cmd_sweep(&args),
        Some("shrink") => cmd_shrink(&args),
        Some("bench") => cmd_bench(&args),
        Some("fingerprints") => cmd_fingerprints(&args),
        _ => println!("{USAGE}"),
    }
}

fn cmd_run(args: &[String]) {
    let seed: u64 = arg(args, "--seed").map_or(1, |s| s.parse().unwrap());
    let bug = bug_arg(args);
    let s = Scenario::random(seed, &profile(args, bug));
    let r = sim::run(&s);
    if args.iter().any(|a| a == "--json") {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({"scenario": s, "report": r})).unwrap()
        );
        return;
    }
    println!(
        "seed {seed}: {:?}  fingerprint {}  events {}  ops {} ok / {} unknown  faults {}",
        r.verdict,
        r.fingerprint,
        r.events,
        r.ops_completed,
        r.ops_unknown,
        s.faults.len()
    );
    if let Some(v) = &r.violation {
        println!("  {}: {}", v.kind.name(), v.detail);
    }
    if let Some(o) = &r.out_of_model {
        println!("  outside the fault model: {o}");
    }
}

fn cmd_shrink(args: &[String]) {
    let seed: u64 = arg(args, "--seed").map_or(1, |s| s.parse().unwrap());
    let bug = bug_arg(args);
    let max_runs: u32 = arg(args, "--max-runs").map_or(400, |s| s.parse().unwrap());
    let s = Scenario::random(seed, &profile(args, bug));
    match shrink(&s, max_runs) {
        None => println!("seed {seed} does not fail; nothing to shrink"),
        Some(r) => println!("{}", serde_json::to_string_pretty(&r).unwrap()),
    }
}

#[derive(Default, Clone, Serialize)]
struct SeedResult {
    seed: u64,
    verdict: Option<Verdict>,
    kind: Option<&'static str>,
    events: u64,
    at_us: u64,
    ops: usize,
    out_of_model: bool,
}

/// Run `seeds` in parallel; results come back ordered by seed.
fn par_run(lo: u64, hi: u64, p: &FaultProfile) -> (Vec<SeedResult>, f64) {
    let threads = std::thread::available_parallelism().map_or(2, |n| n.get());
    let next = AtomicU64::new(lo);
    let out = Mutex::new(Vec::with_capacity((hi - lo) as usize));
    let start = Instant::now();
    std::thread::scope(|sc| {
        for _ in 0..threads {
            sc.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= hi {
                    break;
                }
                let s = Scenario::random(seed, p);
                let r = sim::run(&s);
                let res = SeedResult {
                    seed,
                    verdict: Some(r.verdict),
                    kind: r.violation.as_ref().map(|v| v.kind.name()),
                    events: r.events,
                    at_us: r.violation.as_ref().map_or(r.end_us, |v| v.at_us),
                    ops: r.history.ops.len(),
                    out_of_model: r.out_of_model.is_some(),
                };
                out.lock().unwrap().push(res);
            });
        }
    });
    let mut v = out.into_inner().unwrap();
    v.sort_by_key(|r| r.seed);
    (v, start.elapsed().as_secs_f64())
}

fn median(mut v: Vec<u64>) -> Option<u64> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    Some(v[v.len() / 2])
}

#[derive(Serialize)]
struct ShrinkSample {
    seed: u64,
    faults_before: usize,
    faults_after: usize,
    events_before: u64,
    events_after: u64,
    ops_before: usize,
    ops_after: usize,
    runs: u32,
}

#[derive(Serialize)]
struct Summary {
    bug: Option<&'static str>,
    profile: String,
    runs: usize,
    failed: usize,
    unknown: usize,
    out_of_model: usize,
    catch_rate: f64,
    by_kind: BTreeMap<&'static str, usize>,
    median_events_to_catch: Option<u64>,
    median_sim_ms_to_catch: Option<u64>,
    first_failing_seeds: Vec<u64>,
    events: u64,
    ops: usize,
    wall_seconds: f64,
    events_per_second: u64,
    shrink: Vec<ShrinkSample>,
}

fn summarise(
    bug: Option<Bug>,
    p: &FaultProfile,
    pname: &str,
    lo: u64,
    hi: u64,
    shrink_k: usize,
) -> Summary {
    let (res, secs) = par_run(lo, hi, p);
    let failed: Vec<&SeedResult> = res
        .iter()
        .filter(|r| r.verdict == Some(Verdict::Fail))
        .collect();
    let mut by_kind = BTreeMap::new();
    for r in &failed {
        *by_kind.entry(r.kind.unwrap_or("?")).or_insert(0) += 1;
    }
    let events: u64 = res.iter().map(|r| r.events).sum();
    let mut shrinks = Vec::new();
    for r in failed.iter().take(shrink_k) {
        let s = Scenario::random(r.seed, p);
        if let Some(sr) = shrink(&s, 300) {
            shrinks.push(ShrinkSample {
                seed: r.seed,
                faults_before: sr.faults_before,
                faults_after: sr.faults_after,
                events_before: sr.events_before,
                events_after: sr.events_after,
                ops_before: sr.ops_before,
                ops_after: sr.ops_after,
                runs: sr.runs,
            });
        }
    }
    Summary {
        bug: bug.map(Bug::name),
        profile: pname.to_string(),
        runs: res.len(),
        failed: failed.len(),
        unknown: res
            .iter()
            .filter(|r| r.verdict == Some(Verdict::Unknown))
            .count(),
        out_of_model: res.iter().filter(|r| r.out_of_model).count(),
        catch_rate: failed.len() as f64 / res.len().max(1) as f64,
        by_kind,
        median_events_to_catch: median(failed.iter().map(|r| r.events).collect()),
        median_sim_ms_to_catch: median(failed.iter().map(|r| r.at_us / 1000).collect()),
        first_failing_seeds: failed.iter().take(10).map(|r| r.seed).collect(),
        events,
        ops: res.iter().map(|r| r.ops).sum(),
        wall_seconds: secs,
        events_per_second: (events as f64 / secs.max(1e-9)) as u64,
        shrink: shrinks,
    }
}

fn cmd_sweep(args: &[String]) {
    let (lo, hi) = seeds(args, (0, 200));
    let shrink_k: usize = arg(args, "--shrink").map_or(0, |s| s.parse().unwrap());
    let which = arg(args, "--bug").unwrap_or_else(|| "none".into());
    let bugs: Vec<Option<Bug>> = match which.as_str() {
        "none" => vec![None],
        "all" => Bug::ALL.iter().map(|b| Some(*b)).collect(),
        b => vec![Some(
            Bug::from_name(b).unwrap_or_else(|| panic!("unknown bug {b}")),
        )],
    };
    let mut out = Vec::new();
    for bug in bugs {
        let p = profile(args, bug);
        let pname = arg(args, "--profile").unwrap_or_else(|| "for_bug".into());
        let s = summarise(bug, &p, &pname, lo, hi, shrink_k);
        eprintln!(
            "{:<20} {:>6} runs  {:>6} failed ({:>5.1}%)  {:>4} unknown  {:>9} events/s",
            s.bug.unwrap_or("correct build"),
            s.runs,
            s.failed,
            s.catch_rate * 100.0,
            s.unknown,
            s.events_per_second
        );
        out.push(s);
    }
    let json = serde_json::to_string_pretty(&out).unwrap();
    match arg(args, "--out") {
        Some(f) => std::fs::write(f, json).unwrap(),
        None => println!("{json}"),
    }
}

fn cmd_bench(args: &[String]) {
    let (lo, hi) = seeds(args, (0, 50));
    let p = FaultProfile::default();
    let start = Instant::now();
    let mut events = 0;
    for seed in lo..hi {
        let mut w = sim::World::new(&Scenario::random(seed, &p));
        w.run_to_end();
        events += w.events();
    }
    let sim_secs = start.elapsed().as_secs_f64();
    let start = Instant::now();
    for seed in lo..hi {
        let _ = sim::run(&Scenario::random(seed, &p));
    }
    let total = start.elapsed().as_secs_f64();
    println!(
        "{} scenarios, {} events: simulation {:.0} events/s single-threaded; with checking {:.1} scenarios/s",
        hi - lo,
        events,
        events as f64 / sim_secs,
        (hi - lo) as f64 / total
    );
}

fn cmd_fingerprints(args: &[String]) {
    let (lo, hi) = seeds(args, (0, 24));
    for seed in lo..hi {
        // Alternate profiles so every fault kind and both read modes are covered.
        let name = ["mixed", "membership", "lease"][(seed % 3) as usize];
        let s = Scenario::random(seed, &FaultProfile::named(name).unwrap());
        let mut w = sim::World::new(&s);
        w.run_to_end();
        println!("{seed} {name} {:016x} {}", w.fingerprint(), w.events());
    }
}
