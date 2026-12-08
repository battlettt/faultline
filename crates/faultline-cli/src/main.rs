//! `faultline` command line: run one scenario, sweep many seeds, shrink a failure, benchmark.

use faultline::bugs::Bug;
use faultline::scenario::{FaultProfile, Protocol, Scenario};
use faultline::shrink::shrink;
use faultline::sim::{self, Verdict};
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

const USAGE: &str = "\
faultline: break a Raft (or VR, or Multi-Paxos) cluster on purpose and prove whether it stayed correct

USAGE:
  faultline run   [--events]  --seed N [--profile P] [--protocol raft|vr|paxos] [--bug B] [--json] | --scenario FILE
  faultline sweep  --seeds A..B [--profile P] [--protocol raft|vr|paxos] [--bug B|all|none] [--shrink K] [--out FILE]
  faultline shrink --seed N [--profile P] [--bug B] [--max-runs R]
  faultline bench  [--seeds A..B]
  faultline fingerprints [--seeds A..B]   (one line per seed: seed, profile, fingerprint, events)
  faultline mc     [--protocol raft|vr|paxos] [--bug B|none|all] [--nodes N] [--max-term T]
                   [--proposals P] [--crashes C] [--drops D] [--dups U] [--max-msgs M]
                   [--prevote] [--joint] [--voters V] [--reconfigs R] [--max-states S] [--out FILE]   (--drops 255: any message may be lost)
                   [--progress K]   (from every state, stop the faults; K fair steps must apply something new)
                   [--transfers X]   (leadership transfers a leader may start)
                   [--reads K]   (reads a client may send a leader; each must see every write applied before it began)
                   [--follower-reads]   (followers answer reads; reads go to any node)
                   [--max-round R]   (with reads: a leader sends heartbeats only below round R)
                   [--learners]   (with --reconfigs: a leader adds a spare, which catches up as a learner first)
                   [--corruptions K]   (a crashed server's disk may damage one synced log entry, K times)
                   [--snapshot-parts P]   (snapshots go in P parts, one per ack)
                   [--threads N]   (workers; default every core; the result does not depend on N)
  faultline check  FILE [--keyed] [--initial V] [--budget N]   (judge a history from any system: Jepsen EDN,
                   JSON or log lines; exit code 0 correct, 1 wrong, 2 undecided or unreadable)
  faultline hunt   --strategy random|swarm|pct|coverage|all --bug B|all [--budget N] [--trials K] [--out FILE]

PROFILES: mixed (default), membership, joint, lease, txn, vr, vr_snapshots, paxos, paxos_membership, paxos_membership_liveness, paxos_corruption, paxos_corruption_liveness, vr_membership, vr_membership_liveness, prevote, liveness, liveness_prevote, liveness_one_way, joint_liveness, joint_liveness_prevote, transfer, lease_transfer, follower_reads, leader_restart, learners, corruption, sessions, clock_steps, snapshot_parts, one_way, combined, combined_lease, churn, late, leads_twice, echo, echo_lead, old_entries, leftovers, calm, out_of_model
BUGS:     vote_not_persisted ack_before_fsync commit_prior_term stale_leader_read
          lease_from_ack stale_snapshot no_dedup eager_config
          txn_read_at_receipt txn_split_apply txn_follower_read vr_skip_recovery
          prevote_as_vote vr_truncate_on_prepare joint_single_majority
          commit_needs_all vr_view_change_needs_all fixed_election_timeout
          removed_never_campaigns transfer_forces_vote transfer_keeps_lease follower_read_no_wait
          stale_round_echo learner_counts corrupt_truncates
          session_expiry_local_clock lease_wall_clock
          snapshot_chunks_mixed no_check_quorum paxos_forget_promise paxos_first_value
          paxos_stale_learn paxos_promise_offset paxos_transfer_skips_phase1
          vr_dvc_log_len paxos_config_skips_phase1 paxos_damaged_promises
          vr_epoch_before_commit";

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
    if let Some(pr) = arg(args, "--protocol") {
        p.protocol = Protocol::from_name(&pr).unwrap_or_else(|| panic!("unknown protocol {pr}"));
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
        Some("hunt") => cmd_hunt(&args),
        Some("mc") => cmd_mc(&args),
        Some("check") => cmd_check(&args),
        _ => println!("{USAGE}"),
    }
}

/// Judge a history recorded from any system (see `check::import` for the formats).
fn cmd_check(args: &[String]) {
    use faultline::check::{core, elle, import, lin};
    let fail = |m: String| -> ! {
        eprintln!("{m}");
        std::process::exit(2)
    };
    let Some(file) = args.get(1) else {
        fail("faultline check FILE".into())
    };
    let text = std::fs::read_to_string(file).unwrap_or_else(|e| fail(format!("{file}: {e}")));
    let keyed = args.iter().any(|a| a == "--keyed");
    let initial = arg(args, "--initial");
    let budget = arg(args, "--budget").map_or(100_000_000, |b| {
        b.parse().unwrap_or_else(|_| fail("--budget N".into()))
    });
    let h = import::parse(&text, keyed, initial.as_deref())
        .unwrap_or_else(|e| fail(format!("{file}: {e}")));
    let at = |id: u32| format!("line {}", h.lines[id as usize]);
    if !h.history.txns.is_empty() {
        let r = elle::check(&h.history);
        println!("{} transactions, {} dependencies", r.txns, r.edges);
        if r.ok() {
            println!("strictly serializable: no anomaly found");
            return;
        }
        for a in &r.anomalies {
            println!(
                "{} ({} found): {}",
                a.kind.name(),
                r.counts[&a.kind],
                a.detail
            );
            for (t, e) in &a.cycle {
                println!("  T{t} ({}) {e:?}", at(*t));
            }
        }
        std::process::exit(1);
    }
    let r = lin::check(&h.history, budget);
    println!(
        "{} operations on {} keys, {} known to have failed, {} search steps",
        r.ops, r.keys, h.failed, r.steps
    );
    match r.result {
        lin::LinResult::Ok => println!("linearizable"),
        lin::LinResult::Unknown { key } => fail(format!(
            "undecided: the search for {key} ran out of steps (--budget)"
        )),
        lin::LinResult::Violation(v) => {
            println!("not linearizable: {}", v.key);
            println!("the longest order that works ends with:");
            let n = v.partial.len();
            for (id, value) in v.partial.iter().skip(n.saturating_sub(5)) {
                let value = value.as_deref().unwrap_or("nil");
                println!("  {}: then the value is {value}", at(*id));
            }
            println!(
                "nothing explains the call on {}, answered on line {}",
                at(v.stuck),
                h.ends[v.stuck as usize]
            );
            if let Some(c) = core::core(&h.history, &v.key, budget) {
                let needed: Vec<_> = c.iter().filter(|o| o.ret.is_some()).collect();
                println!(
                    "these {} answers are enough to make it wrong:",
                    needed.len()
                );
                for o in needed {
                    println!("  {}, answered on line {}", at(o.id), h.ends[o.id as usize]);
                }
            }
            std::process::exit(1);
        }
    }
}

fn cmd_run(args: &[String]) {
    let seed: u64 = arg(args, "--seed").map_or(1, |s| s.parse().unwrap());
    let bug = bug_arg(args);
    let s = match arg(args, "--scenario") {
        // A scenario file: a bare scenario, or shrink's JSON output (its "minimal").
        Some(f) => {
            let v: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&f).expect("read --scenario"))
                    .expect("--scenario is JSON");
            serde_json::from_value(v.get("minimal").cloned().unwrap_or(v)).expect("a scenario")
        }
        None => Scenario::random(seed, &profile(args, bug)),
    };
    if args.iter().any(|a| a == "--events") {
        let (_, rec) = sim::run_recorded(&s, sim::LIN_BUDGET);
        for st in &rec.steps {
            println!(
                "{:>10.3} ms  {:<8} {}",
                st.t as f64 / 1000.0,
                st.kind,
                st.text
            );
        }
    }
    let r = sim::run(&s);
    if args.iter().any(|a| a == "--json") {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({"scenario": s, "report": r})).unwrap()
        );
        return;
    }
    println!(
        "seed {}: {:?}  fingerprint {}  events {}  ops {} ok / {} unknown  faults {}",
        s.seed,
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
    ok: usize,
    lost: usize,
    leaders: u64,
    out_of_model: bool,
    settled: bool,
    recovery_us: Option<u64>,
    elected_after: bool,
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
                    ops: r.history.ops.len() + r.history.txns.len(),
                    ok: r.ops_completed,
                    lost: r.ops_unknown,
                    leaders: r.stats.leaders_elected,
                    out_of_model: r.out_of_model.is_some(),
                    settled: p.settle_us > 0,
                    recovery_us: r.recovery_us,
                    elected_after: r.elections_after_settle.is_some_and(|e| e > 0),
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
    /// Operations that returned, and operations whose outcome stayed unknown.
    ops_completed: usize,
    ops_unknown: usize,
    /// Leaders elected over all runs: how often the cluster changed hands.
    leaders_elected: u64,
    protocol: &'static str,
    wall_seconds: f64,
    events_per_second: u64,
    shrink: Vec<ShrinkSample>,
    /// Liveness profiles only: time from the settle to the first completed op called after it.
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery_ms: Option<Recovery>,
}

#[derive(Serialize)]
struct Recovery {
    /// Runs that recovered, and runs (in the model) that never did.
    measured: usize,
    never: usize,
    p50: f64,
    p90: f64,
    p99: f64,
    max: f64,
    /// Recovered runs split by whether a new leader was elected after the settle.
    kept_leader: Split,
    new_leader: Split,
    /// Recovered runs per bin; bin i covers [EDGES[i-1], EDGES[i]) ms, the last is open-ended.
    bins_ms: [u64; RECOVERY_EDGES_MS.len() + 1],
    bin_edges_ms: [u64; RECOVERY_EDGES_MS.len()],
}

/// Log-spaced: the recovery times are bimodal (about 50 ms and about 500 ms).
const RECOVERY_EDGES_MS: [u64; 8] = [25, 50, 100, 200, 400, 800, 1600, 3200];

#[derive(Serialize)]
struct Split {
    runs: usize,
    p50: f64,
    p90: f64,
}

fn recovery(res: &[SeedResult]) -> Option<Recovery> {
    let settled: Vec<&SeedResult> = res
        .iter()
        .filter(|r| r.settled && !r.out_of_model)
        .collect();
    if settled.is_empty() {
        return None;
    }
    let sorted = |f: &dyn Fn(&SeedResult) -> bool| -> Vec<u64> {
        let mut t: Vec<u64> = settled
            .iter()
            .filter(|r| f(r))
            .filter_map(|r| r.recovery_us)
            .collect();
        t.sort_unstable();
        t
    };
    let at = |t: &[u64], q: f64| -> f64 {
        if t.is_empty() {
            return 0.0;
        }
        let i = ((q * t.len() as f64).ceil() as usize).clamp(1, t.len()) - 1;
        (t[i] / 100) as f64 / 10.0
    };
    let split = |t: Vec<u64>| Split {
        runs: t.len(),
        p50: at(&t, 0.5),
        p90: at(&t, 0.9),
    };
    let t = sorted(&|_| true);
    let pct = |q: f64| at(&t, q);
    Some(Recovery {
        measured: t.len(),
        never: settled.len() - t.len(),
        p50: pct(0.5),
        p90: pct(0.9),
        p99: pct(0.99),
        max: pct(1.0),
        bins_ms: {
            let mut b = [0u64; RECOVERY_EDGES_MS.len() + 1];
            for &us in &t {
                b[RECOVERY_EDGES_MS.partition_point(|&e| e * 1000 <= us)] += 1;
            }
            b
        },
        bin_edges_ms: RECOVERY_EDGES_MS,
        kept_leader: split(sorted(&|r| !r.elected_after)),
        new_leader: split(sorted(&|r| r.elected_after)),
    })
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
        ops_completed: res.iter().map(|r| r.ok).sum(),
        ops_unknown: res.iter().map(|r| r.lost).sum(),
        leaders_elected: res.iter().map(|r| r.leaders).sum(),
        protocol: p.protocol.name(),
        wall_seconds: secs,
        events_per_second: (events as f64 / secs.max(1e-9)) as u64,
        shrink: shrinks,
        recovery_ms: recovery(&res),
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
        if let Some(r) = &s.recovery_ms {
            eprintln!(
                "{:<20} recovery after the settle: p50 {} ms  p90 {} ms  p99 {} ms  max {} ms  ({} measured, {} never)",
                "", r.p50, r.p90, r.p99, r.max, r.measured, r.never
            );
            eprintln!(
                "{:<20} kept its leader: {} runs, p50 {} ms, p90 {} ms; new leader: {} runs, p50 {} ms, p90 {} ms",
                "",
                r.kept_leader.runs,
                r.kept_leader.p50,
                r.kept_leader.p90,
                r.new_leader.runs,
                r.new_leader.p50,
                r.new_leader.p90
            );
        }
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
    let (lo, hi) = seeds(args, (0, 40));
    for seed in lo..hi {
        let name = golden_profile(seed);
        let s = Scenario::random(seed, &FaultProfile::named(name).unwrap());
        let r = sim::run(&s);
        println!("{seed} {name} {} {}", r.fingerprint, r.events);
    }
}

/// The profile of golden seed `seed`: seeds 0..24 alternate the three Raft fault profiles (every
/// fault kind, both read modes), and later seeds alternate transactions and VR.
fn golden_profile(seed: u64) -> &'static str {
    if seed < 24 {
        ["mixed", "membership", "lease"][(seed % 3) as usize]
    } else {
        ["txn", "vr"][(seed % 2) as usize]
    }
}

#[derive(Serialize)]
struct HuntRow {
    bug: &'static str,
    strategy: &'static str,
    budget: u32,
    trials: u32,
    trials_caught: u32,
    /// Median over trials of the run number of the first catch; trials that never caught count
    /// as budget + 1, so the median is honest when most trials miss.
    median_runs_to_first_catch: Option<u32>,
    first_catch_per_trial: Vec<Option<u32>>,
    catches_per_1000: f64,
    median_coverage: u32,
    kinds: BTreeMap<&'static str, u32>,
}

fn cmd_hunt(args: &[String]) {
    use faultline::search::fuzz::{hunt, Strategy};
    let budget: u32 = arg(args, "--budget").map_or(2_000, |s| s.parse().unwrap());
    let trials: u64 = arg(args, "--trials").map_or(5, |s| s.parse().unwrap());
    let strategies: Vec<Strategy> = match arg(args, "--strategy").as_deref() {
        None | Some("all") => Strategy::ALL.to_vec(),
        Some(s) => vec![Strategy::from_name(s).unwrap_or_else(|| panic!("unknown strategy {s}"))],
    };
    let bugs: Vec<Bug> = match arg(args, "--bug").as_deref() {
        None | Some("all") => Bug::ALL.to_vec(),
        Some(b) => vec![Bug::from_name(b).unwrap_or_else(|| panic!("unknown bug {b}"))],
    };
    // Every (bug, strategy, trial) is independent: run them all on a thread pool.
    let jobs: Vec<(Bug, Strategy, u64)> = bugs
        .iter()
        .flat_map(|&b| {
            strategies
                .iter()
                .flat_map(move |&s| (0..trials).map(move |t| (b, s, t)))
        })
        .collect();
    let next = AtomicU64::new(0);
    let results = Mutex::new(BTreeMap::new());
    let threads = std::thread::available_parallelism().map_or(2, |n| n.get());
    let start = Instant::now();
    std::thread::scope(|sc| {
        for _ in 0..threads {
            sc.spawn(|| loop {
                let j = next.fetch_add(1, Ordering::Relaxed) as usize;
                let Some(&(b, s, t)) = jobs.get(j) else { break };
                let r = hunt(Some(b), s, budget, t);
                results.lock().unwrap().insert((b.name(), s.name(), t), r);
            });
        }
    });
    let results = results.into_inner().unwrap();
    let mut rows = Vec::new();
    for &b in &bugs {
        for &s in &strategies {
            let rs: Vec<_> = (0..trials)
                .map(|t| &results[&(b.name(), s.name(), t)])
                .collect();
            let firsts: Vec<Option<u32>> = rs.iter().map(|r| r.runs_to_first_catch).collect();
            let caught = firsts.iter().filter(|f| f.is_some()).count() as u32;
            let mut m: Vec<u32> = firsts.iter().map(|f| f.unwrap_or(budget + 1)).collect();
            m.sort_unstable();
            let med = m[m.len() / 2];
            let catches: u32 = rs.iter().map(|r| r.catches).sum();
            let mut kinds = BTreeMap::new();
            for r in &rs {
                for (k, v) in &r.kinds {
                    *kinds.entry(*k).or_insert(0) += v;
                }
            }
            let mut cov: Vec<u32> = rs.iter().map(|r| r.coverage).collect();
            cov.sort_unstable();
            let row = HuntRow {
                bug: b.name(),
                strategy: s.name(),
                budget,
                trials: trials as u32,
                trials_caught: caught,
                median_runs_to_first_catch: (med <= budget).then_some(med),
                first_catch_per_trial: firsts,
                catches_per_1000: catches as f64 * 1000.0 / (budget as f64 * trials as f64),
                median_coverage: cov[cov.len() / 2],
                kinds,
            };
            eprintln!(
                "{:<20} {:<9} caught in {}/{} trials  median first catch {:>6}  {:>7.2} per 1000  cov {}",
                row.bug,
                row.strategy,
                row.trials_caught,
                row.trials,
                row.median_runs_to_first_catch.map_or("-".into(), |m| m.to_string()),
                row.catches_per_1000,
                row.median_coverage
            );
            rows.push(row);
        }
    }
    eprintln!("{:.1} s", start.elapsed().as_secs_f64());
    let json = serde_json::to_string_pretty(
        &serde_json::json!({ "budget": budget, "trials": trials, "rows": rows }),
    )
    .unwrap();
    match arg(args, "--out") {
        Some(f) => std::fs::write(f, json).unwrap(),
        None => println!("{json}"),
    }
}

/// Peak resident memory of this process so far, in MB (Linux only; `None` elsewhere).
fn peak_rss_mb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb / 1024)
}

fn cmd_mc(args: &[String]) {
    use faultline::bugs::BugSet;
    use faultline::mc::{check_threads, default_threads, McConfig};
    let num = |name: &str, d: u64| arg(args, name).map_or(d, |s| s.parse().unwrap());
    let base = McConfig::default();
    let cfg = McConfig {
        nodes: num("--nodes", base.nodes as u64) as u8,
        max_term: num("--max-term", base.max_term),
        proposals: num("--proposals", base.proposals as u64) as u8,
        crashes: num("--crashes", base.crashes as u64) as u8,
        drops: num("--drops", base.drops as u64) as u8,
        duplicates: num("--dups", base.duplicates as u64) as u8,
        max_msgs: num("--max-msgs", base.max_msgs as u64) as usize,
        max_states: num("--max-states", base.max_states),
        prevote: args.iter().any(|a| a == "--prevote") || base.prevote,
        voters: num("--voters", base.voters as u64) as u8,
        reconfigs: num("--reconfigs", base.reconfigs as u64) as u8,
        transfers: num("--transfers", base.transfers as u64) as u8,
        reads: num("--reads", base.reads as u64) as u8,
        corruptions: num("--corruptions", base.corruptions as u64) as u8,
        snapshot_parts: num("--snapshot-parts", base.snapshot_parts as u64) as u8,
        vr_snapshots: args.iter().any(|a| a == "--vr-snapshots") || base.vr_snapshots,
        follower_reads: args.iter().any(|a| a == "--follower-reads") || base.follower_reads,
        max_round: num("--max-round", base.max_round),
        learners: args.iter().any(|a| a == "--learners") || base.learners,
        joint: args.iter().any(|a| a == "--joint") || base.joint,
        progress: num("--progress", base.progress as u64) as u16,
        protocol: arg(args, "--protocol").map_or(base.protocol, |p| {
            faultline::scenario::Protocol::from_name(&p)
                .unwrap_or_else(|| panic!("unknown protocol {p}"))
        }),
        ..base
    };
    let bugs: Vec<Option<Bug>> = match arg(args, "--bug").as_deref() {
        None | Some("none") => vec![None],
        Some("all") => std::iter::once(None)
            .chain(Bug::ALL.iter().map(|b| Some(*b)))
            .collect(),
        Some(b) => vec![Some(
            Bug::from_name(b).unwrap_or_else(|| panic!("unknown bug {b}")),
        )],
    };
    let threads = num("--threads", default_threads() as u64) as usize;
    let mut out = Vec::new();
    for bug in bugs {
        let c = McConfig {
            bugs: bug.map_or(BugSet::NONE, BugSet::only),
            ..cfg.clone()
        };
        let start = Instant::now();
        let r = check_threads(&c, threads);
        let secs = start.elapsed().as_secs_f64();
        eprintln!(
            "{:<20} {:>10} states {:>11} transitions  depth {:>3}  {}  {:.1} s",
            bug.map_or("correct build", Bug::name),
            r.states,
            r.transitions,
            r.depth,
            match &r.violation {
                Some(v) => format!("{} in {} steps", v.kind.name(), v.trace.len()),
                None if r.complete => "no violation, bound fully explored".into(),
                None => "no violation, stopped at the state limit".into(),
            },
            secs
        );
        out.push(serde_json::json!({
            "bug": bug.map(Bug::name),
            "config": c,
            "report": r,
            "seconds": secs,
            "threads": threads,
            "peak_rss_mb": peak_rss_mb(),
        }));
    }
    let json = serde_json::to_string_pretty(&out).unwrap();
    match arg(args, "--out") {
        Some(f) => std::fs::write(f, json).unwrap(),
        None => println!("{json}"),
    }
}
