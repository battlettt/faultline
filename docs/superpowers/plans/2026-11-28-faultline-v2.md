# Faultline v2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn Faultline from "random faults plus a checker" into a testing workbench: smarter search with measured gains, an exhaustive model checker over the same Raft code, transactions with an Elle-style isolation checker, a second protocol (Viewstamped Replication) under the same harness, and a lab that can share and explain every failure.

**Architecture:** Everything stays in the `faultline` crate as pure, deterministic Rust. The simulator becomes generic over a `Replica` trait so Raft and VR share the network, disks, clocks, nemesis, checkers and shrinker. Search strategies and the model checker drive the existing `Node` state machine; they do not fork it. The lab consumes new WASM commands.

**Tech Stack:** Rust (no consensus or checker crates; serde and proptest only), WebAssembly without wasm-bindgen, vanilla JS, GitHub Actions for heavy runs.

**Spec:** the request from the parent session (2026-11-28), restated here as phases 1 to 5; v1 design in `docs/design.md`, v1 plan in `docs/superpowers/plans/2026-11-28-faultline.md`.

## Global Constraints

- No consensus, model-checking or isolation-checking libraries. Dependencies stay: `serde`, `serde_json`, `proptest` (dev).
- $0: GitHub Actions and Pages only. Laptop has 8 GB: local sweeps under 5,000 runs, model-checker runs under 2M states; anything larger runs in Actions.
- Determinism: same input, byte-identical run, native == WASM. v1 Raft fingerprints in `docs/results/fingerprints.txt` must not change. Re-bless only when a change is meant to alter Raft behaviour, and say why in the commit.
- `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` green before every push.
- Every phase ends committed, pushed, CI green, `PROGRESS.md` updated, README numbers refreshed from committed result files.
- Portfolio: after each phase, update the Build 02 card on battlettt.github.io under the rules in `~/.claude/CLAUDE.md` (real numbers only, no em-dashes, no test counts on cards, never the total project count; check desktop, phone, dark; impeccable count unchanged; pull before editing).
- Copy everywhere: no em-dashes. Real numbers only, each traceable to a file in `docs/results/`.
- WASM file stays under 1.5 MB.
- Stop when the plan usage limit hits; never run on extra credits.

## Review Focus

1. Old profiles and seeds: adding fault kinds or search strategies must not shift the randomness of existing `Scenario::random(seed, profile)` calls. Expected: v1 golden fingerprints unchanged. Test in Task 1.1 (`v1_fingerprints_unchanged_by_new_kinds`).
2. The model checker hashes an abstraction of node state (no clocks, no RNG). Two states that differ only in time collapse, so "verified" means verified for the abstraction. Expected: the README states this bound, and the checker still finds the known crash bugs. Test in Task 2.3.
3. Indeterminate transactions (client timed out): Elle must treat them as possibly committed, never as aborted. Expected: no G1a reported for a read of a value written by a timed-out txn. Test in Task 3.3 (`indeterminate_write_is_not_g1a`).
4. A shared URL holding a 60-fault scenario must round-trip and stay short enough to paste. Expected: under 2,000 characters, identical fingerprint after decode. Test in Task 5.1 (`scripts/url-roundtrip.mjs`).
5. VR with a majority down: progress stops, safety holds. Expected: verdict pass or unknown with ops indeterminate, never a violation. Test in Task 4.3 (`vr_majority_down_is_safe`).

---

## Phase 1: Smarter search

Baseline today: random seeds, 20,000 per bug. Four bugs are caught 1 to 28 times. The phase is done when `docs/results/search.json` shows runs-to-first-catch per bug and strategy against that baseline, over independent trials.

### Task 1.1: Stall fault and swarm profiles

**Files:**
- Modify: `crates/faultline/src/scenario.rs` (new `Fault::Stall`, `FaultProfile::swarm`, `FaultProfile.pct`)
- Modify: `crates/faultline/src/sim/mod.rs` (apply `Stall`)
- Test: `crates/faultline/src/sim/tests.rs`

**Interfaces:**
- Produces: `Fault::Stall { node: NodeId, extra_us: u64, until_us: u64 }`: every message `node` sends before `until_us` gets `extra_us` added to its delay (PCT-style priority change: one node's messages fall behind everyone else's).
- Produces: `FaultProfile::swarm(seed: u64, base: &FaultProfile) -> FaultProfile`: keeps `bugs`, `read_mode`, `horizon_us`, `max_ops`; picks a random non-empty subset of fault kinds, random gap range within [20 ms, 900 ms], and `pct` on or off.
- Produces: `FaultProfile.pct: bool` (default false): when true, `Scenario::random` adds 1 to 3 `Stall` faults with `extra_us` in [50 ms, 600 ms], drawn from a separate RNG fork (`0x9C7`), so profiles with `pct = false` draw exactly what v1 drew.

- [ ] **Step 1: Failing tests**

```rust
#[test]
fn v1_fingerprints_unchanged_by_new_kinds() {
    // Same lines as docs/results/fingerprints.txt for seeds 0..24.
    let golden = include_str!("../../../../docs/results/fingerprints.txt");
    for line in golden.lines() {
        let f: Vec<&str> = line.split(' ').collect();
        let (seed, name) = (f[0].parse::<u64>().unwrap(), f[1]);
        let mut w = World::new(&Scenario::random(seed, &FaultProfile::named(name).unwrap()));
        w.run_to_end();
        assert_eq!(format!("{:016x}", w.fingerprint()), f[2], "seed {seed}");
    }
}

#[test]
fn stall_delays_only_the_stalled_node() { /* 3 nodes, no faults but Stall{node:0, extra_us:400_000, until_us:2_000_000}; assert the first leader elected is not n0 in 20 of 20 seeds */ }

#[test]
fn swarm_profiles_differ_and_keep_the_bug() {
    let base = FaultProfile::for_bug(Some(Bug::NoDedup));
    let a = FaultProfile::swarm(1, &base);
    let b = FaultProfile::swarm(2, &base);
    assert_eq!(a.bugs, base.bugs);
    assert!(a.kinds() != b.kinds() || a.gap_min_us != b.gap_min_us);
    assert!(!a.kinds().is_empty());
}
```

- [ ] **Step 2: Run, expect failures** `cargo test -p faultline stall swarm v1_fingerprints` (first passes already; the other two fail to compile).
- [ ] **Step 3: Implement** the three interfaces above. `Stall` is applied by the `World` when it computes a message's delivery time.
- [ ] **Step 4: Tests pass; `./scripts/check-determinism.sh` prints `native == golden`.**
- [ ] **Step 5: Commit** `search: stall fault (PCT-style) and swarm profiles`

### Task 1.2: Coverage signal

**Files:**
- Create: `crates/faultline/src/search/mod.rs`, `crates/faultline/src/search/coverage.rs`
- Modify: `crates/faultline/src/sim/mod.rs` (optional coverage hook), `crates/faultline/src/lib.rs`

**Interfaces:**
- Produces: `pub struct Bitmap([u64; 1024])` (65,536 bits) with `set(u32)`, `count() -> u32`, `merge_new(&mut self, other: &Bitmap) -> u32` (returns newly set bits).
- Produces: `World::with_coverage(&mut self)`; after `run_to_end`, `World::coverage(&self) -> &Bitmap`.
- Feature per handled event: hash of (event kind, receiver role before, role after, sign of sender term minus receiver term, commit advanced: bool, nodes up, leaders up, network partitioned: bool), folded to 16 bits. Coverage never touches the fingerprint or any RNG.

- [ ] **Step 1: Failing tests**

```rust
#[test]
fn coverage_does_not_change_the_run() {
    let s = Scenario::random(7, &FaultProfile::default());
    let mut a = World::new(&s); a.run_to_end();
    let mut b = World::new(&s); b.with_coverage(); b.run_to_end();
    assert_eq!(a.fingerprint(), b.fingerprint());
    assert!(b.coverage().count() > 50);
}

#[test]
fn faults_add_coverage() {
    let calm = Scenario { faults: vec![], ..Scenario::random(7, &FaultProfile::default()) };
    let rough = Scenario::random(7, &FaultProfile::default());
    assert!(cov(&rough).count() > cov(&calm).count());
}
```

- [ ] **Step 2: Fail** (`with_coverage` missing).
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Pass.**
- [ ] **Step 5: Commit** `search: coverage bitmap over abstract transitions`

### Task 1.3: Mutator and coverage-guided fuzzer

**Files:**
- Create: `crates/faultline/src/search/mutate.rs`, `crates/faultline/src/search/fuzz.rs`

**Interfaces:**
- Produces: `mutate(sc: &Scenario, other: Option<&Scenario>, profile: &FaultProfile, rng: &mut Rng) -> Scenario`. Operators, picked uniformly: add one fault (drawn from `profile`), remove one fault, shift one fault by up to ±300 ms, new seed with the same faults, splice (faults of `sc` before t plus faults of `other` after t). The result is always valid: sorted by `at_us`, node ids < `nodes`, every `Restart` after a `Crash` of the same node.
- Produces: `pub enum Strategy { Random, Swarm, Pct, Coverage }` and `hunt(bug: Option<Bug>, strategy: Strategy, budget: u32, trial: u64) -> HuntResult { runs_to_first_catch: Option<u32>, catches: u32, corpus: u32, coverage: u32, kinds: BTreeMap<&'static str, u32> }`.
- `Coverage` = swarm plus pct profiles for fresh inputs (1 in 4 runs), mutation of corpus entries otherwise; keep any input that sets new bits. `trial` seeds everything so a hunt is reproducible.

- [ ] **Step 1: Failing tests**

```rust
#[test]
fn mutants_are_valid_scenarios() { /* proptest, 500 cases: mutate twice from Scenario::random(s, ..); assert faults sorted, ids in range, run() does not panic */ }

#[test]
fn hunt_is_reproducible() {
    let a = hunt(Some(Bug::NoDedup), Strategy::Coverage, 200, 3);
    let b = hunt(Some(Bug::NoDedup), Strategy::Coverage, 200, 3);
    assert_eq!(a, b);
    assert!(a.catches > 0);
}

#[test]
fn coverage_finds_a_rare_bug_within_budget() {
    // Random needs 1,065 runs for vote_not_persisted (first catch, seed 1064).
    let r = hunt(Some(Bug::VoteNotPersisted), Strategy::Coverage, 1_000, 1);
    assert!(r.runs_to_first_catch.is_some());
}
```

The last test's budget is a target, not a given. If coverage does not beat random here, keep the test with the budget it actually needs and report the honest number.

- [ ] **Step 2: Fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Pass.**
- [ ] **Step 5: Commit** `search: mutation fuzzer guided by coverage`

### Task 1.4: Measure and publish

**Files:**
- Modify: `crates/faultline-cli/src/main.rs` (`faultline hunt --strategy S --bug B|all --budget N --trials K --out FILE`)
- Create: `.github/workflows/hunt.yml` (manual and weekly; budget 5,000, trials 10, all bugs × 4 strategies; commits `docs/results/search.json`)
- Modify: `README.md`, `web/app.js` (search table under catch rates), `PROGRESS.md`

**Interfaces:**
- `search.json`: `{commit, date, runner, budget, trials, rows: [{bug, strategy, median_runs_to_first_catch, trials_caught, catches_per_1000}]}`.

- [ ] **Step 1:** CLI test: `cargo run -p faultline-cli -- hunt --strategy coverage --bug no_dedup --budget 100 --trials 2` prints JSON with 1 row.
- [ ] **Step 2:** Push, dispatch `hunt.yml`, wait, pull `search.json`.
- [ ] **Step 3:** README "Search" section and lab table from the file. Card figure if a rare bug improves.
- [ ] **Step 4:** Commit and push; CI green; portfolio card updated.

---

## Phase 2: Exhaustive model checker

Breadth-first search over every interleaving of the real `raft::Node` for a small, bounded configuration. Proves Election Safety and State Machine Safety for every reachable abstract state within the bound, or returns a shortest counterexample.

### Task 2.1: Canonical node state

**Files:**
- Modify: `crates/faultline/src/raft/mod.rs` (`Node: Clone`, `Node::encode`)
- Create: `crates/faultline/src/mc/mod.rs`, `crates/faultline/src/mc/state.rs`

**Interfaces:**
- Produces: `Node::encode(&self, perm: &[NodeId], out: &mut Vec<u8>)`: writes every protocol-relevant field with node ids mapped through `perm`: role, term, voted_for, leader, commit, applied, log (term and entry digest per index), durable term, vote and log, snapshot index and term, config, votes, progress (next, matched, sorted by mapped id), pending client entries. Never writes clocks, deadlines, rounds or RNG state.
- Produces: `McState { nodes: Vec<Option<Node>>, down: Vec<Option<Storage>>, net: Vec<Envelope>, now: u64, budget: Budget }` with `key(&self) -> u128`: minimum over all permutations of the voters of a 128-bit hash of the encoding (messages sorted after mapping). This is the symmetry reduction.

- [ ] **Step 1: Failing tests**

```rust
#[test]
fn symmetric_states_share_a_key() { /* start 3 nodes; state A: n0 times out first; state B: n1 times out first; assert A.key() == B.key() */ }
#[test]
fn different_terms_differ() { /* A: n0 timed out once; C: n0 timed out twice; keys differ */ }
```

- [ ] **Step 2: Fail.** **Step 3: Implement.** **Step 4: Pass.**
- [ ] **Step 5: Commit** `mc: canonical node encoding with symmetry`

### Task 2.2: Actions and BFS

**Files:**
- Create: `crates/faultline/src/mc/explore.rs`

**Interfaces:**
- Produces: `McConfig { nodes: u8 (3), max_term: u64 (3), proposals: u8 (2), crashes: u8 (1), drops: u8 (2), duplicates: u8 (1), disk: DiskMode (LoseUnsynced), snapshot_threshold: u64 (2), max_states: u64 (2_000_000), bugs: BugSet }`.
- Produces: `Action { Deliver(usize), Drop(usize), Duplicate(usize), Timeout(NodeId), Crash(NodeId), Restart(NodeId), Propose(NodeId) }`, indices into the canonical message list.
- Produces: `check(cfg: &McConfig) -> McReport { states: u64, transitions: u64, depth: u32, complete: bool, violation: Option<McViolation { kind: ViolationKind, trace: Vec<String> }> }`.
- Time: `Timeout(n)` sets `now = max(now, node.next_deadline())` and calls `tick`; message actions keep `now`. Only `ReadMode::ReadIndex`; no reads, so linearizability bugs are out of scope here (they stay with the simulator).
- BFS by levels: `visited: HashSet<u128>`, parent table `Vec<(u32 parent, Action)>`, current level held in memory. Counterexample: rebuild by replaying parent actions from the initial state, describe each action in words.

- [ ] **Step 1: Failing tests**

```rust
#[test]
fn correct_build_is_safe_within_bound() {
    let r = check(&McConfig { max_states: 300_000, ..McConfig::default() });
    assert!(r.violation.is_none());
    assert!(r.states > 1_000);
}
#[test]
fn bfs_trace_is_minimal() { /* run with Bug::VoteNotPersisted; violation found; re-run with max depth = trace.len()-1 finds none */ }
```

- [ ] **Step 2: Fail.** **Step 3: Implement.** **Step 4: Pass.**
- [ ] **Step 5: Commit** `mc: breadth-first search over interleavings`

### Task 2.3: Bugs, bounds and numbers

**Files:**
- Modify: `crates/faultline-cli/src/main.rs` (`faultline mc --bug B|none|all --nodes N --max-term T --max-states S --out FILE`)
- Create: `.github/workflows/mc.yml` (manual: correct build at the largest bound that finishes in 60 minutes, every bug at the default bound; commits `docs/results/mc.json`)
- Modify: `README.md`, `web/` (a "Model checker" panel: bound, states, verdict per bug, shortest trace text), `PROGRESS.md`

- [ ] **Step 1: Test** `mc_finds_crash_bugs`: `vote_not_persisted` and `ack_before_fsync` produce violations with traces of at most 25 actions. For every other bug, record found or not found and the bound reached; the README reports both.
- [ ] **Step 2:** Push, dispatch, pull `mc.json`.
- [ ] **Step 3:** README section with the stated bound and the abstraction caveat (Review Focus 2). Lab panel. Card figure ("every interleaving of 3 nodes up to term 3: N states, 0 violations").
- [ ] **Step 4:** Commit, push, CI green, card updated.

---

## Phase 3: Transactions and an Elle-style checker

### Task 3.1: Transactional state machine

**Files:**
- Modify: `crates/faultline/src/kv.rs` (`Op::Txn`), `crates/faultline/src/sim/client.rs` (txn workload), `crates/faultline/src/scenario.rs` (`Scenario.workload: Workload { Register, ListAppend }`, default `Register`), `crates/faultline/src/check/history.rs`

**Interfaces:**
- Produces: `Op::Txn { mops: Vec<Mop> }`, `Mop::Read { key }`, `Mop::Append { key, value: u32 }`; `Response::Txn(Vec<Option<Vec<u32>>>)` (reads return the whole list). Applied atomically at one log index.
- Produces: `HTxn { id, client, mops, results: Option<Vec<Option<Vec<u32>>>>, call, ret: Option<u64>, failed: bool }` in `History.txns`. `failed` only when the client knows the txn was never proposed (NotLeader before append).
- List-append workload: 1 to 4 mops per txn over 5 keys, values unique per run.

- [ ] **Steps:** test `txn_is_atomic_and_sees_own_writes` (single node; `[append x 1, read x]` returns `[1]`), implement, pass, commit `kv: list-append transactions`.

### Task 3.2: Planted isolation bugs

**Files:** `crates/faultline/src/bugs.rs`, `crates/faultline/src/raft/mod.rs`

- `TxnReadAtReceipt`: the leader evaluates a txn's reads on its applied state when the request arrives and logs only the appends. Expected anomalies: G-single (read skew), lost update.
- `TxnSplitApply`: a txn with several appends is logged as one entry per append, so other txns interleave. Expected: G1b intermediate read, G0 or G1c cycles.

- [ ] **Steps:** the v1 Raft fingerprints stay unchanged (new bugs are off by default); commit `bugs: two isolation bugs`.

### Task 3.3: Elle-style checker

**Files:**
- Create: `crates/faultline/src/check/elle.rs`, `crates/faultline/src/check/elle/tests.rs`

**Interfaces:**
- Produces: `check_txns(h: &History) -> ElleReport { anomalies: Vec<Anomaly>, txns: usize, edges: usize }`, with `Anomaly { kind: AnomalyKind, cycle: Vec<(u32 txn, EdgeKind)>, detail: String }`.
- `AnomalyKind { G0, G1a, G1b, G1c, GSingle, G2, IncompatibleOrder, LostUpdate }`; `EdgeKind { WW, WR, RW, RT }` (RT = real-time, for strict serializability).
- Algorithm: per key, the version order is the longest read list; every other read must be a prefix of it (else `IncompatibleOrder`). Edges: ww between consecutive appenders, wr from appender to reader of a prefix ending in its value, rw from reader to the next appender. Tarjan SCCs, then within each SCC a shortest cycle by BFS, classified by edge kinds: only WW is G0, WW and WR is G1c, exactly one RW is GSingle, more is G2. G1a: read of a value from a `failed` txn. G1b: read ending in a non-final append of one txn. LostUpdate: two committed txns read the same version of k and both append to k.
- Committed: ok results. Indeterminate (`ret` none): may be included or not; such txns contribute only ww edges they are forced into by reads.

- [ ] **Step 1: Failing tests:** hand-built histories, one per anomaly kind, each detected with the right kind; `serializable_history_is_clean` (proptest: random serial histories executed by a reference model, 2,000 cases, zero anomalies); `indeterminate_write_is_not_g1a`.
- [ ] **Steps 2 to 4:** fail, implement, pass.
- [ ] **Step 5:** wire into `sim::run` when `workload == ListAppend` (verdict fail on any anomaly; the new `ViolationKind::Isolation`); commit `check: Elle-style list-append checker`.

### Task 3.4: Numbers and lab

- [ ] Sweep: `faultline sweep --workload list_append --bug txn_read_at_receipt|txn_split_apply|none`; add both bugs to `sweep.yml`; correct build with list-append must show 0 anomalies.
- [ ] Lab: workload selector; for txn runs the history panel draws the anomaly cycle (txn boxes, labelled edges).
- [ ] README, PROGRESS, card. Commit, push, green.

---

## Phase 4: Viewstamped Replication under the same harness

### Task 4.1: Generic simulator

**Files:**
- Create: `crates/faultline/src/replica.rs`
- Modify: `crates/faultline/src/sim/mod.rs`, `crates/faultline/src/sim/record.rs`, `crates/faultline/src/raft/mod.rs`

**Interfaces:**
- Produces: `trait Replica: Clone { type Msg: Clone + WireMsg; fn start(id, cfg: &ProtoConfig, disk: Option<Storage>, rng: Rng, now: u64) -> Self; fn tick(&mut self, now); fn handle_message(&mut self, now, from: NodeId, msg: Self::Msg); fn handle_client(&mut self, now, req: ClientRequest); fn next_deadline(&self) -> u64; fn take_outbox(&mut self) -> Vec<Output<Self::Msg>>; fn view(&self) -> NodeView; fn storage(&self) -> Option<&Storage>; }` and `trait WireMsg { fn kind(&self) -> &'static str; fn describe(&self) -> String; fn digest(&self, fp: &mut Fnv); }`.
- `World<R: Replica>`; `pub type RaftWorld = World<raft::Node>`; `sim::run(sc)` dispatches on `sc.protocol: Protocol { Raft, Vr }` (default `Raft`).

- [ ] **Steps:** pure refactor. Test: `v1_fingerprints_unchanged_by_new_kinds` and the full suite stay green with zero golden changes. Commit `sim: generic over Replica`.

### Task 4.2: VR replica

**Files:** `crates/faultline/src/vr/{mod.rs, message.rs, tests.rs}`

- VR Revisited (Liskov and Cowling, 2012): normal operation (Request, Prepare, PrepareOk, Commit), view change (StartViewChange, DoViewChange, StartView), recovery (Recovery with nonce, RecoveryResponse). No disk: a crash loses everything and the replica must run recovery before it may answer. Reads go through the log. Client table for dedup.
- Planted bug `VrSkipRecovery`: a restarted replica rejoins with empty state at its old view and acks prepares at once.
- [ ] **Tests:** hand-driven like `raft/tests.rs`: elects the primary of view 0 and commits; view change preserves committed ops; recovery refuses to answer before a quorum of RecoveryResponses; `vr_majority_down_is_safe` (Review Focus 5). Commit `vr: viewstamped replication`.

### Task 4.3: Side by side

- [ ] Sweep both protocols on the same seeds (`--protocol vr`); in `sweep.json` add `protocol`. The headline comparison: under `lose_unsynced` crashes, Raft needs its fsyncs; VR needs no disk but stalls when a majority restarts at once. Report runs, ops completed, unknown ops, catch rate of each protocol's planted bugs.
- [ ] Lab: protocol selector, and "compare" mode that runs Raft and VR on the same scenario and shows both verdict cards and seismographs stacked.
- [ ] README, PROGRESS, card. Commit, push, green.

---

## Phase 5: Lab upgrades

### Task 5.1: Shareable runs and a gallery

**Files:** `web/share.js`, `web/app.js`, `web/gallery.json`, `scripts/url-roundtrip.mjs`

- `encode(scenario) -> string`: JSON, deflate-raw via `CompressionStream`, base64url, in `#s=`. `decode` reverses it. Old `#seed=` links still work.
- `gallery.json`: curated finds from phases 1 to 4 (title, one-line story, encoded scenario, expected fingerprint). The lab checks each fingerprint on load and marks mismatches.
- [ ] Test: `node scripts/url-roundtrip.mjs` round-trips 50 random scenarios with up to 60 faults, each under 2,000 characters, identical fingerprint after decode (via the WASM). Add to CI.

### Task 5.2: "Why it broke"

**Files:** `crates/faultline/src/explain.rs`, WASM command `CMD_EXPLAIN = 7`, `web/app.js`

- `explain(sc: &Scenario) -> Vec<Beat { t: u64, step: u32, kind: &'static str, text: String }>`: from the recorded run, keep only the faults, leader changes, commits and applies of the indices involved, and the calls and returns of the ops the checker names, then write each in plain words. At most 15 beats; shrunk runs fit.
- [ ] Test: for the shrunk `stale_leader_read` seed 5 scenario, beats mention the partition, both leaders, and the stale read in that order.
- [ ] Lab: a numbered story beside the verdict; clicking a beat seeks to it.

### Task 5.3: Performance pass

- [ ] Measure first: run seed 5 in the browser (median of 5) and the recording size in bytes. Then: drop `text` from `MsgRec` (the lab builds it from `kind`), send the recording as a typed array, render the cluster with a persistent SVG instead of `innerHTML`. Target: half the bytes and half the run-to-first-paint time; publish before and after in the README.
- [ ] README, PROGRESS, card. Commit, push, green.
