# Faultline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A deterministic-simulation lab that runs a from-scratch Raft KV store under injected faults, checks linearizability, catches planted bugs, shrinks failures, and runs live in the browser.

**Architecture:** One Rust library crate (`faultline`) holds the PRNG, Raft, KV, simulator, checker, bugs and shrinker as pure, I/O-free modules. A CLI crate drives sweeps, shrinking and benchmarks; a `cdylib` crate exposes JSON-in/JSON-out entry points to WebAssembly for a static web UI.

**Tech Stack:** Rust stable (1.100), `serde`/`serde_json` only, vanilla ES modules + SVG/Canvas in `web/`, GitHub Actions + Pages.

**Spec:** `docs/design.md`

## Global Constraints

- No consensus, checker, PRNG or simulation libraries. Runtime deps: `serde`, `serde_json`. Dev deps may add `proptest`.
- Same scenario => byte-identical trace fingerprint, native and WASM.
- No floats in decisions; probabilities in parts per million (`u32`).
- No `HashMap` iteration on behaviour paths.
- Heavy sweeps run in GitHub Actions, never locally (8 GB laptop). Local runs stay under ~2 minutes.
- Every phase ends committed, pushed and green; `PROGRESS.md` updated.
- Copy: real numbers only, no em-dashes.

## Review Focus

- A scenario with every node crashed at once: the simulator must keep running clients (all time out) and the checker must still return a verdict, not panic.
- A history where a client's op never returns and its write takes effect much later: the checker must accept it (pending write) and reject a read that saw a value no op wrote.
- A shrink whose candidate no longer fails for the same reason (e.g. fails differently): must be rejected, so the minimal scenario reproduces the original violation class.
- Clock drift beyond the configured bound with leases on and no bug planted: may legitimately fail; the lab must label it "outside fault model", not "bug found".
- Browser: a run whose history is too large for the check budget must show "unknown", never green.

---

### Task 1: Workspace, PRNG, CI skeleton

**Files:** Create `Cargo.toml` (workspace), `crates/faultline/{Cargo.toml,src/lib.rs,src/rng.rs}`, `.github/workflows/ci.yml`, `PROGRESS.md`, `.gitignore`.

**Interfaces — Produces:** `Rng::new(seed: u64) -> Rng`, `Rng::fork(&self, label: u64) -> Rng`, `next_u64`, `below(n: u64) -> u64`, `range(lo, hi_exclusive) -> u64`, `chance_ppm(ppm: u32) -> bool`.

- [ ] Test `rng_reference_values`: `Rng::new(0)` first three outputs equal the xoshiro256** values seeded by SplitMix64 (computed once and pinned).
- [ ] Test `fork_is_independent_of_parent_consumption`: forking before or after drawing from the parent yields the same child stream.
- [ ] Implement, run `cargo test -p faultline rng`, commit. CI runs fmt, clippy `-D warnings`, test.

### Task 2: Raft core (election + replication) and KV

**Files:** `src/raft/{mod.rs,message.rs,log.rs,storage.rs}`, `src/kv.rs`, `src/config.rs` (timeouts, `ReadMode`, `Bugs` bitflags struct).

**Interfaces — Produces:**
- `Node::new(id: NodeId, voters: &[NodeId], cfg: &RaftConfig, storage: Storage, rng: Rng, now_local: u64) -> Node`
- `Node::handle(&mut self, now_local: u64, input: Input)`; `Node::take_outbox(&mut self) -> Vec<Output>`; `Node::next_deadline(&self) -> u64`
- `Output::{Send(Envelope), Reply(ClientReply), Applied{index, term, cmd_hash}}`
- `Storage { sync(), crash(DiskMode, &mut Rng) }`, `Kv::apply(&mut self, cmd: &Command) -> Response`
- `Command { client: u32, seq: u64, op: Op }`, `Op::{Put{key,value}, Append{key,value}, Get{key}, Noop, Config(Vec<NodeId>)}`

- [ ] Unit tests driving 3 nodes by hand (no simulator): single leader elected after timeouts; entry replicated and committed; follower with conflicting suffix is truncated; a stale-term AppendEntries is rejected; leader steps down on higher term.
- [ ] KV tests: retried `(client, seq)` returns cached response and is not re-applied.
- [ ] Implement; commit.

### Task 3: Deterministic simulator

**Files:** `src/sim/{mod.rs,net.rs,clock.rs,client.rs,fault.rs,trace.rs}`, `src/scenario.rs`.

**Interfaces — Produces:**
- `Scenario { seed, nodes: u8, initial_voters: u8, bugs: Bugs, read_mode: ReadMode, clients: u8, keys: u8, max_ops: u32, horizon_us: u64, faults: Vec<TimedFault>, net: NetConfig }` (serde)
- `Scenario::random(seed: u64, profile: &FaultProfile) -> Scenario`
- `World::new(&Scenario) -> World`, `World::step(&mut self) -> Option<StepInfo>`, `World::run(&mut self) -> RunReport`
- `RunReport { fingerprint: u64, events: u64, history: History, violation: Option<Violation>, stats }`
- `Recording` (opt-in): per-step `StepInfo { t, kind, from, to, summary: [NodeSummary] }`

- [ ] Test `same_seed_same_fingerprint` and `different_seed_different_fingerprint` over 50 random scenarios.
- [ ] Test `fault_free_run_makes_progress`: >= 90 % of ops complete with no faults.
- [ ] Test `all_nodes_crashed_still_terminates` (Review Focus 1).
- [ ] Implement online invariants (`src/check/invariants.rs`): election safety, state machine safety.
- [ ] Commit, push.

### Task 4: Linearizability checker

**Files:** `src/check/{history.rs,lin.rs}`.

**Interfaces — Produces:** `check(history: &History, budget: u64) -> LinResult::{Ok, Violation{key, partial: Vec<OpId>, stuck: Vec<OpId>}, Unknown}`.

- [ ] Tests: classic stale read rejected; concurrent overlapping ops accepted in either order; pending write that lands late accepted while a read of a never-written value rejected (Review Focus 2); duplicated append rejected.
- [ ] Property test: on random small histories (<= 7 ops, 1 key) result equals brute-force permutation search.
- [ ] Wire into `World::run`; commit.

### Task 5: Snapshots, membership, reads, disk modes, drift

- [ ] Tests: lagging follower catches up via InstallSnapshot; add then remove a server under load stays linearizable; ReadIndex read after partition does not return stale data; `Wipe` labelled out-of-model; drift beyond bound with leases labelled out-of-model (Review Focus 4).
- [ ] Sweep 2,000 random scenarios locally across all modes, no violations; commit, push.

### Task 6: Planted bugs, sweeps, shrinker, CLI

**Files:** bug hooks in raft/kv behind `Bugs` flags; `src/shrink.rs`; `crates/faultline-cli/src/main.rs`; `.github/workflows/sweep.yml`; `docs/results/`.

**Interfaces — Produces:** `shrink(s: &Scenario, budget_runs: u32) -> ShrinkReport { original, minimal, faults_before, faults_after, events_before, events_after, runs }`; CLI `faultline run|sweep|shrink|bench`.

- [ ] Test per bug: a pinned seed with the bug fails and passes without it.
- [ ] Test `shrink_preserves_violation_class` (Review Focus 3).
- [ ] CI sweep: correct build N seeds per profile; each bug M seeds; writes `docs/results/sweep.json` with catch rate, median events to catch, shrink ratios, events/sec.

### Task 7: WASM and web lab

**Files:** `crates/faultline-wasm/src/lib.rs`, `web/{index.html,app.js,wasm.js,style.css,…}`, `.github/workflows/pages.yml`.

- [ ] Exports: `fl_alloc`, `fl_free`, `fl_run(json) -> recording json`, `fl_state_at(json, step)`, `fl_shrink(json)`. Unknown checker results surface as "unknown" (Review Focus 5).
- [ ] Node test in CI: WASM fingerprint equals native for 20 seeds.
- [ ] UI: cluster view, fault palette, bug toggles, timeline scrubber, history lanes, verdict, shrink; desktop, phone, dark mode. Deploy to Pages.

### Task 8: README, numbers, portfolio

- [ ] README: architecture, real numbers from `docs/results/`, honest limits.
- [ ] Portfolio: new "Capabilities of Opus 5.5" section per `~/.claude/CLAUDE.md`.
