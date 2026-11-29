# Faultline v5 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Check liveness as well as safety, lift the model checker's memory ceiling, and write up
the joint consensus bug.

**Architecture:** A `Settle` fault ends the trouble: it heals the network, resets loss, delay and
drift, restarts every crashed node except a chosen minority, and from then on the run must make
progress. A new violation kind, `liveness`, fires when a client operation started after a grace
period never completes. The model checker keeps its frontier as compact parent references where
that saves memory.

**Tech Stack:** Rust (no new dependencies), WASM, vanilla JS lab, GitHub Actions.

## Global Constraints

- v1 to v4 golden fingerprints and pinned seeds must not change: every new field is skipped in
  JSON when off.
- Real numbers only; no em-dashes; local sweeps under 5,000 seeds; local mc under 3M states.

## Review Focus

- A VR run where a majority lost its state at once cannot recover by design: report it as outside
  VR's fault model, never as a liveness failure.
- Clients that ran out of operations before the grace period ends must not count as a pass by
  accident: the liveness profile gives clients enough budget, and a run with no operations after
  the grace period says so.
- Safety violations win over liveness: a run that is both unsafe and stuck reports the safety one.

### Phase 1: Liveness

- [x] `Fault::Settle { down }`: heal partitions, reset drop, duplicate and delay to the scenario's
  network config, zero drift, restart crashed nodes not in `down`, crash (clean) those in `down`.
  The sim records `settled_at`.
- [x] `ViolationKind::Liveness` ("liveness"): after `settled_at + 3 s`, an op that was called and
  did not complete (gave up, or still pending at least a deadline before the horizon). Explain text.
- [x] Profile `liveness`: the mixed nemesis for 10 s, then `Settle` with up to f nodes kept down,
  then 5 s of quiet. VR: a majority without state at settle time is out of model.
- [x] Planted bug `commit_needs_all`: the leader commits only what every voter holds. Safe, and
  stuck as soon as one voter is down. Pinned seed; sweep row; gallery entry; lab.
- [ ] Correct builds (Raft and VR) pass the liveness profile locally (2,000) and on Actions.

### Phase 2: Model checker memory

- [ ] Measure where the 9 GB at 8M states goes (frontier states vs hash set vs parent table).
- [ ] If the frontier dominates, store frontier entries as (parent, action) and rebuild states by
  replaying from the nearest stored ancestor; report the memory and time trade honestly.
- [ ] Rerun the correct builds past 8M states on Actions if memory allows.

### Phase 3: Writing and lab

- [ ] A write-up of my joint consensus bug (13.5% of correct runs), with the trace.
- [ ] Lab: the liveness profile, `commit_needs_all`, and the Results table row.
- [ ] README, PROGRESS, Build 02 card.
