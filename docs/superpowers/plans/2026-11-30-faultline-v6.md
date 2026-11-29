# Faultline v6 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Explain the liveness work, show it in the lab, and make the simulator faster.

**Architecture:** No new protocol. A write-up, a timeline overlay driven by the scenario's
`Settle` fault, and profiling-led changes to the simulator's hot path that keep every
fingerprint.

**Tech Stack:** Rust, WASM, vanilla JS lab, GitHub Actions.

## Global Constraints

- Golden fingerprints and pinned seeds must not change.
- Real numbers only; no em-dashes; local sweeps under 5,000 seeds.

## Review Focus

- A speed-up that changes event order changes fingerprints: CI's fingerprint check is the gate.
- The timeline overlay must not draw for scenarios without a `Settle`.

### Phase 1: Writing

- [x] `docs/liveness.md`: why safety is not enough, how the check works, the 0.5 s window bug the
  `unknown` rule exposed, VR's model and the excuse rule with its limit, the two planted bugs.

### Phase 2: Lab

- [x] Timeline: mark the settle and shade the grace period and the checked window.
- [x] Results table: liveness rows labelled by protocol (done in 66f4490).

### Phase 3: Performance

- [x] Profile `faultline bench` on the mixed profile; record events per second before.
- [x] Fix the top hot spots without changing event order; record after; README speed line.

Phase 3 result: profile (samply) showed malloc/free near 30%, `String::clone` in `lin::check`,
i128 clock math and a Vec per `quorum_value`. After: about +7% simulated events/s, about +32%
checked scenarios/s (median of 4 interleaved runs, 400 seeds, loaded laptop). Fingerprints and
sweep verdicts identical.
