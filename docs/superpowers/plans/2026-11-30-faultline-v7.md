# Faultline v7 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure how fast a cluster comes back after the faults end, not only whether it does.

**Architecture:** A per-run `recovery_us` (settle to the first completion of an op called at or
after the settle), aggregated by `sweep` into percentiles; a `liveness_prevote` profile so Raft
with and without PreVote and VR can be compared on recovery time; the lab marks the moment.

**Tech Stack:** Rust, WASM, vanilla JS lab, GitHub Actions.

## Global Constraints

- Golden fingerprints and pinned seeds must not change (the metric only reads the history).
- Real numbers only; no em-dashes; local sweeps under 5,000 seeds.

## Review Focus

- A run with no settle, or no op called after it, has no recovery time; it must not count as 0.
- An op called before the settle that returns just after it must not count as recovery.

### Phase 1: Metric

- [x] `RunReport.recovery_us: Option<u64>`; unit tests for the two review-focus cases.
- [x] `sweep` summary `recovery_ms` (runs measured, p50, p90, p99, max, runs never recovered).

### Phase 2: Comparison

- [x] Profile `liveness_prevote`. Local 2,000 seeds each: Raft, Raft with PreVote, VR.
- [x] Actions 20,000 each; `docs/liveness.md` section "How fast it comes back"; README.

### Phase 3: Lab

- [x] Timeline: tick at the recovery moment; run summary shows recovery time.

Local result (2,000 seeds each, recovery from the settle, ms): Raft p50 58.7, p90 540.9, p99 862.4,
max 1557.9; Raft with PreVote p50 53.9, p90 526.8, p99 741.1, max 1093; VR (1,871 in model) p50
58.7, p90 519.9, p99 974.4, max 1190.5. No run in the model failed to recover.

Follow-up: `RunReport.elections_after_settle`; sweep splits recovery by kept leader and new leader
(Raft 1,360 kept, p50 46.5 ms; 640 new, p50 466.6 ms; PreVote 468 new).
