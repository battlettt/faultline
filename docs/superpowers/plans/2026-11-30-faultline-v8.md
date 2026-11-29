# Faultline v8 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A planted bug whose damage is mostly in timing, and the recovery numbers that show it.

**Architecture:** `Bug::FixedElectionTimeout` makes every Raft server wait `election_max_us`
instead of a random timeout in the range. Profile for the bug is `liveness`. The recovery split
(kept leader / new leader) from v7 shows the cost even in runs the check passes.

**Tech Stack:** Rust, WASM, vanilla JS lab, GitHub Actions.

## Global Constraints

- Golden fingerprints and pinned seeds must not change (the bug is off by default).
- Real numbers only; no em-dashes; local sweeps under 5,000 seeds.

## Review Focus

- The bug must not cause safety violations: every catch should be `liveness`.
- The pinned seed must fail with the bug and pass without it.

### Phase 1: Bug

- [x] `fixed_election_timeout`, pinned seed 3. Local: 329 of 2,000 (16.4%), all liveness, 3
  unknown, shrinks 38 to 1. Recovery for runs needing a new leader: p50 648.8 ms, p90 2,434.2 ms
  (correct build: 466.6, 679.4).
- [x] Lab: description, known-failure preset; "Eighteen bugs".

### Phase 2: Results

- [x] Actions sweep (20,000); README row and liveness.md section; Build 02 card 18 of 18.
