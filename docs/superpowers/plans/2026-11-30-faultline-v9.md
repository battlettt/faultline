# Faultline v9 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stop VR's out-of-model excuse from hiding a planted bug's damage.

**Architecture:** When a run with planted bugs reaches the settle with fewer than a majority holding
state, `Sim::finish` replays the scenario with the bugs off. The run is excused only if that
correct-build replay is also short at the settle. Correct builds never replay.

**Tech Stack:** Rust, GitHub Actions.

## Global Constraints

- Golden fingerprints and pinned seeds must not change.
- Real numbers only; no em-dashes; local sweeps under 5,000 seeds.

## Review Focus

- Correct builds must keep their exact verdicts and out-of-model counts.
- No recursion: the replay has no bugs, so it never replays again.

### Phase 1

- [x] `correct_build_is_short`; test `a_bug_that_strands_vr_replicas_is_not_excused` (seed 3).
  Local 2,000: `vr_view_change_needs_all` 1,692 caught (84.6%), 135 excused (was 588 and 1,239);
  correct VR 0 failed, 129 excused (unchanged).
- [x] Actions sweep (2773f17: 16,954 / 20,000, 1,296 excused); README row and liveness paragraph; Build 02 card unchanged (counts only).
