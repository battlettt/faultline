# Faultline v3 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make Faultline's claims harder to argue with: wider determinism coverage, a stronger
isolation level, Raft's PreVote with a measured availability effect, a model checker that scales
past the 5M-state wall, and a written case study of what the tool found.

**Architecture:** Same crates. Each phase lands behind tests, a workflow result in
`docs/results/`, a README section, and a Build 02 card update on the portfolio when the numbers
change.

**Tech Stack:** Rust (no new dependencies), vanilla JS lab, GitHub Actions for anything over about
5k runs.

**Spec:** the standing rule (keep building; deeper correctness, protocols, search, performance,
lab, writing) and the v2 "Honest limits" list in README.md, which this plan works down.

## Global Constraints

- Determinism: same seed, same run, byte for byte; native == WASM == golden.
- Correct build: 0 failures and 0 unknown in every Actions sweep, every profile.
- No new crate dependencies in `crates/faultline`.
- Local sweeps under about 5,000 runs (8 GB laptop); big runs in Actions.
- Prose: real numbers from `docs/results/`, no em-dashes.
- Stop only at the usage limit (pushed, green checkpoint) or the user.

## Review Focus

- A planted bug that the new checker is meant to catch must not also be caught by an old one,
  or the new checker proves nothing: assert the detector by kind in its pinned-seed test.
- PreVote must not change any golden fingerprint unless it is switched on: old share links and
  gallery entries keep replaying.
- The packed model-checker frontier must give the same state counts as v2 at the same bound.
- Real-time edges must not flag a correct run: run the correct txn profile at 20,000 seeds.
- Case-study numbers must match the JSON files they cite.

---

### Phase 1: Determinism for every profile

- [ ] `faultline fingerprints --profile P` and `scripts/check-determinism.sh` covering mixed, txn and
  vr (200 seeds each) into `docs/results/fingerprints*.txt`; CI checks all three, native and WASM.
- [ ] Commit, push, green.

### Phase 2: Strict serializability

- [ ] Elle gains real-time edges: T1 -> T2 when T1 returned before T2 was called. A cycle that
  needs one is reported as `G-single-realtime` / `G2-realtime` ("strict serializability"), apart
  from the plain anomalies. Tests: a stale read-only transaction is serializable but not strict;
  2,000 serial histories with real-time order still pass.
- [ ] Planted bug `txn_follower_read`: read-only transactions are answered from the local state of
  whichever node received them. Pinned seed; detector is the real-time anomaly, not plain G2.
- [ ] Sweep the correct txn profile and the bug in Actions; README, lab label, card.

### Phase 3: PreVote

- [ ] `RaftConfig.prevote` (off by default, so v2 fingerprints hold). A candidate first asks for
  pre-votes at term + 1 without bumping its term; a node grants one only if it has not heard from a
  leader within the election timeout and the candidate's log is up to date.
- [ ] Profile `prevote`; measure on the same 20,000 seeds with and without it: leader changes per
  run, client operations completed and unknown. Planted bug `prevote_bumps_term` (the candidate
  raises its term on a failed pre-vote round), which brings the disruption back.
- [ ] Model checker: PreVote on, the four v2 bugs are still found at their bounds.
- [ ] README (availability table), lab toggle, card.

### Phase 4: Model checker past 5M states

- [ ] Frontier holds packed states (a byte encoding of each node and the in-flight messages)
  instead of whole `Node` values; visited set stays 128-bit hashes. Same state counts as v2 at
  the v2 bounds (test).
- [ ] Record peak RSS per run in `mc.json` (`/usr/bin/time -v`); push the correct-build bound until
  a run completes at term 3 with 2 proposals and 1 crash, or report how far it got.
- [ ] README model-checker table, card if the headline changes.

### Phase 5: The case study

- [ ] `docs/case-study.md`: the VR bug the sweep found, from the failing seed to the shrunk
  schedule, the lab's story, the fix and the regression test, with share links into the lab.
  Linked from the README and from the lab's gallery.
- [ ] Lab: gallery entry for the VR finding (the pre-fix behaviour as a planted bug,
  `vr_truncate_on_prepare`, so the link keeps replaying).

### After v3

Candidates to plan next: VR in the model checker (generic `mc` over `Replica`), joint consensus,
coverage features for VR, a flexible-quorum or EPaxos-style third protocol, Jepsen-style report
pages generated from `sweep.json`.
