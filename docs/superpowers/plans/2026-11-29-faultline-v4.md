# Faultline v4 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Bring the second protocol up to the first one's level of proof, add Raft's joint
consensus, and make every result readable without the source.

**Architecture:** The model checker becomes generic over a `Checkable` replica (encode + timeless
tick), so VR gets the same exhaustive search as Raft. Joint consensus lands behind a switch, so
single-server changes and every golden fingerprint stay as they are. Report pages are generated
from the JSON files the workflows already write.

**Tech Stack:** Rust (no new dependencies), vanilla JS lab, GitHub Actions.

**Spec:** the standing rule, the v3 plan's "After v3" list, and README "Honest limits".

## Global Constraints

- Determinism: same seed, same run, byte for byte; native == WASM == golden.
- Correct build: 0 failures and 0 unknown in every Actions sweep, every profile.
- No new crate dependencies in `crates/faultline`.
- Local runs under about 5,000 seeds or 3M model-checker states (8 GB laptop).
- Prose: real numbers from `docs/results/`, no em-dashes.

## Review Focus

- A generic model checker must give Raft the same state counts as v3 (pinned test).
- VR in timeless mode must not gain behaviours the timed replica cannot have, or a VR bug the
  checker finds would not be real: state the abstraction in the doc comment and test that each
  planted VR bug's trace replays in the timed simulator.
- Joint consensus must keep the old majority and the new one both required during C(old,new);
  a test where only one majority acks must not commit.
- Report pages must render from the JSON alone, with no number typed by hand.

---

### Phase 1: VR in the model checker

- [x] `mc::Checkable` trait (canonical `encode`, `timeless` tick, `crash`/`restart`), implemented
  for `Node` and `VrReplica`; `McState<R>`; `faultline mc --protocol vr`.
- [x] Raft counts unchanged (the v3 pinned test). VR: `vr_skip_recovery` and
  `vr_truncate_on_prepare` found with shortest traces; the correct VR build fully explored at a
  small bound.
- [x] mc workflow runs the VR bound; README table, lab panel protocol switch.

### Phase 2: Joint consensus

- [x] `RaftConfig.joint` (off by default): membership changes go through C(old,new) then C(new),
  as in the Raft paper section 6; commit and elections need both majorities while joint.
- [x] Planted bug `joint_single_majority` (counts only the new majority while joint). Pinned seed;
  model checker finds it on 3 to 4 nodes.
- [ ] Profile `joint`; sweep; README; lab.

### Phase 3: Coverage-guided search for VR

- [ ] Coverage features for VR (status changes, view moves, recovery rounds, normal-view gaps).
- [ ] `faultline hunt --protocol vr` against `vr_truncate_on_prepare` (1 in 20,000 at random):
  does guidance find it sooner? Publish the honest result in `search.json`.

### Phase 4: Report pages

- [ ] The lab gains a "Results" view rendered from `sweep.json`, `mc.json` and `search.json`:
  one row per bug with its detector, rate, shrink sizes and a link to its gallery run.
- [ ] README links to it; card if a figure changes.

### Phase 5: Writing

- [ ] `docs/design.md` refreshed for v2 to v4 (generic simulator, Elle, PreVote, the model
  checker's sharing) and a second write-up: what PreVote changes and what it does not, with the
  model-checker result that it pushes `vote_not_persisted` deeper.
