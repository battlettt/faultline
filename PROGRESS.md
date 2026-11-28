# Progress

Pause-safe log for the Faultline build. Read this first when resuming.

Plan: `docs/superpowers/plans/2026-11-28-faultline.md`. Design: `docs/design.md`.

## Current phase

Phase 4 of 8: planted bugs and catch rates (Tasks 1-4 done, Task 5 partly folded in).

## Done

- Workspace, PRNG (xoshiro256** + SplitMix64, forked streams), CI.
- Raft: election with CheckQuorum and leader stickiness, RequestVote retransmission,
  replication with conflict hints, snapshots and compaction, single-server membership changes,
  ReadIndex and lease reads, client sessions.
- Simulator: event queue, drifting clocks, network (partitions, bridge partitions, drop, delay,
  duplicate), crashes with four disk modes, leader-targeted faults, rolling restarts.
- Linearizability checker (WGL + cache, per key), property-tested against brute force.
- Online invariants (election safety, state machine safety).
- 8 planted bugs, CLI (`run`, `sweep`, `shrink`, `bench`, `fingerprints`), shrinker.
- WASM crate (JSON over linear memory), native == wasm fingerprints (golden file).

## Next step

- Raise catch rates for `vote_not_persisted` and `commit_prior_term` (0 in 1,000 seeds).
- Sweep workflow in Actions (`.github/workflows/sweep.yml`) writing `docs/results/sweep.json`.
- Web lab (`web/`), Pages deploy.

## Known issues

- No PreVote: a partitioned node that rejoins with a higher term deposes a healthy leader
  (liveness only).
- Local runs: keep sweeps under ~5,000 seeds (8 GB laptop). Big sweeps go to Actions.

## Local toolchain

Rust comes from Homebrew's keg-only `rustup`: `export PATH=/opt/homebrew/opt/rustup/bin:$PATH`.
