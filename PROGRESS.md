# Progress

Pause-safe log for the Faultline build. Read this first when resuming.

Plan: `docs/superpowers/plans/2026-11-28-faultline.md` (v1, done), `docs/superpowers/plans/2026-11-28-faultline-v2.md` (v2, in progress). Design: `docs/design.md`.

## Current phase

v2 Phase 1 of 5: smarter search (stall fault, swarm, coverage-guided fuzzing). v1 complete: lab live at https://battlettt.github.io/faultline/, portfolio Build 02.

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

- Later: PreVote; directed scenarios for the rare bugs.

## Notes

- Nack pacing: a leader only retries an append at once when it backed `next` off; otherwise it
  waits for the heartbeat. Without this, a follower that lost acked entries caused an event storm.
- CheckQuorum masks the lease bug: a leader that loses its quorum steps down before its lease
  could serve a stale read. `lease_from_ack` therefore also turns CheckQuorum off.

## Known issues

- No PreVote: a partitioned node that rejoins with a higher term deposes a healthy leader
  (liveness only).
- Local runs: keep sweeps under ~5,000 seeds (8 GB laptop). Big sweeps go to Actions.

## Local toolchain

Rust comes from Homebrew's keg-only `rustup`: `export PATH=/opt/homebrew/opt/rustup/bin:$PATH`.
