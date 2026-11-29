# Progress

Pause-safe log for the Faultline build. Read this first when resuming.

Plan: `docs/superpowers/plans/2026-11-28-faultline.md` (v1, done), `docs/superpowers/plans/2026-11-28-faultline-v2.md` (v2, done), `docs/superpowers/plans/2026-11-29-faultline-v3.md` (v3, in progress). Design: `docs/design.md`.

## Current phase

v3 Phase 2 (see the v3 plan). Phase 1 (golden fingerprints for txn and VR, 40 seeds) done. v2 is done: all five phases pushed and green, README and the
Build 02 card updated. Standing rule: keep going after v3 too; never stop at "done" while an
improvement can be named.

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

## Done in v2

- Phase 1, search: `Stall` fault (PCT-style), swarm profiles, AFL-style coverage map and corpus
  fuzzer, `faultline hunt`, hunt workflow. Results in `docs/results/search.json`: coverage doubles
  the trials that catch `commit_prior_term` (8 of 10 against 4), cuts `vote_not_persisted` first
  catch from 1,517 runs to 513; swarm cuts `eager_config` from 515 to 218.
- Phase 2, model checker (`mc/`): BFS over the real `raft::Node` in timeless mode, 128-bit state
  hashing, symmetry reduction, shortest traces. Finds `vote_not_persisted` (9 steps),
  `ack_before_fsync` (13), `commit_prior_term` on 3 nodes (42), `stale_snapshot` (24 locally).
  Correct build complete at term 2, 1 proposal: 1.44M states. Lab panel runs it in the browser.
- Phase 3, transactions: `Op::Txn` list-append, `list_append` workload (`--profile txn`),
  `check/elle.rs` (G0, G1a, G1b, G1c, G-single, G2, lost update, incompatible order), bugs
  `txn_read_at_receipt` (every seed fails, shrinks to 0 faults) and `txn_split_apply` (about 40%).
  Lab: transactions profile, anomaly cycle view.
- Phase 4, VR: generic `Sim<R: Replica>`, `vr/` (normal operation, view change, recovery),
  `vr_skip_recovery`, `--protocol vr`, lab protocol selector, VR inspector, "same faults under the
  other protocol" comparison. The 20,000-seed sweep found a real VR bug (seed 9112, see README
  "The sweep found a bug in my VR"); fixed in 01f8efc. Correct build: 0 failures in 100,000 runs.
- Phase 5, lab: `#s=` share links (deflate, fingerprint-checked), gallery of 11 shrunk failures,
  "why it broke" (`explain.rs`, at most 15 beats), packed recordings (895 KB to 308 KB for seed 5,
  core run call 17.0 to 7.6 ms). Persistent SVG skipped: the cluster redraw is about 1 ms.

## Next step

- v3 Phase 2: strict serializability (real-time edges in Elle, `txn_follower_read`).

## Notes

- Nack pacing: a leader only retries an append at once when it backed `next` off; otherwise it
  waits for the heartbeat. Without this, a follower that lost acked entries caused an event storm.
- CheckQuorum masks the lease bug: a leader that loses its quorum steps down before its lease
  could serve a stale read. `lease_from_ack` therefore also turns CheckQuorum off.

## Known issues

- `faultline run --scenario FILE` replays a scenario or a shrink output; `--events` prints it.
- No PreVote: a partitioned node that rejoins with a higher term deposes a healthy leader
  (liveness only).
- Local runs: keep sweeps under ~5,000 seeds (8 GB laptop). Big sweeps go to Actions.
- Model checker memory: a 12M-state run starved the 16 GB Actions runner (the BFS frontier holds
  whole states). Keep runs at 5M or add a disk-backed or depth-first frontier first.
- `txn_split_apply` needs the deferred parts: logging all parts back to back is never caught,
  because nothing can land between adjacent entries.

## Local toolchain

Rust comes from Homebrew's keg-only `rustup`: `export PATH=/opt/homebrew/opt/rustup/bin:$PATH`.
