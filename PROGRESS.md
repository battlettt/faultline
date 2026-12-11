# Progress

Pause-safe log for the Faultline build. Read this first when resuming.

Plan: `docs/superpowers/plans/2026-11-28-faultline.md` (v1, done), `docs/superpowers/plans/2026-11-28-faultline-v2.md` (v2, done), `docs/superpowers/plans/2026-11-29-faultline-v3.md` (v3, done), `docs/superpowers/plans/2026-11-29-faultline-v4.md` (v4, done), `docs/superpowers/plans/2026-11-29-faultline-v5.md` (v5, done), `docs/superpowers/plans/2026-11-30-faultline-v6.md` (v6, done), `docs/superpowers/plans/2026-11-30-faultline-v7.md` (v7, done), `docs/superpowers/plans/2026-11-30-faultline-v8.md` (v8, done), `docs/superpowers/plans/2026-11-30-faultline-v9.md` (v9, done), `docs/superpowers/plans/2026-11-30-faultline-v10.md` (v10, done). Design: `docs/design.md`.

## Current phase

v22 done (Multi-Paxos with snapshots, bugs 30 to 32, sweep and mc folded into the README). Next:
pick v23 from the honest limits (Paxos membership or leadership transfer, VR snapshots, search). The latest entries are at the end of "Next step". Standing
rule: keep going; never stop at "done" while an improvement can be named.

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

## Done in v3

- Phase 1: golden fingerprints cover txn and VR (40 seeds).
- Phase 2: strict serializability (real-time edges, transitively reduced; `-realtime` kinds;
  violation `strict_serializability`); bug `txn_follower_read` (19,997 / 20,000, real time only).
- Phase 3: PreVote (`prevote` profile, off by default): 10% fewer leaders elected, 3.7% more ops
  completed over 20,000 seeds; bug `prevote_as_vote` (6,068 / 20,000); PreVote in the model
  checker (`--prevote`).
- Phase 4 (part): model-checker states share unchanged nodes (Rc), copy-on-write KV maps and
  shared durable storage: peak memory halved (979 to 492 MB on commit_prior_term).
- Phase 5: `docs/case-study.md` (the VR bug the sweep found), bug `vr_truncate_on_prepare`
  pinned to seed 9112, gallery entry.

## Done in v4

- Phase 1 (part): `mc::Checkable` (encoding, symmetry flag, Leader Completeness hook);
  `McState<R>`; `faultline mc --protocol vr`; timeless VR. Raft counts unchanged (pinned).
  `vr_skip_recovery` found in 6 steps (1,453 states), `vr_truncate_on_prepare` in 20 (1,851,478
  states, unlimited drops) where random search catches it 1 in 20,000. Correct VR complete at
  view 1, 1 proposal: 22,052 states. Lab: two VR buttons.

- Phase 1 results (Actions, 2dc4152): Raft and VR correct builds clean to 8M states (6 to 9 GB);
  15M does not fit the runner. Build 02 card updated (0 in 120,000, 14 of 14, 20 steps).
- Phase 2: `RaftConfig.joint`, `EntryData::Joint`, `ConfigChange::Replace(mask)`, one
  `quorum_value` helper for every majority; `joint` profile (swap up to two voters at once);
  `joint_single_majority` (seed 62; 36 of 2,000 locally); mc `--joint --voters --reconfigs`
  finds it in 14 steps; correct joint complete at 2,334,207 states (4 nodes). My first version
  failed 13.5% of correct runs (followers ignored Joint entries when refreshing config).
- Sweep (0cf89eb): `joint_single_majority` 248 of 20,000 (1.2%), seed 62, shrinks 35 to 5;
  correct build 0 in 140,000 across seven profiles (joint added).
- Phase 5: `docs/design.md` refreshed for v2 to v4 (Replica trait, VR, Elle, PreVote, joint
  consensus, search, model checker); `docs/prevote.md` (what PreVote changes and what it does
  not; `vote_not_persisted` with PreVote: complete and clean at 4 messages, 86,001 states;
  14 steps at 5; 13 steps at 6).

## Done in v5

- Actions (77221ad sweep, 09c91d7 mc): correct build 0 in 180,000 across nine profiles;
  `commit_needs_all` 11,769 of 20,000, `vr_view_change_needs_all` 5,788. Model checker with the
  compact frontier: Raft c2 complete at 16,451,245 states, VR c5 complete at 18,094,421, the rest
  clean to 40M, peak under 2 GB.

- Phase 1 (part): `Fault::Settle { down }` (heal, reset network and drift, restart all but a
  minority, crash that minority); `ViolationKind::Liveness`; profile `liveness` (10 s of faults,
  settle, 8 s tail; ops called 3 s after the settle must complete; none called is `unknown`). The
  first tail (5 s) left a 0.5 s window, which hid 235 stuck runs; the `unknown` rule exposed it.
  VR runs where a majority has no state at the settle are out of model (`Replica::lost_state`,
  `disk_lost`). Planted bug `commit_needs_all` (seed 2): 1,204 of 2,000 locally (1 unknown),
  liveness only. Correct Raft 0 of 2,000; correct VR 0 of 2,000 with 1,701 out of model under
  Raft's nemesis, so VR liveness runs now use a nemesis inside VR's model (no leader crashes or
  rolling restarts; a crash only while fewer than f others are down or within 2 s of restarting):
  129 of 2,000 out of model, 0 failed. Fingerprints unchanged.
- `vr_view_change_needs_all` (seed 1): a new VR primary waits for every DoViewChange. 588 of
  2,000 locally, liveness only, 1,239 excused (the bug strands replicas before the settle);
  shrinks 29 to 3 faults. Seventeen planted bugs.

- Phase 2: model-checker levels wider than 20,000 states are rebuilt from the parent table
  (`Frontier`), not held: stale_snapshot 3.26 GB to 167 MB at the same speed; mc default 40M.
- v4 Phase 3 result (hunt, b766836): `vr_truncate_on_prepare` random 0 of 10 trials, swarm 6,
  pct 3, coverage 6; README rows for it and `joint_single_majority`.

## Next step

- v8 done (fixed_election_timeout 3,561 / 20,000; Actions 22019d3), plus liveness stories in
  `explain`, the gallery entry and a design.md refresh for v5 to v8. Lab recovery histograms (ddb46c9); sweep dispatched for
  their bins. v9: VR excuse judged against the correct build (committed).
  v9 Actions (2773f17): vr_view_change_needs_all 16,954 / 20,000, 1,296 excused.
- v10 done: model-checker progress probe (`mc --progress K`). Lab button for it (086e5ce).
  mc Actions (4501f3b): VR probe complete at 18,094,421 states (229 s); Raft probe clean to 40M
  (456 s); both liveness bugs 1 step.
- v11 done (31318ec): the probe with membership changes found a real Raft liveness bug (a
  removed leader never campaigned); fixed, kept as planted bug 19 `removed_never_campaigns`
  (mc 13 steps; seeds 0..40,000 never; hunt random 1 in 15,000, pinned 8589938917). `joint_liveness` profile; removed servers give no
  client hint (client livelock). Actions (31318ec): correct build 0 in 220,000 (eleven profiles); removed_never_campaigns 0 /
  20,000 seeds; mc b12 13 steps, c10 joint probe clean to 40M (461 s). Settle excuse now covers a majority kept down (mutated
  schedules from coverage search). Next: v12.
- v12 (938d79c): aimed nemesis (RemoveLeader then IsolateLeader, `aim_membership`); bug 19 3 in
  10,000 locally, pinned seed 3. Probe clean at four more membership bounds. Removed servers
  campaign only through PreVote (3abc814). Actions: bug 19 7 / 20,000; correct 0 in 220,000; hunt
  coverage 10 of 10 on bug 19. v13: VR probe at two views complete,
  7,859,146 states (c11, 280ffc5); `joint_liveness_prevote` (6a19f9f), 0 in 240,000 across twelve
  profiles; c12 complete at 1,538,854 states on Actions.
- v14 (8c1a4fe): parallel model checker, report identical for any worker count (26.2 s to 12.0 s
  on 8 cores); lab button for the correct build under joint consensus with the probe (107,551
  states); c13 (joint plus a drop) in the mc workflow; canonical keys built in reused buffers (one worker
  26.2 s to 20.9 s). Leadership transfer and bug 20 `transfer_forces_vote` (9599be2): mc 18
  steps; sim 84 / 2,000 locally, seed 31; correct build complete at 18,473,475 states.
  Bug 21 `transfer_keeps_lease` (1451e4c): a real bug in my transfer, leases kept after
  TimeoutNow; fixed; aimed nemesis 53 / 4,000, seed 61. c13 clean, 8,389,244 states.
  Follower reads and bug 22 `follower_read_no_wait` (dc0f3c9): 142 / 3,000 locally, seed 0.
  The 20,000-seed sweep failed one correct `transfer` run (seed 19083): a restarted leader counted
  a round echoed on a reply to its old term; replies to an older term now echo round 0 (d1a30ca).
  Actions (0b0a5db): correct build 0 in 300,000 across fifteen profiles; bugs 20 / 21 / 22 caught
  925 / 338 / 860 of 20,000; transfer + PreVote complete at 23,902,417 states. Model checker
  reads (`--reads`, 4d5cf13): stale_leader_read in 15 steps. That first version left read state
  out of the canonical encoding (unsound; its 86,754 "complete" was wrong); fixed with rounds and
  pending reads encoded when reads are on, `--max-round`, `--follower-reads`: bug 22 in 17 steps,
  correct complete at 18,001,697 states (4 in flight).
  Bug 23 `stale_round_echo` (the sweep's ReadIndex find), pinned 19083; mc does not reach it
  (about 28 steps; 30M states reach depth 23). Site card updated (ca48e83).
  `leader_restart` profile (8e5a838): bug 23 6 / 20,000; correct 0 in 320,000 across sixteen.
  Lab mc buttons for follower reads (b0f3e36). Learners (79bfd1f): catch-up rounds before the
  change; bug 24 `learner_counts` 19 / 3,000 locally, seed 122; mc finds it in 21 steps, correct
  complete at 11,292,457 states (b5df56e).
  Actions sweep 79bfd1f: bug 24 152 / 20,000; correct 0 in 340,000 across seventeen profiles.
  Lab mc buttons for learners (2b68152); story beats for learner catch-ups (16198d4).
- v15: storage corruption (455e8c5). Crash mode Corrupt: power loss plus one synced entry that
  fails its checksum on restart. The node drops it and the rest and abstains from elections
  (votes, pre-votes, campaigns, TimeoutNow) until its log holds an entry from a later term;
  repair term kept with term and vote. Bug 25 `corrupt_truncates` (votes at once): 312 / 2,000
  locally, seed 6; correct 0 / 5,000. Profile `corruption`. Lab: Damage an entry button; story
  names the damaged entry. Model checker `--corruptions K` (958100e): bug 25 in 15 steps; correct
  complete at 13,935,079 states (term 3, 1 proposal, 1 crash, 3 in flight).
  Actions sweep 455e8c5: bug 25 2,849 / 20,000; correct 0 in 360,000 across eighteen profiles.
- v16: expiring client sessions (5498ad3), dissertation 6.3. Leader stamps commands; the state
  machine expires by the newest applied stamp; Expired reply, client opens a new session (wire id
  + 65536 per session). Bug 26 `session_expiry_local_clock`: 1,888 / 2,000 locally, seed 0 (one
  isolate-the-leader fault after shrinking); correct 0 / 5,000 with 10 to 25 expiries per run.
- v17: wall clock steps (c86d308). ClockStep / ClockStepLeader move the wall clock only. Bug 27
  `lease_wall_clock`: 90 / 5,000 locally, seed 21 (40 faults to 3); correct 0 / 5,000.
  Combined profiles (aaa4a11): combined, combined_lease, 0 / 10,000 each.
- v18: snapshots in parts (Raft paper Figure 13). Leader sends one part per ack; follower
  collects per (index, term), asks for part 0 on a stray middle part. New invariant: every
  snapshot at one index holds the same state (Output::Snapshot, not in the fingerprint). Bug 28
  `snapshot_chunks_mixed` (parts by number only): 108 / 3,000 locally, seed 1 (51 faults to 7);
  correct 0 / 3,000 on snapshot_parts. Profile snapshot_parts snapshots every 8 entries.
  Actions sweep aaa4a11: bug 26 16,215 / 20,000, bug 27 382 / 20,000; correct 0 in 440,000
  across 22 profiles. Actions sweep 35a8a51: bug 28 712 / 20,000 (41 faults to 8); correct
  0 in 460,000 across 23 profiles.
- v19: model checker sends snapshots in parts (`--snapshot-parts`): bug 28 in 23 steps (40,933
  states); correct complete at 256,247 (term 1, 3 proposals, 1 drop); 5M states clean at term 2
  with a crash. Snapshot ghost and per-peer part progress encoded only when parts > 1.
  mc at HEAD dispatched: 46640815016 (b16 to b18, c21 to c23).
- v20: tried bug ack_last_index (ack to own log end); unreachable (no-op + exact backoff), written
  up in design.md, not planted. One-way link faults: Deafen / Mute / DeafenLeader / MuteLeader,
  profile one_way; correct 0 / 3,000; deaf-leader test (CheckQuorum steps it down).
  v20b: liveness_one_way (settle, then the leader deaf for good). Finding: without PreVote a deaf
  server with an up-to-date log stalls the cluster (224 / 1,000; votes granted reset timers;
  test seed 7). Profile runs with PreVote: 0 / 2,000. Bug 29 no_check_quorum: 1,000 / 1,000,
  seed 0. VR: deaf primary stalls 490 / 500 (no CheckQuorum in the papers); vr_check_quorum
  setting (primary with no majority answering starts a view change), on in liveness_one_way:
  0 / 1,000 (26 out of model: a deaf node counts as down after the settle). Bug 29 in VR 494 / 500.
  Sweep 46644502272 (28dbd33): 1 unknown in combined (checker budget), no failure; finding the
  seed. Next: fold mc 46640815016; sweep again; site card.
- v21: the unknown was combined seed 10426: indeterminate Puts/Appends kept the search above 4M
  steps. Checker now drops an indeterminate write whose value no read of its key ever shows (it
  can always be placed "never"); the seed passes in 192 steps, catch rates unchanged
  (stale_leader_read 418 / 1,500, lease_from_ack 256 / 1,500). Sweep re-dispatched at HEAD.
- v21b: Multi-Paxos, the third protocol (`paxos/`, `--protocol paxos`, profile `paxos`, lab
  selector and inspector, three mc buttons). Correct: 0 / 3,000 on paxos, combined, one_way,
  sessions, liveness_one_way locally; mc correct complete at 284,749 states (max-term 2, 1
  proposal). Bugs 30 to 32: paxos_forget_promise (1 / 3,000 random, seed 2898; mc 11 steps),
  paxos_first_value (386 / 3,000, seed 1; mc 18), paxos_stale_learn (1,600 / 3,000, seed 2; mc 14).
  Finding: a deaf leader stalls Paxos twice (no quorum check 300 / 300; quorum check only
  103 / 300, the deposed leader's Prepares depose each new leader); sticky leader under `prevote`
  ends it. Invariant details now say term, view or ballot. Lab gallery: two Paxos cards; compare
  runs all three protocols.
- v22: Paxos snapshots (compaction at the Raft threshold; Promise carries a snapshot when the
  acceptor compacted past `from`; Snap to lagging acceptors). Correct 0 / 3,000 on five profiles;
  mc correct complete at 1,311,194 states (max-term 3, 3 proposals, compaction at 2). Pinned
  stale_learn seed moved 2 to 0. Sweep e198fe4 failed 2 / 20,000 on liveness_one_way-paxos
  (seed 4073): promising the deaf server's Prepares reset the healthy pair's timers; under
  prevote a promise no longer resets it (0 / 20,000). mc at e198fe4 done (9515cb0). Sweep at
  ec8873b: correct 0 / 560,000 (28 sets); paxos bugs 9, 2,379, 12,370 / 20,000. README rows in.
- v23: audit of v22. The mc compared snapshots only with snapshot_parts > 1, so Paxos compacted
  slots went unchecked (leader completeness skips them). Now on for Paxos; a mutation (installed
  snapshot emptied) goes from unseen in 2M states to 15 steps; correct build still 1,311,194.
  Bug 33 paxos_promise_offset (1,489 / 3,000; mc 16). BugSet is u64. Card said 28 profiles; it is
  25 (28 profile and protocol pairs). mc and sweep re-dispatched: fold in, then the card's 33.
- v24: Paxos leadership transfer (TimeoutNow, transfer Prepare skips the sticky rule). Correct
  0 / 3,000 (transfer profile); mc correct complete at 2,069,436 states (max-term 3, 2 proposals,
  1 transfer, 3 messages). Bug 34 paxos_transfer_skips_phase1 (495 / 3,000; mc 8). Also running:
  scripts/mutants.py breaks the Paxos code one line at a time and records which check notices.
  Result: 20 of 25 caught (docs/results/mutants-paxos.json). Two survivors were real gaps and now have
  hand-driven tests in paxos/tests.rs; three look harmless. Sweep 46874017957 (bug 34) is running;
  mc must be dispatched again for b23 and c27 after 46871490017 lands. Then the card: 34 of 34.
  Next: the same one-line breaking for Raft and VR.
  Sweep at 8fb3fbc: 34 of 34, correct 0 / 580,000 (29 sets). mc at 07befae folded in (b22, c24-c26
  with the snapshot check). Card updated. VR: two survivors now have tests. The Mac ran out of
  memory, so mutants run in the mutants workflow. Mutants run 46892984788:
  caught 20 / 25 Paxos, 16 / 22 Raft, 12 / 22 VR. Nine misses are real gaps, each with a test that
  was seen to fail on its mistake; twelve look harmless by reasoning. mc at 501b88d is folded
  in: 0 violations in 29 correct runs. c29 (VR, term 3, no drops) reached only 2,032 states, so it
  shows nothing; it now allows drops. The Paxos mutants run is dispatched again with the term-5
  bound: does it catch "keeps old ballots on merge"? Cancelled macOS CI jobs never got a runner.
  
- v25: profiles `churn` and `late` (`NetConfig::late_ppm`). Missed mistakes rerun at 20,000 seeds
  each way: 3 of the 9 real gaps are ever caught, rarely (docs/results/mutants-missed-*.json). mc at
  9b03e1e: 0 violations in 29 correct runs; VR at 3 views stops at 40M states.
- v26: profile `leads_twice` (late messages, handovers, quick leader restarts). 4 of the 9 real gaps
  are now caught at random (68, 21, 5 and 1 in 20,000). In ci and the sweep from here on. Next:
  look at the five still unseen. Sweep at 87538a2: 34 of 34, correct 0 / 600,000 (30 sets, 26
  profiles; leads_twice runs under Raft only there).
- v27: missed mistakes rerun at 100,000 seeds per profile: 6 of 9 real gaps caught at random. Still
  unseen: stale acks in Paxos and VR (need five servers), and VR's recovery nonce. Next: a fault
  aimed at VR that crashes a server twice while its first recovery answers are held.
- v28: profile `echo` (second copies of messages up to 6 s late; partitions and double crashes in the
  order old answers need). At 20,000 seeds it catches VR's recovery nonce (10) and Raft's stale acks
  (41, from 5); correct code 0 under all three protocols. Stale acks in Paxos and VR are still unseen.
  Sweep at 7d64982: correct 0 / 660,000 (33 sets, 27 profiles), 34 of 34 bugs. At 100,000 seeds echo
  catches the nonce 43 times, VR stale acks 3, Paxos stale acks 0.
- v29: profile `echo_lead` and fault `PartitionOnLead` (cut the network as a chosen server wins). The
  first version caught nothing new: the server whose old answer mattered was cut off from the leader
  it had to reach. Rebuilt (40470a3 on branch echo), at 20,000 seeds it catches stale acks in Paxos
  20 times and in VR 178 times. CI also now checks the Paxos transfer result, which it ran but ignored.
  At 100,000 seeds: Paxos stale acks 89, VR stale acks 820, VR nonce 43; all nine gaps are now caught
  at random. Sweep at f7ef17b: 34 of 34, correct 0 / 720,000 (36 sets, 28 profiles). Card updated.
  The Raft results come from the log of 47005059467 (two runs saved the same file; now fixed).
- v30: profile `old_entries` (`Scenario::append_max` 1, and the cuts of Figure 8). At 20,000 seeds it
  catches "Raft commits an old entry too early" 63 times, and "matched may go back" hangs (a resend
  storm, so not harmless; test added and seen to fail on the mistake). Real gaps are now ten.
  Sweep at 0416321: 34 of 34, correct 0 / 740,000 (37 sets, 29 profiles). In the README and on the card.
- v31: profile `leftovers` (echo at 600,000 ppm and one entry per message). Seed 4892 of `echo` showed
  the path to "claims to hold leftover entries": an old message makes a new leader start again from its
  snapshot, and it resends in batches to a follower that still holds leftovers. At 20,000 seeds the
  profile catches it 7 times (echo: 1) and "applies leftover entries" 391 times. Correct code 0.
  In flight: mutants missed-only at 100,000 and the sweep with 38 sets, both on main at this commit.
  Next: fill the README table (columns old_entries and leftovers), totals, card.
- v32: the cost of the eleven "harmless" mistakes (mutants.yml input `cost`). "No resend" is not
  harmless: Paxos finishes 14% less work under churn, VR about 3% less. Tests for both, seen to fail on the
  mistake. Real gaps are now twelve, nine look harmless. Card updated
  (twelve gaps, 0 in 760,000, 30 profiles; sweep at c909c91, 38 sets).
- v33: scripts/check-cost.py in ci: work done and events against docs/results/cost-baseline.json
  (bless it after a change that is meant to alter them). Notices all three costly mistakes.
- v34: deep model check of the missed mistakes (mutants.yml input `deep`). Nothing found, but the known
  real gaps were not found either, so it is no evidence (five servers: 10 states in Raft). Of the nine
  still called harmless, Paxos "promises any ballot" adds 5% to 13% leader changes and Raft "grants votes
  for old terms" costs up to 1% of the work.
- v35: `faultline check FILE` judges a history recorded from any system: Jepsen EDN, JSON
  lines or log lines; registers with read, write and cas, and list-append transactions. Validated against
  Porcupine's 102 etcd histories with published answers (scripts/check-porcupine.py, in ci): 102 of 102 agree,
  after a fix for unknown cas (first try 96). The lab checks
  a pasted history too (CMD_CHECK, scripts/lab-check.mjs in ci).
  Mutants missed-only at 100,000 (run 47024188856) done and in the README: all nine caught 46+ times.
- v36: cut a wrong imported history down to the answers that prove it wrong (check/core.rs),
  using only cuts that cannot make a correct history wrong. CLI and lab. Run 47086107628: 79 wrong etcd
  histories, median 67 calls to 5 answers, largest 38.
- v37: three real etcd servers under freezes and kills, judged by `faultline check`
  (scripts/real-etcd.py, real.yml). Default reads should pass; serializable reads are the control and must
  be caught. Run 47093590238, 20 rounds of 60 s each: default 20 of 20 correct, serializable 20 of 20 caught.
- v38: each etcd server in its own network namespace; faults cut, deaf and slow added.
  Run 47100626494, 20 rounds of 60 s each: default 20 of 20 correct, serializable 20 of 20 caught.
- v39 (moved from Claude Code to T3 Code on 2026-12-03; Claude Code paused):
  - Failed compare-and-sets without an error are now checked as evidence (`OpKind::CasFail`) that the key
    held another value; proptest brute-force oracle and `core` random minimality tests both extended to cover
    it, plus WASM `lab-check.mjs`.
  - Real etcd now faults up to two of three servers at once (`MAX_FAULTY = 2`, reaching quorum loss).
    Re-checking run 47124112196 exposed a 100M-step search blowup on keys with 20+ indeterminate writes before
    a failed cas; fixed with exact two-pass pruning and bounded selection of unobserved unknown writes
    (`select_unseen`), bringing all 40 rounds under 50 ms each.
  - Two-phase `core::core` (drop observations before weakening writes) cut Porcupine's 102-history run from
    48.4 s (40 s before v39) to 26.7 s and reduced max proof size from 48 (38 before v39) to 23 (median 5,
    102 of 102 agree).
  - Run 47170411894 (both v39 changes together, 20 rounds of 60 s each): default 20 of 20 correct
    (162,711 ok, 25,957 failed cas, 24,714 unknown, 20,897 dropped packets), serializable 20 of 20 caught
    (176,664 ok, 27,710 failed cas, 24,073 unknown, 19,287 dropped packets; proofs 2 answers in 12 rounds,
    3 in 8). Saved in `docs/results/real-etcd-quorum.json`.
  - Next (v40): pick from honest limits (bridge partitions / asymmetric cuts between server pairs in
    `real-etcd.py`, VR snapshots, or Multi-Paxos membership changes).
- v40: VR snapshots (`vr_snapshots` profile, `mc --vr-snapshots`) and bug 35 `vr_dvc_log_len` (seed 2, shrinks
  37 to 2; 374 / 3,000 locally; mc finds it, leader completeness, 11,374 states). Correct: 0 / 3,000; mc complete at
  330,709 states (2 proposals) and 3,484,848 (3 proposals), term 1, 4 messages, no faults.
  Real etcd with bridge cuts and low snapshot thresholds, run 47177888193: default 20 of 20 correct,
  serializable 20 of 20 caught (`docs/results/real-etcd-bridge.json`). Sweep at 9586cd8: 35 of 35
  (bug 35: 2,352 / 20,000), correct 0 / 780,000 (39 sets, 31 profiles). mc: 0 violations in 31 correct runs; VR
  snapshots complete at 25,534,750 and 18,062,351 states. ci green on Linux and macOS. In the README and on the card.
- v41: Multi-Paxos membership changes (`paxos_membership`, `paxos_membership_liveness`, `mc --protocol
  paxos --joint --reconfigs N`). A config chosen in slot s governs slots from s + alpha (4 in the simulator, 1 in mc); a
  leader runs phase 1 again with the new acceptors. Bug 36 `paxos_config_skips_phase1` (seed 3; mc finds it in 24
  steps, 3,012,858 states, 4 nodes). Also fixed in the base protocol: a leader never resent slots a restarted
  acceptor had forgotten were chosen (liveness only). Removed servers are told what was chosen (`Chosen`), and tell the
  new members until a majority answers. mc pins moved: 293,124 and 1,395,925 states. Sweep at 688752b: 36 of 36 (bug 36: 438 / 20,000), correct 0 / 820,000 (41 sets). mc: 0 violations
  in 34 correct runs; Paxos membership complete at 1,602,560, 32,075,813 (crash) and 39,919,177 (4 nodes) states.
  ci green on Linux and macOS at 688752b. In the README and on the card.
- v42: damaged log entries under Multi-Paxos (`paxos_corruption`, `paxos_corruption_liveness`, `mc
  --protocol paxos --corruptions N`). Bug 37 `paxos_damaged_promises` (seed 1; mc finds it in 12 steps, 111,153 states;
  417 / 4,000 locally). Correct: 0 / 5,000; mc complete at 6,435,418 states. Simulator fix: whether a settle leaves
  too few servers with their state is now judged after the restarts, not before. CI's property test found a false
  alarm in the linearizability checker's pruning (from 53cdc3c): an unknown CAS from the initial state can explain a
  failed CAS that expects another value. Fixed (f1f2e3c); 450,000 property cases clean. Sweep at 694087e: 37 of 37
  (bug 37: 2,035 / 20,000), correct 0 / 860,000 (43 sets). mc at 6034223: 0 violations in 36 correct runs; Paxos damaged
  entries complete at 6,435,418 and 9,350,114 states. ci green on Linux and macOS at f1f2e3c. In the README and on the card.
- v43: VR membership changes by epochs (`vr_membership`, `vr_membership_liveness`, `mc --protocol vr
  --joint --reconfigs N`). Views carry the epoch in the top 32 bits; the configuration op ends the epoch once committed;
  StartEpoch / EpochStarted. Bug 38 `vr_epoch_before_commit` (seed 7; 81 / 2,000 locally; mc 13 steps, 90,440 states).
  Found while building it: VR's `f = (n - 1) / 2` is not a majority for an even member count (the model checker, 6
  steps); a restarted non-member that took StartEpoch rejoined an epoch it had worked in at its first view (sweep seed
  402, state machine safety); spares had no initial configuration to recover with. Liveness: StartEpoch resent by
  retired replicas and by members on their timer; no primary hint from non-members; admin changes not retried after
  the settle, even one queued before it (no fingerprint moved; CI's first sweep caught seed 7537 of
  `vr_membership_liveness`, a retry queued before the settle that fired after it). Local: correct 0 / 5,000 on both profiles (175 out of model in liveness); mc
  complete at 2,493,272 (3 nodes) and 20,033,660 (4 nodes), 40M with a crash, no violation. Sweep at a461826: 38 of 38
  (bug 38: 790 / 20,000), correct 0 / 900,000 (45 sets; 724 out of model in vr_membership_liveness). mc at dd022bf:
  0 violations in 39 correct runs; bug 38 in 13 steps. ci green at a461826. In the README and on the card. Paused here
  by the user on 2026-12-08.

## Finished

- v1.0.0 (2026-12-10): the project is finished at v43 and released as v1.0.0. No further versions are
  planned. Left open, and listed under "Honest limits" in the README: VR membership changes with VR
  snapshots (the configuration would have to travel in the snapshot), Multi-Paxos and VR membership
  changes in the other profiles, and a model checker that stays bounded.

## Notes

- Nack pacing: a leader only retries an append at once when it backed `next` off; otherwise it
  waits for the heartbeat. Without this, a follower that lost acked entries caused an event storm.
- CheckQuorum masks the lease bug: a leader that loses its quorum steps down before its lease
  could serve a stale read. `lease_from_ack` therefore also turns CheckQuorum off.

## Known issues

- `faultline run --scenario FILE` replays a scenario or a shrink output; `--events` prints it.
- PreVote is off by default (v1 fingerprints). Without it a partitioned node that rejoins with a
  higher term deposes a healthy leader (liveness only).
- Local runs: keep sweeps under ~5,000 seeds (8 GB laptop). Big sweeps go to Actions.
- Model checker memory: fixed in v5 by the compact frontier (40M states under 2 GB).
- `txn_split_apply` needs the deferred parts: logging all parts back to back is never caught,
  because nothing can land between adjacent entries.

## Local toolchain

Rust comes from Homebrew's keg-only `rustup`: `export PATH=/opt/homebrew/opt/rustup/bin:$PATH`.
