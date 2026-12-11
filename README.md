# Faultline

Break a Raft cluster on purpose, then prove whether it stayed correct.

**Live lab: https://battlettt.github.io/faultline/** (runs entirely in your browser, no server)

Faultline is a Raft key-value store, a deterministic simulator that owns its network, disks and
clocks, a linearizability checker, an Elle-style transaction checker, a liveness check, a bounded
model checker, and a shrinker. Two more protocols, Viewstamped Replication and Multi-Paxos, run
under the same simulator and checkers.
All of it is written from scratch in Rust with no consensus or checking libraries, and all of it
compiles to one 1.6 MB WebAssembly file (410 KB gzipped) that the lab runs in a worker.

Thirty-eight bugs are planted behind switches, most of them mistakes real systems have shipped. Turn one on, let the
nemesis loose, and a checker catches it. Then the shrinker cuts a 40 to 60 fault schedule down to
the few faults that matter, and the lab tells the failure as a short story.

**Status: finished.** Released as [v1.0.0](https://github.com/battlettt/faultline/releases/tag/v1.0.0) on 2026-12-10, after 43 versions. No further work is planned; [Honest limits](#honest-limits) lists where it stops.

[![ci](https://github.com/battlettt/faultline/actions/workflows/ci.yml/badge.svg)](https://github.com/battlettt/faultline/actions/workflows/ci.yml)
[![sweep](https://github.com/battlettt/faultline/actions/workflows/sweep.yml/badge.svg)](https://github.com/battlettt/faultline/actions/workflows/sweep.yml)

## Results

From [`docs/results/sweep.json`](docs/results/sweep.json), written by the
[sweep workflow](.github/workflows/sweep.yml) on GitHub Actions (Linux x86_64, 4 cores): 20,000
random seeds per bug, each a 10 second simulated run with 3 clients, crashes, partitions and the
rest of the nemesis.

| Planted bug | Caught | Detector | First failing seed | Faults, median of 5 shrinks |
|---|---|---|---|---|
| `no_dedup` | 17,093 / 20,000 (85.5%) | linearizability | 0 | 51 to 1 |
| `stale_leader_read` | 5,905 / 20,000 (29.5%) | linearizability | 5 | 45 to 4 |
| `ack_before_fsync` | 4,491 / 20,000 (22.5%) | state machine safety | 4 | 49 to 7 |
| `lease_from_ack` | 3,548 / 20,000 (17.7%) | linearizability | 2 | 37 to 3 |
| `stale_snapshot` | 28 / 20,000 (0.14%) | state machine safety | 536 | 40 to 22 |
| `eager_config` | 27 / 20,000 (0.14%) | all three | 256 | 33 to 5 |
| `vote_not_persisted` | 15 / 20,000 (0.07%) | election safety | 1064 | 43 to 22 |
| `commit_prior_term` | 1 / 20,000 (0.01%) | state machine safety | 2179 | 42 to 22 |
| `txn_read_at_receipt` | 19,999 / 20,000 (100%) | isolation (Elle) | 0 | 49 to 0 |
| `txn_split_apply` | 8,840 / 20,000 (44.2%) | isolation (Elle) | 3 | 39 to 5 |
| `vr_skip_recovery` | 18,670 / 20,000 (93.4%) | state machine safety (VR) | 0 | 49 to 3 |
| `txn_follower_read` | 19,997 / 20,000 (100%) | strict serializability | 0 | 49 to 0 |
| `prevote_as_vote` | 6,069 / 20,000 (30.3%) | election safety | 2 | 43 to 2 |
| `vr_truncate_on_prepare` | 1 / 20,000 (0.005%) | state machine safety (VR) | 9112 | 30 to 8 |
| `joint_single_majority` | 241 / 20,000 (1.2%) | state machine safety, election safety | 62 | 35 to 5 |
| `commit_needs_all` | 11,769 / 20,000 (58.8%) | liveness only | 0 | 52 to 1 |
| `vr_view_change_needs_all` | 16,954 / 20,000 (84.8%) | liveness only (VR) | 1 | 29 to 3 |
| `fixed_election_timeout` | 3,560 / 20,000 (17.8%) | liveness only | 3 | 37 to 1 |
| `removed_never_campaigns` | 7 / 20,000 (0.035%) | liveness only | 3 | 45 to 25 |
| `transfer_forces_vote` | 925 / 20,000 (4.6%) | state machine safety | 31 | 37 to 3 |
| `transfer_keeps_lease` | 338 / 20,000 (1.7%) | linearizability | 61 | 39 to 13 |
| `follower_read_no_wait` | 860 / 20,000 (4.3%) | linearizability | 0 | 37 to 4 |
| `stale_round_echo` | 6 / 20,000 (0.03%) | linearizability | 1220 | 45 to 23 |
| `learner_counts` | 152 / 20,000 (0.76%) | state machine safety | 122 | 33 to 4 |
| `corrupt_truncates` | 2,849 / 20,000 (14.2%) | state machine safety | 6 | 43 to 5 |
| `session_expiry_local_clock` | 16,215 / 20,000 (81.1%) | linearizability | 0 | 49 to 1 |
| `lease_wall_clock` | 382 / 20,000 (1.9%) | linearizability | 21 | 40 to 3 |
| `snapshot_chunks_mixed` | 712 / 20,000 (3.6%) | state machine safety (snapshots) | 1 | 41 to 8 |
| `no_check_quorum` | 20,000 / 20,000 (100%) | liveness only | 0 | 44 to 2 |
| `paxos_forget_promise` | 11 / 20,000 (0.1%) | state machine safety (Paxos) | 2898 | 38 to 8 |
| `paxos_first_value` | 2,378 / 20,000 (11.9%) | state machine safety (Paxos) | 1 | 51 to 5 |
| `paxos_stale_learn` | 12,365 / 20,000 (61.8%) | state machine safety (Paxos) | 0 | 51 to 2 |
| `paxos_promise_offset` | 9,859 / 20,000 (49.3%) | state machine safety (Paxos) | 7 | 43 to 4 |
| `paxos_transfer_skips_phase1` | 3,315 / 20,000 (16.6%) | state machine safety (Paxos) | 2 | 30 to 7 |
| `vr_dvc_log_len` | 2,352 / 20,000 (11.8%) | state machine safety (VR snapshots) | 2 | 41 to 2 |
| `paxos_config_skips_phase1` | 438 / 20,000 (2.2%) | state machine safety (Paxos membership) | 3 | 44 to 15 |
| `paxos_damaged_promises` | 2,035 / 20,000 (10.2%) | state machine safety (Paxos damaged entries) | 1 | 49 to 6 |
| `vr_epoch_before_commit` | 790 / 20,000 (4.0%) | state machine safety, election safety (VR membership) | 7 | 38 to 6 |

The liveness bugs run the `liveness` profile: 10 seconds of faults, then an 8 second quiet tail
(see "Liveness" below). `commit_needs_all` had 14 runs with nothing to check (`unknown`);
`vr_view_change_needs_all` had 1,296 runs outside VR's model, against 1,202 for the correct build.
`removed_never_campaigns` was a real bug in Faultline's Raft, found by the model checker (see
"Progress probe" below); plain random seeds missed it in 40,000 runs, a nemesis aimed at membership
(remove the leader, then isolate it) catches it, and the model checker finds it in 13 steps.

**The correct build: 0 violations in 900,000 runs** (20,000 seeds on each of the mixed,
membership change, joint consensus, lease-read, transaction, VR, VR with snapshots, Multi-Paxos, Multi-Paxos membership changes (safety and liveness), Multi-Paxos damaged log entries (safety and liveness), VR membership changes (safety and liveness), PreVote, Raft liveness, Raft
liveness with PreVote, joint consensus liveness with and without PreVote, leadership transfer,
transfer with lease reads, follower reads, leader restart, learners, damaged log entries,
expiring sessions, wall clock steps, snapshots in parts, one-way links, everything combined (with and without lease reads), VR
liveness, leadership transfer under Multi-Paxos, Raft leaders that may lead twice, old answers that arrive late (`echo` and `echo_lead`) under Raft, VR and Multi-Paxos, one entry per message (`old_entries` and `leftovers`), and a deaf leader under all three), 0 unknown verdicts. The
first run of the new transfer profiles failed once, and that failure was a real stale read in
ReadIndex (see "The sweep found a stale read in my ReadIndex" below).
Getting there took real fixes: the VR bug in "The sweep found a bug in my VR" below, and in v11 a
Raft membership liveness bug and a client that circled between removed servers (both in
[`docs/liveness.md`](docs/liveness.md)).

Speed: about 5.9 million simulated events per second on one laptop core, 8 to 10 million per
second across the 4 Actions cores including checking. Profiling in v6 removed 128-bit clock math,
state cloning in the linearizability search and a heap allocation per quorum count: measured side
by side with v5 on the same 400 seeds, about 7% more simulated events per second and about 30%
more checked scenarios per second, with every fingerprint unchanged. A full 10 second run with checking takes
about 2 ms natively and 30 to 150 ms in the browser.

Every bug has a pinned catching seed in a regression test
(`every_planted_bug_is_caught_at_a_known_seed`): it must fail with the bug and pass without it.

## What is in it

```
crates/faultline        the library
  raft/                 Raft as a pure state machine: no I/O, no clock, no threads
  sim/                  deterministic world: event queue, network, disks, drifting clocks, clients
  check/                online invariants + linearizability checker
  scenario.rs           seeded random fault schedules ("the nemesis")
  shrink.rs             delta debugging
  vr/                   Viewstamped Replication, behind the same Replica trait as Raft
  paxos/                Multi-Paxos with a stable leader, behind the same trait
  mc/                   bounded breadth-first model checker over the real Raft node and VR replica
  check/elle.rs         transaction isolation checker (list-append, Elle-style)
  explain.rs            "why it broke": a failing run as a short story
  bugs.rs               the planted bugs
crates/faultline-cli    run, sweep, shrink, bench, fingerprints, mc, hunt, check
crates/faultline-wasm   JSON in, JSON out over linear memory (no wasm-bindgen)
web/                    the lab: vanilla JS, SVG and canvas, core in a Web Worker
```

### Raft

Leader election with CheckQuorum and leader stickiness, log replication with conflict hints,
snapshots and log compaction, membership changes (single-server, or joint consensus), and a KV state machine with client
sessions for exactly-once writes. Linearizable reads three ways, chosen per scenario:

- **ReadIndex** (default): the leader records its commit index, confirms leadership with a round of
  heartbeats, waits for apply, then answers.
- **Lease**: the leader answers locally while its lease holds. The lease is timed from when the
  heartbeat was *sent*, not acknowledged, and shortened by the configured clock drift bound. It is
  only safe while real drift stays inside that bound, which the scenario declares.
- **Follower reads** (dissertation, section 6.4): any server can answer a read. A follower asks
  the leader for a read index; the leader confirms leadership with a quorum round as for its own
  ReadIndex reads and replies with its commit index; the follower waits until it has applied that
  far, then answers from its own state. The `follower_reads` profile sends each read to a random
  server. `follower_read_no_wait` skips the wait: the follower answers from whatever it has
  applied, so a read that starts after a write finished can miss it. Random runs catch it about
  once in 21 (142 of 3,000 locally); the model checker sends its reads only to leaders, so it cannot.

**PreVote** (Raft thesis, section 9.6) is a switch: before raising its term a node asks whether a
majority would vote for it, and voters say yes only when no leader is known to be alive. On the
same 20,000 fault schedules it elects 131,135 leaders against 146,077 without it (10% fewer) and
completes 4,978,561 client operations against 4,799,027. The gain is modest because leader
stickiness already ignores most disruptive candidates; PreVote closes the rest, where a rejoining
node's higher term reaches the leader in a reply. `prevote_as_vote` plants the obvious shortcut,
taking office on pre-votes alone; pre-votes are not exclusive, so two nodes win one term.

**Joint consensus** (Raft paper, section 6) is a second switch. A change to any new voter set goes
through C(old,new), where every election and commit needs a majority of the old set and a majority
of the new one, and then C(new), which the leader appends once C(old,new) commits. One helper
computes every quorum (commit index, votes, pre-votes, CheckQuorum, read rounds) as the lower of
the two majorities' values, so single-server changes run exactly as before and every golden
fingerprint holds. The `joint` profile swaps up to two voters for spares in one change.
`joint_single_majority` counts only the new majority while joint. The first version of my own
code failed 13.5% of correct `joint` runs: followers refreshed their configuration only for plain
config entries, so a follower never noticed it was in joint consensus and won elections with the
old majority alone. A one-line pattern fixed it; 2,000 local runs now pass.
[`docs/joint-consensus-bug.md`](docs/joint-consensus-bug.md) walks through one of those runs.

**Leadership transfer** (Raft dissertation, section 3.10): a leader asked to hand over to a voter
keeps replicating to it, and once that voter's log matches its own sends `TimeoutNow`. The target
campaigns at once, without PreVote, and its vote requests carry a transfer flag so the other
voters skip leader stickiness; the log check stays. The leader keeps serving while it waits and
gives up after an election timeout. The `transfer` profile adds a nemesis that hands leadership to
a random voter. `transfer_forces_vote` drops the log check for transfer votes, on the theory that
the old leader only hands over to a caught-up server. That theory breaks because the old leader
keeps committing while `TimeoutNow` is in flight: the model checker's 18-step trace commits a
write on the old leader and one follower, then the target wins that follower's vote and
overwrites the write. [`docs/leadership-transfer.md`](docs/leadership-transfer.md) walks through it.

**Learners** (dissertation, section 4.2.1), a third switch: a server being added first catches
up without a vote. The leader replicates to it in rounds, each ending when the learner holds what
the leader had when the round began, and proposes the change only after a round that took no
longer than an election timeout. Until then the learner counts toward nothing. The `learners`
profile runs the membership nemesis with the switch on: 0 failures in 2,000 local runs, and 0.7%
more completed client operations than plain single-server changes on the same seeds, a smaller
gain than I expected, because the nemesis rarely adds a server that is far behind. The planted
`learner_counts` counts the learner's copy toward a majority sized by the voters alone; with the
other voters cut off, the leader and a non-member commit a write a later leader overwrites (152 of
20,000 runs on Actions, seed 122, and a hand-driven test). The model checker, given one learner
catch-up on four nodes, finds it in 21 steps (377,095 states): the old leader takes a write,
the other two voters elect a new leader that puts its no-op at the same index, and the learner's
single ack lets the old leader commit and apply its write there. The correct build at that bound
completes at 11,292,457 states, clean.

**Damaged log entries** (after Alagappan et al., "Protocol-Aware Recovery for Consensus-Based
Storage", FAST 2018). The `corruption` profile adds a fifth crash mode: a power loss that also
damages one synced log entry, so it fails its checksum when the server restarts. The server drops
that entry and everything after it, which on its own is the usual fix and is not safe: it may have
acknowledged those entries and helped commit them. If it then votes, two servers that both lack a
committed write can elect a leader. So a server that found damage takes no part in elections (no
votes, no pre-votes, no campaigns, no `TimeoutNow`) until its log holds an entry from a term above
the one it was in. Only a leader elected without it can send such an entry, and by Leader
Completeness that leader holds every entry committed before. The repair term is stored with the
term and vote, which are checksummed apart from the log. The price is availability: with two of
three servers damaged at once, nobody can be elected again. The cluster stays safe and stops. The
planted `corrupt_truncates` drops the entries and votes at once: 2,849 of 20,000 runs on Actions (seed 6)
and a hand-driven test where the follower that helped commit a write loses it and the third server
asks for its vote. The model checker finds it in 15 steps (see "Damaged disks" below). The correct
build: 0 failures in 20,000 runs on Actions.

**Sessions that expire** (dissertation, section 6.3). Exactly-once writes rest on a per-client
cache of the last answer, which grows with every client ever seen. The `sessions` profile gives
each session a 400 ms lifetime without a command. A command from an expired session is refused
with `Expired`, since an earlier copy of it may or may not have been applied; the client records
the op as unknown and opens a new session. Which sessions are gone must not depend on any
server's clock: the leader stamps each command with its own clock when it logs it, and the state
machine expires sessions by the newest stamp it has applied, so every server decides the same at
the same index. In a correct run 10 to 25 operations meet an expired session, and 0 of 5,000
local runs fail. The planted `session_expiry_local_clock` reads the applying server's clock
instead: a leader isolated for a moment, or a follower catching up late, expires a session the
others kept and refuses that client's next write, and its data diverges. Shrinking seed 0 leaves a
single fault, one isolation of the leader. It is caught in 16,215 of 20,000 runs on Actions, and a
hand-driven test shows a late follower ending with `a b` where the leader has `a b c`. The
model checker has no clocks, so sessions never expire there.

**Wall clocks that jump.** Drift changes how fast a clock runs; an NTP correction steps the wall
clock at once, by any amount, in either direction. The `clock_steps` profile steps wall clocks
by 100 ms to 2 s, mostly the leader's and mostly backwards, and half the time cuts the leader off
soon after. The lease is timed on the monotonic clock, which only drift moves, so the correct
build does not notice: 0 failures in 5,000 local runs with lease reads. The planted
`lease_wall_clock` times the lease on the wall clock. Stepped back by a second, a leader believes
its lease a second longer; the others elect a new leader and commit a write, and the old one, cut
off, answers a read with the old value. It is caught in 382 of 20,000 runs on Actions; seed 21 shrinks
from 40 faults to 3 (isolate the leader, step the new leader's clock back 1.3 s, isolate it), and
a hand-driven test steps a leader back 2 s and cuts it off. [`docs/time.md`](docs/time.md) puts the
four bugs where time decides correctness side by side.

**Snapshots in parts.** A real snapshot is too big for one message, so the `snapshot_parts`
profile sends each one in three parts, one at a time: the follower acks each part and the leader
sends the next. Snapshots are taken every 8 applied entries there, so a newer snapshot often
overtakes one still on its way. The follower collects parts per snapshot, named by its index and
term; a part of a different snapshot starts the collection over, and a part from the middle of
one it is not collecting gets a request for the first part. The planted `snapshot_chunks_mixed`
follows the paper's Figure 13 to the letter: a new collection starts at part 0 and every other
part is written into whatever collection is open. The first part of an old snapshot and the last
parts of a new one then install as one state that no server ever had. The log checks cannot see
it, since nothing is applied out of order; what catches it is a new invariant: every snapshot at
one index, taken or installed, must hold the same state. It is caught in 712 of 20,000 runs on Actions
(the first version, without that invariant, caught 3 in 3,000), and seed 1 shrinks from 51 faults
to 7. The correct build passes all 20,000 with snapshots in parts. The model checker sends snapshots in
parts too (`--snapshot-parts`) and finds the bug in 23 steps: a dropped append makes the leader
send a snapshot, a newer one overtakes it, and the follower installs part 1 of the new snapshot with
part 2 of the old. With the same bound the correct build completes at 256,247 states.

**One-way links.** Partitions in Faultline cut both directions. Real ones often do not: a node
whose inbound traffic is dropped still sends, and a node whose outbound traffic is dropped still
hears. The `one_way` profile adds both, half the time aimed at the leader; the correct build
passes 3,000 of 3,000 local runs. A deaf leader keeps sending heartbeats, so its followers never
time out. CheckQuorum is what saves the cluster: the leader hears no acks and steps down. A
hand-driven test deafens the leader at 1 s; a new leader is elected and 243 writes complete in
6 s, against 268 when the leader is cut off both ways and 297 with no fault.

Stepping down is not the end of it. The deaf server, now a follower, hears no leader, times out
and asks for votes in a higher term. Its log is as long as anyone's, so the others grant the
vote, and granting a vote resets their election timers. It never hears the grants, so it times
out again, one term higher, and nobody else ever campaigns. The `liveness_one_way` profile
leaves the leader deaf after the faults end, with every other server healthy; without PreVote
the cluster stalled for good in 224 of 1,000 runs. With PreVote the deaf server asks for
pre-votes, which do not reset anyone's timer, the healthy pair elect a leader, and all 2,000 runs
pass, so the profile runs with PreVote, the configuration etcd recommends for the same reason. A
test pins seed 7 both ways. The planted `no_check_quorum` drops CheckQuorum: the deaf leader is
never deposed and every run with it stalls. The model checker cannot show the stall: it has no
timers, so a granted vote resets nothing, and its fair schedule lets the healthy pair campaign.

VR has the same gap, by design. The VR papers have no CheckQuorum: backups start a view change
only when they stop hearing the primary, and a deaf primary keeps sending. With the primary left
deaf, Faultline's VR stalled in 490 of 500 runs. Its backups answer every Prepare, heartbeats
included, so the fix is the same as Raft's: a primary that no majority has answered for a
view-change timeout starts a view change itself. With it, 0 of 1,000 runs fail (26 are outside
the model: a replica still recovering its lost state needs the deaf primary to answer). The check
is a setting, on in `liveness_one_way` and off elsewhere, so VR keeps the behaviour of the papers
and every earlier VR result, including the seed that found the VR bug, still stands.

The node is a pure function of its inputs (`tick`, `handle_message`, `handle_client`), with storage
split into what has been written and what has been synced. Every reply that depends on durable
state waits for `sync()`.

### Simulator

One seeded PRNG, forked into independent streams per link, client and node, so adding a fault does
not shift the randomness of anything else. A binary heap ordered by (time, sequence). Every event
is folded into an FNV-1a fingerprint.

Faults: partitions (including bridge partitions where one node sees both sides), message loss,
delay, reordering and duplication, crashes with five disk modes (process only, power loss of
unsynced writes, torn write, power loss that also damages a synced log entry, disk wipe), restarts, per-node clock drift, membership changes,
leader-targeted crashes and isolations, rolling restarts.

**Same seed, same run, byte for byte.** CI builds the native binary and the WebAssembly module on
Linux and macOS and requires both to reproduce [`docs/results/fingerprints.txt`](docs/results/fingerprints.txt):
40 seeds across the mixed, membership, lease, transaction and VR profiles.
The lab's Replay button does the same check in your browser.

### Checker

- **Online invariants**: Election Safety (one leader per term) and State Machine Safety (no two
  nodes apply different entries at one index), checked on every event.
- **Linearizability**: a Wing and Gong search with Lowe's memoisation, partitioned per key
  (P-compositionality). The cache key is a 128-bit Zobrist hash of the set of linearized operations
  plus an interned model state. Operations that never returned may take effect at any later point,
  or never; reads that never returned are dropped. On failure it reports the deepest legal partial
  order and the operation that cannot be placed, which the lab draws. It is property-tested against
  a brute-force checker on 3,000 random histories.
- **Unknown is not pass.** The search has a step budget. If it runs out, the verdict is `unknown`,
  and CI fails the correct-build sweep on any non-pass.
- **Writes nobody saw are dropped.** A Put or Append that never returned, whose value appears in
  no read of its key, can be placed last or never, so it cannot make a history illegal. The checker
  drops it before the search. One combined-profile history (seed 10426) ran out of budget at four
  million steps with those writes in; without them it passes in 192.
- **Liveness.** Safety says nothing bad happens; a cluster that never answers again is safe. The
  `liveness` profile runs the usual 10 seconds of faults and then a `Settle`: the network heals,
  loss, delay, stalls and drift reset, and every crashed server restarts except up to a minority,
  which stays down. After a 3 second grace period, and for the 8 second tail, every client
  operation must complete; a run where no client asked for anything in that window is `unknown`,
  not a pass. The planted bug `commit_needs_all` makes the leader wait for every voter before it
  commits: nothing it commits is ever wrong, so every safety check passes, but one server down
  stops every write. Only the liveness check catches it, in 11,769 of 20,000 runs (58.8%, about
  the share of runs whose settle leaves a server down), and it shrinks to a single fault, the
  settle itself.

  On 20,000 liveness schedules, correct Raft recovers every time and completes 11,658,144
  operations. VR keeps nothing on disk, so its model allows at most f replicas without state at
  a time; under Raft's nemesis, which crashes servers far more often, 1,701 of 2,000 local VR runs (85%)
  had already lost a majority by the settle and could not recover by design. So for VR the
  liveness profile uses a nemesis that respects VR's model: no leader crashes or rolling restarts,
  and a crash only while fewer than f other replicas are down or within 2 s of restarting.
  Partitions and loss can still stretch a recovery past that, so 1,202 of 20,000 runs (6.0%) still
  end with a majority stateless; they count as outside VR's model, judged from the state at the
  settle. A replica that could recover after the settle and does not is never excused, and a run
  with a planted bug is excused only if the correct build, replayed on the same faults, would also
  reach the settle short of state. Correct VR recovers in all of the
  other 18,798 and completes 12,040,362 operations. `vr_view_change_needs_all`, VR's counterpart
  of `commit_needs_all` (a new primary waits for every replica's DoViewChange), is caught by the
  liveness check alone in 16,954 of 20,000 runs (84.8%). Before the replay rule the bug's own
  stranded replicas got 12,462 of its runs excused, and it was caught in only 5,788. [`docs/liveness.md`](docs/liveness.md)
  covers the design, a mistake in the first version, and the limits.

  How fast it comes back, measured from the settle to the first completion of an op called after
  it (20,000 runs each, milliseconds):

  | | p50 | p90 | p99 | max |
  |---|---|---|---|---|
  | Raft | 58.5 | 535.9 | 836.7 | 1,557.9 |
  | Raft with PreVote | 54.1 | 527.2 | 730.3 | 1,505.1 |
  | VR (18,798 in model) | 57.1 | 518.1 | 982.7 | 1,384.5 |
  | Raft, joint consensus, aimed | 63.6 | 533.3 | 844.1 | 4,738.2 |
  | the same with PreVote | 57.8 | 482.7 | 771.6 | 1,715.2 |

  Every run inside the model came back well within the 3 second grace period, except one: joint
  consensus seed 6393, where a server still inside a stale joint configuration kept starting
  elections for 4.7 s. It is a member in its own eyes, so only PreVote stops it, and the run
  still passed the liveness check. With PreVote on every server (`joint_liveness_prevote`) the
  worst case is 1,715 ms and the same seed recovers in 34 ms. A cluster that kept its
  leader answers in about 46 ms (p50); one that needs an election first takes about 470 ms.
  PreVote trims the tail (p99 730 ms against 837 ms) by needing fewer elections: 4,671 of 20,000
  runs elected a new leader after the settle with it, 6,357 without.

  `fixed_election_timeout` gives every server the same election timeout, so candidates time out
  together and split the vote. It is caught in 3,561 of 20,000 runs (17.8%), each shrinking to the
  settle alone. In the runs it passes, the cost is time: where a new leader was needed, recovery
  took 629 ms at the median and 1,885 ms at p90, against 473 ms and 679 ms for the correct build.

### Check another system's history

The checker also works without the simulator. Give it a record of what clients asked a real database
and what they got back:

```bash
cargo run --release -p faultline-cli -- check history.edn
```

It says whether some correct order explains every answer. If none does, it names the line it could not
explain.

- **Formats:** Jepsen's EDN (`history.edn`), the same events as JSON, and Jepsen's log lines.
- **Single values:** `read`, `write` and `cas` (compare-and-set). A failed `cas` with no client
  error is kept as evidence that the key held some other value. Use `--keyed` if each value is
  `[key value]`, and `--initial V` if keys start with a value.
- **Transactions:** lists that are read and appended to. These use the Elle-style checker below.
- **Unknown outcomes:** a call that timed out may or may not have happened. Both are allowed.
- **Bad input:** a line it does not understand is an error. Skipping it could hide a mistake.
- **Exit code:** 0 correct, 1 wrong, 2 undecided or unreadable.

You can also paste a history into [the lab](https://battlettt.github.io/faultline/#check). It is checked in your
browser and never uploaded.

I tested it on the 102 etcd histories that the checker [Porcupine](https://github.com/anishathalye/porcupine)
publishes answers for. It gives the same answer on all 102: 23 correct and 79 wrong, in 0.19 seconds total on
a CI server for the check alone. CI repeats this on every push.

The first try agreed on only 96. My checker wrongly rejected the other six. It assumed that a timed-out
compare-and-set must succeed eventually, but it may never take effect. A test now covers that.
Later, a property test that compares the checker with brute force caught one more false alarm: an
timed-out compare-and-set whose value nobody read could still be why a later compare-and-set
failed. The search now keeps it, and that case is a test too.

**It also shows the few answers that prove a history wrong.** Deleting calls at random could make a correct
history look wrong: a read of 1 needs the write of 1. So the tool only makes three kinds of cut, and none of
them can do that:

- Stop the history early.
- Remove a read or a failed compare-and-set.
- Treat a finished write as one that may not have happened.

On the 79 wrong etcd histories, the median size is 84 calls (counting failed compare-and-sets) and the median
proof is 5 answers. The largest proof is 23 answers (down from 38 after dropping observations before weakening
writes, so the budget stops running out on the hardest histories). If the search runs out of steps, the proof
may be longer than it needs to be. A test on 2,000 random histories checks that every answer left is needed.
Cutting is slower than checking: the 102 histories take about 27 seconds with it.

**Then I pointed it at a real database.** GitHub Actions starts three real etcd 3.5.17 servers. Nine clients
read and write while servers are frozen or killed, one at a time. The checker then judges every answer.
I ran 20 rounds of one minute for each kind of read:

| Reads | Rounds judged correct | Rounds judged wrong | Answered calls | Freezes | Kills |
|---|---|---|---|---|---|
| etcd's normal reads | 20 | 0 | 1,019,787 | 299 | 287 |
| etcd's `serializable` reads | 0 | 20 | 858,043 | 296 | 292 |

This does not mean etcd has a bug. Its documentation says `serializable` reads may be old. I used them to
prove that the test can fail, and every round was caught. The proof was 2 answers in 15 rounds and 3 in the
other 5.

Then I gave each server its own network and added three more faults:

- **Cut:** the server cannot talk to the other two.
- **Deaf:** it can send to the other two but not hear them.
- **Slow:** its messages are late, and about 1 in 20 is lost.

Clients can always reach every server. I ran another 20 one-minute rounds for each kind of read:

| Reads | Correct | Wrong | Answered calls | Freezes | Kills | Cuts | Deaf | Slow |
|---|---|---|---|---|---|---|---|---|
| etcd's normal reads | 20 | 0 | 854,868 | 114 | 130 | 131 | 99 | 113 |
| etcd's `serializable` reads | 0 | 20 | 838,866 | 128 | 125 | 98 | 119 | 132 |

The cuts were real: they dropped 15,833 packets in the first row and 11,710 in the second.

Then I let the nemesis fault up to two of the three servers at once, so rounds lose quorum and leave far more
indeterminate calls, and turned on failed compare-and-set checking. That combination caught a search blowup in
my own checker: a key that took 20+ indeterminate writes during quorum loss followed by a failed
compare-and-set hit the 100 million step budget. Checking without unobserved unknown writes first, and only
re-adding the minimal sound subset when a failed compare-and-set needs one, brought every round under 50 ms.
Another 20 one-minute rounds for each kind of read (run `47170411894`):

| Reads | Correct | Wrong | Answered calls | Failed cas | Unknown | Freezes | Kills | Cuts | Deaf | Slow |
|---|---|---|---|---|---|---|---|---|---|---|
| etcd's normal reads | 20 | 0 | 162,711 | 25,957 | 24,714 | 239 | 251 | 262 | 235 | 267 |
| etcd's `serializable` reads | 0 | 20 | 176,664 | 27,710 | 24,073 | 251 | 255 | 220 | 260 | 262 |

The cuts dropped 20,897 packets in the first row and 19,287 in the second. Every `serializable` round was
caught, with 2 answers in 12 rounds and 3 in the other 8.

This test has limits. All three servers share one machine, and killing a process does not lose data that the
disk has not saved yet. So 60 correct rounds do not prove etcd correct. The script is `scripts/real-etcd.py`.
Next I cut single links: two servers stop hearing each other while the third still hears both. I also made
etcd take snapshots often, so a server that falls behind must load one. In 20 more rounds of 60 seconds each
way, all 20 default rounds were correct and all 20 serializable rounds were caught. The default rounds had 222
single-link cuts and 113 snapshots loaded by lagging servers.

The numbers are in `docs/results/real-etcd.json`, `real-etcd-network.json`, `real-etcd-quorum.json` and
`real-etcd-bridge.json`.

### Shrinker

ddmin over the fault list, then reducers for clients, op budget, keys, horizon and spare nodes. A
candidate only counts if it fails with the same class of violation, so the shrinker cannot "find" a
smaller, different bug.

### Smarter search

The rare bugs above need specific interleavings, so v2 adds three ways to look for them and
measures each against plain random seeds. From [`docs/results/search.json`](docs/results/search.json),
written by the [hunt workflow](.github/workflows/hunt.yml): 10 independent trials per bug and
strategy, each with a budget of 5,000 runs. "Median first catch" is the run number of the first
failure in a trial, with a missed trial counted as 5,001.

- **swarm**: every run picks a random subset of fault kinds and a random fault density, so some
  runs are all crashes and others all partitions.
- **pct**: adds 1 to 3 stalls, where one node's outgoing messages are held back for a while
  (a cheap version of PCT priority changes).
- **coverage**: an AFL-style fuzzer. A 65,536-bit map records abstract transitions (role changes,
  term and commit moves, unsynced entries, split networks). Scenarios that light new bits join a
  corpus, and new scenarios are mutated from rarely-hit corpus entries.

| Planted bug | Trials caught: random / swarm / pct / coverage | Median first catch: random, best |
|---|---|---|
| `commit_prior_term` | 4 / 5 / 4 / **9** of 10 | missed in most trials; coverage 3,440 |
| `vote_not_persisted` | 9 / 10 / 10 / 10 of 10 | 1,517; coverage **513**, swarm 515 |
| `eager_config` | 10 of 10 for all | 515; coverage **224**, swarm 256 |
| `stale_snapshot` | 10 / 9 / 10 / 10 of 10 | 665; no strategy beat random |
| `vr_truncate_on_prepare` (VR) | 0 / **6** / 3 / **6** of 10 | missed by random in every trial; swarm 2,775 |
| `joint_single_majority` | 10 of 10 for all | 63; swarm **45** |
| `removed_never_campaigns` | 8 / 10 / 7 / 10 of 10 | 2,317; coverage **565**, swarm 628 |
| `transfer_forces_vote` | 10 of 10 for all | 12; swarm and coverage **4** |
| `transfer_keeps_lease` | 10 of 10 for all | 59; coverage **24**, swarm 27 |
| `follower_read_no_wait` | 10 of 10 for all | **7**; random beat all three |
| `stale_round_echo` | **9** / 2 / **9** / 2 of 10 | 1,221; swarm and coverage drop the aimed bounce and miss it |
| `learner_counts` | 10 of 10 for all | 82; swarm and coverage **41** |
| `lease_wall_clock` | 10 of 10 for all | 65; swarm **24** |
| `corrupt_truncates`, `session_expiry_local_clock` | 10 of 10 for all | 1 to 3 runs; coverage slower (32 and 3) |
| the four common bugs | 10 of 10 for all | 1 to 6 runs; random is already enough |

The honest reading: coverage guidance doubles how often the rarest bug is found within the budget
and finds `vote_not_persisted` three times sooner, and swarm and coverage do the same for
`eager_config`. The clearest case is `removed_never_campaigns`. Before the nemesis learned
to aim at membership, random found it in 1 of 10 trials and coverage in all 10 (median 1,820),
each catch passing on the correct build. With the aimed nemesis (the row above), random finds it
in 8 of 10 and coverage cuts the median first catch to 565. On VR, where the bug the sweep found in my own code needs a rare view-change
order, random seeds missed it in all 10 trials of 5,000 runs; swarm and coverage each caught it in
6 (0.18 and 0.24 catches per 1,000 runs), with VR's own status, gap and lag bits in the coverage
map. It costs something on the common bugs: coverage mutates a few scenarios hard, so
it lands fewer total catches per 1,000 runs (424 against 858 for `no_dedup`). `stale_snapshot`
did not move. For a bug that sits behind an exact message order, the model checker below is the
better tool.

### Model checker

`faultline mc` explores every interleaving of a small cluster breadth first, running the real
`Node` code (not a model of it) in a timeless mode where timeouts, deliveries, drops, duplicates,
crashes and proposals are all explicit choices. States are hashed to 128 bits with node symmetry
reduced, so a trace it returns is the shortest one. From [`docs/results/mc.json`](docs/results/mc.json),
written by the [mc workflow](.github/workflows/mc.yml) (3 nodes, at most 3 or 4 messages in
flight):

| Planted bug | Found | States | Time |
|---|---|---|---|
| `vote_not_persisted` | election safety, 9 steps | 4,531 | 0.04 s |
| `ack_before_fsync` | state machine safety, 13 steps | 70,379 | 0.5 s |
| `commit_prior_term` | state machine safety, 42 steps (Figure 8) | 726,692 | 7.3 s |
| `stale_snapshot` | state machine safety, 24 steps | 3,112,790 | 23.3 s |
| `prevote_as_vote` | election safety, 8 steps | 682 | 0.0 s |
| `joint_single_majority` | state machine safety, 14 steps (4 nodes, 1 membership change) | 5,527 | 0.1 s |
| `removed_never_campaigns` | liveness (progress probe), 13 steps (1 membership change) | 17,044 | 0.2 s |
| `transfer_forces_vote` | state machine safety, 18 steps (1 leadership transfer) | 155,752 | 0.6 s |
| `stale_leader_read` | linearizability, 15 steps (1 read) | 21,672 | 0.1 s |
| `follower_read_no_wait` | linearizability, 17 steps (1 read to a follower) | 2,780 | 0.0 s |
| `learner_counts` | state machine safety, 21 steps (4 nodes, 1 learner catch-up) | 377,095 | 1.9 s |
| `corrupt_truncates` | state machine safety, 15 steps (1 crash, 1 damaged entry) | 26,469 | 0.1 s |
| `snapshot_chunks_mixed` | state machine safety (snapshots), 23 steps (snapshots in 2 parts, 1 drop) | 40,933 | 0.2 s |
| `paxos_forget_promise` | leader completeness, 11 steps (Multi-Paxos, 1 crash) | 122,271 | 0.5 s |
| `paxos_first_value` | leader completeness, 18 steps (Multi-Paxos, ballots up to 3) | 277,517 | 1.9 s |
| `paxos_stale_learn` | state machine safety, 14 steps (Multi-Paxos, 3 proposals, 2 drops) | 2,019,497 | 11.4 s |
| `paxos_promise_offset` | leader completeness, 16 steps (Multi-Paxos, 3 proposals) | 8,839 | 0.0 s |
| `paxos_transfer_skips_phase1` | leader completeness, 8 steps (Multi-Paxos, 1 leadership transfer) | 2,825 | 0.0 s |
| `vr_dvc_log_len` | leader completeness, 12 steps (VR with snapshots) | 11,374 | 0.1 s |
| `paxos_config_skips_phase1` | state machine safety, 24 steps (Multi-Paxos, 4 nodes, 1 membership change) | 3,012,858 | 28.6 s |
| `paxos_damaged_promises` | leader completeness, 12 steps (Multi-Paxos, 1 crash, 1 damaged entry) | 111,153 | 0.4 s |
| `vr_epoch_before_commit` | leader completeness, 13 steps (VR, 1 membership change) | 90,440 | 0.5 s |

Random search catches `commit_prior_term` once in 20,000 runs; the model checker finds it every
time, with the shortest trace. The correct build at the same bounds: at term 4 with two proposals,
no crashes and up to 3 messages the search completes, 16,451,245 states in 204 s, no violation.
The other two bounds, and the first with PreVote, show no violation in 40 million states each
(278 to 377 s), which is a bounded result, not a proof. Peak memory is under 2 GB: only search
levels up to 20,000 states are held in full, and wider ones are rebuilt from the parent table as
they are expanded (8 million states used to take 9 GB). The search uses every core: workers expand
runs of a level and compute canonical keys, one thread merges their successors in id order, and
the progress probe runs on new states in parallel. A test checks that 1, 2, 3 and 8 workers give
byte-identical reports. Canonical keys are built in reused per-thread buffers. On an 8-core laptop the
1,738,160-state joint consensus search with the probe went from 26.2 s to 20.9 s on one worker
and 11.2 s on eight; most of what is left is cloning states. On a 4-core Actions runner every bound gave the same
state counts as before, in 1.1 to 1.5 times less time (term 4 with two proposals: 162 s to 108 s;
VR at one view: 131 s to 92 s); the 40-million-state runs gain least, since they are bound by
memory. At term 2 with one proposal the search
completes: 1,436,035 states, no violation. With joint consensus on 4 nodes (3 voters,
one change to any voter set, term 2, one proposal) it completes too: 2,334,207 states in 35 s,
no violation. With one leadership transfer at the `transfer_forces_vote` bound it
completes at 18,473,475 states, no violation (106 s on a laptop, 129 s on a 4-core Actions
runner). With PreVote on as well it completes at 23,902,417 states; with joint consensus (one
membership change, 3 messages in flight) at 7,199,013 states, and there the bug breaks election
safety instead, in 19 steps. Adding one crash to the transfer bound is too big to finish: 40
million states, no violation.

Multi-Paxos, correct build: with one crash, two proposals and ballots up to 2 the search
completes at 38,055,169 states (364 s), no violation; with three proposals and compaction after
two applied slots (so snapshots travel in promises and to lagging acceptors) it completes at
1,395,925 states. With one drop and ballots up to 3 it stops at 40 million states, no violation.
With one leadership transfer it completes at 2,090,769 states. With ballots up to 5, so that a
server can lead twice, it completes at 3,844,948 states. VR at three views stops at 40 million
states. Neither finds a violation.
VR with snapshots completes at 25,534,750 states (three proposals, one dropped message) and at 18,062,351
(two proposals, one crash, so a server recovers from a snapshot).
Multi-Paxos with one membership change (any new set of servers) completes with no violation at three
bounds: 1,602,560 states (3 nodes, one proposal), 32,075,813 (the same with one crash) and 39,919,177
(4 nodes, 3 of them voters at the start, two proposals). Adding it turned up a liveness bug in the
original Multi-Paxos: a restarted acceptor forgets which slots were chosen and reports less than
before, and the leader kept sending from the higher number, so that acceptor never accepted again.
Multi-Paxos with one crash that damages one log entry completes with no violation at 6,435,418 states
(one proposal, 29.9 s) and 9,350,114 (two proposals, 47.5 s). An acceptor that lost a slot to a
failed checksum makes no promise and starts no ballot until a leader sends that slot back.
VR with one membership change (any new set of replicas, by epochs as in section 7 of VR Revisited)
completes with no violation at 2,493,272 states (3 nodes, 16.1 s) and 20,033,660 (4 nodes, one a
spare, 145.9 s); with one crash it stops at 40 million states, none of them a violation. Building
it, the model checker caught a mistake in 6 steps: VR's quorum of `f + 1` with `f = (n - 1) / 2`
is not a majority once a change leaves 2 or 4 replicas. The sweep caught another (seed 402): a
server that lost its state in a restart rejoined, at an epoch's first view, an epoch it had already
worked in, and forgot what it did there. A restarted server now always recovers first.
These runs compare snapshots too; the first time I ran them, they did not (see "My model
checker skipped the snapshots it claimed to check").

**Reads.** `--reads K` lets a client send up to K reads to a leader, or with `--follower-reads` to
any node. A ghost records, when each read starts, the newest write any up node has applied, and
an answer older than that is a linearizability violation. Session dedup ignores a client's older
writes, so the value only moves forward and the check never cries wolf. With reads on, the
canonical state also holds what a read depends on: each leader's heartbeat round, the rounds its
followers acked, pending reads, and the round on every message in flight; `--max-round R` stops a
leader's heartbeats at round R so a search can finish. `stale_leader_read` falls in 15 steps
(21,672 states) and `follower_read_no_wait` in 17 (2,780 states); the correct build with one read
and one write completes at 18,001,697 states with 4 messages in flight, clean.
My first version left that read state out of the encoding, so a state with a read waiting at a
follower and the same state without one counted once. It reported the correct build complete at
86,754 states and could not find `follower_read_no_wait` at all. A 17-step path I replayed by hand
through the checker's own state did break, with at most 3 messages in flight, which is how the
gap showed. `stale_round_echo`, the bug the sweep found, needs a leader to lead, crash, restart,
lead again and be cut off while another leader commits, about 28 steps: 30 million states with
rounds bounded at 3 reach depth 23 without it. That one stays a sweep finding.

**Damaged disks.** `--corruptions K` lets a crashed server's disk damage one synced log entry, K
times, and the search branches on every entry it could hit. `corrupt_truncates` falls in 15 steps:
n0 is elected and its no-op reaches n2, which acks it, so n0 commits it; n2 loses power and the
entry is damaged; n2 restarts with an empty log, votes for n1, which never had the entry, and n1
puts its own no-op at index 1. The correct build at that bound (term 3, one proposal, one crash, 3
messages in flight) completes at 13,935,079 states, clean; the lab's smaller bound (term 2, no
proposals) completes at 153,055 states in about a second.

PreVote pushes `vote_not_persisted` deeper: no violation at 4 messages in flight (a
complete search), found at 5 and 6 (14 and 13 steps); [docs/prevote.md](docs/prevote.md) walks
through why. The lab runs the same checker in the browser up to
400,000 states. Its joint consensus button checks the correct build with one membership change and the
progress probe and no crash: 107,551 states, no violation, about 1.5 s. Add the one crash that
`removed_never_campaigns` needs and the correct build's search grows to 1,738,160 states (28 s
natively, complete, no violation), past the browser's limit.

The checker is generic over a `Checkable` trait, so VR gets the same search (`--protocol vr`). VR
names its primary by position (`members[v % n]`), so renaming nodes is not a symmetry and no
states are merged that way. It also checks Leader Completeness: the primary of view `v` must hold
every op some replica executed in an earlier view. A lost committed op breaks that the moment the
view change installs the short log, well before two replicas execute different ops, and a test
continues one such trace by hand to that divergence.

| VR planted bug | Found | States |
|---|---|---|
| `vr_skip_recovery` | leader completeness, 6 steps | 1,453 |
| `vr_truncate_on_prepare` | leader completeness, 20 steps | 1,851,478 |

`vr_truncate_on_prepare` is the bug the sweep found once in 20,000 runs (seed 9112). The model
checker finds it every time, with a 20-step trace: a backup learns of view 1 from a Prepare, cuts
its log to a commit number that lags, and its empty log wins the view change to view 2. It needs
lost messages, so that bound lets any message drop (`--drops 255`) and does not count drops in the
state. The correct VR build at one view, one proposal and up to 4 messages: 22,052 states, no
violation, complete. At view 1 with two proposals, one crash and up to 4 messages it completes
too: 18,094,421 states in 152 s, no violation. The largest VR bound shows no violation in 40
million states (285 s on Actions).

**Progress probe.** Safety checking cannot see a cluster that stops. With `--progress K`, the
model checker also asks, of every state it reaches: if the faults stopped here, with the nodes
that are down staying down, would the cluster apply something new? It runs a fixed fair schedule
for up to K steps (deliver everything in flight, one candidate at a time until a leader appears,
the leader proposes, heartbeats, and now and then a timeout elsewhere) and reports a liveness
violation if nothing new is applied. States where some configuration has no majority up are
skipped, since no protocol can progress there. Both liveness bugs are found in one step, the
crash that leaves a majority up but not everyone: `commit_needs_all` and
`vr_view_change_needs_all`. On Actions, at the same bounds as the safety runs above, VR with
the probe on every state completes: 18,094,421 states in 229 s, and from every one of them the
cluster progresses once the faults stop. At two views with one proposal it completes too: 7,859,146 states in
110 s, no violation. Raft with the probe shows no violation in 40 million
states (456 s). Locally, four more bounds (with a drop, PreVote, or a duplicate) are clean to
1,000,000 probed states each, and with the probe on, every safety bug above is still found by
the same trace at the same state count. With joint consensus (one membership change, terms up to 3, one
proposal, one crash) the probe is clean to 40 million states (461 s). That bound is where the probe
found a real bug in the correct build: a leader that removes itself and is deposed before C(new)
spreads never campaigned again, and its longer log kept its vote from the only other live voter.
The fix follows the Raft dissertation (section 4.2.2): a server outside its newest configuration
campaigns until that configuration commits. The old behaviour is now `removed_never_campaigns`.
Locally, four more membership bounds are clean: single-server changes at 4 nodes complete at
1,031,389 states; joint consensus with PreVote, with two changes, and at 4 nodes each clean to
2,000,000. Single-server changes at 4 nodes with PreVote complete at 1,538,854 states,
confirmed on Actions (38 s). The `removed_never_campaigns` bound with one dropped message added
completes at 8,389,244 states, no violation (57 s on Actions). `fixed_election_timeout` is out of its reach by design, since timeouts in the
model checker are choices, not clocks.

### Transactions and an Elle-style checker

A list-append workload: each transaction reads and appends to a few keys atomically. The checker
follows Elle (Kingsbury and Alvaro): the longest read of each key fixes the order of its appends,
which gives write-write, write-read and read-write dependency edges between transactions. Tarjan's
algorithm finds the strongly connected components, and each cycle is named by its edges: G0
(write cycles), G1c (circular information flow), G-single (one anti-dependency) or G2. It also
reports aborted and intermediate reads (G1a, G1b), lost updates and reads that disagree on order.
It is property-tested on 2,000 serial histories, which must all pass.

**Strict serializability.** Once the graph is acyclic, the checker adds real-time edges: T1 to T2
when T1 returned before T2 was called, transitively reduced so a run of back-to-back transactions
adds one edge each, not a quadratic number. A cycle that needs one of them is reported as the
`-realtime` form of its kind (G-single-realtime is a stale read) and as its own violation,
`strict_serializability`, so a history that is not even serializable is still called that. A
second property test runs 2,000 strictly serial histories through it.

Three planted bugs: `txn_read_at_receipt` answers a transaction's reads when the leader receives it
instead of when it applies, and `txn_split_apply` logs a transaction in two parts that other
transactions can land between. The second one needed care: logging both parts back to back is
never caught, because nothing can land between adjacent entries, so the bug defers the second part
to the next request or heartbeat, as a batching bug would. `txn_follower_read` lets any node
answer a read-only transaction from its own applied state. That state is a committed prefix, so
the answer is serializable and only the real-time edges catch it; with no faults at all a
follower is a heartbeat behind, which is why its failures shrink to zero faults.

### Viewstamped Replication

The simulator is generic over a `Replica` trait, so a second protocol runs under the same network,
faults, clients and checkers. VR follows "Viewstamped Replication Revisited" (Liskov and Cowling):
the primary of view `v` is fixed (`members[v % n]`), a view change picks the log of the replica
that was most recently normal with the most ops, and nothing is written to disk, so a restarted
replica must run recovery before it may vote. `vr_skip_recovery` skips that step.

The lab runs any scenario under the other protocol with one click. Over the 20,000-seed sweep on
the same fault schedules, Raft completed 4,799,027 client operations with 50,826 left unknown; VR
completed 2,514,996 with 261,138 unknown. VR has no durable state, so crashing a majority leaves no
quorum that can finish recovery: it stays safe and stops serving, where Raft recovers from disk.
Multi-Paxos on the same schedules completed 4,805,975 with 48,849 unknown, level with Raft: it keeps
its promises and slots on disk too.

### Multi-Paxos

The third protocol under the same trait, after "Paxos Made Simple" (Lamport) and "Paxos Made
Moderately Complex" (van Renesse and Altinbuken), with a stable leader. Ballot `b` belongs to
`members[b % n]`. A replica that hears no leader runs phase 1 for every slot past what it knows is
chosen, in one round, and the new leader proposes, per slot, the value accepted in the highest
ballot among a majority's promises. Every slot is its own instance, so there is no log matching:
a follower can hold, below the leader's commit point, a value from an older ballot that was never
chosen. It may apply a slot only when it holds that slot in the reporting leader's ballot (or a
later one). Acceptors sync their promise and their accepted slots before every reply, and
compact applied slots into a snapshot like Raft does. A Promise from an acceptor that compacted
slots the candidate lacks carries its snapshot, and a leader sends its snapshot to an acceptor that
needs a compacted slot; the simulator checks that every snapshot at one slot holds the same state.

A leader can hand over leadership on purpose. It waits until the chosen server holds every slot,
then asks that server to run phase 1 at once. Its Prepare skips the sticky-leader rule below. This
only starts a normal ballot early, so it needs no safety rule of its own.

Five bugs are planted: `paxos_forget_promise` keeps the promise in memory only (the classic:
after a restart the acceptor takes a value from a ballot it promised to ignore),
`paxos_first_value` takes the first value a promise shows instead of the highest-ballot one, and
`paxos_stale_learn` applies whatever a follower holds in a slot it is told is chosen.
`paxos_promise_offset` ignores the snapshot in a promise, so values land in the wrong slots.
`paxos_transfer_skips_phase1` lets the server that takes over skip phase 1, because it already holds
everything its old leader had. But nobody has promised to ignore the old leader, so two values can
be chosen in one slot. The model checker finds it in 8 steps. Random runs
catch the forgotten promise in 9 of 20,000 runs; the model checker finds it in 11 steps.

With `prevote` on, Paxos uses the dissertation's other answer to disruptive servers (section
4.2.3): an acceptor that heard its leader less than an election timeout ago, and a sitting leader,
ignore a Prepare. With `vr_check_quorum` on, a leader that no majority has answered for an
election timeout stops leading. `liveness_one_way` turns both on (see "Findings").

### The lab

- **Share links**: the whole scenario, packed with deflate into the URL fragment, replays the run
  exactly; the lab checks the fingerprint. The longest of 50 test scenarios is 1,071 characters.
- **Results**: one row per planted bug, read from the workflows' JSON alone (no number typed by
  hand): the random catch rate, the detector, a seed to load, the median shrink, and the model
  checker's shortest trace where a bound reaches the bug.
- **Gallery**: one shrunk failure per planted bug, each verified against its fingerprint on load.
- **Why it broke**: for a failing run, a numbered story of at most 15 beats (the faults, every
  leader or primary change, the operations the checker names and the violation). Clicking a beat
  seeks the replay there.
- **Packed recordings**: the recording crosses from the core column by column, with names
  interned and times as deltas. For seed 5 that is 308 KB instead of 895 KB, and the core's run call
  takes 7.6 ms instead of 17.0 ms (median of 7, Node).

## Findings worth reading

**Figure 8 is a test, not a sweep result.** `commit_prior_term` reproduces the Raft paper's
Figure 8 step by step in `raft/tests.rs`: with the bug, two nodes apply different entries at
index 2; without it, the scenario stops early because the new leader's election no-op blocks the
old leader. Random search alone caught it once in 20,000 runs, which is the honest number.

**CheckQuorum hides a lease bug.** The first version of `lease_from_ack` (lease timed from the ack)
was caught 0 times. A leader that loses its majority steps down under CheckQuorum before its stale
lease can serve a read. The planted bug now also disables CheckQuorum, which is how the mistake
appears in systems that use leases without it.

**An event storm from a correct-looking retry.** When a follower lost acknowledged entries in a
power failure, the leader resent appends on every rejection without backing off, and one run hit
3 million events. The fix: retry at once only when `next_index` actually moved back; otherwise wait
for the heartbeat. A 1,000 seed sweep went from 84 s and 1.3 GB to under a second and 7 MB.

**The sweep found a bug in my VR.** The first 20,000-seed sweep of the VR profile failed one
correct-build run (seed 9112). A backup that missed the StartView for view 4 learned of the view
from a Prepare, cut its log back to its commit number and called itself normal in view 4. In the
next view change that short log outranked longer view-3 logs and dropped an op the view-2 primary
had committed and applied before it crashed. My doc comment had called that shortcut safe. Now a
replica in that position keeps its old log until the primary sends its whole log; 100,000
correct-build runs pass, with the same throughput, and seed 9112 is a regression test. The whole
story, step by step with a link that replays it: [`docs/case-study.md`](docs/case-study.md).

**The model checker found a bug in my Raft.** In v10 the progress probe flagged a stuck cluster
under joint consensus, and I wrote it off as removed servers disrupting elections and switched
the probe off for membership changes. Turned back on in v11, the trace showed a real bug: a
leader that removes itself, deposed before C(new) spreads, never campaigned again, and its
longer log kept its vote from the only other live voter. Seeds 0 to 40,000 never hit it; the
model checker needs 13 steps. Fixing it exposed a second problem, in the harness this time:
clients circling between removed servers that kept hinting a dead leader.
[`docs/liveness.md`](docs/liveness.md) has both.

**My leadership transfer broke lease reads.** The first version of leadership transfer kept
serving lease reads after the leader sent `TimeoutNow`. A lease is safe only because voters ignore
candidates while they hear from a live leader, and a transfer vote skips exactly that check. So the
target can take office and commit a write while the old leader, cut off from it, still answers
reads from its lease. 3,000 random runs of lease reads with transfers missed it. I found it by
asking what the transfer flag takes away, and a hand-driven test in `raft/tests.rs` showed the
stale read. The fix: a leader that sent `TimeoutNow` serves no more lease reads in that term, and
falls back to a quorum round. The old behaviour is `transfer_keeps_lease`; a nemesis that cuts off
the old leader 1 to 40 ms after the handover catches it in 53 of 4,000 local runs, and the correct
build passes all 4,000. The model checker has no clocks, so leases are outside its reach.

**The sweep found a stale read in my ReadIndex.** The 20,000-seed sweep of the `transfer` profile
failed one correct-build run, seed 19083, and the shrinker cut its 33 faults to 6 with no transfer
among them. Leaders number their heartbeat rounds, followers echo the round back, and a read is
confirmed once a majority has echoed a round sent after it arrived. The counter is volatile. n0
led term 1, crashed, and led term 2 counting from zero again. One of its term-1 heartbeats, round
48, had been held up by a network delay; it reached a follower already in term 2, which refused it
but echoed round 48 with term 2 on the reply. n0 took that as an ack for every round up to 48, and
after it was cut off it kept answering reads with an old value for the half second until
CheckQuorum would have stepped it down. Lease reads, which use the same rounds, had the same hole. The fix
is one field: a reply to an older term echoes round 0. Seed 19083 is now a regression test, along
with a hand-driven test of the reply, and the old behaviour is planted bug 23, `stale_round_echo`. [`docs/stale-round.md`](docs/stale-round.md) has
the whole run.
It is rare by nature: the cut-off leader steps down under CheckQuorum within an election
timeout, and in that window another leader must win and commit a write and a client must still
read from the old one. The `leader_restart` profile aims at it: half of its leader crashes are
bounces, with a delay spike that holds the last heartbeats in the network and a cut-off of
whoever leads 0.5 to 1.5 s later. That catches it in 6 of 20,000 runs on Actions, about six times
the plain rate, and the correct build passes all 20,000.

**One deaf server stalls my Raft without PreVote.** The first run of a profile that leaves the
leader deaf after the faults end (it sends but hears nothing; the other two are healthy) failed
the liveness check in 224 of 1,000 runs. CheckQuorum did its job and the deaf leader stepped
down. Then, as a follower that hears no leader, it timed out and asked for votes in a new term.
Its log was as long as anyone's, so the others granted the vote, and granting a vote resets the
election timer. The grants never reached it, so it timed out again one term higher, and the
healthy pair never got to campaign. PreVote ends it, because a pre-vote changes no term and
resets no timer; with it, 2,000 of 2,000 runs pass. Faultline keeps PreVote off by default so the
v1 fingerprints still hold, so this profile turns it on, and seed 7 is a test both ways.

**A deaf server stalls Multi-Paxos twice over.** Under `liveness_one_way` (the leader deaf for
good after the settle) the first Multi-Paxos build stalled in 300 of 300 runs: the deaf leader
kept sending Accepts, so nobody timed out. A quorum check fixed that and exposed the second stall,
103 of 300: the deposed leader, hearing nothing, ran phase 1 again and again, and each Prepare with
a higher ballot deposed whoever had just been elected. Promises, like Raft's granted votes, never
reached it, so it never led and never stopped. Ignoring a Prepare while a leader is heard (the
leader itself included) ended it: 0 of 3,000. The 20,000-seed sweep then found a third, in 2 runs:
when no leader was left to be heard, the healthy pair promised each of the deaf server's Prepares,
and promising restarted their election timers, so they never ran phase 1 themselves (the Raft
vote-grant stall again). With `prevote` on, a promise no longer restarts the timer: 0 of 20,000.

**I broke my own code 69 ways to test my tests. They missed 21.** `scripts/mutants.py` makes one
small mistake in the code, then runs three checks: 2,000 random runs, 2,000 runs that also look for
stalls, and the model checker.

| Protocol | Mistakes made | Caught | Missed, looks harmless | Missed, real gap |
|---|---|---|---|---|
| Multi-Paxos | 25 | 20 | 2 | 3 |
| Raft | 22 | 16 | 1 | 5 |
| VR | 22 | 12 | 6 | 4 |

Two of the Paxos catches were crashes. The "harmless" calls are my reasoning, not a proof, and three of
them were wrong. My checks looked for wrong data and for a cluster that stops, but not for one that
is slow or wasteful. So I ran each missed mistake again, 5,000 times per kind of fault, and compared
it with the correct code:

| Mistake | What it costs |
|---|---|
| Raft: a late reply moves a follower back | 1.5 times the events in normal runs, 21.6 times with one entry per message |
| Paxos: lost messages are not sent again | 14% less work finished when faults come fast, 2% to 3% less otherwise |
| VR: lost messages are not sent again | about 3% less work finished |

These three lose no data, but they are real faults, and each has a test now. The other nine changed the
work finished by 3% at most. The numbers are in `docs/results/mutants-cost-*.json`.

I also model-checked all the missed mistakes again, with five servers, repeated messages, more terms and
more crashes. That search found nothing in the nine, but it found nothing in the known real gaps
either, so it clears nobody. With five servers it ran out of allowed messages almost at once: Raft
reached only 10 states.

CI now checks cost too. It runs 1,000 seeds for each of seven setups, which takes about 3 seconds, and
fails if less than 98% of the usual work gets done or if there are over 5% more events. It notices all
three of these mistakes.

Nine of the twelve real gaps could lose or corrupt data. They share a few causes:

- **A server leads, loses the lead, and leads again** (all three protocols). It must ignore replies
  left over from its first time. Harm needs five servers in two cases, and the model checker uses
  three. In VR, old logs from an earlier view change can slip in the same way.
- **Old entries look new** (Raft and Paxos). A Raft follower must not apply, or claim to hold,
  leftovers from an old leader. A Raft leader must not treat an old entry as safe just because
  most servers have it. A Paxos leader must put its own ballot number on values it proposes again.
- **A restarted server trusts old answers** (VR). Replies meant for its previous restart must not
  count.

**Could more random runs have found those nine? Yes, all of them, once I aimed the faults.** I reran only
the missed mistakes, 100,000 runs for each of eight kinds of faults:

- `Normal`: the usual mix.
- `Churn`: faults come much faster.
- `Late`: churn, and 1 message in 20 can arrive up to 3 seconds late.
- `Leads twice`: late messages, plus leaders that hand over or restart and may lead again.
- `Echo`: 3 messages in 10 also arrive a second time, up to 6 seconds later. Servers are cut off or
  crashed in the order that makes old answers harmful.
- `Echo lead`: the same, but the network is cut at the instant a chosen server becomes leader.
- `Old entries`: each message carries one log entry, and leaders keep changing, so an entry can be copied
  to most servers under an old leader.
- `Leftovers`: `Echo` with one entry per message and many more repeated messages.

The table shows how many of the 100,000 runs failed.

| Real gap | Normal | Churn | Late | Leads twice | Echo | Echo lead | Old entries | Leftovers |
|---|---|---|---|---|---|---|---|---|
| Paxos: keeps an old ballot number | 97 | 229 | 211 | 409 | 19 | 44 | 588 | 335 |
| Raft: applies leftover entries | 3 | 1 | 6 | 80 | 135 | 110 | 0 | 1979 |
| Raft: counts replies from its first time | 3 | 0 | 0 | 19 | 248 | 219 | 0 | 120 |
| Raft: claims to hold leftover entries | 0 | 0 | 0 | 1 | 2 | 1 | 0 | 46 |
| Raft: commits an old entry too early | 0 | 0 | 0 | 1 | 0 | 0 | 265 | 36 |
| VR: mixes logs from two view changes | 4 | 0 | 0 | 2 | 40 | 36 | 61 | 2 |
| Paxos: counts replies from its first time | 0 | 0 | 0 | 0 | 0 | 89 | 0 | 0 |
| VR: counts replies from its first time | 0 | 0 | 0 | 0 | 3 | 820 | 0 | 0 |
| VR: trusts answers to an earlier restart | 0 | 0 | 0 | 0 | 43 | 43 | 0 | 46 |

Aiming the faults helped most. Late messages alone did little, which surprised me. My first
`Echo lead` also caught nothing new, because of two mistakes in the scenario: the server whose old
answer mattered was cut off from the leader it had to reach, and the rival leader committed too
much before it was cut off. Fixing both took Paxos from 0 to 89.

Two Raft gaps were still rare after that, at 1 or 2 catches per 100,000 runs. The last two columns are
aimed at them, and now catch them 46 and 265 times. Every one of the nine is now caught at least 46
times in some column.

The correct code had no failures in any of these runs. The only other mistake that showed was Raft's
late reply that moves a follower back: its `Old entries` and `Leftovers` runs did not finish in time.
That fits the cost table above, where the same mistake causes 21.6 times the events. The other
mistakes never failed, which fits the "harmless" label but does not prove it.

Each gap now has a small test of its own. The raw results are in `docs/results/mutants-paxos.json`,
`mutants-raft.json` and `mutants-vr.json`.

**My model checker skipped the snapshots it claimed to check.** When Multi-Paxos got snapshots, I
made the leader-completeness check skip compacted slots and wrote that a snapshot check covered
them. It did not: that check ran only with snapshots in parts. With every installed snapshot
emptied on purpose, the checker searched two million states and reported nothing. With the check
switched on for Paxos it finds the fault in 15 steps. The correct build still passes the same
bound. The simulator's own snapshot check was on throughout.

## Honest limits

- **Rare bugs are rare.** `commit_prior_term`, `vote_not_persisted`, `stale_snapshot` and
  `eager_config` need specific interleavings that a random nemesis seldom builds: 1 to 28 catches
  in 20,000 runs. Coverage-guided and swarm search help (above), and the model checker finds
  four of them in seconds, but only inside its bound.
- **PreVote is optional and off by default**, so the v1 fingerprints still hold. Without it a
  partitioned node that rejoins with a higher term can depose a healthy leader (availability, not
  safety).
- **Joint consensus is off by default**, so v1 fingerprints still hold; with it off, only
  single-server changes are allowed.
- **The lease is only as good as the drift bound.** Scenarios that drift past it are marked "outside
  the fault model" and are not counted as failures.
- **The checker can say unknown.** The budget keeps the browser responsive. One correct-build
  run did come back unknown, before writes no read saw were dropped (see above); a longer history
  could still do it.
- **The model checker is bounded and abstract.** Three nodes, a few messages in flight, no
  timers (time is a choice, not a clock), so no leases, session expiry or clock steps
  (`transfer_keeps_lease`, `session_expiry_local_clock` and `lease_wall_clock` are out of its
  reach), reads only with heartbeat rounds bounded, and membership changes only as one joint
  change or one learner catch-up on four nodes. VR's state space grows fast without symmetry. A clean result without
  "complete" means nothing was found in that many states.
- **Real time is the client's view.** The real-time edges use call and return times as the clients
  saw them, which in the simulator are exact; a real deployment would need clock bounds.
- **VR has no leadership transfer.** In Raft and Paxos, a leader keeps taking
  writes while it waits to hand over (the dissertation suggests refusing them); that is allowed
  because it is safe, and it is what makes `transfer_forces_vote` reachable.
- **Damaged entries are found only on restart.** A server checks its log when it reads it back
  after a crash, not on every read, and only log entries are damaged: the term, vote and
  snapshot are assumed to survive (real systems keep them in separately checksummed files). If a
  majority loses the same committed entry at once, nothing can restore it; Faultline's abstention
  then stalls the cluster instead of electing a leader without it.
- **Session expiry trades certainty for memory.** An op that meets an expired session is
  recorded as unknown, which the checker must allow either way; with a 400 ms lifetime, 10 to 25
  ops per correct run end that way.
- **Multi-Paxos membership changes are off in the other profiles.** They were checked with one
  change at a time in the model checker. A damaged Multi-Paxos log entry costs that acceptor its
  vote until a leader resends the slot; if a majority loses the same accepted slot at once, the
  cluster stalls rather than choose without it.
- **VR membership changes run without VR snapshots**, so the log always names every
  configuration, and they are off in the other profiles. In `vr_membership_liveness`, 724 of
  20,000 runs end with a majority of some configuration down or recovering, outside VR's model.
- **VR has no disk and no PreVote equivalent.** Losing a majority at once stalls it for good;
  Faultline counts that as unavailable, not unsafe, and the liveness check counts it as outside
  VR's model.
- **Liveness is checked after the faults end, not during them.** A cluster that stalls under
  continuing faults but recovers once they stop passes. The grace period (3 s) and tail (8 s) are
  fixed; a protocol that takes longer to recover would be reported as stuck. VR's liveness runs
  use a gentler crash schedule than Raft's (see above), so the two protocols' liveness numbers
  are not measured under the same faults.
- **Fingerprints are blessed on macOS arm64** and checked on Linux x86_64 in CI. Other platforms are
  not tested.

## Run it

```bash
cargo test --workspace
cargo run --release -p faultline-cli -- run --seed 5 --bug stale_leader_read
cargo run --release -p faultline-cli -- sweep --seeds 0..2000 --bug all --shrink 3
cargo run --release -p faultline-cli -- shrink --seed 5 --bug stale_leader_read
./scripts/check-determinism.sh
```

The lab locally:

```bash
cargo build --release --target wasm32-unknown-unknown -p faultline-wasm
cp target/wasm32-unknown-unknown/release/faultline_wasm.wasm web/faultline.wasm
python3 -m http.server -d web 8000
```

Design notes: [`docs/design.md`](docs/design.md). PreVote write-up: [`docs/prevote.md`](docs/prevote.md). Build log: [`PROGRESS.md`](PROGRESS.md).
