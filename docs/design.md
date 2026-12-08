# Faultline design

Faultline breaks a replicated key-value store on purpose and proves whether it stayed correct.
Everything below is written from scratch: the Raft and Viewstamped Replication implementations,
the deterministic simulator, the linearizability and transaction checkers, the shrinker, the
search strategies and the model checker. The only runtime dependencies are `serde` and
`serde_json` for the scenario and report formats.

## Goals

1. A Raft-replicated KV store with leader election, log replication, snapshots and log compaction,
   single-server membership changes, client sessions (exactly-once retries) and linearizable reads
   (ReadIndex by default, leader leases as an option).
2. A deterministic simulator: seeded PRNG, virtual clock, simulated network (partitions, drops,
   delays, reordering, duplication), node crash and restart with several disk-loss modes, and
   per-node clock drift. The same scenario produces a byte-identical trace on every machine,
   natively and in WebAssembly.
3. A linearizability checker (Wing-Gong-Lowe search with Porcupine-style memoisation, partitioned
   per key) plus online Raft safety invariants.
4. Planted bugs, toggled at runtime, that the harness must catch. Seed sweeps in CI report the real
   catch rate per bug, and the correct build must survive every seed.
5. A shrinker that delta-debugs a failing scenario to a minimal fault schedule and workload.
6. A web lab on GitHub Pages running the same core compiled to WASM.

Added after v1:

7. A second protocol, Viewstamped Replication, under the same simulator and checkers (v3).
8. Transactions with an Elle-style isolation checker, up to strict serializability (v2, v3).
9. Search that beats random seeds on rare bugs: swarm, PCT-style stalls and a coverage-guided
   fuzzer (v2), and a breadth-first model checker that runs the real node code (v3, v4).
10. PreVote and joint consensus as switches, each with a planted bug and a model-checker bound (v4).

## Determinism rules

- One `Rng` type (xoshiro256** seeded by SplitMix64). Every consumer gets its own forked stream
  (`fork(label)`): one per network link, one per node, one per client, one for the fault generator.
  Removing a fault therefore perturbs only the streams it touches, which keeps shrinking stable.
- The event queue orders by `(time, insertion sequence)`. No `HashMap` iteration influences
  behaviour; ordered maps or vectors everywhere on the hot path.
- No floating point in any decision. Probabilities are integers per million.
- Every processed event is folded into an FNV-1a 64 fingerprint over a canonical byte encoding.
  CI asserts the native and WASM fingerprints match for fixed seeds.

## Time

Virtual time is in microseconds (`u64`). Each node owns a monotonic local clock
`local(t) = t + (t - t0) * drift_ppm / 1_000_000` (piecewise, re-anchored on every drift change),
so drift changes the rate, never jumps backwards. Node timers are set in local time and the
simulator converts them to global wake-ups. Clients use global time.

Defaults: heartbeat 50 ms, election timeout uniform in [300, 600) ms local, network delay
uniform in [1, 10] ms, client per-attempt timeout 150 ms, client op deadline 1.5 s,
assumed drift bound for leases 1,000 ppm (0.1 %).

## Raft

Pure state machine per node, no I/O. Inputs: `Message`, `Timer`, `ClientRequest`. Outputs go to an
outbox that the simulator drains. Persistent state (term, vote, log, snapshot) lives in `Storage`,
which separates what was written from what was synced. The correct implementation calls
`sync()` before any output that depends on durability (granting a vote, acknowledging entries,
acknowledging a snapshot). Leaders sync their own log before counting themselves toward a commit.

- Election: randomized timeouts, CheckQuorum (a leader that has not heard from a majority within
  an election timeout steps down) and leader stickiness (a follower that heard from a live leader
  within the minimum election timeout ignores vote requests).
- PreVote (thesis §9.6), a switch: a node whose election timer fires first asks for pre-votes at
  `term + 1` without raising its own term. A voter grants one only if `term + 1` is above its own
  term, it is not itself leader, it has not heard from a live leader within the minimum election
  timeout, and the candidate's log is at least as up to date.
  Pre-votes are not recorded and not exclusive; only a majority of them lets the node start a real
  election. See [prevote.md](prevote.md) for what this changes and what it does not.
- Replication: AppendEntries with conflict hints (`conflict_term`, `conflict_index`) for fast
  back-off. Commit only by counting entries of the current term (Raft §5.4.2).
- Snapshots: each node compacts once `applied - snapshot_index >= 64`. The snapshot holds the KV
  map, the session table and the membership config. Leaders send InstallSnapshot in one message
  when a follower is behind the snapshot. Followers ignore snapshots at or below their commit index.
  With `snapshot_parts` set, the leader sends the snapshot in that many parts, one per ack; the
  follower collects them per (index, term) and asks for part 0 again when a part of another
  snapshot arrives. Every snapshot taken or installed is reported with a digest of its state, and
  the simulator checks that all snapshots at one index agree.
- Membership: single-server add/remove (thesis §4.1). A config takes effect when appended. The
  leader proposes a change only after committing an entry of its own term and only with no other
  change uncommitted. A removed leader steps down once the config that removes it commits. A
  server outside its newest config still campaigns while that config is uncommitted (thesis
  §4.2.2), always through a PreVote round so it cannot disrupt (§4.2.3), without counting its
  own vote, and gives clients no leader hint.
- Joint consensus (paper §6), a switch. `ConfigChange::Replace(mask)` names any new voter set. The
  leader appends `Joint(old, new)`; from then on every quorum (commit index, votes, pre-votes,
  CheckQuorum, read rounds) needs a majority of `old` and a majority of `new`. Once the joint entry
  commits, the leader appends `Config(new)` from `apply()`. A follower recomputes its membership
  from the last config entry of either kind in its log (or its snapshot's), so it knows it is in
  joint consensus before it ever votes. One helper, `quorum_value(f)`, returns the largest value a
  majority has reached (the k-th largest with k a majority) and, while joint, the lower of the two
  sets' values; `has_quorum` is built on it. Without joint consensus it reduces to the old code,
  which is why every golden fingerprint held. Replacing more than one voter without the switch is
  rejected ("replacing several servers needs joint consensus").
- Leadership transfer (thesis §3.10). `transfer_leadership(target)` on the leader: it keeps
  replicating to the voter `target` and, once `target`'s acked index equals its last index, sends
  `TimeoutNow` and forgets the transfer (or forgets it after an election timeout). The target
  campaigns at once without PreVote; its `Vote` messages carry `transfer: true`, which lets voters
  skip leader stickiness but never the log check. A leader that sent `TimeoutNow` serves no more
  lease reads in that term, since the stickiness a lease rests on no longer holds.
- Reads: `ReadIndex` (record commit index, confirm leadership with a heartbeat round, wait for
  apply) or `Lease` (serve locally while the lease holds; lease starts at the time the heartbeat
  round was *sent*, shortened by the drift bound).
- Learners (thesis §4.2.1), a switch. `Add(n)` starts a catch-up instead of a change: the
  leader adds `n` to its progress map (so broadcasts reach it) but not to any quorum, and
  answers "catching up" until it is done. A round ends when `n` has acked the leader's last
  index from the round's start; if that took at most `election_min_us` and no other change is
  in flight, the leader appends the change, otherwise a new round starts. The catch-up is
  leader-local and volatile: a new leader starts over when the client retries.
- Follower reads (thesis §6.4), a switch. A follower that gets a read sends the leader
  `ReadIndex{client, seq}`. The leader treats it like its own ReadIndex read (record the commit
  index, confirm with a quorum round) but, instead of answering, replies `ReadIndexResp` with the
  index once confirmed. The follower keeps the read until its applied index reaches that index,
  then answers from its own state. A read that hears nothing is retried by the client as usual.

## KV state machine

Keys and values are strings. Ops: `Put`, `Append`, `Get`. Client sessions keep the last
`(seq, response)` per client, so a retried command is applied at most once.

## The Replica trait

Since v3 the simulator, the search and the model checker are generic over `Replica`: a pure state
machine with an associated message type and disk type. The simulator calls `boot`, `tick`,
`handle_message`, `handle_client`, `propose_config` and `crash` (which returns what the disk keeps
under a `DiskMode`), and drains `take_outbox`. The checkers read only `role`, `term`, `commit`,
`applied`, `members`, `leader` and the applied entries, so Election Safety and State Machine Safety
mean the same thing for both protocols (VR's view plays the term). `coverage_extra` lets a protocol
add its own bits to the fuzzer's coverage map. Raft's `Node` and VR's `VrReplica` are the two
implementations.

## Viewstamped Replication

Follows "Viewstamped Replication Revisited" (Liskov and Cowling, 2012). The primary of view `v` is
`members[v % n]`. Normal operation is Prepare and PrepareOk with the commit number piggybacked; a
view change is StartViewChange, DoViewChange (carrying the log and the last view in which the
replica was normal) and StartView, where the new primary takes the log with the highest
`(last_normal, op)`. Nothing is written to disk: a restarted replica holds only its configuration
and runs recovery (Recovery with a fresh nonce, RecoveryResponse from a majority including the
primary) before it may take part. Requests, replies and the client table are shared with Raft, so
the same clients and linearizability checker run unchanged.

Membership changes (`vr_nodes` > 0) follow section 7 of the paper: epochs. A view number carries
its epoch in the top 32 bits, so every view of a later epoch sorts after every view of an earlier
one. The primary appends the new configuration as an op and takes no more requests in the epoch.
Once that op commits, a replica that executes it starts the next epoch at its first view with the
log up to that op; the members of each epoch are the initial ones, then one per configuration op.
It sends StartEpoch, that log, to the new members. Entering the next epoch when the op is in the
log rather than committed is the planted bug `vr_epoch_before_commit`. Quorums are majorities of
the current members (`n / 2 + 1`), since a change can leave an even number. Snapshots are off with
membership changes, so a log always names every configuration.

Recovery changes too. A restarted replica asks every server, members or not. The latest view in
the answers names an epoch, the primary of that view sends the log that says who its members are,
and a majority of them must have answered. If that log holds an uncommitted change that adds this
replica, the next epoch may already have started with it inside, so it waits to hear from there.
A restarted server outside the latest epoch waits, retired, for a later one. It never joins
through StartEpoch an epoch it may have worked in before, because the first view's state would
undo what it did in later views.

Four parts are for liveness only:

- A replica that a change leaves out keeps sending StartEpoch until each new member answers, since
  the first primary of the new epoch may be a new server with nothing yet.
- A member resends StartEpoch, on its view-change timer, to members it has not heard from in the
  epoch, and to any member that still talks in an older one; the new epoch may need it for a
  majority.
- A replica outside the configuration names no primary to clients.
- A membership change still pending when the faults settle is not retried, and a configuration in
  the log counts when the simulator judges whether a majority still holds its state.

## Multi-Paxos

One Paxos instance per slot, with a stable leader. Ballot `b` belongs to `members[b % n]`, so a
ballot number is also an election term for the shared invariants (one leader per ballot). Phase 1
covers every slot from the candidate's commit point on in one Prepare; each Promise carries the
acceptor's slots from there with the ballot each was accepted in, and the new leader keeps, per
slot, the value with the highest ballot and re-stamps all of them with its own. Phase 2 batches
slots like Raft's AppendEntries: `Accept{ballot, start, entries, commit}`, answered with
`Accepted{ballot, upto}`, where `upto` is the longest prefix the acceptor holds in that ballot or
knows chosen. That prefix is what the leader counts toward a majority, and also what bounds what a
follower may apply: the leader's commit point says which slots are chosen, but only a slot held in
the leader's ballot (or a later one) holds the chosen value. A Nack carries the higher promise and
deposes a stale leader or candidate.

The disk holds the promise, the slots and a snapshot, synced before any reply. Applied slots are
compacted into the snapshot at the same threshold as Raft; past it the commit point is rebuilt from
the leader after a restart. A Promise carries the acceptor's snapshot when it has compacted a slot
at or past the candidate's `from`, and the candidate installs the newest one and merges slots from
just past it. A leader that would send a compacted slot sends `Snap` instead. With `prevote` on, an acceptor that heard its
leader within the minimum election timeout, and a sitting leader, ignore Prepares; with
`vr_check_quorum` on, a leader without a majority of Accepted replies for that long stops leading.
Both default off, like Raft's PreVote.

Membership changes (`paxos_alpha` > 0) are log entries. A change chosen in slot `s` decides who
chooses slots from `s + alpha` on, and a leader keeps at most `alpha` unchosen slots open, so it
always knows which servers choose the slot it proposes in. One change may replace every server, so
the old and new majorities need not share a member. Before a leader proposes in a slot that a new
group chooses, it runs phase 1 in the same ballot with a majority of that group. Skipping this is
the planted bug `paxos_config_skips_phase1`. Servers can disagree about who the members are, so a
ballot belongs to `b % paxos_owners`, a fixed number. A new server starts from a snapshot that
also names the members. A leader that a change leaves out hands over once a majority of the new
group holds every slot the old group chose.

A damaged slot, and every slot after it, is dropped on restart. The acceptor remembers the last
slot it lost and the ballot it had promised, and neither promises nor campaigns until it holds
that slot again, or until it holds everything a leader of a later ballot has proposed. Slots come
back only in the promised ballot or a later one, so they are never older than the ones lost.

Three parts of membership changes are for liveness only:

- A removed server that still campaigns is sent what is chosen (`Chosen`).
- A removed server keeps sending `Chosen` to the members until a majority confirm, because the
  new group may not yet know that it is in charge.
- A removed server names no leader to clients, so they try each server in turn.

## Simulator

`World` owns nodes, storages, the network, clients, the event queue and the trace. Fault schedule
entries (`TimedFault { at, fault }`):
`Partition(groups)`, `Heal`, `Isolate(node)`, `Crash(node, DiskMode)`, `Restart(node)`,
`SetDrop(ppm)`, `SetDuplicate(ppm)`, `SetDelay(min_us, max_us)`, `Drift(node, ppm)`,
`AddServer(node)`, `RemoveServer(node)`, `Reconfigure(members)` (a joint change to any voter set),
`Settle(down)` (heal everything, restart all crashed nodes but `down`, crash `down`),
`TransferLeader(pick)` (the leader hands over to another voter) and `IsolateHandedOver` (cut off
the leader the last transfer asked to hand over).

`ClockStep(node, us)` and `ClockStepLeader(us)` step a wall clock (an NTP correction); only
the wall clock moves, not the monotonic time that timers and correct leases use.

Disk modes on crash: `Clean` (process kill, page cache survives), `LoseUnsynced`,
`TornUnsynced` (a random prefix of unsynced log appends survives), `Corrupt` (power loss, and one
synced log entry fails its checksum on restart; the server drops it and the rest, and abstains
from elections until it holds an entry from a later term) and `Wipe` (total amnesia; outside
Raft's fault model, shown in the lab to demonstrate why).

Clients: each runs one op at a time on a small keyspace (default 3 keys, 3 clients) with
40 % gets, 30 % puts, 30 % appends and unique values. A client that gives up records the op with
an unknown outcome (`return = ∞`); unanswered reads are dropped from the history.

## Checking

1. Online invariants after every event: Election Safety (one leader per term) and State Machine
   Safety (no two nodes apply different commands at one index).
2. Offline linearizability per key: WGL search over call/return events with a
   `(128-bit Zobrist hash of the linearized set, interned state)` cache. Budgeted so the browser stays responsive; an exhausted
   budget is reported as `unknown`, never as a pass. On failure it reports the deepest partial
   linearization for the visualizer.
3. Transactions (list-append, after Elle): the longest read of each key fixes its append order,
   which yields write-write, write-read and read-write edges. Tarjan's SCCs find cycles, named
   G0, G1c, G-single or G2; G1a, G1b, lost updates and incompatible orders are reported directly.
   If the graph is acyclic, real-time edges (transitively reduced) are added, and a cycle that
   needs one is a `strict_serializability` violation.
4. Liveness, after a `Settle` fault (the `liveness` profile): every op called from 3 s after the
   settle until a deadline before the horizon must complete. None called is `unknown`. A VR run in
   which fewer than a majority of replicas hold their state at the settle is outside VR's model
   rather than a failure, since recovery needs a majority to answer. VR liveness runs use a
   nemesis inside VR's model: no leader crashes or rolling restarts, and a crash only while fewer
   than f other replicas are down or within 2 s of restarting. The `liveness_prevote` profile is
   the same check with PreVote on. Each settled run also reports `recovery_us` (settle to the
   first completion of an op called at or after it; absent, never zero, when none completed) and
   `elections_after_settle`, which `sweep` turns into percentiles split by kept leader and new
   leader. See `docs/liveness.md`.
5. Leader Completeness, in the model checker for VR: the leader of term `t` must hold every entry
   some node applied in a term before `t`. It fires at the view change that installs a short log,
   many steps before two replicas apply different ops.

## Planted bugs

| id | bug | expected detector |
|---|---|---|
| `vote_not_persisted` | grants a vote before syncing term and vote | two leaders in one term |
| `ack_before_fsync` | follower acknowledges entries before syncing them | lost committed write |
| `commit_prior_term` | leader commits an older-term entry by counting replicas, and skips the election no-op (Figure 8) | overwritten commit |
| `stale_leader_read` | leader answers reads from local state without confirming leadership | stale read |
| `lease_from_ack` | lease reads with CheckQuorum off: lease timed from the ack for a full election timeout, no drift margin | stale read |
| `stale_snapshot` | follower installs a snapshot older than its commit index | state rollback |
| `no_dedup` | state machine re-applies retried commands | duplicated append |
| `eager_config` | membership change proposed before committing an entry of the current term, and several may be in flight | split majority |
| `txn_read_at_receipt` | leader evaluates a transaction's reads when it arrives, not when it applies | isolation cycle |
| `txn_split_apply` | each append of a transaction is logged as its own entry | isolation cycle |
| `txn_follower_read` | any node answers a read-only transaction from its applied state | strict serializability only |
| `prevote_as_vote` | with PreVote, winning a pre-vote round takes office at once | two leaders in one term |
| `joint_single_majority` | while joint, only the new majority is counted | two leaders in one term, or split majority |
| `vr_skip_recovery` | a restarted VR replica rejoins its old view without recovery | divergent apply; leader completeness in the model checker |
| `commit_needs_all` | the leader commits only what every voter holds | liveness only |
| `vr_view_change_needs_all` | a new VR primary waits for every replica's DoViewChange | liveness only |
| `fixed_election_timeout` | every server waits the top of the election range, not a random timeout | liveness only; slower recovery in the runs that pass |
| `no_check_quorum` | a leader never steps down for want of acks | liveness only; needs a leader left deaf (`liveness_one_way`) |
| `removed_never_campaigns` | a server removed by its newest, uncommitted config never campaigns | liveness only; found by the model checker's probe, not the nemesis |
| `transfer_forces_vote` | a transfer vote is granted without the log check | overwritten commit; two leaders in one term under joint consensus |
| `transfer_keeps_lease` | a leader keeps serving lease reads after sending `TimeoutNow` | stale read; needs the nemesis that cuts off the old leader |
| `learner_counts` | the leader counts a learner's copy toward a majority sized by the voters alone | overwritten commit; needs the `learners` profile |
| `corrupt_truncates` | a server that finds a damaged log entry on restart drops it and the rest, and votes at once | overwritten commit; needs the `corruption` profile |
| `session_expiry_local_clock` | the state machine expires client sessions by the applying server's clock, not the leader's stamps in the log | stale read or lost write; needs the `sessions` profile |
| `lease_wall_clock` | lease reads are timed on the wall clock, which a step backwards stretches | stale read; needs the `clock_steps` profile |
| `snapshot_chunks_mixed` | a follower collects snapshot parts by number alone, so parts of two snapshots install as one | snapshot state mismatch; needs the `snapshot_parts` profile |
| `stale_round_echo` | a reply to an older-term append echoes the request's heartbeat round, which a restarted leader counts as a quorum ack | stale read; found by the sweep in Faultline's own ReadIndex |
| `follower_read_no_wait` | a follower answers a read as soon as it has the read index, without applying up to it | stale read; needs the `follower_reads` profile |
| `vr_truncate_on_prepare` | a VR backup that learns of a view from a Prepare cuts its log to its commit number | divergent apply; leader completeness in the model checker |
| `paxos_forget_promise` | a Paxos acceptor writes its accepted slots but not its promise, which falls back to its highest accepted ballot after a restart | two values chosen for a slot; 9 in 20,000 random runs, 11 steps in the model checker |
| `paxos_first_value` | a new Paxos leader takes the first value a promise shows for a slot, not the highest-ballot one | a chosen value replaced; leader completeness in the model checker |
| `paxos_promise_offset` | a new Paxos leader ignores the snapshot in a promise and reads the slots after it from the wrong start | chosen values in the wrong slots; 16 steps in the model checker |
| `paxos_transfer_skips_phase1` | a Paxos transfer target starts proposing without phase 1 | two values chosen in one slot; 8 steps in the model checker |
| `vr_dvc_log_len` | a new VR primary measures logs without the ops inside snapshots | committed ops lost; leader completeness in the model checker |
| `paxos_config_skips_phase1` | a Multi-Paxos leader proposes in slots a new configuration chooses without phase 1 there | a chosen value overwritten |
| `paxos_damaged_promises` | a Paxos acceptor that lost slots to its disk goes on promising | a chosen value replaced; 12 steps in the model checker |
| `vr_epoch_before_commit` | a VR replica enters the next epoch once the reconfiguration op is in its log, not committed | two groups write the same op numbers; 13 steps in the model checker |
| `paxos_stale_learn` | a Paxos follower applies whatever it holds in a slot the leader says is chosen | divergent apply when a later Accept overtakes the one carrying the new value |

A bug that was tried and dropped: a follower that acknowledges an append up to the end of its own
log, not up to the last entry the append checked, with a leader that takes the ack as given (the
paper's Figure 2 sets `matchIndex` from the reply without a bound). The follower's log past that
point can hold entries from an older term, so the leader would count copies it does not have. It
never fired: 0 in 3,000 random runs, 0 in 2,000 each with appends cut to 1, 2, 4 and 8 entries, and
the model checker explored all 1,592,031 states at term 3 with two proposals and 5 million more
with three. The reason is structural. A new leader appends its no-op before its first append, so
the first append that succeeds starts at the highest index both logs agree on, and its first entry
is the first one they disagree on; the follower truncates there, and nothing stale is left past
the ack. Conflict hints jump to that boundary exactly, so a batch limit does not stop short of it.
The leader in Faultline also caps a `matchIndex` at its own last index, a second guard. A planted
bug that cannot fire proves nothing, so it is not in the list.

## Shrinking

A scenario is `(seed, cluster size, bug, read mode, workload, fault schedule, horizon)`. The
shrinker runs ddmin over the fault list, then halves the horizon, client count and op budget while
the same violation class reproduces. It reports faults, events and ops before and after.

`explain` turns a failing run into at most a dozen beats: the faults, leader changes and the
operations the checker names, ending at the violation. For liveness the named operation is the
first one that never completed, and a closing beat says what the elections after the settle came
to (candidacies, terms, and whether any leader won).

## Search

`faultline hunt` runs a strategy for a fixed budget of runs and reports the first catch and the
catch rate, judged with the protocol's own replica type.

- swarm: each run draws a subset of fault kinds and a density.
- pct: one to three stalls that hold one node's outgoing messages for a while.
- coverage: a 65,536-bit map of abstract transitions (role, term and commit moves, unsynced
  entries, split networks, and the protocol's `coverage_extra`). Scenarios that light new bits join
  a corpus; new scenarios are mutations of rarely hit corpus entries: insert a burst of faults,
  remove or move one, reseed the timings, or splice two schedules.

## Model checker

`faultline mc` explores a small cluster breadth first. It runs the real replica code in a timeless
mode: timers never fire on their own, and every timeout, delivery, drop, duplicate, crash, restart,
proposal and membership change is an explicit action. Bounds cap the term, messages in flight,
proposals, crashes, drops and reconfigurations; a count only enters the state while it is in use,
so adding a bound does not change the hashes of runs that do not use it.

- A state is the replicas, the disks of crashed nodes, the messages in flight and the counters,
  encoded canonically and hashed to 128 bits. The visited set keeps only those hashes, plus one
  parent pointer and action per state for rebuilding the trace.
- A full state costs about 2 KB, so holding two whole breadth-first levels took 9 GB at 8 million
  states. Now only levels up to 20,000 states are held in full. The states of a wider level are
  rebuilt as they are expanded, by replaying the parent table's actions from the last full level,
  with a memo per level: ids in a level follow their parents' order, so consecutive states share
  ancestors and a rebuild costs about one extra `apply`. Same results and speed; 3.26 GB became
  167 MB on `stale_snapshot` (3.1 million states).
- `Checkable` adds to `Replica` what the search needs: `encode` with node ids renamed through a
  permutation, a name-independent `signature` that orders the renamings tried, and `SYMMETRIC`.
  For Raft, node names carry no meaning, so the state is hashed under its canonical renaming and
  symmetric states merge. For VR the primary is chosen by position, so only the identity is used.
- Because the search is breadth first, the first violation found comes with a shortest trace, which
  the CLI and the lab print step by step.
- `--progress K` adds a liveness probe to every new state: stop the faults, keep down nodes down,
  and run a fixed fair schedule for up to K steps (deliver all messages; with no leader, one
  candidate at a time until its campaign term tops every other node's; the leader proposes once,
  then heartbeats, with every third idle step a timeout elsewhere). Nothing newly applied is a
  `liveness` violation with the shortest trace to that state. States where some configuration an
  up node knows has no majority up are skipped. Works with `--reconfigs` and `--joint`.
- `--drops 255` lets any message drop without counting drops in the state, which is what puts
  `vr_truncate_on_prepare` within reach (20 steps, 1,851,478 states).

## Performance

Profiled in v6 on the mixed profile. Three changes, none of which changes event order
(the golden fingerprints are the gate): clock conversions use i64 below 2^40 microseconds of
elapsed time and skip the drift math at zero drift; the linearizability search keeps the deepest
prefix as op indices and replays its states only when it reports a violation, and reads no longer
clone the state; quorum counts sort in a stack buffer for up to 16 voters. Side by side with v5:
about 7% more simulated events per second and about 30% more checked scenarios per second.

## Web lab

Static site in `web/`, WASM built with `cargo build --target wasm32-unknown-unknown`, hand-written
JS glue (JSON in, JSON out through linear memory, no wasm-bindgen). A visitor picks a seed, toggles
a bug, clicks links and nodes to inject faults, runs, scrubs the timeline message by message, sees
the history per key with the checker's verdict, and shrinks a failure. It also switches any scenario
to the other protocol, runs the model checker in the browser up to 400,000 states, and shows a
results table joined from the latest sweep and model-checker runs, including recovery times for
the liveness profiles. After a settle the timeline shades the grace period and the checked window
and marks the moment the cluster came back.
