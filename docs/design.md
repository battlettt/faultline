# Faultline design

Faultline breaks a replicated key-value store on purpose and proves whether it stayed correct.
Everything below is written from scratch: the Raft implementation, the deterministic simulator,
the linearizability checker and the shrinker. The only runtime dependencies are `serde` and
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
  within the minimum election timeout ignores vote requests). No PreVote (documented limit).
- Replication: AppendEntries with conflict hints (`conflict_term`, `conflict_index`) for fast
  back-off. Commit only by counting entries of the current term (Raft §5.4.2).
- Snapshots: each node compacts once `applied - snapshot_index >= 64`. The snapshot holds the KV
  map, the session table and the membership config. Leaders send InstallSnapshot in one message
  when a follower is behind the snapshot. Followers ignore snapshots at or below their commit index.
- Membership: single-server add/remove (thesis §4.1). A config takes effect when appended. The
  leader proposes a change only after committing an entry of its own term and only with no other
  change uncommitted. A removed leader steps down once the config that removes it commits.
- Reads: `ReadIndex` (record commit index, confirm leadership with a heartbeat round, wait for
  apply) or `Lease` (serve locally while the lease holds; lease starts at the time the heartbeat
  round was *sent*, shortened by the drift bound).

## KV state machine

Keys and values are strings. Ops: `Put`, `Append`, `Get`. Client sessions keep the last
`(seq, response)` per client, so a retried command is applied at most once.

## Simulator

`World` owns nodes, storages, the network, clients, the event queue and the trace. Fault schedule
entries (`TimedFault { at, fault }`):
`Partition(groups)`, `Heal`, `Isolate(node)`, `Crash(node, DiskMode)`, `Restart(node)`,
`SetDrop(ppm)`, `SetDuplicate(ppm)`, `SetDelay(min_us, max_us)`, `Drift(node, ppm)`,
`AddServer(node)`, `RemoveServer(node)`.

Disk modes on crash: `Clean` (process kill, page cache survives), `LoseUnsynced`,
`TornUnsynced` (a random prefix of unsynced log appends survives) and `Wipe` (total amnesia;
outside Raft's fault model, shown in the lab to demonstrate why).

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

## Shrinking

A scenario is `(seed, cluster size, bug, read mode, workload, fault schedule, horizon)`. The
shrinker runs ddmin over the fault list, then halves the horizon, client count and op budget while
the same violation class reproduces. It reports faults, events and ops before and after.

## Web lab

Static site in `web/`, WASM built with `cargo build --target wasm32-unknown-unknown`, hand-written
JS glue (JSON in, JSON out through linear memory, no wasm-bindgen). A visitor picks a seed, toggles
a bug, clicks links and nodes to inject faults, runs, scrubs the timeline message by message, sees
the history per key with the checker's verdict, and shrinks a failure.
