# Faultline

Break a Raft cluster on purpose, then prove whether it stayed correct.

**Live lab: https://battlettt.github.io/faultline/** (runs entirely in your browser, no server)

Faultline is a Raft key-value store, a deterministic simulator that owns its network, disks and
clocks, a linearizability checker, and a shrinker. All of it is written from scratch in Rust with no
consensus or checking libraries, and all of it compiles to one 770 KB WebAssembly file that the lab
runs in a worker.

Eight bugs that real systems have shipped are planted behind switches. Turn one on, let the nemesis
loose, and the checker catches it. Then the shrinker cuts a 40 to 60 fault schedule down to the few
faults that matter.

[![ci](https://github.com/battlettt/faultline/actions/workflows/ci.yml/badge.svg)](https://github.com/battlettt/faultline/actions/workflows/ci.yml)
[![sweep](https://github.com/battlettt/faultline/actions/workflows/sweep.yml/badge.svg)](https://github.com/battlettt/faultline/actions/workflows/sweep.yml)

## Results

From [`docs/results/sweep.json`](docs/results/sweep.json), written by the
[sweep workflow](.github/workflows/sweep.yml) on GitHub Actions (Linux x86_64, 4 cores): 20,000
random seeds per bug, each a 10 second simulated run with 3 clients, crashes, partitions and the
rest of the nemesis.

| Planted bug | Caught | Detector | First failing seed | Faults, median of 5 shrinks |
|---|---|---|---|---|
| `no_dedup` | 17,094 / 20,000 (85.5%) | linearizability | 0 | 51 to 1 |
| `stale_leader_read` | 5,905 / 20,000 (29.5%) | linearizability | 5 | 45 to 4 |
| `ack_before_fsync` | 4,490 / 20,000 (22.5%) | state machine safety | 4 | 49 to 7 |
| `lease_from_ack` | 3,550 / 20,000 (17.8%) | linearizability | 2 | 37 to 3 |
| `stale_snapshot` | 28 / 20,000 (0.14%) | state machine safety | 536 | 40 to 22 |
| `eager_config` | 28 / 20,000 (0.14%) | all three | 256 | 33 to 5 |
| `vote_not_persisted` | 15 / 20,000 (0.07%) | election safety | 1064 | 43 to 22 |
| `commit_prior_term` | 1 / 20,000 (0.01%) | state machine safety | 2179 | 42 to 22 |

**The correct build: 0 violations in 60,000 runs** (20,000 seeds on each of the mixed, membership
change, and lease-read profiles), 0 unknown verdicts.

Speed: about 5.6 million simulated events per second on one laptop core, 8 to 10 million per
second across the 4 Actions cores including checking. A full 10 second run with checking takes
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
  bugs.rs               the eight planted bugs
crates/faultline-cli    run, sweep, shrink, bench, fingerprints
crates/faultline-wasm   JSON in, JSON out over linear memory (no wasm-bindgen)
web/                    the lab: vanilla JS, SVG and canvas, core in a Web Worker
```

### Raft

Leader election with CheckQuorum and leader stickiness, log replication with conflict hints,
snapshots and log compaction, single-server membership changes, and a KV state machine with client
sessions for exactly-once writes. Linearizable reads two ways, chosen per scenario:

- **ReadIndex** (default): the leader records its commit index, confirms leadership with a round of
  heartbeats, waits for apply, then answers.
- **Lease**: the leader answers locally while its lease holds. The lease is timed from when the
  heartbeat was *sent*, not acknowledged, and shortened by the configured clock drift bound. It is
  only safe while real drift stays inside that bound, which the scenario declares.

The node is a pure function of its inputs (`tick`, `handle_message`, `handle_client`), with storage
split into what has been written and what has been synced. Every reply that depends on durable
state waits for `sync()`.

### Simulator

One seeded PRNG, forked into independent streams per link, client and node, so adding a fault does
not shift the randomness of anything else. A binary heap ordered by (time, sequence). Every event
is folded into an FNV-1a fingerprint.

Faults: partitions (including bridge partitions where one node sees both sides), message loss,
delay, reordering and duplication, crashes with four disk modes (process only, power loss of
unsynced writes, torn write, disk wipe), restarts, per-node clock drift, membership changes,
leader-targeted crashes and isolations, rolling restarts.

**Same seed, same run, byte for byte.** CI builds the native binary and the WebAssembly module on
Linux and macOS and requires both to reproduce [`docs/results/fingerprints.txt`](docs/results/fingerprints.txt).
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
| `commit_prior_term` | 4 / 5 / 4 / **8** of 10 | missed in most trials; coverage 2,475 |
| `vote_not_persisted` | 9 / 10 / 10 / 10 of 10 | 1,517; coverage **513**, swarm 515 |
| `eager_config` | 10 of 10 for all | 515; swarm **218** |
| `stale_snapshot` | 10 / 9 / 10 / 10 of 10 | 665; no strategy beat random |
| the four common bugs | 10 of 10 for all | 1 to 6 runs; random is already enough |

The honest reading: coverage guidance doubles how often the rarest bug is found within the budget
and finds `vote_not_persisted` three times sooner, and swarm testing does the same for
`eager_config`. It costs something on the common bugs: coverage mutates a few scenarios hard, so
it lands fewer total catches per 1,000 runs (424 against 858 for `no_dedup`). `stale_snapshot`
did not move. For a bug that sits behind an exact message order, the model checker below is the
better tool.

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

## Honest limits

- **Rare bugs are rare.** `commit_prior_term`, `vote_not_persisted`, `stale_snapshot` and
  `eager_config` need specific interleavings that a random nemesis seldom builds: 1 to 28 catches
  in 20,000 runs. Coverage-guided and swarm search help (above), and the model checker finds
  four of them in seconds, but only inside its bound.
- **No PreVote.** A partitioned node that rejoins with a higher term deposes a healthy leader. That
  costs availability, not safety.
- **Single-server membership changes only**, no joint consensus.
- **The lease is only as good as the drift bound.** Scenarios that drift past it are marked "outside
  the fault model" and are not counted as failures.
- **The checker can say unknown.** The budget keeps the browser responsive. None of the 60,000
  correct-build runs above came back unknown, but a longer history could.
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

Design notes: [`docs/design.md`](docs/design.md). Build log: [`PROGRESS.md`](PROGRESS.md).
