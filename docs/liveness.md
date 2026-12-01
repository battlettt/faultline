# Checking that the cluster comes back

Every check Faultline had before v5 was a safety check: two leaders in one term, two different
entries at one index, a history no single copy of the data explains. A cluster that stops
answering forever passes all of them. Nothing bad ever happens, because nothing happens.

This note covers the liveness check added in v5: what it promises, how it is judged, one mistake
in my first version, and where it stops being meaningful for VR.

## What a consensus protocol actually promises

Raft and VR cannot promise progress while the network is misbehaving; no asynchronous protocol
can (the FLP result). What they promise is weaker and checkable: once the faults stop, with a
majority of servers up and able to talk, the cluster elects a leader and serves requests again.

So the check has two parts:

1. **End the faults.** A `Settle` fault at the 10 second mark heals every partition, resets loss,
   duplication, delay, stalls and clock drift, and restarts every crashed server, except up to a
   minority that stays down on purpose. A protocol that needs every server to make progress
   should fail here.
2. **Demand progress.** After a 3 second grace period, every client operation called before the
   last 1.5 seconds of the run (the client deadline) must complete. The run lasts 8 seconds past
   the settle.

A safety violation always wins: a run that is both unsafe and stuck reports the safety failure.

## Two bugs that only this check can see

- `commit_needs_all`: the Raft leader commits only what every voter holds, not a majority.
  Everything it commits is correct. With one server down after the settle, nothing commits
  again. Caught in 11,769 of 20,000 runs (58.8%), roughly the share of runs whose settle leaves
  a server down, and every catch is a liveness failure. The shrinker reduces a run to one fault:
  the settle itself.
- `vr_view_change_needs_all`: a new VR primary waits for a DoViewChange from every replica, not a
  majority. Caught in 16,954 of 20,000 runs (84.8%), all by the liveness check (5,788 before the
  fix to the excuse rule described below).

The correct builds pass every run: Raft in 20,000 liveness runs (11,658,144 operations
completed), VR in every run that was inside its model (more on that below).

## The mistake: a window that was almost never open

My first version had a 5 second tail. The grace period took 3 seconds of it, and an operation
called in the last 1.5 seconds cannot be judged, because the client is still within its
deadline. That left a 0.5 second window. If no client happened to call anything inside it, the
check found nothing stuck and the run passed.

What exposed it was a rule I added for a different reason: a settled run in which no client called
anything after the grace period is `unknown`, not a pass, the same way the linearizability checker
reports `unknown` when it runs out of budget. On the first local sweep with that rule,
`commit_needs_all` came back with 235 unknown runs out of 2,000. A stuck cluster makes each client
wait out its 1.5 second deadline per operation, so with a 0.5 second window many stuck runs had no
call to judge. With an 8 second tail the window is 3.5 seconds and the catch rate went from 48.4%
to 60.2% locally, with 1 unknown run left.

The lesson is the same one the linearizability checker taught: the cases a check cannot decide
need their own verdict, or they quietly turn into passes.

## VR, and the limit of a fair excuse

VR keeps nothing on disk. A restarted replica has to run recovery, which needs answers from a
majority of replicas, including the current primary. If a majority has lost its state at the same
time, nobody can answer, and VR cannot recover by design. That is not a bug in my VR; the paper's
model allows at most f failed replicas at once.

Under Raft's nemesis, which crashes servers several times a second, that limit is broken all the
time: in a local sweep, 1,701 of 2,000 VR liveness runs (85%) had already lost a majority by the
settle. A check that excuses 85% of its runs is not checking much. So VR liveness runs use a
nemesis inside VR's model: no leader-targeted crashes or rolling restarts, and a crash only while
fewer than f other replicas are down or within 2 seconds of restarting. Partitions and loss can
still delay a recovery past that, so 1,202 of 20,000 runs (6.0%) still end with a majority
stateless. Those count as outside VR's model.

The excuse is judged from the state at the settle, not at the end of the run. A replica that could
recover after the settle and does not is never excused. But the excuse had a limit I did not see at
first: a bug that strands replicas in recovery during the faults also leaves more replicas
stateless by the settle, and those runs were excused too. `vr_view_change_needs_all` did exactly
that in 12,462 of its 20,000 runs and was caught only 5,788 times.

The fix asks the question the excuse is really about: is the schedule outside VR's model, or is
the build? When a run with a planted bug reaches the settle short of state, the simulator replays
the same scenario with the bug switched off. Only if the correct build is also short at the settle
is the run excused; otherwise the stall is the bug's. On 2,000 local seeds, the bug went from 588
catches and 1,239 excused runs to 1,692 catches (84.6%) and 135 excused, close to the 129 the
correct build excuses on its own. Over 20,000 seeds in Actions: 16,954 caught (84.8%) and 1,296
excused, against 1,202 for the correct build. Correct builds are unaffected, since they are their
own counterfactual.

## How fast it comes back

Passing says the cluster recovered within the grace period, not how fast. Since v7 every run
reports `recovery_us`: the time from the settle to the first completion of an op called at or
after it. An op called before the settle that happens to return just after it does not count,
and a run in which nothing called after the settle completed has no recovery time rather than a
time of zero. Over 20,000 runs each, in milliseconds:

| | p50 | p90 | p99 | max |
|---|---|---|---|---|
| Raft | 58.5 | 535.9 | 836.7 | 1,557.9 |
| Raft with PreVote | 54.1 | 527.2 | 730.3 | 1,505.1 |
| VR (18,798 in model) | 57.1 | 518.1 | 982.7 | 1,384.5 |

The jump from p50 to p90 separates clusters whose leader survived the faults from those that
first had to elect a new one. Splitting the 20,000 runs by whether a leader was elected after the
settle:

| | kept its leader | p50 | p90 | new leader | p50 | p90 |
|---|---|---|---|---|---|---|
| Raft | 13,643 | 46.0 | 78.8 | 6,357 | 472.6 | 678.9 |
| Raft with PreVote | 15,329 | 46.2 | 80.2 | 4,671 | 517.3 | 679.1 |
| VR | 13,460 | 47.8 | 84.9 | 5,338 | 413.3 | 699.7 |

PreVote does not make an election faster. It makes one unnecessary more often: 4,671 runs needed
a new leader instead of 6,357, because a server that restarts or rejoins can no longer depose the
leader that survived. The slowest run of all three took 1.56 seconds,
about half the grace period, so the 3 second grace is not hiding slow recoveries.

The metric is deliberately simple, and that has a cost: it counts any completed op, including a
read. With `commit_needs_all`, 14,338 runs record a recovery time but 11,769 still fail the check,
because some ops complete before the stall that strands the rest. Recovery time says when the
first answer came back, not that the cluster stayed up.

## A bug that mostly costs time

`fixed_election_timeout` makes every Raft server wait the top of the election range instead of a
random timeout. Nothing unsafe follows. But once a leader is lost, the candidates time out at the
same moment, each votes for itself, nobody wins, and they all try again together. Only message
delays and faults break the tie. At seed 3 nothing ever breaks it: no leader is elected in 18
seconds.

The liveness check catches it in 3,561 of 20,000 runs (17.8%), and every catch shrinks to the
settle alone. The other 82% pass, and that is where the recovery split earns its place. In runs
that needed a new leader after the settle:

| | runs | p50 | p90 |
|---|---|---|---|
| correct Raft | 6,357 | 472.6 | 678.9 |
| `fixed_election_timeout` | 6,306 | 629.1 | 1,884.6 |

The median rose by a third and p90 almost tripled, in runs that every pass/fail check calls
fine. Randomized timeouts are what keeps Raft from split votes; the pass rate alone would say
they matter in fewer than one run in five.

## In the model checker

The liveness check above needs a random schedule to wander into the bad case. `faultline mc
--progress K` asks for every state the model checker reaches: if the faults stopped here, would
the cluster apply something new within K steps of a fixed fair schedule? Both `commit_needs_all`
and `vr_view_change_needs_all` fail it after a single crash, which is the shortest possible trace.
Getting the schedule fair took three tries, each found as a false alarm on a correct build:

- Two candidates timing out in lockstep split the vote forever, the same failure as
  `fixed_election_timeout`. Now one candidate at a time keeps timing out until it campaigns in a
  term above everyone else's.
- A VR backup stuck in a view change never got to time out again while the old primary sent
  heartbeats. Now every third idle step times out a node other than the leader.
- With joint consensus the probe reported a stuck cluster too. I put that down to the known
  hazard of removed servers disrupting elections and switched the probe off for membership
  changes. That one was not a false alarm; see the next section.

## A bug the probe found in Faultline itself

Turned back on with membership changes, the probe stops on a correct build after 12 steps. The
shortest version, at three nodes:

1. n0 is leader of {n0, n1, n2}. n2 loses power.
2. n0 proposes the voter set {n1}. C(old,new) reaches n1 and commits: n0 and n1 are a majority of
   the old set, n1 alone is the new one.
3. n0 appends C(new) to its own log and sends it. Before it arrives, n1 times out and campaigns.

n1 needs a vote from the old set, and the only other live member is n0. n0 refuses: its log has
C(new), so it is longer than n1's. And n0 never campaigns itself, because its newest
configuration no longer includes it. Nothing commits again, with two of three servers up.

The Raft dissertation covers exactly this (section 4.2.2): a server that is not part of its own
latest configuration should still start elections until that configuration is committed, since it
may be needed, and it does not count its own vote. Faultline's Raft checked membership alone. Now
a removed server campaigns while its newest configuration is uncommitted. Here n0 wins n1's vote
(the only voter of C(new)), commits C(new), and steps down, and n1 takes over.

The old behaviour is planted bug 19, `removed_never_campaigns`. The model checker finds it in 13
steps at a bound small enough for the lab. Random schedules struggle: seeds 0 to 40,000 of the
`for_bug` profile never catch it, because it needs the leader deposed in the short window between
appending C(new) and sending it, and a voter kept down after the settle. A `hunt` found one at
run 4,326 of a trial, and coverage-guided search reaches it faster. So the nemesis learned a new
move: with `aim_membership` (on for this bug and for `joint_liveness`), half of the membership
faults make the leader propose a configuration without itself, a spare in its place, and then
isolate it 1 to 40 ms later, inside the window where only the old leader holds C(new). That
catches it about 3 times in 10,000 runs; seed 3 is pinned and shrinks 45 to 24 faults.

Coverage-guided search also turned up runs that "failed" on the correct build. Its mutations
splice schedules from clusters of different sizes, so a settle could keep two of three servers
down, and the liveness check still demanded progress. The settle now counts, for every
configuration an up node knows, whether a majority is up and holds its state, the same rule the
model checker's probe uses; otherwise the run is outside the fault model. Unmutated runs are
unaffected: the sweeps give the same numbers before and after.

### Not too eager either

Letting removed servers campaign has a cost the dissertation also names (section 4.2.3): a
removed server that never learns its C(new) committed would keep campaigning, raising everyone's
term and knocking real candidates back. So a server outside its own configuration now always
runs a PreVote round first. The removed leader above wins it, since its log is the longest; a
stale removed server loses it and raises nobody's term.

Chasing a 3.3 s recovery in the v12 sweep (`joint_liveness` seed 6393) showed the same hazard
from a server still inside a stale joint C(old,new): it is a member in its own eyes, so only
PreVote for every server stops it. Raft without PreVote recovers there, slowly; with the change
above, p99 recovery over 5,000 `joint_liveness` seeds moves from 871 to 844 ms. The profile
`joint_liveness_prevote` turns PreVote on for everyone: seed 6393 then recovers in 34 ms instead
of 4.7 s, and over the same 5,000 seeds p99 falls to 762 ms, with a new election needed in 970
runs instead of 1,486.

### And a client that circled

The new `joint_liveness` profile (joint consensus with the liveness check) then failed on the
correct build, at 4 seeds in 35,000. The cluster was fine: one client kept its ops alive, the
others never finished one. Their retries went to n1 (down, lost), n2 (removed, "not leader"), n3
(removed, "not leader, try n1"), and back to n1. Removed servers never hear from the new leader,
so the leader they remember is stale forever, and the client's round robin restarts from each
hint. A server outside its own configuration now gives no hint. One membership golden
fingerprint moved; every other run is unchanged.

## What it does not check

- Progress during the faults. A cluster that stalls under continuing faults but recovers once they
  stop passes.
- Recovery slower than the fixed 3 second grace period. A protocol that needs longer would be
  reported as stuck; the measured times above are well inside it.
- Raft and VR liveness are not measured under the same faults, because VR's runs use the gentler
  schedule above.

## Reproduce

```bash
faultline sweep --seeds 0..2000 --profile liveness
faultline sweep --seeds 0..2000 --profile liveness --protocol vr
faultline sweep --seeds 0..2000 --profile liveness_prevote
faultline sweep --seeds 0..2000 --bug commit_needs_all
faultline shrink --seed 0 --bug commit_needs_all
faultline sweep --seeds 0..2000 --bug fixed_election_timeout
faultline sweep --seeds 0..2000 --profile joint_liveness
faultline mc --bug removed_never_campaigns --joint --reconfigs 1 --max-term 2 --proposals 0 \
  --crashes 1 --drops 0 --dups 0 --max-msgs 3 --progress 200
```
