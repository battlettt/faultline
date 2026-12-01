# Leadership transfer, and the shortcut that loses a write

Leadership transfer (Ongaro's dissertation, section 3.10) moves leadership to a chosen server on
purpose: before taking the leader down for maintenance, or to put the leader near most clients.
Faultline's Raft has it, along with a planted bug, `transfer_forces_vote`, that I think is an easy
mistake to make when writing it. This note covers how the transfer works, why the shortcut looks
safe, and the 18-step trace where it is not.

## How it works

The leader is told to hand over to voter T.

1. It keeps replicating to T as usual. While it waits it still serves clients.
2. Once T's acknowledged log matches the leader's own last index, the leader sends T one
   `TimeoutNow` message.
3. T starts an election at once, at the next term, without a PreVote round: the leader asked for
   this election, so there is nothing to check first.
4. T's vote requests carry a transfer flag. A voter that heard from the leader a moment ago would
   normally ignore a candidate (leader stickiness, which also keeps leases safe). The flag tells it
   the leader started this election, so it answers. The old leader sees the higher term, steps
   down and answers too.
5. If T has not taken over within an election timeout, the leader gives up on the transfer.

The flag skips stickiness and nothing else. A voter still refuses a candidate whose log is behind
its own. That last sentence is the whole of the bug below.

## The shortcut

The leader only sends `TimeoutNow` once T has every entry it has. So T's log is at least as up to
date as the leader's, and the leader's is at least as up to date as everyone's. Why should a voter
check T's log at all? `transfer_forces_vote` grants a transfer vote without the log check.

The argument holds at the moment `TimeoutNow` leaves. It does not hold when the vote requests
arrive, because the leader has not stopped working in between. It still takes client writes, and
it can commit one on the strength of any other majority. The dissertation suggests the leader stop
accepting new requests during a transfer, for availability. That advice would also hide this bug
in most runs, which is why it is a poor thing to lean on for safety.

## The trace

The model checker finds the bug in 18 steps at 3 nodes, terms up to 2, one client write, one
transfer and at most 4 messages in flight (155,752 states, 0.6 s):

```
 1  n0 times out and campaigns for term 1
 2  deliver n0 to n1: RequestVote t1 last 0@t0
 3  deliver n0 to n2: RequestVote t1 last 0@t0
 4  deliver n1 to n0: Vote t1 granted
 5  deliver n0 to n1: Append t1 [1..1] commit 0
 6  deliver n0 to n2: Append t1 [1..1] commit 0
 7  deliver n1 to n0: Ack t1 match 1
 8  deliver n2 to n0: Vote t1 granted
 9  deliver n2 to n0: Ack t1 match 1
10  n0 starts handing leadership to n1
11  deliver n0 to n1: TimeoutNow t1
12  a client sends put k=v1 to n0
13  deliver n0 to n2: Append t1 [2..2] commit 1
14  deliver n1 to n2: RequestVote t2 last 1@t1 (transfer)
15  deliver n2 to n0: Ack t1 match 2
16  deliver n2 to n1: Vote t2 granted
17  deliver n1 to n0: Append t2 [2..2] commit 0
18  deliver n0 to n1: Ack t2 match 2
```

Steps 1 to 9 elect n0 and replicate its election no-op to both followers. At step 10 n1 already
matches n0, so `TimeoutNow` leaves at once (step 11), and n1 campaigns for term 2.

Step 12 is the write. n0 appends `put k=v1` at index 2 and sends it to n2 (step 13). n1 never gets
it: by the time it would arrive, n1 is in term 2.

Step 14 is n1's transfer vote request reaching n2. n1's last entry is index 1; n2 now holds
index 2. A correct n2 refuses. The buggy n2 grants, and adopts term 2. Its ack of index 2 is still
in flight to n0 (step 15), which counts n2 and itself, commits the write and applies it. The client
is told the write succeeded.

Step 16 delivers n2's vote and n1 becomes leader of term 2 with a log that ends at index 1. It
appends its own election no-op at index 2. Step 17 sends it to n0, which, now a follower in term 2,
replaces its committed `put` with the no-op. Step 18 acknowledges it, n1 commits index 2 and
applies the no-op. n0 applied the write at index 2 and n1 applied something else there: state
machine safety is broken, and an acknowledged write is gone.

## What the random search sees

The `transfer` profile adds a nemesis that tells the current leader to hand over to a random
voter, on top of the usual partitions, crashes, loss and delays. It catches the bug in 84 of 2,000
local runs (4.2%). Seed 31 is the first that fails; the explain story for it has three beats before the
violation.

```
0.325 s  n2 becomes leader of term 1
0.796 s  the leader (n2) hands over to n4
0.817 s  n4 becomes leader of term 2
0.831 s  n2 applied a term-1 entry at index 13, n4 applied a different term-2 entry there
```

## The other half: leases

Leader stickiness, the check the transfer flag skips, is also what makes lease reads safe: a
leader may answer a read on its own while a majority has heard from it within the minimum
election timeout, because none of them will vote for anyone else in that window. Once the leader
has sent `TimeoutNow`, that promise is gone: its followers will vote for the target at once. My
first version kept serving lease reads anyway. If the old leader is cut off right after the
handover, the target takes office and commits a write, and the old leader, which has not yet heard
of the new term, answers a read with the old value.

Random runs did not find this (0 in 3,000 runs of lease reads with transfers). A hand-driven test
(`a_leader_that_handed_over_serves_no_lease_reads`) did. Now a leader that sends `TimeoutNow` gives
up its lease for the rest of its term and answers reads through a quorum round. The old behaviour
is the planted bug `transfer_keeps_lease`, and the `lease_transfer` profile's nemesis cuts off the
old leader 1 to 40 ms after half of its handovers. Seed 61 tells it in a few beats:

```
9.145 s  the leader (n0) hands over to n1
9.148 s  isolate n0, the leader that handed over
9.159 s  n1 becomes leader of term 11
9.326 s  n1 answers c0: put k1=0.77 ok
9.365 s  n0 answers c0: get k1 = "1.77"
```

## The correct build

With the log check in place, the model checker explores the same bound to the end: 18,473,475
states, no violation. Combined with joint consensus (one membership change, 3 messages in flight)
the search completes at 7,199,013 states, and there the bug breaks election safety instead, in 19
steps. On GitHub Actions, 20,000 seeds each: the bug fails 925 runs of the `transfer` profile (4.6%),
`transfer_keeps_lease` fails 338 runs of `lease_transfer` (1.7%), and the correct build passes all
20,000 of both. The first sweep of the `transfer` profile failed one correct run; that turned out
to be a stale-read bug in ReadIndex after a leader restart, unrelated to transfers, and is fixed.
