# The sweep found a bug in my Viewstamped Replication

Faultline's second protocol, Viewstamped Replication, passed its unit tests, a 200-seed local run
and every pinned scenario. The first 20,000-seed sweep in GitHub Actions failed one run. This is
that run, from the failing seed to the fix, with every step reproducible.

**Replay it:** [the shrunk failure in the lab](https://battlettt.github.io/faultline/#s=dZHdjoMgEIXfZa65ABT_XsUYQ3W2JbVgEJt2m777Drpx7SbeDcw5Mx-HF5zm8wRVDXffBj_bTgdsnW1Hj6P2CA2DbjBoA4kSBl96HmJZv0CHdqZKyFRKyRlcje2hgh4H_QQGN_1Y-pIXZaHobOyq55y_2WaXXCQiyxmcvZvHOLnmTDSslixhadNsc4kmmGCchb07L2RRqk1kJjfEBwyoe_QfylImeZ4dYkYsfkiZiJRLWWzuC-phPz1JRUbvZNCb6Ur9jgAsbPLO6-lCR-t6JJS9MeNKKHGcXlJyVRxzFbnK4t5fu8cpUE67VRTgxXnz7Va_4kpmSwz4jOPWTS4GX9L3WgxQvaD3bmzH8QYVRdLPf3UUL4j_M_u8fK_74z4Go3fBdW4gvLsnMk9_094WvLUmdHxQY0KkN5RCSAZ3F9BH__sH)
(planted as `vr_truncate_on_prepare`, so the link keeps failing after the fix).

## 1. One failure in 20,000

The sweep runs every profile's correct build on 20,000 seeds and fails the workflow on any
violation or unknown verdict. Mixed faults, membership changes, lease reads and transactions all
passed. The VR profile reported:

```
correct build   20000 runs   1 failed (0.0%)   0 unknown
```

Splitting the range locally into chunks of 5,000 found the seed: 9112, a state machine safety
violation. A rate of 1 in 20,000 is why the 200-seed check and the unit tests never saw it.

## 2. Shrink

`faultline shrink --seed 9112 --profile vr` cut the schedule from 30 faults to 8 in 74 runs, every
candidate required to fail with the same class of violation:

```
n2 applied a term-2 entry at index 78, n0 applied a different term-5 entry there
```

Two replicas executed different operations at op 78. In VR that should be impossible: an op is
executed only once it is committed, and a view change must carry every committed op forward.

## 3. Read the story

The lab's "why it broke" view keeps the faults, every primary change and the violation:

| Time | What happened |
|---|---|
| 2,013 ms | partition n0, n1 from n2, n3, n4 |
| 2,783 ms | isolate the primary |
| 3,071 ms | n2 becomes primary of view 2 |
| 3,140 ms | heal |
| 3,416 ms | n2 crashes |
| 3,876 ms | n2 restarts (and must recover) |
| 4,160 ms | n3 becomes primary of view 3 |
| 4,622 ms | n4 becomes primary of view 4 |
| 4,774 ms | n0 becomes primary of view 5 |
| 5,053 ms | n2 and n0 disagree at op 78 |

Four views in under two seconds is a lot of change, so the event log around views 4 and 5 is
where to look. `faultline run --events --scenario` prints it:

```
4669.6 ms  deliver  n4 -> n3: Prepare v4 [81..81] commit 77
4746.3 ms  deliver  n3 -> n0: DoViewChange v5 op 77 normal in v4 commit 77
4750.2 ms  deliver  n4 -> n3: StartView v4 op 80 commit 77
```

n3 heard about view 4 from a Prepare before the StartView reached it. My code handled that case
by cutting n3's log back to its commit number, 77, setting its view to 4, and marking it normal
in view 4, so it could catch up from the new primary. Before it caught up, view 5 began, and n3
told the new primary that its log was "op 77, normal in view 4".

## 4. Why that loses a committed op

A VR view change picks the log of the replica that was most recently normal, and among those the
longest. Here that rule chose n3: its claim of view 4 beat the other replicas' view-3 logs, which
held ops 78 to 80. But op 78 was already committed. n2, the view-2 primary, had collected a
majority of PrepareOks for it and executed it just before crashing, without telling anyone the
commit number had moved. n3's commit number, 77, was not the true commit point. It was only what
n3 had heard.

So two things were wrong together. The cut used a commit number that can lag the real one. And
the replica claimed a view whose log it did not have. The rule "most recently normal wins"
assumes that a replica normal in view v holds view v's whole log. n3 held a prefix of it.

My doc comment had called this shortcut safe.

## 5. The fix

A replica that learns of a view from a Prepare now keeps its old log and its old `last_normal`.
Those are still a truthful answer to any view change that starts before it catches up. It answers
the Prepare with PrepareOk for op 0, which makes the primary resend from op 1, and it adopts the
view (and claims it) only from a Prepare that carries the primary's whole log.

- Seed 9112 passes, and is a regression test
  (`a_replica_that_missed_start_view_does_not_shorten_the_chosen_log`).
- The next sweep: 0 failures in 20,000 VR runs, and in 100,000 across all profiles.
- Availability did not move: over seeds 5,000 to 10,000, 630,688 operations completed against
  633,807 before.
- The old behaviour lives on as the planted bug `vr_truncate_on_prepare`, pinned to seed 9112,
  so the lab's link above still shows the failure.

## What it says about the method

The bug needed a partition, a primary isolation, a crash and restart, and a Prepare that
overtook a StartView, inside two seconds. No unit test I would have written covers that. A sweep
of 20,000 seeds found it once. The shrinker made it readable, and the story view pointed at the
right second. The fix took one function. Finding it took the tool.
