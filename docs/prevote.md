# What PreVote changes, and what it does not

PreVote (Ongaro's thesis, section 9.6) is a small addition to Raft elections. Faultline has it as a
switch, so the same fault schedules and the same model-checker bounds can run with it and without
it. This note covers what it buys, what it does not, and one result that surprised me: it makes a
durability bug harder to find without making it any less of a bug.

## The problem it solves

A node that cannot hear the leader (a partition, a slow link) times out, raises its term and asks
for votes. It cannot win, because it is cut off, so it times out again and raises its term again.
When it rejoins, its term is higher than the leader's. The first message that carries that term
makes the leader step down, and the cluster holds an election it did not need.

With PreVote, a node whose timer fires first asks "would you vote for me at `term + 1`?" without
changing its own term. A voter says yes only if:

- `term + 1` is above its own term,
- it is not the leader and has not heard from a live leader within the minimum election timeout,
- the candidate's log is at least as up to date as its own.

Only a majority of yes answers lets the node raise its term and run a real election. A node cut off
from the majority never gets that majority, so its term stays put and its return disturbs nothing.

## What it changed in Faultline

On the same 20,000 fault schedules, the correct build with PreVote elected 131,135 leaders against
146,077 without it, 10% fewer, and completed 4,978,561 client operations against 4,799,027.

The gain is modest because Faultline's Raft already had leader stickiness: a follower that heard
from a live leader recently ignores vote requests. Stickiness stops most disruptive candidates on
the voter side. What it misses is the rejoining node's higher term arriving at the leader inside a
reply, which forces the leader down anyway. PreVote stops that term from growing in the first
place.

## What it does not change

PreVote is a liveness feature. It does not take part in safety:

- **Pre-votes are not exclusive.** A node can say yes to two pre-vote requests for the same term,
  and nothing is recorded or synced. That is correct, because a pre-vote grants nothing. The
  planted bug `prevote_as_vote` takes office on a pre-vote majority, as if pre-votes were votes.
  The model checker finds two leaders in one term in 8 steps (682 states), and random runs of the
  PreVote profile catch it in 30.3% of seeds.
- **The real vote still has to be durable.** Once a node passes the pre-vote round it runs an
  ordinary election, and that election is only safe if a voter syncs its term and vote before
  answering. PreVote adds a round in front of the election. It does not replace the rule.

## The durability bug, pushed deeper

`vote_not_persisted` grants a vote before syncing it. A voter that votes, loses power and restarts
has forgotten the vote and can vote again in the same term. Without PreVote the model checker finds
two leaders in term 1 in 9 steps (1,688 states at term 1, no proposals, one crash, up to 4
messages in flight).

With PreVote on, at the same bound:

| Messages in flight | Result | States |
|---|---|---|
| 4 | no violation, search complete | 86,001 |
| 5 | election safety, 14 steps | 88,078 |
| 6 | election safety, 13 steps | 158,081 |

At 4 messages the search finishes and finds nothing. That is not a fix. The bug is unchanged; the
path to it needs more messages alive at once. The 13-step trace at 6 messages shows the shape:

1. n0 times out and asks n1 for a pre-vote; n1 says yes.
2. n1 times out too and asks n2 for a pre-vote. The request waits in flight.
3. n0, holding a pre-vote majority (itself and n1), asks n2 for a real vote. n2 grants it, but has
   not synced it.
4. n2 loses power. n0 is now leader of term 1.
5. n2's earlier pre-vote yes reaches n1. n1 now holds a pre-vote majority (itself and n2).
6. n2 restarts from its disk, which has no record of its vote.
7. n1 asks n2 for a real vote in term 1. n2 grants it. n1 is leader of term 1 as well.

Two pre-vote rounds have to overlap, and n2's pre-vote answer to n1 has to still be in flight when
n2 crashes. That is why it takes more messages in flight. (The 5-message trace is one step longer
because it has less room: n2 crashes before its vote to n0 is delivered.)

The honest reading has two halves. PreVote makes this durability bug rarer in practice, because
the overlap it needs is less likely. And a bounded model checker can tell you nothing is wrong when
the bound is the only thing hiding the bug. The complete search at 4 messages is a true statement
about that bound and nothing more. Faultline's model-checker table reports the bound next to every
result for this reason, and the correct-build runs are described as bounded, not as proofs.

## Reproduce

```bash
faultline mc --bug vote_not_persisted --max-term 1 --proposals 0 --crashes 1 --drops 0 --dups 0 --max-msgs 4
faultline mc --bug vote_not_persisted --prevote --max-term 1 --proposals 0 --crashes 1 --drops 0 --dups 0 --max-msgs 4
faultline mc --bug vote_not_persisted --prevote --max-term 1 --proposals 0 --crashes 1 --drops 0 --dups 0 --max-msgs 6
faultline mc --bug prevote_as_vote --prevote --max-term 1 --proposals 0 --crashes 1 --drops 0 --dups 0 --max-msgs 4
```
