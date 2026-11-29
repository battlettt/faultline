# The joint consensus bug in my own code

Joint consensus (Raft paper, section 6) lets a cluster move from one set of voters to any other
in two steps. The leader first appends `C(old,new)`; while that entry is the latest
configuration, every election and every commit needs a majority of the old set and a majority of
the new set. Once `C(old,new)` commits, the leader appends `C(new)`, and the old servers that are
not in the new set are no longer voters.

My first version passed every unit test I wrote for it, then failed 13.5% of the correct-build
runs in the `joint` profile (41 of the first 300 seeds, 13.7%, when I rebuilt it for this note).
No planted bug was on. This is the story of one of those runs.

## What was wrong

A follower recomputes its configuration when an append changes its log in a way that matters:
it truncates entries, or it appends a configuration entry. The check for "a configuration entry"
was:

```rust
if matches!(e.data, EntryData::Config(_)) {
    config_touched = true;
}
```

I added the `Joint` variant to `EntryData` and taught the leader, the snapshot code and the
restart path about it, but not this line. A follower that received `C(old,new)` stored it and
kept counting votes with its old, plain configuration. The fix is one pattern:

```rust
if matches!(e.data, EntryData::Config(_) | EntryData::Joint(..)) {
```

## The run

Seed 9 of the `joint` profile, shrunk from 41 faults to 6 by the shrinker. Five server slots,
three voters (n0, n1, n2) to start with.

1. Crashes and restarts leave n2 as leader of term 3.
2. At 4.68 s an operator asks for the voter set {n0, n2, n4}. n2 runs both steps of the change,
   and the cluster settles on {n0, n2, n4}.
3. At 5.44 s an operator asks for {n1, n2, n3}. n2 appends `C({n0,n2,n4},{n1,n2,n3})` at index
   116. n0 and n4 store it. With the bug, neither of them notices it is in joint consensus: both
   still believe the voters are {n0, n2, n4}, a plain configuration.
4. Index 116 commits with both majorities (n2 with n0 and n4 for the old set, n2 with n1 for the
   new one). n2 appends `C({n1,n2,n3})` at index 117, n1 and n3 acknowledge it, and it commits
   in the new configuration. From n2's point of view n0 and n4 are no longer voters, so it stops
   sending them anything new.
5. At 5.83 s n4 hears nothing from a leader, times out and campaigns for term 4. Its log ends at
   index 116, the joint entry. It asks n0 and n2.
6. n0 still thinks the voters are {n0, n2, n4} and grants its vote. In n4's view that is two of
   three: a majority. n4 becomes leader of term 4 and appends its own entry at index 117.
7. n2 sees term 4, steps down, and accepts n4's entry at index 117 in place of the one it had
   already committed and applied. n4's entry is applied at the index where n2 applied a different
   one: a State Machine Safety violation.

With the fix, n0 and n4 know they are in joint consensus at step 3. n4 still times out and still
campaigns, because a server removed from the cluster does not know it was removed, but a win now
needs a majority of {n0, n2, n4} and a majority of {n1, n2, n3}. n1, n2 and n3 have seen the
newer configuration and a longer log, so they refuse, and the election fails as it should. The
same six faults pass on the fixed build.

## What this taught me

- **Tests written from the design did not find it.** The unit tests drove a change through the
  leader and checked that the old majority was needed. They checked the leader's view; the bug was
  in what a follower believes about itself.
- **The nemesis found it in the first sweep.** 13.5% is not rare. The `joint` profile swaps up to
  two voters at a time while crashing and partitioning, which is exactly the case where removed
  servers outlive their membership.
- **A removed server is the dangerous one.** It does not learn that it was removed, so it keeps
  campaigning. Joint consensus is safe only if that server can never win, and it can never win
  only if it knows it was in a joint configuration when it last heard from the leader.

## Reproduce

The bug is fixed, so the old behaviour needs the one-line change above reverted. Then:

```bash
faultline sweep --seeds 0..300 --profile joint
faultline shrink --seed 9 --profile joint
```
