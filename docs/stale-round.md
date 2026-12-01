# A stale round, and the reads it confirmed

The first 20,000-seed sweep of the `transfer` profile failed one run of the correct build, seed
19083. The shrinker cut its 33 faults to 6, and none of them was a transfer. This note is what the
run showed, why the bug was there, and why it took two tries to get the model checker to see it.

## How ReadIndex confirms a read

A leader that gets a read records its commit index, then has to prove it is still the leader
before answering. Faultline numbers its heartbeat broadcasts: round 1, round 2, and so on. A
follower echoes the round of the append or heartbeat it is answering, the leader keeps the
highest round each follower has echoed, and a read registered at round r is confirmed once a
majority (counting the leader) has echoed r or later. The counter lives in memory.

## The run

Three nodes, ReadIndex reads, one key. The six faults that matter:

```
0.726 s  duplicate 8% of messages
1.582 s  delay messages 1 to 205 ms
1.850 s  crash n0 (the leader of term 1), unsynced writes torn
1.901 s  restart n0
2.005 s  delay back to 1 to 10 ms
2.634 s  isolate the leader (n0, now leader of term 2)
```

n0 led term 1 for about 1.5 seconds, long enough to reach heartbeat round 48. It crashed,
restarted with its round counter at 0, and by 2.32 s had won term 2. Meanwhile one of its term-1
heartbeats, round 48, had been held up by the delay. It reached n2 after n2 had moved to term 2.
n2 refused it, as it should, and replied with its own term so a stale leader would learn of the
new one. But the reply also echoed round 48.

That reply arrived at n0, which was now the leader of term 2. The reply's term matched n0's
term, so n0 counted it: n2 had acked round 48. From then on, every read n0 registered at round
48 or below had a majority, n0 and n2, before any heartbeat went out.

At 2.634 s n0 was cut off. It kept answering reads, each one confirmed by the round-48 ack. At
2.97 s n1 timed out and won term 3 with n2, and by 3.07 s a client's write had committed there.
At 3.08 s a client read from n0 and got the value from before that write. The linearizability
checker found no order of the history that explains it.

## Why it was wrong

Rounds are only unique within one leader's term. A leader of term T is one incarnation of one
server: after a crash it can only lead a later term. So a round echoed on a reply to a term-T
request means something only to the leader of term T. A reply to a request from an older term
echoes a round from another incarnation's counter, and there is no way for the receiver to tell.

The fix is one field. A follower that refuses an append or snapshot from an older term still
replies with its term, and the round it echoes is 0. Lease reads use the same rounds to time the
lease, so they had the same hole and have the same fix. The golden fingerprints did not change:
in the 40 golden seeds this situation never comes up.

## Why it is rare

The cut-off leader steps down under CheckQuorum within one or two election timeouts. In that
window another server has to time out, win an election, commit a write, and a client has to read
from the old leader. The original behaviour is now planted bug 23, `stale_round_echo`, and the
`leader_restart` profile aims at it: half its leader crashes are bounces, with a delay spike that
holds the last heartbeats in the network and a cut-off of whoever leads 0.5 to 1.5 s later. That
lifts it from about 1 in 20,000 runs to 6 in 20,000.

## What the model checker missed, twice

The model checker had no reads, so it could not see this. Adding them showed a second problem.
My first version gave the checker a read action and a linearizability ghost but left the read
machinery out of each node's canonical encoding: rounds, acked rounds, pending reads. Two states
that differed only in a pending read counted as one, and the search pruned the paths it needed.
It reported the correct build complete and could not find `follower_read_no_wait` at all, even
though a 17-step path, replayed by hand through the checker's own state, broke with at most 3
messages in flight. With the read state encoded (only when reads are on, so every earlier result
stands), it finds that bug in 17 steps.

`stale_round_echo` is still out of its reach. The path needs a leader to lead, crash, restart,
lead again and be cut off while another leader commits: about 28 steps. Thirty million states,
with heartbeats bounded at round 3, reach depth 23. For this bug the sweep is the better tool.

## Replay

`faultline run --profile transfer --seed 19083 --bug stale_round_echo` reproduces the original
failure (fingerprint `4173ed6639f421a1`); without the bug the same seed passes.
