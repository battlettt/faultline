# Four ways to get time wrong

Raft is safe without clocks. Elections, commits and ReadIndex reads only count messages. Clocks
come back in for speed: a lease lets a leader answer reads without a round of messages, and a
session lifetime bounds the memory that exactly-once writes need. Faultline plants four bugs
where time decides correctness, and each needs a different fault to show.

| Bug | What time is used for | The mistake | The fault that shows it |
|---|---|---|---|
| `lease_from_ack` | how long a leader may serve reads alone | lease timed from the ack, as long as the longest election timeout, no drift margin | clock drift |
| `transfer_keeps_lease` | the same | lease kept after handing leadership over | a transfer, then the old leader cut off |
| `lease_wall_clock` | the same | lease timed on the wall clock | a step of the wall clock |
| `session_expiry_local_clock` | when a client session is gone | each server judges expiry by its own clock | a server that applies late |

## Leases rest on the other servers' clocks

A leader with a lease answers a read from its own state. That is only correct if no other leader
can exist yet. The others will not vote for a new leader until their election timeout has passed
since they last heard from this one, so the leader may count on that timeout, measured from when it
*sent* the heartbeat they answered. Faultline subtracts a margin for the declared drift bound
(1,000 ppm by default). Two things can break that arithmetic.

**Rate.** Drift makes one clock run fast or slow. A leader whose clock runs slow thinks less time
has passed than the others do. Inside the bound the margin covers it. `lease_from_ack` times the
lease from the ack, makes it as long as the longest election timeout and drops the margin, and it
is caught in 3,548 of 20,000 runs. Scenarios that drift past the bound are marked outside the fault
model: no lease survives that.

**Steps.** An NTP correction moves the wall clock at once, by any amount, in either direction.
No drift bound covers a step. The fix is to time the lease on the monotonic clock, which only
runs and never jumps. The `clock_steps` profile steps wall clocks by 100 ms to 2 s, mostly the
leader's and mostly back. `lease_wall_clock` reads the wall clock and is caught in 382 of
20,000 runs; seed 21 shrinks to three faults: cut off the leader, step the new leader's clock
back 1.3 s, cut it off too. The correct lease does not notice the steps at all.

**Votes that skip the wait.** A transfer asks the target to campaign at once, and its voters
grant the vote without waiting out their timeout, because the old leader asked for it. The
lease's assumption is gone the moment `TimeoutNow` is sent, so the old leader must stop serving
lease reads then. `transfer_keeps_lease` was Faultline's own first version of transfer.

## Session expiry must be decided by the log

Every server keeps, per client, the last answer it gave, so a retried write is not applied
twice. Without a lifetime that cache grows forever. With one, a server must decide when a session
is gone, and every server must decide the same at the same point in the log: if one server
drops a session that another keeps, the next command from that client is applied on one and
refused on the other, and the replicas hold different data.

So the decision cannot read any server's clock. The leader stamps each command with its clock when
it logs it, and the state machine treats the newest stamp it has applied as the time. A new
leader's clock may be behind the old one's; the state machine never moves its time back. Clocks
can drift and step and the replicas still agree, because they all read the same stamps.

`session_expiry_local_clock` reads the applying server's own clock. A follower that was cut off
and catches up later applies the same commands a second or more after the leader did, so it
expires sessions the leader kept. A hand-driven test shows it: the leader ends with `a b c`, the
late follower with `a b`. In the random runs it is caught in four runs of five with a 400 ms lifetime
(16,215 of 20,000 runs on Actions), and seed 0 shrinks to one fault, an isolation of the leader.

## What the model checker cannot see

The model checker has no clocks: a timeout is a choice it may take at any moment, which covers
every timing but leaves nothing to measure a lease or a lifetime with. All four bugs are the
random search's. Their catch rates are in the README's results table, from the sweep on GitHub
Actions.
