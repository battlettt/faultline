// Build web/gallery.json: one shrunk failure per planted bug, each with its share link payload and
// the fingerprint the lab checks on load. Run after rebuilding web/faultline.wasm.
import { writeFile } from 'node:fs/promises';
import { encode } from '../web/share.js';
import { core } from './wasm-node.mjs';

const call = await core();
const finds = [
  ['stale_leader_read', 5, 'A deposed leader answers a read',
    'A partition cuts the leader off. The majority side elects a new leader and takes a write; the old leader, still sure of itself, serves the old value.'],
  ['no_dedup', 0, 'A retried append lands twice',
    'A reply is lost, the client retries, and the state machine applies the same append again.'],
  ['ack_before_fsync', 4, 'A committed write vanishes after a power loss',
    'A follower acknowledges entries it has not synced. A power loss erases them after the leader counted them, and a new leader overwrites a committed entry.'],
  ['lease_from_ack', 2, 'Two leaders both serve lease reads',
    'A drifting clock stretches a lease past the point where a new leader is elected, so both answer reads.'],
  ['vote_not_persisted', 4116, 'Two leaders in one term',
    'A node votes, loses power before the vote reaches disk, and votes again in the same term for someone else.'],
  ['stale_snapshot', 536, 'A snapshot rolls a follower backwards',
    'A delayed, older snapshot arrives after the follower committed more, and it installs it anyway.'],
  ['eager_config', 567, 'Overlapping membership changes split the majority',
    'A new leader starts a membership change before committing in its own term, with another still in flight.'],
  ['commit_prior_term', 2179, 'Figure 8 of the Raft paper, found by search',
    'A leader commits an entry from an earlier term by counting copies. A later leader that never saw it overwrites it.'],
  ['txn_read_at_receipt', 0, 'Read skew from reads answered on arrival',
    'The leader answers a transaction\'s reads when it arrives and logs only its appends. Another transaction slips in between.'],
  ['txn_split_apply', 3, 'A transaction seen half done',
    'Each append is logged as its own entry and the rest wait for the next request, so a reader sees one append without the other.'],
  ['txn_follower_read', 0, 'A stale read with no faults at all',
    'A follower answers a read-only transaction from its own state, a heartbeat behind. A transaction that already returned is missing.'],
  ['prevote_as_vote', 2, 'Two leaders from one round of pre-votes',
    'Two nodes each win a pre-vote round for the same term and take office without a real vote. Nothing stopped a voter from saying yes to both.'],
  ['vr_truncate_on_prepare', 9112, 'The bug the sweep found in Faultline\'s own VR',
    'A replica misses a view change, cuts its log to what it knows is committed and calls itself current. The next view change trusts that short log and drops an op another replica already applied.'],
  ['joint_single_majority', 62, 'Two configurations that never overlapped',
    'During a change of several servers at once, the leader counts only the new majority. The old servers never saw the change and elect a leader of their own.'],
  ['vr_skip_recovery', 0, 'VR: a forgetful replica decides a view change',
    'A replica restarts with an empty log and rejoins without recovery. The next view change picks a log that is missing committed ops.'],
  ['commit_needs_all', 2, 'Safe, and stuck for good',
    'The leader waits for every voter before it commits. The faults end with one server still down, and from then on no write ever completes. Every safety check passes; only the liveness check fails.'],
  ['vr_view_change_needs_all', 1, 'VR: a view change that waits for everyone',
    'The new primary waits to hear from every replica before it takes over. One replica stays down after the faults end, so the view change never finishes and nothing is served again.'],
  ['fixed_election_timeout', 3, 'Elections that tie forever',
    'Every server waits the same election timeout, so candidates time out together, split the vote and try again together. After the faults end no leader is ever elected, and nothing is served.'],
  ['paxos_forget_promise', 2898, 'Paxos: an acceptor forgets its promise',
    'An acceptor promises a new ballot, restarts, and comes back with only what it accepted. It takes a value from the older ballot it had promised to ignore, and two values are chosen for one slot.'],
  ['paxos_stale_learn', 0, 'Paxos: a follower trusts a value nobody chose',
    'A follower holds an older ballot\'s value in a slot. The leader says the slot is chosen before its own value arrives, and the follower applies the wrong one.'],
];
const out = [];
for (const [bug, seed, title, story] of finds) {
  const sc = call('random', { seed, bug });
  const r = call('shrink', { scenario: sc, max_runs: 400 });
  const min = r.minimal;
  const j = call('judge', min);
  if (j.verdict !== 'fail') throw new Error(`${bug}: shrunk scenario does not fail`);
  out.push({
    bug, seed, title, story,
    kind: j.violation.kind,
    faults: min.faults.length,
    faults_before: sc.faults.length,
    fingerprint: j.fingerprint,
    s: await encode(min),
  });
  console.log(`${bug}: ${sc.faults.length} to ${min.faults.length} faults, ${j.violation.kind}`);
}
await writeFile(new URL('../web/gallery.json', import.meta.url), JSON.stringify(out, null, 1) + '\n');
