// Faultline lab. The Rust core runs in a worker; this file draws what it reports.

const $ = (s) => document.querySelector(s);
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const fmtInt = (n) => Number(n).toLocaleString('en-US');
const fmtS = (us) => (us / 1e6).toFixed(3) + ' s';
const fmtMs = (us) => (us / 1000).toFixed(1) + ' ms';
const reduceMotion = matchMedia('(prefers-reduced-motion: reduce)').matches;

// ---------------------------------------------------------------- worker RPC

import { encode, decode } from './share.js?v=5';

const worker = new Worker(new URL('./worker.js?v=52', import.meta.url), { type: 'module' });
let rpcId = 0;
const waiting = new Map();
worker.onmessage = (e) => {
  const { id, ok, value, error, progress } = e.data;
  const w = waiting.get(id);
  if (!w) return;
  if (progress) { w.onProgress && w.onProgress(progress); return; }
  waiting.delete(id);
  ok ? w.resolve(value) : w.reject(new Error(error));
};
function rpc(cmd, body, onProgress) {
  const id = ++rpcId;
  return new Promise((resolve, reject) => {
    waiting.set(id, { resolve, reject, onProgress });
    worker.postMessage({ id, cmd, body });
  });
}

// ---------------------------------------------------------------- static knowledge

const BUGS = {
  vote_not_persisted: 'Grants a vote before the vote reaches disk. After a power loss the node forgets it voted and can vote again in the same term, so one term can elect two leaders.',
  ack_before_fsync: 'A follower acknowledges entries before syncing them. A power loss then erases entries the leader already counted toward a majority, and a committed write can vanish.',
  commit_prior_term: 'Commits an entry from an earlier term by counting replicas, and skips the election no-op. This is Figure 8 of the Raft paper: a committed entry gets overwritten.',
  stale_leader_read: 'The leader answers reads from its own state without first confirming it is still the leader. A deposed leader on the wrong side of a partition serves old values.',
  lease_from_ack: 'Lease reads timed from the heartbeat ack for a full election timeout, with no clock-drift margin and CheckQuorum off. A fast clock lets an old and a new leader overlap.',
  stale_snapshot: 'A follower installs a snapshot older than what it already committed, rolling its state machine backwards.',
  no_dedup: 'The state machine applies retried commands again. When a reply is lost and the client retries, an append lands twice.',
  eager_config: 'Proposes a membership change before an entry of its own term commits, and allows several changes in flight. Old and new majorities stop overlapping.',
  txn_read_at_receipt: 'Transactions: the leader answers a transaction\'s reads the moment it arrives and logs only the appends, so reads and writes happen at different points. Read skew and lost updates follow.',
  txn_split_apply: 'Transactions: the leader logs each append as its own entry and sends the rest later, so other transactions see one half done.',
  txn_follower_read: 'Transactions: any node answers a read-only transaction from its own applied state. The answer is a real committed state, so it is serializable, but it can miss a transaction that already returned to its client.',
  prevote_as_vote: 'PreVote taken as the vote: a node that wins a pre-vote round becomes leader at once. Pre-votes are not exclusive, so two nodes can win the same term.',
  vr_truncate_on_prepare: 'Viewstamped Replication: Faultline\'s own bug, as first written. A replica that missed a view change cuts its log to its commit number and calls itself current. The next view change can then prefer that short log. The sweep found it once in 20,000 runs.',
  joint_single_majority: 'Joint consensus counted with one majority: while a change from C(old) to C(new) is in progress, the leader counts only the new majority. When the two sets share too little, a majority of the new set can commit what the old set never saw.',
  commit_needs_all: 'A liveness bug: the leader commits only what every voter holds, not a majority. Nothing it commits is ever wrong, so no safety check fires. But once one server stays down, nothing commits again and every write hangs. Only the liveness check, which heals the faults and then demands progress, sees it.',
  vr_view_change_needs_all: 'A VR liveness bug: a new primary waits for a DoViewChange from every replica instead of a majority. Nothing it decides is wrong, but a view change that starts with one replica down never finishes, and the cluster stops serving.',
  fixed_election_timeout: 'A liveness bug in the timing: every server waits the same election timeout instead of a random one. When a leader is lost, the candidates time out together, split the vote and try again together. The cluster usually gets lucky; in about one run in six it does not recover in time.',
  transfer_forces_vote: 'Leadership transfer: a voter grants a vote marked as a transfer without checking the candidate\'s log, trusting that the old leader only hands over to a caught-up server. But the old leader keeps committing while its TimeoutNow is in flight, so the target can win with a log that lacks a committed write and overwrite it. The model checker finds it in 18 steps.',
  transfer_keeps_lease: 'Faultline\'s own first version of leadership transfer: a leader keeps answering reads from its lease after sending TimeoutNow. A lease is safe only because voters ignore candidates while they hear from the leader, and transfer votes skip exactly that. The target takes office and commits a write while the old leader, cut off, still serves the old value. Random runs missed it; a nemesis that cuts off the old leader right after the handover catches it about once in 75 runs. The model checker has no clocks, so leases are out of its reach.',
  follower_read_no_wait: 'Follower reads (ReadIndex served by a follower): the follower asks the leader for its commit index, which the leader confirms with a quorum round, and must then wait until it has applied up to that index before answering. With this bug it answers at once from whatever it has applied, so a read that starts after a write finished can miss it. About one random run in twenty with reads spread across all servers catches it. The model checker, with reads sent to any node and heartbeats bounded at three rounds, finds it in 17 steps.',
  stale_round_echo: 'Faultline\'s own ReadIndex before v14, found by the 20,000-seed sweep. Leaders number their heartbeat rounds and confirm a read once a majority echoes a round sent after it. The counter lives in memory, so a leader that crashed and wins the next term counts from zero again. A follower that refused one of its delayed old-term heartbeats still echoed that round, and the leader took it as confirmation of every round up to it: cut off, it kept answering reads with an old value. One correct-build run in 20,000 hit it; a nemesis that bounces the leader while its heartbeats are held up in the network, then cuts off whoever leads, catches it 6 times in 20,000. The model checker does not reach it: the path is about 28 steps long. It is rare by nature: the cut-off leader steps down within an election timeout, and in that window another leader must win, commit a write, and a client must still read from the old one.',
  learner_counts: 'Learners (dissertation section 4.2.1): a new server first catches up without a vote, and joins only once it has caught up within an election timeout. With this bug the leader counts the learner\'s copy toward a majority sized by the voters alone, so with the other voters cut off, the leader and a server that is not yet a member commit a write that a later leader then overwrites. About 6 random runs in 1,000 with membership changes catch it, and the model checker finds it in 21 steps.',
  corrupt_truncates: 'Storage faults (Alagappan et al., FAST 2018): a power loss also damages one synced log entry, which fails its checksum when the server restarts. Dropping it and everything after it is fine; carrying on as a normal voter is not, because the server may have acknowledged those entries and helped commit them. With this bug it votes at once, and with the leader gone it helps elect a server that never had a committed write. The correct server takes no part in elections until it holds an entry from a later term, which only a leader elected without it can send. About one random run in seven with damaged entries catches it, and the model checker finds it in 15 steps.',
  session_expiry_local_clock: 'Client sessions with a lifetime (dissertation section 6.3): a session that has sent nothing for 400 ms expires, and a command from it is refused, so the client opens a new session and the op stays unknown. Which sessions are gone must be judged by the leader\'s timestamps in the log, so every server decides the same. With this bug each server reads its own clock when it applies: a leader cut off for a moment, or any server catching up late, expires a session the others kept, refuses that client\'s next write, and its copy of the data diverges. Isolating the leader once is enough; nearly every random run with expiring sessions catches it.',
  lease_wall_clock: 'Lease reads timed on the wall clock instead of the monotonic one. The wall clock can be stepped (an NTP correction): stepped back by a second, a leader believes its lease a second longer than it holds. The others time their elections on their own clocks, so they elect a new leader and commit a write while the old one, cut off, still answers reads from its lease. The correct lease is measured on the monotonic clock, which a step does not move, so the same faults do nothing to it. About one random run in fifty with clock steps catches it.',
  snapshot_chunks_mixed: 'A leader sends a large snapshot in parts, one at a time. The follower collects them by part number alone, without checking which snapshot each part belongs to. When the leader takes a newer snapshot while an older one is still on its way, the follower can put the first part of the old snapshot together with the last parts of the new one and install a state no server ever had. Raft\'s paper puts it in one line: a snapshot restarts on part 0. The fix is to tag every part with the snapshot\'s index and start over when it changes. Every snapshot at one index must hold the same state, and the simulator checks that. About one random run in thirty with snapshots in parts catches it.',
  no_check_quorum: 'A leader that never checks whether a majority still answers it. Cut off in both directions it is deposed anyway: the others stop hearing it and elect someone else. But a leader that only stops hearing (its inbound links fail, its outbound ones work) keeps sending heartbeats, so the others never time out, and nothing commits while a healthy majority waits. CheckQuorum is the fix: a leader that has heard from no majority for an election timeout steps down. The liveness_one_way profile leaves the leader deaf after the faults end, and every run with this bug stalls.',
  removed_never_campaigns: 'A liveness bug in membership changes, and the old behaviour of Faultline\'s own Raft: a server that its newest configuration removes never campaigns, even before that configuration commits. If the leader removes itself and is deposed before C(new) spreads, its longer log keeps its vote from the others, and with one more server down nobody can win. Plain random schedules never caught it in 40,000 runs; a nemesis that removes the leader and then cuts it off catches it about 3 times in 10,000; the model checker\'s progress probe finds it in 13 steps.',
  paxos_forget_promise: 'Multi-Paxos: an acceptor keeps its promise in memory and writes only the values it accepts to disk. After a restart its promise falls back to the highest ballot it accepted something in, so it accepts a value from a ballot it had promised to ignore. The new leader counted that promise and never sees the value, and two different values are chosen for one slot. The classic reason Paxos says an acceptor must persist its promise. Random runs caught it 9 times in 20,000; the model checker finds it in 11 steps.',
  paxos_first_value: 'Multi-Paxos: a new leader, choosing what to propose for a slot, takes the value from the first promise that has one instead of the value accepted in the highest ballot. If an older ballot\'s value sits at a lower-numbered acceptor, it replaces a value that was already chosen.',
  paxos_stale_learn: 'Multi-Paxos: a follower told that slots up to c are chosen applies whatever it holds there. But a follower can hold, in a slot below c, a value from an older ballot that was never chosen and that the leader has since replaced. Without log matching, a follower may only trust a slot it accepted in the leader\'s own ballot (or later). The leader sends the replacement first, but a later message can overtake it.',
  paxos_promise_offset: 'Multi-Paxos: an acceptor that has compacted old slots sends its snapshot with its promise, and its remaining slots start after that snapshot. This new leader ignores the snapshot and reads those slots as if they started where it asked, so chosen values land in the wrong slots.',
  paxos_transfer_skips_phase1: 'Multi-Paxos leadership transfer: the server taking over already holds everything its old leader had, so it skips phase 1. But nobody has promised to ignore the old leader, so two different values can be chosen in one slot.',
  vr_dvc_log_len: 'Viewstamped Replication with snapshots: in a view change the new primary keeps the longest log it was sent, but measures it by the entries still in memory. A replica that has folded its old entries into a snapshot looks short, so a replica that is really behind wins, and committed operations are lost. The fix is to count the entries inside the snapshot too. About one random run in eight catches it.',
  paxos_config_skips_phase1: 'Multi-Paxos with membership changes: the servers that decide each slot can be swapped for others. A leader must first ask the new group what it already accepted. With this bug the leader trusts the old group to speak for the new one, so it can overwrite a value the new group had already decided.',
  paxos_damaged_promises: 'Multi-Paxos after a disk fault: a server loses saved entries and must not vote for a new leader until it has them back. With this bug it votes at once. Its empty log says nothing was accepted, so the new leader can replace a value that was already decided.',
  vr_epoch_before_commit: 'VR changing its members: the old group must commit the change before the new group starts. With this bug a server starts the new group as soon as the change is in its log. A view change in the old group can still drop the change, and then two groups take writes for the same slots.',
  vr_skip_recovery: 'Viewstamped Replication: a replica that restarted, and so forgot its log, rejoins at its old view without running recovery. A view change can then pick a log missing committed ops.',
};
// One seed per bug that the nemesis is known to catch; pinned by a regression test in the repo.
const PRESETS = [
  ['stale_leader_read', 5], ['no_dedup', 0], ['ack_before_fsync', 4], ['lease_from_ack', 2],
  ['eager_config', 567], ['stale_snapshot', 536], ['vote_not_persisted', 4116], ['commit_prior_term', 2179],
  ['txn_read_at_receipt', 0], ['txn_split_apply', 3], ['txn_follower_read', 0], ['vr_skip_recovery', 0], ['prevote_as_vote', 2], ['vr_truncate_on_prepare', 9112], ['joint_single_majority', 62], ['commit_needs_all', 2], ['vr_view_change_needs_all', 1], ['fixed_election_timeout', 3], ['removed_never_campaigns', 3], ['transfer_forces_vote', 31], ['transfer_keeps_lease', 61], ['follower_read_no_wait', 0], ['stale_round_echo', 1220], ['learner_counts', 122], ['corrupt_truncates', 6], ['session_expiry_local_clock', 0], ['lease_wall_clock', 21], ['snapshot_chunks_mixed', 1], ['no_check_quorum', 0], ['paxos_forget_promise', 2898], ['paxos_first_value', 1], ['paxos_stale_learn', 0], ['paxos_promise_offset', 7], ['paxos_transfer_skips_phase1', 2], ['vr_dvc_log_len', 2], ['paxos_config_skips_phase1', 3], ['paxos_damaged_promises', 1], ['vr_epoch_before_commit', 7],
];
const KIND_LABEL = { g0: 'G0', g1a: 'G1a', g1b: 'G1b', g1c: 'G1c', g_single: 'G-single', g2: 'G2', incompatible_order: 'incompatible order', lost_update: 'lost update', g0_realtime: 'G0-realtime', g1c_realtime: 'G1c-realtime', g_single_realtime: 'G-single-realtime', g2_realtime: 'G2-realtime' };
const KIND_NAMES = { isolation: 'Isolation', strict_serializability: 'Strict serializability', linearizability: 'Linearizability', election_safety: 'Election safety', state_machine_safety: 'State machine safety', leader_completeness: 'Leader completeness', liveness: 'Liveness' };
// Must match SETTLE_GRACE_US and client::DEADLINE_US in the simulator.
const SETTLE_GRACE_US = 3_000_000, CLIENT_DEADLINE_US = 1_500_000;
const DISK = { clean: 'process only', lose_unsynced: 'power loss', torn_unsynced: 'torn write', corrupt: 'damaged entry', wipe: 'disk wiped' };
const ROLE = ['follower', 'candidate', 'leader'];

// ---------------------------------------------------------------- state

const S = {
  scenario: null, report: null, rec: null,
  steps: [], msgs: [], views: [], ops: [],
  idx: -1, t: 0, playing: false, speed: 0.05,
  sel: null, key: null, zoomUs: 400_000,
  failT: null, lin: null, order: new Map(),
  busy: false,
};

// ---------------------------------------------------------------- helpers

function nodeName(i) { return 'n' + i; }
function groupsText(groups, n) {
  const listed = new Set(groups.flat());
  const rest = [...Array(n).keys()].filter((i) => !listed.has(i));
  const parts = groups.map((g) => g.map(nodeName).join(','));
  if (rest.length) parts.push(rest.map(nodeName).join(','));
  return parts.join(' | ');
}
function stepText(us) {
  return (us < 0 ? 'back ' : 'forward ') + Math.floor(Math.abs(us) / 1000) + ' ms';
}
function describeFault(f, n) {
  switch (f.kind) {
    case 'partition': return 'partition ' + groupsText(f.groups, n);
    case 'isolate': return 'isolate ' + nodeName(f.node);
    case 'bridge': return 'bridge ' + nodeName(f.node) + ' over ' + groupsText(f.groups, n);
    case 'heal': return 'heal network';
    case 'crash': return 'crash ' + nodeName(f.node) + ', ' + DISK[f.disk];
    case 'restart': return 'restart ' + nodeName(f.node);
    case 'drop': return 'lose ' + (f.ppm / 1e4).toFixed(0) + '% of messages';
    case 'duplicate': return 'duplicate ' + (f.ppm / 1e4).toFixed(0) + '%';
    case 'delay': return 'delay ' + (f.min_us / 1000).toFixed(0) + ' to ' + (f.max_us / 1000).toFixed(0) + ' ms';
    case 'drift': return 'clock ' + nodeName(f.node) + ' ' + (f.ppm > 0 ? '+' : '') + fmtInt(f.ppm) + ' ppm';
    case 'add_server': return 'add ' + nodeName(f.node) + ' to config';
    case 'remove_server': return 'remove ' + nodeName(f.node) + ' from config';
    case 'reconfigure': return 'reconfigure to {' + f.members.map(nodeName).join(', ') + '}';
    case 'partition_on_lead': return 'when ' + nodeName(f.node) + ' next leads, partition ' + groupsText(f.groups, n);
    case 'isolate_leader': return 'isolate the leader';
    case 'remove_leader': return 'the leader proposes a config without itself';
    case 'transfer_leader': return 'the leader hands over to another voter';
    case 'isolate_handed_over': return 'isolate the leader that handed over';
    case 'crash_leader': return 'crash the leader, ' + DISK[f.disk];
    case 'restart_all': return 'restart every node';
    case 'settle': return f.down.length ? 'faults end; ' + f.down.map(nodeName).join(', ') + ' stays down' : 'faults end, everything heals';
    case 'clock_step': return 'step ' + nodeName(f.node) + '\'s wall clock ' + stepText(f.us);
    case 'clock_step_leader': return 'step the leader\'s wall clock ' + stepText(f.us);
    case 'deafen': return nodeName(f.node) + ' stops hearing (still sends)';
    case 'mute': return nodeName(f.node) + ' stops being heard (still hears)';
    case 'deafen_leader': return 'the leader stops hearing (still sends)';
    case 'mute_leader': return 'the leader stops being heard (still hears)';
    case 'stall': return 'stall ' + nodeName(f.node) + ' +' + (f.extra_us / 1000).toFixed(0) + ' ms until ' + (f.until_us / 1e6).toFixed(2) + ' s';
    default: return f.kind;
  }
}
function mopText(m, r) {
  if (m.f === 'append') return `a ${m.key} ${m.value}`;
  const l = m.f === 'fixed' ? m.list : r;
  return `r ${m.key}${l === undefined ? '' : ' ' + listText(l)}`;
}
function listText(l) {
  return l.length > 4 ? `[${l.length - 4} earlier, ${l.slice(-4).join(' ')}]` : `[${l.join(' ')}]`;
}
function txnText(t, withResults) {
  let ri = 0;
  return t.mops.map((m) => {
    const r = m.f !== 'append' && withResults && t.results ? t.results[ri++] : undefined;
    return mopText(m, r);
  }).join(', ');
}
function opText(op) {
  if (op.kind === 'txn') return { verb: 'T' + op.id, v: txnText(op.txn, false) };
  const v = op.kind === 'get' ? (op.output === undefined ? '?' : op.output === null ? 'nil' : op.output) : op.value;
  const verb = op.kind === 'get' ? 'get' : op.kind === 'put' ? 'put' : 'append';
  return { verb, v };
}
function opLong(op) {
  if (op.kind === 'txn') return `c${op.client} T${op.id} [${txnText(op.txn, true)}]${op.ret == null ? ', outcome unknown' : ''}`;
  const { verb, v } = opText(op);
  if (op.kind === 'get') return `c${op.client} get ${op.key} returned ${op.output === undefined ? '(no reply)' : op.output === null ? 'nil' : '"' + v + '"'}`;
  return `c${op.client} ${verb} ${op.key} ${op.kind === 'put' ? '=' : '+='} "${v}"`;
}
function css(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }
function findIdx(t) {
  const st = S.steps;
  let lo = 0, hi = st.length - 1, ans = -1;
  while (lo <= hi) {
    const m = (lo + hi) >> 1;
    if (st[m].t <= t) { ans = m; lo = m + 1; } else hi = m - 1;
  }
  return ans;
}
const viewAt = (idx) => S.views[idx + 1];
const horizon = () => (S.report ? Math.max(S.report.end_us, 1) : S.scenario ? S.scenario.horizon_us : 1);

// Network state at time t, derived from the fault schedule with the simulator's own rules.
function netAt(t) {
  const n = S.scenario.nodes;
  const group = new Array(n).fill(0);
  let bridge = null;
  const drift = new Array(n).fill(0);
  let drop = 0, dup = 0, handedOver = null;
  const deaf = new Array(n).fill(false), mute = new Array(n).fill(false);
  let aimed = null; // a cut waiting for a server to lead: { at, groups }
  const heal = () => { aimed = null; bridge = null; group.fill(0); deaf.fill(false); mute.fill(false); };
  const partition = (groups) => {
    aimed = null; bridge = null; group.fill(0);
    groups.forEach((g, gi) => g.forEach((x) => { if (x < n) group[x] = gi + 1; }));
  };
  for (const f of S.scenario.faults) {
    if (f.at_us > t) break;
    if (aimed && aimed.at < f.at_us) partition(aimed.groups);
    switch (f.kind) {
      case 'partition': partition(f.groups); break;
      case 'bridge': partition(f.groups); if (f.node < n) bridge = f.node; break;
      case 'isolate': if (f.node < n) group[f.node] = 1000 + f.node; break;
      case 'isolate_leader': {
        const l = leaderBefore(f.at_us);
        if (l != null) group[l] = 1000 + l;
        break;
      }
      case 'transfer_leader': handedOver = leaderBefore(f.at_us); break;
      case 'isolate_handed_over': if (handedOver != null) group[handedOver] = 1000 + handedOver; break;
      case 'partition_on_lead': {
        const at = nextLead(f.node, f.at_us);
        aimed = at == null ? null : { at, groups: f.groups };
        break;
      }
      case 'heal': heal(); break;
      case 'settle': heal(); drift.fill(0); drop = 0; dup = 0; break;
      case 'deafen': if (f.node < n) deaf[f.node] = true; break;
      case 'mute': if (f.node < n) mute[f.node] = true; break;
      case 'deafen_leader': { const l = leaderBefore(f.at_us); if (l != null) deaf[l] = true; break; }
      case 'mute_leader': { const l = leaderBefore(f.at_us); if (l != null) mute[l] = true; break; }
      case 'drift': if (f.node < n) drift[f.node] = f.ppm; break;
      case 'drop': drop = f.ppm; break;
      case 'duplicate': dup = f.ppm; break;
    }
  }
  if (aimed && aimed.at <= t) partition(aimed.groups);
  const cut = (a, b) => group[a] !== group[b] && bridge !== a && bridge !== b;
  // One way only: a to b lost, b to a still arrives (or the other way round).
  const oneWay = (a, b) => !cut(a, b) && (mute[a] || deaf[b] || mute[b] || deaf[a]);
  return { cut, oneWay, drift, drop, dup };
}
// When node k next becomes leader in a higher term than it had at time t.
function nextLead(k, t) {
  const i = findIdx(t), v = viewAt(i)[k];
  if (!v || !v[0]) return null;
  for (let j = i + 1; j < S.steps.length; j++) {
    for (const [m, nv] of S.steps[j].nodes || []) {
      if (m === k && nv[0] && nv[1] === 2 && nv[2] > v[2]) return S.steps[j].t;
    }
  }
  return null;
}
function leaderBefore(t) {
  let i = findIdx(t);
  while (i >= 0 && S.steps[i].t === t && S.steps[i].kind === 'fault') i--;
  const v = viewAt(i);
  let best = null;
  v.forEach((nv, k) => {
    if (nv[0] && nv[1] === 2 && (best === null || nv[2] > v[best][2])) best = k;
  });
  return best;
}

// ---------------------------------------------------------------- loading a run

// The core sends recordings packed column by column (see Recording in sim/record.rs): names
// interned, times as deltas, no message text. Rebuild the rows the views read.
function unpackRecording(r) {
  const P = r.steps, M = r.msgs;
  const steps = new Array(P.t.length);
  let t = 0, e = 0;
  for (let i = 0; i < steps.length; i++) {
    t += P.t[i]; e += P.e[i];
    const st = { t, e, kind: P.kinds[P.kind[i]], text: P.text[i] };
    if (P.msg[i] >= 0) st.msg = P.msg[i];
    if (P.op[i] >= 0) st.op = P.op[i];
    steps[i] = st;
  }
  for (const [i, n, v] of P.nodes) (steps[i].nodes ||= []).push([n, v]);
  const msgs = new Array(M.from.length);
  let sent = 0;
  for (let i = 0; i < msgs.length; i++) {
    sent += M.sent[i];
    msgs[i] = { from: M.from[i], to: M.to[i], sent, at: sent + M.delay[i], kind: M.kinds[M.kind[i]], fate: M.fates[M.fate[i]], dup: false, text: M.kinds[M.kind[i]] };
  }
  for (const i of M.dup) msgs[i].dup = true;
  // A message's text is the step that delivered, lost or sent it.
  for (const st of steps) if (st.msg != null) msgs[st.msg].text = st.text;
  return { initial: r.initial, steps, msgs };
}

async function runScenario(sc, { keepT = false } = {}) {
  setBusy(true, 'Running', 'simulating and checking');
  const t0 = performance.now();
  let out;
  try {
    out = await rpc('run', sc);
  } catch (err) {
    setBusy(false);
    showError(err);
    return;
  }
  const ms = performance.now() - t0;
  S.scenario = out.scenario;
  S.report = out.report;
  S.rec = unpackRecording(out.recording);
  S.steps = S.rec.steps;
  S.msgs = S.rec.msgs;
  // List-append runs: one history row per transaction, all under one tab.
  S.txn = !!(S.report.history.txns && S.report.history.txns.length);
  S.ops = S.txn
    ? S.report.history.txns.map((t) => ({ id: t.id, client: t.client, key: 'transactions', kind: 'txn', call: t.call, ret: t.ret, txn: t }))
    : S.report.history.ops;
  S.elle = S.report.elle && S.report.elle.anomalies.length ? S.report.elle.anomalies[0] : null;
  S.cyc = new Set();
  if (S.elle) {
    if (S.elle.cycle && S.elle.cycle.length) S.elle.cycle.forEach(([t]) => S.cyc.add(t));
    else for (const m of S.elle.detail.matchAll(/T(\d+)/g)) S.cyc.add(+m[1]);
  }
  // Node views after every step.
  const views = [S.rec.initial.map((v) => v.slice())];
  for (const st of S.steps) {
    const prev = views[views.length - 1];
    if (st.nodes) {
      const next = prev.slice();
      for (const [k, v] of st.nodes) next[k] = v;
      views.push(next);
    } else views.push(prev);
  }
  S.views = views;
  // Checker result.
  S.lin = S.report.lin && S.report.lin.result === 'violation' ? S.report.lin : null;
  S.order = new Map();
  if (S.lin) S.lin.partial.forEach(([id], i) => S.order.set(id, i + 1));
  const v = S.report.violation;
  S.failT = null;
  if (v) {
    if (v.kind === 'linearizability' && S.lin) {
      const op = S.ops[S.lin.stuck];
      S.failT = op ? (op.ret != null ? op.ret : op.call) : v.at_us;
    } else if ((v.kind === 'isolation' || v.kind === 'strict_serializability') && S.cyc.size) {
      S.failT = Math.max(...[...S.cyc].map((t) => S.ops[t].ret ?? S.ops[t].call));
    } else S.failT = v.at_us;
  }
  const keys = [...new Set(S.ops.map((o) => o.key))].sort();
  if (!keys.includes(S.key)) S.key = keys[0] || null;
  if (S.lin) S.key = S.lin.key;
  S.runMs = ms;
  if (!keepT) S.t = 0;
  S.t = Math.min(S.t, horizon());
  S.idx = findIdx(S.t);
  $('#shrinkout').hidden = true;
  $('#replaynote').textContent = '';
  setBusy(false);
  renderAll();
  // Click to rendered (synchronous work done), for the performance numbers in the README.
  globalThis.faultlinePerf = { run: ms, rendered: performance.now() - t0 };
  loadStory();
}

// The failure as a short numbered story; clicking a beat seeks to it.
async function loadStory() {
  const wrap = $('#storywrap');
  const sc = S.scenario;
  if (S.report.verdict !== 'fail') { wrap.hidden = true; return; }
  let beats;
  try { beats = await rpc('explain', sc); } catch { wrap.hidden = true; return; }
  if (S.scenario !== sc) return;
  S.beats = beats;
  $('#story').innerHTML = beats.map((b, i) => `<li class="${b.kind}" data-b="${i}"><span class="bt mono">${fmtS(b.t)}</span><span>${esc(b.text)}</span></li>`).join('');
  wrap.hidden = !beats.length;
}

function setBusy(on, label, sub) {
  S.busy = on;
  for (const b of document.querySelectorAll('#generate, #hunt, #rerun, #shrink, #replay, #clearfaults')) b.disabled = on;
  if (on) {
    $('#vlabel').textContent = label;
    $('#vsub').textContent = sub || '';
    $('#verdict').classList.remove('fail');
    $('#verdict').classList.add('busy');
  } else $('#verdict').classList.remove('busy');
}
function showError(err) {
  $('#vlabel').textContent = 'Error';
  $('#vsub').textContent = String(err.message || err);
}

// ---------------------------------------------------------------- rendering

function renderAll() {
  renderVerdict();
  renderFaults();
  renderKeys();
  drawSeis(true);
  renderTime(true);
  syncHash();
}

function renderTime(force) {
  const idx = findIdx(S.t);
  const changed = idx !== S.idx || force;
  S.idx = idx;
  $('#clock').textContent = fmtS(S.t);
  drawCluster();
  drawSeis(false);
  drawHist();
  if (changed) {
    renderLog();
    const st = S.steps[idx];
    $('#steptext').textContent = st ? st.text : 'start';
    markPastFaults();
    queueInspect();
  }
}

// Verdict card
function renderVerdict() {
  const r = S.report;
  const card = $('#verdict');
  card.classList.toggle('fail', r.verdict === 'fail');
  const v = r.violation;
  if (r.verdict === 'pass') {
    $('#vlabel').textContent = 'Correct';
    $('#vsub').textContent = 'linearizable, no safety violation';
  } else if (r.verdict === 'fail') {
    $('#vlabel').textContent = 'Violation';
    $('#vsub').textContent = KIND_NAMES[v.kind] || v.kind;
  } else {
    $('#vlabel').textContent = 'Unknown';
    $('#vsub').textContent = 'checker budget ran out; this is not a pass';
  }
  let detail = v ? v.detail : '';
  if (r.out_of_model) detail = (detail ? detail + ' ' : '') + 'Outside the fault model: ' + r.out_of_model + '.';
  $('#vdetail').textContent = detail;
  const s = r.stats;
  const items = [
    ['sim time', fmtS(r.end_us)], ['events', fmtInt(r.events)], ['ran in', Math.round(S.runMs) + ' ms'],
    ['ops ok', fmtInt(r.ops_completed)], ['ops unsure', fmtInt(r.ops_unknown)], ['leaders', fmtInt(s.leaders_elected)],
    ['crashes', fmtInt(s.crashes)], ['msgs lost', fmtInt(s.msgs_lost)], ['fsyncs', fmtInt(s.disk_syncs)],
  ];
  if (r.recovery_us != null) items.push(['recovered in', (r.recovery_us / 1000).toFixed(1) + ' ms']);
  $('#fp').textContent = r.fingerprint;
  $('#tofail').hidden = S.failT == null;
  $('#shrink').hidden = r.verdict !== 'fail';
  const proto = S.scenario.protocol || 'raft';
  $('#compare').textContent = 'Same faults under the other protocols';
  $('#cmp').hidden = true;
  items[5][0] = proto === 'vr' ? 'primaries' : 'leaders';
  $('#stats').innerHTML = items.map(([k, v]) => `<div><dt>${k}</dt><dd>${v}</dd></div>`).join('');
}

const PROTO_NAME = { raft: 'Raft', vr: 'VR', paxos: 'Paxos' };
const TERM_NAME = { raft: 'term', vr: 'view', paxos: 'ballot' };
async function compare() {
  if (!S.scenario || S.busy) return;
  const mine = S.scenario.protocol || 'raft';
  const others = ['raft', 'vr', 'paxos'].filter((p) => p !== mine);
  $('#compare').disabled = true;
  try {
    const r = S.report;
    const row = (name, verdict, ok, unk, leaders) => `<tr><td>${name}</td><td>${verdict}</td><td>${fmtInt(ok)}</td><td>${fmtInt(unk)}</td><td>${fmtInt(leaders)}</td></tr>`;
    let html = row(PROTO_NAME[mine], r.verdict, r.ops_completed, r.ops_unknown, r.stats.leaders_elected);
    for (const other of others) {
      const o = await rpc('judge', withProtocol(S.scenario, other));
      html += row(PROTO_NAME[other], o.verdict, o.ops_completed, o.ops_unknown, o.leaders);
    }
    $('#cmp tbody').innerHTML = html;
    $('#cmp').hidden = false;
  } catch (err) {
    $('#replaynote').textContent = `Could not run under every protocol: ${err.message}`;
  } finally {
    $('#compare').disabled = false;
  }
}

// Fault list
function renderFaults() {
  const n = S.scenario.nodes;
  const fs = S.scenario.faults;
  $('#fcount').textContent = fs.length;
  if (!fs.length) {
    $('#faults').innerHTML = '<li class="empty">No faults. Inject some from the cluster view.</li>';
    return;
  }
  $('#faults').innerHTML = fs.map((f, i) =>
    `<li data-i="${i}"><span class="t" data-t="${f.at_us}" title="Jump here">${(f.at_us / 1e6).toFixed(3)}</span><span>${esc(describeFault(f, n))}</span><button type="button" aria-label="Remove fault" data-del="${i}">&times;</button></li>`
  ).join('');
  markPastFaults();
}
function markPastFaults() {
  if (!S.scenario) return;
  document.querySelectorAll('#faults li[data-i]').forEach((li) => {
    const f = S.scenario.faults[+li.dataset.i];
    li.classList.toggle('past', f && f.at_us <= S.t);
  });
}

// Event log around the playhead
function renderLog() {
  const a = Math.max(0, S.idx - 7), b = Math.min(S.steps.length, a + 16);
  let html = '';
  for (let i = a; i < b; i++) {
    const st = S.steps[i];
    const cls = [i === S.idx ? 'now' : '', st.kind === 'fault' ? 'fault' : '', st.kind === 'lost' ? 'lost' : ''].join(' ');
    html += `<li class="${cls}" data-step="${i}"><span class="t">${(st.t / 1e6).toFixed(4)}</span><span>${esc(st.text)}</span></li>`;
  }
  $('#log').innerHTML = html || '<li><span></span><span>No events.</span></li>';
  // Keep the current event in view without scrolling the page itself.
  const now = $('#log .now'), box = $('#log');
  if (now) box.scrollTop = Math.max(0, now.offsetTop - box.offsetTop - box.clientHeight / 2);
}

// ---------------------------------------------------------------- cluster SVG

function layout() {
  const n = S.scenario.nodes, c = S.scenario.clients;
  const R = n > 3 ? 160 : 145;
  const nodes = [...Array(n).keys()].map((i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / n;
    return [R * Math.cos(a), R * Math.sin(a) + 6];
  });
  const clients = [...Array(c).keys()].map((i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * (i + 0.5)) / Math.max(c, 1) + (n === c ? 0 : 0.2);
    return [262 * Math.cos(a), 205 * Math.sin(a) + 6];
  });
  return { nodes, clients };
}

function drawCluster() {
  if (!S.scenario) return;
  const svg = $('#cluster');
  const { nodes: P, clients: C } = layout();
  const n = S.scenario.nodes;
  const view = viewAt(S.idx);
  const net = netAt(S.t);
  const pos = (id) => (id >= 100 ? C[id - 100] : P[id]);
  let h = '';
  // Links
  for (let a = 0; a < n; a++) for (let b = a + 1; b < n; b++) {
    const [x1, y1] = P[a], [x2, y2] = P[b];
    const cut = net.cut(a, b);
    const half = net.oneWay(a, b);
    h += `<line class="link${cut || half ? ' cut' : ''}" x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}"/>`;
    if (cut) {
      const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
      h += `<path class="cutx" d="M${mx - 6} ${my - 6}l12 12M${mx + 6} ${my - 6}l-12 12"/>`;
    }
  }
  // Clients
  C.forEach(([x, y], i) => {
    h += `<g class="client"><rect x="${x - 15}" y="${y - 11}" width="30" height="22" rx="5"/><text x="${x}" y="${y}">c${i}</text></g>`;
  });
  // Messages in flight
  const t = S.t;
  for (const m of S.msgs) {
    if (m.sent > t || m.at <= t || m.at === m.sent) continue;
    const a = pos(m.from), b = pos(m.to);
    if (!a || !b) continue;
    const f = (t - m.sent) / (m.at - m.sent);
    const dx = b[0] - a[0], dy = b[1] - a[1];
    const len = Math.hypot(dx, dy) || 1;
    const off = m.from < m.to ? 5 : -5;
    const x = a[0] + dx * f - (dy / len) * off, y = a[1] + dy * f + (dx / len) * off;
    let cls = 'msg';
    if (m.fate !== 'delivered' && m.fate !== 'in_flight') cls += ' lost';
    else if (m.from >= 100 || m.to >= 100) cls += ' client';
    else if (m.kind === 'vote' || m.kind === 'vote_resp') cls += ' vote';
    else if (m.kind === 'snap') cls += ' snap';
    const r = m.kind === 'snap' ? 5.5 : 3.6;
    h += `<circle class="${cls}" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${r}"><title>${esc(m.text)}</title></circle>`;
  }
  // Nodes
  const maxLast = Math.max(1, ...view.map((v) => v[4]));
  const leaders = new Map();
  view.forEach((v, i) => {
    const [x, y] = P[i];
    const up = v[0] === 1;
    const role = ROLE[v[1]];
    if (up && v[1] === 2) leaders.set(v[2], (leaders.get(v[2]) || []).concat(i));
    const cls = ['node', up ? role : 'down', S.sel === i ? 'sel' : ''].join(' ');
    h += `<g class="${cls}" data-node="${i}" tabindex="0" role="button" aria-label="Node ${i}, ${up ? role + ', term ' + v[2] : 'down'}">`;
    h += `<circle class="halo" cx="${x}" cy="${y}" r="41"/><circle class="body" cx="${x}" cy="${y}" r="33"/>`;
    h += `<text class="nlabel" x="${x}" y="${y}">${nodeName(i)}</text>`;
    const below = y + 48;
    if (up) {
      h += `<text class="nsub" x="${x}" y="${below}">${TERM_NAME[S.scenario.protocol || 'raft']} ${v[2]}</text>`;
      const w = 64, lw = (w * v[4]) / maxLast, cw = (w * Math.min(v[3], v[4])) / maxLast;
      h += `<rect class="meter" x="${x - w / 2}" y="${below + 8}" width="${w}" height="4" rx="2"/>`;
      h += `<rect class="meter-last" x="${x - w / 2}" y="${below + 8}" width="${lw.toFixed(1)}" height="4" rx="2"/>`;
      h += `<rect class="meter-commit" x="${x - w / 2}" y="${below + 8}" width="${cw.toFixed(1)}" height="4" rx="2"/>`;
      h += `<text class="nsub" x="${x}" y="${below + 26}">${v[3]}/${v[4]}</text>`;
    } else {
      h += `<text class="nsub" x="${x}" y="${below}">down</text>`;
    }
    if (net.drift[i]) h += `<text class="drift" x="${x}" y="${y - 46}">${net.drift[i] > 0 ? '+' : ''}${fmtInt(net.drift[i])} ppm</text>`;
    h += '</g>';
  });
  // Two leaders in one term is an election safety violation; say so on the diagram.
  for (const [term, ls] of leaders) {
    if (ls.length > 1) h += `<text class="banner" x="0" y="0">two leaders in term ${term}: ${ls.map(nodeName).join(', ')}</text>`;
  }
  // Legend
  const lg = [['msg', 'replication'], ['msg vote', 'vote'], ['msg client', 'client'], ['msg lost', 'lost']];
  h += '<g class="legend">' + lg.map(([c, l], i) => `<circle class="${c}" cx="-288" cy="${-222 + i * 16}" r="3.6"/><text x="-279" y="${-222 + i * 16}">${l}</text>`).join('') + '</g>';
  const extra = [];
  if (net.drop) extra.push(`loss ${(net.drop / 1e4).toFixed(0)}%`);
  if (net.dup) extra.push(`dup ${(net.dup / 1e4).toFixed(0)}%`);
  if (extra.length) h += `<text class="banner" x="250" y="-222">${extra.join('  ')}</text>`;
  svg.innerHTML = h;
}

// ---------------------------------------------------------------- seismograph canvas

let seisStatic = null;
function drawSeis(rebuild) {
  const cv = $('#seis');
  if (!S.scenario) return;
  const dpr = window.devicePixelRatio || 1;
  const W = cv.clientWidth, H = 150;
  if (cv.width !== Math.round(W * dpr)) { cv.width = Math.round(W * dpr); rebuild = true; }
  cv.height = H * dpr;
  const g = cv.getContext('2d');
  const left = 30, right = 8, top = 16, bottom = 18;
  const x = (t) => left + ((W - left - right) * t) / horizon();
  if (rebuild || !seisStatic) seisStatic = buildSeis(W, H, dpr, left, right, top, bottom);
  g.setTransform(1, 0, 0, 1, 0, 0);
  g.clearRect(0, 0, cv.width, cv.height);
  if (seisStatic.width && seisStatic.height) g.drawImage(seisStatic, 0, 0);
  g.setTransform(dpr, 0, 0, dpr, 0, 0);
  const px = x(S.t);
  g.strokeStyle = css('--ink');
  g.lineWidth = 1.5;
  g.beginPath(); g.moveTo(px, 4); g.lineTo(px, H - bottom + 2); g.stroke();
  g.fillStyle = css('--ink');
  g.beginPath(); g.moveTo(px - 5, 2); g.lineTo(px + 5, 2); g.lineTo(px, 8); g.fill();
}

function buildSeis(W, H, dpr, left, right, top, bottom) {
  const off = document.createElement('canvas');
  off.width = Math.round(W * dpr); off.height = H * dpr;
  const g = off.getContext('2d');
  g.scale(dpr, dpr);
  const c = { ink: css('--ink'), ink2: css('--ink2'), muted: css('--muted'), faint: css('--faint'), line: css('--line'), grid: css('--grid'), fault: css('--fault') };
  const n = S.scenario.nodes;
  const T = horizon();
  const x = (t) => left + ((W - left - right) * t) / T;
  const rowH = (H - top - bottom) / n;
  g.font = '11px "Geist Mono", ui-monospace, monospace';
  // Grid: one line per second.
  g.strokeStyle = c.grid; g.lineWidth = 1;
  g.fillStyle = c.faint; g.textAlign = 'center';
  const tickUs = T > 2e6 ? 1e6 : T > 500_000 ? 100_000 : 50_000;
  for (let k = 0; k * tickUs <= T; k++) {
    const px = Math.round(x(k * tickUs)) + 0.5;
    g.beginPath(); g.moveTo(px, top - 4); g.lineTo(px, H - bottom); g.stroke();
    g.fillText(tickUs >= 1e6 ? k + 's' : ((k * tickUs) / 1e6).toFixed(1) + 's', px, H - 4);
  }
  // Per node: down periods, leader periods, activity trace.
  const bucket = 2;
  // The canvas can be zero-width while the page is hidden; keep the buffer non-negative.
  const cols = Math.max(1, Math.ceil((W - left - right) / bucket) + 1);
  const act = [...Array(n)].map(() => new Float32Array(cols));
  for (const m of S.msgs) {
    if (m.from >= 100) continue;
    const k = Math.floor((x(m.sent) - left) / bucket);
    if (k >= 0 && k < cols && m.from < n) act[m.from][k]++;
  }
  for (let i = 0; i < n; i++) {
    const y0 = top + rowH * i, yc = y0 + rowH / 2;
    g.fillStyle = c.muted; g.textAlign = 'left';
    g.fillText(nodeName(i), 2, yc + 4);
    // Segments from views.
    let segStart = 0, cur = S.views[0][i];
    const flush = (tEnd, v) => {
      const a = x(segStart), b = x(tEnd);
      if (!v[0]) {
        g.fillStyle = c.grid; g.fillRect(a, y0 + 3, Math.max(1, b - a), rowH - 6);
        g.strokeStyle = c.line; g.lineWidth = 1;
        for (let hx = a - rowH; hx < b; hx += 5) {
          g.beginPath(); g.moveTo(Math.max(a, hx), Math.min(y0 + rowH - 3, y0 + 3 + (Math.max(a, hx) - hx))); g.lineTo(Math.min(b, hx + rowH), Math.max(y0 + 3, y0 + rowH - 3 - (hx + rowH - Math.min(b, hx + rowH)))); g.stroke();
        }
      } else if (v[1] === 2) {
        g.fillStyle = c.ink; g.fillRect(a, y0 + rowH - 5, Math.max(1.5, b - a), 3);
        if (b - a > 22) { g.fillStyle = c.muted; g.textAlign = 'left'; g.font = '9.5px "Geist Mono", monospace'; g.fillText('t' + v[2], a + 2, y0 + rowH - 8); g.font = '11px "Geist Mono", ui-monospace, monospace'; }
      } else if (v[1] === 1) {
        g.fillStyle = c.faint; g.fillRect(a, y0 + rowH - 4, Math.max(1.5, b - a), 1.5);
      }
    };
    for (let s = 0; s < S.steps.length; s++) {
      const v = S.views[s + 1][i];
      if (v !== cur && (v[0] !== cur[0] || v[1] !== cur[1] || v[2] !== cur[2])) {
        flush(S.steps[s].t, cur);
        segStart = S.steps[s].t; cur = v;
      } else cur = v;
    }
    flush(T, cur);
    // Activity: alternate above and below the centre line like a seismograph pen.
    g.strokeStyle = c.ink2; g.lineWidth = 1;
    g.beginPath(); g.moveTo(left, yc);
    const amp = rowH * 0.36;
    for (let k = 0; k < cols; k++) {
      const a = act[i][k];
      const dy = a ? Math.min(amp, 2 + Math.sqrt(a) * 3) * (k % 2 ? 1 : -1) : 0;
      g.lineTo(left + k * bucket, yc + dy);
    }
    g.stroke();
  }
  // Liveness: after a settle, a grace period, then the window in which every op must complete.
  const settle = S.scenario.faults.find((f) => f.kind === 'settle');
  if (settle) {
    const g0 = settle.at_us, g1 = g0 + SETTLE_GRACE_US, g2 = Math.max(g1, horizon() - CLIENT_DEADLINE_US);
    g.font = '9.5px "Geist Mono", monospace'; g.textAlign = 'left';
    g.fillStyle = c.muted; g.globalAlpha = 0.08;
    g.fillRect(x(g0), top - 2, x(g1) - x(g0), H - bottom - top + 2);
    g.globalAlpha = 0.16;
    g.fillRect(x(g1), top - 2, x(g2) - x(g1), H - bottom - top + 2);
    g.globalAlpha = 1;
    if (x(g1) - x(g0) > 40) g.fillText('grace', x(g0) + 6, top - 4);
    if (x(g2) - x(g1) > 80) g.fillText('must progress', x(g1) + 4, top - 4);
    // The first op called after the settle that completed: when the cluster came back.
    const rec = S.report && S.report.recovery_us;
    if (rec != null) {
      const px = Math.round(x(g0 + rec)) + 0.5;
      g.strokeStyle = c.ink2; g.setLineDash([2, 3]); g.lineWidth = 1;
      g.beginPath(); g.moveTo(px, top - 2); g.lineTo(px, H - bottom); g.stroke();
      g.setLineDash([]);
      g.fillStyle = c.ink2;
      g.fillText('back', px + 4, H - bottom - 4);
    }
  }
  // Faults
  g.strokeStyle = c.fault; g.fillStyle = c.fault; g.lineWidth = 1;
  for (const f of S.scenario.faults) {
    const px = Math.round(x(f.at_us)) + 0.5;
    g.globalAlpha = 0.35;
    g.beginPath(); g.moveTo(px, top - 2); g.lineTo(px, H - bottom); g.stroke();
    g.globalAlpha = 1;
    g.beginPath(); g.moveTo(px - 3, top - 8); g.lineTo(px + 3, top - 8); g.lineTo(px, top - 3); g.fill();
  }
  // Violation
  if (S.failT != null) {
    const px = x(S.failT);
    g.lineWidth = 2;
    g.beginPath(); g.moveTo(px, top - 2); g.lineTo(px, H - bottom); g.stroke();
    g.font = '500 10.5px "Geist Mono", monospace';
    g.textAlign = px > W - 80 ? 'right' : 'left';
    g.fillText('violation', px + (px > W - 80 ? -5 : 5), top - 4);
  }
  return off;
}

// ---------------------------------------------------------------- history lanes

function renderKeys() {
  const keys = [...new Set(S.ops.map((o) => o.key))].sort();
  $('#keys').innerHTML = keys.map((k) => {
    const bad = (S.lin && S.lin.key === k) || (S.txn && S.elle);
    return `<button type="button" role="tab" data-key="${esc(k)}" aria-selected="${k === S.key}" class="${bad ? 'bad' : ''}">${esc(k)}</button>`;
  }).join('');
  renderTrace();
}

function drawHist() {
  const svg = $('#hist');
  if (!S.scenario) return;
  const W = svg.clientWidth || 800;
  const nc = S.scenario.clients;
  const laneH = 28, top = 6, axisH = 20, left = 34;
  const H = top + nc * laneH + axisH;
  svg.setAttribute('viewBox', `0 0 ${W} ${H}`);
  svg.setAttribute('height', H);
  const span = S.zoomUs;
  const t0 = Math.max(0, Math.min(S.t - span / 2, horizon() - span));
  const t1 = t0 + span;
  const x = (t) => left + ((W - left - 8) * (t - t0)) / span;
  $('#zlabel').textContent = span >= 1e6 ? (span / 1e6).toFixed(1) + ' s' : Math.round(span / 1000) + ' ms';
  let h = '';
  for (let c = 0; c < nc; c++) {
    const y = top + c * laneH;
    h += `<rect class="lane" x="${left}" y="${y + 3}" width="${W - left - 8}" height="${laneH - 6}" rx="4"/>`;
    h += `<text class="lanelabel" x="4" y="${y + laneH / 2}">c${c}</text>`;
  }
  const isBadKey = S.lin && S.lin.key === S.key;
  for (const op of S.ops) {
    if (op.key !== S.key) continue;
    const end = op.ret != null ? op.ret : horizon();
    if (end < t0 || op.call > t1) continue;
    const a = Math.max(left, x(op.call)), b = Math.min(W - 8, x(end));
    const y = top + op.client * laneH + 5;
    const ord = isBadKey ? S.order.get(op.id) : undefined;
    const stuck = (isBadKey && S.lin.stuck === op.id) || (S.txn && S.cyc.has(op.id));
    const cls = ['op', op.kind === 'get' ? 'read' : '', op.ret == null ? 'pending' : '', ord ? 'lin' : '', stuck ? 'stuck' : ''].join(' ');
    const { verb, v } = opText(op);
    const label = `${verb} ${v}`;
    h += `<g class="${cls}" data-op="${op.id}"><title>#${op.id} ${esc(opLong(op))}, ${fmtMs(op.call)} to ${op.ret != null ? fmtMs(op.ret) : 'never'}</title>`;
    h += `<rect x="${a.toFixed(1)}" y="${y}" width="${Math.max(2, b - a).toFixed(1)}" height="${laneH - 10}" rx="3"/>`;
    if (b - a > label.length * 6.4 + 8) h += `<text x="${(a + 5).toFixed(1)}" y="${y + (laneH - 10) / 2}">${esc(label)}</text>`;
    if (ord || stuck) {
      const tag = stuck ? '!' : String(ord);
      h += `<text class="ord" x="${(b - 4 - tag.length * 5.6).toFixed(1)}" y="${y - 0.5}" dy="-1">${tag}</text>`;
    }
    h += '</g>';
  }
  // Axis
  const yAxis = top + nc * laneH + 4;
  h += `<line class="axis" x1="${left}" x2="${W - 8}" y1="${yAxis}" y2="${yAxis}"/>`;
  const stepUs = span > 2e6 ? 500_000 : span > 800_000 ? 200_000 : span > 300_000 ? 50_000 : 20_000;
  for (let t = Math.ceil(t0 / stepUs) * stepUs; t <= t1; t += stepUs) {
    h += `<text class="tick" x="${x(t).toFixed(1)}" y="${yAxis + 12}">${(t / 1e6).toFixed(stepUs < 100_000 ? 2 : 1)}</text>`;
  }
  const px = x(S.t);
  h += `<line class="ph" x1="${px}" x2="${px}" y1="${top}" y2="${yAxis}"/>`;
  svg.innerHTML = h;
}

function renderTrace() {
  const el = $('#trace');
  const note = $('#histnote');
  if (S.txn) return renderAnomaly(el, note);
  if (!S.lin || S.lin.key !== S.key) {
    el.innerHTML = '';
    note.textContent = S.report && S.report.verdict === 'pass' ? 'every key has a legal order' : '';
    return;
  }
  note.textContent = 'numbers show the checker\'s deepest legal order';
  const stuck = S.ops[S.lin.stuck];
  const last = S.lin.partial.length ? S.lin.partial[S.lin.partial.length - 1][1] : null;
  const rows = S.lin.partial.map(([id, st], i) => {
    const op = S.ops[id];
    const { verb, v } = opText(op);
    return `<li data-op="${id}"><span class="n">${i + 1}</span><span>c${op.client} ${verb} ${esc(v)}</span><span class="s" title="${esc(st ?? 'nil')}">${esc(st ?? 'nil')}</span></li>`;
  }).join('');
  const { verb: sv, v: svv } = opText(stuck);
  el.innerHTML = `
    <div>
      <h3>Legal order the checker found for ${esc(S.lin.key)} (op, value after)</h3>
      <ol>${rows}<li class="stuck" data-op="${stuck.id}"><span class="n">!</span><span>c${stuck.client} ${sv} ${esc(svv)}</span><span class="s">no legal place</span></li></ol>
    </div>
    <div>
      <h3>Why this is a violation</h3>
      <p><strong>${esc(opLong(stuck))}</strong>, called at ${fmtMs(stuck.call)} and answered at ${stuck.ret != null ? fmtMs(stuck.ret) : 'no time'}.</p>
      <p>The checker tried every order of the ${fmtInt(S.lin.ops)} operations on this key that respects real time. The longest legal prefix has ${S.lin.partial.length} operations and leaves ${esc(S.lin.key)} = ${last == null ? 'nil' : '"' + esc(last) + '"'}. No order lets op #${stuck.id} return what it returned, so no single copy of the data could have produced this history.</p>
      <p class="hint">Search: ${fmtInt(S.lin.steps)} steps over ${S.lin.keys} keys.</p>
    </div>`;
}

const EDGE_TEXT = {
  ww: 'appended to a key before',
  wr: 'wrote what was then read by',
  rw: 'read a key before it was appended to by',
  rt: 'returned before the call of',
};
const ANOMALY_TEXT = {
  g0: 'Two transactions each overwrote the other: a cycle of writes alone.',
  g1a: 'A transaction read a value from a transaction that failed.',
  g1b: 'A transaction saw another transaction half done: a read ending in one of its middle appends.',
  g1c: 'Information flowed in a circle: each transaction saw the other\'s writes.',
  g_single: 'Read skew: a transaction saw some of another\'s writes but missed others. The cycle has exactly one read-before-write edge.',
  g2: 'Write skew: transactions each acted on a state the others were about to change. The cycle has several read-before-write edges.',
  g0_realtime: 'Writes in a cycle once real time counts: a transaction\'s writes were ordered before one that had already finished.',
  g1c_realtime: 'Information flowed backwards in time: a transaction saw writes from one that started after it finished.',
  g_single_realtime: 'A stale read: a transaction missed the writes of one that had already returned before it began. Serializable, but not strictly.',
  g2_realtime: 'Several reads missed writes that had already finished before they began. Serializable, but not strictly.',
  incompatible_order: 'Two reads of one key disagree on the order of its appends, so no single copy of the data produced both.',
  lost_update: 'Two transactions read the same version of a key and both appended to it, so one never saw the other\'s update.',
};
function renderAnomaly(el, note) {
  const e = S.report.elle;
  if (!e) { el.innerHTML = ''; note.textContent = ''; return; }
  if (!S.elle) {
    el.innerHTML = '';
    note.textContent = `${fmtInt(e.txns)} transactions, ${fmtInt(e.edges)} dependency and real-time edges, no cycle: strictly serializable`;
    return;
  }
  const a = S.elle;
  note.textContent = 'highlighted transactions form the anomaly';
  const counts = Object.entries(e.counts).map(([k, n]) => `${fmtInt(n)} ${esc(KIND_LABEL[k] || k)}`).join(', ');
  const ids = a.cycle && a.cycle.length ? a.cycle.map(([t]) => t) : [...S.cyc];
  const box = (t) => {
    const op = S.ops[t];
    return `<li data-op="${t}"><span class="n">T${t}</span><span>c${op.client}: ${esc(txnText(op.txn, true))}</span><span class="s">${op.ret != null ? fmtMs(op.ret) : 'unknown'}</span></li>`;
  };
  let rows = '';
  if (a.cycle && a.cycle.length) {
    a.cycle.forEach(([t, k], i) => {
      const next = a.cycle[(i + 1) % a.cycle.length][0];
      rows += box(t) + `<li class="edge"><span class="n">${k}</span><span>T${t} ${EDGE_TEXT[k]} T${next}</span><span></span></li>`;
    });
    rows += box(a.cycle[0][0]);
  } else rows = ids.map(box).join('');
  el.innerHTML = `
    <div>
      <h3>${esc(KIND_LABEL[a.kind] || a.kind)}: the transactions involved</h3>
      <ol class="cycle">${rows}</ol>
    </div>
    <div>
      <h3>Why this is a violation</h3>
      <p>${ANOMALY_TEXT[a.kind] || ''}</p>
      <p class="mono">${esc(a.detail)}</p>
      <p class="hint">Every append writes a unique value and every read returns the whole list, so reads reveal the order of appends. From that order the checker builds ${fmtInt(e.edges)} dependency edges between ${fmtInt(e.txns)} transactions. A serializable history has no cycle. Found: ${counts}.</p>
    </div>`;
}

// ---------------------------------------------------------------- inspector

let inspectTimer = null, inspectSeq = 0;
function queueInspect() {
  if (S.sel == null || !S.scenario) return;
  renderInspectorQuick();
  clearTimeout(inspectTimer);
  if (S.playing) return;
  inspectTimer = setTimeout(inspect, 120);
}
function renderInspectorQuick() {
  const v = viewAt(S.idx)[S.sel];
  if (!v) return;
  $('#insname').textContent = nodeName(S.sel);
}
async function inspect() {
  const seq = ++inspectSeq;
  const e = S.idx >= 0 ? S.steps[S.idx].e : 0;
  let st;
  try {
    st = await rpc('stateAt', { scenario: S.scenario, events: e });
  } catch (err) { return; }
  if (seq !== inspectSeq) return;
  const nd = st.nodes[S.sel];
  if (!nd) return;
  const body = $('#insbody');
  if (!nd.up && nd.protocol === 'vr') {
    body.innerHTML = `<dl class="kvs"><div><dt>state</dt><dd>down</dd></div><div><dt>last view</dt><dd>${nd.term ?? '-'}</dd></div></dl>
      <p class="hint">VR keeps nothing on disk. On restart this replica runs recovery: it needs answers from a majority, including the current primary, before it may take part again.</p>
      <div class="actions"><button type="button" class="small" data-act="restart">Restart ${nodeName(S.sel)}</button></div>`;
    return;
  }
  if (!nd.up && nd.protocol === 'paxos') {
    body.innerHTML = `<dl class="kvs"><div><dt>state</dt><dd>down</dd></div><div><dt>promised on disk</dt><dd>b${nd.term ?? '-'}</dd></div><div><dt>slots on disk</dt><dd>${nd.durable_last ?? '-'}</dd></div></dl>
      <p class="hint">An acceptor writes its promise and every value it accepts to disk before it answers. What it knew was chosen is not kept: after a restart it learns that again from the leader.</p>
      <div class="actions"><button type="button" class="small" data-act="restart">Restart ${nodeName(S.sel)}</button></div>`;
    return;
  }
  if (!nd.up) {
    body.innerHTML = `<dl class="kvs"><div><dt>state</dt><dd>down</dd></div><div><dt>term on disk</dt><dd>${nd.term ?? '-'}</dd></div><div><dt>log on disk</dt><dd>${nd.durable_last ?? '-'}</dd></div></dl>
      <p class="hint">Whatever was on disk at the crash is all this node keeps. Restart it to see it recover.</p>
      <div class="actions"><button type="button" class="small" data-act="restart">Restart ${nodeName(S.sel)}</button></div>`;
    return;
  }
  const last = nd.log.length ? nd.log[nd.log.length - 1][0] : nd.snapshot;
  if (nd.protocol === 'vr') return inspectVr(body, nd, last);
  if (nd.protocol === 'paxos') return inspectPaxos(body, nd, last);
  const kv = [
    ['role', nd.role], ['term', nd.term], ['voted for', nd.voted_for == null ? '-' : nodeName(nd.voted_for)],
    ['commit', nd.commit], ['applied', nd.applied], ['last', last],
    ['on disk', nd.durable_last], ['snapshot', nd.snapshot], ['config', '{' + nd.config.map(nodeName).join(',') + '}'],
  ];
  if (nd.clock_ppm) kv.push(['clock', (nd.clock_ppm > 0 ? '+' : '') + fmtInt(nd.clock_ppm) + ' ppm']);
  if (nd.lease_reads) kv.push(['lease reads', nd.lease_reads]);
  let logHtml = '';
  for (const [i, term, what] of nd.log.slice().reverse()) {
    const cls = [i > nd.commit ? 'uncommitted' : '', i > nd.durable_last ? 'volatile' : '', i === nd.commit ? 'commitline' : ''].join(' ');
    logHtml += `<div class="${cls}" title="${i > nd.durable_last ? 'not yet on disk' : i > nd.commit ? 'not committed' : 'committed'}"><span class="i">${i}</span><span>t${term}</span><span>${esc(what)}</span></div>`;
  }
  const kvRows = nd.kv.map(([k, v]) => `<div><span>${esc(k)}</span><span>${esc(v)}</span></div>`).join('');
  body.innerHTML = `<dl class="kvs">${kv.map(([k, v]) => `<div><dt>${k}</dt><dd>${esc(v)}</dd></div>`).join('')}</dl>
    <div class="loglist" aria-label="Log, newest first">${logHtml || '<div><span></span><span></span><span>empty log</span></div>'}</div>
    <p class="hint">Newest first. Grey: not committed. Red: not on disk yet, lost on power failure.</p>
    <div class="kvtable">${kvRows}</div>
    <div class="actions">
      <button type="button" class="small danger" data-act="crash" data-disk="clean">Crash</button>
      <button type="button" class="small danger" data-act="crash" data-disk="lose_unsynced">Power loss</button>
      <button type="button" class="small danger" data-act="crash" data-disk="torn_unsynced">Torn write</button>
      <button type="button" class="small danger" data-act="crash" data-disk="corrupt">Damage an entry</button>
      <button type="button" class="small danger" data-act="isolate">Isolate</button>
      <button type="button" class="small danger" data-act="drift">Clock +5000 ppm</button>
      <button type="button" class="small danger" data-act="step">Wall clock back 1 s</button>
    </div>`;
}

function inspectVr(body, nd, last) {
  const kv = [
    ['role', nd.role === 'leader' ? 'primary' : nd.role === 'candidate' ? 'view change' : nd.status === 'recovering' ? 'recovering' : 'backup'],
    ['view', nd.term], ['normal in', 'v' + nd.last_normal], ['commit', nd.commit], ['applied', nd.applied], ['last op', last],
    ['primary', nd.leader == null ? '-' : nodeName(nd.leader)], ['replicas', '{' + nd.config.map(nodeName).join(',') + '}'],
  ];
  if (nd.clock_ppm) kv.push(['clock', (nd.clock_ppm > 0 ? '+' : '') + fmtInt(nd.clock_ppm) + ' ppm']);
  let logHtml = '';
  for (const [i, view, what] of nd.log.slice().reverse()) {
    const cls = [i > nd.commit ? 'uncommitted' : '', i === nd.commit ? 'commitline' : ''].join(' ');
    logHtml += `<div class="${cls}" title="${i > nd.commit ? 'not committed' : 'committed'}"><span class="i">${i}</span><span>v${view}</span><span>${esc(what)}</span></div>`;
  }
  const kvRows = nd.kv.map(([k, v]) => `<div><span>${esc(k)}</span><span>${esc(v)}</span></div>`).join('');
  body.innerHTML = `<dl class="kvs">${kv.map(([k, v]) => `<div><dt>${k}</dt><dd>${esc(v)}</dd></div>`).join('')}</dl>
    <div class="loglist" aria-label="Log, newest first">${logHtml || '<div><span></span><span></span><span>empty log</span></div>'}</div>
    <p class="hint">Newest first. Grey: not committed. VR keeps nothing on disk: a crash loses the whole log, and the replica must recover from the others before it answers again.</p>
    <div class="kvtable">${kvRows}</div>
    <div class="actions">
      <button type="button" class="small danger" data-act="crash" data-disk="clean">Crash</button>
      <button type="button" class="small danger" data-act="isolate">Isolate</button>
      <button type="button" class="small danger" data-act="drift">Clock +5000 ppm</button>
    </div>`;
}

function inspectPaxos(body, nd, last) {
  const kv = [
    ['role', nd.status], ['promised', 'b' + nd.term], ['chosen to', nd.commit], ['applied', nd.applied], ['last slot', last],
    ['leader', nd.leader == null ? '-' : nodeName(nd.leader)], ['acceptors', '{' + nd.config.map(nodeName).join(',') + '}'],
  ];
  if (nd.clock_ppm) kv.push(['clock', (nd.clock_ppm > 0 ? '+' : '') + fmtInt(nd.clock_ppm) + ' ppm']);
  let logHtml = '';
  for (const [i, ballot, what] of nd.log.slice().reverse()) {
    const cls = [i > nd.commit ? 'uncommitted' : '', i === nd.commit ? 'commitline' : ''].join(' ');
    logHtml += `<div class="${cls}" title="${i > nd.commit ? 'accepted, not known chosen' : 'chosen'}"><span class="i">${i}</span><span>b${ballot}</span><span>${esc(what)}</span></div>`;
  }
  const kvRows = nd.kv.map(([k, v]) => `<div><span>${esc(k)}</span><span>${esc(v)}</span></div>`).join('');
  body.innerHTML = `<dl class="kvs">${kv.map(([k, v]) => `<div><dt>${k}</dt><dd>${esc(v)}</dd></div>`).join('')}</dl>
    <div class="loglist" aria-label="Slots, newest first">${logHtml || '<div><span></span><span></span><span>no slots</span></div>'}</div>
    <p class="hint">Newest first, each with the ballot it was last accepted in. Grey: accepted but not known chosen; a new leader may still replace it.</p>
    <div class="kvtable">${kvRows}</div>
    <div class="actions">
      <button type="button" class="small danger" data-act="crash" data-disk="clean">Crash</button>
      <button type="button" class="small danger" data-act="isolate">Isolate</button>
      <button type="button" class="small danger" data-act="drift">Clock +5000 ppm</button>
    </div>`;
}

// ---------------------------------------------------------------- fault injection

function inject(f) {
  if (!S.scenario || S.busy) return;
  const at = Math.max(1, Math.round(S.t));
  const fault = { at_us: at, ...f };
  const fs = S.scenario.faults.slice();
  let i = fs.findIndex((x) => x.at_us > at);
  if (i < 0) i = fs.length;
  fs.splice(i, 0, fault);
  runScenario({ ...S.scenario, faults: fs }, { keepT: true });
}

// ---------------------------------------------------------------- transport

let lastFrame = 0;
function play(on) {
  S.playing = on;
  $('#play').setAttribute('aria-label', on ? 'Pause' : 'Play');
  $('#play svg').innerHTML = on ? '<path class="ip" d="M6 4h3v12H6zM11 4h3v12h-3z"/>' : '<path class="ip" d="M6 4v12l10-6z"/>';
  if (on) {
    if (S.t >= horizon()) S.t = 0;
    lastFrame = performance.now();
    requestAnimationFrame(tick);
  } else queueInspect();
}
function tick(now) {
  if (!S.playing) return;
  const dt = Math.min(64, now - lastFrame);
  lastFrame = now;
  S.t = Math.min(horizon(), S.t + dt * 1000 * S.speed);
  renderTime(false);
  if (S.t >= horizon()) { play(false); return; }
  requestAnimationFrame(tick);
}
function seekStep(i) {
  i = Math.max(-1, Math.min(S.steps.length - 1, i));
  S.t = i < 0 ? 0 : S.steps[i].t;
  renderTime(true);
}
// Lin violations show best a little before the stuck op returns; safety violations at the instant.
function jumpFail() {
  if (S.failT == null) return;
  seek(S.report.violation.kind === 'linearizability' ? Math.max(0, S.failT - S.zoomUs / 4) : S.failT);
}
function seek(t) {
  S.t = Math.max(0, Math.min(horizon(), t));
  renderTime(false);
}

// ---------------------------------------------------------------- controls

function readControls() {
  return {
    seed: Math.max(0, parseInt($('#seed').value, 10) || 0),
    bug: $('#bug').value || null,
    profile: $('#profile').value || null,
    protocol: $('#protocol').value || null,
  };
}
function withProtocol(sc, protocol) {
  const out = { ...sc };
  if (protocol === 'vr' || protocol === 'paxos') out.protocol = protocol;
  else if (protocol === 'raft') delete out.protocol;
  return out;
}
async function generate() {
  const c = readControls();
  play(false);
  let sc;
  try {
    sc = withProtocol(await rpc('random', c), c.protocol);
  } catch (err) { showError(err); return; }
  S.fromSeed = true;
  await runScenario(sc);
  S.fromSeed = false;
  updateBugNote();
}
async function hunt() {
  const c = readControls();
  play(false);
  setBusy(true, 'Hunting', 'trying seeds');
  const from = c.seed;
  const count = 400;
  let found;
  try {
    found = await rpc('hunt', { from, count, bug: c.bug, profile: c.profile, protocol: c.protocol }, (p) => {
      $('#vsub').textContent = `seed ${fmtInt(p.seed)}: ${p.verdict}`;
      $('#huntnote').textContent = `Tried ${fmtInt(p.seed - from + 1)} of ${count} seeds.`;
    });
  } catch (err) { setBusy(false); showError(err); return; }
  setBusy(false);
  if (!found) {
    $('#huntnote').textContent = `No failure in seeds ${fmtInt(from)} to ${fmtInt(from + count - 1)}. Some bugs need thousands of seeds; try a known failure.`;
    $('#seed').value = from + count;
    if (S.report) renderVerdict();
    return;
  }
  $('#seed').value = found.seed;
  $('#huntnote').textContent = `Seed ${fmtInt(found.seed)} fails after ${fmtInt(found.seed - from + 1)} tries.`;
  S.fromSeed = !c.protocol;
  await runScenario(found.scenario);
  S.fromSeed = false;
  if (S.failT != null) jumpFail();
}
async function loadPreset(bug, seed) {
  $('#bug').value = bug;
  $('#profile').value = '';
  $('#seed').value = seed;
  document.querySelectorAll('#presets button').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.bug === bug)));
  await generate();
  if (S.failT != null) jumpFail();
}
function updateBugNote() {
  const b = $('#bug').value;
  $('#bugnote').textContent = b ? BUGS[b] : 'The correct build. It should survive every fault the nemesis throws at it.';
}
async function doShrink() {
  play(false);
  const before = S.scenario;
  setBusy(true, 'Shrinking', 'delta debugging the fault schedule');
  let r;
  try {
    r = await rpc('shrink', { scenario: before, max_runs: 250 });
  } catch (err) { setBusy(false); showError(err); return; }
  setBusy(false);
  renderVerdict();
  const out = $('#shrinkout');
  out.hidden = false;
  const row = (name, a, b) => `<tr><td>${name}</td><td>${a}</td><td>${b}</td></tr>`;
  out.innerHTML = `<table><thead><tr><th>Same ${esc(KIND_NAMES[r.kind] || r.kind)} violation</th><th>before</th><th>after</th></tr></thead><tbody>
    ${row('faults', r.faults_before, r.faults_after)}
    ${row('events', fmtInt(r.events_before), fmtInt(r.events_after))}
    ${row('sim time', fmtS(r.horizon_before_us), fmtS(r.horizon_after_us))}
    ${row('clients', before.clients, r.minimal.clients)}
    ${row('keys', before.keys, r.minimal.keys)}
    </tbody></table>
    <p class="hint">${fmtInt(r.runs)} candidate runs. Every one that counted failed with the same violation class.</p>
    <div class="row2"><button type="button" class="primary small" id="loadmin">Load the minimal run</button></div>`;
  $('#loadmin').onclick = async () => {
    await runScenario(r.minimal);
    if (S.failT != null) jumpFail();
  };
}
async function replay() {
  const fp = S.report.fingerprint;
  $('#replaynote').textContent = 'Replaying from scratch.';
  const r = await rpc('fingerprint', S.scenario);
  $('#replaynote').textContent = r.fingerprint === fp
    ? `Replayed ${fmtInt(r.events)} events from scratch: identical fingerprint.`
    : `Fingerprint differs: ${r.fingerprint}. That would be a determinism bug.`;
}

function syncHash() {
  // A run that the seed alone does not reproduce (edited, shrunk, shared) gets a full link.
  if (!S.fromSeed) {
    const sc = S.scenario;
    encode(sc).then((x) => { if (S.scenario === sc) history.replaceState(null, '', '#s=' + x); }).catch(() => {});
    return;
  }
  const c = readControls();
  const p = new URLSearchParams();
  p.set('seed', c.seed);
  if (c.bug) p.set('bug', c.bug);
  if (c.profile) p.set('profile', c.profile);
  if (c.protocol) p.set('protocol', c.protocol);
  history.replaceState(null, '', '#' + p.toString());
}

// ---------------------------------------------------------------- catch-rate table

async function loadSweep() {
  let d;
  try {
    const r = await fetch('./sweep.json', { cache: 'no-cache' });
    if (!r.ok) throw new Error();
    d = await r.json();
  } catch {
    $('#sweepnote').textContent = 'Sweep results appear here after the sweep workflow runs.';
    $('#rates').hidden = true;
    return;
  }
  // The model checker's results, if the mc workflow has run: shortest trace per bug.
  let mc = {};
  try {
    const r = await fetch('./mc.json', { cache: 'no-cache' });
    if (r.ok) {
      for (const b of (await r.json()).bugs) {
        const v = b.report.violation;
        if (v && !(b.bug in mc)) mc[b.bug] = v.trace.length;
      }
    }
  } catch { mc = {}; }
  const median = (xs) => { const s = [...xs].sort((a, b) => a - b); return s.length ? s[Math.floor(s.length / 2)] : null; };
  const runs = d.bugs[0] ? d.bugs[0].runs : 0;
  $('#sweepnote').textContent = `${fmtInt(runs)} random seeds per bug, run in ${d.runner} on ${d.date}. Shrunk: faults before and after, median of the first five failures. Model checker: steps in its shortest trace, where a bound reaches the bug. Click a seed to load it.`;
  const rows = d.bugs.map((b) => {
    const kinds = Object.keys(b.by_kind).map((k) => KIND_NAMES[k] || k).join(', ') || '-';
    const seed = b.first_failing_seeds[0];
    const pct = (b.catch_rate * 100);
    const sh = b.shrink || [];
    const shrunk = sh.length ? `${median(sh.map((s) => s.faults_before))} to ${median(sh.map((s) => s.faults_after))}` : '-';
    const steps = b.bug in mc ? `${mc[b.bug]} step${mc[b.bug] === 1 ? '' : 's'}` : '-';
    return `<tr><td>${esc(b.bug)}</td><td>${pct >= 1 ? pct.toFixed(1) : pct.toFixed(pct >= 0.01 ? 2 : 3)}% <span class="hint">(${fmtInt(b.failed)})</span></td><td>${esc(kinds)}${seed != null ? ` <button type="button" data-preset="${esc(b.bug)}:${seed}">seed ${seed}</button>` : ''}</td><td>${shrunk}</td><td>${steps}</td></tr>`;
  });
  for (const c of d.correct) {
    const name = c.protocol && c.protocol !== 'raft' && c.profile !== c.protocol ? `${c.profile} (${PROTO_NAME[c.protocol]})` : c.profile;
    const verdict = (c.failed ? 'failures' : 'no violation') + (c.out_of_model ? `; ${fmtInt(c.out_of_model)} outside the model` : '');
    const rec = c.recovery_ms;
    const back = rec && rec.measured ? `; back in ${rec.p50} ms (p50), ${rec.p99} ms (p99)` : '';
    rows.push(`<tr class="correct"><td>correct, ${esc(name)}</td><td>${fmtInt(c.failed)} of ${fmtInt(c.runs)}</td><td>${verdict}${back}</td><td></td><td></td></tr>`);
  }
  $('#rates tbody').innerHTML = rows.join('');
  // Recovery histograms for the liveness profiles of the correct build.
  const recs = d.correct.filter((c) => c.recovery_ms && c.recovery_ms.bins_ms);
  $('#recovery').hidden = !recs.length;
  $('#recgrid').innerHTML = recs.map((c) => {
    const r = c.recovery_ms, edges = r.bin_edges_ms, max = Math.max(...r.bins_ms, 1);
    const label = (i) => i === 0 ? `<${edges[0]}` : i === edges.length ? `${edges[i - 1]}+` : `${edges[i - 1]}`;
    const name = c.protocol && c.protocol !== 'raft' && c.profile !== c.protocol ? `${c.profile} (${PROTO_NAME[c.protocol]})` : c.profile;
    const bars = r.bins_ms.map((n, i) => `<span style="height:${(100 * n / max).toFixed(1)}%" title="${label(i)} ms: ${fmtInt(n)} runs"></span>`).join('');
    // Label every other edge so the axis stays readable at phone width.
    const axis = r.bins_ms.map((_, i) => `<span>${i % 2 === 1 ? edges[i - 1] : ''}</span>`).join('');
    return `<figure class="recrow" role="img" aria-label="${esc(name)}: median ${r.p50} ms, p99 ${r.p99} ms over ${fmtInt(r.measured)} runs"><figcaption>${esc(name)}<span>p50 ${r.p50} ms, p99 ${r.p99} ms</span></figcaption><div class="recbars">${bars}</div><div class="recaxis">${axis}</div><div class="recunit">ms, log scale</div></figure>`;
  }).join('');
}


// ---------------------------------------------------------------- model checker

const MC = {
  correct: { label: 'the correct build', config: { max_term: 2, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 3 } },
  vote_not_persisted: { label: 'vote_not_persisted', bug: 'vote_not_persisted', config: { max_term: 2, proposals: 0, crashes: 1, drops: 0, duplicates: 0, max_msgs: 6 } },
  ack_before_fsync: { label: 'ack_before_fsync', bug: 'ack_before_fsync', config: { max_term: 3, proposals: 2, crashes: 1, drops: 0, duplicates: 0, max_msgs: 4 } },
  vr_correct: { label: 'the correct VR build', config: { protocol: 'vr', max_term: 1, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 4 } },
  vr_skip_recovery: { label: 'vr_skip_recovery', bug: 'vr_skip_recovery', config: { protocol: 'vr', max_term: 1, proposals: 2, crashes: 1, drops: 0, duplicates: 0, max_msgs: 4 } },
  commit_needs_all: { label: 'commit_needs_all', bug: 'commit_needs_all', config: { max_term: 2, proposals: 1, crashes: 1, drops: 0, duplicates: 0, max_msgs: 4, progress: 200 } },
  joint_correct: { label: 'the correct build under joint consensus', config: { joint: true, reconfigs: 1, max_term: 2, proposals: 0, crashes: 0, drops: 0, duplicates: 0, max_msgs: 3, progress: 200 } },
  transfer_forces_vote: { label: 'transfer_forces_vote', bug: 'transfer_forces_vote', config: { transfers: 1, max_term: 2, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 3 } },
  follower_read_no_wait: { label: 'follower_read_no_wait', bug: 'follower_read_no_wait', config: { reads: 1, follower_reads: true, max_round: 3, max_term: 1, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 3 } },
  reads_correct: { label: 'the correct build with follower reads', config: { reads: 1, follower_reads: true, max_round: 3, max_term: 1, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 3 } },
  learners_correct: { label: 'the correct build with learner catch-ups', config: { learners: true, reconfigs: 1, nodes: 4, voters: 3, max_term: 2, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 3 } },
  learner_counts: { label: 'learner_counts', bug: 'learner_counts', config: { learners: true, reconfigs: 1, nodes: 4, voters: 3, max_term: 2, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 4 } },
  corruption_correct: { label: 'the correct build with a damaged disk', config: { corruptions: 1, max_term: 2, proposals: 0, crashes: 1, drops: 0, duplicates: 0, max_msgs: 3 } },
  corrupt_truncates: { label: 'corrupt_truncates', bug: 'corrupt_truncates', config: { corruptions: 1, max_term: 2, proposals: 0, crashes: 1, drops: 0, duplicates: 0, max_msgs: 3 } },
  parts_correct: { label: 'the correct build with snapshots in parts', config: { snapshot_parts: 2, max_term: 1, proposals: 3, crashes: 0, drops: 1, duplicates: 0, max_msgs: 3 } },
  snapshot_chunks_mixed: { label: 'snapshot_chunks_mixed', bug: 'snapshot_chunks_mixed', config: { snapshot_parts: 2, max_term: 1, proposals: 3, crashes: 0, drops: 1, duplicates: 0, max_msgs: 3 } },
  paxos_correct: { label: 'the correct Multi-Paxos build', config: { protocol: 'paxos', max_term: 2, proposals: 1, crashes: 0, drops: 0, duplicates: 0, max_msgs: 4 } },
  paxos_forget_promise: { label: 'paxos_forget_promise', bug: 'paxos_forget_promise', config: { protocol: 'paxos', max_term: 2, proposals: 1, crashes: 1, drops: 0, duplicates: 0, max_msgs: 5 } },
  paxos_first_value: { label: 'paxos_first_value', bug: 'paxos_first_value', config: { protocol: 'paxos', max_term: 3, proposals: 2, crashes: 0, drops: 0, duplicates: 0, max_msgs: 4 } },
  removed_never_campaigns: { label: 'removed_never_campaigns', bug: 'removed_never_campaigns', config: { joint: true, reconfigs: 1, max_term: 2, proposals: 0, crashes: 1, drops: 0, duplicates: 0, max_msgs: 3, progress: 200 } },
};

function mcBound(c) {
  const what = c.protocol === 'vr' ? 'Viewstamped Replication, views' : c.protocol === 'paxos' ? 'Multi-Paxos, ballots' : 'terms';
  const probe = c.progress ? `, and from every state a ${c.progress}-step check that the cluster still progresses once the faults stop` : '';
  const handover = c.transfers ? `, ${c.transfers} leadership transfer${c.transfers === 1 ? '' : 's'}` : '';
  const reads = c.reads ? `, ${c.reads} read${c.reads === 1 ? '' : 's'}${c.follower_reads ? ' to any node' : ' to the leader'}, heartbeats up to round ${c.max_round}` : '';
  const how = c.learners ? 'adding a spare that first catches up as a learner' : 'by joint consensus';
  const change = c.reconfigs ? `, ${c.reconfigs} membership change${c.reconfigs === 1 ? '' : 's'} ${how}` : '';
  const nodes = c.voters ? `${c.nodes} nodes (${c.voters} voters)` : `${c.nodes || 3} nodes`;
  const damage = c.corruptions ? `, ${c.corruptions} damaged log entr${c.corruptions === 1 ? 'y' : 'ies'} on a crashed disk` : '';
  const parts = c.snapshot_parts > 1 ? `, snapshots sent in ${c.snapshot_parts} parts` : '';
  return `${nodes}, ${what} up to ${c.max_term}, ${c.proposals} proposal${c.proposals === 1 ? '' : 's'}${change}${handover}${reads}${parts}, ${c.crashes} crash${c.crashes === 1 ? '' : 'es'}${damage}, at most ${c.max_msgs} messages in flight${probe}`;
}

async function runMc(key) {
  if (S.busy) return;
  const m = MC[key];
  const btns = [...document.querySelectorAll('#mcbtns button')];
  btns.forEach((b) => { b.disabled = true; b.setAttribute('aria-pressed', String(b.dataset.mc === key)); });
  $('#mcnote').textContent = `Exploring ${mcBound(m.config)}...`;
  $('#mctrace').hidden = true;
  const t0 = performance.now();
  try {
    const out = await rpc('mc', { bug: m.bug, config: m.config });
    const r = out.report;
    const secs = ((performance.now() - t0) / 1000).toFixed(1);
    const head = `${fmtInt(r.states)} distinct states, ${fmtInt(r.transitions)} transitions, ${secs} s. Bound: ${mcBound(m.config)}.`;
    if (r.violation) {
      const v = r.violation;
      $('#mcnote').textContent = `${KIND_NAMES[v.kind] || v.kind} broken in ${v.trace.length} step${v.trace.length === 1 ? '' : 's'}, the shortest path to it. ${v.detail}. ${head}`;
      $('#mctrace').innerHTML = v.trace.map((t) => `<li>${esc(t)}</li>`).join('');
      $('#mctrace').hidden = false;
    } else {
      $('#mcnote').textContent = r.complete
        ? `No violation in any reachable state. ${head}`
        : `No violation before the state limit. ${head}`;
    }
  } catch (err) {
    $('#mcnote').textContent = `The model checker stopped: ${err.message}`;
  } finally {
    btns.forEach((b) => { b.disabled = false; });
  }
}

// ---------------------------------------------------------------- search comparison

async function loadSearch() {
  let d;
  try {
    const r = await fetch('./search.json', { cache: 'no-cache' });
    if (!r.ok) throw new Error();
    d = await r.json();
  } catch {
    $('#search').hidden = true;
    return;
  }
  const strategies = ['random', 'swarm', 'pct', 'coverage'];
  $('#searchnote').textContent = `${d.trials} trials of ${fmtInt(d.budget)} runs per bug and strategy, in ${d.runner} on ${d.date}. Each cell is random / swarm / pct / coverage; the best is marked. A missed trial counts as ${fmtInt(d.budget + 1)}.`;
  const bugs = [...new Set(d.rows.map((r) => r.bug))];
  const rows = bugs.map((bug) => {
    const by = Object.fromEntries(d.rows.filter((r) => r.bug === bug).map((r) => [r.strategy, r]));
    const caught = strategies.map((s) => by[s].trials_caught);
    const first = strategies.map((s) => by[s].median_runs_to_first_catch ?? d.budget + 1);
    const best = (xs, better) => xs.map((x) => xs.every((y) => better(x, y) || x === y) && !xs.every((y) => y === x));
    const bc = best(caught, (a, b) => a >= b);
    const bf = best(first, (a, b) => a <= b);
    const cell = (xs, marks, f) => xs.map((x, i) => marks[i] ? `<b>${f(x)}</b>` : f(x)).join(' / ');
    return `<tr><td>${esc(bug)}</td><td>${cell(caught, bc, String)}</td><td>${cell(first, bf, (x) => x > d.budget ? 'miss' : fmtInt(x))}</td></tr>`;
  });
  $('#search tbody').innerHTML = rows.join('');
}

// ---------------------------------------------------------------- events

function bind() {
  $('#generate').onclick = generate;
  $('#hunt').onclick = hunt;
  $('#rerun').onclick = () => runScenario(S.scenario, { keepT: true });
  $('#clearfaults').onclick = () => runScenario({ ...S.scenario, faults: [] }, { keepT: true });
  $('#dice').onclick = () => { $('#seed').value = Math.floor(Math.random() * 100000); generate(); };
  $('#bug').onchange = updateBugNote;
  $('#seed').onkeydown = (e) => { if (e.key === 'Enter') generate(); };
  $('#shrink').onclick = doShrink;
  $('#replay').onclick = replay;
  $('#tofail').onclick = () => { play(false); jumpFail(); };
  $('#play').onclick = () => play(!S.playing);
  $('#back').onclick = () => { play(false); seekStep(S.idx - 1); };
  $('#fwd').onclick = () => { play(false); seekStep(S.idx + 1); };
  $('#speed').onchange = (e) => { S.speed = +e.target.value; };
  $('#zin').onclick = () => { S.zoomUs = Math.max(50_000, S.zoomUs / 2); drawHist(); };
  $('#zout').onclick = () => { S.zoomUs = Math.min(horizon(), S.zoomUs * 2); drawHist(); };

  $('#presets').innerHTML = PRESETS.map(([b, s]) => `<button type="button" data-bug="${b}" data-seed="${s}" aria-pressed="false" title="${esc(BUGS[b])}">${b} ${s}</button>`).join('');
  $('#presets').onclick = (e) => {
    const b = e.target.closest('button');
    if (b && !S.busy) loadPreset(b.dataset.bug, +b.dataset.seed);
  };
  $('#compare').onclick = compare;
  $('#story').onclick = (e) => {
    const li = e.target.closest('li[data-b]');
    if (!li || !S.beats) return;
    play(false);
    seek(S.beats[+li.dataset.b].t);
  };
  $('#share').onclick = shareLink;
  $('#gallery').onclick = (e) => {
    const b = e.target.closest('button[data-g]');
    if (b) openGallery(+b.dataset.g);
  };
  $('#mcbtns').onclick = (e) => {
    const b = e.target.closest('button[data-mc]');
    if (b) runMc(b.dataset.mc);
  };
  $('#rates').onclick = (e) => {
    const b = e.target.closest('button[data-preset]');
    if (!b || S.busy) return;
    const [bug, seed] = b.dataset.preset.split(':');
    $('#lab').scrollIntoView({ behavior: reduceMotion ? 'auto' : 'smooth' });
    loadPreset(bug, +seed);
  };

  $('#faults').onclick = (e) => {
    const del = e.target.closest('button[data-del]');
    if (del && !S.busy) {
      const fs = S.scenario.faults.filter((_, i) => i !== +del.dataset.del);
      runScenario({ ...S.scenario, faults: fs }, { keepT: true });
      return;
    }
    const t = e.target.closest('[data-t]');
    if (t) { play(false); seek(+t.dataset.t); }
  };
  $('#log').onclick = (e) => {
    const li = e.target.closest('li[data-step]');
    if (li) { play(false); seekStep(+li.dataset.step); }
  };

  const pick = (e) => {
    const g = e.target.closest('[data-node]');
    if (!g) return;
    S.sel = +g.dataset.node;
    drawCluster();
    $('#insname').textContent = nodeName(S.sel);
    $('#insbody').innerHTML = '<p class="hint">Reading node state.</p>';
    clearTimeout(inspectTimer);
    inspect();
    if (matchMedia('(max-width: 820px)').matches) $('#inspector').scrollIntoView({ behavior: reduceMotion ? 'auto' : 'smooth', block: 'nearest' });
  };
  $('#cluster').addEventListener('click', pick);
  $('#cluster').addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick(e); } });

  $('#insbody').onclick = (e) => {
    const b = e.target.closest('button[data-act]');
    if (!b || S.sel == null) return;
    const node = S.sel;
    const act = b.dataset.act;
    if (act === 'crash') inject({ kind: 'crash', node, disk: b.dataset.disk });
    else if (act === 'restart') inject({ kind: 'restart', node });
    else if (act === 'isolate') inject({ kind: 'isolate', node });
    else if (act === 'drift') inject({ kind: 'drift', node, ppm: 5000 });
    else if (act === 'step') inject({ kind: 'clock_step', node, us: -1000000 });
  };
  document.querySelector('.netbar').onclick = (e) => {
    const b = e.target.closest('button[data-net]');
    if (!b) return;
    const n = S.scenario.nodes;
    switch (b.dataset.net) {
      case 'heal': inject({ kind: 'heal' }); break;
      case 'split': {
        // A minority side starting at the selected node (or n0); the rest keep a majority.
        const minority = [...Array(Math.floor((n - 1) / 2)).keys()].map((i) => ((S.sel ?? 0) + i) % n);
        inject({ kind: 'partition', groups: [minority] });
        break;
      }
      case 'drop': inject({ kind: 'drop', ppm: 300000 }); break;
      case 'dup': inject({ kind: 'duplicate', ppm: 200000 }); break;
      case 'crash_leader': inject({ kind: 'crash_leader', disk: 'lose_unsynced' }); break;
      case 'isolate_leader': inject({ kind: 'isolate_leader' }); break;
      case 'deafen_leader': inject({ kind: 'deafen_leader' }); break;
      case 'transfer_leader': inject({ kind: 'transfer_leader', pick: 0 }); break;
    }
  };

  $('#hist').addEventListener('click', (e) => {
    const g = e.target.closest('[data-op]');
    if (g) { play(false); seek(S.ops[+g.dataset.op].call); }
  });
  $('#trace').addEventListener('click', (e) => {
    const li = e.target.closest('[data-op]');
    if (li) { play(false); seek(S.ops[+li.dataset.op].call); }
  });
  $('#keys').onclick = (e) => {
    const b = e.target.closest('button[data-key]');
    if (b) { S.key = b.dataset.key; renderKeys(); drawHist(); }
  };

  // Scrubbing on the seismograph.
  const cv = $('#seis');
  const tAt = (e) => {
    const r = cv.getBoundingClientRect();
    return ((e.clientX - r.left - 30) / (r.width - 38)) * horizon();
  };
  let dragging = false;
  cv.addEventListener('pointerdown', (e) => { dragging = true; cv.setPointerCapture(e.pointerId); play(false); seek(tAt(e)); });
  cv.addEventListener('pointermove', (e) => { if (dragging) seek(tAt(e)); });
  const up = () => { if (dragging) { dragging = false; renderTime(true); } };
  cv.addEventListener('pointerup', up);
  cv.addEventListener('pointercancel', up);

  document.addEventListener('keydown', (e) => {
    if (e.target.closest('input, select, textarea') || e.metaKey || e.ctrlKey) return;
    if (e.key === ' ' && !e.target.closest('button, [role="button"]')) { e.preventDefault(); play(!S.playing); }
    else if (e.key === 'ArrowRight') { e.preventDefault(); play(false); seekStep(S.idx + 1); }
    else if (e.key === 'ArrowLeft') { e.preventDefault(); play(false); seekStep(S.idx - 1); }
  });

  // Theme
  const root = document.documentElement;
  try { const saved = localStorage.getItem('fl-theme'); if (saved) root.dataset.theme = saved; } catch {}
  $('#theme').onclick = () => {
    const dark = root.dataset.theme ? root.dataset.theme === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches;
    root.dataset.theme = dark ? 'light' : 'dark';
    try { localStorage.setItem('fl-theme', root.dataset.theme); } catch {}
    redrawAll();
  };
  matchMedia('(prefers-color-scheme: dark)').addEventListener('change', redrawAll);
  new ResizeObserver(() => redrawAll()).observe($('#seis'));
  new ResizeObserver(() => drawHist()).observe($('#hist'));
}
function redrawAll() {
  if (!S.scenario) return;
  drawSeis(true);
  drawHist();
  drawCluster();
}

// ---------------------------------------------------------------- start

async function start() {
  const meta = await rpc('meta', {});
  $('#bug').innerHTML = '<option value="">None (correct build)</option>' + meta.bugs.map((b) => `<option value="${b}">${b}</option>`).join('');
  const p = new URLSearchParams(location.hash.slice(1));
  $('#seed').value = p.get('seed') ?? 5;
  $('#bug').value = p.has('seed') ? (p.get('bug') || '') : 'stale_leader_read';
  $('#profile').value = p.get('profile') || '';
  $('#protocol').value = p.get('protocol') || '';
  updateBugNote();
  S.speed = +$('#speed').value;
  bind();
  loadSweep();
  loadSearch();
  if (p.has('s')) {
    let sc = null;
    try { sc = await decode(p.get('s')); } catch { showError(new Error('this share link is damaged')); }
    if (sc) {
      $('#seed').value = sc.seed;
      $('#bug').value = (sc.bugs && sc.bugs[0]) || '';
      $('#protocol').value = sc.protocol || '';
      updateBugNote();
      await runScenario(sc);
      if (S.failT != null) jumpFail();
    }
  } else await generate();
  loadGallery();
}

// ---------------------------------------------------------------- sharing and the gallery

async function shareLink() {
  if (!S.scenario) return;
  const url = location.origin + location.pathname + '#s=' + (await encode(S.scenario));
  history.replaceState(null, '', url);
  let copied = false;
  try { await navigator.clipboard.writeText(url); copied = true; } catch { /* the address bar has it */ }
  $('#replaynote').textContent = `${copied ? 'Copied a link' : 'The address bar now holds a link'} that replays this exact run, faults included (${fmtInt(url.length)} characters).`;
}

let gallery = [];
async function loadGallery() {
  try {
    const r = await fetch('./gallery.json', { cache: 'no-cache' });
    if (!r.ok) throw new Error();
    gallery = await r.json();
  } catch {
    $('#gallery').closest('.gallerywrap').hidden = true;
    return;
  }
  $('#gallery').innerHTML = gallery.map((g, i) => `<li>
      <button type="button" data-g="${i}">
        <span class="gt">${esc(g.title)}</span>
        <span class="gs">${esc(g.story)}</span>
        <span class="gm mono">${esc(g.bug)} &middot; ${esc(KIND_NAMES[g.kind] || g.kind)} &middot; ${g.faults_before} to ${g.faults} faults <span class="gv" id="gv${i}">checking</span></span>
      </button></li>`).join('');
  // Every entry must still replay to the fingerprint it was published with.
  for (let i = 0; i < gallery.length; i++) {
    const g = gallery[i];
    let ok = false;
    try { ok = (await rpc('fingerprint', await decode(g.s))).fingerprint === g.fingerprint; } catch { ok = false; }
    const el = $('#gv' + i);
    el.textContent = ok ? 'replays exactly' : 'fingerprint changed';
    el.classList.toggle('bad', !ok);
  }
}

async function openGallery(i) {
  const g = gallery[i];
  if (!g || S.busy) return;
  const sc = await decode(g.s);
  $('#seed').value = sc.seed;
  $('#bug').value = g.bug;
  $('#profile').value = '';
  $('#protocol').value = sc.protocol || '';
  updateBugNote();
  $('#lab').scrollIntoView({ behavior: reduceMotion ? 'auto' : 'smooth' });
  await runScenario(sc);
  if (S.failT != null) jumpFail();
}
start().catch(showError);

// ---------------------------------------------------------------- check a pasted history

const SAMPLES = {
  stale: `{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :ok, :f :write, :value 1}
{:process 0, :type :invoke, :f :write, :value 2}
{:process 0, :type :ok, :f :write, :value 2}
{:process 1, :type :invoke, :f :read, :value nil}
{:process 1, :type :ok, :f :read, :value 1}`,
  good: `{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :info, :f :write, :value 1}
{:process 1, :type :invoke, :f :cas, :value [1 2]}
{:process 1, :type :ok, :f :cas, :value [1 2]}
{:process 2, :type :invoke, :f :read, :value nil}
{:process 2, :type :ok, :f :read, :value 2}`,
  txn: `{:process 0, :type :invoke, :f :txn, :value [[:r x nil] [:append x 1]]}
{:process 1, :type :invoke, :f :txn, :value [[:r x nil] [:append x 2]]}
{:process 0, :type :ok, :f :txn, :value [[:r x []] [:append x 1]]}
{:process 1, :type :ok, :f :txn, :value [[:r x []] [:append x 2]]}
{:process 2, :type :invoke, :f :txn, :value [[:r x nil]]}
{:process 2, :type :ok, :f :txn, :value [[:r x [1 2]]]}`,
};
const CK_MAX = 4 << 20;

function checkHtml(r, text) {
  const lines = text.split('\n');
  const at = (n) => lines[n - 1].trim();
  const row = (n, note = '', cls = '', end = 0, name = '') =>
    `<li class="${cls}"><span>${name || (n ? 'line ' + n : 'start')}</span><span>${esc(n ? at(n) : 'starting value')}${end ? '<br>' + esc(at(end)) : ''}${note ? '<br>' + esc(note) : ''}</span></li>`;
  if (r.anomalies) {
    const size = `${fmtInt(r.txns)} transactions, ${fmtInt(r.edges)} dependencies between them.`;
    if (r.verdict === 'ok') return `<h3>No mistake found</h3><p>${size}</p>`;
    return `<h3 class="bad">Wrong</h3><p>${size}</p>` + r.anomalies.map((a) =>
      `<p><b>${esc(a.name)}</b> (${fmtInt(a.count)} found): ${esc(a.detail)}</p><ol class="mono">${a.lines.map(([t, n, e]) => row(n, '', '', e, 'T' + t)).join('')}</ol>`).join('');
  }
  const size = `${fmtInt(r.ops)} operations on ${fmtInt(r.keys)} ${r.keys === 1 ? 'key' : 'keys'}, ${fmtInt(r.steps)} search steps.`;
  if (r.verdict === 'ok') return `<h3>Correct</h3><p>Some order explains every answer. ${size}</p>`;
  if (r.verdict === 'unknown') return `<h3>Undecided</h3><p>The search ran out of steps on ${esc(r.found.key)}. The command line tool allows more. ${size}</p>`;
  const tail = r.found.order.slice(-6);
  const core = !r.found.core ? '' : `<p>You only need to look at ${r.found.core.length === 1 ? 'this call' : `these ${r.found.core.length} calls`}. With ${r.found.core.length === 1 ? 'its answer' : 'their answers'}, the history is already wrong:</p>
    <ol class="mono">${r.found.core.map(([n, e]) => row(n, '', '', e)).join('')}</ol>`;
  return `<h3 class="bad">Wrong</h3><p>No order explains every answer for ${esc(r.found.key)}. ${size} ${tail.length ? 'The longest order that works ends like this, and the marked call does not fit:' : 'The marked call does not fit anywhere:'}</p>
    <ol class="mono">${tail.map(([n, v]) => row(n, 'value is now ' + (v == null ? 'nil' : v))).join('')}${row(r.found.stuck, 'cannot be explained', 'stuck', r.found.answer)}</ol>${core}`;
}

{
  const text = $('#cktext');
  const out = $('#ckout');
  const run = $('#ckrun');
  const check = async () => {
    const t = text.value;
    if (t.length > CK_MAX) { out.innerHTML = '<p>Over 4 MB. Use the command line tool for this one.</p>'; return; }
    run.disabled = true;
    out.innerHTML = '<p class="hint">Checking.</p>';
    try {
      const r = await rpc('check', { text: t, keyed: $('#ckkeyed').checked, initial: $('#ckinit').value.trim() || null });
      out.innerHTML = checkHtml(r, t);
    } catch (e) {
      out.innerHTML = `<h3>Could not read it</h3><p>${esc(e.message)}</p>`;
    }
    run.disabled = false;
  };
  run.addEventListener('click', check);
  document.querySelectorAll('[data-sample]').forEach((b) => b.addEventListener('click', () => {
    text.value = SAMPLES[b.dataset.sample];
    $('#ckkeyed').checked = false;
    $('#ckinit').value = '';
    check();
  }));
  $('#ckfile').addEventListener('change', async (e) => {
    const f = e.target.files[0];
    if (!f) return;
    if (f.size > CK_MAX) { out.innerHTML = '<p>Over 4 MB. Use the command line tool for this one.</p>'; return; }
    text.value = await f.text();
    check();
    e.target.value = '';
  });
  text.value = SAMPLES.stale;
}
