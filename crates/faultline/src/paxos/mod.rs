//! Multi-Paxos, after "Paxos Made Simple" (Lamport, 2001) and "Paxos Made Moderately Complex"
//! (van Renesse and Altinbuken, 2015), with a stable leader.
//!
//! The same state machine, client table and client protocol as the Raft and VR builds, so all
//! three run under one simulator and one set of checkers. What differs:
//!
//! - Ballots are numbers, and ballot `b` belongs to `members[b % n]`. A replica that hears
//!   nothing from a leader picks the next ballot it owns above every one it has promised, and runs
//!   phase 1 for every slot past what it knows is chosen, in one round.
//! - Every slot is its own Paxos instance. An acceptor keeps, per slot, the value it last
//!   accepted and the ballot it accepted it in. The new leader takes, per slot, the value with the
//!   highest ballot among a majority's promises, and proposes all of them again in its own ballot.
//!   There is no log matching: a follower may hold, below the leader's commit point, a value from
//!   an older ballot that was never chosen.
//! - So a follower learns that a slot is chosen only when it holds that slot's value in the
//!   ballot of the leader that says so (or in any later one). Holding *a* value is not enough.
//! - The promised ballot and the accepted slots are synced before every reply. Applied slots are
//!   compacted into a snapshot of the state machine, which is synced too; past it, what is
//!   chosen is not stored, and a restarted replica learns it again from the leader. A Promise
//!   from an acceptor that compacted slots the candidate lacks carries its snapshot, and a leader
//!   sends its snapshot to an acceptor that needs a compacted slot.
//! - A leader hands over by asking an acceptor that holds all its slots to run phase 1 at once.
//!   The transfer only starts an ordinary ballot early, so it needs no safety rule of its own.
//! - Reads go through the log like writes.
//! - A damaged slot and every slot after it are dropped on restart. The acceptor may have helped
//!   choose them, so until it holds them again it promises nothing and never campaigns.
//! - Membership changes (`paxos_alpha` > 0) are log entries. One chosen in slot `s` governs slots
//!   from `s + alpha` on, and a leader proposes slot `t` only once every slot up to `t - alpha` is
//!   chosen and applied, so it always knows which acceptors choose `t`. A change may replace any
//!   number of servers, so the old and new majorities need not overlap: before its first proposal
//!   in a slot the new acceptors choose, a leader runs phase 1 (in the same ballot) with a
//!   majority of them too. Ballots then belong to `b % paxos_owners`, fixed for good, because
//!   replicas may disagree about the members.

pub mod message;

use crate::bugs::Bug;
use crate::config::RaftConfig;
use crate::kv::{Command, Kv};
use crate::raft::log::{Entry, EntryData};
use crate::raft::message::{ClientReply, ClientRequest, Envelope, Reply};
use crate::raft::storage::DiskMode;
use crate::raft::{kv_digest, put, put_kv, ConfigChange, Output, Role};
use crate::replica::Replica;
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
pub use message::{Configs, Msg, PaxosLog, Slot, SnapKv, SnapState};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Follower,
    /// Running phase 1 for its own ballot.
    Candidate,
    Leader,
}

/// What an acceptor keeps across a crash: its promise and its accepted slots.
#[derive(Clone, Debug)]
pub struct PaxosDisk {
    members: Vec<NodeId>,
    promised: u64,
    snap: u64,
    snap_state: SnapState,
    log: PaxosLog,
    syncs: u64,
    /// The slot a disk fault damaged, not yet noticed.
    damaged: Option<u64>,
    /// See `PaxosReplica::lost`.
    lost: Option<(u64, u64)>,
}

#[derive(Clone, Debug)]
pub struct PaxosReplica {
    pub id: NodeId,
    cfg: RaftConfig,
    rng: Rng,
    now: u64,
    /// The newest configuration this replica has applied.
    pub members: Vec<NodeId>,
    /// The configurations that govern the slots past the commit point.
    configs: Configs,
    /// The highest ballot this acceptor has promised (and, as leader or candidate, its own).
    pub promised: u64,
    pub status: Status,
    /// Heard an Accept from the owner of `promised`.
    pub leader_known: bool,
    /// Every slot up to here is chosen, applied and compacted into `snap_state`.
    pub snap: u64,
    snap_state: SnapState,
    /// Slots `snap + 1` on.
    pub log: PaxosLog,
    /// Every slot up to here is chosen, and this replica holds its chosen value.
    pub commit: u64,
    pub applied: u64,
    pub kv: Kv,
    /// Candidate: phase 1 covers slots from here on; the promises so far.
    from: u64,
    promises: BTreeMap<NodeId, (SnapKv, Vec<Slot>)>,
    /// Leader: the highest slot each acceptor holds in this ballot, and the next slot to send.
    acked: BTreeMap<NodeId, u64>,
    /// Leader with membership changes on: the last slot proposed in this ballot; the acceptors
    /// that promised it and what they held past that slot; the slot phase 1 was last asked for;
    /// and the requests that wait for a free slot.
    proposed: u64,
    votes: BTreeMap<NodeId, BTreeMap<u64, Slot>>,
    asked: u64,
    waiting: VecDeque<ClientRequest>,
    /// Outside the configuration: the members that have said they know what this server knows.
    told: BTreeSet<NodeId>,
    sent: BTreeMap<NodeId, u64>,
    /// Leader: slot -> (client, seq) to answer once it executes.
    pending: BTreeMap<u64, (u32, u64)>,
    deadline: u64,
    heartbeat: u64,
    /// Leader: when each acceptor last answered in this ballot, and when to next check that a
    /// majority still answers (timed runs with the check on only).
    heard: BTreeMap<NodeId, u64>,
    quorum_at: u64,
    /// Leader: the acceptor to hand over to once it holds every slot, and when to give up.
    transfer: Option<NodeId>,
    transfer_deadline: u64,
    /// This acceptor lost slots up to here to a damaged disk, when it had promised this ballot,
    /// and does not hold them again yet.
    lost: Option<(u64, u64)>,
    /// When this acceptor last took an Accept from its leader.
    contact: u64,
    syncs: u64,
    outbox: Vec<Output<Msg>>,
}

impl PaxosReplica {
    fn f(&self) -> usize {
        (self.members.len().max(1) - 1) / 2
    }

    /// Membership changes are on.
    fn windowed(&self) -> bool {
        self.cfg.paxos_alpha > 0
    }

    /// The acceptors that choose slot `s`, which must lie past the commit point.
    fn config_at(&self, s: u64) -> &[NodeId] {
        self.configs
            .iter()
            .rev()
            .find(|(first, _)| *first <= s)
            .map_or(&[], |(_, m)| m)
    }

    /// `count` acceptors that choose slot `s` satisfy `has`: is that a majority?
    fn majority(&self, s: u64, has: impl Fn(NodeId) -> bool) -> bool {
        let c = self.config_at(s);
        c.iter().filter(|&&m| has(m)).count() * 2 > c.len()
    }

    /// Every acceptor of a slot past the commit point, as far as this replica knows.
    fn active(&self) -> Vec<NodeId> {
        let mut v: Vec<NodeId> = Vec::new();
        for (_, c) in self.configs.iter() {
            for &m in c {
                if !v.contains(&m) {
                    v.push(m);
                }
            }
        }
        v
    }

    /// May run phase 1: in a configuration it knows, or in one it accepted. A restarted acceptor
    /// forgets what was chosen past its snapshot, so the change that added it may be in its log
    /// alone. Running phase 1 is always safe.
    fn may_campaign(&self) -> bool {
        self.active().contains(&self.id)
            || self.windowed()
                && (self.commit.max(self.snap) + 1..=self.last()).any(|s| {
                    matches!(&self.slot(s).entry.data, EntryData::Config(m) if m.contains(&self.id))
                })
    }

    /// Forget configurations that govern only chosen slots.
    fn prune_configs(&mut self) {
        let next = self.commit + 1;
        while self.configs.len() > 1 && self.configs[1].0 <= next {
            Arc::make_mut(&mut self.configs).remove(0);
        }
    }

    /// The last slot this leader has proposed.
    fn top(&self) -> u64 {
        if self.windowed() {
            self.proposed
        } else {
            self.last()
        }
    }

    /// The replica that owns ballot `b`.
    pub fn owner(&self, b: u64) -> Option<NodeId> {
        if self.windowed() {
            return Some((b % self.cfg.paxos_owners as u64) as NodeId);
        }
        if self.members.is_empty() {
            None
        } else {
            Some(self.members[(b % self.members.len() as u64) as usize])
        }
    }

    /// The lowest ballot above `promised` that this replica owns.
    fn next_ballot(&self) -> u64 {
        let mut b = self.promised + 1;
        while self.owner(b) != Some(self.id) {
            b += 1;
        }
        b
    }

    /// The highest slot this replica holds.
    fn last(&self) -> u64 {
        self.snap + self.log.len() as u64
    }

    /// Slot `s`, which must lie in `snap + 1 ..= last()`.
    fn slot(&self, s: u64) -> &Slot {
        &self.log[(s - self.snap - 1) as usize]
    }

    fn send(&mut self, to: NodeId, msg: Msg) {
        self.outbox.push(Output::Send(Envelope {
            from: self.id,
            to,
            msg,
        }));
    }

    fn others(&self) -> Vec<NodeId> {
        self.active()
            .into_iter()
            .filter(|&m| m != self.id)
            .collect()
    }

    fn reset_timer(&mut self) {
        let t = self
            .rng
            .range(self.cfg.election_min_us, self.cfg.election_max_us);
        self.deadline = self.now + t;
    }

    fn reply(&mut self, client: u32, seq: u64, reply: Reply) {
        self.outbox.push(Output::Reply(ClientReply {
            client,
            seq,
            from: self.id,
            reply,
        }));
    }

    /// The promise or the slots changed: write them out before anything is sent.
    fn sync(&mut self) {
        self.syncs += 1;
    }

    /// The longest prefix in which every slot is known chosen here or was accepted in `ballot`.
    fn upto(&self, ballot: u64) -> u64 {
        let mut u = self.commit.min(self.last());
        while u < self.last() && self.slot(u + 1).ballot == ballot {
            u += 1;
        }
        u
    }

    /// The slots from `from` on, or from just past the snapshot if that is later.
    fn tail(&self, from: u64) -> Vec<Slot> {
        let start = (from.max(self.snap + 1) - self.snap - 1) as usize;
        self.log
            .get(start..)
            .map(<[Slot]>::to_vec)
            .unwrap_or_default()
    }

    /// The state machine and the configurations as of the last applied slot.
    fn state_now(&self) -> SnapState {
        SnapState {
            kv: Arc::new(self.kv.clone()),
            configs: self.configs.clone(),
        }
    }

    /// The lost slots are back. Every one that came back was accepted in the ballot promised at
    /// the damage or a later one, so it is at least as new as the one lost.
    fn check_repair(&mut self) {
        if self.lost.is_some_and(|(slot, _)| self.last() >= slot) {
            self.lost = None;
            self.sync();
        }
    }

    /// Compact applied slots once enough of them sit above the snapshot.
    fn maybe_compact(&mut self) {
        let t = self.cfg.snapshot_threshold;
        if t == 0 || self.applied < self.snap + t {
            return;
        }
        let k = (self.applied - self.snap) as usize;
        Arc::make_mut(&mut self.log).drain(..k);
        self.snap = self.applied;
        self.prune_configs();
        self.snap_state = self.state_now();
        self.sync();
        self.outbox.push(Output::Snapshot {
            index: self.snap,
            state: kv_digest(&self.kv),
        });
    }

    /// Adopt a snapshot of chosen slots up to `index`, if it is ahead of what is known chosen
    /// here. Slots past it stay: each is its own instance.
    fn install(&mut self, index: u64, state: SnapState) {
        if index <= self.commit {
            return;
        }
        let drop = (index.min(self.last()) - self.snap) as usize;
        Arc::make_mut(&mut self.log).drain(..drop);
        self.snap = index;
        self.kv = (*state.kv).clone();
        self.configs = state.configs.clone();
        self.told.clear();
        if let Some((_, m)) = self.configs.last() {
            self.members = m.clone();
        }
        self.snap_state = state;
        self.commit = index;
        self.applied = index;
        self.pending.retain(|&s, _| s > index);
        self.sync();
        self.outbox.push(Output::Snapshot {
            index,
            state: kv_digest(&self.kv),
        });
    }

    // ----- execution ------------------------------------------------------------------------

    fn execute(&mut self) {
        let dedup = !self.cfg.bugs.has(Bug::NoDedup);
        while self.applied < self.commit.min(self.last()) {
            let s = self.applied + 1;
            let e = self.slot(s).entry.clone();
            self.applied = s;
            if let EntryData::Cmd(c) = &e.data {
                let resp = self.kv.apply(c, dedup);
                if let Some((client, seq)) = self.pending.remove(&s) {
                    if self.status == Status::Leader && client == c.client && seq == c.seq {
                        self.reply(client, seq, Reply::Ok(resp));
                    }
                }
            }
            if let EntryData::Config(m) = &e.data {
                if self.windowed() {
                    Arc::make_mut(&mut self.configs).push((s + self.cfg.paxos_alpha, m.clone()));
                    self.members = m.clone();
                    self.told.clear();
                }
            }
            self.outbox.push(Output::Applied {
                index: s,
                term: e.term,
                digest: e.digest(),
            });
        }
        self.prune_configs();
        self.maybe_compact();
    }

    /// A higher ballot exists: follow it.
    fn step_down(&mut self, ballot: u64) {
        if ballot > self.promised {
            self.promised = ballot;
            self.sync();
            self.leader_known = false;
        }
        self.status = Status::Follower;
        self.promises.clear();
        self.acked.clear();
        self.sent.clear();
        self.pending.clear();
        self.votes.clear();
        self.waiting.clear();
        self.proposed = 0;
        self.asked = 0;
        self.transfer = None;
        self.reset_timer();
    }

    // ----- phase 1 --------------------------------------------------------------------------

    /// Run phase 1 for the next ballot; `transfer`: because the leader sent `TimeoutNow`.
    fn campaign(&mut self, transfer: bool) {
        if self.lost.is_some() {
            self.reset_timer();
            return;
        }
        let b = self.next_ballot();
        self.promised = b;
        self.sync();
        self.status = Status::Candidate;
        self.leader_known = false;
        self.transfer = None;
        self.pending.clear();
        self.acked.clear();
        self.sent.clear();
        self.from = self.commit + 1;
        self.promises.clear();
        let mine = self.tail(self.from);
        self.promises.insert(self.id, (None, mine));
        self.reset_timer();
        if transfer && self.cfg.bugs.has(Bug::PaxosTransferSkipsPhase1) {
            // Bug: the target holds all the leader had, so phase 1 "has nothing to learn". But
            // no acceptor has promised to ignore the old leader, which may still choose values.
            self.lead();
            return;
        }
        let from = self.from;
        for m in self.others() {
            self.send(
                m,
                Msg::Prepare {
                    ballot: b,
                    from,
                    transfer,
                },
            );
        }
        self.maybe_lead();
    }

    fn on_prepare(&mut self, from_node: NodeId, ballot: u64, from: u64, transfer: bool) {
        if self.lost.is_some() {
            // Its slots past the damage are gone, so its promise could hide a chosen value.
            return;
        }
        if self.windowed() && from <= self.applied && !self.active().contains(&from_node) {
            // A change it never heard of removed this server: it would ask forever.
            let msg = Msg::Chosen {
                index: self.applied,
                state: self.state_now(),
            };
            self.send(from_node, msg);
            return;
        }
        // Sticky leader (with `prevote` on, the Paxos form of Raft's section 4.2.3 rule): an
        // acceptor that heard its leader less than an election timeout ago ignores a Prepare.
        // A server that cannot hear would otherwise depose every leader, again and again.
        // Ignoring a Prepare is always safe; it only delays a ballot.
        // A sitting leader ignores it too: if it has lost its majority, CheckQuorum (when on)
        // or a higher ballot's Accept ends its reign instead.
        let heard_leader = self.status == Status::Follower
            && self.leader_known
            && self.now < self.contact + self.cfg.election_min_us;
        // Phase 1 of the ballot already promised (its leader needs this acceptor's slots, after a
        // membership change) deposes nobody.
        let again = self.windowed() && ballot == self.promised;
        let sticky = self.cfg.prevote && !self.cfg.timeless && !transfer && !again;
        if sticky && (heard_leader || self.status == Status::Leader) {
            return;
        }
        if ballot < self.promised
            || (ballot == self.promised && self.owner(ballot) == Some(self.id))
        {
            let promised = self.promised;
            self.send(from_node, Msg::Nack { ballot, promised });
            return;
        }
        if ballot > self.promised {
            // With `prevote` on, a promise does not restart the election timer. A candidate
            // that cannot hear (a deaf server) would otherwise keep the healthy acceptors from
            // ever timing out, as granted votes do in Raft without PreVote.
            let deadline = self.deadline;
            self.step_down(ballot);
            if self.cfg.prevote && !self.cfg.timeless {
                self.deadline = deadline;
            }
        }
        let snap = (self.snap >= from).then(|| (self.snap, self.snap_state.clone()));
        let accepted = self.tail(from);
        self.send(
            from_node,
            Msg::Promise {
                ballot,
                from,
                snap,
                accepted,
            },
        );
    }

    fn on_promise(
        &mut self,
        from_node: NodeId,
        ballot: u64,
        from: u64,
        snap: SnapKv,
        accepted: Vec<Slot>,
    ) {
        if self.windowed() && self.status == Status::Leader && ballot == self.promised {
            self.late_promise(from_node, from, snap, accepted);
            return;
        }
        if self.status != Status::Candidate || ballot != self.promised || from != self.from {
            return;
        }
        // Bug: the slots after the snapshot are read as if they began at `from`.
        let snap = snap.filter(|_| !self.cfg.bugs.has(Bug::PaxosPromiseOffset));
        self.promises.insert(from_node, (snap, accepted));
        self.maybe_lead();
    }

    fn maybe_lead(&mut self) {
        if self.status != Status::Candidate {
            return;
        }
        if self.windowed() {
            if self.majority(self.from, |m| self.promises.contains_key(&m)) {
                self.lead_window();
            }
            return;
        }
        if self.promises.len() < self.f() + 1 {
            return;
        }
        self.lead();
    }

    // ----- membership changes ---------------------------------------------------------------

    /// Phase 1 is done for the first open slot: lead, and propose slot by slot as the window and
    /// phase 1 allow.
    fn lead_window(&mut self) {
        let from = self.from;
        let promises = std::mem::take(&mut self.promises);
        let newest = promises
            .values()
            .filter_map(|(sn, _)| sn.clone())
            .max_by_key(|(i, _)| *i);
        if let Some((i, state)) = newest {
            self.install(i, state);
        }
        self.status = Status::Leader;
        self.leader_known = true;
        self.proposed = self.commit;
        self.asked = 0;
        self.votes.clear();
        for (m, (sn, v)) in promises {
            let held = self.held(from, &sn, v);
            self.votes.insert(m, held);
        }
        self.acked = BTreeMap::from([(self.id, self.proposed)]);
        self.sent = self
            .others()
            .into_iter()
            .map(|m| (m, self.proposed))
            .collect();
        self.heard.clear();
        self.quorum_at = if self.cfg.timeless || !self.cfg.vr_check_quorum {
            u64::MAX
        } else {
            self.now + self.cfg.election_min_us
        };
        self.heartbeat = self.now + self.cfg.heartbeat_us;
        self.extend();
    }

    /// The slots of a promise this leader has yet to propose in.
    fn held(&self, from: u64, snap: &SnapKv, accepted: Vec<Slot>) -> BTreeMap<u64, Slot> {
        let start = snap.as_ref().map_or(from, |(i, _)| i + 1);
        (start..)
            .zip(accepted)
            .filter(|(s, _)| *s > self.proposed)
            .collect()
    }

    /// A promise that reaches a leader: an acceptor that promised after the first majority, or
    /// one a membership change brought in.
    fn late_promise(&mut self, node: NodeId, from: u64, snap: SnapKv, accepted: Vec<Slot>) {
        if self.votes.contains_key(&node) {
            return;
        }
        if let Some((i, state)) = snap.clone() {
            self.install(i, state);
            if self.commit > self.proposed {
                self.proposed = self.commit;
                let p = self.proposed;
                self.acked.insert(self.id, p);
                for v in self.votes.values_mut() {
                    v.retain(|&s, _| s > p);
                }
            }
        }
        let held = self.held(from, &snap, accepted);
        self.votes.insert(node, held);
        self.extend();
    }

    /// Phase 1 of this ballot covers slot `t`: a majority of its acceptors have promised.
    fn ready(&self, t: u64) -> bool {
        if !self.config_at(t).contains(&self.id) {
            return false;
        }
        // Bug: the majority this leader was elected by is taken to speak for every later
        // configuration too.
        self.cfg.bugs.has(Bug::PaxosConfigSkipsPhase1)
            || self.majority(t, |m| self.votes.contains_key(&m))
    }

    /// Ask the acceptors of the next slot for the promises phase 1 lacks.
    fn ask(&mut self) {
        let t = self.proposed + 1;
        self.asked = t;
        let ballot = self.promised;
        for m in self.config_at(t).to_vec() {
            if m != self.id && !self.votes.contains_key(&m) {
                self.send(
                    m,
                    Msg::Prepare {
                        ballot,
                        from: t,
                        transfer: false,
                    },
                );
            }
        }
    }

    /// Put `entry` in the next slot, in this leader's ballot.
    fn place(&mut self, entry: Arc<Entry>) -> u64 {
        let t = self.proposed + 1;
        let i = (t - self.snap - 1) as usize;
        let slot = Slot {
            ballot: self.promised,
            entry,
        };
        let log = Arc::make_mut(&mut self.log);
        if i < log.len() {
            log[i] = slot;
        } else {
            log.push(slot);
        }
        self.proposed = t;
        self.acked.insert(self.id, t);
        for v in self.votes.values_mut() {
            v.remove(&t);
        }
        self.sync();
        t
    }

    /// Propose in every slot that is open: what phase 1 found there, then what clients wait for,
    /// then no-ops while a membership change waits for the slots before it.
    fn extend(&mut self) {
        let mut placed = false;
        while self.status == Status::Leader {
            let t = self.proposed + 1;
            if t > self.commit + self.cfg.paxos_alpha {
                break;
            }
            let last_first = self.configs.last().map_or(0, |(first, _)| *first);
            let found = self.votes.values().any(|v| !v.is_empty());
            if !self.ready(t) {
                let member = self.config_at(t).contains(&self.id);
                if member && self.asked != t {
                    self.ask();
                }
                break;
            }
            let pick = self
                .votes
                .values()
                .filter_map(|v| v.get(&t))
                .max_by_key(|x| x.ballot)
                .map(|x| x.entry.clone());
            let b = self.promised;
            if let Some(e) = pick {
                self.place(e);
            } else if let Some(req) = (!found).then(|| self.waiting.pop_front()).flatten() {
                let (client, seq) = (req.client, req.seq);
                let cmd = Command {
                    client,
                    seq,
                    op: req.op,
                    at: 0,
                };
                let n = self.place(Arc::new(Entry::new(b, EntryData::Cmd(cmd))));
                self.pending.insert(n, (client, seq));
            } else if found || t < last_first {
                self.place(Arc::new(Entry::new(b, EntryData::Noop)));
            } else {
                break;
            }
            placed = true;
        }
        if placed {
            self.broadcast_accept(false);
            self.advance_commit();
        }
    }

    fn on_chosen(&mut self, from: NodeId, index: u64, state: SnapState) {
        if index > self.commit {
            let b = self.promised;
            self.step_down(b);
            self.install(index, state);
        }
        // Ballot 0 belongs to no leader: it only says what this server knows.
        let upto = self.commit;
        self.send(from, Msg::Accepted { ballot: 0, upto });
    }

    /// A retired server still has members to tell. A change may be chosen while most of the
    /// servers it brings in have yet to hear of it; if the ones that know all retire or stop, the
    /// new members would wait for a leader forever.
    fn must_tell(&self) -> bool {
        self.windowed()
            && self.applied > 0
            && self
                .members
                .iter()
                .filter(|m| self.told.contains(m))
                .count()
                * 2
                <= self.members.len()
    }

    fn tell(&mut self) {
        let (index, state) = (self.applied, self.state_now());
        for m in self.members.clone() {
            if !self.told.contains(&m) {
                let state = state.clone();
                self.send(m, Msg::Chosen { index, state });
            }
        }
        self.reset_timer();
    }

    /// Where to send a client. A server outside the configuration hears no leader, so it names
    /// nobody and the client tries the servers in turn.
    fn hint(&self) -> Option<NodeId> {
        if self.windowed() && !self.active().contains(&self.id) {
            return None;
        }
        self.leader_known
            .then(|| self.owner(self.promised))
            .flatten()
    }

    /// A leader that a membership change left out hands over once a majority of the new
    /// acceptors hold every slot the old ones chose.
    fn maybe_hand_over(&mut self) {
        let next = self.commit + 1;
        if self.status != Status::Leader
            || self.proposed != self.commit
            || self.config_at(next).contains(&self.id)
            || !self.majority(next, |m| {
                self.acked.get(&m).is_some_and(|&a| a >= self.proposed)
            })
        {
            return;
        }
        let best = self
            .config_at(next)
            .iter()
            .copied()
            .find(|m| self.acked.get(m).is_some_and(|&a| a >= self.proposed));
        let ballot = self.promised;
        // A last heartbeat: the new acceptors learn that the change is chosen.
        self.broadcast_accept(true);
        if let Some(t) = best {
            self.send(t, Msg::TimeoutNow { ballot });
        }
        self.step_down(ballot);
        self.leader_known = false;
    }

    /// Phase 1 is done: adopt what the promises hold and start phase 2.
    fn lead(&mut self) {
        let b = self.promised;
        let from = self.from;
        // The newest snapshot a promise carries holds every slot up to it, chosen.
        let newest = self
            .promises
            .values()
            .filter_map(|(sn, _)| sn.clone())
            .max_by_key(|(i, _)| *i);
        if let Some((i, state)) = newest {
            self.install(i, state);
        }
        let base = self.commit.max(from - 1);
        // Each promise's slots start at `from`, or just past its own snapshot.
        let spans: Vec<(u64, &Vec<Slot>)> = self
            .promises
            .values()
            .map(|(sn, v)| (sn.as_ref().map_or(from, |(i, _)| i + 1), v))
            .collect();
        let top = spans
            .iter()
            .map(|(st, v)| st + v.len() as u64 - 1)
            .fold(base, u64::max);
        let at = |s: u64| {
            spans
                .iter()
                .filter(move |(st, v)| s >= *st && s < st + v.len() as u64)
                .map(move |(st, v)| &v[(s - st) as usize])
        };
        let mut merged: Vec<Slot> = Vec::with_capacity((top - base) as usize);
        for s in base + 1..=top {
            let pick = if self.cfg.bugs.has(Bug::PaxosFirstValue) {
                // Bug: take the value of the first acceptor (by id) that holds one, not the one
                // accepted in the highest ballot.
                at(s).next()
            } else {
                at(s).max_by_key(|x| x.ballot)
            };
            let entry = pick
                .expect("some promise covers every slot below the longest")
                .entry
                .clone();
            merged.push(Slot { ballot: b, entry });
        }
        let keep = (base - self.snap) as usize;
        let log = Arc::make_mut(&mut self.log);
        log.truncate(keep);
        log.extend(merged);
        self.sync();
        self.promises.clear();
        self.status = Status::Leader;
        self.leader_known = true;
        let n = self.last();
        self.acked = self.others().into_iter().map(|m| (m, 0)).collect();
        self.acked.insert(self.id, n);
        self.sent = self.others().into_iter().map(|m| (m, base)).collect();
        self.heard.clear();
        self.quorum_at = if self.cfg.timeless || !self.cfg.vr_check_quorum {
            u64::MAX
        } else {
            self.now + self.cfg.election_min_us
        };
        self.broadcast_accept(false);
        self.heartbeat = self.now + self.cfg.heartbeat_us;
        self.advance_commit();
    }

    // ----- phase 2 --------------------------------------------------------------------------

    fn broadcast_accept(&mut self, resend: bool) {
        let n = self.top();
        for m in self.others() {
            let from = if resend {
                // Or from lower, if it last reported less than it once did: a restarted acceptor
                // has forgotten which of its older slots were chosen.
                let acked = self.acked.get(&m).copied().unwrap_or(0);
                acked.min(self.sent.get(&m).copied().unwrap_or(0))
            } else {
                self.sent.get(&m).copied().unwrap_or(0)
            };
            let start = from.min(n) + 1;
            if self.windowed() && start == 1 && self.applied > 0 {
                // A newcomer starts from a snapshot, so that it knows, even after a restart, which
                // acceptors choose the slots it goes on to hold.
                self.sent.insert(m, self.applied);
                let msg = Msg::Snap {
                    ballot: self.promised,
                    index: self.applied,
                    state: self.state_now(),
                    commit: self.commit,
                };
                self.send(m, msg);
                continue;
            }
            if start <= self.snap {
                // It needs a slot this leader has compacted: send the snapshot instead.
                self.sent.insert(m, self.snap);
                let msg = Msg::Snap {
                    ballot: self.promised,
                    index: self.snap,
                    state: self.snap_state.clone(),
                    commit: self.commit,
                };
                self.send(m, msg);
                continue;
            }
            let entries: Vec<Arc<Entry>> = self.log
                [(start - self.snap - 1) as usize..(n - self.snap) as usize]
                .iter()
                .map(|s| s.entry.clone())
                .collect();
            if !resend && entries.is_empty() {
                continue;
            }
            self.sent.insert(m, n);
            let msg = Msg::Accept {
                ballot: self.promised,
                start,
                entries,
                commit: self.commit,
            };
            self.send(m, msg);
        }
        if resend {
            self.heartbeat = self.now + self.cfg.heartbeat_us;
        }
    }

    fn advance_commit(&mut self) {
        if self.windowed() {
            // One slot at a time: each may hold the configuration that chooses a later one.
            let before = self.commit;
            while self.commit < self.proposed {
                let t = self.commit + 1;
                if !self.majority(t, |m| self.acked.get(&m).is_some_and(|&a| a >= t)) {
                    break;
                }
                self.commit = t;
                self.execute();
            }
            if self.commit > before {
                self.extend();
            }
            self.maybe_hand_over();
            return;
        }
        let mut acks: Vec<u64> = self.acked.values().copied().collect();
        acks.sort_unstable_by(|a, b| b.cmp(a));
        let q = self.f() + 1;
        if acks.len() >= q {
            let c = acks[q - 1];
            if c > self.commit {
                self.commit = c;
                self.execute();
            }
        }
    }

    /// Phase 2 from `ballot`'s leader: refuse it if a higher ballot is promised, else follow it.
    fn follow(&mut self, from_node: NodeId, ballot: u64) -> bool {
        if ballot < self.promised {
            let promised = self.promised;
            self.send(from_node, Msg::Nack { ballot, promised });
            return false;
        }
        if ballot > self.promised || self.status != Status::Follower {
            self.step_down(ballot);
        }
        self.leader_known = true;
        self.contact = self.now;
        self.reset_timer();
        true
    }

    fn on_accept(
        &mut self,
        from_node: NodeId,
        ballot: u64,
        start: u64,
        entries: Vec<Arc<Entry>>,
        commit: u64,
    ) {
        if !self.follow(from_node, ballot) {
            return;
        }
        let end = start + entries.len() as u64 - 1;
        if start <= self.last() + 1 && !entries.is_empty() {
            let snap = self.snap;
            let log = Arc::make_mut(&mut self.log);
            for (k, entry) in entries.into_iter().enumerate() {
                let s = start + k as u64;
                if s <= snap {
                    continue; // already chosen and compacted here
                }
                let i = (s - snap - 1) as usize;
                let slot = Slot { ballot, entry };
                if i < log.len() {
                    log[i] = slot;
                } else {
                    log.push(slot);
                }
            }
            self.sync();
        }
        // A leader of a later ballot ran phase 1 without this acceptor, for every slot. `end` is
        // the last slot it had proposed, so nothing older was chosen past it, and what was lost
        // there does not matter.
        let past = |(_, at): (u64, u64)| ballot > at;
        if !self.windowed() && self.lost.is_some_and(past) && self.upto(ballot) >= end {
            self.lost = None;
            self.sync();
        }
        self.check_repair();
        self.learn(from_node, ballot, commit);
    }

    fn on_snap(
        &mut self,
        from_node: NodeId,
        ballot: u64,
        index: u64,
        state: SnapState,
        commit: u64,
    ) {
        if !self.follow(from_node, ballot) {
            return;
        }
        self.install(index, state);
        self.check_repair();
        self.learn(from_node, ballot, commit);
    }

    /// Apply what the leader says is chosen, as far as this acceptor holds it in that ballot,
    /// and answer.
    fn learn(&mut self, from_node: NodeId, ballot: u64, commit: u64) {
        let upto = self.upto(ballot);
        let known = if self.cfg.bugs.has(Bug::PaxosStaleLearn) {
            // Bug: any value held in a slot the leader says is chosen counts as the chosen one.
            commit.min(self.last())
        } else {
            commit.min(upto)
        };
        if known > self.commit {
            self.commit = known;
            self.execute();
        }
        self.send(from_node, Msg::Accepted { ballot, upto });
    }

    fn on_accepted(&mut self, from: NodeId, ballot: u64, upto: u64) {
        if self.windowed() && ballot == 0 {
            if upto >= self.applied && !self.may_campaign() {
                self.told.insert(from);
            }
            return;
        }
        if self.status != Status::Leader || ballot != self.promised {
            return;
        }
        self.heard.insert(from, self.now);
        let a = self.acked.entry(from).or_insert(0);
        *a = (*a).max(upto);
        self.sent.insert(from, upto);
        self.advance_commit();
        self.maybe_timeout_now();
    }

    /// Send `TimeoutNow` to the transfer target once it holds every slot this leader does; true
    /// if sent. The leader keeps serving until a higher ballot reaches it.
    fn maybe_timeout_now(&mut self) -> bool {
        let Some(t) = self.transfer else {
            return false;
        };
        if self.status != Status::Leader || self.acked.get(&t).is_none_or(|&a| a < self.top()) {
            return false;
        }
        self.transfer = None;
        let ballot = self.promised;
        self.send(t, Msg::TimeoutNow { ballot });
        true
    }

    fn on_timeout_now(&mut self, ballot: u64) {
        let member = !self.windowed() || self.may_campaign();
        if ballot == self.promised && self.status == Status::Follower && member {
            self.campaign(true);
        }
    }

    fn on_nack(&mut self, ballot: u64, promised: u64) {
        if ballot == self.promised && promised > self.promised {
            self.step_down(promised);
        }
    }

    fn on_request(&mut self, req: ClientRequest) {
        if self.status != Status::Leader {
            let hint = self.hint();
            self.reply(req.client, req.seq, Reply::NotLeader(hint));
            return;
        }
        if self.windowed() {
            self.waiting.retain(|w| w.client != req.client);
            self.waiting.push_back(req);
            self.extend();
            return;
        }
        let cmd = Command {
            client: req.client,
            seq: req.seq,
            op: req.op,
            at: 0,
        };
        let b = self.promised;
        Arc::make_mut(&mut self.log).push(Slot {
            ballot: b,
            entry: Arc::new(Entry::new(b, EntryData::Cmd(cmd))),
        });
        self.sync();
        let n = self.last();
        self.pending.insert(n, (req.client, req.seq));
        self.acked.insert(self.id, n);
        self.broadcast_accept(false);
        self.advance_commit();
    }
}

impl Replica for PaxosReplica {
    type Msg = Msg;
    type Disk = PaxosDisk;

    fn fresh_disk(_id: NodeId, initial: &[NodeId]) -> PaxosDisk {
        PaxosDisk {
            members: initial.to_vec(),
            promised: 0,
            snap: 0,
            snap_state: SnapState {
                kv: Arc::new(Kv::default()),
                configs: Arc::new(vec![(0, initial.to_vec())]),
            },
            log: Arc::new(Vec::new()),
            syncs: 0,
            damaged: None,
            lost: None,
        }
    }

    fn boot(id: NodeId, cfg: &RaftConfig, disk: PaxosDisk, rng: Rng, now: u64) -> PaxosReplica {
        let mut r = PaxosReplica {
            id,
            cfg: cfg.clone(),
            rng,
            now,
            members: disk
                .snap_state
                .configs
                .last()
                .map_or(disk.members, |(_, m)| m.clone()),
            configs: disk.snap_state.configs.clone(),
            promised: disk.promised,
            status: Status::Follower,
            leader_known: false,
            snap: disk.snap,
            kv: (*disk.snap_state.kv).clone(),
            snap_state: disk.snap_state,
            log: disk.log,
            commit: disk.snap,
            applied: disk.snap,
            from: 0,
            promises: BTreeMap::new(),
            acked: BTreeMap::new(),
            proposed: 0,
            votes: BTreeMap::new(),
            asked: 0,
            waiting: VecDeque::new(),
            told: BTreeSet::new(),
            sent: BTreeMap::new(),
            pending: BTreeMap::new(),
            deadline: u64::MAX,
            heartbeat: u64::MAX,
            heard: BTreeMap::new(),
            quorum_at: u64::MAX,
            transfer: None,
            transfer_deadline: 0,
            lost: disk.lost,
            contact: 0,
            syncs: disk.syncs,
            outbox: Vec::new(),
        };
        if let Some(i) = disk.damaged.filter(|&i| i > r.snap && i <= r.last()) {
            // Bug: the rest of the log is trusted as if nothing had been there.
            if !r.cfg.bugs.has(Bug::PaxosDamagedPromises) {
                let slot = r.last().max(r.lost.map_or(0, |(s, _)| s));
                r.lost = Some((slot, r.promised));
            }
            let keep = (i - r.snap - 1) as usize;
            Arc::make_mut(&mut r.log).truncate(keep);
            r.sync();
        }
        if r.may_campaign() || r.must_tell() {
            r.reset_timer();
        }
        r
    }

    fn crash(self, mode: DiskMode, rng: &mut Rng) -> PaxosDisk {
        if mode == DiskMode::Wipe {
            return PaxosReplica::fresh_disk(self.id, &self.members);
        }
        let promised = if self.cfg.bugs.has(Bug::PaxosForgetPromise) {
            // Bug: only accepted slots are written out; the promise lives in memory, so after a
            // restart it falls back to the highest ballot the acceptor accepted a value in.
            self.log.iter().map(|s| s.ballot).max().unwrap_or(0)
        } else {
            self.promised
        };
        let damaged = (mode == DiskMode::Corrupt && !self.log.is_empty())
            .then(|| self.snap + 1 + rng.below(self.log.len() as u64));
        PaxosDisk {
            damaged,
            lost: self.lost,
            members: self.members,
            promised,
            snap: self.snap,
            snap_state: self.snap_state,
            log: self.log,
            syncs: self.syncs,
        }
    }

    fn tick(&mut self, now: u64) {
        self.now = now;
        // Timeless (the model checker): every tick is a timeout.
        let due = |at: u64| self.cfg.timeless || now >= at;
        if self.status != Status::Leader && !self.may_campaign() {
            if due(self.deadline) && self.must_tell() {
                self.tell();
            }
            return;
        }
        if self.status == Status::Leader {
            if self.transfer.is_some() && !self.cfg.timeless && now >= self.transfer_deadline {
                self.transfer = None;
            }
            if due(self.heartbeat) {
                if self.windowed() && self.asked == self.proposed + 1 && !self.ready(self.asked) {
                    self.ask();
                }
                self.broadcast_accept(true);
            }
            // A leader that no majority has answered for an election timeout stops leading. Its
            // Accepts may still be arriving (it may only have stopped hearing), and while they
            // do no acceptor would ever time out and start a new ballot.
            if now >= self.quorum_at {
                let window = self.cfg.election_min_us;
                let fresh = |t: &u64| now.saturating_sub(*t) < window;
                let lost = if self.windowed() {
                    !self.majority(self.commit + 1, |m| {
                        m == self.id || self.heard.get(&m).is_some_and(fresh)
                    })
                } else {
                    self.heard.values().filter(|t| fresh(t)).count() < self.f()
                };
                if lost && !self.cfg.bugs.has(Bug::NoCheckQuorum) {
                    let b = self.promised;
                    self.step_down(b);
                    self.leader_known = false;
                    self.quorum_at = u64::MAX;
                } else {
                    self.quorum_at = now + window;
                }
            }
        } else if due(self.deadline) {
            self.campaign(false);
        }
    }

    fn handle_message(&mut self, now: u64, env: Envelope<Msg>) {
        self.now = now;
        let from = env.from;
        match env.msg {
            Msg::Prepare {
                ballot,
                from: f,
                transfer,
            } => self.on_prepare(from, ballot, f, transfer),
            Msg::TimeoutNow { ballot } => self.on_timeout_now(ballot),
            Msg::Promise {
                ballot,
                from: f,
                snap,
                accepted,
            } => self.on_promise(from, ballot, f, snap, accepted),
            Msg::Snap {
                ballot,
                index,
                state,
                commit,
            } => self.on_snap(from, ballot, index, state, commit),
            Msg::Accept {
                ballot,
                start,
                entries,
                commit,
            } => self.on_accept(from, ballot, start, entries, commit),
            Msg::Accepted { ballot, upto } => self.on_accepted(from, ballot, upto),
            Msg::Nack { ballot, promised } => self.on_nack(ballot, promised),
            Msg::Chosen { index, state } => self.on_chosen(from, index, state),
        }
    }

    fn handle_client(&mut self, now: u64, req: ClientRequest) {
        self.now = now;
        self.on_request(req);
    }

    fn propose_config(&mut self, now: u64, change: ConfigChange) -> Result<Index, &'static str> {
        self.now = now;
        if !self.windowed() {
            return Err("membership changes are not supported");
        }
        if self.status != Status::Leader {
            return Err("not the leader");
        }
        let mut next = self.members.clone();
        match change {
            ConfigChange::Add(n) if next.contains(&n) => return Err("already a member"),
            ConfigChange::Add(n) => next.push(n),
            ConfigChange::Remove(n) if !next.contains(&n) => return Err("not a member"),
            ConfigChange::Remove(_) if next.len() == 1 => {
                return Err("cannot remove the last member")
            }
            ConfigChange::Remove(n) => next.retain(|&m| m != n),
            ConfigChange::Replace(mask) => next = ConfigChange::members(mask),
        }
        next.sort_unstable();
        let mut now_members = self.members.clone();
        now_members.sort_unstable();
        if next.is_empty() || next == now_members {
            return Err("not a change");
        }
        let in_log = (self.commit + 1..=self.proposed)
            .any(|s| matches!(self.slot(s).entry.data, EntryData::Config(_)));
        if in_log || self.configs.len() > 1 {
            return Err("a membership change is in progress");
        }
        let t = self.proposed + 1;
        if t > self.commit + self.cfg.paxos_alpha
            || !self.ready(t)
            || self.votes.values().any(|v| !v.is_empty())
        {
            return Err("no slot is open");
        }
        let b = self.promised;
        self.place(Arc::new(Entry::new(b, EntryData::Config(next))));
        self.broadcast_accept(false);
        self.advance_commit();
        Ok(t)
    }

    fn quorum_sets(&self) -> Vec<Vec<NodeId>> {
        self.configs.iter().map(|(_, m)| m.clone()).collect()
    }

    fn transfer_leadership(&mut self, now: u64, target: NodeId) -> Result<(), &'static str> {
        self.now = now;
        if self.status != Status::Leader {
            return Err("not the leader");
        }
        if target == self.id || !self.members.contains(&target) {
            return Err("not another acceptor");
        }
        self.transfer = Some(target);
        self.transfer_deadline = now + self.cfg.election_max_us;
        self.maybe_timeout_now();
        Ok(())
    }

    fn next_deadline(&self) -> u64 {
        if self.status == Status::Leader {
            self.heartbeat.min(self.quorum_at)
        } else if self.windowed() && !self.may_campaign() {
            // A server outside every configuration it knows never campaigns.
            if self.must_tell() {
                self.deadline
            } else {
                u64::MAX
            }
        } else {
            self.deadline
        }
    }

    fn take_outbox(&mut self) -> Vec<Output<Msg>> {
        std::mem::take(&mut self.outbox)
    }

    fn role(&self) -> Role {
        match self.status {
            Status::Leader => Role::Leader,
            Status::Candidate => Role::Candidate,
            Status::Follower => Role::Follower,
        }
    }
    fn term(&self) -> Term {
        self.promised
    }
    fn commit(&self) -> Index {
        self.commit
    }
    fn applied(&self) -> Index {
        self.applied
    }
    fn last_index(&self) -> Index {
        self.last()
    }
    fn snap_index(&self) -> Index {
        self.snap
    }
    fn members(&self) -> &[NodeId] {
        &self.members
    }
    fn voted_for(&self) -> Option<NodeId> {
        None
    }
    fn leader(&self) -> Option<NodeId> {
        match self.status {
            Status::Leader => Some(self.id),
            Status::Candidate => None,
            Status::Follower => self
                .leader_known
                .then(|| self.owner(self.promised))
                .flatten(),
        }
    }
    fn unsynced(&self) -> bool {
        false
    }
    fn syncs(&self) -> u64 {
        self.syncs
    }
    /// Status, and whether the slot past the commit point still holds a value from an older
    /// ballot than the one promised (a value a new leader may yet replace).
    fn coverage_extra(&self) -> Option<u8> {
        let stale = self.commit < self.last() && self.slot(self.commit + 1).ballot < self.promised;
        Some(self.status as u8 | (stale as u8) << 2 | (self.leader_known as u8) << 3)
    }
    /// Waiting for slots a damaged disk lost: it cannot count toward phase 1.
    fn lost_state(&self) -> bool {
        self.lost.is_some()
    }
    fn disk_lost(d: &PaxosDisk) -> bool {
        d.lost.is_some() || d.damaged.is_some()
    }
    fn disk_damage(d: &PaxosDisk) -> Option<Index> {
        d.damaged
    }
    fn disk_summary(d: &PaxosDisk) -> (Term, Index, Index, u64) {
        (d.promised, d.snap + d.log.len() as u64, d.snap, d.syncs)
    }
}

// ----- model checking -----------------------------------------------------------------------

fn put_slots(out: &mut Vec<u8>, slots: &[Slot]) {
    put(out, slots.len() as u64);
    for s in slots {
        put(out, s.ballot);
        put(out, s.entry.digest());
    }
}

fn put_snap(out: &mut Vec<u8>, snap: &SnapKv) {
    match snap {
        Some((i, state)) => {
            out.push(1);
            put(out, *i);
            put(out, kv_digest(&state.kv));
            put_configs(out, &state.configs);
        }
        None => out.push(0),
    }
}

/// Nothing while no slots are lost, so states without damage hash as before.
fn put_lost(out: &mut Vec<u8>, lost: Option<(u64, u64)>) {
    if let Some((slot, ballot)) = lost {
        out.push(0xF6);
        put(out, slot);
        put(out, ballot);
    }
}

/// Nothing for the first configuration alone, so states without membership changes hash as
/// before. Node ids are never renamed here (Paxos states are not symmetric).
fn put_configs(out: &mut Vec<u8>, configs: &Configs) {
    if configs.len() == 1 && configs[0].0 == 0 {
        return;
    }
    out.push(configs.len() as u8);
    for (first, m) in configs.iter() {
        put(out, *first);
        out.push(m.len() as u8);
        out.extend(m.iter().copied());
    }
}

fn put_entries(out: &mut Vec<u8>, entries: &[Arc<Entry>]) {
    put(out, entries.len() as u64);
    for e in entries {
        put(out, e.digest());
    }
}

fn put_members(out: &mut Vec<u8>, perm: &[NodeId], members: &[NodeId]) {
    // In order: the order decides who owns each ballot.
    out.push(members.len() as u8);
    out.extend(members.iter().map(|&m| perm[m as usize]));
}

impl crate::mc::Checkable for PaxosReplica {
    const SYMMETRIC: bool = false;
    const TERM: &'static str = "ballot";
    const CHECK_COMPLETENESS: bool = true;

    fn entry_digest(&self, index: Index) -> Option<u64> {
        let i = index.checked_sub(self.snap + 1)? as usize;
        self.log.get(i).map(|s| s.entry.digest())
    }

    /// With membership changes a leader has run phase 1 only for the slots it has proposed.
    fn complete_to(&self) -> Index {
        if self.windowed() {
            self.proposed
        } else {
            Index::MAX
        }
    }

    /// Leaves out the clock, the timers, the RNG and the sync count.
    fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[self.id as usize]);
        put_members(out, perm, &self.members);
        put(out, self.promised);
        out.push(self.status as u8);
        out.push(self.leader_known as u8);
        put(out, self.snap);
        put(out, kv_digest(&self.snap_state.kv));
        put_configs(out, &self.snap_state.configs);
        put_slots(out, &self.log);
        put(out, self.commit);
        put(out, self.applied);
        put_kv(out, &self.kv);
        put(out, self.from);
        let mut ps: Vec<(u8, &(SnapKv, Vec<Slot>))> = self
            .promises
            .iter()
            .map(|(&k, v)| (perm[k as usize], v))
            .collect();
        ps.sort_unstable_by_key(|(k, _)| *k);
        out.push(ps.len() as u8);
        for (k, (sn, v)) in ps {
            out.push(k);
            put_snap(out, sn);
            put_slots(out, v);
        }
        let ids = |out: &mut Vec<u8>, m: &BTreeMap<NodeId, u64>| {
            let mut v: Vec<(u8, u64)> = m.iter().map(|(&k, &x)| (perm[k as usize], x)).collect();
            v.sort_unstable();
            out.push(v.len() as u8);
            for (k, x) in v {
                out.push(k);
                put(out, x);
            }
        };
        ids(out, &self.acked);
        ids(out, &self.sent);
        put(out, self.pending.len() as u64);
        for (s, (c, q)) in &self.pending {
            put(out, *s);
            put(out, *c as u64);
            put(out, *q);
        }
        put_lost(out, self.lost);
        if self.windowed() {
            put_configs(out, &self.configs);
            put(out, self.proposed);
            put(out, self.asked);
            out.push(self.votes.len() as u8);
            for (m, held) in &self.votes {
                out.push(*m);
                put(out, held.len() as u64);
                for (s, x) in held {
                    put(out, *s);
                    put(out, x.ballot);
                    put(out, x.entry.digest());
                }
            }
            out.push(self.told.len() as u8);
            out.extend(self.told.iter().copied());
            out.push(self.waiting.len() as u8);
            for w in &self.waiting {
                put(out, w.client as u64);
                put(out, w.seq);
            }
        }
        // Only while a transfer waits, so states without transfers hash as before.
        if let Some(t) = self.transfer {
            out.push(perm[t as usize]);
        }
    }

    fn encode_disk(d: &PaxosDisk, perm: &[NodeId], out: &mut Vec<u8>) {
        put_members(out, perm, &d.members);
        put(out, d.promised);
        put(out, d.snap);
        put(out, kv_digest(&d.snap_state.kv));
        put_configs(out, &d.snap_state.configs);
        put_slots(out, &d.log);
        put_lost(out, d.lost);
        if let Some(i) = d.damaged {
            out.push(0xF5);
            put(out, i);
        }
    }

    fn damageable(d: &PaxosDisk) -> std::ops::Range<u64> {
        if d.damaged.is_some() {
            return 0..0;
        }
        d.snap + 1..d.snap + d.log.len() as u64 + 1
    }

    fn damage(d: &mut PaxosDisk, i: u64) {
        d.damaged = Some(i);
    }

    fn encode_msg(env: &Envelope<Msg>, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[env.from as usize]);
        out.push(perm[env.to as usize]);
        match &env.msg {
            Msg::Prepare {
                ballot,
                from,
                transfer,
            } => {
                out.push(0);
                put(out, *ballot);
                put(out, *from);
                if *transfer {
                    out.push(1);
                }
            }
            Msg::Chosen { index, state } => {
                out.push(7);
                put(out, *index);
                put(out, kv_digest(&state.kv));
                put_configs(out, &state.configs);
            }
            Msg::TimeoutNow { ballot } => {
                out.push(6);
                put(out, *ballot);
            }
            Msg::Promise {
                ballot,
                from,
                snap,
                accepted,
            } => {
                out.push(1);
                put(out, *ballot);
                put(out, *from);
                put_snap(out, snap);
                put_slots(out, accepted);
            }
            Msg::Snap {
                ballot,
                index,
                state,
                commit,
            } => {
                out.push(5);
                put(out, *ballot);
                put(out, *index);
                put(out, kv_digest(&state.kv));
                put_configs(out, &state.configs);
                put(out, *commit);
            }
            Msg::Accept {
                ballot,
                start,
                entries,
                commit,
            } => {
                out.push(2);
                put(out, *ballot);
                put(out, *start);
                put_entries(out, entries);
                put(out, *commit);
            }
            Msg::Accepted { ballot, upto } => {
                out.push(3);
                put(out, *ballot);
                put(out, *upto);
            }
            Msg::Nack { ballot, promised } => {
                out.push(4);
                put(out, *ballot);
                put(out, *promised);
            }
        }
    }

    fn signature(&self) -> [u64; 7] {
        [
            3,
            self.status as u64,
            self.promised,
            self.commit,
            self.last(),
            self.applied,
            self.leader_known as u64,
        ]
    }

    fn disk_signature(d: &PaxosDisk) -> [u64; 7] {
        [1, d.promised, d.snap + d.log.len() as u64, d.snap, 0, 0, 0]
    }

    fn describe_restart(i: NodeId) -> String {
        format!("n{i} restarts with its promise and accepted slots")
    }

    fn describe_timeout(&self, i: NodeId) -> String {
        match self.status {
            Status::Leader => format!(
                "n{i} (leader, ballot {}) resends what each acceptor lacks",
                self.promised
            ),
            _ if !self.may_campaign() => format!("n{i} tells the members what it knows"),
            _ => format!(
                "n{i} times out and runs phase 1 for ballot {}",
                self.next_ballot()
            ),
        }
    }
}

#[cfg(test)]
mod tests;
