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

pub mod message;

use crate::bugs::Bug;
use crate::config::RaftConfig;
use crate::kv::{Command, Kv};
use crate::raft::log::{Entry, EntryData};
use crate::raft::message::{ClientReply, ClientRequest, Envelope, Reply};
use crate::raft::storage::DiskMode;
use crate::raft::{kv_digest, put, put_kv, Output, Role};
use crate::replica::Replica;
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
pub use message::{Msg, PaxosLog, Slot, SnapKv};
use std::collections::BTreeMap;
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
    snap_kv: Arc<Kv>,
    log: PaxosLog,
    syncs: u64,
}

#[derive(Clone, Debug)]
pub struct PaxosReplica {
    pub id: NodeId,
    cfg: RaftConfig,
    rng: Rng,
    now: u64,
    pub members: Vec<NodeId>,
    /// The highest ballot this acceptor has promised (and, as leader or candidate, its own).
    pub promised: u64,
    pub status: Status,
    /// Heard an Accept from the owner of `promised`.
    pub leader_known: bool,
    /// Every slot up to here is chosen, applied and compacted into `snap_kv`.
    pub snap: u64,
    snap_kv: Arc<Kv>,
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
    /// When this acceptor last took an Accept from its leader.
    contact: u64,
    syncs: u64,
    outbox: Vec<Output<Msg>>,
}

impl PaxosReplica {
    fn f(&self) -> usize {
        (self.members.len().max(1) - 1) / 2
    }

    /// The replica that owns ballot `b`.
    pub fn owner(&self, b: u64) -> Option<NodeId> {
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
        self.members
            .iter()
            .copied()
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

    /// Compact applied slots once enough of them sit above the snapshot.
    fn maybe_compact(&mut self) {
        let t = self.cfg.snapshot_threshold;
        if t == 0 || self.applied < self.snap + t {
            return;
        }
        let k = (self.applied - self.snap) as usize;
        Arc::make_mut(&mut self.log).drain(..k);
        self.snap = self.applied;
        self.snap_kv = Arc::new(self.kv.clone());
        self.sync();
        self.outbox.push(Output::Snapshot {
            index: self.snap,
            state: kv_digest(&self.kv),
        });
    }

    /// Adopt a snapshot of chosen slots up to `index`, if it is ahead of what is known chosen
    /// here. Slots past it stay: each is its own instance.
    fn install(&mut self, index: u64, kv: Arc<Kv>) {
        if index <= self.commit {
            return;
        }
        let drop = (index.min(self.last()) - self.snap) as usize;
        Arc::make_mut(&mut self.log).drain(..drop);
        self.snap = index;
        self.kv = (*kv).clone();
        self.snap_kv = kv;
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
            self.outbox.push(Output::Applied {
                index: s,
                term: e.term,
                digest: e.digest(),
            });
        }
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
        self.transfer = None;
        self.reset_timer();
    }

    // ----- phase 1 --------------------------------------------------------------------------

    /// Run phase 1 for the next ballot; `transfer`: because the leader sent `TimeoutNow`.
    fn campaign(&mut self, transfer: bool) {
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
        // Sticky leader (with `prevote` on, the Paxos form of Raft's section 4.2.3 rule): an
        // acceptor that heard its leader less than an election timeout ago ignores a Prepare.
        // A server that cannot hear would otherwise depose every leader, again and again.
        // Ignoring a Prepare is always safe; it only delays a ballot.
        // A sitting leader ignores it too: if it has lost its majority, CheckQuorum (when on)
        // or a higher ballot's Accept ends its reign instead.
        let heard_leader = self.status == Status::Follower
            && self.leader_known
            && self.now < self.contact + self.cfg.election_min_us;
        let sticky = self.cfg.prevote && !self.cfg.timeless && !transfer;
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
        let snap = (self.snap >= from).then(|| (self.snap, self.snap_kv.clone()));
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
        if self.status != Status::Candidate || ballot != self.promised || from != self.from {
            return;
        }
        // Bug: the slots after the snapshot are read as if they began at `from`.
        let snap = snap.filter(|_| !self.cfg.bugs.has(Bug::PaxosPromiseOffset));
        self.promises.insert(from_node, (snap, accepted));
        self.maybe_lead();
    }

    fn maybe_lead(&mut self) {
        if self.status != Status::Candidate || self.promises.len() < self.f() + 1 {
            return;
        }
        self.lead();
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
        if let Some((i, kv)) = newest {
            self.install(i, kv);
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
        let n = self.last();
        for m in self.others() {
            let from = if resend {
                self.acked.get(&m).copied().unwrap_or(0)
            } else {
                self.sent.get(&m).copied().unwrap_or(0)
            };
            let start = from.min(n) + 1;
            if start <= self.snap {
                // It needs a slot this leader has compacted: send the snapshot instead.
                self.sent.insert(m, self.snap);
                let msg = Msg::Snap {
                    ballot: self.promised,
                    index: self.snap,
                    kv: self.snap_kv.clone(),
                    commit: self.commit,
                };
                self.send(m, msg);
                continue;
            }
            let entries: Vec<Arc<Entry>> = self.log[(start - self.snap - 1) as usize..]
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
        self.learn(from_node, ballot, commit);
    }

    fn on_snap(&mut self, from_node: NodeId, ballot: u64, index: u64, kv: Arc<Kv>, commit: u64) {
        if !self.follow(from_node, ballot) {
            return;
        }
        self.install(index, kv);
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
        if self.status != Status::Leader || self.acked.get(&t).is_none_or(|&a| a < self.last()) {
            return false;
        }
        self.transfer = None;
        let ballot = self.promised;
        self.send(t, Msg::TimeoutNow { ballot });
        true
    }

    fn on_timeout_now(&mut self, ballot: u64) {
        if ballot == self.promised && self.status == Status::Follower {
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
            let hint = self
                .leader_known
                .then(|| self.owner(self.promised))
                .flatten();
            self.reply(req.client, req.seq, Reply::NotLeader(hint));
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
            snap_kv: Arc::new(Kv::default()),
            log: Arc::new(Vec::new()),
            syncs: 0,
        }
    }

    fn boot(id: NodeId, cfg: &RaftConfig, disk: PaxosDisk, rng: Rng, now: u64) -> PaxosReplica {
        let mut r = PaxosReplica {
            id,
            cfg: cfg.clone(),
            rng,
            now,
            members: disk.members,
            promised: disk.promised,
            status: Status::Follower,
            leader_known: false,
            snap: disk.snap,
            kv: (*disk.snap_kv).clone(),
            snap_kv: disk.snap_kv,
            log: disk.log,
            commit: disk.snap,
            applied: disk.snap,
            from: 0,
            promises: BTreeMap::new(),
            acked: BTreeMap::new(),
            sent: BTreeMap::new(),
            pending: BTreeMap::new(),
            deadline: u64::MAX,
            heartbeat: u64::MAX,
            heard: BTreeMap::new(),
            quorum_at: u64::MAX,
            transfer: None,
            transfer_deadline: 0,
            contact: 0,
            syncs: disk.syncs,
            outbox: Vec::new(),
        };
        if r.members.contains(&id) {
            r.reset_timer();
        }
        r
    }

    fn crash(self, mode: DiskMode, _rng: &mut Rng) -> PaxosDisk {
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
        PaxosDisk {
            members: self.members,
            promised,
            snap: self.snap,
            snap_kv: self.snap_kv,
            log: self.log,
            syncs: self.syncs,
        }
    }

    fn tick(&mut self, now: u64) {
        self.now = now;
        // Timeless (the model checker): every tick is a timeout.
        let due = |at: u64| self.cfg.timeless || now >= at;
        if !self.members.contains(&self.id) {
            return;
        }
        if self.status == Status::Leader {
            if self.transfer.is_some() && !self.cfg.timeless && now >= self.transfer_deadline {
                self.transfer = None;
            }
            if due(self.heartbeat) {
                self.broadcast_accept(true);
            }
            // A leader that no majority has answered for an election timeout stops leading. Its
            // Accepts may still be arriving (it may only have stopped hearing), and while they
            // do no acceptor would ever time out and start a new ballot.
            if now >= self.quorum_at {
                let window = self.cfg.election_min_us;
                let heard = 1 + self
                    .heard
                    .values()
                    .filter(|&&t| now.saturating_sub(t) < window)
                    .count();
                if heard <= self.f() && !self.cfg.bugs.has(Bug::NoCheckQuorum) {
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
                kv,
                commit,
            } => self.on_snap(from, ballot, index, kv, commit),
            Msg::Accept {
                ballot,
                start,
                entries,
                commit,
            } => self.on_accept(from, ballot, start, entries, commit),
            Msg::Accepted { ballot, upto } => self.on_accepted(from, ballot, upto),
            Msg::Nack { ballot, promised } => self.on_nack(ballot, promised),
        }
    }

    fn handle_client(&mut self, now: u64, req: ClientRequest) {
        self.now = now;
        self.on_request(req);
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
        Some((i, kv)) => {
            out.push(1);
            put(out, *i);
            put(out, kv_digest(kv));
        }
        None => out.push(0),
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

    /// Leaves out the clock, the timers, the RNG and the sync count.
    fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[self.id as usize]);
        put_members(out, perm, &self.members);
        put(out, self.promised);
        out.push(self.status as u8);
        out.push(self.leader_known as u8);
        put(out, self.snap);
        put(out, kv_digest(&self.snap_kv));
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
        // Only while a transfer waits, so states without transfers hash as before.
        if let Some(t) = self.transfer {
            out.push(perm[t as usize]);
        }
    }

    fn encode_disk(d: &PaxosDisk, perm: &[NodeId], out: &mut Vec<u8>) {
        put_members(out, perm, &d.members);
        put(out, d.promised);
        put(out, d.snap);
        put(out, kv_digest(&d.snap_kv));
        put_slots(out, &d.log);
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
                kv,
                commit,
            } => {
                out.push(5);
                put(out, *ballot);
                put(out, *index);
                put(out, kv_digest(kv));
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
            _ => format!(
                "n{i} times out and runs phase 1 for ballot {}",
                self.next_ballot()
            ),
        }
    }
}

#[cfg(test)]
mod tests;
