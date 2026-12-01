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
//! - The promised ballot and the accepted slots are synced before every reply; what is chosen is
//!   not stored, and a restarted replica learns it again from the leader.
//! - Reads go through the log like writes.

pub mod message;

use crate::bugs::Bug;
use crate::config::RaftConfig;
use crate::kv::{Command, Kv};
use crate::raft::log::{Entry, EntryData};
use crate::raft::message::{ClientReply, ClientRequest, Envelope, Reply};
use crate::raft::storage::DiskMode;
use crate::raft::{put, put_kv, Output, Role};
use crate::replica::Replica;
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
pub use message::{Msg, PaxosLog, Slot};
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
    pub log: PaxosLog,
    /// Every slot up to here is chosen, and this replica holds its chosen value.
    pub commit: u64,
    pub applied: u64,
    pub kv: Kv,
    /// Candidate: phase 1 covers slots from here on; the promises so far.
    from: u64,
    promises: BTreeMap<NodeId, Vec<Slot>>,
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

    fn len(&self) -> u64 {
        self.log.len() as u64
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
        let mut u = self.commit.min(self.len());
        while u < self.len() && self.log[u as usize].ballot == ballot {
            u += 1;
        }
        u
    }

    fn tail(&self, from: u64) -> Vec<Slot> {
        let start = (from.max(1) - 1) as usize;
        self.log
            .get(start..)
            .map(<[Slot]>::to_vec)
            .unwrap_or_default()
    }

    // ----- execution ------------------------------------------------------------------------

    fn execute(&mut self) {
        let dedup = !self.cfg.bugs.has(Bug::NoDedup);
        while self.applied < self.commit.min(self.len()) {
            let s = self.applied + 1;
            let e = self.log[(s - 1) as usize].entry.clone();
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
        self.reset_timer();
    }

    // ----- phase 1 --------------------------------------------------------------------------

    fn campaign(&mut self) {
        let b = self.next_ballot();
        self.promised = b;
        self.sync();
        self.status = Status::Candidate;
        self.leader_known = false;
        self.pending.clear();
        self.acked.clear();
        self.sent.clear();
        self.from = self.commit + 1;
        self.promises.clear();
        let mine = self.tail(self.from);
        self.promises.insert(self.id, mine);
        self.reset_timer();
        let from = self.from;
        for m in self.others() {
            self.send(m, Msg::Prepare { ballot: b, from });
        }
        self.maybe_lead();
    }

    fn on_prepare(&mut self, from_node: NodeId, ballot: u64, from: u64) {
        // Sticky leader (with `prevote` on, the Paxos form of Raft's section 4.2.3 rule): an
        // acceptor that heard its leader less than an election timeout ago ignores a Prepare.
        // A server that cannot hear would otherwise depose every leader, again and again.
        // Ignoring a Prepare is always safe; it only delays a ballot.
        // A sitting leader ignores it too: if it has lost its majority, CheckQuorum (when on)
        // or a higher ballot's Accept ends its reign instead.
        let heard_leader = self.status == Status::Follower
            && self.leader_known
            && self.now < self.contact + self.cfg.election_min_us;
        if self.cfg.prevote && !self.cfg.timeless && (heard_leader || self.status == Status::Leader)
        {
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
            self.step_down(ballot);
        }
        let accepted = self.tail(from);
        self.send(
            from_node,
            Msg::Promise {
                ballot,
                from,
                accepted,
            },
        );
    }

    fn on_promise(&mut self, from_node: NodeId, ballot: u64, from: u64, accepted: Vec<Slot>) {
        if self.status != Status::Candidate || ballot != self.promised || from != self.from {
            return;
        }
        self.promises.insert(from_node, accepted);
        self.maybe_lead();
    }

    fn maybe_lead(&mut self) {
        if self.status != Status::Candidate || self.promises.len() < self.f() + 1 {
            return;
        }
        let b = self.promised;
        let from = self.from;
        let longest = self.promises.values().map(Vec::len).max().unwrap_or(0);
        let mut merged: Vec<Slot> = Vec::with_capacity(longest);
        for k in 0..longest {
            let pick = if self.cfg.bugs.has(Bug::PaxosFirstValue) {
                // Bug: take the value of the first acceptor (by id) that holds one, not the one
                // accepted in the highest ballot.
                self.promises.values().find_map(|v| v.get(k))
            } else {
                self.promises
                    .values()
                    .filter_map(|v| v.get(k))
                    .max_by_key(|s| s.ballot)
            };
            let entry = pick
                .expect("some promise covers every slot below the longest")
                .entry
                .clone();
            merged.push(Slot { ballot: b, entry });
        }
        let log = Arc::make_mut(&mut self.log);
        log.truncate((from - 1) as usize);
        log.extend(merged);
        self.sync();
        self.promises.clear();
        self.status = Status::Leader;
        self.leader_known = true;
        let n = self.len();
        self.acked = self.others().into_iter().map(|m| (m, 0)).collect();
        self.acked.insert(self.id, n);
        self.sent = self.others().into_iter().map(|m| (m, from - 1)).collect();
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
        let n = self.len();
        for m in self.others() {
            let from = if resend {
                self.acked.get(&m).copied().unwrap_or(0)
            } else {
                self.sent.get(&m).copied().unwrap_or(0)
            };
            let start = from.min(n) + 1;
            let entries: Vec<Arc<Entry>> = self.log[(start - 1) as usize..]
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

    fn on_accept(
        &mut self,
        from_node: NodeId,
        ballot: u64,
        start: u64,
        entries: Vec<Arc<Entry>>,
        commit: u64,
    ) {
        if ballot < self.promised {
            let promised = self.promised;
            self.send(from_node, Msg::Nack { ballot, promised });
            return;
        }
        if ballot > self.promised || self.status != Status::Follower {
            self.step_down(ballot);
        }
        self.leader_known = true;
        self.contact = self.now;
        self.reset_timer();
        if start <= self.len() + 1 && !entries.is_empty() {
            let log = Arc::make_mut(&mut self.log);
            for (k, entry) in entries.into_iter().enumerate() {
                let i = (start - 1) as usize + k;
                let slot = Slot { ballot, entry };
                if i < log.len() {
                    log[i] = slot;
                } else {
                    log.push(slot);
                }
            }
            self.sync();
        }
        let upto = self.upto(ballot);
        let known = if self.cfg.bugs.has(Bug::PaxosStaleLearn) {
            // Bug: any value held in a slot the leader says is chosen counts as the chosen one.
            commit.min(self.len())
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
        let n = self.len();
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
            log: disk.log,
            commit: 0,
            applied: 0,
            kv: Kv::default(),
            from: 0,
            promises: BTreeMap::new(),
            acked: BTreeMap::new(),
            sent: BTreeMap::new(),
            pending: BTreeMap::new(),
            deadline: u64::MAX,
            heartbeat: u64::MAX,
            heard: BTreeMap::new(),
            quorum_at: u64::MAX,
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
            self.campaign();
        }
    }

    fn handle_message(&mut self, now: u64, env: Envelope<Msg>) {
        self.now = now;
        let from = env.from;
        match env.msg {
            Msg::Prepare { ballot, from: f } => self.on_prepare(from, ballot, f),
            Msg::Promise {
                ballot,
                from: f,
                accepted,
            } => self.on_promise(from, ballot, f, accepted),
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
        self.len()
    }
    fn snap_index(&self) -> Index {
        0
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
        let stale = self
            .log
            .get(self.commit as usize)
            .is_some_and(|s| s.ballot < self.promised);
        Some(self.status as u8 | (stale as u8) << 2 | (self.leader_known as u8) << 3)
    }
    fn disk_summary(d: &PaxosDisk) -> (Term, Index, Index, u64) {
        (d.promised, d.log.len() as u64, 0, d.syncs)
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
        let i = index.checked_sub(1)? as usize;
        self.log.get(i).map(|s| s.entry.digest())
    }

    /// Leaves out the clock, the timers, the RNG and the sync count.
    fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[self.id as usize]);
        put_members(out, perm, &self.members);
        put(out, self.promised);
        out.push(self.status as u8);
        out.push(self.leader_known as u8);
        put_slots(out, &self.log);
        put(out, self.commit);
        put(out, self.applied);
        put_kv(out, &self.kv);
        put(out, self.from);
        let mut ps: Vec<(u8, &Vec<Slot>)> = self
            .promises
            .iter()
            .map(|(&k, v)| (perm[k as usize], v))
            .collect();
        ps.sort_unstable_by_key(|(k, _)| *k);
        out.push(ps.len() as u8);
        for (k, v) in ps {
            out.push(k);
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
    }

    fn encode_disk(d: &PaxosDisk, perm: &[NodeId], out: &mut Vec<u8>) {
        put_members(out, perm, &d.members);
        put(out, d.promised);
        put_slots(out, &d.log);
    }

    fn encode_msg(env: &Envelope<Msg>, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[env.from as usize]);
        out.push(perm[env.to as usize]);
        match &env.msg {
            Msg::Prepare { ballot, from } => {
                out.push(0);
                put(out, *ballot);
                put(out, *from);
            }
            Msg::Promise {
                ballot,
                from,
                accepted,
            } => {
                out.push(1);
                put(out, *ballot);
                put(out, *from);
                put_slots(out, accepted);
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
            self.len(),
            self.applied,
            self.leader_known as u64,
        ]
    }

    fn disk_signature(d: &PaxosDisk) -> [u64; 7] {
        [1, d.promised, d.log.len() as u64, 0, 0, 0, 0]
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
