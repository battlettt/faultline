//! Viewstamped Replication, after "Viewstamped Replication Revisited" (Liskov and Cowling, 2012).
//!
//! The same state machine, client table and client protocol as the Raft build, so the two run
//! under one simulator and one set of checkers. What differs:
//!
//! - The primary of view `v` is `members[v % n]`; there is no election, only a view change
//!   (StartViewChange, DoViewChange, StartView) that picks the log of the replica that was most
//!   recently normal, with the most ops.
//! - Nothing is written to disk. A replica that restarts has lost everything, so before it may take
//!   part again it runs recovery: it asks every replica, and waits for `f + 1` answers including
//!   one from the primary of the latest view, whose log it adopts.
//! - Reads go through the log like writes.
//!
//! One simplification: a backup that is behind receives the missing ops in later Prepares instead
//! of through GetState. A replica that learns of a view from a Prepare (it missed the StartView)
//! keeps its old log and its old `last_normal` until a Prepare carries the primary's whole log, and
//! only then counts as normal in that view. Truncating to the commit number instead, as the paper's
//! state transfer does, is unsafe here: the cut can drop an op that is committed but not yet known
//! to be, and a view change would then prefer that short log for its newer view number.
//! The sweep found exactly that (seed 9112 of the `vr` profile; see `tests.rs`).

pub mod message;

use crate::bugs::Bug;
use crate::config::RaftConfig;
use crate::kv::{Command, Kv};
use crate::raft::log::{Entry, EntryData};
use crate::raft::message::{ClientReply, ClientRequest, Envelope, Reply};
use crate::raft::storage::DiskMode;
use crate::raft::{Output, Role};
use crate::replica::Replica;
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
pub use message::{Msg, VrLog};
use std::collections::BTreeMap;
use std::rc::Rc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Normal,
    ViewChange,
    Recovering,
}

/// What survives a crash: nothing a correct replica relies on. The view number is kept only so
/// the `VrSkipRecovery` bug can rejoin at it.
#[derive(Clone, Debug)]
pub struct VrDisk {
    members: Vec<NodeId>,
    restarted: bool,
    view: u64,
}

#[derive(Clone, Debug)]
pub struct VrReplica {
    pub id: NodeId,
    cfg: RaftConfig,
    rng: Rng,
    now: u64,
    pub members: Vec<NodeId>,
    pub view: u64,
    pub status: Status,
    /// The last view in which this replica was normal.
    pub last_normal: u64,
    /// Normal in `view` by a Prepare, but its log is not yet that view's log.
    pub behind: bool,
    pub log: VrLog,
    pub commit: u64,
    pub applied: u64,
    pub kv: Kv,
    /// Primary: the highest op each replica acknowledged, and the next op to send it.
    acked: BTreeMap<NodeId, u64>,
    sent: BTreeMap<NodeId, u64>,
    /// Primary: op -> (client, seq) to answer once it executes.
    pending: BTreeMap<u64, (u32, u64)>,
    /// View change: StartViewChange senders, and DoViewChange messages at the new primary.
    svc: Vec<NodeId>,
    sent_dvc: bool,
    dvc: BTreeMap<NodeId, (u64, VrLog, u64)>,
    /// Recovery.
    nonce: u64,
    responses: BTreeMap<NodeId, (u64, Option<(VrLog, u64)>)>,
    deadline: u64,
    heartbeat: u64,
    outbox: Vec<Output<Msg>>,
}

impl VrReplica {
    fn f(&self) -> usize {
        (self.members.len().max(1) - 1) / 2
    }

    pub fn primary_of(&self, view: u64) -> Option<NodeId> {
        if self.members.is_empty() {
            None
        } else {
            Some(self.members[(view % self.members.len() as u64) as usize])
        }
    }

    fn is_primary(&self) -> bool {
        self.primary_of(self.view) == Some(self.id)
    }

    fn op(&self) -> u64 {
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

    // ----- execution ------------------------------------------------------------------------

    fn execute(&mut self) {
        let dedup = !self.cfg.bugs.has(Bug::NoDedup);
        while self.applied < self.commit.min(self.op()) {
            let op = self.applied + 1;
            let e = self.log[(op - 1) as usize].clone();
            self.applied = op;
            if let EntryData::Cmd(c) = &e.data {
                let resp = self.kv.apply(c, dedup);
                if let Some((client, seq)) = self.pending.remove(&op) {
                    if self.is_primary() && client == c.client && seq == c.seq {
                        self.reply(client, seq, Reply::Ok(resp));
                    }
                }
            }
            self.outbox.push(Output::Applied {
                index: op,
                term: e.term,
                digest: e.digest(),
            });
        }
    }

    /// Adopt a log from a view change or recovery. Ops at or below this replica's applied
    /// number are committed, so they are the same in the new log.
    fn install(&mut self, view: u64, log: VrLog, commit: u64) {
        self.view = view;
        self.status = Status::Normal;
        self.last_normal = view;
        self.behind = false;
        self.log = log;
        self.commit = self.commit.max(commit).min(self.op());
        self.pending.clear();
        self.svc.clear();
        self.dvc.clear();
        self.sent_dvc = false;
        self.responses.clear();
        self.reset_timer();
        if self.is_primary() {
            let op = self.op();
            self.acked = self.others().into_iter().map(|m| (m, 0)).collect();
            self.sent = self.others().into_iter().map(|m| (m, op)).collect();
            self.acked.insert(self.id, op);
            self.heartbeat = self.now;
        }
        self.execute();
    }

    // ----- normal operation -----------------------------------------------------------------

    fn broadcast_prepare(&mut self, resend: bool) {
        let op = self.op();
        for m in self.others() {
            let from = if resend {
                self.acked.get(&m).copied().unwrap_or(0)
            } else {
                self.sent.get(&m).copied().unwrap_or(0)
            };
            let start = from.min(op) + 1;
            let entries: Vec<Rc<Entry>> = self.log[(start - 1) as usize..].to_vec();
            if !resend && entries.is_empty() {
                continue;
            }
            self.sent.insert(m, op);
            let msg = Msg::Prepare {
                view: self.view,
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

    fn on_prepare(
        &mut self,
        from: NodeId,
        view: u64,
        start: u64,
        entries: Vec<Rc<Entry>>,
        commit: u64,
    ) {
        if self.status == Status::Recovering || view < self.view {
            return;
        }
        if Some(from) != self.primary_of(view) {
            return;
        }
        if (view > self.view || self.status != Status::Normal)
            && self.cfg.bugs.has(Bug::VrTruncateOnPrepare)
        {
            // Bug (the first version of this code): keep only the committed prefix and count as
            // normal in the new view at once. The cut can drop an op that is committed but not
            // yet known to be, and the short log now claims the newer view.
            let keep = self.commit.min(self.op()) as usize;
            Rc::make_mut(&mut self.log).truncate(keep);
            self.view = view;
            self.status = Status::Normal;
            self.last_normal = view;
            self.svc.clear();
            self.dvc.clear();
            self.sent_dvc = false;
        } else if view > self.view || self.status != Status::Normal || self.behind {
            // A view we missed. Our log and `last_normal` stay as they were (they are still a
            // truthful answer to a view change) until the primary sends its whole log.
            self.view = view;
            self.status = Status::Normal;
            self.svc.clear();
            self.dvc.clear();
            self.sent_dvc = false;
            self.reset_timer();
            if start != 1 {
                self.behind = true;
                // Acknowledging op 0 makes the primary send everything from op 1.
                self.send(from, Msg::PrepareOk { view, op: 0 });
                return;
            }
            self.behind = false;
            self.last_normal = view;
            // Ops up to `applied` are committed, so they are the same in the primary's log.
            Rc::make_mut(&mut self.log).clear();
        }
        self.reset_timer();
        let op = self.op();
        if start <= op + 1 {
            let skip = (op + 1 - start) as usize;
            if skip < entries.len() {
                Rc::make_mut(&mut self.log).extend(entries.into_iter().skip(skip));
            }
        }
        let op = self.op();
        self.send(from, Msg::PrepareOk { view, op });
        self.commit = self.commit.max(commit.min(op));
        self.execute();
    }

    fn on_prepare_ok(&mut self, from: NodeId, view: u64, op: u64) {
        if view != self.view || self.status != Status::Normal || !self.is_primary() {
            return;
        }
        let a = self.acked.entry(from).or_insert(0);
        *a = (*a).max(op);
        self.sent.insert(from, op);
        self.advance_commit();
    }

    fn on_request(&mut self, req: ClientRequest) {
        if self.status != Status::Normal || !self.is_primary() {
            let hint = if self.status == Status::Normal {
                self.primary_of(self.view)
            } else {
                None
            };
            self.reply(req.client, req.seq, Reply::NotLeader(hint));
            return;
        }
        let cmd = Command {
            client: req.client,
            seq: req.seq,
            op: req.op,
        };
        Rc::make_mut(&mut self.log).push(Rc::new(Entry::new(self.view, EntryData::Cmd(cmd))));
        let op = self.op();
        self.pending.insert(op, (req.client, req.seq));
        self.acked.insert(self.id, op);
        self.broadcast_prepare(false);
        self.advance_commit();
    }

    // ----- view change ----------------------------------------------------------------------

    fn start_view_change(&mut self, view: u64) {
        self.view = view;
        self.status = Status::ViewChange;
        self.svc = vec![self.id];
        self.dvc.clear();
        self.sent_dvc = false;
        self.pending.clear();
        self.reset_timer();
        for m in self.others() {
            self.send(m, Msg::StartViewChange { view });
        }
        self.maybe_send_dvc();
    }

    fn maybe_send_dvc(&mut self) {
        if self.sent_dvc || self.svc.len() < self.f() + 1 {
            return;
        }
        self.sent_dvc = true;
        let Some(p) = self.primary_of(self.view) else {
            return;
        };
        let (log, last_normal, commit) = (self.log.clone(), self.last_normal, self.commit);
        if p == self.id {
            self.on_dvc(self.id, self.view, log, last_normal, commit);
        } else {
            let view = self.view;
            self.send(
                p,
                Msg::DoViewChange {
                    view,
                    log,
                    last_normal,
                    commit,
                },
            );
        }
    }

    fn on_svc(&mut self, from: NodeId, view: u64) {
        if self.status == Status::Recovering || view < self.view {
            return;
        }
        if view > self.view {
            self.start_view_change(view);
        }
        if self.status == Status::ViewChange && !self.svc.contains(&from) {
            self.svc.push(from);
            self.maybe_send_dvc();
        }
    }

    fn on_dvc(&mut self, from: NodeId, view: u64, log: VrLog, last_normal: u64, commit: u64) {
        if self.status == Status::Recovering || view < self.view {
            return;
        }
        if view > self.view {
            self.start_view_change(view);
        }
        if view != self.view || self.status == Status::Normal || !self.is_primary() {
            return;
        }
        self.dvc.insert(from, (last_normal, log, commit));
        if self.dvc.len() < self.f() + 1 || !self.dvc.contains_key(&self.id) {
            return;
        }
        // The log of the replica that was normal most recently, then the longest.
        let (_, best, _) = self
            .dvc
            .values()
            .max_by_key(|(ln, l, _)| (*ln, l.len()))
            .cloned()
            .unwrap();
        let commit = self.dvc.values().map(|(_, _, c)| *c).max().unwrap_or(0);
        self.install(view, best.clone(), commit);
        let commit = self.commit;
        for m in self.others() {
            self.send(
                m,
                Msg::StartView {
                    view,
                    log: best.clone(),
                    commit,
                },
            );
        }
    }

    fn on_start_view(&mut self, from: NodeId, view: u64, log: VrLog, commit: u64) {
        if self.status == Status::Recovering
            || view < self.view
            || (view == self.view && self.status == Status::Normal && !self.behind)
            || Some(from) != self.primary_of(view)
        {
            return;
        }
        self.install(view, log, commit);
        let op = self.op();
        if op > self.commit {
            self.send(from, Msg::PrepareOk { view, op });
        }
    }

    // ----- recovery -------------------------------------------------------------------------

    fn send_recovery(&mut self) {
        let nonce = self.nonce;
        for m in self.others() {
            self.send(m, Msg::Recovery { nonce });
        }
        self.reset_timer();
    }

    fn on_recovery(&mut self, from: NodeId, nonce: u64) {
        if self.status != Status::Normal {
            return;
        }
        let state = self.is_primary().then(|| (self.log.clone(), self.commit));
        let view = self.view;
        self.send(from, Msg::RecoveryResponse { view, nonce, state });
    }

    fn on_recovery_response(
        &mut self,
        from: NodeId,
        view: u64,
        nonce: u64,
        state: Option<(VrLog, u64)>,
    ) {
        if self.status != Status::Recovering || nonce != self.nonce {
            return;
        }
        self.responses.insert(from, (view, state));
        if self.responses.len() < self.f() + 1 {
            return;
        }
        let latest = self.responses.values().map(|(v, _)| *v).max().unwrap_or(0);
        let Some(p) = self.primary_of(latest) else {
            return;
        };
        if let Some((v, Some((log, commit)))) = self.responses.get(&p).cloned() {
            if v == latest {
                self.install(latest, log, commit);
            }
        }
    }
}

impl Replica for VrReplica {
    type Msg = Msg;
    type Disk = VrDisk;

    fn fresh_disk(_id: NodeId, initial: &[NodeId]) -> VrDisk {
        VrDisk {
            members: initial.to_vec(),
            restarted: false,
            view: 0,
        }
    }

    fn boot(id: NodeId, cfg: &RaftConfig, disk: VrDisk, rng: Rng, now: u64) -> VrReplica {
        let mut r = VrReplica {
            id,
            cfg: cfg.clone(),
            rng,
            now,
            members: disk.members.clone(),
            view: 0,
            status: Status::Normal,
            last_normal: 0,
            behind: false,
            log: Rc::new(Vec::new()),
            commit: 0,
            applied: 0,
            kv: Kv::default(),
            acked: BTreeMap::new(),
            sent: BTreeMap::new(),
            pending: BTreeMap::new(),
            svc: Vec::new(),
            sent_dvc: false,
            dvc: BTreeMap::new(),
            nonce: 0,
            responses: BTreeMap::new(),
            deadline: u64::MAX,
            heartbeat: u64::MAX,
            outbox: Vec::new(),
        };
        if r.members.contains(&id) {
            r.reset_timer();
            if !disk.restarted {
                let view = r.view;
                r.install(view, Rc::new(Vec::new()), 0);
            } else if cfg.bugs.has(Bug::VrSkipRecovery) {
                // Bug: rejoin at the old view as if nothing was lost.
                r.install(disk.view, Rc::new(Vec::new()), 0);
            } else {
                r.status = Status::Recovering;
                r.nonce = r.rng.next_u64();
                r.send_recovery();
            }
        }
        r
    }

    fn crash(self, _mode: DiskMode, _rng: &mut Rng) -> VrDisk {
        VrDisk {
            members: self.members,
            restarted: true,
            view: self.view,
        }
    }

    fn tick(&mut self, now: u64) {
        self.now = now;
        if self.members.contains(&self.id) {
            match self.status {
                Status::Normal if self.is_primary() => {
                    if now >= self.heartbeat {
                        self.broadcast_prepare(true);
                    }
                }
                Status::Normal | Status::ViewChange => {
                    if now >= self.deadline {
                        let v = self.view + 1;
                        self.start_view_change(v);
                    }
                }
                Status::Recovering => {
                    if now >= self.deadline {
                        self.send_recovery();
                    }
                }
            }
        }
    }

    fn handle_message(&mut self, now: u64, env: Envelope<Msg>) {
        self.now = now;
        let from = env.from;
        match env.msg {
            Msg::Prepare {
                view,
                start,
                entries,
                commit,
            } => self.on_prepare(from, view, start, entries, commit),
            Msg::PrepareOk { view, op } => self.on_prepare_ok(from, view, op),
            Msg::StartViewChange { view } => self.on_svc(from, view),
            Msg::DoViewChange {
                view,
                log,
                last_normal,
                commit,
            } => self.on_dvc(from, view, log, last_normal, commit),
            Msg::StartView { view, log, commit } => self.on_start_view(from, view, log, commit),
            Msg::Recovery { nonce } => self.on_recovery(from, nonce),
            Msg::RecoveryResponse { view, nonce, state } => {
                self.on_recovery_response(from, view, nonce, state)
            }
        }
    }

    fn handle_client(&mut self, now: u64, req: ClientRequest) {
        self.now = now;
        self.on_request(req);
    }

    fn next_deadline(&self) -> u64 {
        if self.status == Status::Normal && self.is_primary() {
            self.heartbeat
        } else {
            self.deadline
        }
    }

    fn take_outbox(&mut self) -> Vec<Output<Msg>> {
        std::mem::take(&mut self.outbox)
    }

    fn role(&self) -> Role {
        match self.status {
            Status::Normal if self.is_primary() => Role::Leader,
            Status::ViewChange => Role::Candidate,
            _ => Role::Follower,
        }
    }
    fn term(&self) -> Term {
        self.view
    }
    fn commit(&self) -> Index {
        self.commit
    }
    fn applied(&self) -> Index {
        self.applied
    }
    fn last_index(&self) -> Index {
        self.op()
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
        (self.status == Status::Normal)
            .then(|| self.primary_of(self.view))
            .flatten()
    }
    fn unsynced(&self) -> bool {
        self.op() > 0
    }
    fn syncs(&self) -> u64 {
        0
    }
    fn disk_summary(d: &VrDisk) -> (Term, Index, Index, u64) {
        (d.view, 0, 0, 0)
    }
}

#[cfg(test)]
mod tests;
