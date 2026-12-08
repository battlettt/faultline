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
use crate::raft::{kv_digest, put, put_ids, put_kv, ConfigChange, Output, Role};
use crate::replica::{Replica, WireMsg};
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
pub use message::{epoch_of, show_view, Msg, SnapKv, VrLog, EPOCH};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Normal,
    ViewChange,
    Recovering,
}

type DvcEntry = (u64, SnapKv, VrLog, u64);
type RecoveryState = (SnapKv, VrLog, u64);

/// What survives a crash: nothing a correct replica relies on. The view number is kept only so
/// the `VrSkipRecovery` bug can rejoin at it.
#[derive(Clone, Debug)]
pub struct VrDisk {
    /// The first epoch's configuration; later ones are reconfiguration ops in the log.
    initial: Vec<NodeId>,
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
    initial: Vec<NodeId>,
    /// The configuration of the epoch of `view`.
    pub members: Vec<NodeId>,
    /// Executed a reconfiguration that left it out: it only tells the new members, and stops
    /// once each has answered (`told`).
    pub retired: bool,
    told: Vec<NodeId>,
    pub view: u64,
    pub status: Status,
    /// The last view in which this replica was normal.
    pub last_normal: u64,
    /// Normal in `view` by a Prepare, but its log is not yet that view's log.
    pub behind: bool,
    /// Every op up to here is committed, applied and compacted into `snap_kv`.
    pub snap: u64,
    snap_kv: Arc<Kv>,
    /// Ops `snap + 1` on.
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
    dvc: BTreeMap<NodeId, DvcEntry>,
    /// Recovery.
    nonce: u64,
    responses: BTreeMap<NodeId, (u64, Option<RecoveryState>)>,
    deadline: u64,
    heartbeat: u64,
    /// Primary: when each backup last answered a Prepare in this view, and when to next check
    /// that a majority still answers (the VR form of Raft's CheckQuorum; timed runs only).
    heard: BTreeMap<NodeId, u64>,
    quorum_at: u64,
    outbox: Vec<Output<Msg>>,
}

impl VrReplica {
    /// A quorum is `f + 1`. VR assumes `2f + 1` replicas; membership changes can leave an even
    /// number, and then `f + 1` must still be a majority.
    fn f(&self) -> usize {
        self.members.len() / 2
    }

    pub fn primary_of(&self, view: u64) -> Option<NodeId> {
        if epoch_of(view) == epoch_of(self.view) {
            primary_in(&self.members, view)
        } else {
            let configs = configs_of(&self.initial, &self.log);
            primary_in(configs.get(epoch_of(view) as usize)?, view)
        }
    }

    /// A reconfiguration op for the next epoch is in the log, committed or not.
    fn reconfiguring(&self) -> bool {
        configs_of(&self.initial, &self.log).len() as u64 > epoch_of(self.view) + 1
    }

    /// Executed the reconfiguration op at `op`: the old epoch is over. Members of the new one
    /// start its first view with the log up to `op`; everyone tells the new members.
    fn enter_epoch(&mut self, op: u64, next: Vec<NodeId>) {
        let view = (epoch_of(self.view) + 1) * EPOCH;
        let keep = (op - self.snap).min(self.log.len() as u64) as usize;
        Arc::make_mut(&mut self.log).truncate(keep);
        let commit = self.commit.min(op);
        self.pending.clear();
        self.members = next.clone();
        let msg = Msg::StartEpoch {
            view,
            log: self.log.clone(),
            commit,
        };
        for &m in &next {
            if m != self.id {
                self.send(m, msg.clone());
            }
        }
        self.told.clear();
        if next.contains(&self.id) {
            self.retired = false;
            self.install(view, None, self.log.clone(), commit);
        } else {
            self.retired = true;
            self.view = view;
            self.status = Status::Normal;
            self.last_normal = view;
            self.behind = false;
            self.commit = commit;
            self.svc.clear();
            self.dvc.clear();
            self.sent_dvc = false;
            self.deadline = self.now + self.cfg.heartbeat_us;
        }
    }

    /// The bug: enter the next epoch as soon as its reconfiguration op is in the log.
    fn eager_epoch(&mut self) {
        if !self.cfg.bugs.has(Bug::VrEpochBeforeCommit) || self.status != Status::Normal {
            return;
        }
        let e = epoch_of(self.view) as usize;
        if let Some((op, next)) = config_ops(&self.log, self.snap).into_iter().nth(e) {
            self.enter_epoch(op, next);
        }
    }

    fn on_start_epoch(&mut self, from: NodeId, view: u64, log: VrLog, commit: u64) {
        if self.status == Status::Recovering {
            return;
        }
        if epoch_of(view) <= epoch_of(self.view) {
            if self.members.contains(&self.id) && !self.retired {
                let view = self.view;
                self.send(from, Msg::EpochStarted { view });
            }
            return;
        }
        let configs = configs_of(&self.initial, &log);
        let Some(next) = configs.get(epoch_of(view) as usize).cloned() else {
            return;
        };
        if !next.contains(&self.id) {
            return;
        }
        self.members = next;
        self.retired = false;
        self.install(view, None, log, commit);
        let view = self.view;
        self.send(from, Msg::EpochStarted { view });
    }

    /// A member of this epoch still talks in an older one: it missed StartEpoch, and without it
    /// this epoch may never have a majority for a view change. Its committed start is the same
    /// at every member, so any of them can send it.
    fn tell_epoch(&mut self, to: NodeId) {
        let e = epoch_of(self.view);
        if e == 0
            || self.status == Status::Recovering
            || !self.members.contains(&to)
            || !(self.retired || self.members.contains(&self.id))
        {
            return;
        }
        let Some(&(op, _)) = config_ops(&self.log, self.snap).get(e as usize - 1) else {
            return;
        };
        let keep = (op - self.snap) as usize;
        let msg = Msg::StartEpoch {
            view: e * EPOCH,
            log: Arc::new(self.log[..keep].to_vec()),
            commit: op,
        };
        self.send(to, msg);
    }

    /// Tell every member not yet heard from in this epoch how it starts.
    fn tell_untold(&mut self) {
        let untold: Vec<NodeId> = self
            .members
            .iter()
            .copied()
            .filter(|&m| m != self.id && !self.told.contains(&m))
            .collect();
        for m in untold {
            self.tell_epoch(m);
        }
    }

    fn on_epoch_started(&mut self, from: NodeId, view: u64) {
        if self.retired && epoch_of(view) >= epoch_of(self.view) && !self.told.contains(&from) {
            self.told.push(from);
        }
    }

    /// A message from a later epoch that carries the whole log: take that epoch's configuration
    /// from it, if this replica is a member and `from` is the view's primary.
    fn epoch_config(&self, from: NodeId, view: u64, log: &[Arc<Entry>]) -> Option<Vec<NodeId>> {
        let next = configs_of(&self.initial, log)
            .into_iter()
            .nth(epoch_of(view) as usize)?;
        (next.contains(&self.id) && primary_in(&next, view) == Some(from)).then_some(next)
    }

    fn is_primary(&self) -> bool {
        self.primary_of(self.view) == Some(self.id)
    }

    fn op(&self) -> u64 {
        self.snap + self.log.len() as u64
    }

    fn snap_opt(&self) -> SnapKv {
        (self.snap > 0).then(|| (self.snap, self.snap_kv.clone()))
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

    fn maybe_compact(&mut self) {
        let t = self.cfg.snapshot_threshold;
        if !self.cfg.vr_snapshots || t == 0 || self.applied < self.snap + t {
            return;
        }
        let k = (self.applied - self.snap) as usize;
        let log = Arc::make_mut(&mut self.log);
        let k = k.min(log.len());
        log.drain(..k);
        self.snap = self.applied;
        self.snap_kv = Arc::new(self.kv.clone());
        self.outbox.push(Output::Snapshot {
            index: self.snap,
            state: kv_digest(&self.kv),
        });
    }

    fn execute(&mut self) {
        let dedup = !self.cfg.bugs.has(Bug::NoDedup);
        while self.applied < self.commit.min(self.op()) {
            let op = self.applied + 1;
            let e = self.log[(op - self.snap - 1) as usize].clone();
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
            if let EntryData::Config(next) = &e.data {
                // Committed and executed: the epoch it ends is this replica's current one unless
                // it is catching up on older epochs.
                let nth = config_ops(&self.log, self.snap)
                    .iter()
                    .take_while(|(o, _)| *o <= op)
                    .count() as u64;
                if nth > epoch_of(self.view) && !self.cfg.bugs.has(Bug::VrEpochBeforeCommit) {
                    let next = next.clone();
                    self.enter_epoch(op, next);
                    return;
                }
            }
        }
        self.maybe_compact();
    }

    /// Adopt a log (and optional snapshot) from a view change, recovery, or lagging-backup catch-up.
    /// Ops at or below this replica's applied number are committed, so they are the same in the
    /// new log and `applied` never moves backwards.
    fn install(&mut self, view: u64, snap: SnapKv, log: VrLog, commit: u64) {
        if epoch_of(view) != epoch_of(self.view) {
            self.told.clear();
        }
        self.view = view;
        self.status = Status::Normal;
        self.last_normal = view;
        self.behind = false;
        let p_snap = snap.as_ref().map_or(0, |(i, _)| *i);
        if let Some((s, kv)) = snap {
            if s > self.applied {
                self.snap = s;
                self.snap_kv = kv.clone();
                self.kv = (*kv).clone();
                self.applied = s;
                self.log = log;
                self.outbox.push(Output::Snapshot {
                    index: s,
                    state: kv_digest(&self.kv),
                });
            } else if s > self.snap {
                self.snap = s;
                self.snap_kv = kv;
                self.log = log;
                self.outbox.push(Output::Snapshot {
                    index: s,
                    state: kv_digest(&self.snap_kv),
                });
            } else {
                let skip = (self.snap - s) as usize;
                self.log = if skip == 0 {
                    log
                } else {
                    Arc::new(log.get(skip..).unwrap_or(&[]).to_vec())
                };
            }
        } else if self.snap == 0 {
            self.log = log;
        } else {
            let skip = (self.snap - p_snap) as usize;
            self.log = Arc::new(log.get(skip..).unwrap_or(&[]).to_vec());
        }
        self.commit = self.commit.max(commit).max(self.snap).min(self.op());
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
            self.heard.clear();
            self.quorum_at = if self.cfg.timeless || !self.cfg.vr_check_quorum {
                u64::MAX
            } else {
                self.now + self.cfg.election_min_us
            };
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
            if start <= self.snap {
                self.sent.insert(m, op);
                let msg = Msg::Snap {
                    view: self.view,
                    snap: self.snap,
                    kv: self.snap_kv.clone(),
                    entries: self.log.clone(),
                    commit: self.commit,
                };
                self.send(m, msg);
                continue;
            }
            let entries: Vec<Arc<Entry>> = self.log[(start - self.snap - 1) as usize..].to_vec();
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
        entries: Vec<Arc<Entry>>,
        commit: u64,
    ) {
        let retired_here = self.retired && epoch_of(view) == epoch_of(self.view);
        if self.status == Status::Recovering || view < self.view || retired_here {
            return;
        }
        if epoch_of(view) > epoch_of(self.view) {
            // A later epoch: only the whole log says whether this replica is in it.
            if start != 1 {
                self.send(from, Msg::PrepareOk { view, op: 0 });
                return;
            }
            let Some(next) = self.epoch_config(from, view, &entries) else {
                return;
            };
            self.members = next;
            self.retired = false;
            self.told.clear();
        } else if Some(from) != self.primary_of(view) {
            return;
        }
        if (view > self.view || self.status != Status::Normal)
            && self.cfg.bugs.has(Bug::VrTruncateOnPrepare)
        {
            // Bug (the first version of this code): keep only the committed prefix and count as
            // normal in the new view at once. The cut can drop an op that is committed but not
            // yet known to be, and the short log now claims the newer view.
            let keep = self
                .commit
                .saturating_sub(self.snap)
                .min(self.log.len() as u64) as usize;
            Arc::make_mut(&mut self.log).truncate(keep);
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
            Arc::make_mut(&mut self.log).clear();
        }
        self.reset_timer();
        let op = self.op();
        if start <= op + 1 {
            let skip = (op + 1 - start) as usize;
            if skip < entries.len() {
                Arc::make_mut(&mut self.log).extend(entries.into_iter().skip(skip));
            }
        }
        let op = self.op();
        self.send(from, Msg::PrepareOk { view, op });
        self.commit = self.commit.max(commit.min(op));
        self.execute();
        self.eager_epoch();
    }

    fn on_snap(
        &mut self,
        from: NodeId,
        view: u64,
        snap: u64,
        kv: Arc<Kv>,
        entries: VrLog,
        commit: u64,
    ) {
        if self.status == Status::Recovering
            || view < self.view
            || epoch_of(view) != epoch_of(self.view)
            || Some(from) != self.primary_of(view)
        {
            return;
        }
        if view > self.view || self.status != Status::Normal || self.behind {
            self.install(view, Some((snap, kv)), entries, commit);
            let op = self.op();
            self.send(from, Msg::PrepareOk { view, op });
            return;
        }
        // Same view and already normal: never roll `applied` back or truncate newer entries.
        self.reset_timer();
        let msg_op = snap + entries.len() as u64;
        if snap > self.applied {
            let old_snap = self.snap;
            if msg_op <= self.op() {
                let drop = ((snap - old_snap) as usize).min(self.log.len());
                Arc::make_mut(&mut self.log).drain(..drop);
            } else {
                self.log = entries;
            }
            self.snap = snap;
            self.snap_kv = kv.clone();
            self.kv = (*kv).clone();
            self.applied = snap;
            self.outbox.push(Output::Snapshot {
                index: snap,
                state: kv_digest(&self.kv),
            });
        } else {
            if snap > self.snap {
                let drop = ((snap - self.snap) as usize).min(self.log.len());
                Arc::make_mut(&mut self.log).drain(..drop);
                self.snap = snap;
                self.snap_kv = kv;
                self.outbox.push(Output::Snapshot {
                    index: snap,
                    state: kv_digest(&self.snap_kv),
                });
            }
            if msg_op > self.op() {
                let skip = (self.op() - snap) as usize;
                Arc::make_mut(&mut self.log).extend(entries.iter().skip(skip).cloned());
            }
        }
        let op = self.op();
        self.commit = self.commit.max(commit.min(op)).max(self.snap);
        self.execute();
        self.send(from, Msg::PrepareOk { view, op });
    }

    fn on_prepare_ok(&mut self, from: NodeId, view: u64, op: u64) {
        if view != self.view || self.status != Status::Normal || !self.is_primary() {
            return;
        }
        self.heard.insert(from, self.now);
        let a = self.acked.entry(from).or_insert(0);
        *a = (*a).max(op);
        self.sent.insert(from, op);
        self.advance_commit();
    }

    fn on_request(&mut self, req: ClientRequest) {
        if self.status != Status::Normal || !self.is_primary() {
            // A retired replica knows only the new epoch's first primary, which may be long gone.
            // A server outside the configuration knows no current primary either.
            let member = self.members.contains(&self.id) && !self.retired;
            let hint = if self.status == Status::Normal && member {
                self.primary_of(self.view)
            } else {
                None
            };
            self.reply(req.client, req.seq, Reply::NotLeader(hint));
            return;
        }
        if self.reconfiguring() {
            // The epoch ends at the reconfiguration op; nothing may follow it in this epoch.
            self.reply(req.client, req.seq, Reply::NotLeader(None));
            return;
        }
        let cmd = Command {
            client: req.client,
            seq: req.seq,
            op: req.op,
            at: 0,
        };
        Arc::make_mut(&mut self.log).push(Arc::new(Entry::new(self.view, EntryData::Cmd(cmd))));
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
        let (snap, log, last_normal, commit) = (
            self.snap_opt(),
            self.log.clone(),
            self.last_normal,
            self.commit,
        );
        if p == self.id {
            self.on_dvc(self.id, self.view, snap, log, last_normal, commit);
        } else {
            let view = self.view;
            self.send(
                p,
                Msg::DoViewChange {
                    view,
                    snap,
                    log,
                    last_normal,
                    commit,
                },
            );
        }
    }

    fn on_svc(&mut self, from: NodeId, view: u64) {
        if self.status == Status::Recovering
            || view < self.view
            || epoch_of(view) != epoch_of(self.view)
            || self.retired
            || !self.members.contains(&from)
        {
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

    fn on_dvc(
        &mut self,
        from: NodeId,
        view: u64,
        snap: SnapKv,
        log: VrLog,
        last_normal: u64,
        commit: u64,
    ) {
        if self.status == Status::Recovering
            || view < self.view
            || epoch_of(view) != epoch_of(self.view)
            || self.retired
            || !self.members.contains(&from)
        {
            return;
        }
        if view > self.view {
            self.start_view_change(view);
        }
        if view != self.view || self.status == Status::Normal || !self.is_primary() {
            return;
        }
        self.dvc.insert(from, (last_normal, snap, log, commit));
        let need = if self.cfg.bugs.has(Bug::VrViewChangeNeedsAll) {
            self.members.len()
        } else {
            self.f() + 1
        };
        if self.dvc.len() < need || !self.dvc.contains_key(&self.id) {
            return;
        }
        // The log of the replica that was normal most recently, then the highest op number.
        let dvc_len_bug = self.cfg.bugs.has(Bug::VrDvcLogLen);
        let (_, best_snap, best, _) = self
            .dvc
            .values()
            .max_by_key(|(ln, sn, l, _)| {
                let op = if dvc_len_bug {
                    // Bug: compares only the uncompacted tail, so a compacted replica loses.
                    l.len() as u64
                } else {
                    sn.as_ref().map_or(0, |(s, _)| *s) + l.len() as u64
                };
                (*ln, op)
            })
            .cloned()
            .unwrap();
        let commit = self.dvc.values().map(|(_, _, _, c)| *c).max().unwrap_or(0);
        self.install(view, best_snap.clone(), best.clone(), commit);
        let commit = self.commit;
        for m in self.others() {
            self.send(
                m,
                Msg::StartView {
                    view,
                    snap: best_snap.clone(),
                    log: best.clone(),
                    commit,
                },
            );
        }
    }

    fn on_start_view(&mut self, from: NodeId, view: u64, snap: SnapKv, log: VrLog, commit: u64) {
        if self.status == Status::Recovering
            || view < self.view
            || (view == self.view && self.status == Status::Normal && !self.behind)
            || (self.retired && epoch_of(view) == epoch_of(self.view))
        {
            return;
        }
        if epoch_of(view) > epoch_of(self.view) {
            if snap.is_some() {
                return;
            }
            let Some(next) = self.epoch_config(from, view, &log) else {
                return;
            };
            self.members = next;
            self.retired = false;
        } else if Some(from) != self.primary_of(view) {
            return;
        }
        self.install(view, snap, log, commit);
        let op = self.op();
        if op > self.commit {
            self.send(from, Msg::PrepareOk { view, op });
        }
        self.eager_epoch();
    }

    // ----- recovery -------------------------------------------------------------------------

    /// With membership changes the configuration this replica remembers may be out of date, so
    /// it asks every server there is.
    fn send_recovery(&mut self) {
        let nonce = self.nonce;
        let to: Vec<NodeId> = if self.cfg.vr_nodes > 0 {
            (0..self.cfg.vr_nodes as NodeId)
                .filter(|&m| m != self.id)
                .collect()
        } else {
            self.others()
        };
        for m in to {
            self.send(m, Msg::Recovery { nonce });
        }
        self.reset_timer();
    }

    fn on_recovery(&mut self, from: NodeId, nonce: u64) {
        if self.status != Status::Normal || self.retired || !self.members.contains(&self.id) {
            return;
        }
        let state = self
            .is_primary()
            .then(|| (self.snap_opt(), self.log.clone(), self.commit));
        let view = self.view;
        self.send(from, Msg::RecoveryResponse { view, nonce, state });
    }

    fn on_recovery_response(
        &mut self,
        from: NodeId,
        view: u64,
        nonce: u64,
        state: Option<(SnapKv, VrLog, u64)>,
    ) {
        if self.status != Status::Recovering || nonce != self.nonce {
            return;
        }
        self.responses.insert(from, (view, state));
        if self.cfg.vr_nodes > 0 {
            self.recover_across_epochs();
            return;
        }
        if self.responses.len() < self.f() + 1 {
            return;
        }
        let latest = self.responses.values().map(|(v, _)| *v).max().unwrap_or(0);
        let Some(p) = self.primary_of(latest) else {
            return;
        };
        if let Some((v, Some((snap, log, commit)))) = self.responses.get(&p).cloned() {
            if v == latest {
                self.install(latest, snap, log, commit);
            }
        }
    }

    /// Recovery when the configuration can change. The latest view any answer reports names
    /// an epoch; the primary of that view sends its log, which says who the epoch's members are.
    /// A majority of them must have answered, as in a fixed configuration. And if that log holds
    /// a reconfiguration op that takes this replica into the next epoch, the next epoch may
    /// already have started with this replica in it, so it waits to hear from that epoch.
    fn recover_across_epochs(&mut self) {
        let latest = self.responses.values().map(|(v, _)| *v).max().unwrap_or(0);
        let Some((p, (snap, log, commit))) = self.responses.iter().find_map(|(&p, (v, st))| {
            (*v == latest)
                .then(|| st.clone().map(|st| (p, st)))
                .flatten()
        }) else {
            return;
        };
        let configs = configs_of(&self.initial, &log);
        let e = epoch_of(latest) as usize;
        let Some(members) = configs.get(e).cloned() else {
            return;
        };
        if primary_in(&members, latest) != Some(p) {
            return;
        }
        let heard = self
            .responses
            .keys()
            .filter(|m| members.contains(m))
            .count();
        if heard < members.len() / 2 + 1 {
            return;
        }
        if configs
            .get(e + 1)
            .is_some_and(|next| next.contains(&self.id))
        {
            return;
        }
        if !members.contains(&self.id) {
            // Not in the latest epoch, so not in any it could have forgotten: wait, retired, for
            // a later epoch that adds it back.
            self.members = members.clone();
            self.retired = true;
            self.told = members;
            self.view = latest;
            self.status = Status::Normal;
            self.last_normal = latest;
            self.log = log;
            self.commit = commit;
            self.responses.clear();
            self.deadline = u64::MAX;
            return;
        }
        self.members = members;
        self.retired = false;
        self.install(latest, snap, log, commit);
    }
}

/// `3` in the first epoch, `e1.v0` after it.
fn view_number(view: u64) -> String {
    match epoch_of(view) {
        0 => view.to_string(),
        _ => show_view(view),
    }
}

fn primary_in(members: &[NodeId], view: u64) -> Option<NodeId> {
    if members.is_empty() {
        None
    } else {
        let v = view & (EPOCH - 1);
        Some(members[(v % members.len() as u64) as usize])
    }
}

/// The reconfiguration ops in a log that starts after op `snap`: (op number, new members).
fn config_ops(log: &[Arc<Entry>], snap: u64) -> Vec<(u64, Vec<NodeId>)> {
    log.iter()
        .enumerate()
        .filter_map(|(i, e)| match &e.data {
            EntryData::Config(m) => Some((snap + i as u64 + 1, m.clone())),
            _ => None,
        })
        .collect()
}

/// The configuration of every epoch a log knows of: the initial one, then one per
/// reconfiguration op. Membership changes run without snapshots, so the log is whole.
fn configs_of(initial: &[NodeId], log: &[Arc<Entry>]) -> Vec<Vec<NodeId>> {
    let mut v = vec![initial.to_vec()];
    v.extend(config_ops(log, 0).into_iter().map(|(_, m)| m));
    v
}

impl Replica for VrReplica {
    type Msg = Msg;
    type Disk = VrDisk;

    fn fresh_disk(_id: NodeId, initial: &[NodeId]) -> VrDisk {
        VrDisk {
            initial: initial.to_vec(),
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
            initial: if cfg.vr_nodes > 0 {
                (0..cfg.vr_voters as NodeId).collect()
            } else {
                disk.initial.clone()
            },
            members: disk.members.clone(),
            retired: false,
            told: Vec::new(),
            view: 0,
            status: Status::Normal,
            last_normal: 0,
            behind: false,
            snap: 0,
            snap_kv: Arc::new(Kv::default()),
            log: Arc::new(Vec::new()),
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
            heard: BTreeMap::new(),
            quorum_at: u64::MAX,
            outbox: Vec::new(),
        };
        if disk.restarted && cfg.vr_nodes > 0 && !cfg.bugs.has(Bug::VrSkipRecovery) {
            // With membership changes, even a server outside the configuration it remembers
            // must recover: it may have been in a later epoch it no longer knows of, and taking
            // that epoch's StartEpoch would make it forget what it did there.
            r.reset_timer();
            r.status = Status::Recovering;
            r.nonce = r.rng.next_u64();
            r.send_recovery();
        } else if r.members.contains(&id) {
            r.reset_timer();
            if !disk.restarted {
                let view = r.view;
                r.install(view, None, Arc::new(Vec::new()), 0);
            } else if cfg.bugs.has(Bug::VrSkipRecovery) {
                // Bug: rejoin at the old view as if nothing was lost.
                r.install(disk.view, None, Arc::new(Vec::new()), 0);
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
            initial: self.initial,
            members: self.members,
            restarted: true,
            view: self.view,
        }
    }

    fn tick(&mut self, now: u64) {
        self.now = now;
        // Timeless (the model checker): every tick is a timeout, so any replica may give up on
        // its primary at any moment. That is every timing the timed replica can have, and more.
        let due = |at: u64| self.cfg.timeless || now >= at;
        if self.status == Status::Recovering && !self.members.contains(&self.id) {
            if due(self.deadline) {
                self.send_recovery();
            }
        } else if self.members.contains(&self.id) {
            match self.status {
                Status::Normal if self.is_primary() => {
                    if due(self.heartbeat) {
                        self.broadcast_prepare(true);
                    }
                    // A primary that no majority has answered for a view-change timeout gives
                    // up its view. Its Prepares may still be arriving (it may only have stopped
                    // hearing), and while they do no backup would ever start a view change.
                    if now >= self.quorum_at {
                        let window = self.cfg.election_min_us;
                        let heard = 1 + self
                            .heard
                            .values()
                            .filter(|&&t| now.saturating_sub(t) < window)
                            .count();
                        if heard <= self.f() && !self.cfg.bugs.has(Bug::NoCheckQuorum) {
                            let v = self.view + 1;
                            self.start_view_change(v);
                        } else {
                            self.quorum_at = now + window;
                        }
                    }
                }
                Status::Normal | Status::ViewChange => {
                    if due(self.deadline) {
                        // A member that missed StartEpoch may be the one this view change needs.
                        self.tell_untold();
                        let v = self.view + 1;
                        self.start_view_change(v);
                    }
                }
                Status::Recovering => {
                    if due(self.deadline) {
                        self.send_recovery();
                    }
                }
            }
        } else if self.retired && due(self.deadline) {
            // Out of the new epoch: keep telling its members until each has answered, since the
            // first view's primary may be a new server that has nothing yet.
            self.tell_untold();
            self.deadline = self.now + self.cfg.heartbeat_us;
        }
    }

    fn handle_message(&mut self, now: u64, env: Envelope<Msg>) {
        self.now = now;
        let from = env.from;
        if matches!(
            env.msg,
            Msg::Prepare { .. }
                | Msg::PrepareOk { .. }
                | Msg::StartViewChange { .. }
                | Msg::DoViewChange { .. }
        ) && epoch_of(env.msg.term()) < epoch_of(self.view)
        {
            self.tell_epoch(from);
        }
        if epoch_of(env.msg.term()) >= epoch_of(self.view)
            && epoch_of(self.view) > 0
            && !self.told.contains(&from)
        {
            self.told.push(from);
        }
        match env.msg {
            Msg::Prepare {
                view,
                start,
                entries,
                commit,
            } => self.on_prepare(from, view, start, entries, commit),
            Msg::Snap {
                view,
                snap,
                kv,
                entries,
                commit,
            } => self.on_snap(from, view, snap, kv, entries, commit),
            Msg::PrepareOk { view, op } => self.on_prepare_ok(from, view, op),
            Msg::StartViewChange { view } => self.on_svc(from, view),
            Msg::DoViewChange {
                view,
                snap,
                log,
                last_normal,
                commit,
            } => self.on_dvc(from, view, snap, log, last_normal, commit),
            Msg::StartView {
                view,
                snap,
                log,
                commit,
            } => self.on_start_view(from, view, snap, log, commit),
            Msg::Recovery { nonce } => self.on_recovery(from, nonce),
            Msg::RecoveryResponse { view, nonce, state } => {
                self.on_recovery_response(from, view, nonce, state)
            }
            Msg::StartEpoch { view, log, commit } => self.on_start_epoch(from, view, log, commit),
            Msg::EpochStarted { view } => self.on_epoch_started(from, view),
        }
    }

    fn handle_client(&mut self, now: u64, req: ClientRequest) {
        self.now = now;
        self.on_request(req);
    }

    /// Reconfiguration (VR Revisited, section 7): the primary appends the new configuration as
    /// an op and takes no more requests in this epoch. Once the op commits, the next epoch starts.
    fn propose_config(&mut self, now: u64, change: ConfigChange) -> Result<Index, &'static str> {
        self.now = now;
        if self.cfg.vr_nodes == 0 || self.cfg.vr_snapshots {
            return Err("membership changes are not supported");
        }
        if self.status != Status::Normal || !self.is_primary() || self.retired {
            return Err("not the primary");
        }
        if self.reconfiguring() {
            return Err("a membership change is in progress");
        }
        let mut next = self.members.clone();
        match change {
            ConfigChange::Add(n) if next.contains(&n) => return Err("already a member"),
            ConfigChange::Add(n) => next.push(n),
            ConfigChange::Remove(n) if !next.contains(&n) => return Err("not a member"),
            ConfigChange::Remove(n) => next.retain(|&m| m != n),
            ConfigChange::Replace(mask) => next = ConfigChange::members(mask),
        }
        next.sort_unstable();
        let mut now_members = self.members.clone();
        now_members.sort_unstable();
        if next.is_empty() || next == now_members {
            return Err("not a change");
        }
        let entry = Entry::new(self.view, EntryData::Config(next));
        Arc::make_mut(&mut self.log).push(Arc::new(entry));
        let op = self.op();
        self.acked.insert(self.id, op);
        self.broadcast_prepare(false);
        self.advance_commit();
        self.eager_epoch();
        Ok(op)
    }

    fn next_deadline(&self) -> u64 {
        if self.retired {
            return if self.members.iter().all(|m| self.told.contains(m)) {
                u64::MAX
            } else {
                self.deadline
            };
        }
        if !self.members.contains(&self.id) && self.status != Status::Recovering {
            return u64::MAX;
        }
        if self.status == Status::Normal && self.is_primary() {
            self.heartbeat.min(self.quorum_at)
        } else {
            self.deadline
        }
    }

    fn take_outbox(&mut self) -> Vec<Output<Msg>> {
        std::mem::take(&mut self.outbox)
    }

    fn lost_state(&self) -> bool {
        self.status == Status::Recovering
    }
    fn disk_lost(_d: &Self::Disk) -> bool {
        true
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
        self.snap
    }
    fn members(&self) -> &[NodeId] {
        &self.members
    }
    /// The current epoch's configuration, and any a reconfiguration op in the log may bring.
    fn quorum_sets(&self) -> Vec<Vec<NodeId>> {
        let mut sets = vec![self.members.clone()];
        let e = epoch_of(self.view) as usize;
        sets.extend(configs_of(&self.initial, &self.log).into_iter().skip(e + 1));
        sets
    }
    fn voted_for(&self) -> Option<NodeId> {
        None
    }
    fn leader(&self) -> Option<NodeId> {
        (self.status == Status::Normal && !self.retired && self.members.contains(&self.id))
            .then(|| self.primary_of(self.view))
            .flatten()
    }
    fn unsynced(&self) -> bool {
        self.op() > 0
    }
    fn syncs(&self) -> u64 {
        0
    }
    /// Status (normal, view change, recovering), whether it is behind on a view's log, and
    /// whether it is normal in a view later than the last one it holds the log of.
    fn coverage_extra(&self) -> Option<u8> {
        let gap = self.status == Status::Normal && self.last_normal < self.view;
        Some(self.status as u8 | (self.behind as u8) << 2 | (gap as u8) << 3)
    }
    fn disk_summary(d: &VrDisk) -> (Term, Index, Index, u64) {
        (d.view, 0, 0, 0)
    }
}

// ----- model checking -----------------------------------------------------------------------

fn put_vr_log(out: &mut Vec<u8>, log: &[Arc<Entry>]) {
    put(out, log.len() as u64);
    for e in log {
        put(out, e.digest());
    }
}

fn put_members(out: &mut Vec<u8>, perm: &[NodeId], members: &[NodeId]) {
    // In order: the order decides which replica is primary of each view.
    out.push(members.len() as u8);
    out.extend(members.iter().map(|&m| perm[m as usize]));
}

fn put_snap(out: &mut Vec<u8>, snap: &SnapKv) {
    match snap {
        Some((s, kv)) => {
            out.push(1);
            put(out, *s);
            put_kv(out, kv);
        }
        None => out.push(0),
    }
}

impl crate::mc::Checkable for VrReplica {
    const SYMMETRIC: bool = false;
    const TERM: &'static str = "view";

    fn show_term(t: Term) -> String {
        view_number(t)
    }
    const CHECK_COMPLETENESS: bool = true;

    fn entry_digest(&self, index: Index) -> Option<u64> {
        if index <= self.snap {
            return None;
        }
        let i = (index - self.snap - 1) as usize;
        self.log.get(i).map(|e| e.digest())
    }

    /// Leaves out the clock, the timers and the RNG, which only decide when a timeout fires.
    fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[self.id as usize]);
        put_members(out, perm, &self.members);
        out.push(self.retired as u8);
        put_ids(out, perm, &self.told);
        put(out, self.view);
        out.push(self.status as u8);
        put(out, self.last_normal);
        out.push(self.behind as u8);
        if self.snap > 0 {
            out.push(1);
            put(out, self.snap);
            put_kv(out, &self.snap_kv);
        } else {
            out.push(0);
        }
        put_vr_log(out, &self.log);
        put(out, self.commit);
        put(out, self.applied);
        put_kv(out, &self.kv);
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
        for (op, (c, s)) in &self.pending {
            put(out, *op);
            put(out, *c as u64);
            put(out, *s);
        }
        put_ids(out, perm, &self.svc);
        out.push(self.sent_dvc as u8);
        let mut dvc: Vec<(u8, &DvcEntry)> = self
            .dvc
            .iter()
            .map(|(&k, v)| (perm[k as usize], v))
            .collect();
        dvc.sort_unstable_by_key(|(k, _)| *k);
        out.push(dvc.len() as u8);
        for (k, (ln, sn, log, c)) in dvc {
            out.push(k);
            put(out, *ln);
            put_snap(out, sn);
            put_vr_log(out, log);
            put(out, *c);
        }
        put(out, self.nonce);
        let mut rs: Vec<_> = self
            .responses
            .iter()
            .map(|(&k, v)| (perm[k as usize], v))
            .collect();
        rs.sort_unstable_by_key(|(k, _)| *k);
        out.push(rs.len() as u8);
        for (k, (v, st)) in rs {
            out.push(k);
            put(out, *v);
            match st {
                Some((sn, log, c)) => {
                    out.push(1);
                    put_snap(out, sn);
                    put_vr_log(out, log);
                    put(out, *c);
                }
                None => out.push(0),
            }
        }
    }

    fn encode_disk(d: &VrDisk, perm: &[NodeId], out: &mut Vec<u8>) {
        put_members(out, perm, &d.members);
        out.push(d.restarted as u8);
        put(out, d.view);
    }

    fn encode_msg(env: &Envelope<Msg>, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[env.from as usize]);
        out.push(perm[env.to as usize]);
        match &env.msg {
            Msg::Prepare {
                view,
                start,
                entries,
                commit,
            } => {
                out.push(0);
                put(out, *view);
                put(out, *start);
                put_vr_log(out, entries);
                put(out, *commit);
            }
            Msg::PrepareOk { view, op } => {
                out.push(1);
                put(out, *view);
                put(out, *op);
            }
            Msg::StartViewChange { view } => {
                out.push(2);
                put(out, *view);
            }
            Msg::DoViewChange {
                view,
                snap,
                log,
                last_normal,
                commit,
            } => {
                out.push(3);
                put(out, *view);
                put_snap(out, snap);
                put_vr_log(out, log);
                put(out, *last_normal);
                put(out, *commit);
            }
            Msg::StartView {
                view,
                snap,
                log,
                commit,
            } => {
                out.push(4);
                put(out, *view);
                put_snap(out, snap);
                put_vr_log(out, log);
                put(out, *commit);
            }
            Msg::Recovery { nonce } => {
                out.push(5);
                put(out, *nonce);
            }
            Msg::RecoveryResponse { view, nonce, state } => {
                out.push(6);
                put(out, *view);
                put(out, *nonce);
                match state {
                    Some((sn, log, c)) => {
                        out.push(1);
                        put_snap(out, sn);
                        put_vr_log(out, log);
                        put(out, *c);
                    }
                    None => out.push(0),
                }
            }
            Msg::StartEpoch { view, log, commit } => {
                out.push(8);
                put(out, *view);
                put_vr_log(out, log);
                put(out, *commit);
            }
            Msg::EpochStarted { view } => {
                out.push(9);
                put(out, *view);
            }
            Msg::Snap {
                view,
                snap,
                kv,
                entries,
                commit,
            } => {
                out.push(7);
                put(out, *view);
                put(out, *snap);
                put_kv(out, kv);
                put_vr_log(out, entries);
                put(out, *commit);
            }
        }
    }

    fn signature(&self) -> [u64; 7] {
        [
            2,
            self.status as u64,
            self.view,
            self.commit,
            self.op(),
            self.applied,
            self.last_normal,
        ]
    }

    fn disk_signature(d: &VrDisk) -> [u64; 7] {
        [1, d.restarted as u64, d.view, 0, 0, 0, 0]
    }

    fn describe_restart(i: NodeId) -> String {
        format!("n{i} restarts with nothing but its configuration")
    }

    fn describe_timeout(&self, i: NodeId) -> String {
        match self.status {
            _ if self.retired => format!("n{i}, out of the new epoch, tells its members again"),
            Status::Normal if self.is_primary() => {
                format!(
                    "n{i} (primary of view {}) resends what each backup lacks",
                    view_number(self.view)
                )
            }
            Status::Recovering => format!("n{i} asks again to recover"),
            _ => format!(
                "n{i} gives up on view {} and starts a view change to view {}",
                view_number(self.view),
                view_number(self.view + 1)
            ),
        }
    }
}

#[cfg(test)]
mod tests;
