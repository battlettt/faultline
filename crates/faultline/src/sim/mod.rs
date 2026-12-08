//! The deterministic simulator.
//!
//! One event queue ordered by `(virtual time, insertion sequence)` drives everything: message
//! deliveries, node timers, client timers, scheduled faults and membership requests. Nothing
//! reads a real clock, spawns a thread or iterates a hash map, so a scenario always produces the
//! same sequence of events, and [`RunReport::fingerprint`] proves it.

pub mod client;
pub mod clock;
pub mod record;
pub mod trace;

use crate::bugs::BugSet;
use crate::check::elle::{self, ElleReport};
use crate::check::history::{HOp, HTxn, History, OpKind};
use crate::check::invariants::Invariants;
use crate::check::lin::{self, LinReport, LinResult};
use crate::check::{Violation, ViolationKind};
use crate::config::RaftConfig;
use crate::kv::{Mop, Op, Response};
use crate::raft::message::{ClientReply, ClientRequest, Envelope, Reply};
use crate::raft::{ConfigChange, Node, Output, Role};
use crate::replica::{Replica, WireMsg};
use crate::rng::Rng;
use crate::scenario::{Fault, Protocol, Scenario, Workload};
use crate::{Index, NodeId, Term};
use client::{Client, Pending};
use clock::Clock;
use record::{Fate, MsgRec, NodeView, Recording, Step, CLIENT_BASE};
use serde::Serialize;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use trace::Fnv;

/// A node's coverage-relevant fields just before it handles an event.
struct CovBefore {
    role: Role,
    term: Term,
    commit: Index,
    last: Index,
    snap: Index,
    config: usize,
}

/// Default linearizability search budget (steps) for a run.
pub const LIN_BUDGET: u64 = 4_000_000;
/// Hard cap on processed events, so a pathological scenario cannot hang the browser.
pub const MAX_EVENTS: u64 = 3_000_000;
/// After a `Settle`, how long the cluster gets to recover before every new op must complete.
pub const SETTLE_GRACE_US: u64 = 3_000_000;

enum Ev<M> {
    Msg {
        env: Envelope<M>,
        rec: u32,
        dup: bool,
    },
    ToNode {
        node: NodeId,
        req: ClientRequest,
        rec: u32,
    },
    ToClient {
        reply: ClientReply,
        rec: u32,
    },
    NodeWake {
        node: NodeId,
        epoch: u64,
    },
    ClientWake {
        client: u32,
        epoch: u64,
    },
    Fault(usize),
    Admin {
        change: ConfigChange,
        tries: u32,
    },
}

struct Queued<M> {
    t: u64,
    seq: u64,
    ev: Ev<M>,
}

impl<M> PartialEq for Queued<M> {
    fn eq(&self, o: &Self) -> bool {
        self.t == o.t && self.seq == o.seq
    }
}
impl<M> Eq for Queued<M> {}
impl<M> PartialOrd for Queued<M> {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl<M> Ord for Queued<M> {
    fn cmp(&self, o: &Self) -> Ordering {
        // BinaryHeap is a max-heap: invert for earliest-first.
        (o.t, o.seq).cmp(&(self.t, self.seq))
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Stats {
    pub msgs_sent: u64,
    pub msgs_delivered: u64,
    pub msgs_lost: u64,
    pub msgs_duplicated: u64,
    pub client_requests: u64,
    pub crashes: u64,
    pub restarts: u64,
    pub leaders_elected: u64,
    pub disk_syncs: u64,
    pub config_changes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// No invariant broke and the history is linearizable.
    Pass,
    /// A safety invariant or linearizability failed.
    Fail,
    /// The checker ran out of budget. Not a pass.
    Unknown,
}

#[derive(Clone, Debug, Serialize)]
pub struct RunReport {
    pub verdict: Verdict,
    /// Hex FNV-1a 64 over every processed event (a string so JavaScript keeps all 64 bits).
    pub fingerprint: String,
    pub events: u64,
    pub end_us: u64,
    pub ops_completed: usize,
    pub ops_unknown: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub violation: Option<Violation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lin: Option<LinReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elle: Option<ElleReport>,
    /// Set when the scenario contains a fault outside Raft's model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub out_of_model: Option<String>,
    /// After a `Settle`: microseconds from the settle to the first completion of an op called at
    /// or after it. `None` with no settle, or when no such op completed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_us: Option<u64>,
    /// After a `Settle`: leaders elected after it (in a new term).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elections_after_settle: Option<u64>,
    pub stats: Stats,
    pub history: History,
}

impl RunReport {
    pub fn failed(&self) -> bool {
        self.verdict == Verdict::Fail
    }

    pub fn violation_kind(&self) -> Option<ViolationKind> {
        self.violation.as_ref().map(|v| v.kind)
    }
}

struct Net {
    group: Vec<u16>,
    /// A node that can reach every group (a non-transitive partition).
    bridge: Option<usize>,
    drop_ppm: u32,
    dup_ppm: u32,
    late_ppm: u32,
    echo_ppm: u32,
    min_delay: u64,
    max_delay: u64,
    /// Per node: (extra delay, until) for `Fault::Stall`.
    stall: Vec<(u64, u64)>,
    /// Nodes that hear nothing, and nodes whose messages go nowhere (one-way partitions).
    deaf: Vec<bool>,
    mute: Vec<bool>,
}

/// The Raft simulator. Other protocols use [`Sim`] directly.
pub type World = Sim<Node>;

/// The liveness check's finding.
enum Live {
    /// No settle, or every op called after the grace period completed.
    Ok,
    Stuck(String),
    /// The faults settled but no client called an op after the grace period.
    Unchecked,
}

pub struct Sim<R: Replica> {
    sc: Scenario,
    cfg: RaftConfig,
    now: u64,
    seq: u64,
    queue: BinaryHeap<Queued<R::Msg>>,
    n: usize,
    nodes: Vec<Option<R>>,
    down_storage: Vec<Option<R::Disk>>,
    incarnation: Vec<u64>,
    clocks: Vec<Clock>,
    /// How far each node's wall clock has been stepped (it survives a restart, like the OS's).
    wall_steps: Vec<i64>,
    wake_epoch: Vec<u64>,
    wake_at: Vec<u64>,
    net: Net,
    link_rng: Vec<Rng>,
    c2n_rng: Vec<Rng>,
    n2c_rng: Vec<Rng>,
    crash_rng: Rng,
    root: Rng,
    clients: Vec<Client>,
    ops_issued: u32,
    history: History,
    inv: Invariants,
    violation: Option<Violation>,
    fp: Fnv,
    events: u64,
    stats: Stats,
    rec: Option<Recording>,
    done: bool,
    /// Coverage map, when a search strategy asked for one. Never touches the fingerprint or RNG.
    cov: Option<crate::search::coverage::Bitmap>,
    /// What the node is about to handle, folded into the coverage feature.
    cov_tag: u64,
    /// When a `Settle` fault fired: the liveness check covers ops called a grace period later.
    settled_at: Option<u64>,
    /// Set at the `Settle` when fewer than a majority of servers would come out of it holding
    /// their state (VR replicas that lost it). Such a cluster cannot recover by design.
    settle_short: Option<String>,
    /// Leaders elected before the settle, so the report can count elections after it.
    leaders_at_settle: usize,
    /// The leader the last `TransferLeader` fault asked to hand over.
    handed_over: Option<NodeId>,
    /// `PartitionOnLead`: the node, its term when the fault fired, and the groups.
    on_lead: Option<(NodeId, crate::Term, Vec<Vec<NodeId>>)>,
}

impl Net {
    fn cut(&self, a: usize, b: usize) -> bool {
        self.group[a] != self.group[b] && self.bridge != Some(a) && self.bridge != Some(b)
    }

    /// Whether a message from `from` to `to` is lost to the network's shape right now.
    fn blocked(&self, from: usize, to: usize) -> bool {
        self.cut(from, to) || self.mute[from] || self.deaf[to]
    }
}

impl<R: Replica> Sim<R> {
    pub fn new(sc: &Scenario) -> Self {
        let sc = sc.clone();
        let n = (sc.nodes as usize).clamp(1, crate::MAX_NODES);
        let voters = (sc.voters as usize).clamp(1, n);
        let cfg = sc.raft_config();
        let root = Rng::new(sc.seed);
        let initial: Vec<NodeId> = (0..voters as NodeId).collect();
        let mut nodes = Vec::with_capacity(n);
        for i in 0..n {
            let st = R::fresh_disk(i as NodeId, if i < voters { &initial } else { &[] });
            let rng = root.fork(0x100 + i as u64).fork(0);
            nodes.push(Some(R::boot(i as NodeId, &cfg, st, rng, 0)));
        }
        let mut link_rng = Vec::with_capacity(n * n);
        for a in 0..n {
            for b in 0..n {
                link_rng.push(root.fork(0x1000 + (a * 16 + b) as u64));
            }
        }
        let nc = sc.clients as usize;
        let mut c2n_rng = Vec::new();
        let mut n2c_rng = Vec::new();
        for c in 0..nc {
            for b in 0..n {
                c2n_rng.push(root.fork(0x2000 + (c * 16 + b) as u64));
                n2c_rng.push(root.fork(0x3000 + (c * 16 + b) as u64));
            }
        }
        let clients = (0..nc as u32)
            .map(|c| Client::new(c, root.fork(0x4000 + c as u64), n as u8))
            .collect();
        let net = Net {
            group: vec![0; n],
            bridge: None,
            drop_ppm: sc.net.drop_ppm,
            dup_ppm: sc.net.dup_ppm,
            late_ppm: sc.net.late_ppm,
            echo_ppm: sc.net.echo_ppm,
            min_delay: sc.net.min_delay_us,
            max_delay: sc.net.max_delay_us.max(sc.net.min_delay_us),
            stall: vec![(0, 0); n],
            deaf: vec![false; n],
            mute: vec![false; n],
        };
        let mut w = Sim {
            cfg,
            now: 0,
            seq: 0,
            queue: BinaryHeap::new(),
            n,
            nodes,
            down_storage: (0..n).map(|_| None).collect(),
            incarnation: vec![0; n],
            clocks: vec![Clock::new(); n],
            wall_steps: vec![0; n],
            wake_epoch: vec![0; n],
            wake_at: vec![u64::MAX; n],
            net,
            link_rng,
            c2n_rng,
            n2c_rng,
            crash_rng: root.fork(0x5000),
            root,
            clients,
            ops_issued: 0,
            history: History::default(),
            inv: Invariants::named(match sc.protocol {
                crate::scenario::Protocol::Raft => "term",
                crate::scenario::Protocol::Vr => "view",
                crate::scenario::Protocol::Paxos => "ballot",
            }),
            violation: None,
            fp: Fnv::new(),
            events: 0,
            stats: Stats::default(),
            rec: None,
            done: false,
            settled_at: None,
            settle_short: None,
            leaders_at_settle: 0,
            handed_over: None,
            on_lead: None,
            cov: None,
            cov_tag: 0,
            sc,
        };
        for i in 0..n {
            w.reschedule(i);
        }
        for (i, f) in w.sc.faults.iter().enumerate() {
            let t = f.at_us;
            w.seq += 1;
            w.queue.push(Queued {
                t,
                seq: w.seq,
                ev: Ev::Fault(i),
            });
        }
        for c in 0..nc {
            w.schedule_client(c, 0);
        }
        w
    }

    /// Turn on recording (call before stepping).
    pub fn record(&mut self) {
        let views: Vec<NodeView> = (0..self.n).map(|i| self.view(i)).collect();
        self.rec = Some(Recording {
            initial: views.clone(),
            last: views,
            ..Default::default()
        });
    }

    pub fn recording(&self) -> Option<&Recording> {
        self.rec.as_ref()
    }

    pub fn now(&self) -> u64 {
        self.now
    }

    pub fn events(&self) -> u64 {
        self.events
    }

    pub fn node(&self, i: usize) -> Option<&R> {
        self.nodes.get(i).and_then(|n| n.as_ref())
    }

    pub fn node_count(&self) -> usize {
        self.n
    }

    pub fn history(&self) -> &History {
        &self.history
    }

    pub fn violation(&self) -> Option<&Violation> {
        self.violation.as_ref()
    }

    pub fn clock_ppm(&self, i: usize) -> i64 {
        self.clocks[i].ppm()
    }

    pub fn is_partitioned(&self, a: usize, b: usize) -> bool {
        self.net.cut(a, b)
    }

    fn push(&mut self, t: u64, ev: Ev<R::Msg>) {
        self.seq += 1;
        self.queue.push(Queued {
            t,
            seq: self.seq,
            ev,
        });
    }

    fn reschedule(&mut self, i: usize) {
        let Some(node) = self.nodes[i].as_ref() else {
            return;
        };
        let local = node.next_deadline();
        let g = if local == u64::MAX {
            u64::MAX
        } else {
            self.clocks[i].global(local).max(self.now)
        };
        if g != self.wake_at[i] {
            self.wake_at[i] = g;
            self.wake_epoch[i] += 1;
            if g != u64::MAX {
                let epoch = self.wake_epoch[i];
                self.push(
                    g,
                    Ev::NodeWake {
                        node: i as NodeId,
                        epoch,
                    },
                );
            }
        }
    }

    fn schedule_client(&mut self, c: usize, at: u64) {
        self.clients[c].epoch += 1;
        let epoch = self.clients[c].epoch;
        self.push(
            at,
            Ev::ClientWake {
                client: c as u32,
                epoch,
            },
        );
    }

    /// Process one event. Returns false when the run is over.
    pub fn step(&mut self) -> bool {
        if self.done {
            return false;
        }
        let Some(q) = self.queue.pop() else {
            self.done = true;
            return false;
        };
        if q.t > self.sc.horizon_us || self.events >= MAX_EVENTS {
            self.now = self.now.max(q.t.min(self.sc.horizon_us));
            self.done = true;
            return false;
        }
        self.now = q.t;
        self.events += 1;
        self.fp.u64(q.t);
        let mut step = self.rec.as_ref().map(|_| Step {
            t: q.t,
            e: self.events,
            kind: "",
            text: String::new(),
            msg: None,
            op: None,
            nodes: Vec::new(),
        });
        self.dispatch(q.ev, &mut step);
        if let Some(mut s) = step {
            if !s.kind.is_empty() {
                let views: Vec<NodeView> = (0..self.n).map(|i| self.view(i)).collect();
                let rec = self.rec.as_mut().unwrap();
                for (i, v) in views.iter().enumerate() {
                    if rec.last[i] != *v {
                        s.nodes.push((i as u8, *v));
                    }
                }
                rec.last = views;
                rec.steps.push(s);
            }
        }
        if self.violation.is_some() {
            self.done = true;
        }
        true
    }

    /// Step until `events` events have been processed (or the run ends).
    pub fn run_until(&mut self, events: u64) {
        while self.events < events && self.step() {}
    }

    pub fn down_storage(&self, i: usize) -> Option<&R::Disk> {
        self.down_storage.get(i).and_then(|s| s.as_ref())
    }

    pub fn run_to_end(&mut self) {
        while self.step() {}
    }

    /// Run to completion and judge the result.
    pub fn run(mut self) -> RunReport {
        self.run_to_end();
        self.finish(LIN_BUDGET)
    }

    pub fn finish(&mut self, lin_budget: u64) -> RunReport {
        // Ops still in flight at the horizon have unknown outcomes; nothing to do, ret is None.
        let mut violation = self.violation.clone();
        let mut lin_report = None;
        let mut elle_report = None;
        let mut verdict = Verdict::Pass;
        if violation.is_some() {
            verdict = Verdict::Fail;
        } else if !self.history.txns.is_empty() {
            let r = elle::check(&self.history);
            if let Some(a) = r.anomalies.first() {
                verdict = Verdict::Fail;
                violation = Some(Violation {
                    kind: if a.kind.realtime() {
                        ViolationKind::StrictSerializability
                    } else {
                        ViolationKind::Isolation
                    },
                    at_us: self.now,
                    detail: a.detail.clone(),
                });
            }
            elle_report = Some(r);
        } else {
            let r = lin::check(&self.history, lin_budget);
            match &r.result {
                LinResult::Ok => {}
                LinResult::Violation(v) => {
                    verdict = Verdict::Fail;
                    violation = Some(Violation {
                        kind: ViolationKind::Linearizability,
                        at_us: self.now,
                        detail: format!(
                            "key {}: no legal order explains op #{} (deepest valid prefix: {} ops)",
                            v.key,
                            v.stuck,
                            v.partial.len()
                        ),
                    });
                }
                LinResult::Unknown { .. } => verdict = Verdict::Unknown,
            }
            lin_report = Some(r);
        }
        let mut out_of_model = self.sc.out_of_model();
        if verdict == Verdict::Pass {
            // A stall the protocol cannot avoid is excused only if the correct build, under the
            // same faults, would also have reached the settle short of state. Otherwise the
            // planted bug stranded those replicas, and the stall is its fault.
            let short = self
                .settle_short
                .clone()
                .filter(|_| self.sc.bugs == BugSet::NONE || self.correct_build_is_short());
            match (self.liveness(), short) {
                (Live::Ok, _) => {}
                (_, Some(why)) => out_of_model = out_of_model.or(Some(why)),
                // Nothing was asked after the grace period, so progress was not tested.
                (Live::Unchecked, None) => verdict = Verdict::Unknown,
                (Live::Stuck(detail), None) => {
                    verdict = Verdict::Fail;
                    violation = Some(Violation {
                        kind: ViolationKind::Liveness,
                        at_us: self.now,
                        detail,
                    });
                }
            }
        }
        let mut stats = self.stats.clone();
        stats.leaders_elected = self.inv.leaders_elected() as u64;
        stats.disk_syncs = (0..self.n)
            .map(|i| match (&self.nodes[i], &self.down_storage[i]) {
                (Some(n), _) => n.syncs(),
                (None, Some(s)) => R::disk_summary(s).3,
                _ => 0,
            })
            .sum();
        RunReport {
            verdict,
            fingerprint: format!("{:016x}", self.fingerprint()),
            events: self.events,
            end_us: self.now,
            ops_completed: self.history.completed(),
            ops_unknown: self.history.unknown(),
            violation,
            lin: lin_report,
            elle: elle_report,
            out_of_model,
            recovery_us: self.recovery_us(),
            elections_after_settle: self
                .settled_at
                .map(|_| (self.inv.leaders_elected() - self.leaders_at_settle) as u64),
            stats,
            history: self.history.clone(),
        }
    }

    /// Time from the settle to the first completion of an op called at or after it.
    fn recovery_us(&self) -> Option<u64> {
        let settled = self.settled_at?;
        let ops = self.history.ops.iter().map(|o| (o.call, o.ret));
        let txns = self.history.txns.iter().map(|t| (t.call, t.ret));
        ops.chain(txns)
            .filter(|&(call, _)| call >= settled)
            .filter_map(|(_, ret)| ret)
            .min()
            .map(|r| r - settled)
    }

    /// After a `Settle` and a grace period, every op a client called must complete. An op that
    /// was given up on, or is still pending a full deadline before the horizon, is a stall.
    fn liveness(&self) -> Live {
        let Some(settled) = self.settled_at else {
            return Live::Ok;
        };
        let from = settled + SETTLE_GRACE_US;
        let last = self.now.saturating_sub(client::DEADLINE_US);
        let calls = self
            .history
            .ops
            .iter()
            .map(|o| (o.id, o.call, o.ret))
            .chain(self.history.txns.iter().map(|t| (t.id, t.call, t.ret)));
        let mut called = 0;
        let mut done = 0;
        let mut first_stuck = None;
        for (id, call, ret) in calls {
            if call < from || call > last {
                continue;
            }
            called += 1;
            match ret {
                Some(_) => done += 1,
                None => {
                    first_stuck.get_or_insert((id, call));
                }
            }
        }
        match first_stuck {
            Some((id, call)) => Live::Stuck(format!(
                "op #{id}, called {} ms after the faults settled, never completed ({done} of {called} ops called after the grace period did)",
                (call - settled) / 1000
            )),
            None if called == 0 => Live::Unchecked,
            None => Live::Ok,
        }
    }

    /// Replays this scenario without its planted bugs and reports whether that run, too, reached
    /// the settle with fewer than a majority holding state.
    fn correct_build_is_short(&self) -> bool {
        let mut sc = self.sc.clone();
        sc.bugs = BugSet::NONE;
        let mut w = Sim::<R>::new(&sc);
        w.run_to_end();
        w.settle_short.is_some()
    }

    /// A stall the protocol cannot avoid: once `down` is taken out, fewer than a majority of some
    /// configuration an up node knows hold usable state (VR replicas that are down or still
    /// recovering have none, and recovery needs answers from a majority). For Raft, only servers
    /// kept down count, and the generator keeps at most f of the first voters down; but after
    /// membership changes, or a mutated schedule, they can be a majority.
    fn short_of_state(&self, down: &[NodeId]) -> Option<String> {
        let lost = |m: NodeId| match self.nodes.get(m as usize).and_then(|n| n.as_ref()) {
            Some(n) => n.lost_state(),
            None => self.down_storage[m as usize]
                .as_ref()
                .is_some_and(|d| R::disk_lost(d)),
        };
        // Every configuration an up node knows (old and new while joint): with membership
        // changes, the servers kept down can be a majority of the current one.
        let mut sets: Vec<Vec<NodeId>> = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(i, _)| !down.contains(&(*i as NodeId)))
            .filter_map(|(_, n)| n.as_ref())
            .flat_map(|n| n.quorum_sets())
            .collect();
        sets.sort();
        sets.dedup();
        sets.into_iter().find_map(|members| {
            let with_state = members
                .iter()
                .filter(|&&m| !down.contains(&m) && !lost(m))
                .count();
            (!members.is_empty() && with_state * 2 <= members.len()).then(|| {
                format!(
                    "only {with_state} of {} servers are up and hold their state when the faults settle; recovery needs a majority",
                    members.len()
                )
            })
        })
    }

    pub fn fingerprint(&self) -> u64 {
        let mut f = self.fp;
        f.u64(self.events);
        f.finish()
    }

    // ----- dispatch -------------------------------------------------------------------------

    fn dispatch(&mut self, ev: Ev<R::Msg>, step: &mut Option<Step>) {
        match ev {
            Ev::Msg { env, rec, dup } => {
                self.fp.u8(1);
                self.fp.u8(env.from);
                self.fp.u8(env.to);
                self.fp.str(env.msg.kind());
                self.fp.u64(env.msg.term());
                let (from, to) = (env.from as usize, env.to as usize);
                let fate = if self.net.blocked(from, to) {
                    Fate::Partitioned
                } else if self.nodes[to].is_none() {
                    Fate::NodeDown
                } else {
                    Fate::Delivered
                };
                if let Some(s) = step {
                    s.kind = if fate == Fate::Delivered {
                        "deliver"
                    } else {
                        "lost"
                    };
                    s.text = format!(
                        "{}n{} \u{2192} n{}: {}",
                        if dup { "duplicate " } else { "" },
                        env.from,
                        env.to,
                        env.msg.describe()
                    );
                    s.msg = (rec != u32::MAX).then_some(rec);
                }
                self.set_fate(rec, fate);
                if fate == Fate::Delivered {
                    self.stats.msgs_delivered += 1;
                    if self.cov.is_some() {
                        let rel = self.nodes[to]
                            .as_ref()
                            .map_or(3, |n| env.msg.term().cmp(&n.term()) as i8 + 1);
                        let mut h = Fnv::new();
                        h.str(env.msg.kind());
                        h.u8(rel as u8);
                        h.u8(dup as u8);
                        self.cov_tag = h.finish();
                    }
                    self.with_node(to, |n, l| n.handle_message(l, env));
                } else {
                    self.stats.msgs_lost += 1;
                }
            }
            Ev::ToNode { node, req, rec } => {
                self.fp.u8(2);
                self.fp.u8(node);
                self.fp.u64(req.client as u64);
                self.fp.u64(req.seq);
                let up = self.nodes[node as usize].is_some();
                self.set_fate(rec, if up { Fate::Delivered } else { Fate::NodeDown });
                if let Some(s) = step {
                    s.kind = if up { "request" } else { "lost" };
                    s.text = format!(
                        "c{} \u{2192} n{}: {}",
                        req.client,
                        node,
                        describe_op(&req.op)
                    );
                    s.msg = (rec != u32::MAX).then_some(rec);
                }
                if up {
                    self.cov_tag = 0xC11E_0000 + req.op.kind_id() as u64;
                    self.with_node(node as usize, |n, l| n.handle_client(l, req));
                }
            }
            Ev::ToClient { reply, rec } => {
                self.fp.u8(3);
                self.fp.u64(reply.client as u64);
                self.fp.u64(reply.seq);
                self.fp.u8(matches!(reply.reply, Reply::Ok(_)) as u8);
                self.set_fate(rec, Fate::Delivered);
                if let Some(s) = step {
                    s.kind = "reply";
                    s.text = format!(
                        "n{} \u{2192} c{}: {}",
                        reply.from,
                        reply.client % client::SESSION_STRIDE,
                        match &reply.reply {
                            Reply::Ok(Response::Done) => "ok".to_string(),
                            Reply::Ok(Response::Expired) => "session expired".to_string(),
                            Reply::Ok(Response::Value(v)) => format!("value {}", show(v)),
                            Reply::Ok(Response::Txn(r)) => format!("read {}", show_lists(r)),
                            Reply::NotLeader(Some(h)) => format!("not leader, try n{h}"),
                            Reply::NotLeader(None) => "not leader".to_string(),
                        }
                    );
                    s.msg = (rec != u32::MAX).then_some(rec);
                }
                let op = self.on_reply(reply);
                if let Some(s) = step {
                    s.op = op;
                }
            }
            Ev::NodeWake { node, epoch } => {
                let i = node as usize;
                if epoch != self.wake_epoch[i] || self.nodes[i].is_none() {
                    return;
                }
                self.fp.u8(4);
                self.fp.u8(node);
                self.wake_at[i] = u64::MAX;
                let before = self.nodes[i].as_ref().map(|n| (n.role(), n.term()));
                self.cov_tag = 0x71C4;
                self.with_node(i, |n, l| n.tick(l));
                let after = self.nodes[i].as_ref().map(|n| (n.role(), n.term()));
                if let Some(s) = step {
                    if before != after {
                        if let Some((role, term)) = after {
                            s.kind = "timer";
                            s.text = match role {
                                Role::Candidate => {
                                    format!("n{node} times out, campaigns for term {term}")
                                }
                                Role::Leader => format!("n{node} becomes leader of term {term}"),
                                Role::Follower => format!("n{node} steps down in term {term}"),
                            };
                        }
                    }
                }
            }
            Ev::ClientWake { client, epoch } => {
                let c = client as usize;
                if epoch != self.clients[c].epoch {
                    return;
                }
                self.fp.u8(5);
                self.fp.u64(client as u64);
                let op = self.client_tick(c, step);
                if let Some(s) = step {
                    s.op = op;
                }
            }
            Ev::Fault(i) => {
                self.fp.u8(6);
                self.fp.u64(i as u64);
                let f = self.sc.faults[i].fault.clone();
                if let Some(s) = step {
                    s.kind = "fault";
                    s.text = f.describe();
                    // Faults aimed at the leader name the node they hit.
                    if matches!(
                        f,
                        Fault::IsolateLeader
                            | Fault::DeafenLeader
                            | Fault::MuteLeader
                            | Fault::ClockStepLeader { .. }
                            | Fault::CrashLeader { .. }
                            | Fault::RemoveLeader
                            | Fault::TransferLeader { .. }
                            | Fault::IsolateHandedOver
                    ) {
                        if let Some(l) = self.current_leader() {
                            s.text =
                                s.text
                                    .replacen("the leader", &format!("the leader (n{l})"), 1);
                        }
                        if let Fault::IsolateHandedOver = f {
                            if let Some(n) = self.handed_over {
                                s.text = format!("isolate n{n}, the leader that handed over");
                            }
                        }
                        if let Fault::TransferLeader { pick } = f {
                            if let Some((_, t)) = self.transfer_target(pick) {
                                s.text = s.text.replace("another voter", &format!("n{t}"));
                            }
                        }
                    }
                }
                // A crash that damages an entry says which one.
                let damaged = match f {
                    Fault::Crash {
                        node,
                        disk: crate::raft::storage::DiskMode::Corrupt,
                    } => Some(node as usize),
                    Fault::CrashLeader {
                        disk: crate::raft::storage::DiskMode::Corrupt,
                    } => self.current_leader(),
                    _ => None,
                };
                self.apply_fault(f);
                if let (Some(s), Some(v)) = (step, damaged) {
                    let what = match self.down_storage.get(v).and_then(|d| d.as_ref()) {
                        Some(d) => match R::disk_damage(d) {
                            Some(i) => format!("(power loss; entry {i} damaged)"),
                            None => "(power loss; no entry to damage)".into(),
                        },
                        None => "(power loss)".into(),
                    };
                    s.text = s.text.replace("(Corrupt)", &what);
                }
            }
            Ev::Admin { change, tries } => {
                self.fp.u8(7);
                self.admin(change, tries, step);
            }
        }
    }

    fn set_fate(&mut self, rec: u32, fate: Fate) {
        if rec == u32::MAX {
            return;
        }
        if let Some(r) = self.rec.as_mut() {
            r.msgs[rec as usize].fate = fate;
        }
    }

    fn record_msg(
        &mut self,
        from: u32,
        to: u32,
        at: u64,
        kind: &'static str,
        text: String,
        dup: bool,
    ) -> u32 {
        let Some(r) = self.rec.as_mut() else {
            return u32::MAX;
        };
        r.msgs.push(MsgRec {
            from,
            to,
            sent: self.now,
            at,
            kind,
            text,
            fate: Fate::InFlight,
            dup,
        });
        (r.msgs.len() - 1) as u32
    }

    fn with_node(&mut self, i: usize, f: impl FnOnce(&mut R, u64)) {
        let local = self.clocks[i].local(self.now);
        let Some(node) = self.nodes[i].as_mut() else {
            return;
        };
        let before = self.cov.is_some().then(|| CovBefore {
            role: node.role(),
            term: node.term(),
            commit: node.commit(),
            last: node.last_index(),
            snap: node.snap_index(),
            config: node.members().len(),
        });
        f(node, local);
        if let Some(b) = before {
            self.cover(i, b);
        }
        let Some(node) = self.nodes[i].as_mut() else {
            return;
        };
        let outs = node.take_outbox();
        let leader = (node.role() == Role::Leader).then(|| node.term());
        if let Some(term) = leader {
            if let Some(v) = self.inv.leader(self.now, term, i as NodeId) {
                self.violation.get_or_insert(v);
            }
        }
        if let Some(term) = leader {
            if let Some((_, _, groups)) = self
                .on_lead
                .take_if(|(n, t, _)| *n as usize == i && term > *t)
            {
                self.apply_fault(Fault::Partition { groups });
            }
        }
        for o in outs {
            match o {
                Output::Send(env) => self.send_msg(env),
                Output::Reply(r) => self.send_reply(r),
                Output::Applied {
                    index,
                    term,
                    digest,
                } => {
                    self.fp.u64(digest);
                    if let Some(v) = self.inv.applied(self.now, i as NodeId, index, term, digest) {
                        self.violation.get_or_insert(v);
                    }
                }
                // Not part of the fingerprint: only checked.
                Output::Snapshot { index, state } => {
                    if let Some(v) = self.inv.snapshot(self.now, i as NodeId, index, state) {
                        self.violation.get_or_insert(v);
                    }
                }
            }
        }
        self.reschedule(i);
    }

    // ----- coverage -------------------------------------------------------------------------

    /// Turn on the coverage map for this run.
    pub fn with_coverage(&mut self) {
        self.cov = Some(Default::default());
    }

    pub fn coverage(&self) -> Option<&crate::search::coverage::Bitmap> {
        self.cov.as_ref()
    }

    fn cover(&mut self, i: usize, b: CovBefore) {
        let Some(n) = self.nodes[i].as_ref() else {
            return;
        };
        let ups = self.nodes.iter().filter(|n| n.is_some()).count();
        let leaders = self
            .nodes
            .iter()
            .flatten()
            .filter(|n| n.role() == Role::Leader)
            .count();
        let split = (0..self.n).any(|x| self.net.cut(i, x));
        let max_commit = self
            .nodes
            .iter()
            .flatten()
            .map(|n| n.commit())
            .max()
            .unwrap_or(0);
        let mut h = Fnv::new();
        h.u64(self.cov_tag);
        h.u8(b.role as u8);
        h.u8(n.role() as u8);
        h.u8((n.term() > b.term) as u8);
        h.u8((n.commit() > b.commit) as u8);
        h.u8(n.last_index().cmp(&b.last) as i8 as u8);
        h.u8((n.snap_index() > b.snap) as u8);
        h.u8(n.members().len().cmp(&b.config) as i8 as u8);
        h.u8(n.voted_for().is_some() as u8);
        // Entries this node holds but has not synced: what a power loss would take away.
        h.u8(n.unsynced() as u8);
        h.u8((n.commit() < max_commit) as u8);
        h.u8(self.incarnation[i].min(2) as u8);
        h.u8(ups as u8);
        h.u8(leaders.min(3) as u8);
        h.u8(split as u8);
        if let Some(x) = n.coverage_extra() {
            h.u8(x);
        }
        let x = h.finish();
        if let Some(c) = self.cov.as_mut() {
            c.set((x ^ (x >> 16) ^ (x >> 32) ^ (x >> 48)) as u32);
        }
    }

    // ----- network --------------------------------------------------------------------------

    fn delay(rng: &mut Rng, net: &Net) -> u64 {
        rng.range(net.min_delay, net.max_delay + 1)
    }

    fn send_msg(&mut self, env: Envelope<R::Msg>) {
        self.stats.msgs_sent += 1;
        let (from, to) = (env.from as usize, env.to as usize);
        let text = if self.rec.is_some() {
            env.msg.describe()
        } else {
            String::new()
        };
        let kind = env.msg.kind();
        if self.net.blocked(from, to) {
            self.stats.msgs_lost += 1;
            let r = self.record_msg(from as u32, to as u32, self.now, kind, text, false);
            self.set_fate(r, Fate::Partitioned);
            return;
        }
        let rng = &mut self.link_rng[from * self.n + to];
        if rng.chance_ppm(self.net.drop_ppm) {
            self.stats.msgs_lost += 1;
            let at = self.now + 1;
            let r = self.record_msg(from as u32, to as u32, at, kind, text, false);
            self.set_fate(r, Fate::Dropped);
            return;
        }
        let (extra, until) = self.net.stall[from];
        let d = Self::delay(rng, &self.net) + if self.now < until { extra } else { 0 };
        // Drawn only when the fault is on, so runs without it stay as they were.
        let late = self.net.late_ppm > 0 && rng.chance_ppm(self.net.late_ppm);
        let d = if late {
            d + rng.range(0, crate::scenario::LATE_US + 1)
        } else {
            d
        };
        let dup = rng.chance_ppm(self.net.dup_ppm).then(|| {
            // Duplicates arrive late, so they also reorder.
            rng.range(self.net.min_delay, self.net.max_delay * 4 + 1)
        });
        let echo = (self.net.echo_ppm > 0 && rng.chance_ppm(self.net.echo_ppm))
            .then(|| rng.range(0, crate::scenario::ECHO_US + 1));
        let at = self.now + d;
        let rec = self.record_msg(from as u32, to as u32, at, kind, text.clone(), false);
        if let Some(d2) = echo {
            self.stats.msgs_duplicated += 1;
            let at2 = self.now + d2;
            let rec2 = self.record_msg(from as u32, to as u32, at2, kind, text.clone(), true);
            self.push(
                at2,
                Ev::Msg {
                    env: env.clone(),
                    rec: rec2,
                    dup: true,
                },
            );
        }
        if let Some(d2) = dup {
            self.stats.msgs_duplicated += 1;
            let at2 = self.now + d2;
            let rec2 = self.record_msg(from as u32, to as u32, at2, kind, text, true);
            self.push(
                at2,
                Ev::Msg {
                    env: env.clone(),
                    rec: rec2,
                    dup: true,
                },
            );
        }
        self.push(
            at,
            Ev::Msg {
                env,
                rec,
                dup: false,
            },
        );
    }

    fn send_reply(&mut self, r: ClientReply) {
        let c = (r.client % client::SESSION_STRIDE) as usize;
        let idx = c * self.n + r.from as usize;
        let rng = &mut self.n2c_rng[idx];
        let lost = rng.chance_ppm(self.net.drop_ppm);
        let d = Self::delay(rng, &self.net);
        let text = if self.rec.is_some() {
            "reply".to_string()
        } else {
            String::new()
        };
        let at = self.now + d;
        let rec = self.record_msg(
            r.from as u32,
            CLIENT_BASE + c as u32,
            at,
            "reply",
            text,
            false,
        );
        if lost {
            self.set_fate(rec, Fate::Dropped);
            return;
        }
        self.push(at, Ev::ToClient { reply: r, rec });
    }

    fn send_request(&mut self, c: usize, node: NodeId, req: ClientRequest) {
        self.stats.client_requests += 1;
        let idx = c * self.n + node as usize;
        let rng = &mut self.c2n_rng[idx];
        let lost = rng.chance_ppm(self.net.drop_ppm);
        let d = Self::delay(rng, &self.net);
        let dup = rng
            .chance_ppm(self.net.dup_ppm)
            .then(|| rng.range(self.net.min_delay, self.net.max_delay * 4 + 1));
        let text = if self.rec.is_some() {
            describe_op(&req.op)
        } else {
            String::new()
        };
        let at = self.now + d;
        let rec = self.record_msg(
            CLIENT_BASE + c as u32,
            node as u32,
            at,
            "request",
            text.clone(),
            false,
        );
        if lost {
            self.set_fate(rec, Fate::Dropped);
            return;
        }
        if let Some(d2) = dup {
            let rec2 = self.record_msg(
                CLIENT_BASE + c as u32,
                node as u32,
                self.now + d2,
                "request",
                text,
                true,
            );
            self.push(
                self.now + d2,
                Ev::ToNode {
                    node,
                    req: req.clone(),
                    rec: rec2,
                },
            );
        }
        self.push(at, Ev::ToNode { node, req, rec });
    }

    // ----- clients --------------------------------------------------------------------------

    fn client_tick(&mut self, c: usize, step: &mut Option<Step>) -> Option<u32> {
        let now = self.now;
        if let Some(p) = self.clients[c].cur.clone() {
            if now >= p.deadline {
                // Give up: the op stays in the history with an unknown outcome.
                self.clients[c].cur = None;
                if let Some(s) = step {
                    s.kind = "give_up";
                    s.text = format!("c{c} gives up on {}", describe_op(&p.op));
                }
                let think = self.clients[c].rng.below(client::THINK_US);
                self.schedule_client(c, now + think);
                return Some(p.hist as u32);
            }
            if now >= p.attempt_deadline {
                self.attempt(c);
            }
            return None;
        }
        if self.ops_issued >= self.sc.max_ops {
            return None;
        }
        self.ops_issued += 1;
        let keys = self.sc.keys;
        let op = match self.sc.workload {
            Workload::Register => self.clients[c].next_op(keys),
            Workload::ListAppend => self.clients[c].next_txn(keys),
        };
        let seq = self.clients[c].seq;
        let hist = if let Op::Txn { mops, .. } = &op {
            let hist = self.history.txns.len();
            self.history.txns.push(HTxn {
                id: hist as u32,
                client: c as u32,
                mops: mops.clone(),
                results: None,
                call: now,
                ret: None,
                failed: false,
            });
            hist
        } else {
            let (kind, value) = match &op {
                Op::Get { .. } => (OpKind::Get, None),
                Op::Put { value, .. } => (OpKind::Put, Some(value.clone())),
                Op::Append { value, .. } => (OpKind::Append, Some(value.clone())),
                Op::Txn { .. } => unreachable!(),
            };
            let hist = self.history.ops.len();
            self.history.ops.push(HOp {
                id: hist as u32,
                client: c as u32,
                key: op.key().to_string(),
                kind,
                value,
                output: None,
                call: now,
                ret: None,
            });
            hist
        };
        if let Some(s) = step {
            s.kind = "invoke";
            s.text = format!("c{c} invokes {}", describe_op(&op));
        }
        // Every new op starts at the client's home node, like a Jepsen worker bound to one
        // server; retries then follow redirects and timeouts.
        self.clients[c].guess = (c % self.n) as NodeId;
        self.clients[c].cur = Some(Pending {
            hist,
            seq,
            op,
            deadline: now + client::DEADLINE_US,
            attempt_deadline: now,
        });
        self.attempt(c);
        Some(hist as u32)
    }

    fn attempt(&mut self, c: usize) {
        let now = self.now;
        let n = self.n as u8;
        let cl = &mut self.clients[c];
        let Some(p) = cl.cur.as_mut() else {
            return;
        };
        // With follower reads, a read goes to any server; everything else follows the guess.
        let spread = self.sc.follower_reads && matches!(p.op, Op::Get { .. });
        let target = if spread {
            cl.rng.below(n as u64) as NodeId
        } else {
            let t = cl.guess;
            // Next time, try somewhere else unless a reply tells us better.
            cl.guess = (cl.guess + 1) % n;
            t
        };
        p.attempt_deadline = now + client::ATTEMPT_US;
        let wake = p.attempt_deadline.min(p.deadline);
        let req = ClientRequest {
            client: c as u32 + cl.session * client::SESSION_STRIDE,
            seq: p.seq,
            op: p.op.clone(),
        };
        self.send_request(c, target, req);
        self.schedule_client(c, wake);
    }

    fn on_reply(&mut self, r: ClientReply) -> Option<u32> {
        let c = (r.client % client::SESSION_STRIDE) as usize;
        let now = self.now;
        let p = self.clients[c].cur.clone()?;
        if p.seq != r.seq || r.client != self.clients[c].wire_id() {
            return None;
        }
        match r.reply {
            Reply::Ok(Response::Expired) => {
                // An earlier copy may or may not have been applied: the op stays unknown, and
                // the client opens a new session for the next one.
                self.clients[c].cur = None;
                self.clients[c].session += 1;
                let think = self.clients[c].rng.below(client::THINK_US);
                self.schedule_client(c, now + think);
                Some(p.hist as u32)
            }
            Reply::Ok(resp) => {
                if let Op::Txn { .. } = p.op {
                    let t = &mut self.history.txns[p.hist];
                    t.ret = Some(now);
                    if let Response::Txn(r) = resp {
                        t.results = Some(r);
                    }
                } else {
                    let h = &mut self.history.ops[p.hist];
                    h.ret = Some(now);
                    if let Response::Value(v) = resp {
                        h.output = Some(v);
                    }
                }
                self.clients[c].cur = None;
                // A follower that answered a read is no guide to the leader.
                if !(self.sc.follower_reads && matches!(p.op, Op::Get { .. })) {
                    self.clients[c].guess = r.from;
                }
                let think = self.clients[c].rng.below(client::THINK_US);
                self.schedule_client(c, now + think);
                Some(p.hist as u32)
            }
            Reply::NotLeader(hint) => {
                if let Some(h) = hint {
                    self.clients[c].guess = h;
                }
                if let Some(p) = self.clients[c].cur.as_mut() {
                    p.attempt_deadline = now + client::REDIRECT_BACKOFF_US;
                }
                self.schedule_client(c, now + client::REDIRECT_BACKOFF_US);
                None
            }
        }
    }

    // ----- faults ---------------------------------------------------------------------------

    fn current_leader(&self) -> Option<usize> {
        (0..self.n)
            .filter_map(|i| self.nodes[i].as_ref().map(|n| (i, n)))
            .filter(|(_, n)| n.role() == Role::Leader)
            .max_by_key(|(i, n)| (n.term(), std::cmp::Reverse(*i)))
            .map(|(i, _)| i)
    }

    /// The current leader and the voter a `TransferLeader { pick }` hands over to.
    fn transfer_target(&self, pick: u8) -> Option<(usize, NodeId)> {
        let l = self.current_leader()?;
        let others: Vec<NodeId> = self.nodes[l]
            .as_ref()?
            .members()
            .iter()
            .copied()
            .filter(|&m| m != l as NodeId)
            .collect();
        (!others.is_empty()).then(|| (l, others[pick as usize % others.len()]))
    }

    fn apply_fault(&mut self, f: Fault) {
        match f {
            Fault::IsolateLeader => {
                if let Some(l) = self.current_leader() {
                    self.apply_fault(Fault::Isolate { node: l as NodeId });
                }
            }
            Fault::RemoveLeader => {
                if let Some(l) = self.current_leader() {
                    let me = l as NodeId;
                    let members = self.nodes[l]
                        .as_ref()
                        .map_or(vec![], |n| n.members().to_vec());
                    let mut rest: Vec<NodeId> =
                        members.iter().copied().filter(|&m| m != me).collect();
                    let change = if self.sc.joint {
                        // A spare takes its place, so the cluster keeps its size and the
                        // settle's minority down stays a minority.
                        if let Some(s) = (0..self.n as NodeId).find(|s| !members.contains(s)) {
                            rest.push(s);
                        }
                        Some(ConfigChange::Replace(ConfigChange::mask(&rest)))
                    } else {
                        (members.len() > 3).then_some(ConfigChange::Remove(me))
                    };
                    if let Some(change) = change {
                        self.push(self.now, Ev::Admin { change, tries: 0 });
                    }
                }
            }
            Fault::TransferLeader { pick } => {
                if let Some((l, target)) = self.transfer_target(pick) {
                    self.handed_over = Some(l as NodeId);
                    let local = self.clocks[l].local(self.now);
                    self.with_node(l, |n, _| {
                        let _ = n.transfer_leadership(local, target);
                    });
                }
            }
            Fault::CrashLeader { disk } => {
                if let Some(l) = self.current_leader() {
                    self.apply_fault(Fault::Crash {
                        node: l as NodeId,
                        disk,
                    });
                }
            }
            Fault::RestartAll => {
                for i in 0..self.n {
                    self.apply_fault(Fault::Restart { node: i as NodeId });
                }
            }
            Fault::Settle { down } => {
                self.apply_fault(Fault::Heal);
                let net = self.sc.net.clone();
                self.net.drop_ppm = net.drop_ppm;
                self.net.dup_ppm = net.dup_ppm;
                self.net.min_delay = net.min_delay_us;
                self.net.max_delay = net.max_delay_us.max(net.min_delay_us);
                self.net.stall.iter_mut().for_each(|s| *s = (0, 0));
                for i in 0..self.n {
                    let node = i as NodeId;
                    self.apply_fault(Fault::Drift { node, ppm: 0 });
                    if down.contains(&node) {
                        self.apply_fault(Fault::Crash {
                            node,
                            disk: crate::raft::storage::DiskMode::Clean,
                        });
                    } else {
                        self.apply_fault(Fault::Restart { node });
                    }
                }
                // After the restarts: before them, every server that stays may still be down, and
                // then nobody knows a configuration to count.
                self.settle_short = self.short_of_state(&down);
                self.settled_at = Some(self.now);
                self.leaders_at_settle = self.inv.leaders_elected();
            }
            Fault::Bridge { node, groups } => {
                self.apply_fault(Fault::Partition { groups });
                if (node as usize) < self.n {
                    self.net.bridge = Some(node as usize);
                }
            }
            Fault::PartitionOnLead { node, groups } => {
                if let Some(Some(n)) = self.nodes.get(node as usize) {
                    self.on_lead = Some((node, n.term(), groups));
                }
            }
            Fault::Partition { groups } => {
                self.on_lead = None;
                self.net.bridge = None;
                self.net.group.iter_mut().for_each(|g| *g = 0);
                for (gi, g) in groups.iter().enumerate() {
                    for &n in g {
                        if (n as usize) < self.n {
                            self.net.group[n as usize] = gi as u16 + 1;
                        }
                    }
                }
            }
            Fault::IsolateHandedOver => {
                if let Some(node) = self.handed_over {
                    self.apply_fault(Fault::Isolate { node });
                }
            }
            Fault::Isolate { node } => {
                if (node as usize) < self.n {
                    self.net.group[node as usize] = 1000 + node as u16;
                }
            }
            Fault::Heal => {
                self.on_lead = None;
                self.net.bridge = None;
                self.net.group.iter_mut().for_each(|g| *g = 0);
                self.net.deaf.iter_mut().for_each(|d| *d = false);
                self.net.mute.iter_mut().for_each(|m| *m = false);
            }
            Fault::Deafen { node } => {
                if (node as usize) < self.n {
                    self.net.deaf[node as usize] = true;
                }
                // After the settle a deaf server counts as down: with it, the servers that are
                // up, can hear and hold their state may be short of a majority (a VR replica
                // still recovering needs the primary to hear it).
                if self.settled_at.is_some() && self.settle_short.is_none() {
                    let down: Vec<NodeId> = (0..self.n)
                        .filter(|&i| self.nodes[i].is_none() || self.net.deaf[i])
                        .map(|i| i as NodeId)
                        .collect();
                    self.settle_short = self
                        .short_of_state(&down)
                        .map(|s| format!("{s} (a server that cannot hear counts as down)"));
                }
            }
            Fault::Mute { node } => {
                if (node as usize) < self.n {
                    self.net.mute[node as usize] = true;
                }
            }
            Fault::DeafenLeader => {
                if let Some(l) = self.current_leader() {
                    self.apply_fault(Fault::Deafen { node: l as NodeId });
                }
            }
            Fault::MuteLeader => {
                if let Some(l) = self.current_leader() {
                    self.apply_fault(Fault::Mute { node: l as NodeId });
                }
            }
            Fault::Crash { node, disk } => {
                let i = node as usize;
                if i >= self.n {
                    return;
                }
                if let Some(n) = self.nodes[i].take() {
                    let st = n.crash(disk, &mut self.crash_rng);
                    self.down_storage[i] = Some(st);
                    self.wake_epoch[i] += 1;
                    self.wake_at[i] = u64::MAX;
                    self.stats.crashes += 1;
                }
            }
            Fault::Restart { node } => {
                let i = node as usize;
                if i >= self.n || self.nodes[i].is_some() {
                    return;
                }
                if let Some(st) = self.down_storage[i].take() {
                    self.incarnation[i] += 1;
                    let rng = self.root.fork(0x100 + i as u64).fork(self.incarnation[i]);
                    let local = self.clocks[i].local(self.now);
                    let mut booted = R::boot(node, &self.cfg, st, rng, local);
                    if self.wall_steps[i] != 0 {
                        booted.clock_step(self.wall_steps[i]);
                    }
                    self.nodes[i] = Some(booted);
                    self.stats.restarts += 1;
                    self.reschedule(i);
                }
            }
            Fault::Stall {
                node,
                extra_us,
                until_us,
            } => {
                if (node as usize) < self.n {
                    self.net.stall[node as usize] = (extra_us, until_us);
                }
            }
            Fault::Drop { ppm } => self.net.drop_ppm = ppm,
            Fault::Duplicate { ppm } => self.net.dup_ppm = ppm,
            Fault::Delay { min_us, max_us } => {
                self.net.min_delay = min_us;
                self.net.max_delay = max_us.max(min_us);
            }
            Fault::ClockStep { node, us } => {
                let i = node as usize;
                if i < self.n {
                    self.wall_steps[i] += us;
                    if let Some(n) = self.nodes[i].as_mut() {
                        n.clock_step(us);
                    }
                }
            }
            Fault::ClockStepLeader { us } => {
                if let Some(l) = self.current_leader() {
                    self.apply_fault(Fault::ClockStep {
                        node: l as NodeId,
                        us,
                    });
                }
            }
            Fault::Drift { node, ppm } => {
                let i = node as usize;
                if i < self.n {
                    self.clocks[i].set_drift(self.now, ppm);
                    self.wake_at[i] = u64::MAX - 1;
                    self.reschedule(i);
                }
            }
            Fault::AddServer { node } => {
                if (node as usize) < self.n {
                    self.push(
                        self.now,
                        Ev::Admin {
                            change: ConfigChange::Add(node),
                            tries: 0,
                        },
                    );
                }
            }
            Fault::Reconfigure { members } => {
                if members.iter().all(|&m| (m as usize) < self.n) {
                    self.push(
                        self.now,
                        Ev::Admin {
                            change: ConfigChange::Replace(ConfigChange::mask(&members)),
                            tries: 0,
                        },
                    );
                }
            }
            Fault::RemoveServer { node } => {
                if (node as usize) < self.n {
                    self.push(
                        self.now,
                        Ev::Admin {
                            change: ConfigChange::Remove(node),
                            tries: 0,
                        },
                    );
                }
            }
        }
    }

    fn admin(&mut self, change: ConfigChange, tries: u32, step: &mut Option<Step>) {
        // A membership change is a fault: a retry that falls after the settle is dropped.
        if tries > 0 && self.settled_at.is_some() {
            return;
        }
        let leader = self.current_leader();
        let mut result: Result<u64, &'static str> = Err("no leader");
        if let Some(i) = leader {
            let local = self.clocks[i].local(self.now);
            let mut r = Err("no leader");
            self.with_node(i, |n, _| r = n.propose_config(local, change));
            result = r;
        }
        let what = match change {
            ConfigChange::Add(n) => format!("add n{n}"),
            ConfigChange::Remove(n) => format!("remove n{n}"),
            ConfigChange::Replace(m) => format!(
                "reconfigure to {{{}}}",
                ConfigChange::members(m)
                    .iter()
                    .map(|n| format!("n{n}"))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        };
        match result {
            Ok(idx) => {
                self.stats.config_changes += 1;
                if let Some(s) = step {
                    s.kind = "config";
                    s.text = format!("n{} proposes {what} at index {idx}", leader.unwrap_or(0));
                }
            }
            Err(e)
                if e == "already a member"
                    || e == "membership changes are not supported"
                    || e == "not a member"
                    || e == "cannot remove the last member"
                    || e == "not a change"
                    || e == "replacing several servers needs joint consensus" => {}
            Err(_) => {
                if tries < 60 {
                    self.push(
                        self.now + 100_000,
                        Ev::Admin {
                            change,
                            tries: tries + 1,
                        },
                    );
                }
            }
        }
    }

    fn view(&self, i: usize) -> NodeView {
        match &self.nodes[i] {
            None => {
                let mut v = [0i64; 10];
                if let Some(st) = &self.down_storage[i] {
                    let (term, last, snap, _) = R::disk_summary(st);
                    v[2] = term as i64;
                    v[4] = last as i64;
                    v[5] = snap as i64;
                }
                v[7] = -1;
                v[8] = -1;
                v
            }
            Some(n) => {
                // Voters in the low bits; a leader's learner, if any, at bit 16 + its id; bit 32
                // when the current snapshot came from a leader.
                let bits = n.members().iter().fold(0i64, |b, &m| b | (1 << m))
                    | n.learner().map_or(0, |l| 1 << (16 + l))
                    | if n.snap_installed() { 1 << 32 } else { 0 };
                [
                    1,
                    match n.role() {
                        Role::Follower => 0,
                        Role::Candidate => 1,
                        Role::Leader => 2,
                    },
                    n.term() as i64,
                    n.commit() as i64,
                    n.last_index() as i64,
                    n.snap_index() as i64,
                    n.applied() as i64,
                    n.voted_for().map_or(-1, |v| v as i64),
                    n.leader().map_or(-1, |v| v as i64),
                    bits,
                ]
            }
        }
    }
}

fn show(v: &Option<String>) -> String {
    match v {
        None => "(none)".into(),
        Some(s) => format!("\"{s}\""),
    }
}

fn show_lists(r: &[Vec<u32>]) -> String {
    let parts: Vec<String> = r
        .iter()
        .map(|l| {
            let v: Vec<String> = l.iter().map(u32::to_string).collect();
            format!("[{}]", v.join(" "))
        })
        .collect();
    parts.join(", ")
}

pub fn describe_op(op: &Op) -> String {
    match op {
        Op::Get { key } => format!("get {key}"),
        Op::Put { key, value } => format!("put {key}={value}"),
        Op::Append { key, value } => format!("append {key}+={value}"),
        Op::Txn { mops, .. } => {
            let parts: Vec<String> = mops
                .iter()
                .map(|m| match m {
                    Mop::Read { key } => format!("r {key}"),
                    Mop::Append { key, value } => format!("a {key} {value}"),
                    Mop::Fixed { key, list } => {
                        format!("r {key} = {}", show_lists(std::slice::from_ref(list)))
                    }
                })
                .collect();
            format!("txn [{}]", parts.join(", "))
        }
    }
}

/// Run with recording on, under the protocol the scenario names: the report and the recording.
pub fn run_recorded(sc: &Scenario, lin_budget: u64) -> (RunReport, Recording) {
    fn go<R: Replica>(sc: &Scenario, lin_budget: u64) -> (RunReport, Recording) {
        let mut w = Sim::<R>::new(sc);
        w.record();
        w.run_to_end();
        let r = w.finish(lin_budget);
        (r, w.rec.take().unwrap_or_default())
    }
    match sc.protocol {
        Protocol::Raft => go::<Node>(sc, lin_budget),
        Protocol::Vr => go::<crate::vr::VrReplica>(sc, lin_budget),
        Protocol::Paxos => go::<crate::paxos::PaxosReplica>(sc, lin_budget),
    }
}

/// Run a scenario to completion, under the protocol it names.
pub fn run(sc: &Scenario) -> RunReport {
    match sc.protocol {
        Protocol::Raft => World::new(sc).run(),
        Protocol::Vr => Sim::<crate::vr::VrReplica>::new(sc).run(),
        Protocol::Paxos => Sim::<crate::paxos::PaxosReplica>::new(sc).run(),
    }
}

#[cfg(test)]
mod tests;
