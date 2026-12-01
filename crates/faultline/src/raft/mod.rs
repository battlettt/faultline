//! Raft, as a pure state machine. A [`Node`] never touches a clock, a socket or a disk: the
//! caller passes the local time into every handler and drains [`Node::take_outbox`] afterwards.
//!
//! Correctness-relevant choices (each one is a planted bug's mirror image):
//! - term and vote are synced before a vote is granted (`vote_not_persisted`),
//! - followers sync appended entries before acknowledging them (`ack_before_fsync`),
//! - a leader only commits by counting entries of its own term (`commit_prior_term`),
//! - reads go through ReadIndex or a drift-adjusted lease (`stale_leader_read`, `lease_from_ack`),
//! - snapshots at or below the commit index are ignored (`stale_snapshot`),
//! - the state machine dedups retried commands (`no_dedup`),
//! - one membership change at a time, after a commit in the leader's term (`eager_config`).

pub mod log;
pub mod message;
pub mod storage;

use crate::bugs::Bug;
use crate::config::{RaftConfig, ReadMode};
use crate::kv::{Command, Kv, Mop, Op, Response};
use crate::rng::Rng;
use crate::{Index, NodeId, Term};
use log::{Entry, EntryData, Log, Snapshot};
use message::{ClientReply, ClientRequest, Envelope, Msg, Reply};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use storage::Storage;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl Role {
    pub fn name(self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

#[derive(Clone, Debug)]
pub enum Output<M = Msg> {
    Send(Envelope<M>),
    Reply(ClientReply),
    /// The node applied the entry at `index` to its state machine.
    Applied {
        index: Index,
        term: Term,
        digest: u64,
    },
    /// The node took or installed a snapshot of its state machine as of `index`; `state` is a
    /// digest of that state. Every snapshot at one index must hold the same state.
    Snapshot {
        index: Index,
        state: u64,
    },
}

/// The voters (old and new together while joint) and the joint (old, new) pair, if any.
type Membership = (Vec<NodeId>, Option<(Vec<NodeId>, Vec<NodeId>)>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigChange {
    Add(NodeId),
    Remove(NodeId),
    /// Any new voter set, as a bitmask of node ids. Needs joint consensus (`RaftConfig::joint`).
    Replace(u64),
}

impl ConfigChange {
    pub fn members(mask: u64) -> Vec<NodeId> {
        (0..64)
            .filter(|i| mask >> i & 1 == 1)
            .map(|i| i as NodeId)
            .collect()
    }

    pub fn mask(ids: &[NodeId]) -> u64 {
        ids.iter().fold(0, |m, &i| m | 1 << i)
    }
}

#[derive(Clone, Debug)]
struct Progress {
    next: Index,
    matched: Index,
    acked_round: u64,
    last_ack: u64,
    /// Snapshots in parts: the snapshot index being streamed, and the next part to send.
    snap_at: Index,
    snap_part: u8,
}

#[derive(Clone, Debug)]
struct PendingRead {
    client: u32,
    seq: u64,
    key: String,
    /// `None` until the leader has committed an entry of its own term.
    read_index: Option<Index>,
    round: u64,
    /// A follower read: send the confirmed index to this follower instead of answering.
    forward: Option<NodeId>,
}

/// A server the leader is catching up before it proposes adding it.
#[derive(Clone, Copy, Debug)]
struct CatchUp {
    node: NodeId,
    /// The leader's last index when this round began; the round ends when the learner has it.
    target: Index,
    since: u64,
}

/// A read a follower holds while it waits for the leader's read index, then for its own apply.
#[derive(Clone, Debug)]
struct FollowerRead {
    client: u32,
    seq: u64,
    key: String,
    index: Option<Index>,
}

#[derive(Clone)]
pub struct Node {
    pub id: NodeId,
    cfg: RaftConfig,
    rng: Rng,
    pub st: Storage,
    pub role: Role,
    pub leader: Option<NodeId>,
    pub commit: Index,
    pub applied: Index,
    pub kv: Kv,
    /// The voters: during joint consensus, old and new together.
    pub config: Vec<NodeId>,
    /// During joint consensus: (old, new). Majorities are then needed in both.
    pub joint: Option<(Vec<NodeId>, Vec<NodeId>)>,
    config_index: Index,
    now: u64,
    election_deadline: u64,
    heartbeat_deadline: u64,
    check_quorum_deadline: u64,
    last_leader_contact: Option<u64>,
    votes: Vec<NodeId>,
    /// PreVote: the nodes that would vote for this one at term + 1, while a round is open.
    pre_votes: Option<Vec<NodeId>>,
    progress: BTreeMap<NodeId, Progress>,
    term_start: Index,
    round: u64,
    round_sent: VecDeque<(u64, u64)>,
    lease_until: u64,
    pending_reads: Vec<PendingRead>,
    pending_writes: BTreeMap<Index, (Term, u32, u64)>,
    /// Later parts of split transactions, waiting for the next request or heartbeat (only the
    /// `TxnSplitApply` bug uses this).
    split_queue: Vec<(Command, bool)>,
    need_sync: bool,
    need_round: bool,
    outbox: Vec<Output>,
    /// Reads answered from the lease without a heartbeat round.
    pub lease_reads: u64,
    /// Leader: the voter it is handing leadership to, once that voter's log matches.
    transfer: Option<NodeId>,
    /// Leader: when an unfinished transfer is given up (not used in timeless mode).
    transfer_deadline: u64,
    /// Candidate: this election was started by `TimeoutNow`.
    transfer_campaign: bool,
    /// Leader only: a server being added, catching up as a learner before the change is
    /// proposed (`RaftConfig::learners`).
    catch_up: Option<CatchUp>,
    /// Leader: it sent `TimeoutNow` in this term. Transfer votes skip leader stickiness, which
    /// is what a lease rests on, so it serves no more lease reads until it leads a new term.
    lease_given_up: bool,
    /// Follower: reads waiting on a read index from the leader, or on applying up to it.
    follower_reads: Vec<FollowerRead>,
    /// Follower: the pieces of a snapshot arriving in parts (volatile).
    incoming: Option<Incoming>,
    /// The current snapshot came from a leader, not from this node's own log (volatile; for the
    /// lab's story only).
    snap_installed: bool,
    /// How far this server's wall clock has been stepped from its monotonic clock (an NTP
    /// correction, say). Only the planted bug `lease_wall_clock` reads it.
    wall_skew: i64,
}

/// `SnapResp::got` asking the leader to send a snapshot from its first part again.
const RESTART: u8 = u8::MAX;

/// A snapshot arriving in parts: which one (index, term), and the parts so far.
#[derive(Clone, Debug)]
struct Incoming {
    id: (Index, Term),
    parts: Vec<Option<Kv>>,
}

impl Node {
    /// Start (or restart) a node from whatever its storage holds.
    pub fn new(id: NodeId, cfg: &RaftConfig, mut st: Storage, rng: Rng, now: u64) -> Node {
        st.drop_vote = cfg.bugs.has(Bug::VoteNotPersisted);
        let snap = st.cur.snapshot.clone();
        let mut n = Node {
            id,
            cfg: cfg.clone(),
            rng,
            st,
            role: Role::Follower,
            leader: None,
            commit: snap.index,
            applied: snap.index,
            kv: snap.kv.clone(),
            config: Vec::new(),
            joint: None,
            config_index: 0,
            now,
            election_deadline: 0,
            heartbeat_deadline: u64::MAX,
            check_quorum_deadline: u64::MAX,
            // A restarted node behaves as if it just heard from a leader, so it cannot grant a
            // vote inside a lease it may have acknowledged before crashing.
            last_leader_contact: Some(now),
            votes: Vec::new(),
            pre_votes: None,
            progress: BTreeMap::new(),
            term_start: u64::MAX,
            round: 0,
            round_sent: VecDeque::new(),
            lease_until: 0,
            pending_reads: Vec::new(),
            pending_writes: BTreeMap::new(),
            split_queue: Vec::new(),
            need_sync: false,
            need_round: false,
            outbox: Vec::new(),
            lease_reads: 0,
            transfer: None,
            transfer_deadline: 0,
            transfer_campaign: false,
            catch_up: None,
            lease_given_up: false,
            follower_reads: Vec::new(),
            wall_skew: 0,
            incoming: None,
            snap_installed: false,
        };
        n.read_back_log();
        n.refresh_config();
        n.reset_election();
        n
    }

    /// On restart, check every log entry's checksum. A damaged entry and everything after it
    /// are dropped. The node may have acknowledged those entries and helped commit them, so
    /// until its log holds an entry from a later term (which a leader elected without it sends,
    /// and which follows every entry committed before), it neither votes nor campaigns: a
    /// majority of the others must decide (protocol-aware recovery, Alagappan et al., FAST
    /// 2018). The planted bug `corrupt_truncates` skips the abstention.
    fn read_back_log(&mut self) {
        let Some(i) = self.st.cur.damaged.take() else {
            return;
        };
        if i > self.st.cur.log.snap_index && i <= self.st.cur.log.last_index() {
            self.st.cur.log.truncate_from(i);
            if !self.bug(Bug::CorruptTruncates) {
                let t = self.st.cur.term;
                self.st.cur.repair_term = Some(self.st.cur.repair_term.map_or(t, |r| r.max(t)));
            }
        }
        self.st.sync();
    }

    /// Repairing a damaged log: no votes and no campaigns until it holds an entry from a term
    /// above the one it was in when it found the damage.
    fn repairing(&self) -> bool {
        self.st
            .cur
            .repair_term
            .is_some_and(|t| self.st.cur.log.last_term() <= t)
    }

    // ----- public surface -------------------------------------------------------------------

    pub fn term(&self) -> Term {
        self.st.cur.term
    }

    pub fn log(&self) -> &Log {
        &self.st.cur.log
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.st.cur.voted_for
    }

    pub fn take_outbox(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.outbox)
    }

    /// The next local time at which [`Node::tick`] has work to do.
    pub fn next_deadline(&self) -> u64 {
        match self.role {
            Role::Leader => self.heartbeat_deadline.min(self.check_quorum_deadline),
            Role::Candidate => self.election_deadline.min(self.heartbeat_deadline),
            Role::Follower => self.election_deadline,
        }
    }

    /// A member campaigns; so does a server that its latest configuration removes, until that
    /// configuration is committed (Raft dissertation, section 4.2.2): it may hold the only log
    /// that has the new configuration, and the others cannot elect a leader without it. Its own
    /// vote does not count, since it is not a member. It always runs a PreVote round first
    /// (`start_election`): a removed server that missed the commit of its C(new) would otherwise
    /// raise everyone's term forever and stall elections (the disruptive server of section
    /// 4.2.3).
    fn may_campaign(&self) -> bool {
        if self.repairing() {
            return false;
        }
        self.config.contains(&self.id)
            || (self.config_index > self.commit && !self.bug(Bug::RemovedNeverCampaigns))
    }

    /// PreVote first when configured, and always for a server outside its own configuration.
    fn start_election(&mut self) {
        if self.cfg.prevote || !self.config.contains(&self.id) {
            self.start_prevote();
        } else {
            self.campaign();
        }
    }

    pub fn tick(&mut self, now: u64) {
        self.begin(now);
        if self.cfg.timeless {
            if self.role == Role::Leader {
                self.need_round = true;
            } else if self.may_campaign() {
                self.start_election();
            }
            self.end();
            return;
        }
        match self.role {
            Role::Leader => {
                if self.transfer.is_some() && now >= self.transfer_deadline {
                    self.transfer = None;
                }
                if now >= self.check_quorum_deadline {
                    self.check_quorum();
                }
                if self.role == Role::Leader && now >= self.heartbeat_deadline {
                    self.heartbeat_deadline = now + self.cfg.heartbeat_us;
                    self.need_round = true;
                    self.flush_split();
                }
            }
            _ => {
                if self.role == Role::Candidate
                    && now >= self.heartbeat_deadline
                    && now < self.election_deadline
                {
                    // RPCs are retried (Raft paper, section 5.1): ask the silent voters again.
                    self.heartbeat_deadline = now + self.cfg.heartbeat_us;
                    self.request_votes(true);
                }
                if now >= self.election_deadline {
                    if self.may_campaign() {
                        self.start_election();
                    } else {
                        self.reset_election();
                    }
                }
            }
        }
        self.end();
    }

    pub fn handle_message(&mut self, now: u64, env: Envelope) {
        self.begin(now);
        let from = env.from;
        match env.msg {
            Msg::Vote {
                term,
                last_index,
                last_term,
                transfer,
            } => self.on_vote(from, term, last_index, last_term, transfer),
            Msg::TimeoutNow { term } => self.on_timeout_now(from, term),
            Msg::ReadIndex { term, client, seq } => self.on_read_index(from, term, client, seq),
            Msg::ReadIndexResp {
                term,
                client,
                seq,
                index,
            } => self.on_read_index_resp(term, client, seq, index),
            Msg::VoteResp { term, granted } => self.on_vote_resp(from, term, granted),
            Msg::PreVote {
                term,
                last_index,
                last_term,
            } => self.on_pre_vote(from, term, last_index, last_term),
            Msg::PreVoteResp { term, granted } => self.on_pre_vote_resp(from, term, granted),
            Msg::Append {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                round,
            } => self.on_append(from, term, prev_index, prev_term, entries, commit, round),
            Msg::AppendResp {
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
                round,
            } => self.on_append_resp(
                from,
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
                round,
            ),
            Msg::Snap {
                term,
                snap,
                round,
                part,
                parts,
            } => self.on_snapshot_part(from, term, snap, round, part, parts),
            Msg::SnapResp {
                term,
                index,
                got,
                round,
            } => self.on_snapshot_resp(from, term, index, got, round),
        }
        self.end();
    }

    /// Ask this node (if leader) to hand leadership to voter `target` (Raft dissertation,
    /// section 3.10). The leader keeps serving; once `target`'s log matches its own it sends
    /// `TimeoutNow`, and `target` campaigns at once. Given up after an election timeout.
    pub fn transfer_leadership(&mut self, now: u64, target: NodeId) -> Result<(), &'static str> {
        self.begin(now);
        let r = if self.role != Role::Leader {
            Err("not the leader")
        } else if target == self.id || !self.config.contains(&target) {
            Err("not another voter")
        } else {
            self.transfer = Some(target);
            self.transfer_deadline = now + self.cfg.election_max_us;
            if !self.maybe_timeout_now() {
                self.send_append(target);
            }
            Ok(())
        };
        self.end();
        r
    }

    /// Send `TimeoutNow` to the transfer target if its log matches; true if sent.
    fn maybe_timeout_now(&mut self) -> bool {
        let Some(t) = self.transfer else {
            return false;
        };
        let last = self.st.cur.log.last_index();
        if self.role != Role::Leader || self.progress.get(&t).is_none_or(|p| p.matched < last) {
            return false;
        }
        self.transfer = None;
        if !self.bug(Bug::TransferKeepsLease) {
            self.lease_given_up = true;
            self.lease_until = 0;
        }
        let term = self.st.cur.term;
        self.send(t, Msg::TimeoutNow { term });
        true
    }

    fn on_timeout_now(&mut self, from: NodeId, term: Term) {
        if term < self.st.cur.term || self.role == Role::Leader {
            return;
        }
        if term > self.st.cur.term {
            self.become_follower(term, Some(from));
        }
        if !self.config.contains(&self.id) || self.repairing() {
            return;
        }
        // No PreVote: the leader asked for this election.
        self.campaign_as(true);
    }

    pub fn handle_client(&mut self, now: u64, req: ClientRequest) {
        self.begin(now);
        self.on_client(req);
        self.end();
    }

    /// Ask this node (if leader) to start a single-server membership change.
    pub fn propose_config(
        &mut self,
        now: u64,
        change: ConfigChange,
    ) -> Result<Index, &'static str> {
        self.begin(now);
        let r = self.on_propose_config(change, false);
        self.end();
        r
    }

    // ----- handler framing ------------------------------------------------------------------

    fn begin(&mut self, now: u64) {
        self.now = now;
        self.need_sync = false;
        self.need_round = false;
    }

    fn end(&mut self) {
        if self.role == Role::Leader {
            self.check_reads();
            if self.need_round {
                self.broadcast(true);
            }
        } else {
            self.check_follower_reads();
        }
        // The repair ends with the first entry from a later term; that entry is synced with it.
        if let Some(t) = self.st.cur.repair_term {
            if self.st.cur.log.last_term() > t {
                self.st.cur.repair_term = None;
                self.need_sync = true;
            }
        }
        if self.need_sync {
            self.st.sync();
        }
    }

    fn bug(&self, b: Bug) -> bool {
        self.cfg.bugs.has(b)
    }

    fn send(&mut self, to: NodeId, msg: Msg) {
        self.outbox.push(Output::Send(Envelope {
            from: self.id,
            to,
            msg,
        }));
    }

    fn reply(&mut self, client: u32, seq: u64, reply: Reply) {
        self.outbox.push(Output::Reply(ClientReply {
            client,
            seq,
            from: self.id,
            reply,
        }));
    }

    fn reset_election(&mut self) {
        let t = self
            .rng
            .range(self.cfg.election_min_us, self.cfg.election_max_us);
        let t = if self.bug(Bug::FixedElectionTimeout) {
            self.cfg.election_max_us
        } else {
            t
        };
        self.election_deadline = self.now + t;
    }

    /// The highest value that a majority holds, given each voter's value: the k-th largest over
    /// the voters, with k a majority. During joint consensus, the lower of the two majorities'
    /// values, so a commit or a win needs both. A yes/no count is the same with values 1 and 0.
    fn quorum_value(&self, value: impl Fn(NodeId) -> u64) -> u64 {
        let q = |set: &[NodeId]| -> u64 {
            // Called on every ack and vote: keep small voter sets off the heap.
            let mut buf = [0u64; 16];
            let mut heap;
            let v: &mut [u64] = if set.len() <= buf.len() {
                &mut buf[..set.len()]
            } else {
                heap = vec![0u64; set.len()];
                &mut heap
            };
            for (slot, &n) in v.iter_mut().zip(set) {
                *slot = value(n);
            }
            v.sort_unstable_by(|a, b| b.cmp(a));
            v.get(set.len() / 2).copied().unwrap_or(0)
        };
        match &self.joint {
            Some((_, new)) if self.bug(Bug::JointSingleMajority) => q(new),
            Some((old, new)) => q(old).min(q(new)),
            None => q(&self.config),
        }
    }

    fn has_quorum(&self, yes: impl Fn(NodeId) -> bool) -> bool {
        self.quorum_value(|n| yes(n) as u64) >= 1
    }

    // ----- membership -----------------------------------------------------------------------

    /// The voters (old and new together while joint) and the joint pair, if any.
    fn membership(data: &EntryData) -> Option<Membership> {
        match data {
            EntryData::Config(c) => Some((c.clone(), None)),
            EntryData::Joint(old, new) => {
                let mut all = old.clone();
                all.extend(new.iter().filter(|n| !old.contains(n)));
                all.sort_unstable();
                Some((all, Some((old.clone(), new.clone()))))
            }
            _ => None,
        }
    }

    fn config_at(&self, i: Index) -> Membership {
        let log = &self.st.cur.log;
        let mut k = i.min(log.last_index());
        while k > log.snap_index {
            if let Some(m) = log.entry(k).and_then(|e| Self::membership(&e.data)) {
                return m;
            }
            k -= 1;
        }
        let s = &self.st.cur.snapshot;
        (s.config.clone(), s.joint.clone())
    }

    /// The effective config is the latest one in the log, committed or not.
    fn refresh_config(&mut self) {
        let log = &self.st.cur.log;
        let mut found = None;
        for (k, e) in log.entries.iter().enumerate().rev() {
            if let Some(m) = Self::membership(&e.data) {
                found = Some((m, log.snap_index + 1 + k as Index));
                break;
            }
        }
        let ((config, joint), idx) = found.unwrap_or_else(|| {
            let s = &self.st.cur.snapshot;
            ((s.config.clone(), s.joint.clone()), s.index)
        });
        self.config = config;
        self.joint = joint;
        self.config_index = idx;
        if self.role == Role::Leader {
            let last = self.st.cur.log.last_index();
            let now = self.now;
            let peers: Vec<NodeId> = self
                .config
                .iter()
                .copied()
                .filter(|&n| n != self.id)
                .collect();
            let learner = self.catch_up.map(|c| c.node);
            self.progress
                .retain(|n, _| peers.contains(n) || Some(*n) == learner);
            for p in peers {
                self.progress.entry(p).or_insert(Progress {
                    next: last + 1,
                    matched: 0,
                    acked_round: 0,
                    last_ack: now,
                    snap_at: 0,
                    snap_part: 0,
                });
            }
        }
    }

    /// `promote`: the learner has caught up, so add it now instead of catching it up.
    fn on_propose_config(
        &mut self,
        change: ConfigChange,
        promote: bool,
    ) -> Result<Index, &'static str> {
        if self.role != Role::Leader {
            return Err("not leader");
        }
        if !self.bug(Bug::EagerConfig) {
            if self.commit < self.term_start {
                return Err("leader has not committed in its term yet");
            }
            if self.config_index > self.commit || self.joint.is_some() {
                return Err("another membership change is in flight");
            }
        }
        let mut next = match &self.joint {
            Some((_, new)) => new.clone(),
            None => self.config.clone(),
        };
        match change {
            ConfigChange::Add(n) if self.cfg.learners && !promote && !next.contains(&n) => {
                // Catch the new server up first; the change itself comes from `catch_up_acked`.
                if self.catch_up.is_some_and(|c| c.node == n) {
                    return Err("catching up");
                }
                if self.catch_up.is_some() {
                    return Err("another membership change is in flight");
                }
                let last = self.st.cur.log.last_index();
                self.catch_up = Some(CatchUp {
                    node: n,
                    target: last,
                    since: self.now,
                });
                self.progress.insert(
                    n,
                    Progress {
                        next: last + 1,
                        matched: 0,
                        acked_round: 0,
                        last_ack: self.now,
                        snap_at: 0,
                        snap_part: 0,
                    },
                );
                self.send_append(n);
                return Err("catching up");
            }
            ConfigChange::Add(n) => {
                if next.contains(&n) {
                    return Err("already a member");
                }
                next.push(n);
                next.sort_unstable();
            }
            ConfigChange::Remove(n) => {
                if !next.contains(&n) {
                    return Err("not a member");
                }
                if next.len() == 1 {
                    return Err("cannot remove the last member");
                }
                next.retain(|&m| m != n);
            }
            ConfigChange::Replace(mask) => {
                if !self.cfg.joint {
                    return Err("replacing several servers needs joint consensus");
                }
                let set = ConfigChange::members(mask);
                if set.is_empty() || set == next {
                    return Err("not a change");
                }
                next = set;
            }
        }
        let data = if self.cfg.joint {
            let old = match &self.joint {
                Some((_, new)) => new.clone(),
                None => self.config.clone(),
            };
            EntryData::Joint(old, next)
        } else {
            EntryData::Config(next)
        };
        let idx = self.append_local(data);
        self.refresh_config();
        self.broadcast(false);
        self.maybe_commit();
        Ok(idx)
    }

    // ----- elections ------------------------------------------------------------------------

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        self.pre_votes = None;
        if term > self.st.cur.term {
            // Read indexes still owed by an earlier term's leader may never come; the clients
            // retry. (One that does come stays safe to use.)
            self.follower_reads.retain(|r| r.index.is_some());
        }
        if term > self.st.cur.term {
            self.st.cur.term = term;
            self.st.cur.voted_for = None;
            self.need_sync = true;
        }
        if self.role == Role::Leader {
            self.pending_reads.clear();
            self.pending_writes.clear();
            self.split_queue.clear();
            self.progress.clear();
            self.heartbeat_deadline = u64::MAX;
            self.check_quorum_deadline = u64::MAX;
            self.lease_until = 0;
        }
        if self.role == Role::Candidate {
            self.heartbeat_deadline = u64::MAX;
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.transfer = None;
        self.transfer_campaign = false;
        self.catch_up = None;
    }

    /// PreVote: ask whether a majority would vote for us at term + 1 before raising the term.
    fn start_prevote(&mut self) {
        self.pre_votes = Some(vec![self.id]);
        self.reset_election();
        let me = self.id;
        if self.has_quorum(|n| n == me) {
            self.won_prevote();
            return;
        }
        let term = self.st.cur.term + 1;
        let last_index = self.st.cur.log.last_index();
        let last_term = self.st.cur.log.last_term();
        let peers: Vec<NodeId> = self
            .config
            .iter()
            .copied()
            .filter(|&n| n != self.id)
            .collect();
        for p in peers {
            self.send(
                p,
                Msg::PreVote {
                    term,
                    last_index,
                    last_term,
                },
            );
        }
    }

    fn on_pre_vote(&mut self, from: NodeId, term: Term, last_index: Index, last_term: Term) {
        let cur = self.st.cur.term;
        // The same stickiness as a real vote: no pre-vote while a leader is known to be alive.
        let sticky = self.role == Role::Leader
            || (!self.cfg.timeless
                && self
                    .last_leader_contact
                    .is_some_and(|t| self.now < t + self.cfg.election_min_us));
        let my_last_term = self.st.cur.log.last_term();
        let my_last_index = self.st.cur.log.last_index();
        let up_to_date =
            last_term > my_last_term || (last_term == my_last_term && last_index >= my_last_index);
        let granted = term > cur && !sticky && up_to_date && !self.repairing();
        let term = if granted { term } else { cur };
        self.send(from, Msg::PreVoteResp { term, granted });
    }

    fn on_pre_vote_resp(&mut self, from: NodeId, term: Term, granted: bool) {
        let cur = self.st.cur.term;
        if !granted && term > cur {
            self.become_follower(term, None);
            return;
        }
        let in_config = self.config.contains(&from);
        let Some(pv) = self.pre_votes.as_mut() else {
            return;
        };
        if !granted || term != cur + 1 || !in_config {
            return;
        }
        if !pv.contains(&from) {
            pv.push(from);
        }
        let pv = pv.clone();
        if self.has_quorum(|n| pv.contains(&n)) {
            self.won_prevote();
        }
    }

    fn won_prevote(&mut self) {
        self.pre_votes = None;
        if self.bug(Bug::PrevoteAsVote) {
            // Bug: the pre-votes are taken as votes. Nobody recorded them, so another node can
            // win pre-votes for the same term and take office too.
            self.st.cur.term += 1;
            self.st.cur.voted_for = Some(self.id);
            self.st.sync();
            self.become_leader();
            return;
        }
        self.campaign();
    }

    fn campaign(&mut self) {
        self.campaign_as(false);
    }

    /// Start an election; `transfer`: because the leader sent `TimeoutNow`.
    fn campaign_as(&mut self, transfer: bool) {
        self.pre_votes = None;
        self.transfer_campaign = transfer;
        self.st.cur.term += 1;
        self.st.cur.voted_for = Some(self.id);
        self.role = Role::Candidate;
        self.leader = None;
        self.votes = vec![self.id];
        self.st.sync();
        self.reset_election();
        let me = self.id;
        if self.has_quorum(|n| n == me) {
            self.become_leader();
            return;
        }
        self.heartbeat_deadline = self.now + self.cfg.heartbeat_us;
        self.request_votes(false);
    }

    fn request_votes(&mut self, only_missing: bool) {
        let term = self.st.cur.term;
        let last_index = self.st.cur.log.last_index();
        let last_term = self.st.cur.log.last_term();
        let transfer = self.transfer_campaign;
        let peers: Vec<NodeId> = self
            .config
            .iter()
            .copied()
            .filter(|&n| n != self.id && !(only_missing && self.votes.contains(&n)))
            .collect();
        for p in peers {
            self.send(
                p,
                Msg::Vote {
                    term,
                    last_index,
                    last_term,
                    transfer,
                },
            );
        }
    }

    fn on_vote(
        &mut self,
        from: NodeId,
        term: Term,
        last_index: Index,
        last_term: Term,
        transfer: bool,
    ) {
        let cur = self.st.cur.term;
        if term < cur {
            self.send(
                from,
                Msg::VoteResp {
                    term: cur,
                    granted: false,
                },
            );
            return;
        }
        // Leader stickiness: while a leader is known to be alive, ignore disruptive candidates.
        // This is also what makes leases safe.
        let sticky = self.role == Role::Leader
            || (!self.cfg.timeless
                && self
                    .last_leader_contact
                    .is_some_and(|t| self.now < t + self.cfg.election_min_us));
        if term > cur && sticky && !transfer {
            return;
        }
        if term > cur {
            self.become_follower(term, None);
        }
        let my_last_term = self.st.cur.log.last_term();
        let my_last_index = self.st.cur.log.last_index();
        let up_to_date = (transfer && self.bug(Bug::TransferForcesVote))
            || last_term > my_last_term
            || (last_term == my_last_term && last_index >= my_last_index);
        let free = self.st.cur.voted_for.is_none() || self.st.cur.voted_for == Some(from);
        let granted = free && up_to_date && !self.repairing();
        if granted {
            self.st.cur.voted_for = Some(from);
            self.reset_election();
            // Correct: the vote reaches disk before the reply leaves. The planted bug never
            // persists the vote at all (see Storage::drop_vote).
            self.st.sync();
        }
        let term = self.st.cur.term;
        self.send(from, Msg::VoteResp { term, granted });
    }

    fn on_vote_resp(&mut self, from: NodeId, term: Term, granted: bool) {
        if term > self.st.cur.term {
            self.become_follower(term, None);
            self.reset_election();
            return;
        }
        if self.role != Role::Candidate || term != self.st.cur.term || !granted {
            return;
        }
        if self.config.contains(&from) && !self.votes.contains(&from) {
            self.votes.push(from);
        }
        if self.has_quorum(|n| self.votes.contains(&n)) {
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        self.votes.clear();
        self.transfer_campaign = false;
        self.lease_given_up = false;
        self.progress.clear();
        self.pending_reads.clear();
        self.pending_writes.clear();
        self.split_queue.clear();
        self.lease_until = 0;
        self.refresh_config();
        self.term_start = if self.bug(Bug::CommitPriorTerm) {
            // The buggy leader skips the election no-op (which would otherwise hide the bug).
            self.st.cur.log.last_index() + 1
        } else {
            self.append_local(EntryData::Noop)
        };
        self.heartbeat_deadline = self.now + self.cfg.heartbeat_us;
        self.check_quorum_deadline = self.now + self.cfg.election_min_us;
        self.need_round = true;
        self.maybe_commit();
    }

    fn check_quorum(&mut self) {
        let window = self.cfg.election_min_us;
        let now = self.now;
        let alive = self.has_quorum(|n| {
            n == self.id
                || self
                    .progress
                    .get(&n)
                    .is_some_and(|p| now.saturating_sub(p.last_ack) < window)
        });
        if !alive && !self.bug(Bug::LeaseFromAck) && !self.bug(Bug::NoCheckQuorum) {
            let term = self.st.cur.term;
            self.become_follower(term, None);
            self.reset_election();
        } else {
            self.check_quorum_deadline = now + window;
        }
    }

    // ----- replication ----------------------------------------------------------------------

    /// Append an entry to the leader's own log and make it durable before it counts.
    fn append_local(&mut self, data: EntryData) -> Index {
        let term = self.st.cur.term;
        let idx = self.st.cur.log.push(Arc::new(Entry::new(term, data)));
        self.st.sync();
        idx
    }

    fn broadcast(&mut self, new_round: bool) {
        if new_round {
            self.round += 1;
            let sent = self.lease_clock();
            self.round_sent.push_back((self.round, sent));
            if self.round_sent.len() > 256 {
                self.round_sent.pop_front();
            }
            self.need_round = false;
            self.heartbeat_deadline = self.now + self.cfg.heartbeat_us;
        }
        let peers: Vec<NodeId> = self.progress.keys().copied().collect();
        for p in peers {
            self.send_append(p);
        }
    }

    fn send_append(&mut self, peer: NodeId) {
        let Some(pr) = self.progress.get(&peer) else {
            return;
        };
        let next = pr.next;
        let term = self.st.cur.term;
        let round = self.round;
        let log = &self.st.cur.log;
        if next <= log.snap_index {
            let snap = self.st.cur.snapshot.clone();
            let parts = self.cfg.snapshot_parts.max(1);
            // In parts, one at a time: the follower's ack of each asks for the next. A new
            // snapshot starts again from the first part.
            let pr = self.progress.get_mut(&peer).unwrap();
            if pr.snap_at != snap.index || pr.snap_part >= parts {
                pr.snap_at = snap.index;
                pr.snap_part = 0;
            }
            let part = pr.snap_part;
            self.send(
                peer,
                Msg::Snap {
                    term,
                    snap,
                    round,
                    part,
                    parts,
                },
            );
            return;
        }
        let prev_index = next - 1;
        let prev_term = log.term_at(prev_index).unwrap_or(0);
        let entries = log.slice(next, self.cfg.max_entries_per_append);
        let commit = self.commit;
        self.send(
            peer,
            Msg::Append {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                round,
            },
        );
    }

    /// Accept a message from a leader of `term >= current`.
    fn observe_leader(&mut self, term: Term, from: NodeId) {
        if term > self.st.cur.term || self.role != Role::Follower {
            self.become_follower(term, Some(from));
        }
        self.leader = Some(from);
        self.last_leader_contact = Some(self.now);
        self.reset_election();
    }

    #[allow(clippy::too_many_arguments)]
    fn on_append(
        &mut self,
        from: NodeId,
        term: Term,
        mut prev_index: Index,
        mut prev_term: Term,
        mut entries: Vec<Arc<Entry>>,
        leader_commit: Index,
        round: u64,
    ) {
        let cur = self.st.cur.term;
        let stale_round = if self.bug(Bug::StaleRoundEcho) {
            round
        } else {
            0
        };
        if term < cur {
            // The reply tells a stale leader about the newer term. It must not echo the round:
            // rounds are numbered per leader incarnation, and a server that crashed and leads
            // this newer term counts its rounds from zero again, so an old round echoed back
            // in the new term would confirm reads (and extend a lease) it never confirmed.
            self.send(
                from,
                Msg::AppendResp {
                    term: cur,
                    success: false,
                    match_index: 0,
                    conflict_index: 0,
                    conflict_term: None,
                    round: stale_round,
                },
            );
            return;
        }
        self.observe_leader(term, from);
        let snap_i = self.st.cur.log.snap_index;
        if prev_index < snap_i {
            // Entries up to the snapshot are committed here and identical on the leader.
            let skip = (snap_i - prev_index) as usize;
            if skip >= entries.len() {
                let m = prev_index + entries.len() as Index;
                self.ack(from, m, round);
                return;
            }
            entries.drain(..skip);
            prev_index = snap_i;
            prev_term = self.st.cur.log.snap_term;
        }
        let log = &self.st.cur.log;
        match log.term_at(prev_index) {
            None => {
                let conflict_index = log.last_index() + 1;
                self.nack(from, conflict_index, None, round);
                return;
            }
            Some(t) if t != prev_term => {
                let conflict_index = log.first_index_of_term(t);
                self.nack(from, conflict_index, Some(t), round);
                return;
            }
            _ => {}
        }
        let n = entries.len() as Index;
        let mut changed = false;
        let mut config_touched = false;
        for (k, e) in entries.into_iter().enumerate() {
            let idx = prev_index + 1 + k as Index;
            match self.st.cur.log.term_at(idx) {
                Some(t) if t == e.term => continue,
                Some(_) => {
                    self.st.cur.log.truncate_from(idx);
                    config_touched = true;
                    self.pending_writes.retain(|&i, _| i < idx);
                }
                None => {}
            }
            if matches!(e.data, EntryData::Config(_) | EntryData::Joint(..)) {
                config_touched = true;
            }
            self.st.cur.log.push(e);
            changed = true;
        }
        if config_touched {
            self.refresh_config();
        }
        let last_new = prev_index + n;
        if leader_commit > self.commit {
            self.commit = leader_commit.min(last_new).max(self.commit);
        }
        if changed && !self.bug(Bug::AckBeforeFsync) {
            self.need_sync = true;
        }
        // The ack only leaves after end() has synced (or, with the bug, without syncing).
        self.ack(from, last_new, round);
        self.apply();
    }

    fn ack(&mut self, to: NodeId, match_index: Index, round: u64) {
        let term = self.st.cur.term;
        self.send(
            to,
            Msg::AppendResp {
                term,
                success: true,
                match_index,
                conflict_index: 0,
                conflict_term: None,
                round,
            },
        );
    }

    fn nack(&mut self, to: NodeId, conflict_index: Index, conflict_term: Option<Term>, round: u64) {
        let term = self.st.cur.term;
        self.send(
            to,
            Msg::AppendResp {
                term,
                success: false,
                match_index: 0,
                conflict_index,
                conflict_term,
                round,
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn on_append_resp(
        &mut self,
        from: NodeId,
        term: Term,
        success: bool,
        match_index: Index,
        conflict_index: Index,
        conflict_term: Option<Term>,
        round: u64,
    ) {
        if term > self.st.cur.term {
            self.become_follower(term, None);
            self.reset_election();
            return;
        }
        if self.role != Role::Leader || term != self.st.cur.term {
            return;
        }
        let last = self.st.cur.log.last_index();
        let log = &self.st.cur.log;
        let fallback_next = match conflict_term {
            Some(ct) => log.last_index_of_term(ct).map_or(conflict_index, |i| i + 1),
            None => conflict_index,
        };
        let Some(p) = self.progress.get_mut(&from) else {
            return;
        };
        p.last_ack = self.now;
        p.acked_round = p.acked_round.max(round);
        let more = if success {
            p.matched = p.matched.max(match_index.min(last));
            p.next = p.matched + 1;
            p.next <= last
        } else {
            let before = p.next;
            p.next = fallback_next.max(p.matched + 1).clamp(1, last + 1);
            // Retry at once only if we backed off. A nack that changes nothing (a stale,
            // reordered reply, or a follower that lost entries it had acknowledged) waits for
            // the next heartbeat instead of ping-ponging at network speed.
            p.next < before
        };
        self.update_lease();
        if success {
            self.maybe_commit();
            self.maybe_timeout_now();
            self.catch_up_acked(from);
        }
        if more {
            self.send_append(from);
        }
    }

    /// The learner acknowledged entries. Once it holds everything the leader had when this
    /// round began, the round is over: if it took no longer than an election timeout the
    /// learner is close enough to join, otherwise another round starts from the current end.
    fn catch_up_acked(&mut self, from: NodeId) {
        let Some(c) = self.catch_up else {
            return;
        };
        let matched = self.progress.get(&from).map_or(0, |p| p.matched);
        if c.node != from || matched < c.target {
            return;
        }
        let quick = self.now.saturating_sub(c.since) <= self.cfg.election_min_us;
        let free = self.commit >= self.term_start
            && self.config_index <= self.commit
            && self.joint.is_none();
        if quick && free {
            self.catch_up = None;
            let _ = self.on_propose_config(ConfigChange::Add(from), true);
        } else {
            self.catch_up = Some(CatchUp {
                target: self.st.cur.log.last_index(),
                since: self.now,
                ..c
            });
        }
    }

    fn maybe_commit(&mut self) {
        if self.role != Role::Leader || self.config.is_empty() {
            return;
        }
        let last = self.st.cur.log.last_index();
        let held = |n: NodeId| {
            if n == self.id {
                last
            } else {
                self.progress.get(&n).map_or(0, |p| p.matched)
            }
        };
        let learner = self.catch_up.map(|c| c.node);
        let n = if let (true, Some(l), None) = (self.bug(Bug::LearnerCounts), learner, &self.joint)
        {
            // Bug: the learner's copy counts toward a majority sized by the voters alone.
            let mut v: Vec<Index> = self.config.iter().map(|&m| held(m)).collect();
            v.push(held(l));
            v.sort_unstable_by(|a, b| b.cmp(a));
            v[self.config.len() / 2]
        } else if self.bug(Bug::CommitNeedsAll) {
            self.config.iter().map(|&m| held(m)).min().unwrap_or(0)
        } else {
            self.quorum_value(held)
        };
        if n > self.commit {
            let ok_term = self.st.cur.log.term_at(n) == Some(self.st.cur.term);
            if ok_term || self.bug(Bug::CommitPriorTerm) {
                self.commit = n;
                self.apply();
            }
        }
    }

    // ----- snapshots ------------------------------------------------------------------------

    /// A piece of a snapshot. Pieces are collected per snapshot, named by its index and term; a
    /// piece of another snapshot starts the collection over. Once every piece is in, the
    /// snapshot they make up is installed. The planted bug `snapshot_chunks_mixed` keeps pieces
    /// by number alone, so a collection can hold pieces of two snapshots.
    fn on_snapshot_part(
        &mut self,
        from: NodeId,
        term: Term,
        snap: Arc<Snapshot>,
        round: u64,
        part: u8,
        parts: u8,
    ) {
        if parts <= 1 || term < self.st.cur.term {
            self.on_snapshot(from, term, snap, round);
            return;
        }
        let id = (snap.index, snap.term);
        let mixed = self.bug(Bug::SnapshotChunksMixed);
        let fresh = match &self.incoming {
            // The bug follows the paper's Figure 13 to the letter: a new file at offset 0, and
            // every other piece written at its offset into whatever file is open.
            Some(inc) if mixed => part == 0 || inc.parts.len() != parts as usize,
            Some(inc) => inc.id != id || inc.parts.len() != parts as usize,
            None => true,
        };
        if !mixed && fresh && part != 0 {
            // A piece from the middle of a snapshot we are not collecting: ask for the start.
            self.send(
                from,
                Msg::SnapResp {
                    term,
                    index: snap.index,
                    got: RESTART,
                    round,
                },
            );
            return;
        }
        if fresh {
            self.incoming = Some(Incoming {
                id,
                parts: vec![None; parts as usize],
            });
        }
        let inc = self.incoming.as_mut().unwrap();
        inc.id = id;
        inc.parts[part as usize] = Some(snap.kv.part(part, parts));
        let got = inc.parts.iter().take_while(|p| p.is_some()).count() as u8;
        if got < parts {
            self.send(
                from,
                Msg::SnapResp {
                    term,
                    index: snap.index,
                    got,
                    round,
                },
            );
            return;
        }
        let pieces: Vec<Kv> = self
            .incoming
            .take()
            .unwrap()
            .parts
            .into_iter()
            .flatten()
            .collect();
        let mut whole = (*snap).clone();
        whole.kv = Kv::merge(&pieces);
        self.on_snapshot(from, term, Arc::new(whole), round);
    }

    fn on_snapshot(&mut self, from: NodeId, term: Term, snap: Arc<Snapshot>, round: u64) {
        let cur = self.st.cur.term;
        if term < cur {
            let round = if self.bug(Bug::StaleRoundEcho) {
                round
            } else {
                0
            };
            self.send(
                from,
                Msg::SnapResp {
                    term: cur,
                    index: 0,
                    got: 0,
                    round,
                },
            );
            return;
        }
        self.observe_leader(term, from);
        let index = snap.index;
        let stale = index <= self.commit;
        if stale && !self.bug(Bug::StaleSnapshot) {
            self.send(
                from,
                Msg::SnapResp {
                    term,
                    index,
                    got: 0,
                    round,
                },
            );
            return;
        }
        let log = &mut self.st.cur.log;
        if !self.cfg.bugs.has(Bug::StaleSnapshot) && log.term_at(index) == Some(snap.term) {
            log.compact_to(index, snap.term);
        } else {
            *log = Log::new(index, snap.term);
        }
        self.kv = snap.kv.clone();
        self.outbox.push(Output::Snapshot {
            index,
            state: kv_digest(&snap.kv),
        });
        self.st.cur.snapshot = snap;
        self.snap_installed = true;
        if stale {
            // The planted bug: rewinds the state machine and forgets acknowledged entries.
            self.commit = index;
        } else {
            self.commit = self.commit.max(index);
        }
        self.applied = index;
        self.pending_writes.clear();
        self.split_queue.clear();
        self.refresh_config();
        self.need_sync = true;
        self.send(
            from,
            Msg::SnapResp {
                term,
                index,
                got: 0,
                round,
            },
        );
        self.apply();
    }

    fn on_snapshot_resp(&mut self, from: NodeId, term: Term, index: Index, got: u8, round: u64) {
        if term > self.st.cur.term {
            self.become_follower(term, None);
            self.reset_election();
            return;
        }
        if self.role != Role::Leader || term != self.st.cur.term {
            return;
        }
        if got > 0 {
            // A part acknowledged: send the next one if it is still the same snapshot. `RESTART`
            // asks for the first part again.
            if let Some(p) = self.progress.get_mut(&from) {
                p.last_ack = self.now;
                p.acked_round = p.acked_round.max(round);
                if got == RESTART {
                    p.snap_part = 0;
                } else if p.snap_at == index {
                    p.snap_part = got;
                }
            }
            self.update_lease();
            self.send_append(from);
            return;
        }
        let last = self.st.cur.log.last_index();
        let Some(p) = self.progress.get_mut(&from) else {
            return;
        };
        p.last_ack = self.now;
        p.acked_round = p.acked_round.max(round);
        p.matched = p.matched.max(index.min(last));
        p.next = p.matched + 1;
        let more = p.next <= last;
        self.update_lease();
        self.maybe_commit();
        self.catch_up_acked(from);
        if more {
            self.send_append(from);
        }
    }

    fn maybe_snapshot(&mut self) {
        let log = &self.st.cur.log;
        if self.applied < log.snap_index + self.cfg.snapshot_threshold {
            return;
        }
        let index = self.applied;
        let Some(term) = log.term_at(index) else {
            return;
        };
        let (config, joint) = self.config_at(index);
        let snap = Arc::new(Snapshot {
            index,
            term,
            kv: self.kv.clone(),
            config,
            joint,
        });
        self.st.cur.log.compact_to(index, term);
        self.outbox.push(Output::Snapshot {
            index,
            state: kv_digest(&snap.kv),
        });
        self.st.cur.snapshot = snap;
        self.snap_installed = false;
    }

    // ----- applying -------------------------------------------------------------------------

    fn apply(&mut self) {
        let dedup = !self.bug(Bug::NoDedup);
        while self.applied < self.commit {
            let idx = self.applied + 1;
            let Some(e) = self.st.cur.log.entry(idx).cloned() else {
                break;
            };
            self.applied = idx;
            if let EntryData::Cmd(c) = &e.data {
                if self.cfg.session_ttl_us > 0 {
                    // The newest stamp in the log is the state machine's clock. The planted bug
                    // reads this server's own clock instead, which differs between servers and
                    // between replaying a log and applying it the first time.
                    let now = if self.bug(Bug::SessionExpiryLocalClock) {
                        self.now
                    } else {
                        c.at
                    };
                    self.kv.expire(self.cfg.session_ttl_us, now);
                }
                let resp = self.kv.apply(c, dedup);
                if let Some((t, client, seq)) = self.pending_writes.remove(&idx) {
                    if t == e.term && client == c.client && seq == c.seq {
                        let seq = if self.bug(Bug::TxnSplitApply) && matches!(c.op, Op::Txn { .. })
                        {
                            seq / 16
                        } else {
                            seq
                        };
                        self.reply(client, seq, Reply::Ok(resp));
                    }
                }
            }
            self.outbox.push(Output::Applied {
                index: idx,
                term: e.term,
                digest: e.digest(),
            });
        }
        if self.role == Role::Leader && self.config_index <= self.commit {
            if let Some((_, new)) = self.joint.clone() {
                // C(old,new) is committed: now move to C(new).
                self.append_local(EntryData::Config(new));
                self.refresh_config();
                self.broadcast(false);
                self.maybe_commit();
            }
        }
        if self.role == Role::Leader
            && !self.config.contains(&self.id)
            && self.config_index <= self.commit
        {
            // The config that removed this leader is committed: hand over.
            let term = self.st.cur.term;
            self.become_follower(term, None);
            self.reset_election();
        }
        self.maybe_snapshot();
    }

    // ----- clients and reads ----------------------------------------------------------------

    fn on_client(&mut self, req: ClientRequest) {
        if self.bug(Bug::TxnFollowerRead) {
            if let Op::Txn { mops, .. } = &req.op {
                if mops.iter().all(|m| matches!(m, Mop::Read { .. })) {
                    // Bug: a read-only transaction is answered by whichever node receives it,
                    // from its own applied state. That state is a committed prefix, so the
                    // answer is serializable, but it can miss a transaction that has already
                    // returned to its client.
                    let lists = mops.iter().map(|m| self.kv.list(m.key())).collect();
                    self.reply(req.client, req.seq, Reply::Ok(Response::Txn(lists)));
                    return;
                }
            }
        }
        if let (Op::Get { key }, Role::Follower, Some(l)) = (&req.op, self.role, self.leader) {
            if self.cfg.follower_reads && l != self.id {
                let term = self.st.cur.term;
                self.follower_reads.push(FollowerRead {
                    client: req.client,
                    seq: req.seq,
                    key: key.clone(),
                    index: None,
                });
                self.send(
                    l,
                    Msg::ReadIndex {
                        term,
                        client: req.client,
                        seq: req.seq,
                    },
                );
                return;
            }
        }
        if self.role != Role::Leader {
            // A server outside its own configuration no longer hears from the leader, so the
            // leader it remembers is stale: a client that kept following it could circle
            // between removed servers and a dead leader forever.
            let hint = self
                .leader
                .filter(|&l| l != self.id && self.config.contains(&self.id));
            self.reply(req.client, req.seq, Reply::NotLeader(hint));
            return;
        }
        match req.op {
            Op::Get { key } => {
                if self.bug(Bug::StaleLeaderRead) {
                    let v = self.kv.read(&key);
                    self.reply(req.client, req.seq, Reply::Ok(Response::Value(v)));
                    return;
                }
                let committed_in_term = self.commit >= self.term_start;
                if self.cfg.read_mode == ReadMode::Lease
                    && committed_in_term
                    && self.lease_clock() < self.lease_until
                    && self.applied >= self.commit
                {
                    self.lease_reads += 1;
                    let v = self.kv.read(&key);
                    self.reply(req.client, req.seq, Reply::Ok(Response::Value(v)));
                    return;
                }
                let read_index = committed_in_term.then_some(self.commit);
                self.pending_reads.push(PendingRead {
                    client: req.client,
                    seq: req.seq,
                    key,
                    read_index,
                    round: self.round + 1,
                    forward: None,
                });
                self.need_round = true;
            }
            Op::Txn { mops, .. } if self.bug(Bug::TxnSplitApply) => {
                // Bug: one entry per append. The first part is logged now and the rest wait for
                // the next request or heartbeat, so other transactions land in between. Part i
                // carries seq * 16 + i so that session dedup still works, and `cont` makes the
                // state machine carry the earlier parts' reads forward.
                let mut parts: Vec<Vec<Mop>> = vec![Vec::new()];
                for m in mops {
                    let split = matches!(m, Mop::Append { .. });
                    parts.last_mut().unwrap().push(m);
                    if split {
                        parts.push(Vec::new());
                    }
                }
                if parts.len() > 1 && parts.last().unwrap().is_empty() {
                    parts.pop();
                }
                let n = parts.len();
                let stamp = self.stamp();
                let mut cmds = parts.into_iter().enumerate().map(|(i, mops)| {
                    let cmd = Command {
                        client: req.client,
                        seq: req.seq * 16 + i as u64,
                        op: Op::Txn { mops, cont: i > 0 },
                        at: stamp,
                    };
                    (cmd, i + 1 == n)
                });
                let first = cmds.next().unwrap();
                let rest: Vec<_> = cmds.collect();
                self.flush_split();
                self.propose_part(first);
                self.split_queue.extend(rest);
                self.broadcast(false);
                self.maybe_commit();
            }
            op => {
                let op = match op {
                    Op::Txn { mops, cont } if self.bug(Bug::TxnReadAtReceipt) => {
                        // Bug: the reads are answered now, from this node's applied state, and
                        // only their results are logged.
                        let mops = mops
                            .into_iter()
                            .map(|m| match m {
                                Mop::Read { key } => {
                                    let list = self.kv.list(&key);
                                    Mop::Fixed { key, list }
                                }
                                m => m,
                            })
                            .collect();
                        Op::Txn { mops, cont }
                    }
                    op => op,
                };
                let cmd = Command {
                    client: req.client,
                    seq: req.seq,
                    op,
                    at: self.stamp(),
                };
                let term = self.st.cur.term;
                let idx = self.append_local(EntryData::Cmd(cmd));
                self.pending_writes.insert(idx, (term, req.client, req.seq));
                self.broadcast(false);
                self.maybe_commit();
            }
        }
    }

    fn propose_part(&mut self, (cmd, last): (Command, bool)) {
        let term = self.st.cur.term;
        let (client, seq) = (cmd.client, cmd.seq);
        let idx = self.append_local(EntryData::Cmd(cmd));
        if last {
            self.pending_writes.insert(idx, (term, client, seq));
        }
    }

    fn flush_split(&mut self) {
        if self.split_queue.is_empty() || self.role != Role::Leader {
            return;
        }
        for part in std::mem::take(&mut self.split_queue) {
            self.propose_part(part);
        }
        self.broadcast(false);
        self.maybe_commit();
    }

    /// The highest round acknowledged by a quorum (the leader counts itself for every round).
    fn quorum_round(&self) -> u64 {
        self.quorum_value(|n| {
            if n == self.id {
                u64::MAX
            } else {
                self.progress.get(&n).map_or(0, |p| p.acked_round)
            }
        })
    }

    fn update_lease(&mut self) {
        if self.cfg.read_mode != ReadMode::Lease || self.lease_given_up {
            return;
        }
        if self.bug(Bug::LeaseFromAck) {
            // Wrong twice: timed from the ack, not the send, and as long as the *maximum*
            // election timeout with no drift margin.
            if self.quorum_round() > 0 {
                self.lease_until = self.lease_until.max(self.now + self.cfg.election_max_us);
            }
            return;
        }
        let r = self.quorum_round();
        if let Some(&(_, sent)) = self.round_sent.iter().rev().find(|(rr, _)| *rr <= r) {
            let min = self.cfg.election_min_us;
            let margin = min * self.cfg.drift_bound_ppm as u64 / 1_000_000;
            self.lease_until = self.lease_until.max(sent + min - margin);
        }
    }

    fn on_read_index(&mut self, from: NodeId, term: Term, client: u32, seq: u64) {
        if self.role != Role::Leader || term != self.st.cur.term {
            return;
        }
        let committed_in_term = self.commit >= self.term_start;
        self.pending_reads.push(PendingRead {
            client,
            seq,
            key: String::new(),
            read_index: committed_in_term.then_some(self.commit),
            round: self.round + 1,
            forward: Some(from),
        });
        self.need_round = true;
    }

    fn on_read_index_resp(&mut self, term: Term, client: u32, seq: u64, index: Index) {
        if term != self.st.cur.term || self.role != Role::Follower {
            return;
        }
        if let Some(r) = self
            .follower_reads
            .iter_mut()
            .find(|r| r.client == client && r.seq == seq && r.index.is_none())
        {
            r.index = Some(index);
        }
    }

    /// Answer the follower reads whose read index this node has applied.
    fn check_follower_reads(&mut self) {
        if self.follower_reads.is_empty() {
            return;
        }
        // Bug: answer as soon as the index arrives, from whatever this node has applied.
        let wait = !self.bug(Bug::FollowerReadNoWait);
        let applied = self.applied;
        let (ready, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.follower_reads)
            .into_iter()
            .partition(|r| r.index.is_some_and(|i| !wait || applied >= i));
        self.follower_reads = rest;
        for r in ready {
            let v = self.kv.read(&r.key);
            self.reply(r.client, r.seq, Reply::Ok(Response::Value(v)));
        }
    }

    fn check_reads(&mut self) {
        if self.pending_reads.is_empty() {
            return;
        }
        let committed_in_term = self.commit >= self.term_start;
        let qr = self.quorum_round();
        let mut need_round = false;
        let mut done = Vec::new();
        for (k, r) in self.pending_reads.iter_mut().enumerate() {
            if r.read_index.is_none() {
                if !committed_in_term {
                    continue;
                }
                r.read_index = Some(self.commit);
                r.round = self.round + 1;
                need_round = true;
                continue;
            }
            // A follower read needs only the confirmed index; the follower waits to apply it.
            let applied = r.forward.is_some() || self.applied >= r.read_index.unwrap_or(u64::MAX);
            if qr >= r.round && applied {
                done.push(k);
            }
        }
        let term = self.st.cur.term;
        for k in done.into_iter().rev() {
            let r = self.pending_reads.remove(k);
            match r.forward {
                Some(f) => {
                    let index = r.read_index.unwrap_or(self.commit);
                    self.send(
                        f,
                        Msg::ReadIndexResp {
                            term,
                            client: r.client,
                            seq: r.seq,
                            index,
                        },
                    );
                }
                None => {
                    let v = self.kv.read(&r.key);
                    self.reply(r.client, r.seq, Reply::Ok(Response::Value(v)));
                }
            }
        }
        if need_round {
            self.need_round = true;
        }
    }
}

#[cfg(test)]
mod tests;

// ----- canonical encoding for the model checker -----------------------------------------------

/// Writes anything `Hash` into a byte buffer (for `Kv`, whose fields are private).
struct Sink<'a>(&'a mut Vec<u8>);

impl std::hash::Hasher for Sink<'_> {
    fn finish(&self) -> u64 {
        0
    }
    fn write(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
}

pub(crate) fn put(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_id(out: &mut Vec<u8>, perm: &[NodeId], id: Option<NodeId>) {
    out.push(id.map_or(255, |i| perm.get(i as usize).copied().unwrap_or(i)));
}

pub(crate) fn put_ids(out: &mut Vec<u8>, perm: &[NodeId], ids: &[NodeId]) {
    let mut v: Vec<u8> = ids.iter().map(|&i| perm[i as usize]).collect();
    v.sort_unstable();
    out.push(v.len() as u8);
    out.extend_from_slice(&v);
}

/// A digest of a state machine's whole state.
pub(crate) fn kv_digest(kv: &Kv) -> u64 {
    let mut out = Vec::new();
    put_kv(&mut out, kv);
    let mut h = crate::sim::trace::Fnv::new();
    for b in out {
        h.u8(b);
    }
    h.finish()
}

pub(crate) fn put_kv(out: &mut Vec<u8>, kv: &Kv) {
    use std::hash::Hash;
    kv.hash(&mut Sink(out));
}

pub(crate) fn put_log(out: &mut Vec<u8>, log: &Log) {
    put(out, log.snap_index);
    put(out, log.snap_term);
    put(out, log.entries.len() as u64);
    for e in &log.entries {
        put(out, e.digest());
    }
}

pub(crate) fn put_snapshot(out: &mut Vec<u8>, perm: &[NodeId], s: &Snapshot) {
    put(out, s.index);
    put(out, s.term);
    put_kv(out, &s.kv);
    put_ids(out, perm, &s.config);
    if let Some((old, new)) = &s.joint {
        out.push(0xFD);
        put_ids(out, perm, old);
        put_ids(out, perm, new);
    }
}

impl Node {
    /// Every protocol-relevant field, with node ids renamed through `perm`, for the model
    /// checker's state hash. Leaves out clocks, deadlines, heartbeat rounds and the RNG: two
    /// nodes that differ only there behave the same in timeless mode, except for read rounds,
    /// which the model checker does not exercise.
    pub fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[self.id as usize]);
        out.push(self.role as u8);
        put(out, self.term());
        put_id(out, perm, self.voted_for());
        put_id(out, perm, self.leader);
        put(out, self.commit);
        put(out, self.applied);
        put_ids(out, perm, &self.config);
        // Only while joint, so states without joint consensus hash as before.
        if let Some((old, new)) = &self.joint {
            out.push(0xFD);
            put_ids(out, perm, old);
            put_ids(out, perm, new);
        }
        put(out, self.config_index);
        put(out, self.term_start);
        // Only while a PreVote round is open, so states without PreVote hash as before.
        if let Some(pv) = &self.pre_votes {
            out.push(0xFE);
            put_ids(out, perm, pv);
        }
        put_log(out, &self.st.cur.log);
        put_snapshot(out, perm, &self.st.cur.snapshot);
        put_kv(out, &self.kv);
        let d = self.st.durable();
        put(out, d.term);
        put_id(out, perm, d.voted_for);
        put_log(out, &d.log);
        put(out, d.snapshot.index);
        put_ids(out, perm, &self.votes);
        let mut prog: Vec<(u8, Index, Index)> = self
            .progress
            .iter()
            .map(|(&p, pr)| (perm[p as usize], pr.next, pr.matched))
            .collect();
        prog.sort_unstable();
        out.push(prog.len() as u8);
        for (p, next, matched) in prog {
            out.push(p);
            put(out, next);
            put(out, matched);
        }
        // Only when snapshots go in parts: which snapshot each peer is being sent, and how far.
        if self.cfg.snapshot_parts > 1 {
            let mut sp: Vec<(u8, Index, u8)> = self
                .progress
                .iter()
                .map(|(&p, pr)| (perm[p as usize], pr.snap_at, pr.snap_part))
                .collect();
            sp.sort_unstable();
            out.push(0xF2);
            for (p, at, part) in sp {
                out.push(p);
                put(out, at);
                out.push(part);
            }
        }
        put(out, self.pending_writes.len() as u64);
        for (i, (t, c, s)) in &self.pending_writes {
            put(out, *i);
            put(out, *t);
            put(out, *c as u64);
            put(out, *s);
        }
        // Only while a transfer is under way, so states without transfers hash as before.
        if let Some(t) = self.transfer {
            out.push(0xFC);
            out.push(perm[t as usize]);
        }
        if self.transfer_campaign {
            out.push(0xFB);
        }
        // Only while a snapshot arrives in parts, so states without parts hash as before.
        if let Some(inc) = &self.incoming {
            out.push(0xF4);
            put(out, inc.id.0);
            put(out, inc.id.1);
            for p in &inc.parts {
                match p {
                    Some(kv) => {
                        out.push(1);
                        put_kv(out, kv);
                    }
                    None => out.push(0),
                }
            }
        }
        // Only while repairing a damaged log, so states without corruption hash as before.
        if let Some(t) = self.st.cur.repair_term {
            out.push(0xF6);
            put(out, t);
        }
        // Only while a learner is catching up, so states without learners hash as before.
        if let Some(c) = self.catch_up {
            out.push(0xF7);
            out.push(perm[c.node as usize]);
            put(out, c.target);
        }
        // Only when the model checker sends reads: rounds and pending reads decide whether a
        // read is answered, and when. Without reads none of this changes what a node does next.
        if self.cfg.encode_reads {
            out.push(0xF8);
            put(out, self.round);
            let mut acked: Vec<(u8, u64)> = self
                .progress
                .iter()
                .map(|(&p, pr)| (perm[p as usize], pr.acked_round))
                .collect();
            acked.sort_unstable();
            for (p, r) in acked {
                out.push(p);
                put(out, r);
            }
            put(out, self.pending_reads.len() as u64);
            for r in &self.pending_reads {
                put(out, r.client as u64);
                put(out, r.seq);
                put(out, r.read_index.unwrap_or(u64::MAX));
                put(out, r.round);
                put_id(out, perm, r.forward);
            }
            put(out, self.follower_reads.len() as u64);
            for r in &self.follower_reads {
                put(out, r.client as u64);
                put(out, r.seq);
                put(out, r.index.unwrap_or(u64::MAX));
            }
        }
    }

    /// The clock a lease is timed on: the monotonic one. The planted bug `lease_wall_clock`
    /// uses the wall clock, which a step backwards turns into a longer lease.
    fn lease_clock(&self) -> u64 {
        if self.bug(Bug::LeaseWallClock) {
            (self.now as i64 + self.wall_skew).max(0) as u64
        } else {
            self.now
        }
    }

    /// The wall clock was stepped by `us` (positive: forward).
    pub fn clock_step(&mut self, us: i64) {
        self.wall_skew += us;
    }

    /// A command's stamp: the leader's clock when sessions expire, else 0 (entries hash as
    /// before).
    fn stamp(&self) -> u64 {
        if self.cfg.session_ttl_us > 0 {
            self.now.max(1)
        } else {
            0
        }
    }

    /// The server this leader is catching up as a learner, if any.
    /// Whether the current snapshot was installed from a leader.
    pub fn snap_installed(&self) -> bool {
        self.snap_installed
    }

    pub fn learner(&self) -> Option<NodeId> {
        self.catch_up.map(|c| c.node)
    }

    /// The heartbeat round a leader numbers its next broadcast after (volatile).
    pub fn round(&self) -> u64 {
        self.round
    }
}

impl Envelope {
    /// Canonical bytes of a message (heartbeat rounds left out), ids renamed through `perm`.
    pub fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>) {
        out.push(perm[self.from as usize]);
        out.push(perm[self.to as usize]);
        match &self.msg {
            Msg::Vote {
                term,
                last_index,
                last_term,
                transfer,
            } => {
                out.push(0);
                put(out, *term);
                put(out, *last_index);
                put(out, *last_term);
                // Only when set, so states without transfers hash as before.
                if *transfer {
                    out.push(1);
                }
            }
            Msg::VoteResp { term, granted } => {
                out.push(1);
                put(out, *term);
                out.push(*granted as u8);
            }
            Msg::Append {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                ..
            } => {
                out.push(2);
                put(out, *term);
                put(out, *prev_index);
                put(out, *prev_term);
                put(out, *commit);
                put(out, entries.len() as u64);
                for e in entries {
                    put(out, e.digest());
                }
            }
            Msg::AppendResp {
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
                ..
            } => {
                out.push(3);
                put(out, *term);
                out.push(*success as u8);
                put(out, *match_index);
                put(out, *conflict_index);
                put(out, conflict_term.unwrap_or(u64::MAX));
            }
            Msg::Snap {
                term,
                snap,
                part,
                parts,
                ..
            } => {
                out.push(4);
                put(out, *term);
                put_snapshot(out, perm, snap);
                if *parts > 1 {
                    out.push(*part);
                    out.push(*parts);
                }
            }
            Msg::SnapResp {
                term, index, got, ..
            } => {
                out.push(5);
                put(out, *term);
                put(out, *index);
                if *got > 0 {
                    out.push(*got);
                }
            }
            Msg::PreVote {
                term,
                last_index,
                last_term,
            } => {
                out.push(6);
                put(out, *term);
                put(out, *last_index);
                put(out, *last_term);
            }
            Msg::PreVoteResp { term, granted } => {
                out.push(7);
                put(out, *term);
                out.push(*granted as u8);
            }
            Msg::TimeoutNow { term } => {
                out.push(8);
                put(out, *term);
            }
            Msg::ReadIndex { term, client, seq } => {
                out.push(9);
                put(out, *term);
                put(out, *client as u64);
                put(out, *seq);
            }
            Msg::ReadIndexResp {
                term,
                client,
                seq,
                index,
            } => {
                out.push(10);
                put(out, *term);
                put(out, *client as u64);
                put(out, *seq);
                put(out, *index);
            }
        }
    }
}
