//! What the simulator needs from a replication protocol. Raft and Viewstamped Replication both
//! implement it, so they run under the same network, faults, clients and checkers.

use crate::config::RaftConfig;
use crate::raft::message::{ClientRequest, Envelope};
use crate::raft::storage::{DiskMode, Storage};
use crate::raft::{ConfigChange, Node, Output, Role};
use crate::rng::Rng;
use crate::{Index, NodeId, Term};

/// A protocol message as the simulator sees it.
pub trait WireMsg: Clone + std::fmt::Debug {
    /// Short name, part of the run fingerprint.
    fn kind(&self) -> &'static str;
    /// The term or view it carries, part of the run fingerprint.
    fn term(&self) -> Term;
    /// One line for the lab's event log.
    fn describe(&self) -> String;
}

impl WireMsg for crate::raft::message::Msg {
    fn kind(&self) -> &'static str {
        crate::raft::message::Msg::kind(self)
    }
    fn term(&self) -> Term {
        crate::raft::message::Msg::term(self)
    }
    fn describe(&self) -> String {
        crate::raft::message::Msg::describe(self)
    }
}

/// One server. `term` is Raft's term or VR's view number; `Role::Leader` is Raft's leader or VR's
/// primary in normal status.
pub trait Replica: Sized {
    type Msg: WireMsg;
    /// What survives a crash.
    type Disk;

    /// The disk a fresh server starts with.
    fn fresh_disk(id: NodeId, initial: &[NodeId]) -> Self::Disk;
    fn boot(id: NodeId, cfg: &RaftConfig, disk: Self::Disk, rng: Rng, now: u64) -> Self;
    /// Power loss: what is left on disk.
    fn crash(self, mode: DiskMode, rng: &mut Rng) -> Self::Disk;

    fn tick(&mut self, now: u64);
    fn handle_message(&mut self, now: u64, env: Envelope<Self::Msg>);
    fn handle_client(&mut self, now: u64, req: ClientRequest);
    fn next_deadline(&self) -> u64;
    fn take_outbox(&mut self) -> Vec<Output<Self::Msg>>;
    fn propose_config(&mut self, _now: u64, _change: ConfigChange) -> Result<Index, &'static str> {
        Err("membership changes are not supported")
    }
    fn transfer_leadership(&mut self, _now: u64, _target: NodeId) -> Result<(), &'static str> {
        Err("leadership transfer is not supported")
    }

    fn role(&self) -> Role;
    fn term(&self) -> Term;
    fn commit(&self) -> Index;
    fn applied(&self) -> Index;
    fn last_index(&self) -> Index;
    fn snap_index(&self) -> Index;
    fn members(&self) -> &[NodeId];
    /// The wall clock was stepped by `us` (positive: forward). Most protocols ignore it.
    fn clock_step(&mut self, _us: i64) {}
    /// A leader's server that is catching up as a learner before it joins, if any.
    fn learner(&self) -> Option<NodeId> {
        None
    }
    /// Whether the current snapshot was installed from a leader rather than taken locally.
    fn snap_installed(&self) -> bool {
        false
    }
    /// The voter sets that each need a majority: one set, or old and new during joint consensus.
    fn quorum_sets(&self) -> Vec<Vec<NodeId>> {
        vec![self.members().to_vec()]
    }
    fn voted_for(&self) -> Option<NodeId>;
    fn leader(&self) -> Option<NodeId>;
    /// Holds entries a power loss would take away.
    fn unsynced(&self) -> bool;
    fn syncs(&self) -> u64;

    /// The server is up but holds no usable state yet (VR: still recovering). The liveness check
    /// uses it to tell a stall VR cannot avoid from a real one.
    fn lost_state(&self) -> bool {
        false
    }

    /// A crashed server whose disk keeps nothing it can rejoin with (VR: always).
    fn disk_lost(_d: &Self::Disk) -> bool {
        false
    }

    /// Protocol-specific state for the coverage map (None: nothing beyond the shared fields).
    fn coverage_extra(&self) -> Option<u8> {
        None
    }

    /// For a crashed server: (term, last index, snapshot index, syncs) from its disk.
    fn disk_summary(d: &Self::Disk) -> (Term, Index, Index, u64);

    /// For a crashed server: the log entry its disk damaged, if any.
    fn disk_damage(_d: &Self::Disk) -> Option<Index> {
        None
    }
}

impl Replica for Node {
    type Msg = crate::raft::message::Msg;
    type Disk = Storage;

    fn fresh_disk(_id: NodeId, initial: &[NodeId]) -> Storage {
        Storage::new(initial.to_vec())
    }
    fn boot(id: NodeId, cfg: &RaftConfig, disk: Storage, rng: Rng, now: u64) -> Node {
        Node::new(id, cfg, disk, rng, now)
    }
    fn crash(self, mode: DiskMode, rng: &mut Rng) -> Storage {
        let mut st = self.st;
        st.crash(mode, rng);
        st
    }
    fn tick(&mut self, now: u64) {
        Node::tick(self, now)
    }
    fn handle_message(&mut self, now: u64, env: Envelope) {
        Node::handle_message(self, now, env)
    }
    fn handle_client(&mut self, now: u64, req: ClientRequest) {
        Node::handle_client(self, now, req)
    }
    fn next_deadline(&self) -> u64 {
        Node::next_deadline(self)
    }
    fn take_outbox(&mut self) -> Vec<Output> {
        Node::take_outbox(self)
    }
    fn propose_config(&mut self, now: u64, change: ConfigChange) -> Result<Index, &'static str> {
        Node::propose_config(self, now, change)
    }
    fn transfer_leadership(&mut self, now: u64, target: NodeId) -> Result<(), &'static str> {
        Node::transfer_leadership(self, now, target)
    }
    fn role(&self) -> Role {
        self.role
    }
    fn term(&self) -> Term {
        Node::term(self)
    }
    fn commit(&self) -> Index {
        self.commit
    }
    fn applied(&self) -> Index {
        self.applied
    }
    fn last_index(&self) -> Index {
        self.log().last_index()
    }
    fn snap_index(&self) -> Index {
        self.log().snap_index
    }
    fn members(&self) -> &[NodeId] {
        &self.config
    }
    fn learner(&self) -> Option<NodeId> {
        Node::learner(self)
    }
    fn snap_installed(&self) -> bool {
        Node::snap_installed(self)
    }
    fn clock_step(&mut self, us: i64) {
        Node::clock_step(self, us)
    }
    fn quorum_sets(&self) -> Vec<Vec<NodeId>> {
        match &self.joint {
            Some((old, new)) => vec![old.clone(), new.clone()],
            None => vec![self.config.clone()],
        }
    }
    fn voted_for(&self) -> Option<NodeId> {
        Node::voted_for(self)
    }
    fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    fn unsynced(&self) -> bool {
        self.st.durable().log.last_index() < self.log().last_index()
    }
    fn syncs(&self) -> u64 {
        self.st.syncs
    }
    fn disk_damage(st: &Storage) -> Option<Index> {
        st.cur.damaged
    }
    fn disk_summary(st: &Storage) -> (Term, Index, Index, u64) {
        (
            st.cur.term,
            st.cur.log.last_index(),
            st.cur.log.snap_index,
            st.syncs,
        )
    }
}
