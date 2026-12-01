//! What the model checker needs from a replica on top of what the simulator needs: a canonical
//! encoding of everything that decides its future behaviour, with node ids renamed.

use crate::raft::message::Envelope;
use crate::raft::storage::Storage;
use crate::raft::{put, put_id, put_log, Node, Role};
use crate::replica::Replica;
use crate::NodeId;

pub trait Checkable:
    Replica<Disk: Clone + Send + Sync, Msg: Send + Sync> + Clone + Send + Sync
{
    /// Renaming the nodes maps a reachable state to a reachable state. False when node ids carry
    /// meaning (VR's primary is `members[view % n]`), so only the identity renaming is tried.
    const SYMMETRIC: bool;
    /// Name in traces: "term" or "view".
    const TERM: &'static str;
    /// Check Leader Completeness: a leader of term `t` holds every entry some node applied in
    /// a term before `t`. Off for Raft, so its v3 results stay comparable.
    const CHECK_COMPLETENESS: bool = false;

    /// Digest of the entry at `index`, if this node holds one there.
    fn entry_digest(&self, _index: crate::Index) -> Option<u64> {
        None
    }

    /// Every field that decides future behaviour in `timeless` mode, ids renamed through `perm`.
    fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>);
    fn encode_disk(d: &Self::Disk, perm: &[NodeId], out: &mut Vec<u8>);
    fn encode_msg(env: &Envelope<Self::Msg>, perm: &[NodeId], out: &mut Vec<u8>);
    /// A summary that does not depend on node names, used to order the renamings tried.
    fn signature(&self) -> [u64; 7];
    fn disk_signature(d: &Self::Disk) -> [u64; 7];

    /// What a restart does, in plain words.
    fn describe_restart(i: NodeId) -> String {
        format!("n{i} restarts from its disk")
    }

    /// What a timeout does, in plain words.
    fn describe_timeout(&self, i: NodeId) -> String {
        if self.role() == Role::Leader {
            format!(
                "n{i} (leader, {} {}) sends heartbeats",
                Self::TERM,
                self.term()
            )
        } else {
            format!(
                "n{i} times out and campaigns for {} {}",
                Self::TERM,
                self.term() + 1
            )
        }
    }
}

impl Checkable for Node {
    const SYMMETRIC: bool = true;
    const TERM: &'static str = "term";

    fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>) {
        Node::encode(self, perm, out)
    }
    fn encode_disk(st: &Storage, perm: &[NodeId], s: &mut Vec<u8>) {
        put(s, st.cur.term);
        put_id(s, perm, st.cur.voted_for);
        put_log(s, &st.cur.log);
        put(s, st.cur.snapshot.index);
    }
    fn encode_msg(env: &Envelope, perm: &[NodeId], out: &mut Vec<u8>) {
        env.encode(perm, out)
    }
    fn signature(&self) -> [u64; 7] {
        [
            2,
            self.role as u64,
            self.term(),
            self.commit,
            self.log().last_index(),
            self.applied,
            self.log().last_term(),
        ]
    }
    fn disk_signature(st: &Storage) -> [u64; 7] {
        [1, 0, st.cur.term, 0, st.cur.log.last_index(), 0, 0]
    }
}
