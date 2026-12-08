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

    /// A term as traces print it.
    fn show_term(t: crate::Term) -> String {
        t.to_string()
    }

    /// The sequence number of the newest client write this node has applied to key `k` (the
    /// model checker's writes are `put k=v<seq>`), or 0. Session dedup ignores a write older
    /// than the client's last one, so this only grows, and a read must never return less than
    /// the largest such number any node had reached when the read began.
    fn write_seen(&self) -> u64 {
        0
    }

    /// The heartbeat round a message carries (0 if none). Part of the state once reads are on.
    fn msg_round(_env: &Envelope<Self::Msg>) -> u64 {
        0
    }

    /// This node's heartbeat round counter.
    fn round(&self) -> u64 {
        0
    }

    /// Digest of the entry at `index`, if this node holds one there.
    fn entry_digest(&self, _index: crate::Index) -> Option<u64> {
        None
    }

    /// The leader-completeness check covers a leader's log up to here.
    fn complete_to(&self) -> crate::Index {
        crate::Index::MAX
    }

    /// Every field that decides future behaviour in `timeless` mode, ids renamed through `perm`.
    fn encode(&self, perm: &[NodeId], out: &mut Vec<u8>);
    fn encode_disk(d: &Self::Disk, perm: &[NodeId], out: &mut Vec<u8>);
    fn encode_msg(env: &Envelope<Self::Msg>, perm: &[NodeId], out: &mut Vec<u8>);
    /// Log indexes a corrupting disk fault could damage on this crashed server (none: the
    /// protocol has no such fault).
    fn damageable(_d: &Self::Disk) -> std::ops::Range<u64> {
        0..0
    }
    fn damage(_d: &mut Self::Disk, _i: u64) {}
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
        // Only when set, so states without corruption hash as before.
        if let Some(i) = st.cur.damaged {
            s.push(0xF5);
            put(s, i);
        }
        if let Some(t) = st.cur.repair_term {
            s.push(0xF6);
            put(s, t);
        }
    }
    fn damageable(st: &Storage) -> std::ops::Range<u64> {
        if st.cur.damaged.is_some() {
            return 0..0;
        }
        st.cur.log.snap_index + 1..st.cur.log.last_index() + 1
    }
    fn damage(st: &mut Storage, i: u64) {
        st.cur.damaged = Some(i);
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
    fn write_seen(&self) -> u64 {
        written_seq(self.kv.read("k").as_deref())
    }
    fn msg_round(env: &Envelope) -> u64 {
        use crate::raft::message::Msg;
        match &env.msg {
            Msg::Append { round, .. }
            | Msg::AppendResp { round, .. }
            | Msg::Snap { round, .. }
            | Msg::SnapResp { round, .. } => *round,
            _ => 0,
        }
    }
    fn round(&self) -> u64 {
        Node::round(self)
    }
}

/// `v<seq>` to `seq`; nothing written is 0.
pub fn written_seq(v: Option<&str>) -> u64 {
    v.and_then(|v| v.strip_prefix('v'))
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}
