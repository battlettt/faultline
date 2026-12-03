//! Viewstamped Replication messages (Liskov and Cowling, "Viewstamped Replication Revisited",
//! 2012). Requests, replies and the client table are shared with Raft.

use crate::kv::Kv;
use crate::raft::log::Entry;
use crate::Term;
use std::sync::Arc;

/// A replica's log suffix (ops after its snapshot), shared between messages without copying.
pub type VrLog = Arc<Vec<Arc<Entry>>>;
/// Optional snapshot carried alongside a log suffix: `(last_included_op, kv_state)`.
pub type SnapKv = Option<(u64, Arc<Kv>)>;

#[derive(Clone, Debug)]
pub enum Msg {
    /// Primary to backups: entries from op `start` on (possibly none, as a heartbeat), and the
    /// commit number.
    Prepare {
        view: u64,
        start: u64,
        entries: Vec<Arc<Entry>>,
        commit: u64,
    },
    /// Primary to a lagging backup whose next needed op has already been compacted: the primary's
    /// snapshot plus every entry after it.
    Snap {
        view: u64,
        snap: u64,
        kv: Arc<Kv>,
        entries: VrLog,
        commit: u64,
    },
    /// Backup to primary: it holds every op up to `op`.
    PrepareOk {
        view: u64,
        op: u64,
    },
    StartViewChange {
        view: u64,
    },
    /// To the new primary: this replica's snapshot (if compacted), log suffix, and the last view
    /// in which it was normal.
    DoViewChange {
        view: u64,
        snap: SnapKv,
        log: VrLog,
        last_normal: u64,
        commit: u64,
    },
    StartView {
        view: u64,
        snap: SnapKv,
        log: VrLog,
        commit: u64,
    },
    /// A restarted replica, which has lost its state, asks to recover.
    Recovery {
        nonce: u64,
    },
    /// Only the primary includes its state (snapshot, log suffix, commit).
    RecoveryResponse {
        view: u64,
        nonce: u64,
        state: Option<(SnapKv, VrLog, u64)>,
    },
}

impl crate::replica::WireMsg for Msg {
    fn kind(&self) -> &'static str {
        match self {
            Msg::Prepare { .. } => "prepare",
            Msg::Snap { .. } => "snap",
            Msg::PrepareOk { .. } => "prepare_ok",
            Msg::StartViewChange { .. } => "start_view_change",
            Msg::DoViewChange { .. } => "do_view_change",
            Msg::StartView { .. } => "start_view",
            Msg::Recovery { .. } => "recovery",
            Msg::RecoveryResponse { .. } => "recovery_response",
        }
    }

    fn term(&self) -> Term {
        match self {
            Msg::Prepare { view, .. }
            | Msg::Snap { view, .. }
            | Msg::PrepareOk { view, .. }
            | Msg::StartViewChange { view }
            | Msg::DoViewChange { view, .. }
            | Msg::StartView { view, .. }
            | Msg::RecoveryResponse { view, .. } => *view,
            Msg::Recovery { .. } => 0,
        }
    }

    fn describe(&self) -> String {
        let total =
            |snap: &SnapKv, log: &VrLog| snap.as_ref().map_or(0, |(s, _)| *s) + log.len() as u64;
        match self {
            Msg::Prepare {
                view,
                start,
                entries,
                commit,
            } => {
                if entries.is_empty() {
                    format!("Commit v{view} commit {commit}")
                } else {
                    format!(
                        "Prepare v{view} [{}..{}] commit {commit}",
                        start,
                        start + entries.len() as u64 - 1
                    )
                }
            }
            Msg::Snap {
                view,
                snap,
                entries,
                commit,
                ..
            } => format!(
                "Snap v{view} snap {snap} op {} commit {commit}",
                snap + entries.len() as u64
            ),
            Msg::PrepareOk { view, op } => format!("PrepareOk v{view} op {op}"),
            Msg::StartViewChange { view } => format!("StartViewChange v{view}"),
            Msg::DoViewChange {
                view,
                snap,
                log,
                last_normal,
                commit,
            } => format!(
                "DoViewChange v{view} op {} normal in v{last_normal} commit {commit}",
                total(snap, log)
            ),
            Msg::StartView {
                view,
                snap,
                log,
                commit,
            } => format!("StartView v{view} op {} commit {commit}", total(snap, log)),
            Msg::Recovery { nonce } => format!("Recovery nonce {nonce:x}"),
            Msg::RecoveryResponse { view, state, .. } => match state {
                Some((snap, log, commit)) => {
                    format!(
                        "RecoveryResponse v{view} op {} commit {commit}",
                        total(snap, log)
                    )
                }
                None => format!("RecoveryResponse v{view}"),
            },
        }
    }
}
