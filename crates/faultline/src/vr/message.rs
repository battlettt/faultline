//! Viewstamped Replication messages (Liskov and Cowling, "Viewstamped Replication Revisited",
//! 2012). Requests, replies and the client table are shared with Raft.

use crate::raft::log::Entry;
use crate::Term;
use std::sync::Arc;

/// A replica's log, shared between messages without copying.
pub type VrLog = Arc<Vec<Arc<Entry>>>;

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
    /// Backup to primary: it holds every op up to `op`.
    PrepareOk {
        view: u64,
        op: u64,
    },
    StartViewChange {
        view: u64,
    },
    /// To the new primary: this replica's log and the last view in which it was normal.
    DoViewChange {
        view: u64,
        log: VrLog,
        last_normal: u64,
        commit: u64,
    },
    StartView {
        view: u64,
        log: VrLog,
        commit: u64,
    },
    /// A restarted replica, which has lost its state, asks to recover.
    Recovery {
        nonce: u64,
    },
    /// Only the primary includes its log.
    RecoveryResponse {
        view: u64,
        nonce: u64,
        state: Option<(VrLog, u64)>,
    },
}

impl crate::replica::WireMsg for Msg {
    fn kind(&self) -> &'static str {
        match self {
            Msg::Prepare { .. } => "prepare",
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
            | Msg::PrepareOk { view, .. }
            | Msg::StartViewChange { view }
            | Msg::DoViewChange { view, .. }
            | Msg::StartView { view, .. }
            | Msg::RecoveryResponse { view, .. } => *view,
            Msg::Recovery { .. } => 0,
        }
    }

    fn describe(&self) -> String {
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
            Msg::PrepareOk { view, op } => format!("PrepareOk v{view} op {op}"),
            Msg::StartViewChange { view } => format!("StartViewChange v{view}"),
            Msg::DoViewChange {
                view,
                log,
                last_normal,
                commit,
            } => format!(
                "DoViewChange v{view} op {} normal in v{last_normal} commit {commit}",
                log.len()
            ),
            Msg::StartView { view, log, commit } => {
                format!("StartView v{view} op {} commit {commit}", log.len())
            }
            Msg::Recovery { nonce } => format!("Recovery nonce {nonce:x}"),
            Msg::RecoveryResponse { view, state, .. } => match state {
                Some((log, commit)) => {
                    format!("RecoveryResponse v{view} op {} commit {commit}", log.len())
                }
                None => format!("RecoveryResponse v{view}"),
            },
        }
    }
}
