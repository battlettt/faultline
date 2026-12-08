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
    /// A replica that executed a reconfiguration, to every member of the new epoch: the log up to
    /// and including the reconfiguration op, all of it committed. `view` is the epoch's first view.
    StartEpoch {
        view: u64,
        log: VrLog,
        commit: u64,
    },
    /// A member of the new epoch, back to a replica that sent it StartEpoch.
    EpochStarted {
        view: u64,
    },
}

/// Views carry their epoch in the top 32 bits, so a later epoch's views sort after every view of
/// an earlier one, whatever view changes the old group still runs.
pub const EPOCH: u64 = 1 << 32;

pub fn epoch_of(view: u64) -> u64 {
    view >> 32
}

/// `v3` in the first epoch, `e1.v0` after it.
pub fn show_view(view: u64) -> String {
    match epoch_of(view) {
        0 => format!("v{view}"),
        e => format!("e{e}.v{}", view & (EPOCH - 1)),
    }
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
            Msg::StartEpoch { .. } => "start_epoch",
            Msg::EpochStarted { .. } => "epoch_started",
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
            | Msg::RecoveryResponse { view, .. }
            | Msg::StartEpoch { view, .. }
            | Msg::EpochStarted { view } => *view,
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
                    format!("Commit {} commit {commit}", show_view(*view))
                } else {
                    format!(
                        "Prepare {} [{}..{}] commit {commit}",
                        show_view(*view),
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
                "Snap {} snap {snap} op {} commit {commit}",
                show_view(*view),
                snap + entries.len() as u64
            ),
            Msg::PrepareOk { view, op } => format!("PrepareOk {} op {op}", show_view(*view)),
            Msg::StartViewChange { view } => format!("StartViewChange {}", show_view(*view)),
            Msg::DoViewChange {
                view,
                snap,
                log,
                last_normal,
                commit,
            } => format!(
                "DoViewChange {} op {} normal in {} commit {commit}",
                show_view(*view),
                total(snap, log),
                show_view(*last_normal)
            ),
            Msg::StartView {
                view,
                snap,
                log,
                commit,
            } => format!(
                "StartView {} op {} commit {commit}",
                show_view(*view),
                total(snap, log)
            ),
            Msg::Recovery { nonce } => format!("Recovery nonce {nonce:x}"),
            Msg::RecoveryResponse { view, state, .. } => match state {
                Some((snap, log, commit)) => {
                    format!(
                        "RecoveryResponse {} op {} commit {commit}",
                        show_view(*view),
                        total(snap, log)
                    )
                }
                None => format!("RecoveryResponse {}", show_view(*view)),
            },
            Msg::StartEpoch { view, log, commit } => format!(
                "StartEpoch {} op {} commit {commit}",
                show_view(*view),
                log.len()
            ),
            Msg::EpochStarted { view } => format!("EpochStarted {}", show_view(*view)),
        }
    }
}
