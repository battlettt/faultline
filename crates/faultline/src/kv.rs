//! The replicated state machine: a string map with client sessions for exactly-once retries.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Put {
        key: String,
        value: String,
    },
    Append {
        key: String,
        value: String,
    },
    Get {
        key: String,
    },
    /// A list-append transaction, applied atomically at one log index. `cont` marks a later part
    /// of a transaction that the `TxnSplitApply` bug logged as several entries.
    Txn {
        mops: Vec<Mop>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        cont: bool,
    },
}

/// One step of a transaction. Values are lists of integers stored under string keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "f", rename_all = "snake_case")]
pub enum Mop {
    Read {
        key: String,
    },
    Append {
        key: String,
        value: u32,
    },
    /// A read whose result was fixed before the transaction was logged. Only the
    /// `TxnReadAtReceipt` bug produces it.
    Fixed {
        key: String,
        list: Vec<u32>,
    },
}

impl Mop {
    pub fn key(&self) -> &str {
        match self {
            Mop::Read { key } | Mop::Append { key, .. } | Mop::Fixed { key, .. } => key,
        }
    }

    pub fn is_read(&self) -> bool {
        !matches!(self, Mop::Append { .. })
    }
}

impl Op {
    /// 0 put, 1 append, 2 get.
    pub fn kind_id(&self) -> u8 {
        match self {
            Op::Put { .. } => 0,
            Op::Append { .. } => 1,
            Op::Get { .. } => 2,
            Op::Txn { .. } => 3,
        }
    }

    /// The key of a single-key op; a transaction reports its first key.
    pub fn key(&self) -> &str {
        match self {
            Op::Put { key, .. } | Op::Append { key, .. } | Op::Get { key } => key,
            Op::Txn { mops, .. } => mops.first().map_or("", Mop::key),
        }
    }

    pub fn is_read(&self) -> bool {
        matches!(self, Op::Get { .. })
    }
}

/// A client command. `(client, seq)` identifies it across retries.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Command {
    pub client: u32,
    pub seq: u64,
    pub op: Op,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Response {
    Done,
    Value(Option<String>),
    /// One list per read in the transaction, in order.
    Txn(Vec<Vec<u32>>),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Kv {
    /// Copy on write: snapshots, crashed disks and the model checker's states share one copy
    /// until a command changes it. Hashes and compares as the map itself.
    data: Arc<BTreeMap<String, String>>,
    /// Last applied `(seq, response)` per client.
    sessions: Arc<BTreeMap<u32, (u64, Response)>>,
}

impl Kv {
    /// Apply a command. With `dedup` on, a command whose `seq` is not newer than the client's
    /// last applied one returns the cached response and changes nothing.
    pub fn apply(&mut self, cmd: &Command, dedup: bool) -> Response {
        if dedup {
            if let Some((seq, resp)) = self.sessions.get(&cmd.client) {
                if cmd.seq <= *seq {
                    return resp.clone();
                }
            }
        }
        let resp = match &cmd.op {
            Op::Txn { mops, cont } => {
                let mut reads = match (cont, self.sessions.get(&cmd.client)) {
                    (true, Some((_, Response::Txn(prev)))) => prev.clone(),
                    _ => Vec::new(),
                };
                for m in mops {
                    match m {
                        Mop::Read { key } => reads.push(self.list(key)),
                        Mop::Fixed { list, .. } => reads.push(list.clone()),
                        Mop::Append { key, value } => {
                            let v = Arc::make_mut(&mut self.data)
                                .entry(key.clone())
                                .or_default();
                            if !v.is_empty() {
                                v.push(' ');
                            }
                            v.push_str(&value.to_string());
                        }
                    }
                }
                Response::Txn(reads)
            }
            Op::Put { key, value } => {
                Arc::make_mut(&mut self.data).insert(key.clone(), value.clone());
                Response::Done
            }
            Op::Append { key, value } => {
                let v = Arc::make_mut(&mut self.data)
                    .entry(key.clone())
                    .or_default();
                if !v.is_empty() {
                    v.push(' ');
                }
                v.push_str(value);
                Response::Done
            }
            Op::Get { key } => Response::Value(self.data.get(key).cloned()),
        };
        Arc::make_mut(&mut self.sessions).insert(cmd.client, (cmd.seq, resp.clone()));
        resp
    }

    /// A key's value as a list of integers (empty when absent).
    pub fn list(&self, key: &str) -> Vec<u32> {
        self.data.get(key).map_or_else(Vec::new, |v| {
            v.split(' ').filter_map(|x| x.parse().ok()).collect()
        })
    }

    pub fn read(&self, key: &str) -> Option<String> {
        self.data.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn entries(&self) -> impl Iterator<Item = (&String, &String)> {
        self.data.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn append(client: u32, seq: u64, v: &str) -> Command {
        Command {
            client,
            seq,
            op: Op::Append {
                key: "k".into(),
                value: v.into(),
            },
        }
    }

    #[test]
    fn retried_command_is_applied_once() {
        let mut kv = Kv::default();
        kv.apply(&append(1, 1, "a"), true);
        kv.apply(&append(1, 1, "a"), true);
        kv.apply(&append(1, 2, "b"), true);
        assert_eq!(kv.read("k").as_deref(), Some("a b"));
    }

    #[test]
    fn txn_is_atomic_and_sees_own_writes() {
        let mut kv = Kv::default();
        let txn = |seq, mops| Command {
            client: 1,
            seq,
            op: Op::Txn { mops, cont: false },
        };
        let r = kv.apply(
            &txn(
                1,
                vec![
                    Mop::Append {
                        key: "x".into(),
                        value: 1,
                    },
                    Mop::Read { key: "x".into() },
                    Mop::Read { key: "y".into() },
                ],
            ),
            true,
        );
        assert_eq!(r, Response::Txn(vec![vec![1], vec![]]));
        let r = kv.apply(
            &txn(
                2,
                vec![
                    Mop::Append {
                        key: "x".into(),
                        value: 2,
                    },
                    Mop::Read { key: "x".into() },
                ],
            ),
            true,
        );
        assert_eq!(r, Response::Txn(vec![vec![1, 2]]));
        // A retry returns the cached reads and appends nothing.
        let again = kv.apply(
            &txn(
                2,
                vec![Mop::Append {
                    key: "x".into(),
                    value: 2,
                }],
            ),
            true,
        );
        assert_eq!(again, Response::Txn(vec![vec![1, 2]]));
        assert_eq!(kv.list("x"), vec![1, 2]);
    }

    #[test]
    fn without_dedup_a_retry_duplicates() {
        let mut kv = Kv::default();
        kv.apply(&append(1, 1, "a"), false);
        kv.apply(&append(1, 1, "a"), false);
        assert_eq!(kv.read("k").as_deref(), Some("a a"));
    }
}
