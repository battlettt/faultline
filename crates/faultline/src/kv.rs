//! The replicated state machine: a string map with client sessions for exactly-once retries.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Put { key: String, value: String },
    Append { key: String, value: String },
    Get { key: String },
}

impl Op {
    /// 0 put, 1 append, 2 get.
    pub fn kind_id(&self) -> u8 {
        match self {
            Op::Put { .. } => 0,
            Op::Append { .. } => 1,
            Op::Get { .. } => 2,
        }
    }

    pub fn key(&self) -> &str {
        match self {
            Op::Put { key, .. } | Op::Append { key, .. } | Op::Get { key } => key,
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
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Kv {
    data: BTreeMap<String, String>,
    /// Last applied `(seq, response)` per client.
    sessions: BTreeMap<u32, (u64, Response)>,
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
            Op::Put { key, value } => {
                self.data.insert(key.clone(), value.clone());
                Response::Done
            }
            Op::Append { key, value } => {
                let v = self.data.entry(key.clone()).or_default();
                if !v.is_empty() {
                    v.push(' ');
                }
                v.push_str(value);
                Response::Done
            }
            Op::Get { key } => Response::Value(self.data.get(key).cloned()),
        };
        self.sessions.insert(cmd.client, (cmd.seq, resp.clone()));
        resp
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
    fn without_dedup_a_retry_duplicates() {
        let mut kv = Kv::default();
        kv.apply(&append(1, 1, "a"), false);
        kv.apply(&append(1, 1, "a"), false);
        assert_eq!(kv.read("k").as_deref(), Some("a a"));
    }
}
