//! Optional, compact recording of a run for the lab's time-travel view.

use serde::ser::SerializeStruct;
use serde::Serialize;

/// Endpoint ids in recordings: servers are `0..nodes`, client `c` is `100 + c`.
pub const CLIENT_BASE: u32 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Fate {
    Delivered,
    Dropped,
    Partitioned,
    NodeDown,
    InFlight,
}

#[derive(Clone, Debug, Serialize)]
pub struct MsgRec {
    pub from: u32,
    pub to: u32,
    pub sent: u64,
    pub at: u64,
    pub kind: &'static str,
    pub text: String,
    pub fate: Fate,
    pub dup: bool,
}

/// What a node looks like from outside, compactly: `[up, role, term, commit, last, snap,
/// applied, voted_for, leader, config_bits]`. Role: 0 follower, 1 candidate, 2 leader.
/// `voted_for` and `leader` are -1 for none. `config_bits` has a bit per voter, and a leader's
/// learner at bit 16 + its id.
pub type NodeView = [i64; 10];

#[derive(Clone, Debug, Serialize)]
pub struct Step {
    pub t: u64,
    /// Value of the world's event counter after this step (for replaying to it).
    pub e: u64,
    pub kind: &'static str,
    pub text: String,
    /// Index into `msgs` for message events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msg: Option<u32>,
    /// Index into the history for client events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub op: Option<u32>,
    /// Only the nodes whose view changed in this step: `(node, view)`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<(u8, NodeView)>,
}

/// Serialized packed, column by column, for the lab: names are interned, times are deltas and
/// message text is left out (the lab reads it from the step that delivered or lost the message).
/// The lab unpacks it in `unpackRecording` (web/app.js).
#[derive(Clone, Debug, Default)]
pub struct Recording {
    pub initial: Vec<NodeView>,
    pub steps: Vec<Step>,
    pub msgs: Vec<MsgRec>,
    /// Working state while recording; not serialized.
    pub last: Vec<NodeView>,
}

#[derive(Serialize)]
struct PackedSteps<'a> {
    t: Vec<i64>,
    e: Vec<i64>,
    kinds: Vec<&'static str>,
    kind: Vec<usize>,
    text: Vec<&'a str>,
    msg: Vec<i64>,
    op: Vec<i64>,
    nodes: Vec<(usize, u8, NodeView)>,
}

#[derive(Serialize)]
struct PackedMsgs {
    from: Vec<u32>,
    to: Vec<u32>,
    sent: Vec<i64>,
    delay: Vec<i64>,
    kinds: Vec<&'static str>,
    kind: Vec<usize>,
    fates: [Fate; 5],
    fate: Vec<u8>,
    dup: Vec<usize>,
}

fn intern(names: &mut Vec<&'static str>, n: &'static str) -> usize {
    names.iter().position(|x| *x == n).unwrap_or_else(|| {
        names.push(n);
        names.len() - 1
    })
}

fn deltas(xs: impl Iterator<Item = u64>) -> Vec<i64> {
    let mut prev = 0i64;
    xs.map(|x| {
        let d = x as i64 - prev;
        prev = x as i64;
        d
    })
    .collect()
}

impl Serialize for Recording {
    fn serialize<S: serde::Serializer>(&self, ser: S) -> Result<S::Ok, S::Error> {
        let mut kinds = Vec::new();
        let step_kind: Vec<usize> = self
            .steps
            .iter()
            .map(|s| intern(&mut kinds, s.kind))
            .collect();
        let mut msg_kinds = Vec::new();
        let msg_kind: Vec<usize> = self
            .msgs
            .iter()
            .map(|m| intern(&mut msg_kinds, m.kind))
            .collect();
        let fate: Vec<u8> = self.msgs.iter().map(|m| m.fate as u8).collect();
        let none = |x: Option<u32>| x.map_or(-1, i64::from);
        let nodes: Vec<(usize, u8, NodeView)> = self
            .steps
            .iter()
            .enumerate()
            .flat_map(|(i, s)| s.nodes.iter().map(move |(n, v)| (i, *n, *v)))
            .collect();
        let steps = PackedSteps {
            t: deltas(self.steps.iter().map(|s| s.t)),
            e: deltas(self.steps.iter().map(|s| s.e)),
            kinds,
            kind: step_kind,
            text: self.steps.iter().map(|s| s.text.as_str()).collect(),
            msg: self.steps.iter().map(|s| none(s.msg)).collect(),
            op: self.steps.iter().map(|s| none(s.op)).collect(),
            nodes,
        };
        let msgs = PackedMsgs {
            from: self.msgs.iter().map(|m| m.from).collect(),
            to: self.msgs.iter().map(|m| m.to).collect(),
            sent: deltas(self.msgs.iter().map(|m| m.sent)),
            delay: self
                .msgs
                .iter()
                .map(|m| m.at as i64 - m.sent as i64)
                .collect(),
            kinds: msg_kinds,
            kind: msg_kind,
            fates: [
                Fate::Delivered,
                Fate::Dropped,
                Fate::Partitioned,
                Fate::NodeDown,
                Fate::InFlight,
            ],
            fate,
            dup: self
                .msgs
                .iter()
                .enumerate()
                .filter(|(_, m)| m.dup)
                .map(|(i, _)| i)
                .collect(),
        };
        let mut st = ser.serialize_struct("Recording", 3)?;
        st.serialize_field("initial", &self.initial)?;
        st.serialize_field("steps", &steps)?;
        st.serialize_field("msgs", &msgs)?;
        st.end()
    }
}

#[cfg(test)]
mod tests {
    use crate::scenario::{FaultProfile, Scenario};

    /// The packed form decodes back to every step and message (what web/app.js does).
    #[test]
    fn packed_recording_decodes_to_the_rows() {
        let sc = Scenario::random(5, &FaultProfile::default());
        let (_, rec) = crate::sim::run_recorded(&sc, 1_000);
        let v = serde_json::to_value(&rec).unwrap();
        let col = |o: &str, k: &str| -> Vec<i64> {
            v[o][k]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_i64().unwrap())
                .collect()
        };
        let sum = |d: Vec<i64>| -> Vec<u64> {
            d.iter()
                .scan(0i64, |a, x| {
                    *a += x;
                    Some(*a as u64)
                })
                .collect()
        };
        let kinds = v["steps"]["kinds"].as_array().unwrap();
        let t = sum(col("steps", "t"));
        let e = sum(col("steps", "e"));
        let kind = col("steps", "kind");
        let msg = col("steps", "msg");
        for (i, s) in rec.steps.iter().enumerate() {
            assert_eq!((t[i], e[i]), (s.t, s.e));
            assert_eq!(kinds[kind[i] as usize], s.kind);
            assert_eq!(v["steps"]["text"][i], s.text.as_str());
            assert_eq!(msg[i], s.msg.map_or(-1, i64::from));
        }
        let sent = sum(col("msgs", "sent"));
        let delay = col("msgs", "delay");
        let fates = v["msgs"]["fates"].as_array().unwrap();
        let fate = col("msgs", "fate");
        for (i, m) in rec.msgs.iter().enumerate() {
            assert_eq!(sent[i], m.sent);
            assert_eq!(sent[i] as i64 + delay[i], m.at as i64);
            assert_eq!(
                fates[fate[i] as usize],
                serde_json::to_value(m.fate).unwrap()
            );
        }
        assert!(rec.steps.len() > 1000 && rec.msgs.len() > 1000);
    }
}
