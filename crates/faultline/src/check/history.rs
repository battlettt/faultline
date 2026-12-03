use crate::kv::Mop;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpKind {
    Get,
    Put,
    Append,
    /// Writes `value` if the key holds `output`. Only imported histories have these.
    Cas,
    /// A compare-and-set that returned `fail`: proves the key did not hold `output`, leaves state
    /// unchanged. Only imported histories have these.
    CasFail,
}

/// One client operation as the client saw it: when it was invoked, when (if ever) it returned,
/// and what it returned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HOp {
    pub id: u32,
    pub client: u32,
    pub key: String,
    pub kind: OpKind,
    /// Written value for `Put`, `Append` and `Cas`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub value: Option<String>,
    /// Value a `Get` returned, the one a `Cas` replaced, or the one a `CasFail` did not find
    /// (`Some(None)`: the key was absent).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub output: Option<Option<String>>,
    pub call: u64,
    /// `None`: the client gave up, so the op may or may not have taken effect.
    pub ret: Option<u64>,
}

/// One list-append transaction as the client saw it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HTxn {
    pub id: u32,
    pub client: u32,
    pub mops: Vec<Mop>,
    /// One list per read, in order, when the transaction returned.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub results: Option<Vec<Vec<u32>>>,
    pub call: u64,
    /// `None`: the outcome is unknown; the transaction may or may not have committed.
    pub ret: Option<u64>,
    /// The client knows the transaction never took effect.
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub failed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct History {
    pub ops: Vec<HOp>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub txns: Vec<HTxn>,
}

impl History {
    pub fn keys(&self) -> Vec<String> {
        let mut k: Vec<String> = self.ops.iter().map(|o| o.key.clone()).collect();
        k.sort();
        k.dedup();
        k
    }

    pub fn completed(&self) -> usize {
        self.ops.iter().filter(|o| o.ret.is_some()).count()
            + self.txns.iter().filter(|t| t.ret.is_some()).count()
    }

    pub fn unknown(&self) -> usize {
        self.ops.iter().filter(|o| o.ret.is_none()).count()
            + self.txns.iter().filter(|t| t.ret.is_none()).count()
    }
}
