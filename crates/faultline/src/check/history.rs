use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpKind {
    Get,
    Put,
    Append,
}

/// One client operation as the client saw it: when it was invoked, when (if ever) it returned,
/// and what it returned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HOp {
    pub id: u32,
    pub client: u32,
    pub key: String,
    pub kind: OpKind,
    /// Written value for `Put` and `Append`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub value: Option<String>,
    /// Value a `Get` returned (`Some(None)` means the key was absent).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub output: Option<Option<String>>,
    pub call: u64,
    /// `None`: the client gave up, so the op may or may not have taken effect.
    pub ret: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct History {
    pub ops: Vec<HOp>,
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
    }

    pub fn unknown(&self) -> usize {
        self.ops.iter().filter(|o| o.ret.is_none()).count()
    }
}
