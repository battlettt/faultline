use crate::kv::{Command, Kv};
use crate::{Index, NodeId, Term};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum EntryData {
    /// Appended by every new leader so it can commit something in its own term.
    Noop,
    Cmd(Command),
    /// The full voter set after a single-server change.
    Config(Vec<NodeId>),
    /// Joint consensus C(old,new): until C(new) follows, elections and commits need a majority
    /// of `old` and a majority of `new` (`RaftConfig::joint`).
    Joint(Vec<NodeId>, Vec<NodeId>),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Entry {
    pub term: Term,
    pub data: EntryData,
    /// `digest()` of the above, computed once.
    dg: u64,
}

impl Entry {
    pub fn new(term: Term, data: EntryData) -> Entry {
        let mut e = Entry { term, data, dg: 0 };
        e.dg = e.compute_digest();
        e
    }

    /// A stable 64-bit digest of the entry, used by the State Machine Safety invariant and the
    /// model checker's state hash.
    pub fn digest(&self) -> u64 {
        self.dg
    }

    fn compute_digest(&self) -> u64 {
        let mut h = crate::sim::trace::Fnv::new();
        h.u64(self.term);
        match &self.data {
            EntryData::Noop => h.u8(0),
            EntryData::Cmd(c) => {
                h.u8(1);
                h.u64(c.client as u64);
                h.u64(c.seq);
                // Only with session expiry, so entries hash as before without it.
                if c.at > 0 {
                    h.u8(0xEE);
                    h.u64(c.at);
                }
                match &c.op {
                    crate::kv::Op::Put { key, value } => {
                        h.u8(0);
                        h.str(key);
                        h.str(value);
                    }
                    crate::kv::Op::Append { key, value } => {
                        h.u8(1);
                        h.str(key);
                        h.str(value);
                    }
                    crate::kv::Op::Get { key } => {
                        h.u8(2);
                        h.str(key);
                    }
                    crate::kv::Op::Txn { mops, cont } => {
                        h.u8(3);
                        h.u8(*cont as u8);
                        for m in mops {
                            match m {
                                crate::kv::Mop::Read { key } => {
                                    h.u8(0);
                                    h.str(key);
                                }
                                crate::kv::Mop::Append { key, value } => {
                                    h.u8(1);
                                    h.str(key);
                                    h.u64(*value as u64);
                                }
                                crate::kv::Mop::Fixed { key, list } => {
                                    h.u8(2);
                                    h.str(key);
                                    for v in list {
                                        h.u64(*v as u64);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            EntryData::Config(v) => {
                h.u8(2);
                for n in v {
                    h.u8(*n);
                }
            }
            EntryData::Joint(old, new) => {
                h.u8(3);
                h.u8(old.len() as u8);
                for n in old.iter().chain(new) {
                    h.u8(*n);
                }
            }
        }
        h.finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub index: Index,
    pub term: Term,
    pub kv: Kv,
    /// The voters at `index` (during joint consensus, old and new together).
    pub config: Vec<NodeId>,
    /// Set when `index` falls inside joint consensus: (old, new).
    pub joint: Option<(Vec<NodeId>, Vec<NodeId>)>,
}

/// The log after the last snapshot. Index `snap_index` is the snapshot's last included entry;
/// `entries[0]` is index `snap_index + 1`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Log {
    pub snap_index: Index,
    pub snap_term: Term,
    pub entries: Vec<Arc<Entry>>,
}

impl Log {
    pub fn new(snap_index: Index, snap_term: Term) -> Log {
        Log {
            snap_index,
            snap_term,
            entries: Vec::new(),
        }
    }

    pub fn last_index(&self) -> Index {
        self.snap_index + self.entries.len() as Index
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map_or(self.snap_term, |e| e.term)
    }

    /// Term of the entry at `i`, or `None` if it is compacted away or beyond the end.
    pub fn term_at(&self, i: Index) -> Option<Term> {
        if i == self.snap_index {
            Some(self.snap_term)
        } else {
            self.entry(i).map(|e| e.term)
        }
    }

    pub fn entry(&self, i: Index) -> Option<&Arc<Entry>> {
        if i <= self.snap_index {
            return None;
        }
        self.entries.get((i - self.snap_index - 1) as usize)
    }

    pub fn push(&mut self, e: Arc<Entry>) -> Index {
        self.entries.push(e);
        self.last_index()
    }

    /// Remove every entry at index `i` and above. `i` must be above the snapshot.
    pub fn truncate_from(&mut self, i: Index) {
        debug_assert!(i > self.snap_index);
        self.entries.truncate((i - self.snap_index - 1) as usize);
    }

    /// Drop entries up to and including `i`, which becomes the new snapshot point.
    pub fn compact_to(&mut self, i: Index, term: Term) {
        if i <= self.snap_index {
            return;
        }
        let n = ((i - self.snap_index) as usize).min(self.entries.len());
        self.entries.drain(..n);
        self.snap_index = i;
        self.snap_term = term;
    }

    pub fn slice(&self, from: Index, max: usize) -> Vec<Arc<Entry>> {
        if from <= self.snap_index {
            return Vec::new();
        }
        let start = (from - self.snap_index - 1) as usize;
        if start >= self.entries.len() {
            return Vec::new();
        }
        let end = (start + max).min(self.entries.len());
        self.entries[start..end].to_vec()
    }

    /// First index holding an entry of `term` (conflict hint for fast back-off).
    pub fn first_index_of_term(&self, term: Term) -> Index {
        let mut first = None;
        for (k, e) in self.entries.iter().enumerate().rev() {
            if e.term == term {
                first = Some(self.snap_index + 1 + k as Index);
            } else if e.term < term {
                break;
            }
        }
        first.unwrap_or(self.snap_index + 1)
    }

    pub fn last_index_of_term(&self, term: Term) -> Option<Index> {
        for (k, e) in self.entries.iter().enumerate().rev() {
            if e.term == term {
                return Some(self.snap_index + 1 + k as Index);
            }
            if e.term < term {
                return None;
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(term: Term) -> Arc<Entry> {
        Arc::new(Entry::new(term, EntryData::Noop))
    }

    #[test]
    fn indexes_survive_compaction() {
        let mut l = Log::new(0, 0);
        for t in [1, 1, 2, 2, 3] {
            l.push(e(t));
        }
        assert_eq!(l.last_index(), 5);
        l.compact_to(2, 1);
        assert_eq!(l.term_at(2), Some(1));
        assert_eq!(l.term_at(1), None);
        assert_eq!(l.term_at(3), Some(2));
        assert_eq!(l.first_index_of_term(2), 3);
        assert_eq!(l.last_index_of_term(2), Some(4));
        assert_eq!(l.slice(4, 10).len(), 2);
        l.truncate_from(4);
        assert_eq!(l.last_index(), 3);
    }
}
