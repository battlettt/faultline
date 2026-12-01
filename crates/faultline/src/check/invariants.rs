//! Raft's safety properties, checked after every event.

use super::{Violation, ViolationKind};
use crate::{Index, NodeId, Term};
use std::collections::BTreeMap;

#[derive(Default, Clone, Debug)]
pub struct Invariants {
    leaders: BTreeMap<Term, NodeId>,
    applied: BTreeMap<Index, (Term, u64, NodeId)>,
    snapshots: BTreeMap<Index, (u64, NodeId)>,
    /// What the protocol calls a term ("term", "view", "ballot"); empty means "term".
    unit: &'static str,
}

impl Invariants {
    pub fn named(unit: &'static str) -> Invariants {
        Invariants {
            unit,
            ..Invariants::default()
        }
    }

    fn unit(&self) -> &'static str {
        if self.unit.is_empty() {
            "term"
        } else {
            self.unit
        }
    }

    /// Election Safety: at most one leader per term.
    pub fn leader(&mut self, now: u64, term: Term, node: NodeId) -> Option<Violation> {
        let first = *self.leaders.entry(term).or_insert(node);
        let unit = self.unit();
        (first != node).then(|| Violation {
            kind: ViolationKind::ElectionSafety,
            at_us: now,
            detail: format!("n{first} and n{node} were both leader in {unit} {term}"),
        })
    }

    /// State Machine Safety: every node applies the same entry at each index.
    pub fn applied(
        &mut self,
        now: u64,
        node: NodeId,
        index: Index,
        term: Term,
        digest: u64,
    ) -> Option<Violation> {
        let (t0, d0, n0) = *self.applied.entry(index).or_insert((term, digest, node));
        let unit = self.unit();
        (d0 != digest).then(|| Violation {
            kind: ViolationKind::StateMachineSafety,
            at_us: now,
            detail: format!(
                "n{n0} applied a {unit}-{t0} entry at index {index}, n{node} applied a different {unit}-{term} entry there"
            ),
        })
    }

    /// A snapshot as of `index` with state digest `state`: every one at that index must match.
    pub fn snapshot(
        &mut self,
        now: u64,
        node: NodeId,
        index: Index,
        state: u64,
    ) -> Option<Violation> {
        let (s0, n0) = *self.snapshots.entry(index).or_insert((state, node));
        (s0 != state).then(|| Violation {
            kind: ViolationKind::StateMachineSafety,
            at_us: now,
            detail: format!(
                "n{node} holds a snapshot at index {index} whose state differs from n{n0}'s"
            ),
        })
    }

    pub fn leaders_elected(&self) -> usize {
        self.leaders.len()
    }
}
