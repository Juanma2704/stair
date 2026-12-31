// SPDX-License-Identifier: Apache-2.0
//! Local pending set. Bounded by the assignment size.

use std::collections::{BTreeMap, BTreeSet};

use stair_log::{Partition, Position};

/// The boundary after the last record whose `handle` returned `Ok`, per partition, and which
/// partitions moved since the last successful `flush`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pending {
    next: BTreeMap<Partition, Position>,
    touched: BTreeSet<Partition>,
    stored: u32,
}

impl Pending {
    /// Empty set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record `next` after `handle` returned `Ok`, and only then.
    pub fn store(&mut self, partition: Partition, next: Position) {
        self.next.insert(partition, next);
        self.touched.insert(partition);
        self.stored = self.stored.saturating_add(1);
    }

    /// The boundary after the last handled record of `partition`, since the loop started.
    #[must_use]
    pub fn next_of(&self, partition: Partition) -> Option<&Position> {
        self.next.get(&partition)
    }

    /// Boundaries of the partitions that moved since the last successful `flush`.
    #[must_use]
    pub fn touched_next(&self) -> Vec<(Partition, Position)> {
        self.touched
            .iter()
            .filter_map(|partition| Some((*partition, self.next.get(partition)?.clone())))
            .collect()
    }

    /// Forget which partitions moved. Call only after a successful `flush`; `next_of` keeps
    /// answering, so a reopen never rewinds.
    pub fn clear_touched(&mut self) {
        self.touched.clear();
        self.stored = 0;
    }

    /// Stores since the last successful `flush`: the count trigger.
    #[must_use]
    pub fn stored_since_flush(&self) -> u32 {
        self.stored
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn at(n: u8) -> Position {
        Position::new(Bytes::from_static(b"i"), Bytes::from(vec![n]), Bytes::new()).unwrap()
    }

    #[test]
    fn store_keeps_the_last_boundary_and_counts() {
        let mut pending = Pending::new();
        let p = Partition::new(0);
        pending.store(p, at(1));
        pending.store(p, at(2));
        assert_eq!(pending.next_of(p), Some(&at(2)));
        assert_eq!(pending.touched_next(), vec![(p, at(2))]);
        assert_eq!(pending.stored_since_flush(), 2);
    }

    #[test]
    fn clear_touched_keeps_next_for_a_reopen_and_resets_the_count() {
        let mut pending = Pending::new();
        let p = Partition::new(1);
        pending.store(p, at(5));
        pending.clear_touched();
        assert!(pending.touched_next().is_empty());
        assert_eq!(pending.stored_since_flush(), 0);
        assert_eq!(pending.next_of(p), Some(&at(5)), "a reopen starts here");
    }

    #[test]
    fn a_partition_never_stored_has_no_next() {
        assert_eq!(Pending::new().next_of(Partition::new(3)), None);
    }
}
