// SPDX-License-Identifier: Apache-2.0
/// Which half of a table's CDC history a record belongs to (P12.38 D-CDC2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PositionClass {
    /// The initial copy. Sorts before every change at the same LSN (CDC-L3).
    Copy,
    Change,
}

/// Source commit LSN, class, and zero-based ordinal. The derived order is the CDC-L3 order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourcePosition {
    pub lsn: u64,
    pub class: PositionClass,
    pub ordinal: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(lsn: u64, class: PositionClass, ordinal: u64) -> SourcePosition {
        SourcePosition {
            lsn,
            class,
            ordinal,
        }
    }

    #[test]
    fn copy_sorts_first_and_lsn_dominates() {
        assert!(at(5, PositionClass::Copy, 9) < at(5, PositionClass::Change, 0));
        assert!(at(5, PositionClass::Change, 0) < at(6, PositionClass::Copy, 0));
        assert!(at(5, PositionClass::Change, 0) < at(5, PositionClass::Change, 1));
    }
}
