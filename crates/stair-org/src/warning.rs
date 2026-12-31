// SPDX-License-Identifier: Apache-2.0
//! Warnings computed from a table's kind and key, and its entry's spelling. Never stored
//! (PD-RW34).

use crate::TableEntryKind;

/// One warning a front end shows beside a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableWarning {
    /// An Operational table without a key: its lake copy only ever appends.
    NoKey,
    /// The entry names its dataset with the old spelling `schema` (P13.6 PD30).
    SchemaSpelling,
}

impl TableWarning {
    /// Stable machine name, also the `Stair-Warning` header value.
    pub fn code(self) -> &'static str {
        match self {
            Self::NoKey => "no_key",
            Self::SchemaSpelling => "schema_spelling",
        }
    }

    /// One line for a badge.
    pub fn message(self) -> &'static str {
        match self {
            Self::NoKey => "no key: lake copy is insert-only",
            Self::SchemaSpelling => "`schema` is the old spelling of `dataset`",
        }
    }

    /// What to do about it.
    pub fn hint(self) -> &'static str {
        match self {
            Self::NoKey => "declare a key to mirror updates and deletes",
            Self::SchemaSpelling => "rename the entry's `schema` field to `dataset`",
        }
    }
}

/// The warnings of a table of `kind` with `key_columns` key columns.
pub fn table_warnings(kind: TableEntryKind, key_columns: usize) -> Vec<TableWarning> {
    match (kind, key_columns) {
        (TableEntryKind::Operational, 0) => vec![TableWarning::NoKey],
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyless_warning_only_for_operational_without_key() {
        use TableEntryKind::{Lake, Operational};
        assert_eq!(table_warnings(Operational, 0), [TableWarning::NoKey]);
        assert!(table_warnings(Operational, 1).is_empty());
        assert!(table_warnings(Lake, 0).is_empty());
        assert!(table_warnings(Lake, 2).is_empty());
        let w = TableWarning::NoKey;
        assert_eq!(w.code(), "no_key");
        assert_eq!(w.message(), "no key: lake copy is insert-only");
        assert_eq!(w.hint(), "declare a key to mirror updates and deletes");
    }
}
