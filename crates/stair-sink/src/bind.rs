// SPDX-License-Identifier: Apache-2.0
//! Per-table key binding for the pump. Batch keeps [`crate::KeySpec`].

use std::collections::BTreeMap;

use stair_bridge::{ColumnName, ObjectName};

/// Column the Parse path stamps on every row.
pub(crate) const RECORD_ID: &str = "_record_id";

/// How a table's rows are keyed. The pump never has "no key".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Key {
    /// Upsert on these declared columns.
    Columns(Vec<ColumnName>),
    /// Insert once on `_record_id`; a replay does nothing.
    RecordId,
}

/// What a tombstone on this table's topic does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnTombstone {
    /// `DELETE` by the decoded Kafka key.
    Delete,
    /// Park the tombstone. This is the worker default.
    #[default]
    DeadLetter,
}

/// One table's binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    /// Key that decides conflict handling.
    pub key: Key,
    /// Tombstone policy. [`OnTombstone::DeadLetter`] until a delete topic is declared.
    pub on_tombstone: OnTombstone,
}

impl Binding {
    /// Columns that enforce this binding's replay key.
    pub fn key_columns(&self) -> Vec<ColumnName> {
        match &self.key {
            Key::Columns(columns) => columns.clone(),
            Key::RecordId => vec![ColumnName::new(RECORD_ID)],
        }
    }
}

/// Bindings by table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bindings(BTreeMap<ObjectName, Binding>);

impl Bindings {
    /// All declared table bindings.
    pub fn iter(&self) -> impl Iterator<Item = (&ObjectName, &Binding)> {
        self.0.iter()
    }

    /// Collect `entries`. A repeated table keeps the last binding.
    pub fn new(entries: impl IntoIterator<Item = (ObjectName, Binding)>) -> Self {
        Self(entries.into_iter().collect())
    }

    /// Binding for `table`, if declared.
    #[must_use]
    pub fn get(&self, table: &ObjectName) -> Option<&Binding> {
        self.0.get(table)
    }

    /// The one table a tombstone deletes from.
    ///
    /// Set only when the topic feeds exactly one [`OnTombstone::Delete`] table.
    /// `None` makes every tombstone a bad row.
    #[must_use]
    pub fn delete_target(&self) -> Option<&ObjectName> {
        let mut found = None;
        for (name, binding) in &self.0 {
            if binding.on_tombstone != OnTombstone::Delete {
                continue;
            }
            if found.is_some() {
                return None;
            }
            found = Some(name);
        }
        found
    }
}
