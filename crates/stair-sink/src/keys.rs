// SPDX-License-Identifier: Apache-2.0
//! Explicit upsert key. Never inferred from column names.

use stair_bridge::ColumnName;

/// Caller-supplied key. [`KeySpec::None`] is append-only.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub enum KeySpec {
    /// No `PRIMARY KEY`, no `ON CONFLICT`.
    #[default]
    None,
    /// Named columns that must all exist on the planned table.
    Columns(Vec<ColumnName>),
}

/// Key resolved against a plan's columns.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum UpsertKey {
    /// Append-only.
    None,
    /// Columns present on the planned table, in caller order.
    Columns(Vec<ColumnName>),
}

impl UpsertKey {
    /// Key columns; empty when append-only.
    #[must_use]
    pub fn as_columns(&self) -> &[ColumnName] {
        match self {
            Self::None => &[],
            Self::Columns(cols) => cols,
        }
    }
}

/// Resolve `spec` against `columns`.
///
/// # Errors
///
/// Returns the missing column when a [`KeySpec::Columns`] entry is not in
/// `columns`. Never narrows the key silently.
pub(crate) fn resolve_key(
    spec: &KeySpec,
    columns: &[stair_bridge::LogicalColumn],
) -> Result<UpsertKey, ColumnName> {
    match spec {
        KeySpec::None => Ok(UpsertKey::None),
        KeySpec::Columns(names) => {
            for name in names {
                if !columns.iter().any(|c| c.name == *name) {
                    return Err(name.clone());
                }
            }
            Ok(UpsertKey::Columns(names.clone()))
        }
    }
}

#[cfg(test)]
mod tests {
    use stair_bridge::{ColumnName, LogicalColumn, LogicalType};

    use super::*;

    fn col(name: &str, ty: LogicalType) -> LogicalColumn {
        LogicalColumn::new(ColumnName::new(name), ty)
    }

    #[test]
    fn none_is_append_only_even_when_ts_and_machine_id_exist() {
        let columns = [
            col("ts", LogicalType::Timestamptz),
            col("machine_id", LogicalType::Varchar),
            col("org_id", LogicalType::Varchar),
        ];
        let key = resolve_key(&KeySpec::None, &columns).expect("none");
        assert_eq!(key, UpsertKey::None);
        assert!(key.as_columns().is_empty());
    }

    #[test]
    fn explicit_columns_resolve_in_caller_order() {
        let columns = [
            col("ts", LogicalType::Timestamptz),
            col("id", LogicalType::BigInt),
        ];
        let spec = KeySpec::Columns(vec![ColumnName::new("id")]);
        let key = resolve_key(&spec, &columns).expect("id present");
        assert_eq!(key, UpsertKey::Columns(vec![ColumnName::new("id")]));
    }

    #[test]
    fn key_column_absent_from_plan_is_an_error() {
        let columns = [col("ts", LogicalType::Timestamptz)];
        let spec = KeySpec::Columns(vec![ColumnName::new("id")]);
        let err = resolve_key(&spec, &columns).expect_err("missing id");
        assert_eq!(err.as_str(), "id");
    }

    #[test]
    fn default_key_spec_is_none() {
        assert_eq!(KeySpec::default(), KeySpec::None);
    }
}
