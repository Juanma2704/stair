// SPDX-License-Identifier: Apache-2.0
//! Schema classify + per-table HOLD. No I/O.

use std::collections::HashMap;
use std::fmt;

use stair_bridge::{ColumnName, DiscoveredColumn, LogicalColumn, LogicalType, ObjectName};

/// Kind of difference between known columns and an incoming plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SchemaChange {
    /// Incoming columns are a compatible subset (or equal).
    None,
    /// Unknown column names.
    Additive,
    /// `Integer` meets `BigInt` data (D-CY4). The only widening.
    Widening,
    /// Anything else, including ambiguity.
    Breaking,
}

/// Add / widen / hold knobs. Defaults match Python `SchemaPolicyConfig`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchemaPolicy {
    /// Issue `ADD COLUMN` for [`SchemaChange::Additive`].
    pub auto_add_columns: bool,
    /// Record a per-table HOLD on [`SchemaChange::Breaking`].
    pub hold_on_breaking: bool,
    /// The controller created the relation: the flusher discovers it once,
    /// never runs DDL, and a missing relation or differing columns end the task.
    pub provisioned: bool,
}

impl Default for SchemaPolicy {
    fn default() -> Self {
        Self {
            auto_add_columns: true,
            hold_on_breaking: true,
            provisioned: false,
        }
    }
}

/// Column/type-only description of a classified change. Never a row value.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct SchemaDiff {
    /// Columns to add.
    pub added: Vec<LogicalColumn>,
    /// Columns to widen (incoming type).
    pub widened: Vec<LogicalColumn>,
    /// Incompatible type pairs.
    pub breaking: Vec<ColumnMismatch>,
}

impl SchemaDiff {
    /// No added, widened, or breaking columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.widened.is_empty() && self.breaking.is_empty()
    }
}

impl fmt::Display for SchemaDiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for col in &self.added {
            if !first {
                f.write_str("; ")?;
            }
            first = false;
            write!(f, "+{}: {}", col.name, type_token(col.ty))?;
        }
        for col in &self.widened {
            if !first {
                f.write_str("; ")?;
            }
            first = false;
            write!(f, "{}: {}", col.name, type_token(col.ty))?;
        }
        for m in &self.breaking {
            if !first {
                f.write_str("; ")?;
            }
            first = false;
            write!(
                f,
                "{}: {} -> {}",
                m.name,
                type_token(m.from),
                type_token(m.to)
            )?;
        }
        Ok(())
    }
}

/// One breaking type pair. Names and [`LogicalType`] tokens only.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ColumnMismatch {
    /// Column that cannot change in place.
    pub name: ColumnName,
    /// Type already in the warehouse.
    pub from: LogicalType,
    /// Type the plan inferred.
    pub to: LogicalType,
}

fn type_token(ty: LogicalType) -> &'static str {
    match ty {
        LogicalType::Integer => "integer",
        LogicalType::BigInt => "bigint",
        LogicalType::DoublePrecision => "double precision",
        LogicalType::Boolean => "boolean",
        LogicalType::Timestamp => "timestamp",
        LogicalType::Timestamptz => "timestamptz",
        LogicalType::Varchar => "varchar",
        LogicalType::Text => "text",
        LogicalType::Bytea => "bytea",
        LogicalType::Jsonb => "jsonb",
    }
}

/// Compare `known` (from discover/cache) to `incoming`. `key` is accepted so the
/// signature matches [`stair_bridge::TableOps`]; a key change is not a column change.
///
/// A discovered `ty: None` is compatible with any incoming type: no ADD, no
/// ALTER, no HOLD. A subset of known columns is [`SchemaChange::None`].
/// Ambiguous type changes are [`SchemaChange::Breaking`].
#[must_use]
pub fn classify_change(
    known: &[DiscoveredColumn],
    incoming: &[LogicalColumn],
    _key: &[ColumnName],
) -> (SchemaChange, SchemaDiff) {
    let mut change = SchemaChange::None;
    let mut diff = SchemaDiff::default();

    for col in incoming {
        let Some(known_col) = known.iter().find(|k| k.name == col.name) else {
            change = change.max(SchemaChange::Additive);
            diff.added.push(col.clone());
            continue;
        };
        let Some(old_ty) = known_col.ty else {
            continue;
        };
        if old_ty == col.ty {
            continue;
        }
        if (old_ty, col.ty) == (LogicalType::Integer, LogicalType::BigInt) {
            change = change.max(SchemaChange::Widening);
            diff.widened.push(col.clone());
        } else {
            diff.breaking.push(ColumnMismatch {
                name: col.name.clone(),
                from: old_ty,
                to: col.ty,
            });
            return (SchemaChange::Breaking, diff);
        }
    }
    (change, diff)
}

/// Known columns and HOLDs for one destination.
#[derive(Debug, Clone, Default)]
pub struct SchemaGuard {
    known: HashMap<ObjectName, Vec<DiscoveredColumn>>,
    holds: HashMap<ObjectName, SchemaDiff>,
}

impl SchemaGuard {
    /// Empty cache, no HOLDs.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Cached discover/create result for `table`.
    #[must_use]
    pub fn known(&self, table: &ObjectName) -> Option<&[DiscoveredColumn]> {
        self.known.get(table).map(Vec::as_slice)
    }

    /// Remember `columns` as the warehouse shape of `table`.
    pub fn remember(&mut self, table: ObjectName, columns: Vec<DiscoveredColumn>) {
        self.known.insert(table, columns);
    }

    /// Whether `table` is held.
    #[must_use]
    pub fn is_held(&self, table: &ObjectName) -> bool {
        self.holds.contains_key(table)
    }

    /// HOLD recorded for `table`, if any.
    #[must_use]
    pub fn hold_diff(&self, table: &ObjectName) -> Option<&SchemaDiff> {
        self.holds.get(table)
    }

    /// Apply HOLD policy for a breaking change. The write still errors either way.
    pub fn apply_hold_policy(
        &mut self,
        table: ObjectName,
        diff: SchemaDiff,
        policy: &SchemaPolicy,
    ) {
        if policy.hold_on_breaking {
            tracing::error!(table = %table, diff = %diff, "schema hold");
            self.holds.insert(table, diff);
        }
    }

    /// Tables currently held.
    pub fn held_tables(&self) -> impl Iterator<Item = &ObjectName> {
        self.holds.keys()
    }

    /// Drop HOLD and cached columns for `table`.
    pub fn release(&mut self, table: &ObjectName) {
        self.holds.remove(table);
        self.known.remove(table);
    }
}

#[cfg(test)]
mod tests {
    use stair_bridge::LogicalType;

    use super::*;

    fn name(s: &str) -> ColumnName {
        ColumnName::new(s)
    }

    fn logical(s: &str, ty: LogicalType) -> LogicalColumn {
        LogicalColumn::new(name(s), ty)
    }

    fn discovered(s: &str, ty: Option<LogicalType>) -> DiscoveredColumn {
        DiscoveredColumn::new(name(s), ty)
    }

    fn incoming(cols: Vec<LogicalColumn>) -> Vec<LogicalColumn> {
        cols
    }

    #[test]
    fn subset_of_known_columns_is_none() {
        let known = [
            discovered("id", Some(LogicalType::BigInt)),
            discovered("amount", Some(LogicalType::DoublePrecision)),
            discovered("extra", Some(LogicalType::Varchar)),
        ];
        let plan = incoming(vec![
            logical("id", LogicalType::BigInt),
            logical("amount", LogicalType::DoublePrecision),
        ]);
        let (change, diff) = classify_change(&known, &plan, &[]);
        assert_eq!(change, SchemaChange::None);
        assert!(diff.is_empty());
    }

    #[test]
    fn unknown_column_is_additive() {
        let known = [discovered("id", Some(LogicalType::BigInt))];
        let plan = incoming(vec![
            logical("id", LogicalType::BigInt),
            logical("note", LogicalType::Varchar),
        ]);
        let (change, diff) = classify_change(&known, &plan, &[]);
        assert_eq!(change, SchemaChange::Additive);
        assert_eq!(diff.added, vec![logical("note", LogicalType::Varchar)]);
    }

    #[test]
    fn integer_to_bigint_is_widening() {
        let known = [discovered("n", Some(LogicalType::Integer))];
        let to_big = incoming(vec![logical("n", LogicalType::BigInt)]);
        let (change, diff) = classify_change(&known, &to_big, &[]);
        assert_eq!(change, SchemaChange::Widening);
        assert_eq!(diff.widened[0].ty, LogicalType::BigInt);
    }

    #[test]
    fn ambiguous_type_change_is_breaking() {
        let known = [discovered("n", Some(LogicalType::Varchar))];
        let plan = incoming(vec![logical("n", LogicalType::BigInt)]);
        let (change, diff) = classify_change(&known, &plan, &[]);
        assert_eq!(change, SchemaChange::Breaking);
        assert_eq!(diff.breaking[0].from, LogicalType::Varchar);
        assert_eq!(diff.breaking[0].to, LogicalType::BigInt);

        let known = [discovered("n", Some(LogicalType::DoublePrecision))];
        let plan = incoming(vec![logical("n", LogicalType::BigInt)]);
        let (change, _) = classify_change(&known, &plan, &[]);
        assert_eq!(change, SchemaChange::Breaking);
    }

    #[test]
    fn ct_sink_classify_lossless_only() {
        use LogicalType::*;
        let kind = |old, new| {
            let known = [discovered("n", Some(old))];
            classify_change(&known, &[logical("n", new)], &[]).0
        };
        assert_eq!(kind(Integer, BigInt), SchemaChange::Widening);
        for (old, new) in [
            (BigInt, DoublePrecision),
            (Boolean, BigInt),
            (Timestamp, Timestamptz),
            (Timestamptz, Timestamp),
            (BigInt, Integer),
        ] {
            assert_eq!(kind(old, new), SchemaChange::Breaking, "{old:?} -> {new:?}");
        }
        for ty in [Integer, BigInt, Text, Bytea, Timestamp] {
            assert_eq!(kind(ty, ty), SchemaChange::None, "{ty:?}");
        }
    }

    #[test]
    fn discovered_ty_none_is_compatible_with_everything() {
        let known = [
            discovered("payload", None),
            discovered("id", Some(LogicalType::BigInt)),
        ];
        let plan = incoming(vec![
            logical("id", LogicalType::BigInt),
            logical("payload", LogicalType::Varchar),
        ]);
        let (change, diff) = classify_change(&known, &plan, &[]);
        assert_eq!(change, SchemaChange::None);
        assert!(diff.is_empty());

        let plan = incoming(vec![
            logical("id", LogicalType::BigInt),
            logical("payload", LogicalType::BigInt),
        ]);
        let (change, _) = classify_change(&known, &plan, &[]);
        assert_eq!(change, SchemaChange::None);
    }

    #[test]
    fn hold_is_per_table_and_survives_the_next_flush() {
        let mut state = SchemaGuard::new();
        let orders = ObjectName::new("orders");
        let items = ObjectName::new("items");
        let diff = SchemaDiff {
            breaking: vec![ColumnMismatch {
                name: name("n"),
                from: LogicalType::Varchar,
                to: LogicalType::BigInt,
            }],
            ..SchemaDiff::default()
        };
        state.apply_hold_policy(orders.clone(), diff.clone(), &SchemaPolicy::default());
        assert!(state.is_held(&orders));
        assert!(!state.is_held(&items));

        state.remember(
            items.clone(),
            vec![discovered("id", Some(LogicalType::BigInt))],
        );
        assert!(
            state.is_held(&orders),
            "HOLD on orders must survive a later flush of items"
        );
        assert_eq!(state.hold_diff(&orders), Some(&diff));
    }

    #[test]
    fn hold_on_breaking_false_still_errors_without_holding() {
        let known = [discovered("n", Some(LogicalType::Varchar))];
        let plan = incoming(vec![logical("n", LogicalType::BigInt)]);
        let (change, diff) = classify_change(&known, &plan, &[]);
        assert_eq!(change, SchemaChange::Breaking);

        let mut state = SchemaGuard::new();
        let table = ObjectName::new("orders");
        let policy = SchemaPolicy {
            hold_on_breaking: false,
            ..SchemaPolicy::default()
        };
        state.apply_hold_policy(table.clone(), diff, &policy);
        assert!(
            !state.is_held(&table),
            "hold_on_breaking=false must not record HOLD"
        );
    }

    #[test]
    fn schema_diff_display_names_columns_and_types_only() {
        let diff = SchemaDiff {
            added: vec![logical("note", LogicalType::Varchar)],
            breaking: vec![ColumnMismatch {
                name: name("n"),
                from: LogicalType::Varchar,
                to: LogicalType::BigInt,
            }],
            ..SchemaDiff::default()
        };
        let text = diff.to_string();
        assert!(text.contains("note"));
        assert!(text.contains("varchar"));
        assert!(text.contains("bigint"));
        assert!(!text.contains("secret-payload"));
    }
}
