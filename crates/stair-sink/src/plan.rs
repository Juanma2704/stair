// SPDX-License-Identifier: Apache-2.0
//! Owned [`WritePlan`]: group, gate identifiers, infer, materialise [`Value`]s.

use std::collections::{BTreeMap, HashMap, HashSet};

use stair_bridge::{
    ApplyMode, ColumnName, LogicalColumn, ObjectName, Op, Parked, PlannedOp, Position, Reason,
    TableOps, Value, is_plain_identifier,
};
use stair_stream::{DataPoint, Event};

use crate::bind::{Bindings, Key};
use crate::infer::{cell_to_value, infer_column_type};
use crate::key::decode_key;
use crate::keys::{KeySpec, UpsertKey, resolve_key};
use crate::record::{Intent, Record};

/// Planned writes plus identifier / key errors. No I/O.
#[derive(Debug, Clone, PartialEq)]
pub struct WritePlan {
    /// Tables that passed the identifier and key gates, first-seen order.
    pub writes: Vec<TableWrite>,
    /// Invalid names only — never a payload value.
    pub errors: Vec<PlanError>,
}

/// One table's schema and rows, aligned to [`TableSchema::columns`].
#[derive(Debug, Clone, PartialEq)]
pub struct TableWrite {
    /// Destination table.
    pub table: ObjectName,
    /// Column union, inferred types, resolved key.
    pub schema: TableSchema,
    /// Rows in event order. [`Value::Null`] fills gaps.
    pub rows: Vec<Vec<Value>>,
}

/// Columns + resolved upsert key. Structural [`PartialEq`] (no fingerprint).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableSchema {
    /// First-seen column union.
    pub columns: Vec<LogicalColumn>,
    /// Explicit key after validation against [`Self::columns`].
    pub key: UpsertKey,
}

/// Plan-boundary failure. Identifiers only.
#[derive(Debug, Clone, PartialEq, Eq, Hash, thiserror::Error)]
pub enum PlanError {
    /// Table name failed [`is_plain_identifier`].
    #[error("invalid table name: {table}")]
    InvalidTableName {
        /// Rejected name.
        table: String,
    },
    /// Column name failed [`is_plain_identifier`].
    #[error("invalid column name: {table}.{column}")]
    InvalidColumnName {
        /// Table that contained the column.
        table: String,
        /// Rejected column name.
        column: String,
    },
    /// [`KeySpec`] named a column that is not in the plan.
    #[error("invalid key column: {table}.{column}")]
    InvalidKeyColumn {
        /// Table being planned.
        table: String,
        /// Key column that was not in the union.
        column: String,
    },
    /// Result schema named the same column twice.
    #[error("duplicate column: {table}.{column}")]
    DuplicateColumn {
        /// Table being planned.
        table: String,
        /// Column name that appeared more than once.
        column: String,
    },
    /// A row's length did not match the declared columns.
    #[error("row shape: {table}")]
    RowShape {
        /// Table being planned.
        table: String,
    },
    /// A key column carried SQL NULL.
    #[error("null key value: {table}.{column}")]
    NullKeyValue {
        /// Table being planned.
        table: String,
        /// Key column that was NULL.
        column: String,
    },
}

/// Group `events` by [`DataPoint::name`], infer types, materialise values.
///
/// Sync, no I/O, no `&mut`. Other tables are still planned when one group
/// fails the identifier or key gate.
#[must_use]
pub fn plan_events(events: &[Event], keys: &KeySpec) -> WritePlan {
    let points: Vec<DataPoint<'_>> = events.iter().map(DataPoint::from_event).collect();

    let mut order: Vec<&str> = Vec::new();
    let mut groups: HashMap<&str, Vec<usize>> = HashMap::new();
    for (i, dp) in points.iter().enumerate() {
        let name = dp.name();
        if let Some(idxs) = groups.get_mut(name) {
            idxs.push(i);
        } else {
            order.push(name);
            groups.insert(name, vec![i]);
        }
    }

    let mut writes = Vec::new();
    let mut errors = Vec::new();

    for table_name in order {
        let Some(idxs) = groups.get(table_name) else {
            continue;
        };
        if !is_plain_identifier(table_name) {
            errors.push(PlanError::InvalidTableName {
                table: table_name.to_owned(),
            });
            continue;
        }

        let group: Vec<&DataPoint<'_>> = idxs.iter().map(|&i| &points[i]).collect();
        let col_order = column_union(&group);

        let mut bad_columns = false;
        for col in &col_order {
            if !is_plain_identifier(col) {
                errors.push(PlanError::InvalidColumnName {
                    table: table_name.to_owned(),
                    column: (*col).to_owned(),
                });
                bad_columns = true;
            }
        }
        if bad_columns {
            continue;
        }

        let columns = infer_columns(&group, &col_order);

        let key = match resolve_key(keys, &columns) {
            Ok(key) => key,
            Err(column) => {
                errors.push(PlanError::InvalidKeyColumn {
                    table: table_name.to_owned(),
                    column: column.as_str().to_owned(),
                });
                continue;
            }
        };

        let rows = build_rows(&group, &col_order);

        writes.push(TableWrite {
            table: ObjectName::new(table_name),
            schema: TableSchema { columns, key },
            rows,
        });
    }

    WritePlan { writes, errors }
}

/// First-seen column union across `group`.
fn column_union<'g>(group: &[&'g DataPoint<'_>]) -> Vec<&'g str> {
    let mut order: Vec<&str> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for dp in group {
        for (col, _) in dp.columns() {
            if seen.insert(col) {
                order.push(col);
            }
        }
    }
    order
}

fn infer_columns(group: &[&DataPoint<'_>], col_order: &[&str]) -> Vec<LogicalColumn> {
    col_order
        .iter()
        .map(|col| {
            let cells = group
                .iter()
                .map(|dp| dp.columns().find(|(n, _)| n == col).map(|(_, value)| value));
            LogicalColumn::new(ColumnName::new(*col), infer_column_type(cells))
        })
        .collect()
}

fn build_rows(group: &[&DataPoint<'_>], col_order: &[&str]) -> Vec<Vec<Value>> {
    group
        .iter()
        .map(|dp| {
            col_order
                .iter()
                .map(|col| {
                    cell_to_value(dp.columns().find(|(n, _)| n == col).map(|(_, value)| value))
                })
                .collect()
        })
        .collect()
}

/// Tables to write and the records that could not be written.
pub struct Work {
    /// One entry per table that has at least one writable row, first-seen order.
    pub tables: Vec<TableOps>,
    /// Every rejected record, in record order.
    pub parked: Vec<Parked>,
}

enum Fate {
    Write(ObjectName),
    Delete { table: ObjectName, key: Vec<Value> },
    Park(Reason, Option<ObjectName>),
}

fn event_of(record: &Record) -> Option<&Event> {
    match &record.intent {
        Intent::Row { event } => Some(event),
        Intent::Bad { .. } | Intent::Tombstone => None,
    }
}

fn tombstone_fate(
    record: &Record,
    bindings: &Bindings,
    columns: &BTreeMap<ObjectName, Vec<LogicalColumn>>,
) -> Fate {
    let Some(table) = bindings.delete_target() else {
        return Fate::Park(Reason::TombstoneNotDelete, None);
    };
    let Some(known) = columns.get(table) else {
        return Fate::Park(Reason::TombstoneNotDelete, Some(table.clone()));
    };
    let Some(binding) = bindings.get(table) else {
        return Fate::Park(Reason::TombstoneNotDelete, Some(table.clone()));
    };
    let Some(key) = record.key.as_ref() else {
        return Fate::Park(Reason::BadKey, Some(table.clone()));
    };
    match decode_key(key, known, &binding.key_columns()) {
        Ok(values) => Fate::Delete {
            table: table.clone(),
            key: values,
        },
        Err(reason) => Fate::Park(reason, Some(table.clone())),
    }
}

fn fate(
    record: &Record,
    bindings: &Bindings,
    columns: &BTreeMap<ObjectName, Vec<LogicalColumn>>,
) -> Fate {
    let event = match &record.intent {
        Intent::Bad { reason } => return Fate::Park(*reason, None),
        Intent::Tombstone => return tombstone_fate(record, bindings, columns),
        Intent::Row { event } => event,
    };
    let dp = DataPoint::from_event(event);
    if !is_plain_identifier(dp.name()) {
        return Fate::Park(Reason::InvalidIdentifier, None);
    }
    let table = ObjectName::new(dp.name());
    let Some(binding) = bindings.get(&table) else {
        return Fate::Park(Reason::UnboundTable, Some(table));
    };
    if dp.columns().any(|(col, _)| !is_plain_identifier(col)) {
        return Fate::Park(Reason::InvalidIdentifier, Some(table));
    }
    for key in binding.key_columns() {
        if key_is_null(event, &table, key.as_str()) {
            return Fate::Park(Reason::NullKey, Some(table));
        }
        match dp.columns().find(|(col, _)| *col == key.as_str()) {
            None => return Fate::Park(Reason::MissingRequiredField, Some(table)),
            Some((_, cell)) if matches!(cell_to_value(Some(cell)), Value::Null) => {
                return Fate::Park(Reason::NullKey, Some(table));
            }
            Some(_) => {}
        }
    }
    Fate::Write(table)
}

fn is_row_width_mismatch(row_len: usize, column_count: usize) -> bool {
    row_len != column_count
}

fn parked_from(record: Record, reason: Reason, table: Option<ObjectName>) -> Parked {
    Parked {
        field: None,
        at: record.at,
        timestamp_ms: None,
        table,
        reason,
        key: record.key,
        value: record.value,
    }
}

fn key_is_null(event: &Event, table: &ObjectName, key: &str) -> bool {
    let null_tag = event
        .tags
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case(key) && value.is_null());
    null_tag || (key.eq_ignore_ascii_case(table.as_str()) && event.value.is_null())
}

/// Group `records` by table and key each group from its binding.
///
/// Sync, no I/O. Every rejection becomes a [`Parked`] entry, never an error, so
/// an offset never advances past a record with no write and no dead letter.
#[must_use]
pub fn plan_records(
    records: Vec<Record>,
    bindings: &Bindings,
    columns: &BTreeMap<ObjectName, Vec<LogicalColumn>>,
) -> Work {
    let fates: Vec<Fate> = records
        .iter()
        .map(|record| fate(record, bindings, columns))
        .collect();

    let mut order: Vec<&ObjectName> = Vec::new();
    let mut groups: HashMap<&ObjectName, Vec<&Record>> = HashMap::new();
    for (record, fate) in records.iter().zip(&fates) {
        let table = match fate {
            Fate::Write(table) | Fate::Delete { table, .. } => table,
            Fate::Park(_, _) => continue,
        };
        let group = groups.entry(table).or_insert_with(|| {
            order.push(table);
            Vec::new()
        });
        if matches!(fate, Fate::Write(_)) {
            group.push(record);
        }
    }

    let mut tables = Vec::with_capacity(order.len());
    let mut short_rows: Vec<(Position, ObjectName)> = Vec::new();
    for table in order {
        let Some(binding) = bindings.get(table) else {
            continue;
        };
        let group_records = &groups[table];
        let (table_columns, built_rows) = if group_records.is_empty() {
            let Some(known) = columns.get(table) else {
                continue;
            };
            (known.clone(), Vec::new())
        } else {
            let points: Vec<DataPoint<'_>> = group_records
                .iter()
                .filter_map(|record| event_of(record))
                .map(DataPoint::from_event)
                .collect();
            let group: Vec<&DataPoint<'_>> = points.iter().collect();
            let col_order = column_union(&group);
            let inferred = infer_columns(&group, &col_order);
            let built = build_rows(&group, &col_order);
            (inferred, built)
        };
        let mut planned = Vec::new();
        let mut rows = built_rows.into_iter();
        for (record, fate) in records.iter().zip(&fates) {
            match fate {
                Fate::Write(name) if name == table => {
                    let Some(row) = rows.next() else {
                        continue;
                    };
                    if is_row_width_mismatch(row.len(), table_columns.len()) {
                        short_rows.push((record.at.clone(), table.clone()));
                    } else {
                        planned.push(PlannedOp {
                            at: record.at.clone(),
                            timestamp_ms: record.timestamp_ms,
                            op: Op::Upsert(row),
                            key: record.key.clone(),
                            value: record.value.clone(),
                        });
                    }
                }
                Fate::Delete { table: name, key } if name == table => {
                    planned.push(PlannedOp {
                        at: record.at.clone(),
                        timestamp_ms: record.timestamp_ms,
                        op: Op::Delete(key.clone()),
                        key: record.key.clone(),
                        value: record.value.clone(),
                    });
                }
                Fate::Write(_) | Fate::Delete { .. } | Fate::Park(_, _) => {}
            }
        }
        if planned.is_empty() {
            continue;
        }
        tables.push(TableOps {
            table: table.clone(),
            columns: table_columns,
            key: binding.key_columns(),
            mode: match binding.key {
                Key::Columns(_) => ApplyMode::Upsert,
                Key::RecordId => ApplyMode::DoNothing,
            },
            ops: planned,
        });
    }

    let parked = records
        .into_iter()
        .zip(fates)
        .filter_map(|(record, fate)| {
            if let Some((_, table)) = short_rows.iter().find(|(at, _)| *at == record.at) {
                return Some(parked_from(record, Reason::RowShape, Some(table.clone())));
            }
            match fate {
                Fate::Write(_) | Fate::Delete { .. } => None,
                Fate::Park(reason, table) => Some(parked_from(record, reason, table)),
            }
        })
        .collect();

    Work { tables, parked }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
