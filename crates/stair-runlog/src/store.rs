// SPDX-License-Identifier: Apache-2.0
//! How an entry is stored: the platform table's identity, its database objects and both
//! writes. [`row`] is the one place an entry becomes column values.

use stair_bridge::provision::OrgRoles;
use stair_bridge::table_sql::{Param, Statement};
use stair_bridge::{PgSession, WriteError};
use stair_codec::{
    Cell, ColumnId, EncodeError, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision,
    StreamKind, TableId, Value, encode_put,
};
use stair_log::LogRecord;
use uuid::Uuid;

use crate::RELATION;
use crate::buffer::{Stamped, now_us};
use crate::entry::Outcome;

const TABLE_NAMESPACE: Uuid = Uuid::from_u128(0x6f0c_2b7e_51a4_4d0b_9c3e_8a1d_2f64_b519);

/// The log table's fixed identity in `org`.
pub fn table_id(org: &str) -> [u8; 16] {
    Uuid::new_v5(&TABLE_NAMESPACE, org.as_bytes()).into_bytes()
}

/// Name, type and nullability; column ids are 1 to 14 in this order.
pub const COLUMNS: [(&str, LakeType, bool); 14] = [
    ("id", LakeType::Text, false),
    ("time", LakeType::Timestamptz, false),
    ("kind", LakeType::Text, false),
    ("name", LakeType::Text, false),
    ("status", LakeType::Text, false),
    ("duration_ms", LakeType::Bigint, false),
    ("code", LakeType::Text, true),
    ("message", LakeType::Text, true),
    ("row_count", LakeType::Bigint, true),
    ("run_id", LakeType::Text, true),
    ("caller", LakeType::Text, true),
    ("trace_id", LakeType::Text, true),
    ("caller_span_id", LakeType::Text, true),
    ("key_owner", LakeType::Text, true),
];

/// The columns from this index on joined after logs existed (PD10).
const FIRST_ADDED_COLUMN: usize = 11;

/// The Lake layout: revision 1, Table API stream, no key.
///
/// # Panics
///
/// Never: the columns are the constant [`COLUMNS`].
pub fn layout(table: [u8; 16]) -> LakeLayout {
    let revision = Revision::new(1).expect("1 is not 0");
    let columns = (1..)
        .zip(COLUMNS)
        .map(|(id, (_, ty, nullable))| LakeColumn {
            id: ColumnId::new(id).expect("ids start at 1"),
            ty,
            nullable,
            added_in: revision,
            dropped_in: None,
        })
        .collect();
    LakeLayout::new(LayoutSpec {
        table: TableId(table),
        revision,
        stream: StreamKind::TableApi,
        columns,
        key: Vec::new(),
        record_id_inputs: Vec::new(),
    })
    .expect("constant columns form a layout")
}

/// Creates `stair_meta.run_log`, with the [`COLUMNS`], and its grants. Safe to run again.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first role that is not a plain identifier.
pub fn org_statements(roles: &OrgRoles) -> Result<Vec<Statement>, WriteError> {
    let (_, writer, table_api) = roles.quoted()?;
    let columns = COLUMNS.map(|(name, ty, nullable)| {
        let sql_type = match ty {
            LakeType::Bigint => "bigint",
            LakeType::Timestamptz => "timestamptz",
            _ => "text",
        };
        let not_null = if nullable { "" } else { " NOT NULL" };
        format!("{name} {sql_type}{not_null}")
    });
    let added = columns[FIRST_ADDED_COLUMN..]
        .iter()
        .map(|column| format!("ADD COLUMN IF NOT EXISTS {column}"))
        .collect::<Vec<_>>();
    Ok([
        format!(
            "CREATE TABLE IF NOT EXISTS stair_meta.{RELATION} ({})",
            columns.join(", ")
        ),
        format!("ALTER TABLE stair_meta.{RELATION} {}", added.join(", ")),
        format!(
            "CREATE INDEX IF NOT EXISTS {RELATION}_time_id \
             ON stair_meta.{RELATION} (time DESC, id DESC)"
        ),
        format!("GRANT INSERT ON stair_meta.{RELATION} TO {writer}"),
        format!("GRANT INSERT, SELECT ON stair_meta.{RELATION} TO {table_api}"),
    ]
    .into_iter()
    .map(|sql| Statement::rendered(sql, Vec::new()))
    .collect())
}

/// An entry's values in [`COLUMNS`] order; `None` is NULL.
fn row(stamped: &Stamped) -> [Option<Value>; COLUMNS.len()] {
    let entry = &stamped.entry;
    let (status, code) = match entry.outcome {
        Outcome::Ok => ("ok", None),
        Outcome::Failed(code) => ("failed", Some(code.as_str())),
    };
    let text = |value: &str| Some(Value::Text(value.to_owned()));
    let bigint = |value: u128| Value::Bigint(i64::try_from(value).unwrap_or(i64::MAX));
    let trace = entry.origin.trace;
    [
        text(&stamped.id.to_string()),
        Some(Value::Timestamptz(stamped.time_us)),
        text(entry.kind.as_str()),
        text(entry.name.as_str()),
        text(status),
        Some(bigint(entry.duration.as_millis())),
        code.and_then(text),
        entry.message().map(Value::Text),
        entry.rows.map(|rows| bigint(rows.into())),
        entry.run_id.as_ref().and_then(|id| text(id.as_str())),
        entry.caller.as_deref().and_then(text),
        trace.map(|trace| Value::Text(trace.trace_id.to_string())),
        trace.map(|trace| Value::Text(trace.span_id.to_string())),
        entry.origin.key_owner.as_deref().and_then(text),
    ]
}

/// One multi-row `INSERT`. Every value is a text bind; SQL casts it to the column type.
fn insert_statement(batch: &[Stamped]) -> Statement {
    let mut params = Vec::with_capacity(batch.len() * COLUMNS.len());
    let mut tuples = Vec::with_capacity(batch.len());
    for stamped in batch {
        let mut slots = Vec::with_capacity(COLUMNS.len());
        for ((_, ty, _), value) in COLUMNS.iter().zip(row(stamped)) {
            params.push(Param::Text(value.map(|value| match value {
                Value::Text(text) => text,
                Value::Bigint(number) | Value::Timestamptz(number) => number.to_string(),
                _ => unreachable!("a row holds text, bigint and timestamptz"),
            })));
            let n = params.len();
            slots.push(match ty {
                LakeType::Bigint => format!("${n}::text::bigint"),
                LakeType::Timestamptz => {
                    format!("'epoch'::timestamptz + ${n}::text::bigint * interval '1 microsecond'")
                }
                _ => format!("${n}"),
            });
        }
        tuples.push(format!("({})", slots.join(", ")));
    }
    let columns = COLUMNS.map(|(name, _, _)| name).join(", ");
    Statement::rendered(
        format!(
            "INSERT INTO stair_meta.{RELATION} ({columns}) VALUES {}",
            tuples.join(", ")
        ),
        params,
    )
}

/// Operational kind: one parameterized `INSERT`, in its own transaction.
///
/// # Errors
///
/// A [`WriteError`] when the database refuses or cannot be reached; nothing is stored.
pub async fn insert(db: &mut PgSession, batch: &[Stamped]) -> Result<(), WriteError> {
    if batch.is_empty() {
        return Ok(());
    }
    let statement = insert_statement(batch);
    db.begin().await?;
    match db.execute_statement(&statement).await {
        Ok(_) => db.commit().await.map(drop),
        Err(error) => {
            // The insert's error is the answer; a failed rollback adds nothing.
            let _ = db.rollback().await;
            Err(error)
        }
    }
}

/// Lake kind: one Table API put record per entry.
///
/// # Errors
///
/// An [`EncodeError`] when a value cannot be encoded; no record is returned.
pub fn records(org: &str, batch: &[Stamped]) -> Result<Vec<LogRecord>, EncodeError> {
    let layout = layout(table_id(org));
    let arrived_at_us = now_us();
    batch
        .iter()
        .map(|stamped| {
            let cells = (1..)
                .zip(row(stamped))
                .filter_map(|(id, value)| {
                    Some(Cell {
                        column: ColumnId::new(id)?,
                        value: value?,
                    })
                })
                .collect();
            let put = encode_put(&layout, arrived_at_us, cells)?;
            Ok(LogRecord {
                key: put.key,
                value: Some(put.value),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use stair_codec::{Decoded, decode};

    use super::*;
    use crate::entry::{Entry, EntryKind, ErrorCode, Name, Origin, RunId};
    use crate::trace::TraceContext;

    fn stamped(outcome: Outcome, rows: Option<u64>) -> Stamped {
        Stamped {
            id: Uuid::from_u128(1),
            time_us: 1_700_000_000_000_001,
            entry: Entry {
                kind: EntryKind::View,
                name: Name::new("nightly").unwrap(),
                step: Name::new("orders"),
                outcome,
                duration: Duration::from_millis(40),
                rows,
                run_id: RunId::new("run-1"),
                caller: Some("user:ana".to_owned()),
                origin: Origin::default(),
            },
        }
    }

    #[test]
    fn runlog_records_decode_with_the_layout() {
        let batch = [
            stamped(Outcome::Failed(ErrorCode::Timeout), Some(3)),
            stamped(Outcome::Ok, None),
        ];
        let records = records("acme", &batch).expect("encode");
        let layout = layout(table_id("acme"));
        let decoded: Vec<Vec<Cell>> = records
            .iter()
            .map(|record| {
                match decode(&layout, &record.key, record.value.as_deref()).expect("decode") {
                    Decoded::Put { cells, .. } => cells,
                    Decoded::Delete { .. } => panic!("a log record is a put"),
                }
            })
            .collect();
        let cell = |id, value| Cell {
            column: ColumnId::new(id).unwrap(),
            value,
        };
        let text = |value: &str| Value::Text(value.to_owned());
        assert_eq!(
            decoded[0],
            [
                cell(1, text("00000000-0000-0000-0000-000000000001")),
                cell(2, Value::Timestamptz(1_700_000_000_000_001)),
                cell(3, text("view")),
                cell(4, text("nightly")),
                cell(5, text("failed")),
                cell(6, Value::Bigint(40)),
                cell(7, text("timeout")),
                cell(8, text("view nightly failed: timeout at orders")),
                cell(9, Value::Bigint(3)),
                cell(10, text("run-1")),
                cell(11, text("user:ana")),
            ]
        );
        // NULL columns are absent cells.
        let present: Vec<u32> = decoded[1].iter().map(|c| c.column.get()).collect();
        assert_eq!(present, [1, 2, 3, 4, 5, 6, 10, 11]);
    }

    fn traced() -> Stamped {
        let mut traced = stamped(Outcome::Ok, None);
        traced.entry.origin = Origin {
            trace: TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            key_owner: Some("user:bo".to_owned()),
        };
        traced
    }

    /// The layout a materializer that has not restarted still decodes with: 11 columns.
    fn layout_before_trace_columns(table: [u8; 16]) -> LakeLayout {
        let current = layout(table);
        LakeLayout::new(LayoutSpec {
            table: TableId(table),
            revision: current.revision(),
            stream: StreamKind::TableApi,
            columns: (1..)
                .zip(&COLUMNS[..FIRST_ADDED_COLUMN])
                .map(|(id, &(_, ty, nullable))| LakeColumn {
                    id: ColumnId::new(id).expect("ids start at 1"),
                    ty,
                    nullable,
                    added_in: current.revision(),
                    dropped_in: None,
                })
                .collect(),
            key: Vec::new(),
            record_id_inputs: Vec::new(),
        })
        .expect("layout")
    }

    #[test]
    fn runlog_trace_an_empty_origin_encodes_no_new_cell() {
        let old = layout_before_trace_columns(table_id("acme"));
        let decodes = |stamped: Stamped| {
            let record = records("acme", &[stamped]).expect("encode").remove(0);
            decode(&old, &record.key, record.value.as_deref()).is_ok()
        };
        assert!(decodes(stamped(Outcome::Ok, None)));
        assert!(
            !decodes(traced()),
            "the new cells are unknown to 11 columns"
        );
    }

    #[test]
    fn runlog_trace_an_origin_fills_the_three_columns() {
        let text = |value: &str| Some(Value::Text(value.to_owned()));
        assert_eq!(
            row(&traced())[FIRST_ADDED_COLUMN..],
            [
                text("4bf92f3577b34da6a3ce929d0e0e4736"),
                text("00f067aa0ba902b7"),
                text("user:bo"),
            ]
        );
        assert_eq!(
            row(&stamped(Outcome::Ok, None))[FIRST_ADDED_COLUMN..],
            [None, None, None]
        );
    }

    #[test]
    fn runlog_trace_org_statements_add_the_three_columns_to_an_old_relation() {
        let roles = OrgRoles {
            owner: "o".to_owned(),
            writer: "w".to_owned(),
            table_api: "t".to_owned(),
        };
        let statements = org_statements(&roles).expect("statements");
        assert_eq!(
            statements[1].sql(),
            "ALTER TABLE stair_meta.run_log ADD COLUMN IF NOT EXISTS trace_id text, \
             ADD COLUMN IF NOT EXISTS caller_span_id text, \
             ADD COLUMN IF NOT EXISTS key_owner text"
        );
    }

    #[test]
    fn runlog_each_org_has_its_own_table_id() {
        assert_eq!(table_id("acme"), table_id("acme"));
        assert_ne!(table_id("acme"), table_id("globex"));
    }

    #[test]
    fn runlog_insert_binds_every_value() {
        let batch = [stamped(Outcome::Ok, None), stamped(Outcome::Ok, Some(1))];
        let statement = insert_statement(&batch);
        assert_eq!(statement.param_count(), 2 * COLUMNS.len());
        assert!(!statement.sql().contains("nightly"));
        assert!(!statement.sql().contains("user:ana"));
    }
}
