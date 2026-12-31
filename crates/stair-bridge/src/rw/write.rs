// SPDX-License-Identifier: Apache-2.0
//! RisingWave staging [`Store`]. Schema is always [`SchemaName::Staging`].

use std::future::Future;

use super::error::RwError;
use super::exec::{Row, RwExecutor, object_exists};
#[cfg(feature = "client")]
use super::ids::DbName;
use super::ids::SchemaName;
use super::render::{
    MAX_ROWS_PER_INSERT, Statement, render_add_column, render_alter_column_type, render_columns_of,
    render_create_table, render_flush, render_insert,
};
#[cfg(feature = "client")]
use super::session::{RwConfig, RwSession};
use super::spec::RwObjectKind;
use crate::ids::{ColumnName, ObjectName};
#[cfg(feature = "client")]
use crate::retry::RetryHint;
use crate::types::{Column, ColumnType};
use crate::write::{
    ApplyMode, Commit, CommitError, Committed, Ddl, DiscoveredColumn, LogicalColumn, LogicalType,
    Op, Store, TableOps, WriteError, rows_expected, rows_only,
};

/// Lost-CAS budget for [`RwRowWriter::apply_columns`]. Not an outage retry.
///
/// One initial issue plus two retries covers two concurrent Ingest tasks (the
/// named P4.2 D4 race) and one extra loser. Exhausted budget returns the last
/// [`WriteError`] unchanged.
const APPLY_COLUMNS_ATTEMPTS: usize = 3;

/// Staging row writer. Generic over [`RwExecutor`] so Recorder and RwSession
/// share this implementation.
pub struct RwRowWriter<E: RwExecutor> {
    exec: E,
    schema: SchemaName,
}

impl<E: RwExecutor> RwRowWriter<E> {
    /// Writer fixed to [`SchemaName::Staging`].
    pub fn new(exec: E) -> Self {
        Self {
            exec,
            schema: SchemaName::Staging,
        }
    }

    async fn execute(&mut self, stmt: &Statement) -> Result<Vec<Row>, WriteError> {
        self.exec.execute(stmt).await.map_err(WriteError::from)
    }

    async fn issue_column_alters(
        &mut self,
        table: &ObjectName,
        added: &[&LogicalColumn],
        widened: &[&LogicalColumn],
    ) -> Result<(), WriteError> {
        for col in added {
            let stmt = render_add_column(self.schema, table, &rw_column(col)?);
            self.execute(&stmt).await?;
        }
        for col in widened {
            let stmt = render_alter_column_type(self.schema, table, &rw_column(col)?);
            self.execute(&stmt).await?;
        }
        Ok(())
    }

    /// Insert every table's rows in chunks, then one flush. Autocommits per chunk.
    async fn write_tables(&mut self, tables: &[TableOps]) -> Result<u64, WriteError> {
        let mut rows_written = 0u64;
        let mut wrote = false;
        for ops in tables {
            let columns: Vec<ColumnName> = ops.columns.iter().map(|c| c.name.clone()).collect();
            let mut rows = Vec::with_capacity(ops.ops.len());
            for planned in &ops.ops {
                match &planned.op {
                    Op::Upsert(row) => rows.push(row.clone()),
                    Op::Delete(_) => {
                        return Err(WriteError::classified(
                            String::new(),
                            crate::RetryHint::Permanent,
                            "internal",
                            None,
                        ));
                    }
                }
            }
            for chunk in rows.chunks(MAX_ROWS_PER_INSERT) {
                let stmt = render_insert(self.schema, &ops.table, &columns, chunk);
                self.execute(&stmt).await?;
                wrote = true;
                let n = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                rows_written = rows_written.saturating_add(n);
            }
        }
        if wrote {
            self.execute(&render_flush()).await?;
        }
        Ok(rows_written)
    }
}

fn pending_add<'a>(want: &'a [LogicalColumn], have: &[DiscoveredColumn]) -> Vec<&'a LogicalColumn> {
    want.iter()
        .filter(|col| have.iter().all(|h| h.name != col.name))
        .collect()
}

fn pending_widen<'a>(
    want: &'a [LogicalColumn],
    have: &[DiscoveredColumn],
) -> Vec<&'a LogicalColumn> {
    want.iter()
        .filter(|col| {
            !have
                .iter()
                .any(|h| h.name == col.name && h.ty == Some(col.ty))
        })
        .collect()
}

fn column_type(ty: LogicalType) -> Result<ColumnType, WriteError> {
    Ok(match ty {
        LogicalType::Integer => ColumnType::Integer,
        LogicalType::BigInt => ColumnType::BigInt,
        LogicalType::DoublePrecision => ColumnType::DoublePrecision,
        LogicalType::Boolean => ColumnType::Boolean,
        LogicalType::Timestamp => ColumnType::Timestamp,
        LogicalType::Timestamptz => ColumnType::Timestamptz,
        LogicalType::Varchar => ColumnType::Varchar,
        LogicalType::Text => ColumnType::Text,
        LogicalType::Bytea => ColumnType::Bytea,
        LogicalType::Jsonb => {
            return Err(WriteError::classified(
                String::new(),
                crate::RetryHint::Permanent,
                "unsupported_type",
                None,
            ));
        }
    })
}

fn rw_column(col: &LogicalColumn) -> Result<Column, WriteError> {
    Ok(Column::new(col.name.clone(), column_type(col.ty)?))
}

/// RW-only reverse map. Types outside [`LogicalType`] (including INTEGER) are
/// `None` — not the serving Postgres integer→bigint coercion.
fn logical_from_display(display: &str) -> Option<LogicalType> {
    match display.parse::<ColumnType>() {
        Ok(ColumnType::BigInt) => Some(LogicalType::BigInt),
        Ok(ColumnType::DoublePrecision) => Some(LogicalType::DoublePrecision),
        Ok(ColumnType::Boolean) => Some(LogicalType::Boolean),
        Ok(ColumnType::Timestamp) => Some(LogicalType::Timestamp),
        Ok(ColumnType::Timestamptz) => Some(LogicalType::Timestamptz),
        Ok(ColumnType::Varchar) => Some(LogicalType::Varchar),
        Ok(
            ColumnType::Integer
            | ColumnType::Text
            | ColumnType::Date
            | ColumnType::Interval
            | ColumnType::Bytea,
        ) => None,
        Err(_) => None,
    }
}

#[allow(clippy::manual_async_fn)]
impl<E: RwExecutor + Send> Ddl for RwRowWriter<E> {
    fn discover(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        async move {
            let exists = object_exists(&mut self.exec, RwObjectKind::Table, self.schema, table)
                .await
                .map_err(WriteError::from)?;
            if !exists {
                return Ok(None);
            }
            let stmt = render_columns_of(self.schema, table);
            let rows = self.execute(&stmt).await?;
            if rows.is_empty() {
                return Err(WriteError::from(RwError::decode("no columns found")));
            }
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let name = row.get(0).ok_or_else(|| {
                    WriteError::from(RwError::decode("columns_of row missing column_name"))
                })?;
                let data_type = row.get(1).ok_or_else(|| {
                    WriteError::from(RwError::decode("columns_of row missing data_type"))
                })?;
                out.push(DiscoveredColumn::new(
                    ColumnName::new(name),
                    logical_from_display(data_type),
                ));
            }
            Ok(Some(out))
        }
    }

    fn create_table(
        &mut self,
        table: &ObjectName,
        columns: &[LogicalColumn],
        key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        async move {
            let rw_columns: Vec<Column> =
                columns.iter().map(rw_column).collect::<Result<_, _>>()?;
            let pk = if key.is_empty() { None } else { Some(key) };
            let stmt = render_create_table(self.schema, table, &rw_columns, pk);
            self.execute(&stmt).await?;
            Ok(())
        }
    }

    fn apply_columns(
        &mut self,
        table: &ObjectName,
        added: &[LogicalColumn],
        widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        async move {
            let mut added_pending: Vec<&LogicalColumn> = added.iter().collect();
            let mut widened_pending: Vec<&LogicalColumn> = widened.iter().collect();
            let mut last_err = None;
            for _ in 0..APPLY_COLUMNS_ATTEMPTS {
                match self
                    .issue_column_alters(table, &added_pending, &widened_pending)
                    .await
                {
                    Ok(()) => return Ok(()),
                    Err(err) => {
                        last_err = Some(err);
                        match self.discover(table).await? {
                            Some(have) => {
                                added_pending = pending_add(added, &have);
                                widened_pending = pending_widen(widened, &have);
                            }
                            None => {
                                added_pending = added.iter().collect();
                                widened_pending = widened.iter().collect();
                            }
                        }
                        if added_pending.is_empty() && widened_pending.is_empty() {
                            return Ok(());
                        }
                    }
                }
            }
            Err(last_err.expect("BUG: APPLY_COLUMNS_ATTEMPTS is non-zero"))
        }
    }
}

#[allow(clippy::manual_async_fn)]
impl<E: RwExecutor + Send> Store for RwRowWriter<E> {
    fn commit(
        &mut self,
        commit: &Commit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
        async move {
            // No progress row and no dead-letter table on this writer.
            rows_only(commit)?;
            if let Some(ops) = commit.tables.iter().find(|ops| {
                ops.ops
                    .iter()
                    .any(|planned| matches!(planned.op, Op::Delete(_)))
            }) {
                return Err(CommitError::Permanent {
                    table: Some(ops.table.clone()),
                    sqlstate: String::new(),
                    redacted_message: "internal",
                });
            }
            // Staging insert has no ON CONFLICT DO NOTHING path.
            if let Some(ops) = commit
                .tables
                .iter()
                .find(|ops| ops.mode == ApplyMode::DoNothing)
            {
                return Err(CommitError::Permanent {
                    table: Some(ops.table.clone()),
                    sqlstate: String::new(),
                    redacted_message: "internal",
                });
            }
            let rows_affected = self.write_tables(commit.tables).await?;
            Ok(Committed {
                rows_expected: rows_expected(commit.tables),
                rows_affected,
            })
        }
    }
}

/// Staging session opened on first use. A retryable error drops it, so the
/// next statement reconnects.
#[cfg(feature = "client")]
pub struct LazyRw {
    endpoint: RwConfig,
    db: DbName,
    session: Option<RwSession>,
}

#[cfg(feature = "client")]
impl RwRowWriter<LazyRw> {
    /// Idle writer. Opens no socket until the first statement.
    pub fn lazy(endpoint: RwConfig, db: DbName) -> Self {
        Self::new(LazyRw {
            endpoint,
            db,
            session: None,
        })
    }
}

#[cfg(feature = "client")]
#[allow(clippy::manual_async_fn)]
impl RwExecutor for LazyRw {
    fn execute(
        &mut self,
        stmt: &Statement,
    ) -> impl Future<Output = Result<Vec<Row>, RwError>> + Send {
        async move {
            let session = match self.session.take() {
                Some(session) => session,
                None => self.endpoint.connect(&self.db).await?,
            };
            let result = self.session.insert(session).execute(stmt).await;
            if matches!(&result, Err(err) if err.retry_hint() == RetryHint::Retryable) {
                self.session = None;
            }
            result
        }
    }
}

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
