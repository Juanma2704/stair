// SPDX-License-Identifier: Apache-2.0
//! [`Flusher`]: guard the schema, then write through a [`Store`]. Replaces `Destination`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroU32;
use std::time::{SystemTime, UNIX_EPOCH};

use stair_bridge::{
    BeforeCommit, ClaimError, ClaimRequest, Commit, CommitError, DiscoveredColumn, LogicalColumn,
    ObjectName, PartitionProgress, Progress, ProgressStore, RetryHint, State, Store,
    StoredPosition, TableOps, WriteError,
};

use crate::error::SinkError;
use crate::plan::{PlanError, Work};
use crate::route::DestinationId;
use crate::schema::{SchemaChange, SchemaDiff, SchemaGuard, SchemaPolicy, classify_change};

const SCHEMA_BREAKING: &str = "schema breaking";

/// shortcut: unmeasured (architecture B-11); set from a measurement before cutover.
pub const DEFAULT_BAD_ROW_LIMIT: NonZeroU32 = NonZeroU32::new(10_000).expect("10_000 is non-zero");

/// Permanent / schema-breaking failure for one table. Never a row value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableError {
    /// Table that failed.
    pub table: ObjectName,
    /// SQLSTATE, or empty when the driver gave none.
    pub sqlstate: String,
    /// Fixed key; never the statement, never a row.
    pub redacted_message: &'static str,
}

/// Outcome of one write. `Ok` even when some tables were held or refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    /// Rows the store reported as durable.
    pub rows_written: u64,
    /// Identifier / key errors. Empty from [`Flusher::write`]; the caller fills it.
    pub plan_errors: Vec<PlanError>,
    /// Held (schema breaking) and permanently refused tables.
    pub table_errors: Vec<TableError>,
}

impl Written {
    /// Both error lists empty.
    #[must_use]
    pub fn is_success(&self) -> bool {
        self.plan_errors.is_empty() && self.table_errors.is_empty()
    }
}

/// Retryable write failure. The store dropped its session; the next write reconnects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteFailure {
    /// SQLSTATE, or empty when the driver gave none.
    pub sqlstate: String,
    /// Fixed key; never the statement, never a row.
    pub redacted_message: &'static str,
}

impl WriteFailure {
    /// The retryable [`SinkError`] for the destination that holds this flusher.
    #[must_use]
    pub fn into_sink_error(self, destination: DestinationId) -> SinkError {
        SinkError::Transient {
            destination,
            sqlstate: self.sqlstate,
            redacted_message: self.redacted_message,
        }
    }
}

impl From<&WriteError> for WriteFailure {
    fn from(err: &WriteError) -> Self {
        Self {
            sqlstate: err.sqlstate().to_owned(),
            redacted_message: err.redacted_message(),
        }
    }
}

enum Ensure {
    Ready,
    Skip(TableError),
}

struct ClaimedPartition {
    partition: i32,
    position: Option<StoredPosition>,
    incarnation: i64,
}

struct Fence {
    writer: String,
    stream: String,
    parts: Vec<ClaimedPartition>,
}

/// One store, one schema cache, one flush owner.
pub struct Flusher<S> {
    store: S,
    schema: SchemaGuard,
    policy: SchemaPolicy,
    fence: Option<Fence>,
    bad_row_limit: NonZeroU32,
    runs: BTreeMap<i32, u32>,
}

/// Rows and dead letters accepted by one fenced commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Flushed {
    /// Rows the store reported as durable.
    pub rows: u64,
    /// Dead letters in the same commit.
    pub parked: u32,
}

/// `flush` failed. Every variant ends the task. None moved a durable position
/// except a `Transient` from `COMMIT` itself, whose outcome is unknown.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FlushError {
    /// Retryable store error, including a `COMMIT` error.
    #[error("transient")]
    Transient,
    /// The stored incarnation does not match this claim.
    #[error("fenced")]
    Fenced,
    /// Schema, permanent driver error, or a `next` the claim cannot accept.
    #[error(transparent)]
    Fatal(#[from] SinkError),
    /// Consecutive bad rows on one partition passed the limit. Nothing was sent.
    #[error("bad-row limit")]
    BadRowLimit {
        /// Partition whose run crossed the limit.
        partition: i32,
        /// Configured limit.
        limit: NonZeroU32,
    },
}

impl<S: Store> Flusher<S> {
    fn writer(&self) -> &str {
        self.fence
            .as_ref()
            .map(|fence| fence.writer.as_str())
            .unwrap_or("")
    }

    /// Idle flusher. The store connects on its first verb.
    #[must_use]
    pub fn new(store: S, policy: SchemaPolicy) -> Self {
        Self {
            store,
            schema: SchemaGuard::new(),
            policy,
            fence: None,
            bad_row_limit: DEFAULT_BAD_ROW_LIMIT,
            runs: BTreeMap::new(),
        }
    }

    /// Replaces the limit. [`Self::claim`] starts at [`DEFAULT_BAD_ROW_LIMIT`].
    #[must_use]
    pub fn with_bad_row_limit(mut self, limit: NonZeroU32) -> Self {
        self.bad_row_limit = limit;
        self
    }

    #[cfg(test)]
    pub(crate) fn store(&self) -> &S {
        &self.store
    }

    #[cfg(test)]
    pub(crate) fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// Tables currently held.
    pub fn holds(&self) -> impl Iterator<Item = &ObjectName> {
        self.schema.held_tables()
    }

    /// Drop HOLD and cached columns for `table`.
    pub fn release(&mut self, table: &ObjectName) {
        self.schema.release(table);
    }

    /// Discovered columns of `table`. Runs discover on a cache miss.
    ///
    /// `Ok(None)` means the table does not exist. Columns whose warehouse type
    /// is outside [`stair_bridge::LogicalType`] are omitted.
    ///
    /// # Errors
    ///
    /// [`FlushError::Transient`] when discover is retryable.
    /// [`FlushError::Fatal`] when discover is permanent.
    pub async fn table_columns(
        &mut self,
        table: &ObjectName,
    ) -> Result<Option<Vec<LogicalColumn>>, FlushError> {
        if self.schema.known(table).is_none() {
            match self.store.discover(table).await {
                Err(err) => return Err(discover_error(self.writer(), &err)),
                Ok(None) => return Ok(None),
                Ok(Some(cols)) => self.schema.remember(table.clone(), cols),
            }
        }
        let known = self.schema.known(table).expect("remembered after discover");
        Ok(Some(logical_columns(known)))
    }

    /// Ensure schema per table, then commit the ready tables with no progress row.
    ///
    /// A zero-row table is ensure-only. A held or permanently refused table lands
    /// in [`Written::table_errors`] and the other tables still write.
    ///
    /// # Errors
    ///
    /// [`WriteFailure`] when a store verb is retryable.
    pub async fn write(&mut self, tables: Vec<TableOps>) -> Result<Written, WriteFailure> {
        let mut table_errors = Vec::new();
        let mut ready = Vec::new();
        for ops in tables {
            match self.ensure(&ops).await? {
                Ensure::Ready if !ops.ops.is_empty() => ready.push(ops),
                Ensure::Ready => {}
                Ensure::Skip(err) => table_errors.push(err),
            }
        }

        let mut rows_written = 0;
        if !ready.is_empty() {
            let commit = Commit {
                before_commit: None,
                tables: &ready,
                parked: &[],
                progress: None,
            };
            let refused = match self.store.commit(&commit).await {
                Ok(committed) => {
                    rows_written = committed.rows_affected;
                    None
                }
                Err(CommitError::Transient(err)) => return Err(WriteFailure::from(&err)),
                Err(CommitError::Permanent {
                    sqlstate,
                    redacted_message,
                    ..
                }) => Some((sqlstate, redacted_message)),
                // Not reachable without a progress row; fail closed.
                Err(CommitError::Fenced) => Some((String::new(), "internal")),
            };
            if let Some((sqlstate, redacted_message)) = refused {
                table_errors.extend(ready.iter().map(|ops| TableError {
                    table: ops.table.clone(),
                    sqlstate: sqlstate.clone(),
                    redacted_message,
                }));
            }
        }

        Ok(Written {
            rows_written,
            plan_errors: Vec::new(),
            table_errors,
        })
    }
}

impl<S: ProgressStore> Flusher<S> {
    /// Claims `req` and remembers the fence the store returned.
    pub async fn claim(
        mut store: S,
        policy: SchemaPolicy,
        req: ClaimRequest,
    ) -> Result<(Self, State), ClaimError> {
        let state = store.claim(&req).await?;
        let parts = req
            .partitions
            .iter()
            .filter_map(|(partition, _)| {
                let found = state
                    .parts
                    .iter()
                    .find(|part| part.partition == *partition)?;
                Some(ClaimedPartition {
                    partition: *partition,
                    position: found.position.clone(),
                    incarnation: found.incarnation,
                })
            })
            .collect();
        let flusher = Self {
            store,
            schema: SchemaGuard::new(),
            policy,
            fence: Some(Fence {
                writer: req.writer,
                stream: req.stream,
                parts,
            }),
            bad_row_limit: DEFAULT_BAD_ROW_LIMIT,
            runs: BTreeMap::new(),
        };
        Ok((flusher, state))
    }

    /// Commits `work` and `next` under the claim. An error ends the task.
    ///
    /// `next` order uses [`StoredPosition::cmp_within`]; a position of another
    /// stream instance is `Fatal`. Every parked row without a timestamp takes
    /// the sink clock, read once here (A-76). `before_commit` runs inside the
    /// open transaction after the writes (D-PS7); `None` for every caller that
    /// does not republish.
    pub async fn flush(
        &mut self,
        work: Work,
        next: &[(i32, StoredPosition)],
        before_commit: Option<&dyn BeforeCommit>,
    ) -> Result<Flushed, FlushError> {
        let pending_runs = self.pending_runs(&work)?;
        self.precondition(next)?;
        let Work { tables, mut parked } = work;
        if next.is_empty() && (!parked.is_empty() || tables.iter().any(|ops| !ops.ops.is_empty())) {
            return Err(fatal_permanent(self.writer(), String::new(), "internal"));
        }
        let mut ready = Vec::new();
        for ops in tables {
            if self.policy.provisioned {
                self.check_provisioned(&ops).await?;
                if !ops.ops.is_empty() {
                    ready.push(ops);
                }
                continue;
            }
            match self.ensure(&ops).await {
                Err(_) => return Err(FlushError::Transient),
                Ok(Ensure::Skip(err)) => return Err(self.fatal_skip(err)),
                Ok(Ensure::Ready) if ops.ops.is_empty() => {}
                Ok(Ensure::Ready) => ready.push(ops),
            }
        }
        if parked.iter().any(|row| row.timestamp_ms.is_none()) {
            let now = sink_clock_ms();
            for row in &mut parked {
                row.timestamp_ms.get_or_insert(now);
            }
        }

        let progress = self.progress_from(next)?;
        let commit = Commit {
            before_commit,
            tables: &ready,
            parked: &parked,
            progress: Some(&progress),
        };
        match self.store.commit(&commit).await {
            Ok(committed) => {
                self.runs.extend(pending_runs);
                self.remember_next(next);
                Ok(Flushed {
                    rows: committed.rows_affected,
                    parked: u32::try_from(parked.len()).unwrap_or(u32::MAX),
                })
            }
            Err(CommitError::Transient(_)) => Err(FlushError::Transient),
            Err(CommitError::Fenced) => Err(FlushError::Fenced),
            Err(CommitError::Permanent {
                sqlstate,
                redacted_message,
                ..
            }) => Err(fatal_permanent(self.writer(), sqlstate, redacted_message)),
        }
    }

    fn pending_runs(&self, work: &Work) -> Result<BTreeMap<i32, u32>, FlushError> {
        let mut marks: BTreeMap<i32, Vec<(&StoredPosition, bool)>> = BTreeMap::new();
        for ops in &work.tables {
            for op in &ops.ops {
                marks
                    .entry(op.at.partition)
                    .or_default()
                    .push((&op.at.at, true));
            }
        }
        for parked in &work.parked {
            marks
                .entry(parked.at.partition)
                .or_default()
                .push((&parked.at.at, false));
        }
        let limit = self.bad_row_limit.get();
        let mut pending = BTreeMap::new();
        for (partition, mut rows) in marks {
            if rows.iter().any(|row| row.0.instance != rows[0].0.instance) {
                return Err(fatal_permanent(self.writer(), String::new(), "internal"));
            }
            rows.sort_by(|left, right| left.0.cmp_within(right.0).unwrap_or(Ordering::Equal));
            let mut run = self.runs.get(&partition).copied().unwrap_or(0);
            for (_, written) in rows {
                if written {
                    run = 0;
                } else if run >= limit {
                    return Err(FlushError::BadRowLimit {
                        partition,
                        limit: self.bad_row_limit,
                    });
                } else {
                    run += 1;
                }
            }
            pending.insert(partition, run);
        }
        Ok(pending)
    }

    fn precondition(&self, next: &[(i32, StoredPosition)]) -> Result<(), FlushError> {
        let Some(fence) = self.fence.as_ref() else {
            return Err(fatal_permanent("", String::new(), "internal"));
        };
        let mut seen = HashSet::with_capacity(next.len());
        for (partition, offset) in next {
            if !seen.insert(*partition) {
                return Err(fatal_permanent(&fence.writer, String::new(), "internal"));
            }
            let Some(claimed) = fence.parts.iter().find(|part| part.partition == *partition) else {
                return Err(fatal_permanent(&fence.writer, String::new(), "internal"));
            };
            if let Some(durable) = &claimed.position
                && !matches!(
                    offset.cmp_within(durable),
                    Some(Ordering::Equal | Ordering::Greater)
                )
            {
                return Err(fatal_permanent(&fence.writer, String::new(), "internal"));
            }
        }
        Ok(())
    }

    fn progress_from(&self, next: &[(i32, StoredPosition)]) -> Result<Progress, FlushError> {
        let Some(fence) = self.fence.as_ref() else {
            return Err(fatal_permanent("", String::new(), "internal"));
        };
        let mut parts = Vec::with_capacity(next.len());
        for (partition, offset) in next {
            let Some(claimed) = fence.parts.iter().find(|part| part.partition == *partition) else {
                return Err(fatal_permanent(&fence.writer, String::new(), "internal"));
            };
            parts.push(PartitionProgress {
                partition: *partition,
                next: offset.clone(),
                incarnation: claimed.incarnation,
            });
        }
        Ok(Progress {
            writer: fence.writer.clone(),
            stream: fence.stream.clone(),
            parts,
        })
    }

    fn remember_next(&mut self, next: &[(i32, StoredPosition)]) {
        let Some(fence) = self.fence.as_mut() else {
            return;
        };
        for (partition, offset) in next {
            if let Some(part) = fence
                .parts
                .iter_mut()
                .find(|part| part.partition == *partition)
            {
                part.position = Some(offset.clone());
            }
        }
    }

    fn fatal_skip(&self, err: TableError) -> FlushError {
        let destination = DestinationId::new(self.writer());
        if err.redacted_message == SCHEMA_BREAKING {
            let diff = self
                .schema
                .hold_diff(&err.table)
                .cloned()
                .unwrap_or_default();
            return FlushError::Fatal(SinkError::SchemaBreaking {
                destination,
                table: err.table,
                diff,
            });
        }
        FlushError::Fatal(SinkError::Permanent {
            destination,
            sqlstate: err.sqlstate,
            redacted_message: err.redacted_message,
        })
    }
}

impl<S: Store> Flusher<S> {
    /// [`SchemaPolicy::provisioned`]: the controller made the relation. Discover
    /// once per table and keep the result. A missing relation or columns that
    /// differ from `ops.columns` end the task; no DDL verb is ever called (D-RW11).
    async fn check_provisioned(&mut self, ops: &TableOps) -> Result<(), FlushError> {
        if self.schema.known(&ops.table).is_none() {
            match self.store.discover(&ops.table).await {
                Err(err) => return Err(discover_error(self.writer(), &err)),
                Ok(None) => return Err(self.drifted(&ops.table, SchemaDiff::default())),
                Ok(Some(cols)) => self.schema.remember(ops.table.clone(), cols),
            }
        }
        let known = self
            .schema
            .known(&ops.table)
            .expect("remembered after discover");
        let (change, diff) = classify_change(known, &ops.columns, &ops.key);
        match change {
            SchemaChange::None => Ok(()),
            SchemaChange::Additive | SchemaChange::Widening | SchemaChange::Breaking => {
                Err(self.drifted(&ops.table, diff))
            }
        }
    }

    fn drifted(&self, table: &ObjectName, diff: SchemaDiff) -> FlushError {
        FlushError::Fatal(SinkError::SchemaBreaking {
            destination: DestinationId::new(self.writer()),
            table: table.clone(),
            diff,
        })
    }

    async fn ensure(&mut self, ops: &TableOps) -> Result<Ensure, WriteFailure> {
        if self.schema.is_held(&ops.table) {
            return Ok(Ensure::Skip(schema_breaking(&ops.table)));
        }

        if self.schema.known(&ops.table).is_none() {
            match self.store.discover(&ops.table).await {
                Err(err) => return table_write_err(&ops.table, &err),
                Ok(None) => {
                    let created = self
                        .store
                        .create_table(&ops.table, &ops.columns, &ops.key)
                        .await;
                    if let Err(err) = created {
                        return table_write_err(&ops.table, &err);
                    }
                    let cached = ops
                        .columns
                        .iter()
                        .map(|c| DiscoveredColumn::new(c.name.clone(), Some(c.ty)))
                        .collect();
                    self.schema.remember(ops.table.clone(), cached);
                    return Ok(Ensure::Ready);
                }
                Ok(Some(cols)) => self.schema.remember(ops.table.clone(), cols),
            }
        }

        let known = self
            .schema
            .known(&ops.table)
            .expect("remembered after discover or create")
            .to_vec();
        let (change, diff) = classify_change(&known, &ops.columns, &ops.key);
        match change {
            SchemaChange::None => Ok(Ensure::Ready),
            SchemaChange::Additive | SchemaChange::Widening => {
                if !self.policy_allows(change, &diff) {
                    return Ok(Ensure::Skip(self.hold_breaking(&ops.table, diff)));
                }
                tracing::warn!(table = %ops.table, diff = %diff, "applying schema change");
                let applied = self
                    .store
                    .apply_columns(&ops.table, &diff.added, &diff.widened)
                    .await;
                if let Err(err) = applied {
                    return table_write_err(&ops.table, &err);
                }
                self.schema
                    .remember(ops.table.clone(), recache(&known, &diff));
                Ok(Ensure::Ready)
            }
            SchemaChange::Breaking => Ok(Ensure::Skip(self.hold_breaking(&ops.table, diff))),
        }
    }

    fn policy_allows(&self, change: SchemaChange, diff: &SchemaDiff) -> bool {
        match change {
            SchemaChange::None | SchemaChange::Breaking => false,
            SchemaChange::Additive => self.policy.auto_add_columns,
            SchemaChange::Widening => diff.added.is_empty() || self.policy.auto_add_columns,
        }
    }

    fn hold_breaking(&mut self, table: &ObjectName, diff: SchemaDiff) -> TableError {
        self.schema
            .apply_hold_policy(table.clone(), diff, &self.policy);
        schema_breaking(table)
    }
}

/// Sink wall clock in epoch milliseconds. Dead letters without a record time take it.
fn sink_clock_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}

fn fatal_permanent(writer: &str, sqlstate: String, redacted_message: &'static str) -> FlushError {
    FlushError::Fatal(SinkError::Permanent {
        destination: DestinationId::new(writer),
        sqlstate,
        redacted_message,
    })
}

fn schema_breaking(table: &ObjectName) -> TableError {
    TableError {
        table: table.clone(),
        sqlstate: String::new(),
        redacted_message: SCHEMA_BREAKING,
    }
}

fn logical_columns(known: &[DiscoveredColumn]) -> Vec<LogicalColumn> {
    known
        .iter()
        .filter_map(|column| {
            column
                .ty
                .map(|ty| LogicalColumn::new(column.name.clone(), ty))
        })
        .collect()
}

fn discover_error(writer: &str, err: &WriteError) -> FlushError {
    match err.retry_hint() {
        RetryHint::Retryable => FlushError::Transient,
        RetryHint::Permanent => {
            fatal_permanent(writer, err.sqlstate().to_owned(), err.redacted_message())
        }
    }
}

fn table_write_err(table: &ObjectName, err: &WriteError) -> Result<Ensure, WriteFailure> {
    match err.retry_hint() {
        RetryHint::Retryable => Err(WriteFailure::from(err)),
        RetryHint::Permanent => Ok(Ensure::Skip(TableError {
            table: table.clone(),
            sqlstate: err.sqlstate().to_owned(),
            redacted_message: err.redacted_message(),
        })),
    }
}

fn recache(known: &[DiscoveredColumn], diff: &SchemaDiff) -> Vec<DiscoveredColumn> {
    let mut out = known.to_vec();
    for col in &diff.widened {
        if let Some(existing) = out.iter_mut().find(|c| c.name == col.name) {
            existing.ty = Some(col.ty);
        }
    }
    for col in &diff.added {
        out.push(DiscoveredColumn::new(col.name.clone(), Some(col.ty)));
    }
    out
}

#[cfg(test)]
#[path = "flusher_tests.rs"]
mod tests;
