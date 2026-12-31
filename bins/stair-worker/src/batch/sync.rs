// SPDX-License-Identifier: Apache-2.0
//! The sync of a synced table after its view (P12.48 ST6, ST7, E3): what changed between two
//! snapshots of the view goes to Postgres, which merges it. The worker keeps a digest of each
//! old key and row; Postgres then compares values.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{
    DataType, Float64Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use arrow::row::{RowConverter, SortField};
use datafusion::common::utils::memory::estimate_memory_size;
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::physical_plan::{SendableRecordBatchStream, execute_stream};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use sha2::{Digest as _, Sha256};
use stair_batch::lake_table_provider;
use stair_bridge::provision::PgRelation;
use stair_bridge::schedule::{self, Attempt, RunError, RunErrorCode};
use stair_bridge::synced::{self, Compare, Owner, Stage, SyncColumn, SyncShape, SyncValue};
use stair_bridge::{
    ColumnName, LogicalType, ObjectName, PgSchema, PgSession, RetryHint, WriteError,
};
use stair_org::{ColumnType, SyncTarget, SyncedTable};
use tokio::time::{Instant, timeout_at};

use super::org_db::{DbStop, Hold, OrgDb};
use super::sources::LoadedTable;
use super::view::query_error;

/// The first 16 bytes of the SHA-256 of a key or a row in Arrow's row encoding.
type Digest = [u8; 16];

/// What the worker keeps of one row of the old snapshot, beside the digest of its key.
struct OldRow {
    row: Digest,
    /// The new snapshot has the key.
    seen: bool,
}

/// What a [`diff`] ended with.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Difference {
    /// The sink got this many changed rows and gone keys together.
    Rows(u64),
    /// The memory pool cannot hold the old snapshot's digests. The sink got nothing.
    TooLarge,
}

/// A synced table that one view of a pipeline fills.
#[derive(Debug, Clone)]
pub(crate) struct FedTable {
    pub(crate) view: String,
    /// The table's label.
    pub(crate) label: String,
    pub(crate) shape: SyncShape,
}

impl FedTable {
    /// What the document says of the table, and where the controller says it is (PD4).
    ///
    /// # Errors
    ///
    /// Names the part of the input that is not a name or not a type of a table.
    pub(crate) fn new(synced: &SyncedTable, target: &SyncTarget) -> Result<Self, &'static str> {
        let columns = target
            .columns
            .iter()
            .map(|(id, name, ty)| {
                let owner = if synced.key.contains(name) {
                    Owner::Key
                } else if synced.own.contains(name) {
                    Owner::Own
                } else {
                    Owner::Pipeline
                };
                Ok(SyncColumn {
                    id: *id,
                    name: ColumnName::new(name),
                    ty: logical_type(*ty).ok_or("a column has a type a table cannot store")?,
                    owner,
                    returned: synced.refreshed.contains(name),
                })
            })
            .collect::<Result<_, &'static str>>()?;
        Ok(Self {
            view: synced.view.clone(),
            label: synced.table.clone(),
            shape: SyncShape {
                table_id: target.table_id,
                relation: PgRelation {
                    schema: PgSchema::new(target.schema.as_str())
                        .map_err(|_| "the schema is not an identifier")?,
                    table: ObjectName::new(target.relation.as_str()),
                },
                columns,
            },
        })
    }
}

fn logical_type(ty: ColumnType) -> Option<LogicalType> {
    Some(match ty {
        ColumnType::Integer => LogicalType::Integer,
        ColumnType::Bigint => LogicalType::BigInt,
        ColumnType::DoublePrecision => LogicalType::DoublePrecision,
        ColumnType::Text => LogicalType::Text,
        ColumnType::Varchar => LogicalType::Varchar,
        ColumnType::Boolean => LogicalType::Boolean,
        ColumnType::Timestamp => LogicalType::Timestamp,
        ColumnType::Timestamptz => LogicalType::Timestamptz,
        ColumnType::Bytea => LogicalType::Bytea,
        ColumnType::Jsonb => LogicalType::Jsonb,
        ColumnType::Date | ColumnType::Interval => return None,
    })
}

/// Why a try of a sync did not end (E7).
#[derive(Debug)]
pub(crate) enum SyncError {
    /// The lake catalog did not answer. The try is not counted.
    Unreachable(String),
    /// The try did not get a table's lock, so it is not counted (ST7). A deadlock counts too.
    Busy,
    /// The view's rows cannot go into the table: the rule or the SQLSTATE, never a value.
    Refused(RunError),
    Failed(RunError),
    /// The run is no longer this attempt's.
    Canceled,
    /// The attempt ends, or the database is lost.
    Stopped(DbStop),
}

fn refused(reason: &str) -> SyncError {
    SyncError::Refused(RunError {
        code: RunErrorCode::SyncRowRefused,
        detail: Some(reason.to_owned()),
    })
}

fn failed(detail: Option<String>) -> SyncError {
    SyncError::Failed(RunError {
        code: RunErrorCode::ViewFailed,
        detail,
    })
}

impl From<WriteError> for SyncError {
    fn from(error: WriteError) -> Self {
        let sqlstate = error.sqlstate();
        if error.is_lock_busy() {
            return Self::Busy;
        }
        // A null, a second row of a key, a check, and a value that the type cannot hold.
        if matches!(sqlstate, "23502" | "23505" | "23514") || sqlstate.starts_with("22") {
            return refused(sqlstate);
        }
        // No SQLSTATE and worth a retry is a failure of the transport or of the login.
        let lost = sqlstate.is_empty() && error.retry_hint() == RetryHint::Retryable
            || sqlstate.starts_with("08")
            || sqlstate.starts_with("57P")
            || error.is_login_refusal();
        if lost {
            return Self::Stopped(DbStop::Postgres(error));
        }
        // The message is a fixed key, so it quotes no row.
        tracing::warn!(sqlstate, error = error.redacted_message(), "a sync failed");
        failed((!sqlstate.is_empty()).then(|| sqlstate.to_owned()))
    }
}

impl From<DbStop> for SyncError {
    fn from(stopped: DbStop) -> Self {
        match stopped {
            DbStop::Postgres(error) => error.into(),
            other => Self::Stopped(other),
        }
    }
}

impl DiffSink for Stage<'_> {
    async fn rows(&mut self, batch: &[Vec<SyncValue>]) -> Result<(), SyncError> {
        Ok(Stage::rows(self, batch).await?)
    }

    async fn gone(&mut self, keys: &[Vec<SyncValue>]) -> Result<(), SyncError> {
        Ok(Stage::gone(self, keys).await?)
    }

    async fn alive(&mut self) -> Result<(), SyncError> {
        Ok(Stage::alive(self).await?)
    }
}

/// One try of the sync of `table` to the snapshot of `view` that the run committed (E3).
/// Returns the number of rows that changed; 0 also when a commit whose reply was lost had
/// landed.
///
/// # Errors
///
/// See [`SyncError`]. Only a lost reply to the commit leaves anything changed.
pub(crate) async fn sync(
    db: &mut OrgDb,
    view: &LoadedTable,
    table: &SyncShape,
    attempt: &Attempt,
    pool: &Arc<dyn MemoryPool>,
) -> Result<u64, SyncError> {
    let (new, key) = compared(view, table)?;
    let snapshot = new.snapshot_id.ok_or_else(|| failed(None))?;
    loop {
        let applied = db
            .transaction(Hold::Nothing, async |session| {
                synced::applied_snapshot(session, table.table_id).await
            })
            .await?;
        if applied == Some(snapshot) {
            return Ok(0);
        }
        // A snapshot that expired cannot be compared with, so every row is sent.
        let old = LoadedTable {
            snapshot_id: applied.filter(|&id| new.table.metadata().snapshot_by_id(id).is_some()),
            ..new.clone()
        };
        let merged = db
            .staged(
                async |session| stage(session, table, &old, &new, &key, pool).await,
                Hold::TaskAndDocument,
                async |session, how| {
                    if !schedule::lock_attempt(session, attempt).await? {
                        return Err(SyncError::Canceled);
                    }
                    // An admin action or another try moved it: the comparison is of no use.
                    if synced::applied_snapshot(session, table.table_id).await? != applied {
                        return Ok(None);
                    }
                    Ok(Some(synced::merge(session, table, how, snapshot).await?))
                },
            )
            .await?;
        if let Some(changed) = merged {
            return Ok(changed);
        }
    }
}

/// The view's table with the columns that a sync sends, in the order of the table's columns,
/// and the positions of the key among them.
fn compared(view: &LoadedTable, table: &SyncShape) -> Result<(LoadedTable, Vec<usize>), SyncError> {
    let mut columns = Vec::new();
    let mut key = Vec::new();
    for column in &table.columns {
        if column.owner != Owner::Key && !column.returned {
            continue;
        }
        if column.owner == Owner::Key {
            key.push(columns.len());
        }
        let found = view
            .columns
            .iter()
            .find(|(_, name)| name == column.name.as_str())
            .ok_or_else(|| failed(None))?;
        columns.push(found.clone());
    }
    let new = LoadedTable {
        columns,
        ..view.clone()
    };
    Ok((new, key))
}

/// Copies what the merge needs into its temporary tables: what changed since `old`, or every
/// row of `new` when there is no `old` or the pool cannot compare.
async fn stage(
    db: &mut PgSession,
    table: &SyncShape,
    old: &LoadedTable,
    new: &LoadedTable,
    key: &[usize],
    pool: &Arc<dyn MemoryPool>,
) -> Result<Compare, SyncError> {
    let mut out = Stage::open(db, table).await?;
    let mut how = match old.snapshot_id {
        Some(_) => Compare::Sent,
        None => Compare::Full,
    };
    if diff(old, new, key, pool, &mut out).await? == Difference::TooLarge {
        how = Compare::Full;
        let none = LoadedTable {
            snapshot_id: None,
            ..new.clone()
        };
        diff(&none, new, key, pool, &mut out).await?;
    }
    out.close().await?;
    Ok(how)
}

/// Takes what a [`diff`] finds, in batches. A sink refuses a second row of a key that it was
/// given, as the primary key of a `Stage` does: `diff` sees every other double key.
pub(crate) trait DiffSink {
    /// New and changed rows, each with the columns of the new table in their order.
    async fn rows(&mut self, batch: &[Vec<SyncValue>]) -> Result<(), SyncError>;
    /// Keys that the view no longer returns, each with the key columns in the order of `key`.
    async fn gone(&mut self, keys: &[Vec<SyncValue>]) -> Result<(), SyncError>;
    /// Called every [`ALIVE_EVERY`] while the comparison only reads.
    async fn alive(&mut self) -> Result<(), SyncError> {
        Ok(())
    }
}

/// Well under the 10 s after which Postgres ends a silent transaction (P13.11 D5).
const ALIVE_EVERY: Duration = Duration::from_secs(2);

/// Waits for `work`, and tells `out` that the reader lives each [`ALIVE_EVERY`] since `said`.
async fn talking<T>(
    said: &mut Instant,
    out: &mut impl DiffSink,
    work: impl Future<Output = T>,
) -> Result<T, SyncError> {
    let mut work = pin!(work);
    loop {
        // Work that is always ready would otherwise never let the time come up.
        if said.elapsed() >= ALIVE_EVERY {
            out.alive().await?;
            *said = Instant::now();
        }
        if let Ok(done) = timeout_at(*said + ALIVE_EVERY, &mut work).await {
            return Ok(done);
        }
    }
}

/// Compares the pinned snapshots of `old` and `new` by key, and gives the changed rows and the
/// gone keys to `out`. Both are read with the columns of `new`, of which `key` names the key's
/// positions. An `old` with no snapshot is empty, so every row is new and nothing is kept.
///
/// A row whose values Postgres calls equal can be sent, such as `0` turned into `-0`.
///
/// # Errors
///
/// [`SyncError::Refused`] for a null or double key, [`SyncError::Failed`] when a snapshot
/// cannot be read, and what `out` answers.
pub(crate) async fn diff(
    old: &LoadedTable,
    new: &LoadedTable,
    key: &[usize],
    pool: &Arc<dyn MemoryPool>,
    out: &mut impl DiffSink,
) -> Result<Difference, SyncError> {
    let columns: Vec<u32> = new.columns.iter().map(|(id, _)| *id).collect();
    let key_columns: Vec<u32> = key.iter().map(|&at| columns[at]).collect();
    let kept_memory = MemoryConsumer::new("sync.diff").register(pool);
    let mut kept: HashMap<Digest, OldRow> = HashMap::new();

    let mut said = Instant::now();
    let mut batches = talking(&mut said, out, read(old, &columns)).await??;
    while let Some(batch) = talking(&mut said, out, batches.try_next())
        .await?
        .map_err(unread)?
    {
        let keys_after = kept.len() + batch.num_rows();
        let held = estimate_memory_size::<(Digest, OldRow)>(keys_after, 0)
            .and_then(|bytes| kept_memory.try_resize(bytes));
        if held.is_err() {
            return Ok(Difference::TooLarge);
        }
        let keys = key_digests(&at_positions(batch.columns(), key))?;
        let rows = digests(batch.columns())?;
        let old_rows = rows.into_iter().map(|row| OldRow { row, seen: false });
        kept.extend(keys.into_iter().zip(old_rows));
    }

    let mut sent = 0;
    let mut batches = talking(&mut said, out, read(new, &columns)).await??;
    while let Some(batch) = talking(&mut said, out, batches.try_next())
        .await?
        .map_err(unread)?
    {
        let key_arrays = at_positions(batch.columns(), key);
        if key_arrays.iter().any(|array| array.null_count() > 0) {
            return Err(refused("a key is null"));
        }
        let keys = key_digests(&key_arrays)?;
        let rows = digests(batch.columns())?;
        let mut changed = Vec::new();
        for (at, (key, row)) in keys.iter().zip(&rows).enumerate() {
            match kept.get_mut(key) {
                Some(old) if old.seen => return Err(refused("two rows have one key")),
                Some(old) => {
                    old.seen = true;
                    if old.row != *row {
                        changed.push(at);
                    }
                }
                None => changed.push(at),
            }
        }
        if !changed.is_empty() {
            out.rows(&sync_rows(batch.columns(), &changed)?).await?;
            sent += changed.len() as u64;
        }
    }

    if kept.values().all(|old| old.seen) {
        return Ok(Difference::Rows(sent));
    }
    // A digest does not give its key back, so the keys of the old snapshot are read again.
    let mut batches = talking(&mut said, out, read(old, &key_columns)).await??;
    while let Some(batch) = talking(&mut said, out, batches.try_next())
        .await?
        .map_err(unread)?
    {
        let gone: Vec<usize> = key_digests(batch.columns())?
            .iter()
            .enumerate()
            .filter(|(_, key)| kept.get(*key).is_some_and(|old| !old.seen))
            .map(|(at, _)| at)
            .collect();
        if !gone.is_empty() {
            out.gone(&sync_rows(batch.columns(), &gone)?).await?;
            sent += gone.len() as u64;
        }
    }
    Ok(Difference::Rows(sent))
}

/// The columns with the ids `columns`, in that order, of the snapshot that `table` pinned. A
/// column that the snapshot does not have yet reads as null.
///
/// The batches in flight are not counted on the task's pool, so that only the digests can be
/// too large, before the sink got anything.
async fn read(
    table: &LoadedTable,
    columns: &[u32],
) -> Result<SendableRecordBatchStream, SyncError> {
    let provider = lake_table_provider(table.table.clone(), table.snapshot_id, &[])
        .map_err(|error| unread(DataFusionError::External(Box::new(error))))?;
    let schema = provider.schema();
    let projection = columns
        .iter()
        .map(|id| schema.index_of(&format!("c{id}")))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| unread(error.into()))?;
    let session = SessionContext::new();
    let plan = provider
        .scan(&session.state(), Some(&projection), &[], None)
        .await
        .map_err(unread)?;
    execute_stream(plan, session.task_ctx()).map_err(unread)
}

fn unread(error: DataFusionError) -> SyncError {
    SyncError::Failed(query_error(&error))
}

fn at_positions(columns: &[ArrayRef], positions: &[usize]) -> Vec<ArrayRef> {
    positions
        .iter()
        .map(|&at| Arc::clone(&columns[at]))
        .collect()
}

/// One digest for each key of `columns`, equal when Postgres calls the keys equal: `0` and
/// `-0` are one `double` key, and so are all `NaN`s.
fn key_digests(columns: &[ArrayRef]) -> Result<Vec<Digest>, SyncError> {
    let compared: Vec<ArrayRef> = columns
        .iter()
        .map(|column| match column.as_primitive_opt::<Float64Type>() {
            Some(doubles) => Arc::new(doubles.unary::<_, Float64Type>(|value| match value {
                0.0 => 0.0,
                value if value.is_nan() => f64::NAN,
                value => value,
            })) as ArrayRef,
            None => Arc::clone(column),
        })
        .collect();
    digests(&compared)
}

/// One digest for each row of `columns`, equal only for the same bits.
fn digests(columns: &[ArrayRef]) -> Result<Vec<Digest>, SyncError> {
    let fields = columns
        .iter()
        .map(|column| SortField::new(column.data_type().clone()))
        .collect();
    let encoded = RowConverter::new(fields)
        .and_then(|converter| converter.convert_columns(columns))
        .map_err(|error| unread(error.into()))?;
    Ok(encoded
        .iter()
        .map(|row| {
            let mut digest = Digest::default();
            digest.copy_from_slice(&Sha256::digest(row.as_ref())[..16]);
            digest
        })
        .collect())
}

/// The rows `rows` of `columns` in the form that a `Stage` sends.
fn sync_rows(columns: &[ArrayRef], rows: &[usize]) -> Result<Vec<Vec<SyncValue>>, SyncError> {
    rows.iter()
        .map(|&row| {
            columns
                .iter()
                .map(|column| sync_value(column, row))
                .collect()
        })
        .collect()
}

/// A value of one of the types that a view stores. A double keeps its bits.
fn sync_value(column: &ArrayRef, row: usize) -> Result<SyncValue, SyncError> {
    if column.is_null(row) {
        return Ok(SyncValue::Null);
    }
    Ok(match column.data_type() {
        DataType::Boolean => SyncValue::Bool(column.as_boolean().value(row)),
        DataType::Int32 => SyncValue::Integer(column.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => SyncValue::BigInt(column.as_primitive::<Int64Type>().value(row)),
        DataType::Float64 => SyncValue::Double(column.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => SyncValue::Text(column.as_string::<i32>().value(row).to_owned()),
        DataType::LargeBinary => SyncValue::Bytes(column.as_binary::<i64>().value(row).to_vec()),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let micros = column.as_primitive::<TimestampMicrosecondType>().value(row);
            match zone {
                Some(_) => SyncValue::Timestamptz(micros),
                None => SyncValue::Timestamp(micros),
            }
        }
        other => {
            return Err(unread(DataFusionError::Internal(format!(
                "a view's table has a column of type {other}"
            ))));
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow::array::{
        BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use stair_org::{ColumnType, MaterializedView};
    use uuid::Uuid;

    use super::*;
    use crate::batch::view::stored_columns;
    use crate::batch::view::testing::{Lake, stream, view};

    #[derive(Default)]
    struct Listed {
        rows: Vec<Vec<SyncValue>>,
        gone: Vec<Vec<SyncValue>>,
    }

    #[derive(Default)]
    struct Heard(u32);

    impl DiffSink for Heard {
        async fn rows(&mut self, _: &[Vec<SyncValue>]) -> Result<(), SyncError> {
            Ok(())
        }

        async fn gone(&mut self, _: &[Vec<SyncValue>]) -> Result<(), SyncError> {
            Ok(())
        }

        async fn alive(&mut self) -> Result<(), SyncError> {
            self.0 += 1;
            Ok(())
        }
    }

    /// A long read speaks within each 10 s, and so do many short ones.
    #[tokio::test(start_paused = true)]
    async fn p1311_a_comparison_that_only_reads_keeps_its_transaction_alive() {
        let (mut heard, mut said) = (Heard::default(), Instant::now());
        let long = tokio::time::sleep(Duration::from_secs(31));
        talking(&mut said, &mut heard, long).await.expect("waits");
        assert_eq!(heard.0, 15);

        for _ in 0..8 {
            tokio::time::advance(Duration::from_millis(500)).await;
            let ready = std::future::ready(());
            talking(&mut said, &mut heard, ready).await.expect("ready");
        }
        assert_eq!(heard.0, 17);
    }

    impl DiffSink for Listed {
        async fn rows(&mut self, batch: &[Vec<SyncValue>]) -> Result<(), SyncError> {
            self.rows.extend_from_slice(batch);
            Ok(())
        }

        async fn gone(&mut self, keys: &[Vec<SyncValue>]) -> Result<(), SyncError> {
            self.gone.extend_from_slice(keys);
            Ok(())
        }
    }

    /// A view's table in an in-memory catalog, one snapshot per [`Snapshots::commit`].
    struct Snapshots {
        lake: Lake,
        view: MaterializedView,
    }

    impl Snapshots {
        async fn new(tag: &str, columns: &[(&str, ColumnType)]) -> Self {
            let columns: Vec<_> = columns.iter().map(|(n, ty)| (*n, *ty, true)).collect();
            Self {
                lake: Lake::new(tag).await,
                view: view("v", &columns, "select 1"),
            }
        }

        async fn commit(&self, arrays: Vec<ArrayRef>) -> LoadedTable {
            let fields: Vec<_> = self
                .view
                .columns
                .iter()
                .zip(&arrays)
                .map(|(column, array)| Field::new(&column.name, array.data_type().clone(), true))
                .collect();
            let batch =
                RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a batch");
            self.lake
                .writer(&["v"])
                .replace(
                    &self.view,
                    Uuid::new_v4(),
                    stream(vec![batch]),
                    async || Ok(true),
                )
                .await
                .expect("commit");
            let table = self.lake.load("v").await;
            let columns = stored_columns(&table).expect("columns");
            LoadedTable {
                snapshot_id: table.metadata().current_snapshot_id(),
                columns: columns.into_iter().map(|c| (c.id, c.name)).collect(),
                table,
            }
        }
    }

    /// `old`'s snapshot read through the handle of `new`, as a sync does.
    fn applied(old: &LoadedTable, new: &LoadedTable) -> LoadedTable {
        LoadedTable {
            snapshot_id: old.snapshot_id,
            ..new.clone()
        }
    }

    fn pool(bytes: usize) -> Arc<dyn MemoryPool> {
        Arc::new(GreedyMemoryPool::new(bytes))
    }

    async fn compare(
        old: &LoadedTable,
        new: &LoadedTable,
        key: &[usize],
    ) -> Result<Listed, SyncError> {
        let mut listed = Listed::default();
        let ended = diff(&applied(old, new), new, key, &pool(64 << 20), &mut listed).await?;
        let sent = (listed.rows.len() + listed.gone.len()) as u64;
        assert_eq!(ended, Difference::Rows(sent));
        Ok(listed)
    }

    fn refusal(ended: Result<Listed, SyncError>) -> String {
        match ended {
            Err(SyncError::Refused(error)) => error.detail.expect("a reason"),
            Err(error) => panic!("failed: {error:?}"),
            Ok(_) => panic!("not refused"),
        }
    }

    fn longs(values: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    fn texts(values: &[&str]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    fn doubles(values: &[f64]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    fn id(value: i64) -> SyncValue {
        SyncValue::BigInt(value)
    }

    fn text(value: &str) -> SyncValue {
        SyncValue::Text(value.to_owned())
    }

    const PAIR: [(&str, ColumnType); 2] = [("id", ColumnType::Bigint), ("name", ColumnType::Text)];

    fn pair(ids: &[i64], names: &[&str]) -> Vec<ArrayRef> {
        let ids: Vec<_> = ids.iter().copied().map(Some).collect();
        vec![longs(&ids), texts(names)]
    }

    /// The class that a try of a sync ends with when Postgres answers `sqlstate` (E7).
    #[test]
    fn sync_step_reads_the_class_of_each_postgres_error() {
        let ended = |sqlstate: &str| {
            let hint = RetryHint::Permanent;
            SyncError::from(WriteError::classified(sqlstate, hint, "internal", None))
        };
        for busy in ["55P03", "40P01"] {
            assert!(matches!(ended(busy), SyncError::Busy), "{busy}");
        }
        for value in ["23502", "23505", "23514", "22021", "22P02", "22008"] {
            let found = ended(value);
            assert!(
                matches!(&found, SyncError::Refused(error)
                    if error.code == RunErrorCode::SyncRowRefused
                        && error.detail.as_deref() == Some(value)),
                "{value}: {found:?}"
            );
        }
        for gone in ["08006", "57P01", "28P01"] {
            let found = ended(gone);
            assert!(matches!(found, SyncError::Stopped(_)), "{gone}: {found:?}");
        }
        let transport = SyncError::from(WriteError::transient("connection_closed"));
        assert!(matches!(transport, SyncError::Stopped(DbStop::Postgres(_))));
        // A refusal of this process has no SQLSTATE and is not a lost database.
        let ours = SyncError::from(WriteError::refused("synced row of another shape"));
        for found in [ended("42501"), ended("23503"), ours] {
            assert!(
                matches!(&found, SyncError::Failed(error) if error.code == RunErrorCode::ViewFailed),
                "{found:?}"
            );
        }
    }

    #[tokio::test]
    async fn snapshot_diff_equal_snapshots_give_nothing() {
        let snapshots = Snapshots::new("diff_equal", &PAIR).await;
        let old = snapshots.commit(pair(&[1, 2], &["a", "b"])).await;
        // The same rows in another order.
        let new = snapshots.commit(pair(&[2, 1], &["b", "a"])).await;
        assert_ne!(old.snapshot_id, new.snapshot_id);
        let listed = compare(&old, &new, &[0]).await.expect("diff");
        assert!(listed.rows.is_empty() && listed.gone.is_empty());
    }

    #[tokio::test]
    async fn snapshot_diff_gives_new_changed_and_gone_keys_of_the_pinned_snapshots() {
        let snapshots = Snapshots::new("diff_mixed", &PAIR).await;
        let old = snapshots.commit(pair(&[1, 2, 3], &["a", "b", "c"])).await;
        let new = snapshots.commit(pair(&[1, 2, 4], &["a", "B", "d"])).await;
        // A later snapshot is current. The comparison does not read it.
        snapshots.commit(pair(&[9], &["z"])).await;
        let mut listed = compare(&old, &new, &[0]).await.expect("diff");
        listed.rows.sort_by_key(|row| format!("{row:?}"));
        assert_eq!(
            listed.rows,
            [vec![id(2), text("B")], vec![id(4), text("d")]]
        );
        assert_eq!(listed.gone, [vec![id(3)]]);
    }

    #[tokio::test]
    async fn snapshot_diff_sends_the_row_of_one_changed_cell_of_each_type() {
        let columns = [
            ("id", ColumnType::Bigint),
            ("i", ColumnType::Integer),
            ("l", ColumnType::Bigint),
            ("d", ColumnType::DoublePrecision),
            ("t", ColumnType::Text),
            ("v", ColumnType::Varchar),
            ("b", ColumnType::Boolean),
            ("y", ColumnType::Bytea),
            ("s", ColumnType::Timestamp),
            ("z", ColumnType::Timestamptz),
        ];
        let snapshots = Snapshots::new("diff_types", &columns).await;
        let ids: Vec<i64> = (0..10).collect();
        // Column `changed` of row `changed` holds another value than the rest of its column.
        let cells = |changed: Option<usize>| -> Vec<ArrayRef> {
            let other = |column: usize, row: usize| row == column && changed == Some(column);
            let n = |column| (0..10).map(move |row| i64::from(other(column, row)));
            vec![
                longs(&ids.iter().copied().map(Some).collect::<Vec<_>>()),
                Arc::new(Int32Array::from_iter_values(
                    (0..10).map(|row| i32::from(other(1, row))),
                )),
                Arc::new(Int64Array::from_iter_values(n(2))),
                Arc::new(Float64Array::from_iter_values(n(3).map(|n| n as f64))),
                Arc::new(StringArray::from_iter_values(n(4).map(|n| n.to_string()))),
                Arc::new(StringArray::from_iter_values(n(5).map(|n| n.to_string()))),
                Arc::new(BooleanArray::from_iter(
                    (0..10).map(|row| Some(other(6, row))),
                )),
                Arc::new(BinaryArray::from_iter_values(n(7).map(|n| n.to_be_bytes()))),
                Arc::new(TimestampMicrosecondArray::from_iter_values(n(8))),
                Arc::new(TimestampMicrosecondArray::from_iter_values(n(9)).with_timezone("+00:00")),
            ]
        };
        let old = snapshots.commit(cells(None)).await;
        let unchanged = |row: i64| {
            vec![
                id(row),
                SyncValue::Integer(0),
                id(0),
                SyncValue::Double(0.0),
                text("0"),
                text("0"),
                SyncValue::Bool(false),
                SyncValue::Bytes(vec![0; 8]),
                SyncValue::Timestamp(0),
                SyncValue::Timestamptz(0),
            ]
        };
        let after = [
            SyncValue::Integer(1),
            id(1),
            SyncValue::Double(1.0),
            text("1"),
            text("1"),
            SyncValue::Bool(true),
            SyncValue::Bytes(1_i64.to_be_bytes().to_vec()),
            SyncValue::Timestamp(1),
            SyncValue::Timestamptz(1),
        ];
        for (column, value) in (1..10).zip(after) {
            let new = snapshots.commit(cells(Some(column))).await;
            let listed = compare(&old, &new, &[0]).await.expect("diff");
            let mut row = unchanged(column as i64);
            row[column] = value;
            assert_eq!(listed.rows, [row], "column {column}");
            assert!(listed.gone.is_empty(), "column {column}");
        }
        // A cell that becomes null is a change too.
        let mut arrays = cells(None);
        let names: Vec<_> = (0..10).map(|row| (row != 4).then_some("0")).collect();
        arrays[4] = Arc::new(StringArray::from(names));
        let new = snapshots.commit(arrays).await;
        let listed = compare(&old, &new, &[0]).await.expect("diff");
        let mut row = unchanged(4);
        row[4] = SyncValue::Null;
        assert_eq!(listed.rows, [row]);
    }

    #[tokio::test]
    async fn snapshot_diff_sends_a_zero_that_turns_negative() {
        let columns = [
            ("id", ColumnType::Bigint),
            ("d", ColumnType::DoublePrecision),
        ];
        let snapshots = Snapshots::new("diff_zero", &columns).await;
        let ids = longs(&[Some(1), Some(2)]);
        let old = snapshots
            .commit(vec![Arc::clone(&ids), doubles(&[0.0, f64::NAN])])
            .await;
        let new = snapshots
            .commit(vec![ids, doubles(&[-0.0, f64::NAN])])
            .await;
        let listed = compare(&old, &new, &[0]).await.expect("diff");
        let [row] = listed.rows.as_slice() else {
            panic!("one row: {:?}", listed.rows);
        };
        assert!(matches!(row[1], SyncValue::Double(d) if d.to_bits() == (-0.0_f64).to_bits()));
    }

    #[tokio::test]
    async fn snapshot_diff_tells_double_keys_apart_as_postgres_does() {
        let columns = [
            ("d", ColumnType::DoublePrecision),
            ("name", ColumnType::Text),
        ];
        let snapshots = Snapshots::new("diff_double_key", &columns).await;
        let old = snapshots
            .commit(vec![doubles(&[0.0, f64::NAN]), texts(&["a", "b"])])
            .await;

        // The same two keys with other bits: two changed rows, and no key is gone.
        let other_bits = snapshots
            .commit(vec![doubles(&[-0.0, -f64::NAN]), texts(&["a", "b"])])
            .await;
        let listed = compare(&old, &other_bits, &[0]).await.expect("diff");
        assert_eq!(listed.rows.len(), 2);
        assert!(listed.gone.is_empty());

        // The unchanged row is not sent, so the sink cannot see that `-0` is its key.
        let twice = snapshots
            .commit(vec![
                doubles(&[0.0, -0.0, f64::NAN]),
                texts(&["a", "c", "b"]),
            ])
            .await;
        assert_eq!(
            refusal(compare(&old, &twice, &[0]).await),
            "two rows have one key"
        );
    }

    #[tokio::test]
    async fn snapshot_diff_tells_keys_of_two_columns_apart() {
        let columns = [
            ("name", ColumnType::Text),
            ("shop", ColumnType::Text),
            ("day", ColumnType::Bigint),
        ];
        let snapshots = Snapshots::new("diff_composite", &columns).await;
        let rows = |names: &[&str], shops: &[&str], days: &[i64]| {
            let days: Vec<_> = days.iter().copied().map(Some).collect();
            vec![texts(names), texts(shops), longs(&days)]
        };
        let old = snapshots
            .commit(rows(&["x", "y", "z"], &["a", "a", "b"], &[1, 2, 1]))
            .await;
        let new = snapshots
            .commit(rows(&["x", "Y"], &["a", "a"], &[1, 2]))
            .await;
        // The key is the second and third column, and a gone key lists them in `key`'s order.
        let listed = compare(&old, &new, &[1, 2]).await.expect("diff");
        assert_eq!(listed.rows, [vec![text("Y"), text("a"), id(2)]]);
        assert_eq!(listed.gone, [vec![text("b"), id(1)]]);
    }

    #[tokio::test]
    async fn snapshot_diff_refuses_a_null_key_and_a_double_key() {
        let snapshots = Snapshots::new("diff_keys", &PAIR).await;
        let old = snapshots.commit(pair(&[1], &["a"])).await;

        let null = snapshots
            .commit(vec![longs(&[Some(1), None]), texts(&["a", "b"])])
            .await;
        assert_eq!(refusal(compare(&old, &null, &[0]).await), "a key is null");

        // Twice a key of the old snapshot, one of the two rows unchanged and so never sent.
        let twice = snapshots.commit(pair(&[1, 1], &["a", "b"])).await;
        assert_eq!(
            refusal(compare(&old, &twice, &[0]).await),
            "two rows have one key"
        );

        // Twice a new key: both rows reach the sink, whose primary key refuses the second.
        let new_twice = snapshots.commit(pair(&[1, 2, 2], &["a", "b", "c"])).await;
        let listed = compare(&old, &new_twice, &[0]).await.expect("diff");
        assert_eq!(listed.rows.len(), 2);
    }

    #[tokio::test]
    async fn snapshot_diff_answers_too_large_when_the_pool_refuses_and_sends_nothing() {
        let snapshots = Snapshots::new("diff_pool", &PAIR).await;
        let ids: Vec<i64> = (0..1_000).collect();
        let old = snapshots.commit(pair(&ids, &vec!["a"; 1_000])).await;
        let new = snapshots.commit(pair(&ids, &vec!["b"; 1_000])).await;

        let small = pool(4 << 10);
        let mut listed = Listed::default();
        let ended = diff(&applied(&old, &new), &new, &[0], &small, &mut listed)
            .await
            .expect("diff");
        assert_eq!(ended, Difference::TooLarge);
        assert!(listed.rows.is_empty() && listed.gone.is_empty());
        assert_eq!(small.reserved(), 0);

        let listed = compare(&old, &new, &[0]).await.expect("diff");
        assert_eq!(listed.rows.len(), 1_000);
    }

    #[tokio::test]
    async fn snapshot_diff_with_no_old_snapshot_sends_every_row_and_keeps_nothing() {
        let snapshots = Snapshots::new("diff_first", &PAIR).await;
        let new = snapshots.commit(pair(&[1, 2], &["a", "b"])).await;
        let none = LoadedTable {
            snapshot_id: None,
            ..new.clone()
        };
        let mut listed = Listed::default();
        let ended = diff(&none, &new, &[0], &pool(0), &mut listed)
            .await
            .expect("diff");
        assert_eq!(ended, Difference::Rows(2));
        assert_eq!(listed.rows.len(), 2);
    }

    #[tokio::test]
    async fn snapshot_diff_of_a_snapshot_that_is_gone_fails() {
        let snapshots = Snapshots::new("diff_expired", &PAIR).await;
        let new = snapshots.commit(pair(&[1], &["a"])).await;
        let expired = LoadedTable {
            snapshot_id: Some(1),
            ..new.clone()
        };
        let ended = diff(&expired, &new, &[0], &pool(1 << 20), &mut Listed::default()).await;
        assert!(
            matches!(&ended, Err(SyncError::Failed(error)) if error.code == RunErrorCode::ViewFailed),
            "{ended:?}"
        );
    }

    /// Rows by key, as a table that takes every difference holds them.
    type Model = BTreeMap<i64, (Option<i64>, String)>;

    #[tokio::test]
    async fn snapshot_diff_applied_to_the_old_rows_gives_the_new_ones() {
        let columns = [
            ("id", ColumnType::Bigint),
            ("n", ColumnType::Bigint),
            ("name", ColumnType::Text),
        ];
        let snapshots = Snapshots::new("diff_random", &columns).await;
        let arrays = |model: &Model| {
            vec![
                longs(&model.keys().copied().map(Some).collect::<Vec<_>>()),
                longs(&model.values().map(|row| row.0).collect::<Vec<_>>()),
                texts(&model.values().map(|row| row.1.as_str()).collect::<Vec<_>>()),
            ]
        };
        let mut rng = StdRng::seed_from_u64(48);
        let mut model = Model::new();
        let mut old = snapshots.commit(arrays(&model)).await;
        // 201 snapshots are 200 pairs.
        for round in 0..200 {
            let mut next = model.clone();
            for _ in 0..rng.random_range(0..8) {
                let key = rng.random_range(0..24);
                if rng.random_bool(0.3) {
                    next.remove(&key);
                } else {
                    let n = rng.random_bool(0.7).then(|| rng.random_range(0..3));
                    next.insert(key, (n, "ab"[rng.random_range(0..2)..].to_owned()));
                }
            }
            let new = snapshots.commit(arrays(&next)).await;
            let listed = compare(&old, &new, &[0]).await.expect("diff");

            let changed = next
                .iter()
                .filter(|(k, v)| model.get(k) != Some(*v))
                .count();
            assert_eq!(listed.rows.len(), changed, "round {round}");
            for row in &listed.rows {
                let [SyncValue::BigInt(key), n, SyncValue::Text(name)] = row.as_slice() else {
                    panic!("round {round}: {row:?}");
                };
                let n = match n {
                    SyncValue::BigInt(n) => Some(*n),
                    _ => None,
                };
                model.insert(*key, (n, name.clone()));
            }
            for key in &listed.gone {
                let [SyncValue::BigInt(key)] = key.as_slice() else {
                    panic!("round {round}: {key:?}");
                };
                assert!(model.remove(key).is_some(), "round {round}: gone {key}");
            }
            assert_eq!(model, next, "round {round}");
            old = new;
        }
    }
}
