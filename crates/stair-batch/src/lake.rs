// SPDX-License-Identifier: Apache-2.0
//! Pinned Iceberg Lake table, on the batch session's `org` schema and on the serving schema
//! (P12.37 PD5, PD7).
//!
//! Feature = `"iceberg"`. Wraps Layer 0 `Table::scan()` in the same two DF-54
//! layers as [`crate::scan::StagingProvider`] / `StagingExec`. Does not use
//! `iceberg-datafusion`.

use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use arrow::array::new_null_array;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result as DfResult, Statistics, project_schema};
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::Runtime;
use iceberg::arrow::{ArrowReaderBuilder, schema_to_arrow_schema};
use iceberg::expr::Predicate;
use iceberg::io::FileIO;
use iceberg::io::object_cache::ObjectCache;
use iceberg::scan::FileScanTask;
use iceberg::spec::DataContentType;
use iceberg::table::Table;
use stair_metrics::Timer;

use crate::lake_filter::to_predicate;
use crate::lake_footer::footer_file_io;
use crate::serve::{LakeReadStage, lake_read_manifests, lake_read_stage};
use crate::session::{BatchError, BatchSession};

pub(crate) struct LakeProvider {
    table: Table,
    /// `None`: the table has no snapshot yet and reads as empty.
    snapshot_id: Option<i64>,
    /// Declared column names; the stored fields are `c{id}`.
    schema: SchemaRef,
    /// The stored field name of each column of `schema`, in order.
    stored: Vec<String>,
    /// Whether the pinned snapshot's schema holds each column of `schema`, in order. A column
    /// added after the snapshot has no file that holds it and reads as null.
    present: Vec<bool>,
}

impl LakeProvider {
    /// Sync. Unknown snapshot id is [`BatchError::Plan`], not a catalog call. The schema is the
    /// table's current one, via [`schema_to_arrow_schema`]: a column added since the pinned
    /// snapshot reads as null in it. `columns` maps a field id to the declared name; a field it
    /// does not name keeps its stored name.
    pub(crate) fn try_new(
        table: Table,
        snapshot_id: Option<i64>,
        columns: &[(u32, String)],
    ) -> Result<Self, BatchError> {
        let shared = shared_manifests(&table)?;
        let table = table.with_object_cache(shared);
        let metadata = table.metadata();
        let pinned = match snapshot_id {
            Some(id) => metadata
                .snapshot_by_id(id)
                .ok_or_else(|| {
                    BatchError::Plan(DataFusionError::Plan(format!("snapshot {id} not found")))
                })?
                .schema(metadata)
                .map_err(iceberg_plan)?,
            None => Arc::clone(metadata.current_schema()),
        };
        let stored_schema =
            schema_to_arrow_schema(metadata.current_schema().as_ref()).map_err(iceberg_plan)?;
        let stored: Vec<String> = stored_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        let fields: Vec<_> = stored_schema
            .fields()
            .iter()
            .map(|field| {
                let declared = columns
                    .iter()
                    .find(|(id, _)| format!("c{id}") == *field.name())
                    .map(|(_, name)| name.clone());
                match declared {
                    Some(name) => Arc::new(field.as_ref().clone().with_name(name)),
                    None => Arc::clone(field),
                }
            })
            .collect();
        let present = stored
            .iter()
            .map(|name| pinned.field_by_name(name).is_some())
            .collect();
        Ok(Self {
            table,
            snapshot_id,
            schema: Arc::new(arrow::datatypes::Schema::new(fields)),
            stored,
            present,
        })
    }
}

/// Bytes of decoded manifest lists and manifests the process keeps between statements (LR1).
/// Unmeasured: about two dozen manifests of a wide table fit in a few MiB.
const MANIFEST_CACHE_BYTES: u64 = 64 * 1024 * 1024;

/// The one manifest cache every Lake table this process reads shares (LR1). Its entries are
/// keyed by file path, and a manifest list or manifest never changes once written, so a table
/// reloaded for the next statement finds the manifests the last one decoded. Each table still
/// reads a miss through its own file IO and credentials.
static MANIFESTS: OnceLock<Arc<ObjectCache>> = OnceLock::new();

/// The shared cache, built on first use from a table that holds no credentials.
fn shared_manifests(table: &Table) -> Result<Arc<ObjectCache>, BatchError> {
    if let Some(cache) = MANIFESTS.get() {
        return Ok(Arc::clone(cache));
    }
    let seed = Table::builder()
        .metadata(table.metadata_ref())
        .identifier(table.identifier().clone())
        .file_io(FileIO::new_with_memory())
        .runtime(table.runtime().clone())
        .readonly(true)
        .cache_size_bytes(MANIFEST_CACHE_BYTES)
        .build()
        .map_err(iceberg_plan)?;
    Ok(Arc::clone(MANIFESTS.get_or_init(|| seed.object_cache())))
}

impl fmt::Debug for LakeProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LakeProvider")
            .field("snapshot_id", &self.snapshot_id)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for LakeProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let stored_name = |name: &str| {
            let at = self.schema.index_of(name).ok()?;
            self.present[at].then(|| self.stored[at].clone())
        };
        let predicate = to_predicate(filters, &stored_name);
        let projected = project_schema(&self.schema, projection)?;
        let indexes: Vec<usize> = match projection {
            Some(indexes) => indexes.clone(),
            None => (0..self.stored.len()).collect(),
        };
        let present: Vec<bool> = indexes.iter().map(|&index| self.present[index]).collect();
        let projection: Vec<String> = indexes
            .iter()
            .filter(|&&index| self.present[index])
            .map(|&index| self.stored[index].clone())
            .collect();
        let groups = match self.snapshot_id {
            Some(snapshot_id) => {
                let tasks = plan_tasks(
                    &self.table,
                    snapshot_id,
                    projection.clone(),
                    predicate.clone(),
                )
                .await?;
                group_by_bytes(tasks, state.config().target_partitions())
            }
            None => vec![Vec::new()],
        };
        Ok(Arc::new(LakeExec::new(
            self.table.file_io().clone(),
            self.table.runtime().clone(),
            self.table.identifier().name.clone(),
            groups,
            projection,
            projected,
            present,
            state.config().batch_size(),
            predicate,
        )))
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        _input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(
            "FeatureUnsupported: insert into is not supported on lake tables".into(),
        ))
    }
}

/// Layer 2: leaf with one partition per file group. `execute(i)` reads group `i` one file at a
/// time; the stream reserves on the D4 pool. No row cap (D9).
#[derive(Clone)]
struct LakeExec {
    file_io: FileIO,
    runtime: Runtime,
    table_name: String,
    /// Planned at `scan` time: the data files of each partition, with their deletes.
    groups: Vec<Vec<FileScanTask>>,
    /// The stored names of the projected columns the snapshot holds.
    projection: Vec<String>,
    /// The projected columns, declared names.
    schema: SchemaRef,
    /// Whether each projected column is in `projection`; the others read as null.
    present: Vec<bool>,
    batch_size: usize,
    /// What the fork pruned manifests and files by; DataFusion re-applies every filter.
    predicate: Option<Predicate>,
    /// Something above keeps the batches and reserves nothing for them ([`retain_scans`]).
    retained: bool,
    props: Arc<PlanProperties>,
}

impl LakeExec {
    #[allow(clippy::too_many_arguments)]
    fn new(
        file_io: FileIO,
        runtime: Runtime,
        table_name: String,
        groups: Vec<Vec<FileScanTask>>,
        projection: Vec<String>,
        schema: SchemaRef,
        present: Vec<bool>,
        batch_size: usize,
        predicate: Option<Predicate>,
    ) -> Self {
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(groups.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            file_io,
            runtime,
            table_name,
            groups,
            projection,
            schema,
            present,
            batch_size,
            predicate,
            retained: false,
            props,
        }
    }
}

/// The rows `tasks` hold, from each data file's record count in the manifests (LR8). `None`
/// unless it is exact: a predicate prunes rows inside a file, a delete file removes rows, and a
/// task without a record count is a part of a file.
fn exact_rows(tasks: &[&FileScanTask], predicate: Option<&Predicate>) -> Option<usize> {
    if predicate.is_some() {
        return None;
    }
    let mut rows: u64 = 0;
    for task in tasks {
        if !task.deletes.is_empty() {
            return None;
        }
        rows = rows.checked_add(task.record_count?)?;
    }
    usize::try_from(rows).ok()
}

/// Manifests one scan fetches and decodes at once (LR2). The fork defaults to the CPU count,
/// two on the deployed box, while each fetch waits on an object store round trip. Unmeasured.
const MANIFEST_FETCH_CONCURRENCY: usize = 16;

/// A data file at most this large is small: a partition whose files are all small reads
/// [`SMALL_FILE_CONCURRENCY`] of them at once instead of one (LR2). Unmeasured.
const SMALL_FILE_BYTES: u64 = 8 * 1024 * 1024;
const SMALL_FILE_CONCURRENCY: usize = 4;

/// Files one partition reads at once: one, or [`SMALL_FILE_CONCURRENCY`] when every file is
/// small, so a group of small files is not a chain of round trips.
fn file_concurrency(tasks: &[FileScanTask]) -> usize {
    if tasks.len() > 1
        && tasks
            .iter()
            .all(|task| task.file_size_in_bytes <= SMALL_FILE_BYTES)
    {
        SMALL_FILE_CONCURRENCY
    } else {
        1
    }
}

/// The data files of the pinned snapshot, pruned by `predicate`. Each task carries its own
/// deletes. The lake never writes equality deletes (P12.37), so one is a plan error rather than
/// a silent wrong read.
pub(crate) async fn plan_tasks(
    table: &Table,
    snapshot_id: i64,
    projection: Vec<String>,
    predicate: Option<Predicate>,
) -> DfResult<Vec<FileScanTask>> {
    let timer = Timer::start();
    let mut scan = table
        .scan()
        .snapshot_id(snapshot_id)
        .select(projection)
        .with_concurrency_limit(MANIFEST_FETCH_CONCURRENCY);
    if let Some(predicate) = predicate {
        scan = scan.with_filter(predicate);
    }
    let tasks: Vec<FileScanTask> = scan
        .build()
        .map_err(iceberg_df)?
        .plan_files()
        .await
        .map_err(iceberg_df)?
        .try_collect()
        .await
        .map_err(iceberg_df)?;
    lake_read_stage(LakeReadStage::PlanFiles, timer);
    if let Some(manifests) = manifest_count(table, snapshot_id).await {
        lake_read_manifests(manifests);
    }
    reject_equality_deletes(&tasks)?;
    Ok(tasks)
}

/// The entries of the snapshot's manifest list, from the table's object cache that
/// `plan_files` just filled. `None` when the list cannot be read again.
async fn manifest_count(table: &Table, snapshot_id: i64) -> Option<usize> {
    let snapshot = table.metadata().snapshot_by_id(snapshot_id)?;
    let list = table
        .object_cache()
        .get_manifest_list(snapshot, &table.metadata_ref())
        .await
        .ok()?;
    Some(list.entries().len())
}

fn reject_equality_deletes(tasks: &[FileScanTask]) -> DfResult<()> {
    let equality = tasks.iter().find_map(|task| {
        let delete = task
            .deletes
            .iter()
            .find(|delete| delete.file_type == DataContentType::EqualityDeletes)?;
        Some((&task.data_file_path, &delete.file_path))
    });
    match equality {
        Some((data, delete)) => Err(DataFusionError::Plan(format!(
            "lake file {data} has an equality delete {delete}; the lake never writes one"
        ))),
        None => Ok(()),
    }
}

/// `min(partitions, tasks)` groups, at least one; each task joins the group with the fewest
/// bytes so far. Byte size ignores compression and deletes, so groups can still skew.
fn group_by_bytes(tasks: Vec<FileScanTask>, partitions: usize) -> Vec<Vec<FileScanTask>> {
    let count = partitions.min(tasks.len()).max(1);
    let mut groups: Vec<(u64, Vec<FileScanTask>)> = (0..count).map(|_| (0, Vec::new())).collect();
    for task in tasks {
        let lightest = groups
            .iter_mut()
            .min_by_key(|(bytes, _)| *bytes)
            .expect("count is at least one");
        lightest.0 = lightest.0.saturating_add(task.file_size_in_bytes);
        lightest.1.push(task);
    }
    groups.into_iter().map(|(_, group)| group).collect()
}

impl fmt::Debug for LakeExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LakeExec")
            .field("table", &self.table_name)
            .field("partitions", &self.groups.len())
            .field("batch_size", &self.batch_size)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for LakeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LakeExec: partitions={}, projection={:?}, batch_size={}, filter={:?}",
            self.groups.len(),
            self.projection,
            self.batch_size,
            self.predicate
        )
    }
}

impl ExecutionPlan for LakeExec {
    fn name(&self) -> &str {
        "LakeExec"
    }

    /// The exact row count from Iceberg metadata when [`exact_rows`] knows it (LR8), so
    /// DataFusion answers `count(*)` with no filter without reading a data file.
    fn partition_statistics(&self, partition: Option<usize>) -> DfResult<Arc<Statistics>> {
        let tasks: Vec<&FileScanTask> = match partition {
            Some(index) => self
                .groups
                .get(index)
                .ok_or_else(|| {
                    DataFusionError::Internal(format!("LakeExec has no partition {index}"))
                })?
                .iter()
                .collect(),
            None => self.groups.iter().flatten().collect(),
        };
        let mut statistics = Statistics::new_unknown(&self.schema);
        if let Some(rows) = exact_rows(&tasks, self.predicate.as_ref()) {
            statistics.num_rows = Precision::Exact(rows);
        }
        Ok(Arc::new(statistics))
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        assert!(children.is_empty());
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let tasks = self.groups.get(partition).cloned().ok_or_else(|| {
            DataFusionError::Internal(format!("LakeExec has no partition {partition}"))
        })?;
        let schema = Arc::clone(&self.schema);
        if tasks.is_empty() {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::empty(),
            )));
        }
        // One file at a time, so files in flight equal the partition count (P12.45 D3), unless
        // every file of the partition is small (LR2).
        let concurrency = file_concurrency(&tasks);
        // Footers come from the process cache when a file was read before (LR7).
        let file_io = footer_file_io(&self.file_io, &tasks);
        let stream = ArrowReaderBuilder::new(file_io, self.runtime.clone())
            .with_data_file_concurrency_limit(concurrency)
            .with_batch_size(self.batch_size)
            .build()
            .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())
            .map_err(iceberg_df)?
            .stream();
        let reservation = MemoryConsumer::new(format!("lake.{}.{partition}", self.table_name))
            .register(context.memory_pool());
        let nulls = self
            .present
            .iter()
            .any(|held| !held)
            .then(|| (self.present.clone(), Arc::clone(&schema)));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            ReservedStream {
                inner: stream,
                reservation,
                nulls,
                retained: self.retained,
                read: Some(Timer::start()),
            },
        )))
    }
}

/// Marks every Lake scan in `plan` as one whose batches are all kept, so its reservation counts
/// each of them until the stream is dropped. For a caller or an operator that holds rows and
/// reserves nothing for them.
pub(crate) fn retain_scans(plan: Arc<dyn ExecutionPlan>) -> DfResult<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        Ok(match node.downcast_ref::<LakeExec>() {
            Some(scan) => Transformed::yes(Arc::new(LakeExec {
                retained: true,
                ..scan.clone()
            }) as Arc<dyn ExecutionPlan>),
            None => Transformed::no(node),
        })
    })
    .map(|plan| plan.data)
}

/// DataFusion's window operators buffer their input and register nothing on the pool.
#[derive(Debug)]
pub(crate) struct RetainScansUnderWindows;

impl PhysicalOptimizerRule for RetainScansUnderWindows {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| {
            if node.is::<WindowAggExec>() || node.is::<BoundedWindowAggExec>() {
                let node = retain_scans(node)?;
                return Ok(Transformed::new(node, true, TreeNodeRecursion::Jump));
            }
            Ok(Transformed::no(node))
        })
        .map(|plan| plan.data)
    }

    fn name(&self) -> &str {
        "retain_scans_under_windows"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The D4 reservation of one scan partition, held until the stream is dropped. It covers the
/// batch the partition handed out last: an operator that keeps batches reserves them itself.
/// With `retained`, it covers every batch of the scan instead.
struct ReservedStream<S> {
    inner: S,
    reservation: MemoryReservation,
    retained: bool,
    /// Set when a projected column is missing from the files: which ones, and the full schema.
    nulls: Option<(Vec<bool>, SchemaRef)>,
    /// The data read stage, from the stream's creation; taken once at its end or an error.
    read: Option<Timer>,
}

impl<S> ReservedStream<S> {
    /// Records the data read stage once, when the stream ends or fails.
    fn read_done(&mut self) {
        if let Some(timer) = self.read.take() {
            lake_read_stage(LakeReadStage::DataRead, timer);
        }
    }
}

/// `batch` holds the columns the snapshot has, in order; the rest of `schema` is null.
fn with_nulls(batch: RecordBatch, present: &[bool], schema: &SchemaRef) -> DfResult<RecordBatch> {
    let rows = batch.num_rows();
    let mut held = batch.columns().iter();
    let columns = present
        .iter()
        .zip(schema.fields())
        .map(|(present, field)| match present {
            true => held.next().cloned().ok_or_else(|| {
                DataFusionError::Internal("a lake scan returned too few columns".into())
            }),
            false => Ok(new_null_array(field.data_type(), rows)),
        })
        .collect::<DfResult<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}

impl<S> Stream for ReservedStream<S>
where
    S: Stream<Item = iceberg::Result<RecordBatch>> + Unpin,
{
    type Item = DfResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.read_done();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                this.read_done();
                Poll::Ready(Some(Err(iceberg_df(err))))
            }
            Poll::Ready(Some(Ok(batch))) => {
                let batch = match &this.nulls {
                    Some((present, schema)) => with_nulls(batch, present, schema),
                    None => Ok(batch),
                };
                let grown = batch.and_then(|batch| {
                    let bytes = batch.get_array_memory_size();
                    if this.retained {
                        this.reservation.try_grow(bytes)?;
                    } else {
                        this.reservation.try_resize(bytes)?;
                    }
                    Ok(batch)
                });
                Poll::Ready(Some(grown))
            }
        }
    }
}

impl BatchSession {
    /// Register a pinned Iceberg Lake table under the session's `org` schema.
    ///
    /// Builds [`LakeProvider::try_new`] and registers it. Sync; construction does no I/O. The
    /// batch run is the unit of work: dropping this session drops `table`. `snapshot_id` is
    /// `None` for a table with no snapshot, which reads as empty. `columns` maps a field id to
    /// the declared column name.
    ///
    /// # Errors
    ///
    /// [`BatchError::Plan`] when the snapshot id is unknown or schema conversion fails, or
    /// when catalog registration fails.
    pub fn register_lake(
        &self,
        name: &str,
        table: Table,
        snapshot_id: Option<i64>,
        columns: &[(u32, String)],
    ) -> Result<(), BatchError> {
        let provider = LakeProvider::try_new(table, snapshot_id, columns)?;
        self.org
            .register_table(name.to_owned(), Arc::new(provider))
            .map_err(BatchError::Plan)?;
        Ok(())
    }
}

/// The table provider of one pinned Lake table, for a serving schema (P12.37 PD5).
///
/// # Errors
///
/// [`BatchError::Plan`] when the snapshot id is unknown or schema conversion fails.
pub fn lake_table_provider(
    table: Table,
    snapshot_id: Option<i64>,
    columns: &[(u32, String)],
) -> Result<Arc<dyn TableProvider>, BatchError> {
    Ok(Arc::new(LakeProvider::try_new(
        table,
        snapshot_id,
        columns,
    )?))
}

fn iceberg_df(err: iceberg::Error) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

fn iceberg_plan(err: iceberg::Error) -> BatchError {
    BatchError::Plan(iceberg_df(err))
}

#[cfg(test)]
#[path = "lake_fetch_tests.rs"]
mod fetch_tests;

#[cfg(test)]
#[path = "lake_count_tests.rs"]
mod count_tests;

#[cfg(test)]
#[path = "lake_memory_tests.rs"]
mod memory_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Schema};
    use datafusion::catalog::{MemTable, SchemaProvider};
    use datafusion::logical_expr::col;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use iceberg::io::FileIO;
    use iceberg::scan::FileScanTaskDeleteFile;
    use iceberg::spec::{
        MAIN_BRANCH, ManifestListWriter, NestedField, Operation, PrimitiveType,
        Schema as IcebergSchema, Snapshot, SnapshotReference, SnapshotRetention, Summary,
        TableMetadata, TableMetadataBuilder, Type,
    };
    use iceberg::{Runtime, TableCreation, TableIdent};

    use crate::run::RunContext;
    use crate::session::BatchRuntime;

    const SNAP: i64 = 10;

    fn sample_batch() -> RunContext {
        crate::run::test_ctx(0, 60_000_000)
    }

    fn iceberg_schema() -> IcebergSchema {
        IcebergSchema::builder()
            .with_fields(vec![
                NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema")
    }

    fn empty_metadata() -> TableMetadata {
        let creation = TableCreation::builder()
            .name("t".to_owned())
            .location("memory://warehouse/t".to_owned())
            .schema(iceberg_schema())
            .build();
        TableMetadataBuilder::from_table_creation(creation)
            .expect("from_table_creation")
            .build()
            .expect("metadata")
            .metadata
    }

    fn snap(id: i64) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_manifest_list(format!("memory://warehouse/t/metadata/snap-{id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .build()
    }

    fn table_with_snapshot(id: i64) -> Table {
        let mut metadata = empty_metadata();
        metadata = metadata
            .into_builder(None)
            .add_snapshot(snap(id))
            .expect("add_snapshot")
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(id, SnapshotRetention::branch(None, None, None)),
            )
            .expect("set_ref")
            .build()
            .expect("rebuild")
            .metadata;
        Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "t"]).expect("ident"))
            .file_io(FileIO::new_with_memory())
            .runtime(Runtime::try_current().expect("tokio test runtime"))
            .readonly(true)
            .build()
            .expect("table")
    }

    /// `table_with_snapshot`, then a column `m` added with no new snapshot.
    fn table_with_added_column(id: i64) -> Table {
        let evolved = IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "m", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        let metadata = table_with_snapshot(id)
            .metadata()
            .clone()
            .into_builder(None)
            .add_schema(evolved)
            .expect("add_schema")
            .set_current_schema(-1)
            .expect("set_current_schema")
            .build()
            .expect("rebuild")
            .metadata;
        Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "t"]).expect("ident"))
            .file_io(FileIO::new_with_memory())
            .runtime(Runtime::try_current().expect("tokio test runtime"))
            .readonly(true)
            .build()
            .expect("table")
    }

    /// The manifest list `snap` names, with no manifest in it: the snapshot plans no file.
    async fn write_empty_manifest_list(table: &Table, id: i64) {
        let output = table
            .file_io()
            .new_output(format!("memory://warehouse/t/metadata/snap-{id}.avro"))
            .expect("output");
        let writer = output.writer().await.expect("writer");
        ManifestListWriter::v2(writer, id, None, id)
            .close()
            .await
            .expect("close");
    }

    #[tokio::test]
    async fn a_column_added_after_the_pinned_snapshot_is_exposed_and_scans_as_null() {
        let table = table_with_added_column(SNAP);
        write_empty_manifest_list(&table, SNAP).await;
        let provider = LakeProvider::try_new(table, Some(SNAP), &[]).expect("try_new");
        let names: Vec<_> = provider
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        assert_eq!(names, ["n", "m"], "the current schema is exposed");
        assert_eq!(provider.present, [true, false]);

        let ctx = SessionContext::new();
        let plan = provider
            .scan(&ctx.state(), Some(&vec![0, 1]), &[], None)
            .await
            .expect("scan");
        let exec = plan.as_ref().downcast_ref::<LakeExec>().expect("LakeExec");
        assert_eq!(exec.projection, ["n"], "only the stored column is read");
        assert_eq!(exec.present, [true, false]);

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![provider.schema().field(0).clone()])),
            vec![Arc::new(Int64Array::from(vec![1i64, 2])) as ArrayRef],
        )
        .expect("batch");
        let padded = with_nulls(batch, &exec.present, &provider.schema()).expect("pad");
        assert_eq!(padded.num_rows(), 2);
        assert_eq!(padded.column(1).null_count(), 2, "the added column is null");
    }

    fn cargo() -> Command {
        let mut cmd = Command::new(env!("CARGO"));
        cmd.current_dir(env!("CARGO_MANIFEST_DIR"));
        cmd
    }

    #[test]
    fn iceberg_datafusion_is_not_in_the_feature_tree() {
        let output = cargo()
            .args([
                "tree",
                "-p",
                "stair-batch",
                "--features",
                "iceberg",
                "-i",
                "iceberg-datafusion",
            ])
            .output()
            .expect("cargo tree");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !output.status.success(),
            "iceberg-datafusion must not appear: {text}"
        );
        assert!(
            text.contains("did not match any packages")
                || text.contains("package ID specification"),
            "expected a missing-package fence, got: {text}"
        );
    }

    #[test]
    fn iceberg_feature_does_not_duplicate_arrow() {
        let output = cargo()
            .args([
                "tree",
                "-p",
                "stair-batch",
                "--features",
                "iceberg",
                "--duplicates",
            ])
            .output()
            .expect("cargo tree --duplicates");
        let text = String::from_utf8_lossy(&output.stdout);
        for crate_name in ["arrow", "arrow-array", "arrow-schema", "parquet"] {
            let versions: Vec<_> = text
                .lines()
                .filter(|line| {
                    let trimmed = line.trim_start();
                    trimmed == crate_name
                        || trimmed.starts_with(&format!("{crate_name} "))
                        || trimmed.starts_with(&format!("{crate_name} v"))
                })
                .collect();
            assert!(
                versions.len() <= 1,
                "second {crate_name} in --duplicates:\n{text}"
            );
        }
    }

    #[tokio::test]
    async fn schema_to_arrow_schema_feeds_df54_memtable_with_no_recast() {
        let iceberg = iceberg_schema();
        let arrow_schema = Arc::new(schema_to_arrow_schema(&iceberg).expect("to arrow"));
        let array: ArrayRef = Arc::new(Int64Array::from(vec![1i64]));
        let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), vec![array]).expect("batch");
        let mem =
            MemTable::try_new(Arc::clone(&arrow_schema), vec![vec![batch]]).expect("memtable");
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(mem)).expect("register");
        let batches = ctx
            .sql("SELECT n FROM t")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].schema().field(0).data_type(), &DataType::Int64);
    }

    #[tokio::test]
    async fn unknown_snapshot_id_is_plan() {
        let table = table_with_snapshot(SNAP);
        let err = LakeProvider::try_new(table, Some(SNAP + 1), &[]).expect_err("unknown id");
        assert!(matches!(err, BatchError::Plan(_)));
        assert!(err.to_string().contains(&(SNAP + 1).to_string()));
    }

    #[tokio::test]
    async fn lake_t_resolves_and_insert_fails_at_planning() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .register_lake("t", table_with_snapshot(SNAP), Some(SNAP), &[])
            .expect("register_lake");
        assert!(session.org.table_exist("t"));

        let insert = session.run("INSERT INTO t VALUES (1)").await;
        assert!(matches!(insert, Err(BatchError::Plan(_))));
        let msg = insert.unwrap_err().to_string();
        assert!(
            msg.contains("DML not supported") || msg.contains("FeatureUnsupported"),
            "insert must fail at planning, got {msg}"
        );
    }

    #[tokio::test]
    async fn insert_into_on_lake_provider_is_feature_unsupported() {
        let provider =
            LakeProvider::try_new(table_with_snapshot(SNAP), Some(SNAP), &[]).expect("try_new");
        let ctx = SessionContext::new();
        let err = provider
            .insert_into(
                &ctx.state(),
                Arc::new(EmptyExec::new(Arc::new(Schema::empty()))),
                InsertOp::Append,
            )
            .await
            .expect_err("insert_into");
        assert!(
            matches!(err, DataFusionError::NotImplemented(_)),
            "expected NotImplemented, got {err}"
        );
        assert!(err.to_string().contains("FeatureUnsupported"));
    }

    #[tokio::test]
    async fn supports_filters_pushdown_is_inexact_for_every_filter() {
        let provider =
            LakeProvider::try_new(table_with_snapshot(SNAP), Some(SNAP), &[]).expect("try_new");
        let eq = col("n").eq(datafusion::logical_expr::lit(1i64));
        let answers = provider
            .supports_filters_pushdown(&[&eq, &eq])
            .expect("pushdown");
        assert_eq!(answers.len(), 2);
        assert!(
            answers
                .iter()
                .all(|answer| *answer == TableProviderFilterPushDown::Inexact)
        );
    }

    #[tokio::test]
    async fn lake_exec_sets_batch_size_and_reports_its_partitions() {
        let table = table_with_snapshot(SNAP);
        write_empty_manifest_list(&table, SNAP).await;
        let provider = LakeProvider::try_new(table, Some(SNAP), &[]).expect("try_new");
        let ctx = SessionContext::new();
        let plan = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan");
        let exec = plan.as_ref().downcast_ref::<LakeExec>().expect("LakeExec");
        assert_eq!(exec.batch_size, ctx.state().config().batch_size());
        assert_ne!(exec.batch_size, 0, "session batch_size must be explicit");
        let display = format!(
            "{}",
            datafusion::physical_plan::displayable(plan.as_ref()).one_line()
        );
        assert!(display.contains("batch_size="));
        assert!(
            display.contains("partitions=1"),
            "no file plans one empty partition: {display}"
        );
    }

    #[tokio::test]
    async fn a_table_with_no_snapshot_plans_one_empty_partition() {
        let provider =
            LakeProvider::try_new(table_with_snapshot(SNAP), None, &[]).expect("try_new");
        let ctx = SessionContext::new();
        let plan = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan");
        assert_eq!(plan.properties().partitioning.partition_count(), 1);
        let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("collect");
        assert!(rows.is_empty());
    }

    fn sized(template: &FileScanTask, bytes: u64) -> FileScanTask {
        FileScanTask {
            file_size_in_bytes: bytes,
            ..template.clone()
        }
    }

    /// A scratch directory, removed when the test ends.
    struct Scratch(std::path::PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn committed_tasks() -> (Scratch, Table, Vec<FileScanTask>) {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "lake_parallel_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("dir");
        let scratch = Scratch(dir);
        let table = crate::lake_filter::tests::bucketed_table(&scratch.0).await;
        let snapshot_id = table.metadata().current_snapshot_id().expect("snapshot");
        let tasks = plan_tasks(&table, snapshot_id, vec!["c1".to_owned()], None)
            .await
            .expect("tasks");
        (scratch, table, tasks)
    }

    #[tokio::test]
    async fn a_scan_reads_disjoint_files_in_parallel_and_returns_every_row() {
        let (_scratch, table, tasks) = committed_tasks().await;
        assert!(tasks.len() > 8);
        let snapshot_id = table.metadata().current_snapshot_id();
        let provider =
            LakeProvider::try_new(table, snapshot_id, &[(1, "id".to_owned())]).expect("try_new");
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let plan = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan");
        assert_eq!(plan.properties().partitioning.partition_count(), 4);

        let mut ids = Vec::new();
        for partition in 0..4 {
            let batches = datafusion::physical_plan::common::collect(
                plan.execute(partition, ctx.task_ctx()).expect("execute"),
            )
            .await
            .expect("collect");
            assert!(!batches.is_empty(), "partition {partition} read a file");
            for batch in batches {
                let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
                ids.extend(column.expect("ids").values().iter().copied());
            }
        }
        ids.sort_unstable();
        assert_eq!(
            ids,
            (0..200).collect::<Vec<i64>>(),
            "no row lost or doubled"
        );
        let past = plan.execute(4, ctx.task_ctx());
        assert!(past.is_err(), "there is no partition 4");

        let table = Arc::new(provider);
        ctx.register_table("t", table).expect("register");
        let explain = ctx
            .sql("EXPLAIN SELECT id, count(*) FROM t GROUP BY id")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("explain");
        let text = arrow::util::pretty::pretty_format_batches(&explain)
            .expect("format")
            .to_string();
        assert!(text.contains("LakeExec: partitions=4"), "{text}");
        assert!(
            !text.contains("input_partitions=1"),
            "no serial fan-out over the scan: {text}"
        );
    }

    #[tokio::test]
    async fn partitions_never_outnumber_the_files() {
        let (_scratch, _, tasks) = committed_tasks().await;
        let files = tasks.len();
        assert_eq!(group_by_bytes(tasks.clone(), files + 50).len(), files);
        assert_eq!(group_by_bytes(tasks, 1).len(), 1);
        assert_eq!(group_by_bytes(Vec::new(), 4).len(), 1, "an empty table");
    }

    #[tokio::test]
    async fn each_file_joins_the_group_with_the_fewest_bytes() {
        let (_scratch, _, tasks) = committed_tasks().await;
        let template = &tasks[0];
        let sizes = [10, 1, 1, 1, 1];
        let grouped = group_by_bytes(
            sizes.iter().map(|&bytes| sized(template, bytes)).collect(),
            2,
        );
        let totals: Vec<u64> = grouped
            .iter()
            .map(|group| group.iter().map(|task| task.file_size_in_bytes).sum())
            .collect();
        assert_eq!(totals, [10, 4]);
    }

    #[tokio::test]
    async fn an_equality_delete_fails_the_plan() {
        let (_scratch, _, tasks) = committed_tasks().await;
        assert!(reject_equality_deletes(&tasks).is_ok());
        let mut task = tasks[0].clone();
        task.deletes.push(
            FileScanTaskDeleteFile::builder()
                .with_file_path("memory://eq.parquet".to_owned())
                .with_file_size_in_bytes(1)
                .with_file_type(DataContentType::EqualityDeletes)
                .with_partition_spec_id(0)
                .with_equality_ids(Some(vec![1]))
                .build(),
        );
        let err = reject_equality_deletes(&[task]).expect_err("equality delete");
        assert!(matches!(err, DataFusionError::Plan(_)));
        assert!(err.to_string().contains("eq.parquet"));
    }
}
