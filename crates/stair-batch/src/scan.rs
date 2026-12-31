// SPDX-License-Identifier: Apache-2.0
//! Staging scan seam, `staging` schema, and the DataFusion table provider (D3).

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};

use crate::run::TimestampUs;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, Session, TableProvider};
use datafusion::common::Result as DfResult;
use datafusion::common::{ScalarValue, project_schema};
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::Stream;
use futures::TryStreamExt;

/// Comparison in a pushed staging predicate. Closed set; no `OR`, no functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompareOp {
    /// `=`.
    Eq,
    /// `<>`.
    Ne,
    /// `<`.
    Lt,
    /// `<=`.
    LtEq,
    /// `>`.
    Gt,
    /// `>=`.
    GtEq,
}

/// Literal half of a [`Predicate`]. Values stay out of [`Debug`].
#[derive(Clone, PartialEq)]
pub enum ScalarLit {
    /// UTF-8 text.
    Str(String),
    /// Integer (covers RisingWave `integer` and `bigint` cells).
    Int(i64),
    /// Float64 (the only float column type this design maps).
    Float(f64),
    /// Boolean.
    Bool(bool),
    /// Timestamp as epoch microseconds, UTC.
    TimestampMicros(TimestampUs),
}

impl fmt::Debug for ScalarLit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Str(_) => f.write_str("Str"),
            Self::Int(_) => f.write_str("Int"),
            Self::Float(_) => f.write_str("Float"),
            Self::Bool(_) => f.write_str("Bool"),
            Self::TimestampMicros(_) => f.write_str("TimestampMicros"),
        }
    }
}

/// One conjunct of a staging extract `WHERE`. AND-joined by the renderer.
#[derive(Clone, PartialEq)]
pub struct Predicate {
    /// Column name, already normalized.
    pub column: String,
    /// Comparison against [`Self::literal`].
    pub op: CompareOp,
    /// Typed literal. Never a function call.
    pub literal: ScalarLit,
}

impl fmt::Debug for Predicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Predicate")
            .field("column", &self.column)
            .field("op", &self.op)
            .finish_non_exhaustive()
    }
}

/// Default [`ExtractRequest::max_rows`]. Factory env overrides this at ticket 12.
pub(crate) const DEFAULT_EXTRACT_ROWS: u64 = 5_000_000;

/// One bounded extract. Arrow at both ends; no pgwire text in this crate.
#[derive(Clone)]
pub struct ExtractRequest {
    /// Staging table name.
    pub table: String,
    /// Contract every returned batch must match.
    pub schema: SchemaRef,
    /// Column names; never `*` unless all.
    pub projection: Vec<String>,
    /// AND-joined; typed, closed by construction.
    pub predicates: Vec<Predicate>,
    /// DataFusion `batch_size`, read off the session in `scan`.
    pub batch_rows: usize,
    /// DataFusion `limit` hint, when it gave one.
    pub fetch: Option<u64>,
    /// Hard row cap. Rendered as `LIMIT max_rows + 1` when `fetch` is `None`.
    pub max_rows: u64,
}

impl fmt::Debug for ExtractRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtractRequest")
            .field("table", &self.table)
            .field("projection", &self.projection)
            .field(
                "predicate_columns",
                &self
                    .predicates
                    .iter()
                    .map(|predicate| predicate.column.as_str())
                    .collect::<Vec<_>>(),
            )
            .field("batch_rows", &self.batch_rows)
            .field("fetch", &self.fetch)
            .field("max_rows", &self.max_rows)
            .finish_non_exhaustive()
    }
}

/// `Transient` or `Permanent`. Owned here because this crate cannot see
/// `stair-bridge`'s classification (D2 fence).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorClass {
    /// Retryable at the task body (`NotReady`).
    Transient,
    /// Fail or skip the table (`Failed`).
    Permanent,
}

/// Raised by a [`StagingScan`] implementor. Identifiers and counts only.
///
/// Must be `std::error::Error + Send + Sync + 'static` so it can leave a stream
/// as `DataFusionError::External`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ScanError {
    /// Bridge connect / statement failure. Carries the bridge's own class.
    #[error("staging {class:?}: {detail}")]
    Bridge {
        /// Transient vs permanent, mapped by the task body.
        class: ErrorClass,
        /// Identifiers only, never a cell value.
        detail: String,
    },
    /// [`ExtractRequest::max_rows`] exceeded. Permanent.
    #[error("{table} extract exceeded {max_rows} rows")]
    ExtractTooLarge {
        /// Table whose extract overflowed.
        table: String,
        /// Cap that was exceeded.
        max_rows: u64,
    },
    /// `Date` / `Interval` / `Bytea`, or a `timestamptz` cell that is not UTC.
    #[error("{table}.{column} is not a supported staging column type")]
    UnsupportedColumn {
        /// Table being probed or fetched.
        table: String,
        /// Column that cannot be mapped.
        column: String,
    },
    /// A cell did not parse into its probed column type. Permanent.
    #[error("{table}.{column} cell type mismatch at row {row}")]
    CellType {
        /// Table being fetched.
        table: String,
        /// Column whose cell failed.
        column: String,
        /// Row index in the extract, not a cell value.
        row: usize,
    },
    /// A returned batch's schema was not [`ExtractRequest::schema`]. Permanent.
    #[error("{table} extract schema did not match the request")]
    SchemaMismatch {
        /// Table being fetched.
        table: String,
    },
}

/// What the DataFusion unit needs from a staging store. Implemented by the
/// task body over `stair-bridge`; this crate never sees a socket, a pgwire
/// text cell, or a `stair_bridge` type.
pub trait StagingScan: fmt::Debug + Send + Sync {
    /// Arrow schema of `{table}` in ordinal order. Missing table is an
    /// error. The `ColumnType` -> Arrow map lives in the implementor.
    fn schema(&self, table: &str) -> impl Future<Output = Result<SchemaRef, ScanError>> + Send;

    /// One bounded extract. Batches must match `req.schema` and have height at
    /// most `req.batch_rows`.
    fn fetch(
        &self,
        req: &ExtractRequest,
    ) -> impl Future<Output = Result<Vec<RecordBatch>, ScanError>> + Send;
}

/// Stair `SchemaProvider` named `staging`. `register_table` overwrites.
///
/// DataFusion's `MemorySchemaProvider` errors on a duplicate name, which would
/// break per-statement re-register (D3 Face 3). Lookup only; no I/O.
#[derive(Default)]
pub struct StagingSchema {
    tables: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
}

impl StagingSchema {
    /// Empty schema.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock_read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<String, Arc<dyn TableProvider>>> {
        self.tables
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_write(
        &self,
    ) -> std::sync::RwLockWriteGuard<'_, HashMap<String, Arc<dyn TableProvider>>> {
        self.tables
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl fmt::Debug for StagingSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagingSchema")
            .field("tables", &self.table_names())
            .finish()
    }
}

#[async_trait]
impl SchemaProvider for StagingSchema {
    fn table_names(&self) -> Vec<String> {
        self.lock_read().keys().cloned().collect()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.lock_read().get(name).map(Arc::clone))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DfResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.lock_write().insert(name, table))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.lock_read().contains_key(name)
    }
}

/// Layer 1: catalog object for one staging table. Schema comes from a probe
/// done before registration, never inside [`TableProvider::scan`].
pub struct StagingProvider<S> {
    table: String,
    schema: SchemaRef,
    scan: Arc<S>,
    max_rows: u64,
}

impl<S> StagingProvider<S> {
    /// `schema` is the probe result. Every field is expected to be nullable.
    #[must_use]
    pub fn new(table: impl Into<String>, schema: SchemaRef, scan: Arc<S>, max_rows: u64) -> Self {
        Self {
            table: table.into(),
            schema,
            scan,
            max_rows,
        }
    }
}

impl<S: fmt::Debug> fmt::Debug for StagingProvider<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagingProvider")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<S: StagingScan + 'static> TableProvider for StagingProvider<S> {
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
        Ok(filters
            .iter()
            .map(|expr| {
                if expr_to_predicate(expr).is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let projected = project_schema(&self.schema, projection)?;
        let projection = match projection {
            Some(indexes) => indexes
                .iter()
                .map(|&index| self.schema.field(index).name().clone())
                .collect(),
            None => self
                .schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect(),
        };
        let mut predicates = Vec::new();
        for expr in filters {
            if let Some(mapped) = expr_to_predicate(expr) {
                predicates.extend(mapped);
            }
        }
        let request = ExtractRequest {
            table: self.table.clone(),
            schema: Arc::clone(&projected),
            projection,
            predicates,
            batch_rows: state.config().batch_size(),
            fetch: limit.map(|n| n as u64),
            max_rows: self.max_rows,
        };
        Ok(Arc::new(StagingExec::new(
            request,
            projected,
            Arc::clone(&self.scan),
        )))
    }
}

/// Layer 2: one-partition leaf. `execute` builds the stream; fetch runs on poll.
struct StagingExec<S> {
    request: ExtractRequest,
    schema: SchemaRef,
    scan: Arc<S>,
    props: Arc<PlanProperties>,
}

impl<S> StagingExec<S> {
    fn new(request: ExtractRequest, schema: SchemaRef, scan: Arc<S>) -> Self {
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            request,
            schema,
            scan,
            props,
        }
    }
}

impl<S> fmt::Debug for StagingExec<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagingExec")
            .field("table", &self.request.table)
            .field(
                "predicate_columns",
                &self
                    .request
                    .predicates
                    .iter()
                    .map(|predicate| predicate.column.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl<S> DisplayAs for StagingExec<S> {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "StagingExec: table={}, predicates=[{}]",
            self.request.table,
            self.request
                .predicates
                .iter()
                .map(|predicate| predicate.column.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl<S: StagingScan + 'static> ExecutionPlan for StagingExec<S> {
    fn name(&self) -> &str {
        "StagingExec"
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
        if partition != 0 {
            return Err(DataFusionError::Internal(
                "StagingExec has a single partition".into(),
            ));
        }
        let scan = Arc::clone(&self.scan);
        let request = self.request.clone();
        let schema = Arc::clone(&self.schema);
        let pool = Arc::clone(context.memory_pool());
        let future = async move {
            let batches = scan
                .fetch(&request)
                .await
                .map_err(|err| DataFusionError::External(Box::new(err)))?;
            let reservation = MemoryConsumer::new(format!("hot.{}", request.table)).register(&pool);
            Ok::<ReservedBatches, DataFusionError>(ReservedBatches {
                inner: batches.into_iter(),
                reservation,
            })
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(future).try_flatten(),
        )))
    }
}

/// Holds the D4 reservation until the scan stream is dropped.
struct ReservedBatches {
    inner: std::vec::IntoIter<RecordBatch>,
    reservation: MemoryReservation,
}

impl Stream for ReservedBatches {
    type Item = DfResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(batch) = this.inner.next() else {
            return Poll::Ready(None);
        };
        match this.reservation.try_grow(batch.get_array_memory_size()) {
            Ok(()) => Poll::Ready(Some(Ok(batch))),
            Err(err) => Poll::Ready(Some(Err(err))),
        }
    }
}

/// Closed-set mapper. Affirmative `Between` becomes two predicates; anything
/// outside the set, including every disjunction, is `None`.
fn expr_to_predicate(expr: &Expr) -> Option<Vec<Predicate>> {
    match expr {
        Expr::Between(between) if !between.negated => {
            let ge = comparison(between.expr.as_ref(), CompareOp::GtEq, between.low.as_ref())?;
            let le = comparison(
                between.expr.as_ref(),
                CompareOp::LtEq,
                between.high.as_ref(),
            )?;
            Some(vec![ge, le])
        }
        Expr::BinaryExpr(binary) => {
            let op = compare_op(binary.op)?;
            comparison(binary.left.as_ref(), op, binary.right.as_ref()).map(|pred| vec![pred])
        }
        _ => None,
    }
}

fn compare_op(op: Operator) -> Option<CompareOp> {
    match op {
        Operator::Eq => Some(CompareOp::Eq),
        Operator::NotEq => Some(CompareOp::Ne),
        Operator::Lt => Some(CompareOp::Lt),
        Operator::LtEq => Some(CompareOp::LtEq),
        Operator::Gt => Some(CompareOp::Gt),
        Operator::GtEq => Some(CompareOp::GtEq),
        _ => None,
    }
}

fn invert_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Ne => CompareOp::Ne,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::LtEq => CompareOp::GtEq,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::GtEq => CompareOp::LtEq,
    }
}

fn comparison(left: &Expr, op: CompareOp, right: &Expr) -> Option<Predicate> {
    let left = unwrap_cast(left);
    let right = unwrap_cast(right);
    if let (Some(column), Some(literal)) = (column_name(left), scalar_lit(right)) {
        return Some(Predicate {
            column,
            op,
            literal,
        });
    }
    if let (Some(literal), Some(column)) = (scalar_lit(left), column_name(right)) {
        return Some(Predicate {
            column,
            op: invert_op(op),
            literal,
        });
    }
    None
}

fn unwrap_cast(expr: &Expr) -> &Expr {
    match expr {
        Expr::Cast(cast) => unwrap_cast(cast.expr.as_ref()),
        Expr::TryCast(try_cast) => unwrap_cast(try_cast.expr.as_ref()),
        other => other,
    }
}

fn column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(column) => Some(column.name.clone()),
        _ => None,
    }
}

fn scalar_lit(expr: &Expr) -> Option<ScalarLit> {
    match expr {
        Expr::Literal(value, _) => scalar_value_to_lit(value),
        _ => None,
    }
}

fn scalar_value_to_lit(value: &ScalarValue) -> Option<ScalarLit> {
    match value {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(ScalarLit::Str(s.clone())),
        ScalarValue::Boolean(Some(b)) => Some(ScalarLit::Bool(*b)),
        ScalarValue::Int8(Some(n)) => Some(ScalarLit::Int(i64::from(*n))),
        ScalarValue::Int16(Some(n)) => Some(ScalarLit::Int(i64::from(*n))),
        ScalarValue::Int32(Some(n)) => Some(ScalarLit::Int(i64::from(*n))),
        ScalarValue::Int64(Some(n)) => Some(ScalarLit::Int(*n)),
        ScalarValue::UInt8(Some(n)) => Some(ScalarLit::Int(i64::from(*n))),
        ScalarValue::UInt16(Some(n)) => Some(ScalarLit::Int(i64::from(*n))),
        ScalarValue::UInt32(Some(n)) => Some(ScalarLit::Int(i64::from(*n))),
        ScalarValue::UInt64(Some(n)) => i64::try_from(*n).ok().map(ScalarLit::Int),
        ScalarValue::Float32(Some(n)) => Some(ScalarLit::Float(f64::from(*n))),
        ScalarValue::Float64(Some(n)) => Some(ScalarLit::Float(*n)),
        ScalarValue::TimestampSecond(Some(seconds), tz) if tz_is_utc(tz) => {
            micros_lit(seconds.checked_mul(1_000_000))
        }
        ScalarValue::TimestampMillisecond(Some(ms), tz) if tz_is_utc(tz) => {
            micros_lit(ms.checked_mul(1_000))
        }
        ScalarValue::TimestampMicrosecond(Some(us), tz) if tz_is_utc(tz) => micros_lit(Some(*us)),
        ScalarValue::TimestampNanosecond(Some(ns), tz) if tz_is_utc(tz) => {
            if *ns % 1_000 != 0 {
                return None;
            }
            micros_lit(Some(*ns / 1_000))
        }
        _ => None,
    }
}

fn micros_lit(micros: Option<i64>) -> Option<ScalarLit> {
    micros
        .and_then(|us| TimestampUs::new(us).ok())
        .map(ScalarLit::TimestampMicros)
}

fn tz_is_utc(tz: &Option<std::sync::Arc<str>>) -> bool {
    match tz {
        None => true,
        Some(zone) => {
            let zone = zone.as_ref();
            zone.eq_ignore_ascii_case("UTC") || zone == "+00:00" || zone.eq_ignore_ascii_case("Z")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::{
        ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::catalog::{MemTable, MemorySchemaProvider};
    use datafusion::logical_expr::expr::{Between, BinaryExpr, Cast, InList, TryCast};
    use datafusion::logical_expr::{col, lit};
    use datafusion::prelude::SessionContext;

    use crate::compile::compile;
    use crate::run::RunContext;
    use crate::session::{BatchError, BatchRuntime, BatchSession};

    fn mem_table(value: i32) -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let array: ArrayRef = Arc::new(Int32Array::from(vec![value]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("memtable"))
    }

    fn nullable(name: &str, dt: DataType) -> Field {
        Field::new(name, dt, true)
    }

    fn ts_ms_field(name: &str) -> Field {
        nullable(name, DataType::Timestamp(TimeUnit::Microsecond, None))
    }

    fn int_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![nullable("n", DataType::Int32)]))
    }

    fn execution_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ts_ms_field("ts"),
            nullable("machine_id", DataType::Utf8),
            nullable("execution", DataType::Utf8),
            nullable("batch_id", DataType::Utf8),
        ]))
    }

    fn wide_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ts_ms_field("ts"),
            nullable("machine_id", DataType::Utf8),
            nullable("batch_id", DataType::Utf8),
            nullable("entity_id", DataType::Utf8),
            nullable("execution", DataType::Utf8),
            nullable("duration", DataType::Int64),
            nullable("lot_id", DataType::Utf8),
            nullable("cycle_time", DataType::Float64),
            nullable("s_time", DataType::Timestamp(TimeUnit::Microsecond, None)),
            nullable("e_time", DataType::Timestamp(TimeUnit::Microsecond, None)),
            nullable("window_size", DataType::Int64),
            nullable("piece", DataType::Utf8),
            nullable("work_id", DataType::Utf8),
            nullable("operation_id", DataType::Utf8),
            nullable("state", DataType::Utf8),
            nullable("state_number", DataType::Utf8),
            nullable("state_label", DataType::Utf8),
            nullable("sequence_id", DataType::Int64),
            nullable("utilization", DataType::Float64),
            nullable("state_utilization", DataType::Float64),
            nullable("active", DataType::Float64),
            nullable("disconnected_0", DataType::Float64),
            nullable("lot_size", DataType::Int64),
        ]))
    }

    fn int_batch(values: Vec<i32>) -> RecordBatch {
        let schema = int_schema();
        let array: ArrayRef = Arc::new(Int32Array::from(values));
        RecordBatch::try_new(schema, vec![array]).expect("batch")
    }

    fn lit_ts(value: ScalarValue) -> Expr {
        Expr::Literal(value, None)
    }

    fn bin(left: Expr, op: Operator, right: Expr) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
    }

    fn ts(micros: i64) -> TimestampUs {
        TimestampUs::new(micros).expect("ts")
    }

    /// 2025-08-16 10:00 to 11:00 UTC.
    fn window_ctx() -> RunContext {
        crate::run::test_ctx(1_755_338_400_000_000, 1_755_342_000_000_000)
    }

    fn sample_batch() -> RunContext {
        crate::run::test_ctx(0, 60_000_000)
    }

    #[derive(Debug)]
    struct FakeScan {
        schemas: HashMap<String, SchemaRef>,
        rows: HashMap<String, Vec<RecordBatch>>,
        requests: Mutex<Vec<ExtractRequest>>,
        fetch_count: AtomicUsize,
        fail: Mutex<Option<ScanError>>,
    }

    impl FakeScan {
        fn new() -> Self {
            Self {
                schemas: HashMap::new(),
                rows: HashMap::new(),
                requests: Mutex::new(Vec::new()),
                fetch_count: AtomicUsize::new(0),
                fail: Mutex::new(None),
            }
        }

        fn with_table(mut self, table: &str, schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
            self.schemas.insert(table.to_owned(), schema);
            self.rows.insert(table.to_owned(), batches);
            self
        }

        fn with_fail(self, err: ScanError) -> Self {
            *self.fail.lock().expect("fail lock") = Some(err);
            self
        }

        fn fetch_count(&self) -> usize {
            self.fetch_count.load(Ordering::SeqCst)
        }

        fn requests(&self) -> Vec<ExtractRequest> {
            self.requests.lock().expect("requests").clone()
        }
    }

    impl StagingScan for FakeScan {
        fn schema(&self, table: &str) -> impl Future<Output = Result<SchemaRef, ScanError>> + Send {
            let schema = self.schemas.get(table).cloned();
            async move {
                schema.ok_or_else(|| ScanError::Bridge {
                    class: ErrorClass::Permanent,
                    detail: format!("missing {table}"),
                })
            }
        }

        fn fetch(
            &self,
            req: &ExtractRequest,
        ) -> impl Future<Output = Result<Vec<RecordBatch>, ScanError>> + Send {
            self.fetch_count.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().expect("requests").push(req.clone());
            let fail = self.fail.lock().expect("fail").clone();
            let batches = self.rows.get(&req.table).cloned().unwrap_or_default();
            let table = req.table.clone();
            let max_rows = req.max_rows;
            let fetch = req.fetch;
            let expected = Arc::clone(&req.schema);
            let predicates = req.predicates.clone();
            async move {
                if let Some(err) = fail {
                    return Err(err);
                }
                let mut out = Vec::new();
                for batch in batches {
                    if batch.schema() != expected {
                        let adapted = match RecordBatch::try_new(
                            Arc::clone(&expected),
                            expected
                                .fields()
                                .iter()
                                .map(|field| {
                                    batch.column_by_name(field.name()).cloned().unwrap_or_else(
                                        || {
                                            arrow::array::new_null_array(
                                                field.data_type(),
                                                batch.num_rows(),
                                            )
                                        },
                                    )
                                })
                                .collect(),
                        ) {
                            Ok(adapted) => adapted,
                            Err(_) => {
                                return Err(ScanError::SchemaMismatch {
                                    table: table.clone(),
                                });
                            }
                        };
                        out.push(adapted);
                    } else {
                        out.push(batch);
                    }
                }
                if out.is_empty() {
                    out.push(matching_row(expected, &predicates));
                }
                let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
                if fetch.is_none() && rows as u64 > max_rows {
                    return Err(ScanError::ExtractTooLarge { table, max_rows });
                }
                Ok(out)
            }
        }
    }

    fn matching_row(schema: SchemaRef, predicates: &[Predicate]) -> RecordBatch {
        let arrays = schema
            .fields()
            .iter()
            .map(|field| {
                predicates
                    .iter()
                    .find(|predicate| predicate.column == *field.name())
                    .map(|predicate| literal_array(&predicate.literal, field.data_type()))
                    .unwrap_or_else(|| arrow::array::new_null_array(field.data_type(), 1))
            })
            .collect();
        RecordBatch::try_new(schema, arrays).expect("matching row")
    }

    fn literal_array(literal: &ScalarLit, data_type: &DataType) -> ArrayRef {
        match (literal, data_type) {
            (ScalarLit::Str(value), DataType::Utf8) => {
                Arc::new(StringArray::from(vec![value.as_str()]))
            }
            (ScalarLit::Int(value), DataType::Int32) => {
                Arc::new(Int32Array::from(vec![i32::try_from(*value).unwrap_or(0)]))
            }
            (ScalarLit::Int(value), DataType::Int64) => Arc::new(Int64Array::from(vec![*value])),
            (ScalarLit::Bool(value), DataType::Boolean) => {
                Arc::new(BooleanArray::from(vec![*value]))
            }
            (ScalarLit::Float(value), DataType::Float64) => {
                Arc::new(Float64Array::from(vec![*value]))
            }
            (ScalarLit::TimestampMicros(value), DataType::Timestamp(TimeUnit::Microsecond, _)) => {
                Arc::new(TimestampMicrosecondArray::from(vec![value.micros()]))
            }
            _ => arrow::array::new_null_array(data_type, 1),
        }
    }

    #[tokio::test]
    async fn register_table_overwrites_the_same_name() {
        let schema = StagingSchema::new();
        let first = mem_table(1);
        let second = mem_table(2);
        assert!(
            schema
                .register_table("execution".into(), Arc::clone(&first))
                .expect("first register")
                .is_none()
        );
        let previous = schema
            .register_table("execution".into(), Arc::clone(&second))
            .expect("overwrite");
        assert!(previous.is_some());
        let got = schema
            .table("execution")
            .await
            .expect("lookup")
            .expect("present");
        assert!(Arc::ptr_eq(&got, &second));
        assert!(!Arc::ptr_eq(&got, &first));
    }

    #[test]
    fn memory_schema_provider_rejects_a_duplicate_name() {
        let schema = MemorySchemaProvider::new();
        schema
            .register_table("execution".into(), mem_table(1))
            .expect("first register");
        let err = schema
            .register_table("execution".into(), mem_table(2))
            .expect_err("duplicate");
        assert!(err.to_string().contains("already exists"));
    }

    #[test]
    fn scan_error_is_external_payload() {
        fn assert_bounds<T: std::error::Error + Send + Sync + 'static>() {}
        assert_bounds::<ScanError>();
    }

    #[test]
    fn mapper_accepts_closed_set_through_coerced_shapes() {
        let eq = bin(col("n"), Operator::Eq, lit(7i64));
        let got = expr_to_predicate(&eq).expect("eq");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].column, "n");
        assert_eq!(got[0].op, CompareOp::Eq);
        assert_eq!(got[0].literal, ScalarLit::Int(7));

        let swapped = bin(lit(3i64), Operator::Lt, col("n"));
        let got = expr_to_predicate(&swapped).expect("swapped");
        assert_eq!(got[0].op, CompareOp::Gt);
        assert_eq!(got[0].literal, ScalarLit::Int(3));

        let cast_col = Expr::Cast(Cast::new(Box::new(col("n")), DataType::Int64));
        let try_lit = Expr::TryCast(TryCast::new(Box::new(lit(1i32)), DataType::Int64));
        let got = expr_to_predicate(&bin(cast_col, Operator::GtEq, try_lit)).expect("cast");
        assert_eq!(got[0].op, CompareOp::GtEq);
        assert_eq!(got[0].literal, ScalarLit::Int(1));
    }

    #[test]
    fn mapper_splits_affirmative_between_and_refuses_disjunctions() {
        let between = Expr::Between(Between::new(
            Box::new(col("n")),
            false,
            Box::new(lit(1i64)),
            Box::new(lit(10i64)),
        ));
        let got = expr_to_predicate(&between).expect("between");
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].op, CompareOp::GtEq);
        assert_eq!(got[0].literal, ScalarLit::Int(1));
        assert_eq!(got[1].op, CompareOp::LtEq);
        assert_eq!(got[1].literal, ScalarLit::Int(10));

        let negated_between = Expr::Between(Between::new(
            Box::new(col("n")),
            true,
            Box::new(lit(1i64)),
            Box::new(lit(10i64)),
        ));
        assert!(expr_to_predicate(&negated_between).is_none());

        let or_expr =
            bin(col("n"), Operator::Eq, lit(1i64)).or(bin(col("n"), Operator::Eq, lit(2i64)));
        assert!(expr_to_predicate(&or_expr).is_none());

        let in_list = Expr::InList(InList::new(Box::new(col("n")), vec![lit(1i64)], false));
        assert!(expr_to_predicate(&in_list).is_none());
        let not_in = Expr::InList(InList::new(Box::new(col("n")), vec![lit(1i64)], true));
        assert!(expr_to_predicate(&not_in).is_none());

        let and_expr =
            bin(col("n"), Operator::Gt, lit(1i64)).and(bin(col("n"), Operator::Lt, lit(5i64)));
        assert!(expr_to_predicate(&and_expr).is_none());
    }

    #[test]
    fn timestamp_literals_convert_to_utc_micros_without_rounding() {
        let ms = 1_700_000_000_000i64;
        let cases = [
            ScalarValue::TimestampSecond(Some(ms / 1_000), None),
            ScalarValue::TimestampMillisecond(Some(ms), None),
            ScalarValue::TimestampMicrosecond(Some(ms * 1_000), None),
            ScalarValue::TimestampNanosecond(Some(ms * 1_000_000), None),
            ScalarValue::TimestampMillisecond(Some(ms), Some("UTC".into())),
            ScalarValue::TimestampMillisecond(Some(ms), Some("+00:00".into())),
        ];
        for value in cases {
            let expr = bin(col("ts"), Operator::GtEq, lit_ts(value.clone()));
            let got = expr_to_predicate(&expr).unwrap_or_else(|| panic!("map {value:?}"));
            assert_eq!(
                got[0].literal,
                ScalarLit::TimestampMicros(ts(ms * 1_000)),
                "{value:?}"
            );
        }

        let sub_us = ScalarValue::TimestampNanosecond(Some(ms * 1_000_000 + 1), None);
        assert!(expr_to_predicate(&bin(col("ts"), Operator::Lt, lit_ts(sub_us))).is_none());
        let exact_us = ScalarValue::TimestampMicrosecond(Some(ms * 1_000 + 1), None);
        assert_eq!(
            expr_to_predicate(&bin(col("ts"), Operator::Lt, lit_ts(exact_us)))
                .expect("a microsecond literal maps")[0]
                .literal,
            ScalarLit::TimestampMicros(ts(ms * 1_000 + 1))
        );

        let shifted = ScalarValue::TimestampMillisecond(Some(ms), Some("+01:00".into()));
        assert!(expr_to_predicate(&bin(col("ts"), Operator::GtEq, lit_ts(shifted))).is_none());
    }

    #[test]
    fn supports_filters_pushdown_calls_the_mapper_and_never_answers_exact() {
        let scan =
            Arc::new(FakeScan::new().with_table("t", int_schema(), vec![int_batch(vec![1])]));
        let provider = StagingProvider::new("t", int_schema(), scan, 100);
        let closed = bin(col("n"), Operator::Eq, lit(1i64));
        let between = Expr::Between(Between::new(
            Box::new(col("n")),
            false,
            Box::new(lit(1i64)),
            Box::new(lit(3i64)),
        ));
        let or_expr =
            bin(col("n"), Operator::Eq, lit(1i64)).or(bin(col("n"), Operator::Eq, lit(2i64)));
        let negated_between = Expr::Between(Between::new(
            Box::new(col("n")),
            true,
            Box::new(lit(1i64)),
            Box::new(lit(3i64)),
        ));
        let filters = [&closed, &between, &or_expr, &negated_between];
        let answers = provider
            .supports_filters_pushdown(&filters)
            .expect("pushdown");
        assert_eq!(answers.len(), 4);
        for (filter, answer) in filters.iter().zip(answers.iter()) {
            let mapped = expr_to_predicate(filter);
            if mapped.is_some() {
                assert_eq!(*answer, TableProviderFilterPushDown::Inexact);
            } else {
                assert_eq!(*answer, TableProviderFilterPushDown::Unsupported);
            }
            assert_ne!(*answer, TableProviderFilterPushDown::Exact);
        }
    }

    #[tokio::test]
    async fn scan_does_no_io() {
        let fake =
            Arc::new(FakeScan::new().with_table("t", int_schema(), vec![int_batch(vec![1, 2])]));
        let provider = StagingProvider::new("t", int_schema(), Arc::clone(&fake), 100);
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider))
            .expect("register");
        let df = ctx.sql("SELECT n FROM t WHERE n = 1").await.expect("sql");
        assert_eq!(fake.fetch_count(), 0);
        let _plan = df.create_physical_plan().await.expect("physical");
        assert_eq!(fake.fetch_count(), 0);
        let _ = df.collect().await.expect("collect");
        assert_eq!(fake.fetch_count(), 1);
    }

    #[tokio::test]
    async fn scan_error_from_stream_is_batch_error_scan() {
        let fake = Arc::new(
            FakeScan::new()
                .with_table("t", int_schema(), vec![int_batch(vec![1])])
                .with_fail(ScanError::Bridge {
                    class: ErrorClass::Transient,
                    detail: "connect".into(),
                }),
        );
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session.register_hot("t", fake).await.expect("register");
        let err = session.run("SELECT n FROM t").await.expect_err("scan fail");
        match err {
            BatchError::Scan(ScanError::Bridge {
                class: ErrorClass::Transient,
                detail,
            }) => assert_eq!(detail, "connect"),
            other => panic!("expected Scan Bridge Transient, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn max_rows_plus_one_is_extract_too_large_never_a_truncation() {
        let fake =
            Arc::new(FakeScan::new().with_table("t", int_schema(), vec![int_batch(vec![1, 2, 3])]));
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .register_hot_with_cap("t", fake, 2)
            .await
            .expect("register");
        let err = session.run("SELECT n FROM t").await.expect_err("cap");
        match err {
            BatchError::Scan(ScanError::ExtractTooLarge { table, max_rows }) => {
                assert_eq!(table, "t");
                assert_eq!(max_rows, 2);
            }
            other => panic!("expected ExtractTooLarge, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn limit_without_filter_reaches_fetch_and_inexact_keeps_filter() {
        let fake =
            Arc::new(FakeScan::new().with_table("t", int_schema(), vec![int_batch(vec![1, 2, 3])]));
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .register_hot("t", Arc::clone(&fake))
            .await
            .expect("register");
        session.run("SELECT n FROM t LIMIT 2").await.expect("limit");
        let reqs = fake.requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].fetch, Some(2));

        session
            .run("SELECT n FROM t WHERE n = 1 LIMIT 2")
            .await
            .expect("filtered limit");
        let reqs = fake.requests();
        let filtered = reqs.last().expect("second extract");
        assert!(
            filtered
                .predicates
                .iter()
                .any(|p| p.column == "n" && p.op == CompareOp::Eq)
        );
        assert_eq!(filtered.fetch, None);
    }

    #[tokio::test]
    async fn probe_before_register_uses_scan_schema() {
        let fake = Arc::new(FakeScan::new().with_table("execution", execution_schema(), vec![]));
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .register_hot("execution", Arc::clone(&fake))
            .await
            .expect("probe");
        assert_eq!(fake.fetch_count(), 0);
        session
            .run("SELECT ts FROM execution")
            .await
            .expect("select");
        assert_eq!(fake.fetch_count(), 1);
    }

    #[test]
    fn display_as_names_table_and_predicate_columns_only() {
        let fake = Arc::new(FakeScan::new().with_table("execution", execution_schema(), vec![]));
        let request = ExtractRequest {
            table: "execution".into(),
            schema: execution_schema(),
            projection: vec!["ts".into()],
            predicates: vec![Predicate {
                column: "ts".into(),
                op: CompareOp::GtEq,
                literal: ScalarLit::TimestampMicros(ts(1_700_000_000_000_000)),
            }],
            batch_rows: 8192,
            fetch: None,
            max_rows: 100,
        };
        let exec = StagingExec::new(request, execution_schema(), fake);
        let display = format!(
            "{}",
            datafusion::physical_plan::displayable(&exec).one_line()
        );
        assert!(display.contains("execution"));
        assert!(display.contains("ts"));
        assert!(!display.contains("1700000000000"));
        assert!(!format!("{exec:?}").contains("1700000000000"));
    }

    #[tokio::test]
    async fn live_org_statements_render_window_batch_and_entity_bounds() {
        let ctx = window_ctx();
        let start = ctx.previous_time;
        let stop = ctx.time;
        let batch_id = ctx.run_id.to_string();
        let entity = "machine-1".to_owned();

        for (name, sql) in live_oee_tables() {
            let plan = compile(name, sql, &ctx).unwrap_or_else(|err| panic!("{name}: {err}"));
            let mut sql = plan.sql.clone();
            sql = sql.replace(
                "state_duration(ts) OVER (PARTITION BY machine_id ORDER BY ts) AS duration",
                "CAST(0 AS BIGINT) AS duration",
            );
            sql = sql.replace("DISTINCT ON (machine_id)", "");

            let mut fake = FakeScan::new();
            for table in &plan.relations {
                fake = fake.with_table(table, wide_schema(), vec![]);
            }
            let fake = Arc::new(fake);
            let rt = BatchRuntime::new(64 * 1024 * 1024);
            let session = BatchSession::build(&rt, &ctx).expect("build");
            for table in &plan.relations {
                session
                    .register_hot(table, Arc::clone(&fake))
                    .await
                    .unwrap_or_else(|err| panic!("{name} register {table}: {err}"));
            }

            session
                .run(&sql)
                .await
                .unwrap_or_else(|err| panic!("{name} run failed: {err}\nSQL: {sql}"));

            let reqs = fake.requests();
            assert!(
                !reqs.is_empty(),
                "{name} produced no extract; pushdown would look the same as a no-op mapper"
            );
            let compiled = plan.sql.to_ascii_lowercase();
            let batch_eq = format!("batch_id = '{batch_id}'").to_ascii_lowercase();
            if compiled.contains(&batch_eq) {
                assert!(
                    reqs.iter().any(|req| req.predicates.iter().any(|p| {
                        p.column == "batch_id"
                            && p.op == CompareOp::Eq
                            && p.literal == ScalarLit::Str(batch_id.clone())
                    })),
                    "{name} did not push batch_id: {reqs:?}"
                );
            }
            let entity_eq = format!("machine_id = '{entity}'").to_ascii_lowercase();
            if compiled.contains(&entity_eq) {
                assert!(
                    reqs.iter().any(|req| req.predicates.iter().any(|p| {
                        p.column == "machine_id"
                            && p.op == CompareOp::Eq
                            && p.literal == ScalarLit::Str(entity.clone())
                    })),
                    "{name} did not push entity: {reqs:?}"
                );
            }
            let start_lit = crate::env::timestamp_literal(start)
                .as_str()
                .to_ascii_lowercase();
            if compiled.contains(&start_lit) {
                let start_ok = reqs.iter().any(|req| {
                    req.predicates.iter().any(|p| {
                        p.column == "ts"
                            && p.op == CompareOp::GtEq
                            && p.literal == ScalarLit::TimestampMicros(start)
                    })
                });
                let stop_ok = reqs.iter().any(|req| {
                    req.predicates.iter().any(|p| {
                        p.column == "ts"
                            && matches!(p.op, CompareOp::Lt | CompareOp::LtEq)
                            && p.literal == ScalarLit::TimestampMicros(stop)
                    })
                });
                assert!(
                    start_ok && stop_ok,
                    "{name} did not push window bounds start={start_ok} stop={stop_ok}: {reqs:?}"
                );
            } else if compiled.contains("ts >=") && compiled.contains("ts <=") {
                assert!(
                    reqs.iter().any(|req| req
                        .predicates
                        .iter()
                        .any(|p| p.column == "ts" && p.op == CompareOp::GtEq))
                        && reqs.iter().any(|req| req
                            .predicates
                            .iter()
                            .any(|p| p.column == "ts" && p.op == CompareOp::LtEq)),
                    "{name} did not push piece window bounds: {reqs:?}"
                );
            }
        }
    }

    fn live_oee_tables() -> Vec<(&'static str, &'static str)> {
        vec![
            (
                "cycle",
                r#"SELECT
    run_rows.batch_id,
    run_rows.entity_id AS machine_id,
    p.piece,
    p.work_id,
    p.operation_id,
    p.work_id || '_' || p.operation_id || '_' || p.machine_id as lot_id,
    run_rows.s_time,
    run_rows.e_time,
    run_rows.window_size as cycle_time
FROM run_rows
LEFT JOIN (
    SELECT DISTINCT ON (machine_id)
        machine_id,
        piece,
        work_id,
        operation_id
    FROM piece
    WHERE machine_id = 'machine-1'
        AND ts >= $run.previous_time
        AND ts <= $run.time
    ORDER BY machine_id, ts DESC
) p ON run_rows.entity_id = p.machine_id
WHERE run_rows.batch_id = $run.id
"#,
            ),
            (
                "execution_duration",
                "SELECT ts, machine_id, execution, $run.id as batch_id, STATE_DURATION(ts, machine_id)\nFROM execution\nWHERE ts >= $run.previous_time AND ts < $run.time\nAND machine_id = 'machine-1'\nORDER BY ts ASC\n",
            ),
            (
                "pivot_execution",
                "PIVOT (\n    SELECT batch_id, machine_id, execution, duration\n    FROM execution_duration\n    WHERE machine_id = 'machine-1'\n    AND batch_id = $run.id\n)\nON execution\nUSING SUM(duration)\nGROUP BY batch_id, machine_id\n",
            ),
            (
                "cycle_time_corrected",
                r#"SELECT
    cycle.batch_id,
    cycle.machine_id,
    cycle.lot_id,
    cycle.cycle_time - COALESCE(
        pivot_state.DISCONNECTED_0,
        0
    ) as cycle_time_corrected
FROM cycle
LEFT JOIN pivot_execution ON cycle.batch_id = pivot_execution.batch_id
LEFT JOIN pivot_state ON cycle.batch_id = pivot_state.batch_id
WHERE cycle.batch_id = $run.id
"#,
            ),
            (
                "state_duration",
                r#"SELECT ts, machine_id, state,
  CASE
    WHEN state_number IS NULL OR (state_number::double precision <> state_number::double precision) THEN '0'
    ELSE state_number::varchar
  END AS state_number,
  state || '_' || CASE
    WHEN state_number IS NULL OR (state_number::double precision <> state_number::double precision) THEN '0'
    ELSE state_number::varchar
  END AS state_label,
  $run.id as batch_id, STATE_DURATION(ts, machine_id)
FROM state
WHERE ts >= $run.previous_time AND ts < $run.time
AND machine_id = 'machine-1'
ORDER BY ts ASC
"#,
            ),
            (
                "pivot_state",
                "PIVOT (\n    SELECT batch_id, machine_id, state_label, duration\n    FROM state_duration\n    WHERE machine_id = 'machine-1'\n    AND batch_id = $run.id\n)\nON state_label\nUSING SUM(duration)\nGROUP BY batch_id, machine_id\n",
            ),
            (
                "cycle_utilization",
                r#"SELECT
    cycle.batch_id,
    cycle.machine_id,
    cycle.lot_id,
    COALESCE(SUM(pivot_execution.ACTIVE) / NULLIF(SUM(cycle.cycle_time), 0), 0) as utilization
FROM cycle
LEFT JOIN pivot_execution ON cycle.batch_id = pivot_execution.batch_id
WHERE cycle.batch_id = $run.id
GROUP BY cycle.batch_id, cycle.lot_id, cycle.machine_id
"#,
            ),
            (
                "cycle_state_utilization",
                r#"SELECT
    cycle.lot_id,
    cycle.batch_id,
    cycle.machine_id,
    COALESCE(SUM(sd.duration) / NULLIF(SUM(cycle.cycle_time), 0), 0) as state_utilization
FROM cycle
LEFT JOIN state_duration sd ON cycle.batch_id = sd.batch_id AND sd.state = 'PR'
WHERE cycle.batch_id = $run.id
GROUP BY cycle.batch_id, cycle.lot_id, cycle.machine_id
"#,
            ),
            (
                "lot_utilization",
                "SELECT cu.lot_id, cu.machine_id, AVG((CU.UTILIZATION)::double precision) AS UTILIZATION\nFROM cycle_utilization cu\nJOIN cycle c ON cu.lot_id = c.lot_id\nWHERE c.batch_id = $run.id\nGROUP BY cu.lot_id, cu.machine_id\n",
            ),
            (
                "lot_size",
                "SELECT lot_id, machine_id, COUNT(*) as lot_size\nFROM cycle\nWHERE lot_id = (SELECT lot_id FROM cycle WHERE batch_id = $run.id LIMIT 1)\nGROUP BY lot_id, machine_id\n",
            ),
            (
                "lot_prep_time",
                "SELECT lc.lot_id, c.cycle_time as prep_cycle_time\nFROM lot_cycle lc\nJOIN cycle c ON lc.batch_id = c.batch_id\nWHERE lc.sequence_id = 1\nAND c.batch_id = $run.id\n",
            ),
        ]
    }

    #[test]
    fn every_probed_field_is_nullable() {
        for field in wide_schema().fields() {
            assert!(field.is_nullable(), "{}", field.name());
        }
        assert_eq!(
            wide_schema().field_with_name("ts").expect("ts").data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }
}
