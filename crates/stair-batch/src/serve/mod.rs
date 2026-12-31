// SPDX-License-Identifier: Apache-2.0
//! Ad-hoc query seam (`impl/phases/phase-5/PHASE5_P5.1_QUERY_SEAM.md`).
//!
//! [`QueryEngine`] has two verbs: [`QueryEngine::schema_of`] returns the planned
//! schema; [`QueryEngine::stream`] returns coalesced record batches.
//! The concurrency permit lives inside [`AdHocEngine::stream`], not on the trait,
//! and is released when [`QueryStream`] is dropped.
//! The org catalog and the lazy staging provider over RisingWave are P5.3's.

mod engine;
mod plan_cache;
mod read_metrics;
mod session;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::SchemaProvider;
use datafusion::error::DataFusionError;
use tokio::task::JoinError;

use crate::scan::{ErrorClass, ScanError};
use crate::session::find_scan;

pub use engine::{AdHocEngine, DEFAULT_STATEMENT_TIMEOUT, MemQueryEngine, QueryStream};
#[cfg(feature = "iceberg")]
pub(crate) use read_metrics::lake_read_manifests;
pub use read_metrics::{LakeReadStage, init_read_metrics, lake_read_stage};
pub use session::AdHocSession;

/// Caller-facing ad-hoc query failure. Distinct from [`crate::BatchError`]:
/// this type may quote the statement's identifiers.
#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    /// Host lookup returned no schemas for this org.
    #[error("unknown org {org}")]
    UnknownOrg {
        /// Org string the caller supplied.
        org: String,
    },
    /// Logical or physical planning, including refused DDL / DML / `SET`.
    #[error(transparent)]
    Plan(DataFusionError),
    /// Unwrapped from the DataFusion chain, as [`crate::BatchSession::run`] does.
    #[error(transparent)]
    Scan(ScanError),
    /// Execution, including resources-exhausted from the memory pool.
    #[error(transparent)]
    Exec(DataFusionError),
    /// Missing default catalog, or a planner panic caught by a later ticket.
    #[error("{detail}")]
    Internal {
        /// Why the engine considers this its own bug.
        detail: String,
    },
}

/// Tonic-free classification for a protocol layer to map.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryErrorKind {
    /// Unknown org.
    NotFound,
    /// Bad statement, refused DDL/DML/`SET`, or a caller-visible execution error.
    InvalidArgument,
    /// Memory pool exhausted, or a staging extract that overflowed its row cap.
    ResourceExhausted,
    /// Transient staging bridge failure.
    Unavailable,
    /// Engine or host bug.
    Internal,
}

impl QueryError {
    /// Classify by [`DataFusionError::find_root`] (S9). No catchall on DataFusion.
    #[must_use]
    pub fn kind(&self) -> QueryErrorKind {
        match self {
            Self::UnknownOrg { .. } => QueryErrorKind::NotFound,
            Self::Plan(err) | Self::Exec(err) => classify_df(err),
            Self::Scan(err) => classify_scan(err),
            Self::Internal { .. } => QueryErrorKind::Internal,
        }
    }

    fn from_plan(err: DataFusionError) -> Self {
        match find_scan(&err) {
            Some(scan) => Self::Scan(scan),
            None => Self::Plan(err),
        }
    }

    fn from_exec(err: DataFusionError) -> Self {
        match find_scan(&err) {
            Some(scan) => Self::Scan(scan),
            None => Self::Exec(err),
        }
    }

    fn from_join(err: JoinError) -> Self {
        Self::Internal {
            detail: if err.is_panic() {
                "ad-hoc plan task panicked".into()
            } else {
                "ad-hoc plan task cancelled".into()
            },
        }
    }
}

fn classify_scan(err: &ScanError) -> QueryErrorKind {
    match err {
        ScanError::Bridge {
            class: ErrorClass::Transient,
            ..
        } => QueryErrorKind::Unavailable,
        ScanError::ExtractTooLarge { .. } => QueryErrorKind::ResourceExhausted,
        ScanError::Bridge {
            class: ErrorClass::Permanent,
            ..
        }
        | ScanError::UnsupportedColumn { .. }
        | ScanError::CellType { .. }
        | ScanError::SchemaMismatch { .. } => QueryErrorKind::Internal,
    }
}

fn classify_df(err: &DataFusionError) -> QueryErrorKind {
    match err.find_root() {
        DataFusionError::SQL(_, _)
        | DataFusionError::Plan(_)
        | DataFusionError::SchemaError(_, _)
        | DataFusionError::NotImplemented(_)
        | DataFusionError::Execution(_) => QueryErrorKind::InvalidArgument,
        DataFusionError::ResourcesExhausted(_) => QueryErrorKind::ResourceExhausted,
        DataFusionError::Configuration(_)
        | DataFusionError::IoError(_)
        | DataFusionError::Internal(_)
        | DataFusionError::External(_)
        | DataFusionError::ArrowError(_, _)
        | DataFusionError::ParquetError(_)
        | DataFusionError::ObjectStore(_)
        | DataFusionError::ExecutionJoin(_)
        | DataFusionError::Substrait(_)
        | DataFusionError::Ffi(_) => QueryErrorKind::Internal,
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            classify_df(inner)
        }
        DataFusionError::Shared(inner) => classify_df(inner),
        DataFusionError::Collection(errs) => errs
            .first()
            .map(classify_df)
            .unwrap_or(QueryErrorKind::Internal),
    }
}

/// Schema name → provider. Duplicate names are unrepresentable.
#[derive(Clone, Default)]
pub struct OrgSchemas {
    inner: BTreeMap<String, Arc<dyn SchemaProvider>>,
}

impl OrgSchemas {
    /// Empty bundle.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert `name`. A second insert of the same name overwrites.
    #[must_use]
    pub fn insert(mut self, name: impl Into<String>, provider: Arc<dyn SchemaProvider>) -> Self {
        self.inner.insert(name.into(), provider);
        self
    }
}

/// Sync org lookup. Must not do I/O.
pub trait OrgCatalog: Send + Sync + 'static {
    /// `Ok(None)` is "no such org". `Err` is an admission refusal (PD1);
    /// no production catalog refuses today.
    fn schemas(&self, org: &str) -> Result<Option<OrgSchemas>, QueryError>;
}

/// Protocol-facing ad-hoc engine: `(org, SQL)` → schema or stream.
#[async_trait]
pub trait QueryEngine: Send + Sync + 'static {
    /// Planned schema. No physical plan, no execution, no permit.
    async fn schema_of(&self, org: &str, sql: &str) -> Result<SchemaRef, QueryError>;

    /// Plan, take a concurrency permit, start a coalesced stream.
    async fn stream(&self, org: &str, sql: &str) -> Result<QueryStream, QueryError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::num::NonZeroUsize;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    use arrow::array::{ArrayRef, Int32Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use async_trait::async_trait;
    use datafusion::catalog::{MemTable, SchemaProvider, Session, TableProvider};
    use datafusion::common::Result as DfResult;
    use datafusion::logical_expr::{Expr, TableType};
    use datafusion::physical_plan::ExecutionPlan;
    use futures::{StreamExt, TryStreamExt};

    use crate::scan::StagingSchema;
    use crate::session::BatchRuntime;

    struct MapCatalog {
        orgs: BTreeMap<String, OrgSchemas>,
    }

    impl OrgCatalog for MapCatalog {
        fn schemas(&self, org: &str) -> Result<Option<OrgSchemas>, QueryError> {
            Ok(self.orgs.get(org).cloned())
        }
    }

    fn engine(
        rt: Arc<BatchRuntime>,
        org: &str,
        schemas: OrgSchemas,
        limit: usize,
    ) -> AdHocEngine<MapCatalog> {
        let mut orgs = BTreeMap::new();
        orgs.insert(org.to_owned(), schemas);
        AdHocEngine::new(
            rt,
            MapCatalog { orgs },
            NonZeroUsize::new(limit).expect("limit"),
        )
    }

    async fn poll_once<F: Future>(mut fut: Pin<&mut F>) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await
    }

    async fn assert_pending<F: Future>(fut: Pin<&mut F>) {
        assert!(
            poll_once(fut).await.is_pending(),
            "future resolved while it should wait"
        );
    }

    fn mem_table_i32(values: Vec<i32>) -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let array: ArrayRef = Arc::new(Int32Array::from(values));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("memtable"))
    }

    fn mem_table_i64(n: usize) -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let array: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n as i64));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("memtable"))
    }

    fn staging_with(table: &str, provider: Arc<dyn TableProvider>) -> OrgSchemas {
        let schema = Arc::new(StagingSchema::new());
        schema
            .register_table(table.to_owned(), provider)
            .expect("register");
        OrgSchemas::new().insert("staging", schema)
    }

    fn session(rt: &BatchRuntime, schemas: OrgSchemas) -> AdHocSession {
        AdHocSession::build(rt, schemas).expect("build")
    }

    #[derive(Debug)]
    struct ScanCounter {
        inner: Arc<dyn TableProvider>,
        scans: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl TableProvider for ScanCounter {
        fn schema(&self) -> SchemaRef {
            self.inner.schema()
        }

        fn table_type(&self) -> TableType {
            self.inner.table_type()
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DfResult<Arc<dyn ExecutionPlan>> {
            self.scans.fetch_add(1, Ordering::SeqCst);
            self.inner.scan(state, projection, filters, limit).await
        }
    }

    #[derive(Debug)]
    struct FailScan {
        schema: SchemaRef,
        err: ScanError,
    }

    #[async_trait]
    impl TableProvider for FailScan {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DfResult<Arc<dyn ExecutionPlan>> {
            Err(DataFusionError::External(Box::new(self.err.clone())))
        }
    }

    #[tokio::test]
    async fn t1_plan_schema_select_one_does_not_execute() {
        let scans = Arc::new(AtomicUsize::new(0));
        let counted = Arc::new(ScanCounter {
            inner: mem_table_i32(vec![1]),
            scans: Arc::clone(&scans),
        });
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = session(&rt, staging_with("t", counted));

        let schema = session
            .plan_schema("SELECT 1 AS n")
            .await
            .expect("plan_schema");
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "n");
        assert_eq!(scans.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn t4_ddl_dml_and_set_are_plan_invalid_argument() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = session(&rt, staging_with("t", mem_table_i32(vec![1])));

        for sql in [
            "CREATE TABLE foo (x INTEGER)",
            "INSERT INTO staging.t VALUES (2)",
            "SET datafusion.execution.target_partitions = 99",
        ] {
            let err = session.plan_schema(sql).await.expect_err(sql);
            assert!(
                matches!(err, QueryError::Plan(_)),
                "{sql}: expected Plan, got {err:?}"
            );
            assert_eq!(err.kind(), QueryErrorKind::InvalidArgument, "{sql}");
            assert!(err.to_string().contains("not supported"), "{sql}: {err}");
        }
    }

    #[tokio::test]
    async fn t5_unknown_column_is_named_invalid_argument() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = session(&rt, staging_with("t", mem_table_i32(vec![1])));
        let err = session
            .plan_schema("SELECT nope FROM staging.t")
            .await
            .expect_err("nope");
        assert!(matches!(err, QueryError::Plan(_)));
        assert_eq!(err.kind(), QueryErrorKind::InvalidArgument);
        assert!(err.to_string().contains("nope"), "{err}");
    }

    #[tokio::test]
    async fn t6_state_duration_is_not_registered() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = session(&rt, OrgSchemas::new());
        let err = session
            .plan_schema("SELECT state_duration(1)")
            .await
            .expect_err("udwf");
        assert!(matches!(err, QueryError::Plan(_)));
        assert_eq!(err.kind(), QueryErrorKind::InvalidArgument);
        assert!(err.to_string().contains("state_duration"), "{err}");
    }

    #[tokio::test]
    async fn t7_bare_name_does_not_resolve_and_orgs_are_isolated() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let a = session(&rt, staging_with("t", mem_table_i32(vec![1])));
        let b = session(&rt, staging_with("u", mem_table_i32(vec![2])));

        let bare = a.plan_schema("SELECT n FROM t").await.expect_err("bare");
        assert!(matches!(bare, QueryError::Plan(_)));

        a.plan_schema("SELECT n FROM staging.t")
            .await
            .expect("a sees t");
        let missing = a
            .plan_schema("SELECT n FROM staging.u")
            .await
            .expect_err("a must not see b");
        assert!(matches!(missing, QueryError::Plan(_)));

        b.plan_schema("SELECT n FROM staging.u")
            .await
            .expect("b sees u");
        let missing = b
            .plan_schema("SELECT n FROM staging.t")
            .await
            .expect_err("b must not see a");
        assert!(matches!(missing, QueryError::Plan(_)));
    }

    #[tokio::test]
    async fn t11_transient_bridge_scan_is_unavailable() {
        let scan = ScanError::Bridge {
            class: ErrorClass::Transient,
            detail: "connect".into(),
        };
        let provider = Arc::new(FailScan {
            schema: Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)])),
            err: scan.clone(),
        });
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = session(&rt, staging_with("t", provider));
        let err = session
            .plan("SELECT n FROM staging.t")
            .await
            .expect_err("scan");
        match err {
            QueryError::Scan(got) => {
                assert_eq!(got, scan);
                assert_eq!(QueryError::Scan(got).kind(), QueryErrorKind::Unavailable);
            }
            other => panic!("expected Scan, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn t12_small_pool_order_by_is_exec_resource_exhausted() {
        let rt = BatchRuntime::new(8 * 1024);
        let session = session(&rt, staging_with("t", mem_table_i64(50_000)));
        let (_schema, plan) = session
            .plan("SELECT * FROM staging.t ORDER BY n DESC")
            .await
            .expect("plan");
        let stream = session.execute(plan).expect("execute start");
        let err = match stream.try_collect::<Vec<RecordBatch>>().await {
            Ok(_) => panic!("should not spill to disk or succeed"),
            Err(df) => QueryError::from_exec(df),
        };
        assert!(
            matches!(err, QueryError::Exec(_)),
            "expected Exec, got {err:?}"
        );
        assert_eq!(err.kind(), QueryErrorKind::ResourceExhausted);
        assert!(
            !err.to_string().contains("tmp"),
            "disk manager must be disabled: {err}"
        );
    }

    fn mem_table_i32_parts(parts: Vec<Vec<i32>>) -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let partitions = parts
            .into_iter()
            .map(|values| {
                let array: ArrayRef = Arc::new(Int32Array::from(values));
                let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
                vec![batch]
            })
            .collect();
        Arc::new(MemTable::try_new(schema, partitions).expect("memtable"))
    }

    fn counted_engine(
        values: Vec<Vec<i32>>,
        scans: Arc<AtomicUsize>,
        limit: usize,
    ) -> AdHocEngine<MapCatalog> {
        let counted = Arc::new(ScanCounter {
            inner: mem_table_i32_parts(values),
            scans,
        });
        let rt = Arc::new(BatchRuntime::new(64 * 1024 * 1024));
        engine(rt, "org", staging_with("t", counted), limit)
    }

    #[tokio::test]
    async fn t2_stream_two_partitions_yields_every_row() {
        let rt = Arc::new(BatchRuntime::new(64 * 1024 * 1024));
        let engine = engine(
            rt,
            "org",
            staging_with("t", mem_table_i32_parts(vec![vec![1, 2], vec![3, 4]])),
            1,
        );
        let stream = engine
            .stream("org", "SELECT n FROM staging.t")
            .await
            .expect("stream");
        assert_eq!(stream.schema().field(0).name(), "n");
        let batches: Vec<RecordBatch> = stream.try_collect().await.expect("collect");
        let mut rows = Vec::new();
        for batch in &batches {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("i32");
            rows.extend(col.iter().map(|v| v.expect("non-null")));
        }
        rows.sort_unstable();
        assert_eq!(rows, vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn t3_unknown_org_is_not_found() {
        let rt = Arc::new(BatchRuntime::new(64 * 1024 * 1024));
        let engine = engine(rt, "org", OrgSchemas::new(), 1);
        for verb in ["schema_of", "stream"] {
            let err = if verb == "schema_of" {
                engine
                    .schema_of("missing", "SELECT 1")
                    .await
                    .expect_err(verb)
            } else {
                engine
                    .stream("missing", "SELECT 1")
                    .await
                    .map(|_| ())
                    .expect_err(verb)
            };
            assert!(
                matches!(err, QueryError::UnknownOrg { ref org } if org == "missing"),
                "{verb}: {err:?}"
            );
            assert_eq!(err.kind(), QueryErrorKind::NotFound, "{verb}");
        }
    }

    #[tokio::test]
    async fn t8_limit_one_second_stream_waits_for_drop() {
        let scans = Arc::new(AtomicUsize::new(0));
        let engine = counted_engine(vec![vec![1]], Arc::clone(&scans), 1);
        let sql = "SELECT n FROM staging.t";
        let first = engine.stream("org", sql).await.expect("first");

        let mut second = Box::pin(engine.stream("org", sql));
        assert_pending(second.as_mut()).await;
        for _ in 0..64 {
            if scans.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            scans.load(Ordering::SeqCst) >= 2,
            "second stream never reached physical planning"
        );
        tokio::task::yield_now().await;
        assert_pending(second.as_mut()).await;
        drop(first);
        second.await.expect("second after drop");
    }

    #[tokio::test]
    async fn t9_drop_after_one_batch_releases_permit() {
        let rt = Arc::new(BatchRuntime::new(64 * 1024 * 1024));
        let engine = engine(
            rt,
            "org",
            staging_with("t", mem_table_i32_parts(vec![vec![1], vec![2]])),
            1,
        );
        let sql = "SELECT n FROM staging.t";
        let mut stream = engine.stream("org", sql).await.expect("stream");
        let _batch = stream.next().await.expect("one batch").expect("ok");
        drop(stream);

        let mut next = std::pin::pin!(engine.stream("org", sql));
        for _ in 0..64 {
            match poll_once(next.as_mut()).await {
                Poll::Ready(result) => {
                    result.expect("permit released");
                    return;
                }
                Poll::Pending => tokio::task::yield_now().await,
            }
        }
        panic!("dropping QueryStream after one batch did not release the permit");
    }

    #[tokio::test]
    async fn t10_drop_stream_future_leaves_next_acquire_free() {
        let scans = Arc::new(AtomicUsize::new(0));
        let engine = counted_engine(vec![vec![1]], Arc::clone(&scans), 1);
        let sql = "SELECT n FROM staging.t";
        let first = engine.stream("org", sql).await.expect("first");

        let mut second = Box::pin(engine.stream("org", sql));
        assert_pending(second.as_mut()).await;
        for _ in 0..64 {
            if scans.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            scans.load(Ordering::SeqCst) >= 2,
            "second stream never reached physical planning"
        );
        tokio::task::yield_now().await;
        drop(second);

        let mut third = std::pin::pin!(engine.stream("org", sql));
        assert_pending(third.as_mut()).await;
        for _ in 0..64 {
            if scans.load(Ordering::SeqCst) >= 3 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            scans.load(Ordering::SeqCst) >= 3,
            "third stream never reached physical planning"
        );
        tokio::task::yield_now().await;
        drop(first);

        for _ in 0..64 {
            match poll_once(third.as_mut()).await {
                Poll::Ready(result) => {
                    result.expect("next acquire free");
                    return;
                }
                Poll::Pending => tokio::task::yield_now().await,
            }
        }
        panic!("dropping the stream() future leaked a permit waiter");
    }

    #[tokio::test]
    async fn t13_mem_query_engine_answers_schema_stream_unknown_org_and_fail_next() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let array: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
        let mut orgs = BTreeMap::new();
        orgs.insert("org".to_owned(), (Arc::clone(&schema), vec![batch.clone()]));
        let engine = MemQueryEngine::new(orgs);

        let got = engine.schema_of("org", "ignored").await.expect("schema");
        assert_eq!(got, schema);

        let stream = engine.stream("org", "ignored").await.expect("stream");
        assert_eq!(stream.schema(), schema);
        let batches: Vec<RecordBatch> = stream.try_collect().await.expect("collect");
        assert_eq!(batches, vec![batch]);

        let err = engine
            .schema_of("missing", "ignored")
            .await
            .expect_err("unknown schema_of");
        assert!(matches!(err, QueryError::UnknownOrg { ref org } if org == "missing"));
        assert_eq!(err.kind(), QueryErrorKind::NotFound);
        let err = engine
            .stream("missing", "ignored")
            .await
            .map(|_| ())
            .expect_err("unknown stream");
        assert!(matches!(err, QueryError::UnknownOrg { ref org } if org == "missing"));
        assert_eq!(err.kind(), QueryErrorKind::NotFound);

        engine.fail_next(QueryError::Internal {
            detail: "injected".into(),
        });
        let err = engine
            .schema_of("org", "ignored")
            .await
            .expect_err("fail_next schema_of");
        assert!(matches!(err, QueryError::Internal { ref detail } if detail == "injected"));
        engine.schema_of("org", "ignored").await.expect("cleared");

        engine.fail_next(QueryError::Internal {
            detail: "stream".into(),
        });
        let err = engine
            .stream("org", "ignored")
            .await
            .map(|_| ())
            .expect_err("fail_next stream");
        assert!(matches!(err, QueryError::Internal { ref detail } if detail == "stream"));
    }
}
