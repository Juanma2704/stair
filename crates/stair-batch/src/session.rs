// SPDX-License-Identifier: Apache-2.0
//! Per-batch `SessionContext` and the worker-shared bounded `RuntimeEnv` (D4).

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use datafusion::catalog::SchemaProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_plan::collect;
use datafusion::prelude::{DataFrame, SQLOptions, SessionConfig, SessionContext};

use crate::functions::state_duration::StateDuration;
#[cfg(feature = "iceberg")]
use crate::lake::{RetainScansUnderWindows, retain_scans};
use crate::run::RunContext;
use crate::scan::{DEFAULT_EXTRACT_ROWS, ScanError, StagingProvider, StagingScan, StagingSchema};

const DEFAULT_TARGET_PARTITIONS: usize = 4;
const TARGET_PARTITIONS_ENV: &str = "STAIR_BATCH_TARGET_PARTITIONS";
const ORG_SCHEMA: &str = "org";

/// Worker-scoped runtime: one bounded memory pool shared by every batch
/// session on this worker (D4).
pub struct BatchRuntime {
    env: Arc<RuntimeEnv>,
}

impl BatchRuntime {
    /// Fixed-size pool and [`DiskManagerMode::Disabled`].
    ///
    /// The per-context default env is unbounded, and limits only span sessions
    /// when the env is shared. With the disk manager on its default, an
    /// over-budget `SortExec` spills to the worker's temp directory instead of
    /// failing.
    #[must_use]
    pub fn new(memory_limit_bytes: usize) -> Self {
        let env = RuntimeEnvBuilder::new()
            .with_memory_limit(memory_limit_bytes, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build();
        let env = match env {
            Ok(env) => Arc::new(env),
            Err(err) => {
                unreachable!(
                    "RuntimeEnvBuilder with a greedy pool and Disabled disk manager: {err}"
                )
            }
        };
        Self { env }
    }

    /// The pool that every session of this runtime counts its memory on. Work beside a query
    /// reserves here, so the one limit holds for both.
    #[must_use]
    pub fn memory_pool(&self) -> &Arc<dyn MemoryPool> {
        &self.env.memory_pool
    }
}

/// One batch's session. Deliberately not `Clone`: a `SessionContext` clone
/// shares one `Arc<RwLock<SessionState>>` and is never isolation.
pub struct BatchSession {
    pub(crate) ctx: SessionContext,
    /// Same `Arc` registered on the default catalog as `"org"`. Face 3
    /// re-register overwrites through this handle.
    pub(crate) org: Arc<StagingSchema>,
}

impl BatchSession {
    /// Build a fresh session on `rt`'s env. Registers [`StagingSchema`] under
    /// the default catalog as `"org"` and sets it as the session default schema
    /// so a bare table name resolves. Registers `state_duration` closed over
    /// `run.time`.
    ///
    /// # Errors
    ///
    /// Returns [`BatchError::Plan`] when the default catalog is missing or
    /// schema registration fails.
    pub fn build(rt: &BatchRuntime, run: &RunContext) -> Result<Self, BatchError> {
        let ctx = session_context(rt);
        ctx.register_udwf(StateDuration::udwf(run.time));
        let org = Arc::new(StagingSchema::new());
        let catalog_name = ctx
            .state()
            .config()
            .options()
            .catalog
            .default_catalog
            .clone();
        let catalog = ctx.catalog(&catalog_name).ok_or_else(|| {
            BatchError::Plan(DataFusionError::Internal(
                "default catalog missing after SessionStateBuilder".into(),
            ))
        })?;
        catalog
            .register_schema(ORG_SCHEMA, Arc::clone(&org) as Arc<dyn SchemaProvider>)
            .map_err(BatchError::Plan)?;
        Ok(Self { ctx, org })
    }

    /// Probe `scan.schema(table)` then register a [`StagingProvider`] under the
    /// normalized name. Overwrites an existing registration (D3 Face 3).
    ///
    /// # Errors
    ///
    /// Returns [`BatchError::Scan`] when the probe fails, [`BatchError::Plan`]
    /// when catalog registration fails.
    pub async fn register_hot<S: StagingScan + 'static>(
        &self,
        table: &str,
        scan: Arc<S>,
    ) -> Result<(), BatchError> {
        self.register_hot_with_cap(table, scan, DEFAULT_EXTRACT_ROWS)
            .await
    }

    /// Same as [`Self::register_hot`] with an explicit row cap.
    pub(crate) async fn register_hot_with_cap<S: StagingScan + 'static>(
        &self,
        table: &str,
        scan: Arc<S>,
        max_rows: u64,
    ) -> Result<(), BatchError> {
        let schema = scan.schema(table).await.map_err(BatchError::Scan)?;
        let provider = StagingProvider::new(table.to_owned(), schema, scan, max_rows);
        self.org
            .register_table(table.to_owned(), Arc::new(provider))
            .map_err(BatchError::Plan)?;
        Ok(())
    }

    /// `sql_with_options` with DDL, DML, and statements refused, then `collect`.
    ///
    /// The result is held whole and reserves nothing, so the pool counts every batch its Lake
    /// scans read ([`Self::stream`] counts only what is in flight).
    ///
    /// Walks `Error::source` and downcasts to [`ScanError`] before falling back
    /// to [`BatchError::Plan`] (planning) or [`BatchError::Exec`] (collect).
    ///
    /// # Errors
    ///
    /// Refused SQL, planning failures, scan failures, and execution failures.
    pub async fn run(&self, sql: &str) -> Result<Vec<RecordBatch>, BatchError> {
        let df = self.frame(sql).await?;
        // Empty collect has no batches to take a schema from; D8 still needs one
        // for the empty-CREATE, so a zero-row batch carries the planned schema.
        let schema = Arc::clone(df.schema().inner());
        let collected = async {
            let plan = df.create_physical_plan().await?;
            #[cfg(feature = "iceberg")]
            let plan = retain_scans(plan)?;
            collect(plan, self.ctx.task_ctx()).await
        };
        match collected.await {
            Ok(mut batches) => {
                if batches.is_empty() {
                    batches.push(RecordBatch::new_empty(schema));
                }
                Ok(batches)
            }
            Err(err) => Err(unwrap_scan(err, BatchError::Exec)),
        }
    }

    /// [`Self::run`] without the collect: batches arrive as the query produces them, and the
    /// stream carries the planned schema also when it yields none.
    ///
    /// # Errors
    ///
    /// Refused SQL and planning failures. An execution failure is an item of the stream.
    pub async fn stream(&self, sql: &str) -> Result<SendableRecordBatchStream, BatchError> {
        self.frame(sql)
            .await?
            .execute_stream()
            .await
            .map_err(|err| unwrap_scan(err, BatchError::Exec))
    }

    async fn frame(&self, sql: &str) -> Result<DataFrame, BatchError> {
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        self.ctx
            .sql_with_options(sql, options)
            .await
            .map_err(|err| unwrap_scan(err, BatchError::Plan))
    }
}

/// One error boundary for the whole engine. No `partial`.
#[derive(Debug, thiserror::Error)]
pub enum BatchError {
    /// Compile-front failure. Identifiers only.
    #[error("{table}: {detail}")]
    Compile {
        /// Table being compiled.
        table: String,
        /// Why compile failed, never the SQL text.
        detail: String,
    },
    /// Planning failed, including refused DDL / DML / statements.
    #[error(transparent)]
    Plan(DataFusionError),
    /// Staging extract failed. Preserves the implementor's class for D7.
    #[error(transparent)]
    Scan(ScanError),
    /// Execution failed, including resources-exhausted from the D4 pool.
    #[error(transparent)]
    Exec(DataFusionError),
}

fn target_partitions_from_env() -> usize {
    parse_target_partitions(std::env::var(TARGET_PARTITIONS_ENV).ok().as_deref())
}

fn parse_target_partitions(raw: Option<&str>) -> usize {
    match raw {
        Some(value) => value
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0)
            .unwrap_or(DEFAULT_TARGET_PARTITIONS),
        None => DEFAULT_TARGET_PARTITIONS,
    }
}

/// Shared `SessionConfig` + `SessionStateBuilder` + runtime env (D4). Not the
/// UDWF, not schema registration.
pub(crate) fn session_context(rt: &BatchRuntime) -> SessionContext {
    let mut config = SessionConfig::new().with_target_partitions(target_partitions_from_env());
    // The top-k aggregate reserves nothing on the pool for its heap (D4).
    config.options_mut().optimizer.enable_topk_aggregation = false;
    let catalog = config.options().catalog.default_catalog.clone();
    let config = config.with_default_catalog_and_schema(catalog, ORG_SCHEMA);
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(Arc::clone(&rt.env))
        .with_default_features();
    #[cfg(feature = "iceberg")]
    let state = state.with_physical_optimizer_rule(Arc::new(RetainScansUnderWindows));
    SessionContext::new_with_state(state.build())
}

pub(crate) fn find_scan(err: &DataFusionError) -> Option<ScanError> {
    let mut source: &(dyn std::error::Error + 'static) = err;
    loop {
        if let Some(scan) = source.downcast_ref::<ScanError>() {
            return Some(scan.clone());
        }
        source = source.source()?;
    }
}

fn unwrap_scan(err: DataFusionError, fallback: fn(DataFusionError) -> BatchError) -> BatchError {
    match find_scan(&err) {
        Some(scan) => BatchError::Scan(scan),
        None => fallback(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int32Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::{MemTable, SchemaProvider, TableProvider};
    use futures::TryStreamExt;

    use crate::scan::ErrorClass;

    fn sample_batch() -> RunContext {
        crate::run::test_ctx(0, 60_000_000)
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

    #[test]
    fn parse_target_partitions_defaults_and_rejects_zero() {
        assert_eq!(parse_target_partitions(None), 4);
        assert_eq!(parse_target_partitions(Some("8")), 8);
        assert_eq!(parse_target_partitions(Some("0")), 4);
        assert_eq!(parse_target_partitions(Some("nope")), 4);
    }

    #[tokio::test]
    async fn build_is_per_batch_and_runs_select() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        let batches = session.run("SELECT 1 AS n").await.expect("select");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            session.ctx.state().config().target_partitions(),
            parse_target_partitions(std::env::var(TARGET_PARTITIONS_ENV).ok().as_deref())
        );
    }

    #[tokio::test]
    async fn ddl_dml_and_statements_are_refused() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .org
            .register_table("t".into(), mem_table_i32(vec![1]))
            .expect("register");

        let ddl = session.run("CREATE TABLE foo (x INTEGER)").await;
        assert!(matches!(ddl, Err(BatchError::Plan(_))));
        assert!(ddl.unwrap_err().to_string().contains("DDL not supported"));

        let dml = session.run("INSERT INTO t VALUES (2)").await;
        assert!(matches!(dml, Err(BatchError::Plan(_))));
        assert!(dml.unwrap_err().to_string().contains("DML not supported"));

        let stmt = session
            .run("SET datafusion.execution.target_partitions = 99")
            .await;
        assert!(matches!(stmt, Err(BatchError::Plan(_))));
        assert!(
            stmt.unwrap_err()
                .to_string()
                .contains("Statement not supported")
        );
        assert_ne!(session.ctx.state().config().target_partitions(), 99);
    }

    #[tokio::test]
    async fn view_stream_yields_rows_keeps_an_empty_schema_and_refuses_ddl() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .org
            .register_table("t".into(), mem_table_i32(vec![1, 2]))
            .expect("register");

        let rows = session.stream("SELECT n FROM t").await.expect("stream");
        let batches: Vec<_> = rows.try_collect().await.expect("rows");
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

        let none = session
            .stream("SELECT n FROM t WHERE n > 9")
            .await
            .expect("stream");
        assert_eq!(none.schema().field(0).name(), "n");
        let batches: Vec<_> = none.try_collect().await.expect("rows");
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);

        let ddl = session.stream("CREATE TABLE foo (x INTEGER)").await;
        assert!(matches!(ddl, Err(BatchError::Plan(_))));
    }

    #[tokio::test]
    async fn org_schema_is_default_and_bare_names_resolve() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .org
            .register_table("execution".into(), mem_table_i32(vec![7]))
            .expect("register");

        let bare = session.run("SELECT n FROM execution").await.expect("bare");
        assert_eq!(bare[0].num_rows(), 1);

        let catalog_name = session
            .ctx
            .state()
            .config()
            .options()
            .catalog
            .default_catalog
            .clone();
        let catalog = session.ctx.catalog(&catalog_name).expect("catalog");
        assert!(catalog.schema(ORG_SCHEMA).is_some());
        assert!(catalog.schema("staging").is_none());
        assert!(catalog.schema("cold").is_none());
    }

    #[tokio::test]
    async fn two_sessions_share_one_runtime_env() {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let a = BatchSession::build(&rt, &sample_batch()).expect("a");
        let b = BatchSession::build(&rt, &sample_batch()).expect("b");
        assert!(Arc::ptr_eq(a.ctx.state().runtime_env(), &rt.env));
        assert!(Arc::ptr_eq(b.ctx.state().runtime_env(), &rt.env));
        assert!(Arc::ptr_eq(
            a.ctx.state().runtime_env(),
            b.ctx.state().runtime_env()
        ));
    }

    #[tokio::test]
    async fn memory_exhaustion_is_a_per_table_exec_error() {
        let rt = BatchRuntime::new(8 * 1024);
        let session = BatchSession::build(&rt, &sample_batch()).expect("build");
        session
            .org
            .register_table("t".into(), mem_table_i64(50_000))
            .expect("register");

        let err = session
            .run("SELECT * FROM t ORDER BY n DESC")
            .await
            .expect_err("should not spill to disk or succeed");
        let BatchError::Exec(df) = err else {
            panic!("expected Exec, got {err:?}");
        };
        assert!(
            matches!(df.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got {df}"
        );
        assert!(
            !df.to_string().contains("tmp"),
            "disk manager must be disabled: {df}"
        );
    }

    #[test]
    fn run_unwraps_scan_error_from_external() {
        let scan = ScanError::ExtractTooLarge {
            table: "execution".into(),
            max_rows: 10,
        };
        let err = DataFusionError::External(Box::new(scan.clone()));
        match unwrap_scan(err, BatchError::Exec) {
            BatchError::Scan(got) => assert_eq!(got, scan),
            other => panic!("expected Scan, got {other:?}"),
        }
    }

    #[test]
    fn run_unwraps_scan_error_through_a_wrapper() {
        let scan = ScanError::Bridge {
            class: ErrorClass::Transient,
            detail: "connect".into(),
        };
        let err = DataFusionError::Context(
            "collect".into(),
            Box::new(DataFusionError::External(Box::new(scan.clone()))),
        );
        match unwrap_scan(err, BatchError::Exec) {
            BatchError::Scan(got) => {
                assert_eq!(got, scan);
                assert!(matches!(
                    got,
                    ScanError::Bridge {
                        class: ErrorClass::Transient,
                        ..
                    }
                ));
            }
            other => panic!("expected Scan, got {other:?}"),
        }
    }
}
