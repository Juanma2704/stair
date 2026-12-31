// SPDX-License-Identifier: Apache-2.0
//! `$run.*` environment, schedule grid, compile front, session, and execute.
//!
//! Binding: `impl/phases/phase-3/PHASE3_P3.1_BATCH.md` D1/D2, ENGINE D3/D4, FUNCTIONS D5/D9, TASK D6/D7.

#![warn(missing_docs)]

mod check;
mod compile;
mod dag;
mod duration;
mod engine;
mod env;
mod fit;
mod functions;
#[cfg(feature = "iceberg")]
mod lake;
#[cfg(feature = "iceberg")]
mod lake_filter;
#[cfg(feature = "iceberg")]
mod lake_footer;
mod limit;
mod order;
mod run;
mod scan;
mod schedule;
mod serve;
mod session;

pub use check::{
    CheckError, CheckKind, CheckedTable, CheckedView, CheckedWorkflow, InputColumn, InputSchema,
    check_queries, check_shapes, check_view_queries, check_view_shapes, input_schema,
};
pub use compile::{
    CompileError, CteAlias, DataflowCycle, QueryPlan, RelationOccurrence, ScopeId, ScopedRelations,
    WorkflowNode, compile, order_by_dataflow, scoped_relations, workflow_dag,
};
pub use dag::{Cycle, Dag};
pub use duration::{DurationError, parse_duration_ms};
pub use engine::{TableResult, run_table, run_view};
pub use env::{EnvError, SqlLiteral, run_env, sql_quote, substitute, timestamp_literal};
pub use fit::{BatchType, DeclaredColumn, Lossy, TimestampRange, fits, to_micros};
pub use functions::pivot::PivotSpec;
#[cfg(feature = "iceberg")]
pub use lake::lake_table_provider;
pub use order::{Reads, ViewCycle, order_pipelines, order_views};
pub use run::{RunContext, RunError, TimestampUs};
pub use scan::{
    CompareOp, ErrorClass, ExtractRequest, Predicate, ScalarLit, ScanError, StagingProvider,
    StagingScan, StagingSchema,
};
pub use schedule::{Cadence, MIN_EVERY_MS, ScheduleError};
pub use serve::{
    AdHocEngine, AdHocSession, DEFAULT_STATEMENT_TIMEOUT, LakeReadStage, MemQueryEngine,
    OrgCatalog, OrgSchemas, QueryEngine, QueryError, QueryErrorKind, QueryStream,
    init_read_metrics, lake_read_stage,
};
pub use session::{BatchError, BatchRuntime, BatchSession};
