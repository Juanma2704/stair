// SPDX-License-Identifier: Apache-2.0
//! One table's or one view's execute: the statement, SQL or pivot (D5, P12.46 SA7).

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::memory::MemoryStream;

use crate::compile::QueryPlan;
use crate::functions::pivot::run_pivot;
use crate::scan::StagingScan;
use crate::session::{BatchError, BatchSession};

/// One table's execution: batches plus the result schema (present for zero rows).
pub struct TableResult {
    /// Result batches, in collect order.
    pub batches: Vec<RecordBatch>,
    /// Result schema. Input to the D8 empty-CREATE.
    pub schema: SchemaRef,
}

impl fmt::Debug for TableResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableResult")
            .field("columns", &self.schema.fields().len())
            .field(
                "rows",
                &self
                    .batches
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
            )
            .finish()
    }
}

/// Build providers once for the statement's staging refs and run the plan
/// (direct, or pivot's distinct-then-render).
///
/// # Errors
///
/// Staging probe/fetch failures, planning failures, the pivot column cap, an
/// unknown pivot aggregate, or a discovered value that cannot be a column name.
pub async fn run_table<S: StagingScan + 'static>(
    session: &BatchSession,
    plan: &QueryPlan,
    scan: &Arc<S>,
    skip_hot: &HashSet<String>,
) -> Result<TableResult, BatchError> {
    // Face 3: re-probe after the previous table's write. Pivot DISTINCT and
    // rendered SQL share this registration; nothing commits between them.
    for table in &plan.relations {
        if skip_hot.contains(table) {
            continue;
        }
        session.register_hot(table, Arc::clone(scan)).await?;
    }
    if let Some(spec) = &plan.pivot {
        let (batches, schema) = run_pivot(session, &plan.table, &plan.sql, spec).await?;
        return Ok(TableResult { batches, schema });
    }
    execute_sql(session, plan, &plan.sql).await
}

/// The result of one view's query over the relations the caller registered in `session`, as a
/// stream. A `PIVOT` is collected first: its columns are the values found.
///
/// # Errors
///
/// Planning failures and the pivot refusals of [`run_table`]. An execution failure of a plain
/// query is an item of the stream.
pub async fn run_view(
    session: &BatchSession,
    plan: &QueryPlan,
) -> Result<SendableRecordBatchStream, BatchError> {
    let Some(spec) = &plan.pivot else {
        return session.stream(&plan.sql).await;
    };
    let (batches, schema) = run_pivot(session, &plan.table, &plan.sql, spec).await?;
    let rows = MemoryStream::try_new(batches, schema, None).map_err(BatchError::Exec)?;
    Ok(Box::pin(rows))
}

async fn execute_sql(
    session: &BatchSession,
    plan: &QueryPlan,
    sql: &str,
) -> Result<TableResult, BatchError> {
    let batches = session.run(sql).await?;
    let schema = batches.first().map(RecordBatch::schema).ok_or_else(|| {
        BatchError::Exec(DataFusionError::Internal(format!(
            "{}: result schema missing",
            plan.table
        )))
    })?;
    Ok(TableResult { batches, schema })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::TimestampMicrosecondArray;
    use arrow::array::{Array, Float64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::catalog::{MemTable, SchemaProvider};
    use datafusion::common::ScalarValue;
    use futures::TryStreamExt;
    use serde::Deserialize;

    use crate::compile::compile;
    use crate::functions::pivot::{MAX_PIVOT_COLUMNS, utf8_scalar};
    use crate::run::RunContext;
    use crate::scan::{ExtractRequest, ScanError};
    use crate::session::BatchRuntime;

    #[derive(Deserialize)]
    struct PivotFixture {
        rows: Vec<PivotRow>,
        expected_columns: Vec<String>,
        expected: Vec<BTreeMap<String, serde_json::Value>>,
    }

    #[derive(Deserialize)]
    struct PivotRow {
        batch_id: String,
        machine_id: String,
        execution: String,
        duration: f64,
    }

    fn fixture() -> PivotFixture {
        serde_json::from_str(include_str!("../fixtures/pivot.json")).expect("fixture json")
    }

    /// 2026-08-16 10:00 to 11:00 UTC.
    fn d5_ctx() -> RunContext {
        crate::run::test_ctx(1_786_874_400_000_000, 1_786_878_000_000_000)
    }

    fn duration_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("batch_id", DataType::Utf8, true),
            Field::new("machine_id", DataType::Utf8, true),
            Field::new("execution", DataType::Utf8, true),
            Field::new("duration", DataType::Float64, true),
        ]))
    }

    fn duration_batch(rows: &[PivotRow]) -> RecordBatch {
        let schema = duration_schema();
        let batch_ids = StringArray::from(
            rows.iter()
                .map(|row| row.batch_id.as_str())
                .collect::<Vec<_>>(),
        );
        let machines = StringArray::from(
            rows.iter()
                .map(|row| row.machine_id.as_str())
                .collect::<Vec<_>>(),
        );
        let executions = StringArray::from(
            rows.iter()
                .map(|row| row.execution.as_str())
                .collect::<Vec<_>>(),
        );
        let durations = Float64Array::from(rows.iter().map(|row| row.duration).collect::<Vec<_>>());
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(batch_ids),
                Arc::new(machines),
                Arc::new(executions),
                Arc::new(durations),
            ],
        )
        .expect("batch")
    }

    fn int_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]))
    }

    fn ts_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("x", DataType::Utf8, true),
        ]))
    }

    #[derive(Debug)]
    struct MemScan {
        tables: HashMap<String, RecordBatch>,
        probes: AtomicUsize,
        fetches: AtomicUsize,
        fail_at: Option<usize>,
        fail: Option<ScanError>,
    }

    impl MemScan {
        fn new(table: &str, batch: RecordBatch) -> Self {
            let mut tables = HashMap::new();
            tables.insert(table.to_owned(), batch);
            Self {
                tables,
                probes: AtomicUsize::new(0),
                fetches: AtomicUsize::new(0),
                fail_at: None,
                fail: None,
            }
        }

        fn fail_at(mut self, n: usize, err: ScanError) -> Self {
            self.fail_at = Some(n);
            self.fail = Some(err);
            self
        }

        fn probe_count(&self) -> usize {
            self.probes.load(Ordering::SeqCst)
        }

        fn fetch_count(&self) -> usize {
            self.fetches.load(Ordering::SeqCst)
        }
    }

    impl StagingScan for MemScan {
        fn schema(&self, table: &str) -> impl Future<Output = Result<SchemaRef, ScanError>> + Send {
            self.probes.fetch_add(1, Ordering::SeqCst);
            let schema = self.tables.get(table).map(RecordBatch::schema);
            let table = table.to_owned();
            async move { schema.ok_or(ScanError::SchemaMismatch { table }) }
        }

        fn fetch(
            &self,
            req: &ExtractRequest,
        ) -> impl Future<Output = Result<Vec<RecordBatch>, ScanError>> + Send {
            let n = self.fetches.fetch_add(1, Ordering::SeqCst);
            let fail = if self.fail_at == Some(n) {
                self.fail.clone()
            } else {
                None
            };
            let source = self.tables.get(&req.table).cloned();
            let expected = Arc::clone(&req.schema);
            let table = req.table.clone();
            async move {
                if let Some(err) = fail {
                    return Err(err);
                }
                let batch = source.ok_or(ScanError::SchemaMismatch { table })?;
                let arrays = expected
                    .fields()
                    .iter()
                    .map(|field| {
                        batch
                            .column_by_name(field.name())
                            .cloned()
                            .unwrap_or_else(|| {
                                arrow::array::new_null_array(field.data_type(), batch.num_rows())
                            })
                    })
                    .collect();
                let projected = RecordBatch::try_new(expected, arrays).expect("project");
                Ok(vec![projected])
            }
        }
    }

    async fn run_plan(
        table: &str,
        sql: &str,
        ctx: &RunContext,
        scan: Arc<MemScan>,
    ) -> Result<TableResult, BatchError> {
        let plan = compile(table, sql, ctx).expect("compile");
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, ctx).expect("build");
        run_table(&session, &plan, &scan, &HashSet::new()).await
    }

    fn utf8_cell(batch: &RecordBatch, col: &str, row: usize) -> String {
        let array = batch.column_by_name(col).expect("col");
        let scalar = ScalarValue::try_from_array(array, row).expect("scalar");
        utf8_scalar(scalar).expect("utf8").expect("non-null")
    }

    fn f64_cell(batch: &RecordBatch, col: &str, row: usize) -> (bool, f64) {
        let array = batch
            .column_by_name(col)
            .expect("col")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        (array.is_null(row), array.value(row))
    }

    fn result_rows(result: &TableResult) -> Vec<BTreeMap<String, serde_json::Value>> {
        let mut rows = Vec::new();
        for batch in &result.batches {
            for i in 0..batch.num_rows() {
                let mut row = BTreeMap::new();
                for field in result.schema.fields() {
                    let name = field.name();
                    let array = batch.column_by_name(name).expect("col");
                    if array.is_null(i) {
                        row.insert(name.clone(), serde_json::Value::Null);
                        continue;
                    }
                    let scalar = ScalarValue::try_from_array(array, i).expect("scalar");
                    let value = match &scalar {
                        ScalarValue::Float64(Some(n)) => serde_json::json!(n),
                        ScalarValue::Float32(Some(n)) => serde_json::json!(*n as f64),
                        ScalarValue::Int64(Some(n)) => serde_json::json!(*n as f64),
                        ScalarValue::Int32(Some(n)) => serde_json::json!(*n as f64),
                        ScalarValue::UInt64(Some(n)) => serde_json::json!(*n as f64),
                        ScalarValue::UInt32(Some(n)) => serde_json::json!(*n as f64),
                        _ => match utf8_scalar(scalar) {
                            Ok(Some(text)) => serde_json::Value::String(text),
                            Ok(None) => serde_json::Value::Null,
                            Err(()) => panic!("unsupported pivot cell {name}"),
                        },
                    };
                    row.insert(name.clone(), value);
                }
                rows.push(row);
            }
        }
        rows.sort_by(|a, b| match (a.get("batch_id"), b.get("batch_id")) {
            (Some(left), Some(right)) => left.to_string().cmp(&right.to_string()),
            _ => std::cmp::Ordering::Equal,
        });
        rows
    }

    #[tokio::test]
    async fn pivot_matches_polars_including_fill_null_and_dynamic_values() {
        let fx = fixture();
        let scan = Arc::new(MemScan::new("execution_duration", duration_batch(&fx.rows)));
        let sql = "PIVOT (\n    SELECT batch_id, machine_id, execution, duration\n    FROM execution_duration\n)\nON execution\nUSING SUM(duration)\nGROUP BY batch_id, machine_id\n";
        let result = run_plan("pivot_execution", sql, &d5_ctx(), scan)
            .await
            .expect("run");
        let got_cols: HashSet<_> = result
            .schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        let expected_cols: HashSet<_> = fx.expected_columns.iter().map(String::as_str).collect();
        assert_eq!(got_cols, expected_cols);

        let idle = result
            .batches
            .iter()
            .flat_map(|batch| (0..batch.num_rows()).map(move |i| (batch, i)))
            .find(|(batch, i)| utf8_cell(batch, "batch_id", *i) == "b2")
            .expect("b2");
        let (idle_null, idle_value) = f64_cell(idle.0, "idle", idle.1);
        assert!(!idle_null, "COALESCE 0 is fill_null(0), not CASE-NULL");
        assert_eq!(idle_value, 0.0);

        let got = result_rows(&result);
        assert_eq!(got, fx.expected);
        let debug = format!("{result:?}");
        assert!(!debug.contains("CUSTOM_STATE"));
        assert!(!debug.contains("1500000"));
    }

    #[tokio::test]
    async fn pivot_cap_is_a_loud_execute_error_naming_the_table() {
        let rows: Vec<PivotRow> = (0..=MAX_PIVOT_COLUMNS)
            .map(|i| PivotRow {
                batch_id: "b1".into(),
                machine_id: "machine-1".into(),
                execution: format!("s{i:04}"),
                duration: 1.0,
            })
            .collect();
        let scan = Arc::new(MemScan::new("execution_duration", duration_batch(&rows)));
        let sql = "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution_duration) ON execution USING SUM(duration) GROUP BY batch_id, machine_id";
        let err = run_plan("pivot_execution", sql, &d5_ctx(), scan)
            .await
            .expect_err("cap");
        assert!(matches!(err, BatchError::Plan(_)));
        let text = err.to_string();
        assert!(text.contains("pivot_execution"));
        assert!(text.contains("1000"));
        assert!(!text.contains("s0000"));
        assert!(!text.contains("SELECT"));
    }

    #[tokio::test]
    async fn unknown_pivot_aggregate_is_a_loud_plan_error_naming_the_table() {
        let fx = fixture();
        let scan = Arc::new(MemScan::new("execution_duration", duration_batch(&fx.rows)));
        let sql = "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution_duration) ON execution USING BOGUS(duration) GROUP BY batch_id, machine_id";
        let err = run_plan("pivot_execution", sql, &d5_ctx(), scan)
            .await
            .expect_err("unknown agg");
        assert!(matches!(err, BatchError::Plan(_)));
        assert!(err.to_string().contains("pivot_execution"));
        assert!(!err.to_string().contains("SELECT"));
    }

    #[tokio::test]
    async fn empty_pivot_schema_is_group_by_columns_only() {
        let scan = Arc::new(MemScan::new(
            "execution_duration",
            RecordBatch::new_empty(duration_schema()),
        ));
        let sql = "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution_duration) ON execution USING SUM(duration) GROUP BY batch_id, machine_id";
        let result = run_plan("pivot_execution", sql, &d5_ctx(), scan)
            .await
            .expect("run");
        let names: Vec<_> = result
            .schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(names, ["batch_id", "machine_id"]);
        assert_eq!(
            result
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            0
        );
    }

    #[tokio::test]
    async fn run_table_end_to_end_against_fake_scan() {
        let schema = int_schema();
        let array = arrow::array::Int32Array::from(vec![1, 2, 3]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(array)]).expect("batch");
        let scan = Arc::new(MemScan::new("nums", batch));
        let result = run_plan("nums", "SELECT n FROM nums", &d5_ctx(), scan)
            .await
            .expect("run");
        assert_eq!(result.schema.field(0).name(), "n");
        assert_eq!(
            result
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            3
        );
    }

    #[tokio::test]
    async fn empty_result_still_has_schema() {
        let scan = Arc::new(MemScan::new("nums", RecordBatch::new_empty(int_schema())));
        let result = run_plan("nums", "SELECT n FROM nums", &d5_ctx(), scan)
            .await
            .expect("run");
        assert_eq!(result.schema.fields().len(), 1);
        assert_eq!(result.schema.field(0).name(), "n");
        assert_eq!(
            result
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            0
        );
    }

    #[tokio::test]
    async fn view_run_streams_a_query_and_a_pivot() {
        let fx = fixture();
        let ctx = d5_ctx();
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, &ctx).expect("build");
        let rows = duration_batch(&fx.rows);
        let in_rows = rows.num_rows();
        let table = MemTable::try_new(rows.schema(), vec![vec![rows]]).expect("memtable");
        session
            .org
            .register_table("execution_duration".into(), Arc::new(table))
            .expect("register");

        let plain = compile("v", "SELECT machine_id FROM execution_duration", &ctx).expect("plan");
        let stream = run_view(&session, &plain).await.expect("run");
        let batches: Vec<_> = stream.try_collect().await.expect("rows");
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            in_rows
        );

        let sql = "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution_duration) ON execution USING SUM(duration) GROUP BY batch_id, machine_id";
        let pivot = compile("v", sql, &ctx).expect("plan");
        let stream = run_view(&session, &pivot).await.expect("run");
        assert!(stream.schema().field_with_name("idle").is_ok());
    }

    #[tokio::test]
    async fn a_scan_error_propagates() {
        let scan = Arc::new(
            MemScan::new("execution", RecordBatch::new_empty(ts_schema())).fail_at(
                0,
                ScanError::Bridge {
                    class: crate::scan::ErrorClass::Transient,
                    detail: "connect".into(),
                },
            ),
        );
        let err = run_plan("execution", "SELECT ts, x FROM execution", &d5_ctx(), scan)
            .await
            .expect_err("scan");
        assert!(matches!(err, BatchError::Scan(_)));
    }

    #[tokio::test]
    async fn run_time_binds_at_microsecond_precision_and_takes_interval_arithmetic() {
        let time = 1_786_878_000_000_124_i64;
        let ctx = crate::run::test_ctx(0, time);
        let rows = vec![
            time - 1,
            time,
            time - 10 * 60_000_000,
            time - 10 * 60_000_000 - 1,
        ];
        let batch = RecordBatch::try_new(
            ts_schema(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(rows)),
                Arc::new(StringArray::from(vec!["in", "at_time", "edge", "old"])),
            ],
        )
        .expect("batch");
        let scan = Arc::new(MemScan::new("execution", batch));
        let sql = "SELECT x FROM execution WHERE ts >= $run.time - interval '10 minutes' AND ts < $run.time ORDER BY x";
        let result = run_plan("execution", sql, &ctx, scan).await.expect("run");
        let got: Vec<String> = result
            .batches
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(|i| utf8_cell(b, "x", i)))
            .collect();
        assert_eq!(got, vec!["edge", "in"]);
    }

    #[tokio::test]
    async fn pivot_extracts_twice() {
        let fx = fixture();
        let scan = Arc::new(MemScan::new("execution_duration", duration_batch(&fx.rows)));
        let sql = "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution_duration) ON execution USING SUM(duration) GROUP BY batch_id, machine_id";
        run_plan("pivot_execution", sql, &d5_ctx(), Arc::clone(&scan))
            .await
            .expect("run");
        assert_eq!(scan.probe_count(), 1);
        assert_eq!(scan.fetch_count(), 2);
    }

    #[tokio::test]
    async fn live_yaml_shaped_pivot_with_batch_binds() {
        let fx = fixture();
        let ctx = d5_ctx();
        let batch_id = ctx.run_id.to_string();
        let rows: Vec<PivotRow> = fx
            .rows
            .into_iter()
            .filter(|row| row.batch_id == "b1")
            .map(|row| PivotRow {
                batch_id: batch_id.clone(),
                ..row
            })
            .collect();
        let scan = Arc::new(MemScan::new("execution_duration", duration_batch(&rows)));
        let sql = "PIVOT (\n    SELECT batch_id, machine_id, execution, duration\n    FROM execution_duration\n    WHERE machine_id = 'machine-1'\n    AND batch_id = $run.id\n)\nON execution\nUSING SUM(duration)\nGROUP BY batch_id, machine_id\n";
        let result = run_plan("pivot_execution", sql, &ctx, scan)
            .await
            .expect("run");
        assert!(result.schema.field_with_name("active").is_ok());
        assert!(result.schema.field_with_name("CUSTOM_STATE").is_err());
        assert_eq!(
            result
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
    }
}
