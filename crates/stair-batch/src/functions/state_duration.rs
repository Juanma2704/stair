// SPDX-License-Identifier: Apache-2.0
//! Front rewrite of `STATE_DURATION(ts, entity_col)` and the per-session `WindowUDF`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array};
use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::cast::as_timestamp_microsecond_array;
use datafusion::common::{exec_err, plan_err};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    PartitionEvaluator, Signature, Volatility, WindowUDF, WindowUDFImpl,
};

use crate::compile::CompileError;
use crate::run::TimestampUs;

use super::{consume_as_alias, find_calls};

/// `STATE_DURATION(ts, entity_col)` -> `state_duration(ts) OVER (...) AS duration`.
///
/// An org-supplied `AS` alias wins. A call that is not exactly two arguments is
/// a compile error naming `table`.
pub fn rewrite_state_duration(sql: &str, table: &str) -> Result<String, CompileError> {
    let calls = find_calls(sql, "STATE_DURATION");
    if calls.is_empty() {
        return Ok(sql.to_owned());
    }
    let mut out = String::with_capacity(sql.len());
    let mut last = 0;
    for call in calls {
        let (end, alias) = consume_as_alias(sql, call.end);
        out.push_str(&sql[last..call.start]);
        let parts = split_args(call.args);
        match parts.as_slice() {
            [ts, entity] => {
                let alias = alias.unwrap_or("duration");
                out.push_str(&format!(
                    "state_duration({ts}) OVER (PARTITION BY {entity} ORDER BY {ts}) AS {alias}"
                ));
            }
            _ => {
                return Err(CompileError::StateDurationArity {
                    table: table.to_owned(),
                });
            }
        }
        last = end;
    }
    out.push_str(&sql[last..]);
    Ok(out)
}

fn split_args(args: &str) -> Vec<&str> {
    args.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect()
}

/// `WindowUDFImpl` registered per session because the end is per run (D4).
///
/// One output row per input row -- Python adds boundary rows (divergence 4). A row lasts from
/// its own time to the next one of its entity; the last one ends at the run's time (P12.46
/// B-11).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct StateDuration {
    stop: TimestampUs,
    /// `Signature::user_defined`, not `exact` on microseconds: the fallback `TIMESTAMP`
    /// literal can plan as nanoseconds, so the argument is coerced.
    signature: Signature,
}

impl StateDuration {
    /// Close `stop` into the UDF. Legal because the session is per batch.
    #[must_use]
    pub(crate) fn new(stop: TimestampUs) -> Self {
        Self {
            stop,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    /// Wrap for [`datafusion::prelude::SessionContext::register_udwf`].
    #[must_use]
    pub(crate) fn udwf(stop: TimestampUs) -> WindowUDF {
        WindowUDF::from(Self::new(stop))
    }
}

impl WindowUDFImpl for StateDuration {
    fn name(&self) -> &str {
        "state_duration"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        match arg_types {
            [DataType::Timestamp(_, _)] => {
                Ok(vec![DataType::Timestamp(TimeUnit::Microsecond, None)])
            }
            [_] => plan_err!("state_duration requires a timestamp"),
            _ => plan_err!("state_duration requires one timestamp argument"),
        }
    }

    fn partition_evaluator(
        &self,
        _partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> datafusion::common::Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(StateDurationEval { stop: self.stop }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> datafusion::common::Result<FieldRef> {
        Ok(Field::new(field_args.name(), DataType::Float64, true).into())
    }
}

#[derive(Debug)]
struct StateDurationEval {
    stop: TimestampUs,
}

impl PartitionEvaluator for StateDurationEval {
    fn uses_window_frame(&self) -> bool {
        // The evaluator needs the whole partition. The front's ORDER BY ts would
        // otherwise default to RANGE UNBOUNDED PRECEDING AND CURRENT ROW, which
        // cannot see the next row.
        false
    }

    fn evaluate_all(
        &mut self,
        values: &[ArrayRef],
        num_rows: usize,
    ) -> datafusion::common::Result<ArrayRef> {
        if num_rows == 0 {
            return Ok(Arc::new(Float64Array::from(Vec::<f64>::new())));
        }
        let Some(ts_col) = values.first() else {
            return exec_err!("state_duration expected a timestamp argument");
        };
        let ts = as_timestamp_microsecond_array(ts_col)?;
        if ts.len() != num_rows {
            return exec_err!("state_duration partition length mismatch");
        }
        // Rows arrive in ORDER BY ts; the output is positionally aligned. Do not
        // re-sort: WindowAggExec already placed a SortExec under the window.
        let stop = self.stop.micros();
        let mut durations = Vec::with_capacity(num_rows);
        for i in 0..num_rows {
            if ts.is_null(i) {
                return exec_err!("state_duration timestamp is null");
            }
            let this = ts.value(i);
            let next = if i + 1 < num_rows {
                if ts.is_null(i + 1) {
                    return exec_err!("state_duration timestamp is null");
                }
                ts.value(i + 1)
            } else {
                stop
            };
            // The output stays in milliseconds; the instants are microseconds.
            durations.push((next - this) as f64 / 1_000.0);
        }
        Ok(Arc::new(Float64Array::from(durations)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::sync::Arc;

    use arrow::array::{Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use serde::Deserialize;

    use crate::compile::compile;
    use crate::run::RunContext;
    use crate::scan::{ExtractRequest, ScanError, StagingScan};
    use crate::session::{BatchRuntime, BatchSession};

    #[derive(Deserialize)]
    struct Fixture {
        window_start: i64,
        window_stop: i64,
        rows: Vec<FixtureRow>,
        python_row_count: usize,
        aggregated: Vec<FixtureAgg>,
    }

    #[derive(Deserialize)]
    struct FixtureRow {
        ts: i64,
        machine_id: String,
        execution: String,
    }

    #[derive(Deserialize)]
    struct FixtureAgg {
        machine_id: String,
        execution: String,
        duration: f64,
    }

    fn fixture() -> Fixture {
        serde_json::from_str(include_str!("../../fixtures/state_duration.json"))
            .expect("fixture json")
    }

    /// Fixtures hold milliseconds; the engine holds microseconds.
    fn ts(millis: i64) -> TimestampUs {
        TimestampUs::new(millis * 1_000).expect("fixture ts")
    }

    fn ctx_for(fx: &Fixture) -> RunContext {
        let time = ts(fx.window_stop);
        RunContext {
            run_id: uuid::Uuid::nil(),
            time,
            previous_time: ts(fx.window_start),
        }
    }

    #[test]
    fn ct_state_duration_accepts_zoned_and_naive_timestamps() {
        let f = StateDuration::new(ts(1));
        let want = vec![DataType::Timestamp(TimeUnit::Microsecond, None)];
        for dt in [
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Microsecond, None),
        ] {
            assert_eq!(f.coerce_types(&[dt]).expect("coerces"), want);
        }
        assert!(f.coerce_types(&[DataType::Int64]).is_err());
    }

    fn execution_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("machine_id", DataType::Utf8, true),
            Field::new("execution", DataType::Utf8, true),
        ]))
    }

    fn batch_from_rows(rows: &[FixtureRow]) -> RecordBatch {
        let schema = execution_schema();
        let ts_col = TimestampMicrosecondArray::from(
            rows.iter().map(|row| row.ts * 1_000).collect::<Vec<_>>(),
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
        RecordBatch::try_new(
            schema,
            vec![Arc::new(ts_col), Arc::new(machines), Arc::new(executions)],
        )
        .expect("batch")
    }

    #[derive(Debug)]
    struct MemScan {
        schema: SchemaRef,
        batch: RecordBatch,
    }

    impl StagingScan for MemScan {
        fn schema(
            &self,
            _table: &str,
        ) -> impl Future<Output = Result<SchemaRef, ScanError>> + Send {
            let schema = Arc::clone(&self.schema);
            async move { Ok(schema) }
        }

        fn fetch(
            &self,
            req: &ExtractRequest,
        ) -> impl Future<Output = Result<Vec<RecordBatch>, ScanError>> + Send {
            let projected = RecordBatch::try_new(
                Arc::clone(&req.schema),
                req.schema
                    .fields()
                    .iter()
                    .map(|field| {
                        self.batch
                            .column_by_name(field.name())
                            .cloned()
                            .unwrap_or_else(|| {
                                arrow::array::new_null_array(
                                    field.data_type(),
                                    self.batch.num_rows(),
                                )
                            })
                    })
                    .collect(),
            )
            .expect("project");
            async move { Ok(vec![projected]) }
        }
    }

    async fn session_with(rows: RecordBatch, ctx: &RunContext) -> BatchSession {
        let rt = BatchRuntime::new(64 * 1024 * 1024);
        let session = BatchSession::build(&rt, ctx).expect("build");
        let schema = rows.schema();
        session
            .register_hot(
                "execution",
                Arc::new(MemScan {
                    schema,
                    batch: rows,
                }),
            )
            .await
            .expect("register");
        session
    }

    fn duration_sql() -> &'static str {
        "SELECT ts, machine_id, execution, STATE_DURATION(ts, machine_id)\nFROM execution\nWHERE ts >= $run.previous_time AND ts < $run.time"
    }

    fn row_count(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    fn duration_by_state(batches: &[RecordBatch]) -> BTreeMap<(String, String), f64> {
        let mut out = BTreeMap::new();
        for batch in batches {
            let machines = batch
                .column_by_name("machine_id")
                .expect("machine_id")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8");
            let states = batch
                .column_by_name("execution")
                .expect("execution")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8");
            let durations = batch
                .column_by_name("duration")
                .expect("duration")
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("f64");
            for i in 0..batch.num_rows() {
                let key = (machines.value(i).to_owned(), states.value(i).to_owned());
                *out.entry(key).or_insert(0.0) += durations.value(i);
            }
        }
        out
    }

    #[tokio::test]
    async fn duration_aggregated_per_entity_state_matches_python_and_row_count_is_n() {
        let fx = fixture();
        let ctx = ctx_for(&fx);
        let input = batch_from_rows(&fx.rows);
        let in_rows = input.num_rows();
        assert_ne!(
            fx.python_row_count, in_rows,
            "fixture must record Python's row-adding so n-in/n-out cannot drift back"
        );
        let session = session_with(input, &ctx).await;
        let plan = compile("execution_duration", duration_sql(), &ctx).expect("compile");
        let batches = session.run(&plan.sql).await.expect("run");
        assert_eq!(row_count(&batches), in_rows);
        let got = duration_by_state(&batches);
        let mut expected: BTreeMap<(String, String), f64> = fx
            .aggregated
            .iter()
            .map(|row| {
                (
                    (row.machine_id.clone(), row.execution.clone()),
                    row.duration,
                )
            })
            .collect();
        // Python counts an entity's first row from the window start; B-11 counts it from the
        // row's own time.
        let mut firsts: BTreeMap<&str, &FixtureRow> = BTreeMap::new();
        for row in &fx.rows {
            let first = firsts.entry(&row.machine_id).or_insert(row);
            if row.ts < first.ts {
                *first = row;
            }
        }
        for row in firsts.into_values() {
            *expected
                .get_mut(&(row.machine_id.clone(), row.execution.clone()))
                .expect("first row is aggregated") -= (row.ts - fx.window_start) as f64;
        }
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn view_state_duration_first_row_counts_from_its_own_time_and_last_ends_at_run_time() {
        let fx = fixture();
        let ctx = ctx_for(&fx);
        let rows = [
            FixtureRow {
                ts: fx.window_start + 10 * 60_000,
                machine_id: "m1".into(),
                execution: "ACTIVE".into(),
            },
            FixtureRow {
                ts: fx.window_start + 40 * 60_000,
                machine_id: "m1".into(),
                execution: "IDLE".into(),
            },
            FixtureRow {
                ts: fx.window_start + 20 * 60_000,
                machine_id: "m2".into(),
                execution: "RUN".into(),
            },
        ];
        let session = session_with(batch_from_rows(&rows), &ctx).await;
        let plan = compile("execution_duration", duration_sql(), &ctx).expect("compile");
        let batches = session.run(&plan.sql).await.expect("run");
        assert_eq!(row_count(&batches), 3);
        let got = duration_by_state(&batches);
        let stop = fx.window_stop;
        let m1_first = fx.window_start + 10 * 60_000;
        let m1_second = fx.window_start + 40 * 60_000;
        let m2_only = fx.window_start + 20 * 60_000;
        assert_eq!(
            got[&("m1".into(), "ACTIVE".into())],
            (m1_second - m1_first) as f64
        );
        assert_eq!(
            got[&("m1".into(), "IDLE".into())],
            (stop - m1_second) as f64
        );
        assert_eq!(got[&("m2".into(), "RUN".into())], (stop - m2_only) as f64);
    }
}
