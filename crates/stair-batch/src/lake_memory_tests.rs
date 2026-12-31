// SPDX-License-Identifier: Apache-2.0
//! The pool bounds what a query over a Lake table holds, not what it scans.

use std::sync::Arc;

use arrow::util::pretty::pretty_format_batches;
use datafusion::error::DataFusionError;
use futures::TryStreamExt;
use iceberg::io::LocalFsStorageFactory;

use crate::session::{BatchError, BatchRuntime, BatchSession};

/// 400,000 ids of 8 bytes: about three times [`POOL_BYTES`].
const ROWS: i64 = 400_000;
const POOL_BYTES: usize = 1024 * 1024;

struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A session on a small pool, with `t` holding more bytes than the pool.
async fn session(tag: &str) -> (Scratch, BatchSession) {
    let dir = std::env::temp_dir().join(format!("lake_memory_{tag}_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let scratch = Scratch(dir);
    let table = crate::lake_filter::tests::bucketed_table_of(
        &scratch.0,
        Arc::new(LocalFsStorageFactory),
        ROWS,
    )
    .await;
    let snapshot_id = table.metadata().current_snapshot_id();
    let runtime = BatchRuntime::new(POOL_BYTES);
    let run = crate::run::test_ctx(0, 60_000_000);
    let session = BatchSession::build(&runtime, &run).expect("session");
    session
        .register_lake("t", table, snapshot_id, &[(1, "id".to_owned())])
        .expect("register");
    (scratch, session)
}

/// The rows `sql` streams, keeping no batch.
async fn streamed(session: &BatchSession, sql: &str) -> Result<usize, DataFusionError> {
    let mut stream = session.stream(sql).await.expect("plan");
    let mut rows = 0;
    while let Some(batch) = stream.try_next().await? {
        rows += batch.num_rows();
    }
    Ok(rows)
}

fn assert_out_of_memory<T: std::fmt::Debug>(result: Result<T, DataFusionError>, sql: &str) {
    let error = result.expect_err(sql);
    assert!(
        matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{sql}: {error}"
    );
}

#[tokio::test]
async fn lake_memory_a_streamed_scan_larger_than_the_pool_succeeds() {
    let (_scratch, session) = session("stream").await;

    let rows = streamed(&session, "SELECT id FROM t").await.expect("rows");

    assert_eq!(rows, ROWS as usize);
}

#[tokio::test]
async fn lake_memory_an_operator_that_buffers_more_than_the_pool_is_out_of_memory() {
    let (_scratch, session) = session("buffer").await;

    for sql in [
        "SELECT id FROM t ORDER BY id DESC",
        "SELECT id, count(*) FROM t GROUP BY id",
        // The window operators hold rows and reserve nothing themselves.
        "SELECT count(id) OVER () FROM t",
        "SELECT sum(id) OVER (ROWS BETWEEN CURRENT ROW AND 1000000 FOLLOWING) FROM t",
    ] {
        assert_out_of_memory(streamed(&session, sql).await, sql);
    }
}

/// DataFusion's top-k aggregate keeps one heap entry per group up to the limit and reserves
/// nothing for them.
#[tokio::test]
async fn lake_memory_no_limit_reaches_the_aggregate() {
    let (_scratch, session) = session("topk").await;
    let sql = "EXPLAIN SELECT id, max(id) AS m FROM t GROUP BY id ORDER BY m DESC LIMIT 10";

    let plan = session.run(sql).await.expect("explain");

    let text = pretty_format_batches(&plan).expect("format").to_string();
    assert!(text.contains("AggregateExec"), "{text}");
    assert!(!text.contains("lim=["), "{text}");
}

#[tokio::test]
async fn lake_memory_a_collected_result_larger_than_the_pool_is_out_of_memory() {
    let (_scratch, session) = session("collect").await;
    let sql = "SELECT id FROM t";

    let result = session.run(sql).await.map_err(|error| match error {
        BatchError::Exec(df) => df,
        other => panic!("expected Exec, got {other:?}"),
    });

    assert_out_of_memory(result, sql);
}
