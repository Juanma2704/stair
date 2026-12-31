// SPDX-License-Identifier: Apache-2.0
//! LV9: `count(*)` with no filter comes from the manifests' record counts and reads no data
//! file; with a filter, or over a file with deletes, the count is read from the data and matches
//! a full scan.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::Int64Array;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::scan::FileScanTaskDeleteFile;

use super::*;
use crate::lake_footer::tests::RangeFactory;

struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(tag: &str) -> Scratch {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "lake_count_{tag}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("dir");
    Scratch(dir)
}

/// The bucketed table registered as `t`, and the ranged reads of its data files.
async fn counted() -> (
    Scratch,
    SessionContext,
    Arc<crate::lake_footer::tests::Ranges>,
) {
    let dir = scratch("table");
    let factory = RangeFactory::default();
    let ranges = Arc::clone(&factory.ranges);
    let table = crate::lake_filter::tests::bucketed_table_with(&dir.0, Arc::new(factory)).await;
    let snapshot_id = table.metadata().current_snapshot_id();
    let provider =
        LakeProvider::try_new(table, snapshot_id, &[(1, "id".to_owned())]).expect("try_new");
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    ctx.register_table("t", Arc::new(provider))
        .expect("register");
    (dir, ctx, ranges)
}

async fn count(ctx: &SessionContext, sql: &str) -> i64 {
    let batches = ctx
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("a count");
    column.value(0)
}

fn data_reads(ranges: &crate::lake_footer::tests::Ranges) -> usize {
    ranges
        .0
        .lock()
        .expect("ranges")
        .iter()
        .filter(|(path, _, _)| path.ends_with(".parquet"))
        .count()
}

#[tokio::test]
async fn metadata_count_with_no_filter_reads_no_data_file() {
    let (_dir, ctx, ranges) = counted().await;
    let before = data_reads(&ranges);

    let n = count(&ctx, "SELECT count(*) FROM t").await;

    assert_eq!(n, 200);
    assert_eq!(data_reads(&ranges), before, "a data file was read");
}

#[tokio::test]
async fn metadata_count_with_a_filter_reads_the_data_and_matches_a_full_scan() {
    let (_dir, ctx, ranges) = counted().await;
    let before = data_reads(&ranges);

    let filtered = count(&ctx, "SELECT count(*) FROM t WHERE id < 50").await;
    let scanned = count(
        &ctx,
        "SELECT count(*) FROM (SELECT id FROM t ORDER BY id) WHERE id < 50",
    )
    .await;

    assert_eq!(filtered, 50);
    assert_eq!(filtered, scanned);
    assert!(
        data_reads(&ranges) > before,
        "the filtered count read no data"
    );
}

#[tokio::test]
async fn metadata_count_a_file_with_deletes_or_a_predicate_has_no_exact_count() {
    let dir = scratch("deletes");
    let table = crate::lake_filter::tests::bucketed_table(&dir.0).await;
    let snapshot_id = table.metadata().current_snapshot_id().expect("snapshot");
    let mut tasks = plan_tasks(&table, snapshot_id, vec!["c1".to_owned()], None)
        .await
        .expect("plan");
    let all: Vec<&FileScanTask> = tasks.iter().collect();
    assert_eq!(exact_rows(&all, None), Some(200));
    let predicate = iceberg::expr::Reference::new("c1").less_than(iceberg::spec::Datum::long(5));
    assert_eq!(exact_rows(&all, Some(&predicate)), None);

    tasks[0].deletes.push(
        FileScanTaskDeleteFile::builder()
            .with_file_path("memory://pos.parquet".to_owned())
            .with_file_size_in_bytes(1)
            .with_file_type(DataContentType::PositionDeletes)
            .with_partition_spec_id(0)
            .build(),
    );
    let with_deletes: Vec<&FileScanTask> = tasks.iter().collect();
    assert_eq!(exact_rows(&with_deletes, None), None);

    let exec = LakeExec::new(
        table.file_io().clone(),
        table.runtime().clone(),
        "t".to_owned(),
        vec![tasks],
        vec!["c1".to_owned()],
        Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, true),
        ])),
        vec![true],
        8192,
        None,
    );
    let statistics = exec.partition_statistics(None).expect("statistics");
    assert!(
        !statistics.num_rows.is_exact().unwrap_or(false),
        "a count with deletes came from metadata: {:?}",
        statistics.num_rows
    );
}
