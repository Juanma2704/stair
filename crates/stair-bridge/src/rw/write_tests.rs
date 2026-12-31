// SPDX-License-Identifier: Apache-2.0
use std::future::Future;

use super::super::error::RwError;
use super::super::exec::{Recorder, Row, RwExecutor};
use super::super::render::Statement;
use super::{APPLY_COLUMNS_ATTEMPTS, *};
use crate::retry::RetryHint;
use crate::types::Value;
use crate::write::{
    ApplyMode, Commit, CommitError, Op, Parked, PlannedOp, Position, Progress, Reason,
    StoredPosition, TableOps, batch_upserts,
};

fn table(name: &str) -> ObjectName {
    ObjectName::new(name)
}

fn col(name: &str) -> ColumnName {
    ColumnName::new(name)
}

fn logical(name: &str, ty: LogicalType) -> LogicalColumn {
    LogicalColumn::new(col(name), ty)
}

#[tokio::test]
async fn rw_writer_refuses_hook_before_io() {
    let hook = std::sync::atomic::AtomicUsize::new(0);
    let mut writer = RwRowWriter::new(Recorder::default());
    let result = writer
        .commit(&Commit {
            tables: &[],
            parked: &[],
            progress: None,
            before_commit: Some(&hook),
        })
        .await;
    assert!(matches!(result, Err(CommitError::Permanent { .. })));
    assert_eq!(hook.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(writer.exec.statements().is_empty());
    assert_eq!(
        column_type(LogicalType::Jsonb)
            .expect_err("legacy writer has no Jsonb type")
            .retry_hint(),
        RetryHint::Permanent
    );
}

#[test]
fn logical_type_maps_to_rw_column_type_tokens() {
    assert_eq!(
        column_type(LogicalType::BigInt).expect("supported RW type"),
        ColumnType::BigInt
    );
    assert_eq!(
        column_type(LogicalType::DoublePrecision).expect("supported RW type"),
        ColumnType::DoublePrecision
    );
    assert_eq!(
        column_type(LogicalType::Boolean).expect("supported RW type"),
        ColumnType::Boolean
    );
    assert_eq!(
        column_type(LogicalType::Timestamp).expect("supported RW type"),
        ColumnType::Timestamp
    );
    assert_eq!(
        column_type(LogicalType::Timestamptz).expect("supported RW type"),
        ColumnType::Timestamptz
    );
    assert_eq!(
        column_type(LogicalType::Varchar).expect("supported RW type"),
        ColumnType::Varchar
    );
}

#[test]
fn discover_display_map_is_not_the_postgres_integer_coercion() {
    assert_eq!(logical_from_display("bigint"), Some(LogicalType::BigInt));
    assert_eq!(
        logical_from_display("double precision"),
        Some(LogicalType::DoublePrecision)
    );
    assert_eq!(logical_from_display("boolean"), Some(LogicalType::Boolean));
    assert_eq!(
        logical_from_display("timestamp without time zone"),
        Some(LogicalType::Timestamp)
    );
    assert_eq!(
        logical_from_display("timestamp with time zone"),
        Some(LogicalType::Timestamptz)
    );
    assert_eq!(
        logical_from_display("character varying"),
        Some(LogicalType::Varchar)
    );
    assert_eq!(logical_from_display("integer"), None);
    assert_eq!(logical_from_display("smallint"), None);
    assert_eq!(logical_from_display("jsonb"), None);
    assert_eq!(logical_from_display("text"), None);
}

#[tokio::test]
async fn discover_miss_when_object_exists_is_empty() {
    let mut w = RwRowWriter::new(Recorder::new());
    w.exec.push_rows(Vec::new());
    let hit = w.discover(&table("orders")).await.expect("discover");
    assert!(hit.is_none());
    assert!(
        w.exec.statements()[0]
            .sql()
            .contains("rw_catalog.rw_tables"),
        "discover miss must probe existence: {}",
        w.exec.statements()[0].sql()
    );
}

#[tokio::test]
async fn discover_hit_maps_known_types_and_leaves_foreign_types_none() {
    let mut rec = Recorder::new();
    rec.push_rows(vec![Row(vec![Some("1".into())])]);
    rec.push_rows(vec![
        Row(vec![Some("id".into()), Some("bigint".into()), None]),
        Row(vec![Some("legacy".into()), Some("integer".into()), None]),
        Row(vec![Some("extra".into()), Some("jsonb".into()), None]),
    ]);
    let mut w = RwRowWriter::new(rec);
    let cols = w
        .discover(&table("orders"))
        .await
        .expect("discover")
        .expect("exists");
    assert_eq!(cols[0].name.as_str(), "id");
    assert_eq!(cols[0].ty, Some(LogicalType::BigInt));
    assert_eq!(cols[1].name.as_str(), "legacy");
    assert_eq!(cols[1].ty, None);
    assert_eq!(cols[2].name.as_str(), "extra");
    assert_eq!(cols[2].ty, None);
}

#[tokio::test]
async fn create_table_is_staging_with_primary_key() {
    let mut w = RwRowWriter::new(Recorder::new());
    let cols = [
        logical("id", LogicalType::BigInt),
        logical("name", LogicalType::Varchar),
    ];
    w.create_table(&table("orders"), &cols, &[col("id")])
        .await
        .expect("create");
    let sql = w.exec.statements()[0].sql();
    assert!(
        sql.starts_with(r#"CREATE TABLE IF NOT EXISTS "staging"."orders""#),
        "got {sql}"
    );
    assert!(sql.contains(r#"PRIMARY KEY ("id")"#), "got {sql}");
    assert!(sql.contains("BIGINT"), "got {sql}");
    assert!(sql.contains("VARCHAR"), "got {sql}");
    assert!(!sql.contains("COMMIT"), "got {sql}");
}

#[tokio::test]
async fn apply_columns_adds_then_widens_without_if_not_exists() {
    let mut w = RwRowWriter::new(Recorder::new());
    let added = [logical("note", LogicalType::Varchar)];
    let widened = [logical("amount", LogicalType::DoublePrecision)];
    w.apply_columns(&table("orders"), &added, &widened)
        .await
        .expect("apply");
    assert_eq!(w.exec.statements().len(), 2);
    assert_eq!(
        w.exec.statements()[0].sql(),
        r#"ALTER TABLE "staging"."orders" ADD COLUMN "note" VARCHAR"#
    );
    assert!(
        !w.exec.statements()[0].sql().contains("IF NOT EXISTS"),
        "ADD COLUMN must not be IF NOT EXISTS"
    );
    assert_eq!(
        w.exec.statements()[1].sql(),
        r#"ALTER TABLE "staging"."orders" ALTER COLUMN "amount" SET DATA TYPE DOUBLE PRECISION"#
    );
}

fn exists_hit() -> Vec<Row> {
    vec![Row(vec![Some("1".into())])]
}

fn columns_of(cols: &[(&str, &str)]) -> Vec<Row> {
    cols.iter()
        .map(|(name, ty)| Row(vec![Some((*name).into()), Some((*ty).into()), None]))
        .collect()
}

fn push_discover(rec: &mut Recorder, cols: &[(&str, &str)]) {
    rec.push_rows(exists_hit());
    rec.push_rows(columns_of(cols));
}

fn xx000() -> RwError {
    RwError::test_driver("XX000", RetryHint::Permanent, "syntax")
}

/// Fails every non-SELECT. Recorder's `fail_next` is one-shot; exhaust needs N fails.
struct FailAlters {
    inner: Recorder,
}

impl FailAlters {
    fn new() -> Self {
        Self {
            inner: Recorder::new(),
        }
    }

    fn push_discover(&mut self, cols: &[(&str, &str)]) {
        push_discover(&mut self.inner, cols);
    }

    fn statements(&self) -> &[Statement] {
        self.inner.statements()
    }
}

impl RwExecutor for FailAlters {
    fn execute(
        &mut self,
        stmt: &Statement,
    ) -> impl Future<Output = Result<Vec<Row>, RwError>> + Send {
        if !stmt.sql().trim_start().starts_with("SELECT") {
            self.inner.fail_next(xx000());
        }
        self.inner.execute(stmt)
    }
}

#[tokio::test]
async fn apply_columns_stale_converges_when_winner_added_same_column() {
    let mut rec = Recorder::new();
    rec.fail_next(xx000());
    push_discover(&mut rec, &[("id", "bigint"), ("note", "character varying")]);
    let mut w = RwRowWriter::new(rec);
    let added = [logical("note", LogicalType::Varchar)];
    w.apply_columns(&table("orders"), &added, &[])
        .await
        .expect("winner landed the column");
    let stmts = w.exec.statements();
    assert_eq!(stmts.len(), 3);
    assert_eq!(
        stmts[0].sql(),
        r#"ALTER TABLE "staging"."orders" ADD COLUMN "note" VARCHAR"#
    );
    assert!(
        stmts[1].sql().contains("rw_catalog.rw_tables"),
        "re-observe starts with exists: {}",
        stmts[1].sql()
    );
    assert!(
        stmts[2].sql().contains("information_schema.columns"),
        "re-observe then columns_of: {}",
        stmts[2].sql()
    );
}

#[tokio::test]
async fn apply_columns_stale_reissues_still_missing_columns() {
    let mut rec = Recorder::new();
    rec.fail_next(xx000());
    push_discover(&mut rec, &[("id", "bigint"), ("note", "character varying")]);
    let mut w = RwRowWriter::new(rec);
    let added = [
        logical("note", LogicalType::Varchar),
        logical("extra", LogicalType::Varchar),
    ];
    w.apply_columns(&table("orders"), &added, &[])
        .await
        .expect("reissue missing");
    let stmts = w.exec.statements();
    assert_eq!(stmts.len(), 4);
    assert_eq!(
        stmts[0].sql(),
        r#"ALTER TABLE "staging"."orders" ADD COLUMN "note" VARCHAR"#
    );
    assert!(stmts[1].sql().contains("rw_catalog.rw_tables"));
    assert!(stmts[2].sql().contains("information_schema.columns"));
    assert_eq!(
        stmts[3].sql(),
        r#"ALTER TABLE "staging"."orders" ADD COLUMN "extra" VARCHAR"#
    );
}

#[tokio::test]
async fn apply_columns_stale_exhausts_and_returns_last_error() {
    let mut rec = FailAlters::new();
    for _ in 0..APPLY_COLUMNS_ATTEMPTS {
        rec.push_discover(&[("id", "bigint")]);
    }
    let mut w = RwRowWriter::new(rec);
    let added = [logical("note", LogicalType::Varchar)];
    let err = w
        .apply_columns(&table("orders"), &added, &[])
        .await
        .expect_err("exhausted");
    assert_eq!(err.sqlstate(), "XX000");
    assert_eq!(err.retry_hint(), RetryHint::Permanent);
    assert_eq!(err.redacted_message(), "syntax");
    let stmts = w.exec.statements();
    let alters: Vec<_> = stmts
        .iter()
        .filter(|s| s.sql().starts_with("ALTER TABLE"))
        .collect();
    assert_eq!(alters.len(), APPLY_COLUMNS_ATTEMPTS);
    for stmt in &alters {
        assert_eq!(
            stmt.sql(),
            r#"ALTER TABLE "staging"."orders" ADD COLUMN "note" VARCHAR"#
        );
    }
}

#[tokio::test]
async fn write_tables_keyed_is_plain_insert_then_flush() {
    let mut w = RwRowWriter::new(Recorder::new());
    let t = table("cycle");
    let columns = [col("a"), col("b"), col("val")];
    let key = [col("a"), col("b")];
    let rows = [vec![
        Value::Text("1".into()),
        Value::Text("2".into()),
        Value::Text("x".into()),
    ]];
    let batch = ops(&t, &columns, &key, &rows);
    let n = w.write_tables(&[batch]).await.expect("write");
    assert_eq!(n, 1);
    let stmts = w.exec.statements();
    assert_eq!(stmts.len(), 2);
    let insert = stmts[0].sql();
    assert!(
        insert.starts_with(r#"INSERT INTO "staging"."cycle""#),
        "{insert}"
    );
    assert!(
        !insert.contains("ON CONFLICT"),
        "keyed staging write is still a plain INSERT: {insert}"
    );
    assert!(!insert.contains("DO UPDATE"), "{insert}");
    assert!(!insert.contains("DO NOTHING"), "{insert}");
    assert_eq!(stmts[1].sql(), "FLUSH");
}

#[tokio::test]
async fn write_tables_chunks_inserts_and_flushes_once() {
    let mut w = RwRowWriter::new(Recorder::new());
    let t = table("orders");
    let columns = [col("id")];
    let rows: Vec<Vec<Value>> = (0..=MAX_ROWS_PER_INSERT)
        .map(|i| vec![Value::BigInt(i64::try_from(i).expect("row index fits i64"))])
        .collect();
    let batch = ops(&t, &columns, &[], &rows);
    let n = w.write_tables(&[batch]).await.expect("write");
    assert_eq!(n, u64::try_from(MAX_ROWS_PER_INSERT + 1).expect("fits"));
    let stmts = w.exec.statements();
    assert_eq!(stmts.len(), 3);
    assert!(
        stmts[0].sql().starts_with("INSERT INTO"),
        "{}",
        stmts[0].sql()
    );
    assert!(
        stmts[1].sql().starts_with("INSERT INTO"),
        "{}",
        stmts[1].sql()
    );
    assert_eq!(stmts[2].sql(), "FLUSH");
    assert!(
        stmts[0].sql().contains(r#""staging"."orders""#),
        "{}",
        stmts[0].sql()
    );
    let display = stmts[0].to_string();
    assert!(
        !display.contains("VALUES (0)"),
        "Display must not show row values: {display}"
    );
    assert!(!stmts.iter().any(|s| s.sql().contains("COMMIT")));
}

#[tokio::test]
async fn write_tables_two_tables_then_one_flush() {
    let mut w = RwRowWriter::new(Recorder::new());
    let t1 = table("orders");
    let t2 = table("items");
    let columns = [col("id")];
    let rows = [vec![Value::BigInt(1)]];
    let a = ops(&t1, &columns, &[], &rows);
    let b = ops(&t2, &columns, &[], &rows);
    let n = w.write_tables(&[a, b]).await.expect("write");
    assert_eq!(n, 2);
    let stmts = w.exec.statements();
    assert_eq!(stmts.len(), 3);
    assert!(stmts[0].sql().contains("orders"), "{}", stmts[0].sql());
    assert!(stmts[1].sql().contains("items"), "{}", stmts[1].sql());
    assert_eq!(stmts[2].sql(), "FLUSH");
}

#[tokio::test]
async fn write_tables_empty_does_not_flush() {
    let mut w = RwRowWriter::new(Recorder::new());
    let n = w.write_tables(&[]).await.expect("write");
    assert_eq!(n, 0);
    assert!(w.exec.statements().is_empty());
}

fn ops(
    table: &ObjectName,
    columns: &[ColumnName],
    key: &[ColumnName],
    rows: &[Vec<Value>],
) -> TableOps {
    TableOps {
        table: table.clone(),
        columns: columns
            .iter()
            .map(|c| LogicalColumn::new(c.clone(), LogicalType::Varchar))
            .collect(),
        key: key.to_vec(),
        mode: ApplyMode::Insert,
        ops: batch_upserts(rows.iter().cloned()),
    }
}

fn one_row(mode: ApplyMode) -> TableOps {
    TableOps {
        table: table("orders"),
        columns: vec![logical("id", LogicalType::BigInt)],
        key: vec![],
        mode,
        ops: batch_upserts([vec![Value::BigInt(1)]]),
    }
}

#[tokio::test]
async fn commit_insert_uses_write_batch() {
    let mut w = RwRowWriter::new(Recorder::new());
    let ops = one_row(ApplyMode::Insert);
    let commit = Commit {
        before_commit: None,
        tables: std::slice::from_ref(&ops),
        parked: &[],
        progress: None,
    };
    let committed = crate::write::Store::commit(&mut w, &commit)
        .await
        .expect("commit");
    assert_eq!(committed.rows_expected, 1);
    assert_eq!(committed.rows_affected, 1);
    let stmts = w.exec.statements();
    assert!(stmts[0].sql().contains("orders"), "{}", stmts[0].sql());
    assert_eq!(stmts.last().expect("flush").sql(), "FLUSH");
}

#[tokio::test]
async fn commit_with_progress_or_parked_does_not_write() {
    let ops = one_row(ApplyMode::Insert);
    let progress = Progress {
        writer: "sys.id".into(),
        stream: "orders".into(),
        parts: vec![],
    };
    let mut w = RwRowWriter::new(Recorder::new());
    let commit = Commit {
        before_commit: None,
        tables: std::slice::from_ref(&ops),
        parked: &[],
        progress: Some(&progress),
    };
    let err = crate::write::Store::commit(&mut w, &commit)
        .await
        .expect_err("progress");
    assert!(matches!(err, CommitError::Permanent { table: None, .. }));
    assert!(w.exec.statements().is_empty());

    let parked = [Parked {
        field: None,
        at: Position {
            partition: 0,
            at: StoredPosition::default(),
        },
        timestamp_ms: Some(0),
        table: None,
        reason: Reason::ParseFailure,
        key: None,
        value: None,
    }];
    let mut w = RwRowWriter::new(Recorder::new());
    let commit = Commit {
        before_commit: None,
        tables: std::slice::from_ref(&ops),
        parked: &parked,
        progress: None,
    };
    let err = crate::write::Store::commit(&mut w, &commit)
        .await
        .expect_err("parked");
    assert!(matches!(err, CommitError::Permanent { table: None, .. }));
    assert!(w.exec.statements().is_empty());
}

#[tokio::test]
async fn commit_do_nothing_does_not_write() {
    let mut w = RwRowWriter::new(Recorder::new());
    let ops = one_row(ApplyMode::DoNothing);
    let commit = Commit {
        before_commit: None,
        tables: std::slice::from_ref(&ops),
        parked: &[],
        progress: None,
    };
    let err = crate::write::Store::commit(&mut w, &commit)
        .await
        .expect_err("do nothing");
    assert!(matches!(
        err,
        CommitError::Permanent { table: Some(ref name), .. } if name.as_str() == "orders"
    ));
    assert!(w.exec.statements().is_empty());
}

#[tokio::test]
async fn commit_delete_is_permanent_and_sends_nothing() {
    let mut w = RwRowWriter::new(Recorder::new());
    let mut ops = one_row(ApplyMode::Upsert);
    ops.ops = vec![PlannedOp {
        at: Position {
            partition: 0,
            at: StoredPosition::default(),
        },
        timestamp_ms: 0,
        op: Op::Delete(vec![Value::Int(12)]),
        key: None,
        value: None,
    }];
    let commit = Commit {
        before_commit: None,
        tables: std::slice::from_ref(&ops),
        parked: &[],
        progress: None,
    };
    let err = crate::write::Store::commit(&mut w, &commit)
        .await
        .expect_err("delete");
    assert!(
        matches!(err, CommitError::Permanent { table: Some(ref name), .. } if name.as_str() == "orders"),
        "{err:?}"
    );
    assert!(w.exec.statements().is_empty());
}

#[tokio::test]
async fn driver_failure_becomes_write_error_with_retry_hint() {
    let mut rec = Recorder::new();
    rec.fail_next(RwError::test_driver(
        "42P01",
        RetryHint::Permanent,
        "syntax",
    ));
    let mut w = RwRowWriter::new(rec);
    let t = table("missing");
    let columns = [col("id")];
    let rows = [vec![Value::BigInt(1)]];
    let batch = ops(&t, &columns, &[], &rows);
    let err = w.write_tables(&[batch]).await.expect_err("scripted fail");
    assert_eq!(err.sqlstate(), "42P01");
    assert_eq!(err.retry_hint(), RetryHint::Permanent);
    assert_eq!(err.redacted_message(), "syntax");
    let display = err.to_string();
    assert!(!display.contains("INSERT"));
    assert!(!display.contains("1"));
}
