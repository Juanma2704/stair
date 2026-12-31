// SPDX-License-Identifier: Apache-2.0
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use std::num::NonZeroU32;

use stair_bridge::{
    ApplyMode, ClaimError, ClaimRequest, ColumnName, Commit, CommitError, Committed, Ddl,
    DiscoveredColumn, FakeStore, InjectedFault, LogicalColumn, LogicalType, ObjectName, Op, Parked,
    PlannedOp, Position, ProgressStore, Reason, RecordedWrite, RecordingWriter, RetryHint, State,
    Store, StoredPosition, TableOps, Value, WriteError, batch_upserts,
    stored_position as stored_at,
};

use crate::error::SinkError;
use crate::plan::Work;

use super::*;

fn block_on<F: Future>(fut: F) -> F::Output {
    match std::pin::pin!(fut).poll(&mut Context::from_waker(std::task::Waker::noop())) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("test store is always ready"),
    }
}

fn col(name: &str) -> ColumnName {
    ColumnName::new(name)
}

fn logical(name: &str, ty: LogicalType) -> LogicalColumn {
    LogicalColumn::new(col(name), ty)
}

fn ops(table: &str, columns: Vec<LogicalColumn>, rows: Vec<Vec<Value>>) -> TableOps {
    TableOps {
        table: ObjectName::new(table),
        columns,
        key: vec![col("id")],
        mode: ApplyMode::Upsert,
        ops: batch_upserts(rows),
    }
}

fn id_ops(table: &str) -> TableOps {
    ops(
        table,
        vec![logical("id", LogicalType::BigInt)],
        vec![vec![Value::BigInt(1)]],
    )
}

fn flusher(store: RecordingWriter) -> Flusher<RecordingWriter> {
    Flusher::new(store, SchemaPolicy::default())
}

#[test]
fn discover_miss_creates_then_writes() {
    let mut f = flusher(RecordingWriter::new());
    let written = block_on(f.write(vec![id_ops("orders")])).expect("write");
    assert!(written.is_success());
    assert_eq!(written.rows_written, 1);
    let calls = f.store().calls();
    assert!(matches!(calls[0], RecordedWrite::Discover(_)));
    assert!(matches!(calls[1], RecordedWrite::CreateTable { .. }));
    assert!(matches!(
        calls[2],
        RecordedWrite::WriteBatch { row_count: 1, .. }
    ));
}

#[test]
fn additive_change_applies_columns_before_the_write() {
    let mut store = RecordingWriter::new();
    store.push_discover(Ok(Some(vec![DiscoveredColumn::new(
        col("id"),
        Some(LogicalType::BigInt),
    )])));
    let mut f = flusher(store);
    let table = ops(
        "orders",
        vec![
            logical("id", LogicalType::BigInt),
            logical("note", LogicalType::Varchar),
        ],
        vec![vec![Value::BigInt(1), Value::Text("a".into())]],
    );
    let written = block_on(f.write(vec![table])).expect("write");
    assert!(written.is_success());
    assert!(matches!(
        f.store().calls()[1],
        RecordedWrite::ApplyColumns { .. }
    ));
}

#[test]
fn ct_sink_widening_applies_without_flag() {
    let mut store = RecordingWriter::new();
    store.push_discover(Ok(Some(vec![DiscoveredColumn::new(
        col("id"),
        Some(LogicalType::Integer),
    )])));
    let mut f = flusher(store);
    let written = block_on(f.write(vec![id_ops("orders")])).expect("write");
    assert!(written.is_success(), "{:?}", written.table_errors);
    assert!(f.holds().next().is_none());
    let RecordedWrite::ApplyColumns { widened, .. } = &f.store().calls()[1] else {
        panic!("apply_columns expected");
    };
    assert_eq!(widened, &vec![logical("id", LogicalType::BigInt)]);
}

#[test]
fn breaking_holds_one_table_and_the_others_still_write() {
    let mut store = RecordingWriter::new();
    store.push_discover(Ok(Some(vec![DiscoveredColumn::new(
        col("id"),
        Some(LogicalType::Varchar),
    )])));
    let mut f = flusher(store);
    let written = block_on(f.write(vec![id_ops("held"), id_ops("fine")])).expect("write");
    assert_eq!(written.rows_written, 1);
    assert_eq!(written.table_errors.len(), 1);
    assert_eq!(written.table_errors[0].table.as_str(), "held");
    assert_eq!(written.table_errors[0].redacted_message, "schema breaking");
    assert!(f.holds().any(|t| t.as_str() == "held"));

    let before = f.store().calls().len();
    let again = block_on(f.write(vec![id_ops("held")])).expect("held again");
    assert_eq!(again.table_errors.len(), 1);
    assert_eq!(
        f.store().calls().len(),
        before,
        "a held table makes no store call"
    );
}

#[test]
fn retryable_verb_is_a_write_failure_and_permanent_is_a_table_error() {
    let mut store = RecordingWriter::new();
    store.fail_next(WriteError::test_driver(
        "08006",
        RetryHint::Retryable,
        "timeout",
    ));
    let mut f = flusher(store);
    let failure = block_on(f.write(vec![id_ops("orders")])).expect_err("transient");
    assert_eq!(failure.sqlstate, "08006");
    assert_eq!(failure.redacted_message, "timeout");

    let mut store = RecordingWriter::new();
    store.fail_next(WriteError::test_driver(
        "42501",
        RetryHint::Permanent,
        "denied",
    ));
    let mut f = flusher(store);
    let written = block_on(f.write(vec![id_ops("orders")])).expect("permanent is not Err");
    assert_eq!(written.table_errors[0].sqlstate, "42501");
    assert_eq!(written.rows_written, 0);
}

#[test]
fn no_tables_makes_no_store_call() {
    let mut f = flusher(RecordingWriter::new());
    let written = block_on(f.write(Vec::new())).expect("empty");
    assert!(written.is_success());
    assert!(f.store().calls().is_empty());
}

const WRITER: &str = "sys.dest";
const STREAM: &str = "topic";
const INSTANCE: &[u8] = b"cluster\0topic";

fn at(offset: i64) -> StoredPosition {
    stored_at(INSTANCE, offset)
}

fn offset_of(position: &StoredPosition) -> i64 {
    i64::from_be_bytes(
        position
            .ordinal
            .as_slice()
            .try_into()
            .expect("8-byte ordinal"),
    )
}

fn next(pairs: &[(i32, i64)]) -> Vec<(i32, StoredPosition)> {
    pairs
        .iter()
        .map(|(partition, offset)| (*partition, at(*offset)))
        .collect()
}

fn claim<S: ProgressStore>(store: S, partitions: Vec<(i32, Option<i64>)>) -> Flusher<S> {
    claim_with(store, SchemaPolicy::default(), partitions)
}

fn claim_with<S: ProgressStore>(
    store: S,
    policy: SchemaPolicy,
    partitions: Vec<(i32, Option<i64>)>,
) -> Flusher<S> {
    let (flusher, _) = block_on(Flusher::claim(
        store,
        policy,
        ClaimRequest {
            writer: WRITER.into(),
            stream: STREAM.into(),
            partitions: partitions
                .into_iter()
                .map(|(partition, seed)| (partition, seed.map(at)))
                .collect(),
        },
    ))
    .expect("claim");
    flusher
}

fn work_of(tables: Vec<TableOps>, parked: Vec<Parked>) -> Work {
    Work { tables, parked }
}

fn one_claim() -> Flusher<FakeStore> {
    claim(FakeStore::new(), vec![(0, None)])
}

fn stored_position(flusher: &Flusher<FakeStore>, partition: i32) -> Option<i64> {
    flusher
        .store()
        .fence(WRITER, STREAM, partition)
        .expect("fence")
        .position
        .as_ref()
        .map(offset_of)
}

fn orders() -> ObjectName {
    ObjectName::new("orders")
}

fn parked_at(offset: i64) -> Parked {
    Parked {
        field: None,
        at: Position {
            partition: 0,
            at: at(offset),
        },
        timestamp_ms: Some(0),
        table: Some(orders()),
        reason: Reason::ParseFailure,
        key: None,
        value: None,
    }
}

fn written_at(offset: i64, op: Op) -> PlannedOp {
    PlannedOp {
        at: Position {
            partition: 0,
            at: at(offset),
        },
        timestamp_ms: 0,
        op,
        key: None,
        value: None,
    }
}

fn delete_at(offset: i64) -> TableOps {
    TableOps {
        table: orders(),
        columns: vec![logical("id", LogicalType::BigInt)],
        key: vec![col("id")],
        mode: ApplyMode::Upsert,
        ops: vec![written_at(offset, Op::Delete(vec![Value::BigInt(1)]))],
    }
}

fn parked_work(offsets: &[i64]) -> Work {
    work_of(vec![], offsets.iter().copied().map(parked_at).collect())
}

fn note_ops() -> TableOps {
    ops(
        "orders",
        vec![
            logical("id", LogicalType::BigInt),
            logical("note", LogicalType::Varchar),
        ],
        vec![vec![Value::BigInt(1), Value::Text("a".into())]],
    )
}

#[test]
fn badrow_limit_refuses_the_crossing_flush_and_keeps_the_run() {
    let limit = NonZeroU32::new(3).expect("3");
    let mut f = claim(FakeStore::new(), vec![(0, None)]).with_bad_row_limit(limit);

    block_on(f.flush(parked_work(&[1, 2]), &next(&[(0, 3)]), None)).expect("two bad");
    block_on(f.flush(parked_work(&[3]), &next(&[(0, 4)]), None)).expect("third bad");
    assert_eq!(f.store().letter_count(), 3);
    assert_eq!(stored_position(&f, 0), Some(4));

    let crossed = block_on(f.flush(parked_work(&[4]), &next(&[(0, 5)]), None)).expect_err("fourth");
    assert_eq!(
        crossed,
        FlushError::BadRowLimit {
            partition: 0,
            limit,
        }
    );
    assert_eq!(f.store().letter_count(), 3);
    assert_eq!(stored_position(&f, 0), Some(4));

    f.store_mut().inject(InjectedFault::BeforeCommit);
    let transient = block_on(f.flush(work_of(vec![delete_at(4)], vec![]), &next(&[(0, 5)]), None))
        .expect_err("transient");
    assert!(matches!(transient, FlushError::Transient));
    assert_eq!(f.store().letter_count(), 3);
    assert_eq!(stored_position(&f, 0), Some(4));
    let still =
        block_on(f.flush(parked_work(&[4]), &next(&[(0, 5)]), None)).expect_err("count held");
    assert!(matches!(
        still,
        FlushError::BadRowLimit { partition: 0, .. }
    ));
    assert_eq!(f.store().letter_count(), 3);

    block_on(f.flush(work_of(vec![delete_at(4)], vec![]), &next(&[(0, 5)]), None)).expect("reset");
    let between = work_of(
        vec![delete_at(7)],
        vec![
            parked_at(5),
            parked_at(6),
            parked_at(8),
            parked_at(9),
            parked_at(10),
        ],
    );
    block_on(f.flush(between, &next(&[(0, 11)]), None)).expect("good row between bad rows");
    assert_eq!(f.store().letter_count(), 8);
    assert_eq!(stored_position(&f, 0), Some(11));

    let again = block_on(f.flush(parked_work(&[11]), &next(&[(0, 12)]), None))
        .expect_err("three more then stop");
    assert!(matches!(
        again,
        FlushError::BadRowLimit { partition: 0, .. }
    ));
    assert_eq!(f.store().letter_count(), 8);
    assert_eq!(stored_position(&f, 0), Some(11));
}

#[test]
fn fence_later_claim_fences_the_first_flush_and_a_lone_claim_commits() {
    let shared = Shared::new();
    let mut first = claim(shared.clone(), vec![(0, None)]);
    let (second, state) = block_on(Flusher::claim(
        shared.clone(),
        SchemaPolicy::default(),
        ClaimRequest {
            writer: WRITER.into(),
            stream: STREAM.into(),
            partitions: vec![(0, None)],
        },
    ))
    .expect("existing row");
    assert_eq!(state.parts[0].incarnation, 2);
    assert_eq!(state.parts[0].position, None);
    let fenced = block_on(first.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 8)]),
        None,
    ))
    .expect_err("stale incarnation");
    assert!(matches!(fenced, FlushError::Fenced));
    assert!(first.store().table_rows(&orders()).is_empty());
    assert_eq!(shared.position(), None);

    let mut second = second;
    block_on(second.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 8)]),
        None,
    ))
    .expect("owner");
    assert_eq!(shared.position(), Some(8));
    assert_eq!(shared.rows(), 1);

    let mut alone = one_claim();
    block_on(alone.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 8)]),
        None,
    ))
    .expect("no rival");
    assert_eq!(stored_position(&alone, 0), Some(8));
    assert_eq!(alone.store().table_rows(&orders()).len(), 1);
}

#[test]
fn flusher_next_rejects_a_low_or_unknown_partition_and_keeps_durable_on_failure() {
    let mut f = one_claim();
    block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 10)]),
        None,
    ))
    .expect("first");
    assert_eq!(stored_position(&f, 0), Some(10));
    let rows = f.store().table_rows(&orders());

    f.store_mut().inject(InjectedFault::BeforeCommit);
    let no_next = block_on(f.flush(work_of(vec![id_ops("orders")], vec![]), &next(&[]), None))
        .expect_err("no next");
    assert!(matches!(no_next, FlushError::Fatal(_)));
    assert_eq!(stored_position(&f, 0), Some(10));
    let low = block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 9)]),
        None,
    ))
    .expect_err("low");
    assert!(matches!(low, FlushError::Fatal(_)));
    assert_eq!(stored_position(&f, 0), Some(10));
    assert_eq!(f.store().table_rows(&orders()), rows);

    let unknown = block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(1, 11)]),
        None,
    ))
    .expect_err("unclaimed");
    assert!(matches!(unknown, FlushError::Fatal(_)));
    assert_eq!(stored_position(&f, 0), Some(10));

    let still = block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 11)]),
        None,
    ))
    .expect_err("fault still armed");
    assert!(matches!(still, FlushError::Transient));
    assert_eq!(stored_position(&f, 0), Some(10));
    assert_eq!(f.store().table_rows(&orders()), rows);

    f.store_mut()
        .inject(InjectedFault::Permanent { table: orders() });
    let permanent = block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 11)]),
        None,
    ))
    .expect_err("permanent");
    assert!(matches!(
        permanent,
        FlushError::Fatal(SinkError::Permanent { .. })
    ));
    assert_eq!(stored_position(&f, 0), Some(10));
    assert_eq!(f.store().table_rows(&orders()), rows);
}

#[test]
fn schema_idempotent_second_additive_is_quiet_and_breaking_is_fatal() {
    let mut f = one_claim();
    block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 10)]),
        None,
    ))
    .expect("create");
    block_on(f.flush(work_of(vec![note_ops()], vec![]), &next(&[(0, 11)]), None))
        .expect("additive");
    let rows = f.store().table_rows(&orders());
    block_on(f.flush(work_of(vec![note_ops()], vec![]), &next(&[(0, 12)]), None))
        .expect("second additive");
    assert_eq!(f.store().table_rows(&orders()), rows);
    assert_eq!(stored_position(&f, 0), Some(12));

    f.store_mut().inject(InjectedFault::BeforeCommit);
    let breaking = ops(
        "orders",
        vec![logical("id", LogicalType::Varchar)],
        vec![vec![Value::Text("x".into())]],
    );
    let err = block_on(f.flush(work_of(vec![breaking], vec![]), &next(&[(0, 13)]), None))
        .expect_err("breaking");
    assert!(matches!(
        err,
        FlushError::Fatal(SinkError::SchemaBreaking { .. })
    ));
    assert_eq!(stored_position(&f, 0), Some(12));
    assert_eq!(f.store().table_rows(&orders()), rows);

    let follow = block_on(f.flush(
        work_of(vec![id_ops("other")], vec![]),
        &next(&[(0, 13)]),
        None,
    ))
    .expect_err("fault still armed");
    assert!(matches!(follow, FlushError::Transient));
    assert_eq!(stored_position(&f, 0), Some(12));
    assert_eq!(f.store().table_rows(&orders()), rows);
}

#[test]
fn table_columns_discovers_once_and_drops_unknown_types() {
    let mut store = RecordingWriter::new();
    store.push_discover(Ok(Some(vec![
        DiscoveredColumn::new(col("id"), Some(LogicalType::BigInt)),
        DiscoveredColumn::new(col("blob"), None),
    ])));
    let mut f = flusher(store);
    let table = ObjectName::new("orders");
    let first = block_on(f.table_columns(&table)).expect("discover");
    assert_eq!(first, Some(vec![logical("id", LogicalType::BigInt)]));
    let second = block_on(f.table_columns(&table)).expect("cache");
    assert_eq!(second, first);
    assert_eq!(f.store().calls().len(), 1);
}

#[test]
fn table_columns_missing_table_is_none() {
    let mut f = flusher(RecordingWriter::new());
    let got = block_on(f.table_columns(&ObjectName::new("orders"))).expect("miss");
    assert_eq!(got, None);
}

#[test]
fn table_columns_retryable_discover_is_transient() {
    let mut store = RecordingWriter::new();
    store.fail_next(WriteError::test_driver(
        "08006",
        RetryHint::Retryable,
        "timeout",
    ));
    let mut f = flusher(store);
    let err = block_on(f.table_columns(&ObjectName::new("orders"))).expect_err("retry");
    assert!(matches!(err, FlushError::Transient));
}

fn provisioned_store(columns: Vec<DiscoveredColumn>) -> FakeStore {
    let mut store = FakeStore::new();
    store.provision(orders(), columns);
    store
}

fn id_column() -> DiscoveredColumn {
    DiscoveredColumn::new(col("id"), Some(LogicalType::BigInt))
}

fn provisioned(store: FakeStore) -> Flusher<FakeStore> {
    claim_with(
        store,
        SchemaPolicy {
            auto_add_columns: false,
            hold_on_breaking: false,
            provisioned: true,
        },
        vec![(0, None)],
    )
}

// V9
#[test]
fn provisioned_discovers_once_over_two_flushes_and_never_runs_ddl() {
    let mut f = provisioned(provisioned_store(vec![id_column()]));
    block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 1)]),
        None,
    ))
    .expect("first");
    block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 2)]),
        None,
    ))
    .expect("second");
    assert_eq!(f.store().discover_count(), 1);
    assert_eq!(f.store().ddl_count(), 0);
    assert_eq!(stored_position(&f, 0), Some(2));
}

// V9
#[test]
fn provisioned_missing_relation_or_differing_columns_are_fatal_naming_the_relation() {
    let mut missing = provisioned(FakeStore::new());
    let err = block_on(missing.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 1)]),
        None,
    ))
    .expect_err("missing relation");
    assert!(
        matches!(&err, FlushError::Fatal(SinkError::SchemaBreaking { table, .. }) if *table == orders()),
        "{err:?}"
    );

    let wrong_type = DiscoveredColumn::new(col("id"), Some(LogicalType::Varchar));
    let mut differing = provisioned(provisioned_store(vec![wrong_type]));
    let err = block_on(differing.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 1)]),
        None,
    ))
    .expect_err("type differs");
    assert!(matches!(
        &err,
        FlushError::Fatal(SinkError::SchemaBreaking { table, diff, .. })
            if *table == orders() && !diff.breaking.is_empty()
    ));

    let mut extra = provisioned(provisioned_store(vec![id_column()]));
    let err = block_on(extra.flush(work_of(vec![note_ops()], vec![]), &next(&[(0, 1)]), None))
        .expect_err("column the relation lacks");
    assert!(matches!(
        &err,
        FlushError::Fatal(SinkError::SchemaBreaking { .. })
    ));
    for f in [&missing, &differing, &extra] {
        assert_eq!(f.store().ddl_count(), 0);
        assert_eq!(f.store().table_rows(&orders()).len(), 0);
        assert_eq!(stored_position(f, 0), None);
    }
}

// V14
#[test]
fn provisioned_flush_commits_only_the_bound_relation_rows_and_progress() {
    let mut f = provisioned(provisioned_store(vec![id_column()]));
    let mut table = delete_at(2);
    table
        .ops
        .insert(0, written_at(1, Op::Upsert(vec![Value::BigInt(1)])));
    let work = work_of(vec![table], vec![]);
    block_on(f.flush(work, &next(&[(0, 3)]), None)).expect("flush");
    assert_eq!(f.store().ddl_count(), 0);
    assert_eq!(f.store().letter_count(), 0);
    assert!(
        f.store().table_rows(&orders()).is_empty(),
        "upsert then delete of one key"
    );
    assert_eq!(stored_position(&f, 0), Some(3));
}

#[test]
fn parked_rows_without_a_record_time_take_one_flush_clock_value() {
    let mut f = one_claim();
    let mut dated = parked_at(2);
    dated.timestamp_ms = Some(42);
    let mut undated_a = parked_at(1);
    undated_a.timestamp_ms = None;
    let mut undated_b = parked_at(3);
    undated_b.timestamp_ms = None;
    block_on(f.flush(
        work_of(vec![], vec![undated_a, dated, undated_b]),
        &next(&[(0, 4)]),
        None,
    ))
    .expect("flush");
    let stamp = |offset| {
        f.store()
            .dead_letter(WRITER, STREAM, 0, &at(offset), Some(&orders()))
            .expect("letter")
            .timestamp_ms
    };
    assert_eq!(stamp(2), Some(42));
    let (first, second) = (stamp(1).expect("filled"), stamp(3).expect("filled"));
    assert_eq!(first, second);
    assert!(first > 1_600_000_000_000, "sink clock, not zero: {first}");
}

#[test]
fn next_from_another_stream_instance_is_fatal_before_any_commit() {
    let mut f = one_claim();
    block_on(f.flush(
        work_of(vec![id_ops("orders")], vec![]),
        &next(&[(0, 5)]),
        None,
    ))
    .expect("first");
    let foreign = vec![(0, stored_at(b"other\0stream", 9))];
    let err = block_on(f.flush(work_of(vec![id_ops("orders")], vec![]), &foreign, None))
        .expect_err("foreign instance");
    assert!(matches!(err, FlushError::Fatal(_)));
    assert_eq!(stored_position(&f, 0), Some(5));
    assert_eq!(f.store().table_rows(&orders()).len(), 1);
}

#[derive(Clone)]
struct Shared {
    inner: Arc<Mutex<FakeStore>>,
}

impl Shared {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(FakeStore::new())),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FakeStore> {
        self.inner.lock().expect("store")
    }

    fn position(&self) -> Option<i64> {
        self.lock()
            .fence(WRITER, STREAM, 0)
            .and_then(|fence| fence.position)
            .as_ref()
            .map(offset_of)
    }

    fn rows(&self) -> usize {
        self.lock().table_rows(&orders()).len()
    }

    fn table_rows(&self, table: &ObjectName) -> Vec<Vec<Value>> {
        self.lock().table_rows(table)
    }
}

impl Ddl for Shared {
    fn discover(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        let mut guard = self.lock();
        std::future::ready(block_on(Ddl::discover(&mut *guard, table)))
    }

    fn create_table(
        &mut self,
        table: &ObjectName,
        columns: &[LogicalColumn],
        key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        let mut guard = self.lock();
        std::future::ready(block_on(Ddl::create_table(
            &mut *guard,
            table,
            columns,
            key,
        )))
    }

    fn apply_columns(
        &mut self,
        table: &ObjectName,
        added: &[LogicalColumn],
        widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        let mut guard = self.lock();
        std::future::ready(block_on(Ddl::apply_columns(
            &mut *guard,
            table,
            added,
            widened,
        )))
    }
}

impl Store for Shared {
    fn commit(
        &mut self,
        commit: &Commit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
        if commit.before_commit.is_some() {
            return std::future::ready(Err(CommitError::Permanent {
                table: None,
                sqlstate: String::new(),
                redacted_message: "before_commit",
            }));
        }
        let mut guard = self.lock();
        std::future::ready(block_on(Store::commit(&mut *guard, commit)))
    }
}

impl ProgressStore for Shared {
    fn claim(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<State, ClaimError>> + Send {
        let mut guard = self.lock();
        std::future::ready(block_on(ProgressStore::claim(&mut *guard, req)))
    }

    async fn claim_detector(
        &mut self,
        _writer: &str,
        requests: Vec<stair_bridge::ClaimRequest>,
    ) -> Result<Vec<stair_bridge::State>, stair_bridge::ClaimError> {
        let mut states = Vec::with_capacity(requests.len());
        for request in &requests {
            states.push(self.claim(request).await?);
        }
        Ok(states)
    }
}
