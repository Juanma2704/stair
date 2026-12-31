// SPDX-License-Identifier: Apache-2.0
//! Lake writes through `TableService` on `MemLog` (V39, V52).
//!
//! V42 is `#[ignore]` and runs only against operator Kafka, Postgres and a sink.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use stair_codec::{
    Cell, ColumnId, LakeColumn, LakeLayout, LakeType, LayoutSpec, MAX_RECORD_BYTES, Revision,
    TableId, Value, WriteMode, encode_put,
};
use stair_log::{AppendError, Appended, LogAppend, MemLog, RefusedReason, StreamId};
use stair_table::{
    AuthMode, Bounds, ChangeLogs, CmpKind, ColumnDecl, ColumnName, Expr, IdempotencyKey,
    LakeEngine, LakePage, LakeProducer, LakeRowOutcome, LakeSelect, LogFormat, NonEmptyFilter,
    Nulls, OnDuplicate, Op, OrderItem, OrgDatabases, OrgId, Page, PhysicalTableId, PositionToken,
    Principal, Query, ReadRequest, RecordFault, ResolvedTable, RetryClass, Row, Scalar, SecretRef,
    TableDirectory, TableError, TableName, TableService, TableShape, WriteOp, WriteRequest,
    WriterId,
};

#[tokio::test]
async fn wire_token_format_comes_from_the_logs_not_the_service() {
    let log = Arc::new(FaultLog::new());
    let dir = Arc::new(Dir::new(append_table(log.stream())));
    let change_logs = GivenLog {
        log: log.clone(),
        format: LogFormat::PG_1,
    };
    let service = service_over(dir.clone(), Arc::new(change_logs));

    let reply = service
        .write(insert(
            &dir.current(),
            vec![text_row("a")],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect("append");

    let pg = PositionToken::for_table(dir.current().physical.clone(), LogFormat::PG_1).encode();
    let mem = PositionToken::for_table(dir.current().physical.clone(), LogFormat::MEM_1).encode();
    assert_eq!(reply.token, pg);
    assert_ne!(reply.token, mem);
    assert_eq!(log.stored(), vec![dir.current().stream_name()]);
}

#[tokio::test]
async fn wire_a_failed_append_log_is_the_org_session_unavailable_error_and_appends_nothing() {
    let log = Arc::new(FaultLog::new());
    let dir = Arc::new(Dir::new(append_table(log.stream())));
    let service = service_over(dir.clone(), Arc::new(NoLogs));

    let refused = service
        .write(insert(
            &dir.current(),
            vec![text_row("a")],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect_err("no log");

    assert_eq!(
        refused.error,
        TableError::Unavailable {
            retry_after: Bounds::default().unavailable_retry_after
        }
    );
    assert!(log.stored().is_empty());
}

#[tokio::test]
async fn v39_lake_writes_on_memlog() {
    let log = Arc::new(FaultLog::new());
    let dir = Arc::new(Dir::new(append_table(log.stream())));
    let service = service(dir.clone(), log.clone());

    let reply = service
        .write(insert(
            &dir.current(),
            vec![text_row("a")],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect("append");
    assert_eq!(reply.lake.as_ref().map(|rows| rows.len()), Some(1));
    assert_appended(&reply.lake.unwrap()[0]);
    let empty = PositionToken::for_table(dir.current().physical.clone(), LogFormat::MEM_1).encode();
    assert_eq!(reply.token, empty);
    assert_eq!(log.stored(), vec![dir.current().stream_name()]);

    let echoed = service
        .write(insert(
            &dir.current(),
            vec![text_row("b")],
            OnDuplicate::Fail,
            None,
            None,
            Some(empty.clone()),
        ))
        .await
        .expect("echo");
    assert_eq!(echoed.token, empty);

    let upsert = upsert_table(log.upsert_stream());
    dir.set(upsert.clone());
    let reply = service
        .write(insert(
            &upsert,
            vec![key_row(7)],
            OnDuplicate::Merge,
            Some(vec!["id".into()]),
            None,
            None,
        ))
        .await
        .expect("upsert");
    assert_appended(&reply.lake.unwrap()[0]);
    assert_eq!(
        reply.token,
        PositionToken::for_table(upsert.physical.clone(), LogFormat::MEM_1).encode()
    );

    let append_only = append_table(log.stream());
    dir.set(append_only.clone());
    let merge = insert(
        &append_only,
        vec![text_row("a")],
        OnDuplicate::Merge,
        None,
        None,
        None,
    );
    let refused = service.write(merge).await.expect_err("append-only merge");
    assert!(matches!(refused.error, TableError::NotSupported { .. }));
    dir.set(upsert.clone());

    let before = log.stored().len();
    for request in refused_requests(&dir.current()) {
        let error = service.write(request).await.expect_err("refused");
        assert!(
            matches!(error.error, TableError::NotSupported { .. }),
            "{error:?}"
        );
        assert_eq!(log.stored().len(), before);
    }

    // A delete naming the key appends one tombstone (the key, no value).
    let mut delete = refused_requests(&dir.current()).pop().expect("delete");
    delete.op = WriteOp::Delete {
        filter: NonEmptyFilter::new(vec![Expr::Leaf {
            column: "id".into(),
            negated: false,
            op: Op::Cmp(CmpKind::Eq, "7".into()),
        }])
        .unwrap(),
    };
    let reply = service.write(delete).await.expect("delete");
    assert_appended(&reply.lake.unwrap()[0]);
    assert_eq!(log.stored().len(), before + 1);

    for (fault, status, class) in [
        (
            AppendError::Refused(RefusedReason::NotDurable),
            "not_enough_replicas",
            RetryClass::Yes,
        ),
        (AppendError::Unavailable, "unavailable", RetryClass::Yes),
        (
            AppendError::OutcomeUnknown,
            "outcome_unknown",
            RetryClass::YesWithCare,
        ),
    ] {
        log.arm(1, fault);
        let reply = service
            .write(insert(
                &dir.current(),
                vec![key_row(1), key_row(2), key_row(3)],
                OnDuplicate::Merge,
                Some(vec!["id".into()]),
                None,
                None,
            ))
            .await
            .expect("partial");
        let rows = reply.lake.unwrap();
        assert_eq!(rows.len(), 3);
        assert_appended(&rows[0]);
        assert_eq!(rows[1].status, status);
        assert_eq!(rows[1].retryable, Some(class));
        assert!(rows[1].hint.is_some());
        assert_eq!(rows[1].retryable, Some(mapped(fault).retry()));
        assert_appended(&rows[2]);
        assert_eq!(
            reply.token,
            PositionToken::for_table(dir.current().physical.clone(), LogFormat::MEM_1).encode()
        );
    }
}

fn mapped(error: AppendError) -> TableError {
    match error {
        AppendError::Refused(RefusedReason::NotDurable) => TableError::NotEnoughReplicas,
        AppendError::Refused(RefusedReason::RecordTooLarge) => TableError::InvalidRecord {
            row: Some(1),
            reason: RecordFault::BodyShape,
        },
        AppendError::Refused(RefusedReason::InvalidRecord) => TableError::InvalidRecord {
            row: Some(1),
            reason: RecordFault::BadType,
        },
        AppendError::Unavailable => TableError::Unavailable {
            retry_after: Duration::from_secs(1),
        },
        AppendError::OutcomeUnknown => TableError::OutcomeUnknown,
    }
}

#[tokio::test]
async fn v39_x31_repoint_token_is_stale_and_x30_cap_appends() {
    let log = Arc::new(FaultLog::new());
    let layout = note_layout();
    let cap = largest_varchar(&layout);
    let table = note_table(log.note_stream(), layout.clone());
    let dir = Arc::new(Dir::new(table.clone()));
    let service = service(dir.clone(), log.clone());
    let over = service
        .write(insert(
            &table,
            vec![
                varchar_row("note", "ok"),
                varchar_row("note", &"x".repeat(cap + 1)),
            ],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect_err("over cap");
    assert!(
        matches!(over.error, TableError::InvalidRecord { row: Some(1), .. }),
        "{over:?}"
    );
    assert_eq!(log.append_calls(), 0);
    let reply = service
        .write(insert(
            &table,
            vec![varchar_row("note", &"x".repeat(cap))],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect("cap");
    assert_appended(&reply.lake.unwrap()[0]);
    assert_eq!(log.append_calls(), 1);

    let token = reply.token;
    let mut moved = table.clone();
    moved.physical = PhysicalTableId::new("other-physical");
    moved.definition_version += 1;
    dir.set(moved);
    let stale = service
        .write(insert(
            &table,
            vec![varchar_row("note", "y")],
            OnDuplicate::Fail,
            None,
            None,
            Some(token),
        ))
        .await
        .expect_err("stale");
    assert!(matches!(stale.error, TableError::StaleToken), "{stale:?}");
    assert_eq!(log.append_calls(), 1);
}

#[tokio::test]
async fn v52_revalidate_appends_to_the_new_stream_once() {
    let log = Arc::new(FaultLog::new());
    let first = append_table(log.stream());
    let mut second = first.clone();
    second.definition_version += 1;
    second.shape = lake_shape(
        log.upsert_stream(),
        first.layout().clone(),
        WriteMode::AppendOnly,
    );
    let dir = Arc::new(Dir::new(first.clone()));
    let service = service(dir.clone(), log.clone());

    let reply = service
        .write(insert(
            &first,
            vec![text_row("a")],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect("cached");
    assert_appended(&reply.lake.unwrap()[0]);
    assert_eq!(log.stored(), vec![stream_of(&first)]);
    assert_eq!(dir.evicts(), 0);

    dir.repoint(second.clone());
    dir.age();
    log.clear_stored();
    let reply = service
        .write(insert(
            &first,
            vec![text_row("b")],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect("repoint");
    assert_appended(&reply.lake.unwrap()[0]);
    assert_eq!(log.stored(), vec![stream_of(&second)]);
    assert_eq!(dir.evicts(), 1);

    dir.stick();
    log.clear_stored();
    let error = service
        .write(insert(
            &first,
            vec![text_row("c")],
            OnDuplicate::Fail,
            None,
            None,
            None,
        ))
        .await
        .expect_err("second mismatch");
    assert!(
        matches!(error.error, TableError::StaleSchema { .. }),
        "{error:?}"
    );
    assert!(log.stored().is_empty());
}

/// Operator seat: private Kafka, Postgres and a running sink.
/// `stair-table` does not enable the `stair-bridge` `kafka` feature, so this
/// process cannot name `KafkaLog`. The test stays ignored and fails closed.
#[tokio::test]
#[ignore]
async fn v42_kafka_append_is_applied_by_the_sink() {
    let _ = (
        std::env::var_os("STAIR_KAFKA_BOOTSTRAP_SERVERS"),
        std::env::var_os("SERVING_POSTGRES_URL"),
    );
    panic!("V42 blocked: operator Kafka, Postgres and a running sink");
}

fn assert_appended(row: &LakeRowOutcome) {
    assert_eq!(row.status, "appended");
    assert_eq!(row.retryable, None);
    assert!(row.hint.is_none());
}

/// One log over a given stream store and token format, for every table.
struct GivenLog {
    log: Arc<dyn LogAppend>,
    format: LogFormat,
}

#[async_trait]
impl ChangeLogs for GivenLog {
    async fn log_for(&self, _: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError> {
        Ok(Arc::clone(&self.log))
    }

    fn format(&self) -> LogFormat {
        self.format
    }
}

/// No log can be built for any org.
struct NoLogs;

#[async_trait]
impl ChangeLogs for NoLogs {
    async fn log_for(&self, _: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError> {
        Err(TableError::Retired)
    }

    fn format(&self) -> LogFormat {
        LogFormat::MEM_1
    }
}

fn service(dir: Arc<Dir>, log: Arc<dyn LogAppend>) -> TableService {
    service_over(
        dir,
        Arc::new(GivenLog {
            log,
            format: LogFormat::MEM_1,
        }),
    )
}

fn service_over(dir: Arc<Dir>, change_logs: Arc<dyn ChangeLogs>) -> TableService {
    TableService::new(
        dir,
        change_logs,
        Arc::new(OrgDatabases::new(
            stair_bridge::SecretSource::from_env(),
            AuthMode::Off,
        )),
        None,
        Bounds::default(),
        std::time::Duration::from_secs(1),
    )
}

fn insert(
    table: &ResolvedTable,
    rows: Vec<Row>,
    on_duplicate: OnDuplicate,
    on_conflict: Option<Vec<String>>,
    returning: Option<()>,
    token: Option<String>,
) -> WriteRequest {
    WriteRequest {
        org: table.org.clone(),
        principal: Principal::org(&table.org),
        table: table.name.clone(),
        op: WriteOp::Insert {
            rows,
            on_duplicate,
            on_conflict,
        },
        returning: returning.map(|_| Vec::new()),
        count: false,
        expect_one: false,
        idempotency_key: None,
        token,
        schema_revision: None,
    }
}

fn refused_requests(table: &ResolvedTable) -> Vec<WriteRequest> {
    let mut with_key = insert(
        table,
        vec![key_row(1)],
        OnDuplicate::Merge,
        Some(vec!["id".into()]),
        None,
        None,
    );
    with_key.idempotency_key = Some(IdempotencyKey::parse("retry-1").unwrap());
    let mut representation = insert(
        table,
        vec![key_row(1)],
        OnDuplicate::Merge,
        Some(vec!["id".into()]),
        Some(()),
        None,
    );
    representation.returning = Some(Vec::new());
    let filter = NonEmptyFilter::new(vec![Expr::Leaf {
        column: "id".into(),
        negated: false,
        op: Op::Cmp(CmpKind::Eq, "1".into()),
    }])
    .unwrap();
    vec![
        with_key,
        representation,
        insert(
            table,
            vec![text_row("a")],
            OnDuplicate::Merge,
            None,
            None,
            None,
        ),
        insert(table, vec![key_row(1)], OnDuplicate::Fail, None, None, None),
        insert(
            table,
            vec![key_row(1)],
            OnDuplicate::Merge,
            None,
            None,
            None,
        ),
        insert(
            table,
            vec![key_row(1)],
            OnDuplicate::Merge,
            Some(vec!["other".into()]),
            None,
            None,
        ),
        WriteRequest {
            org: table.org.clone(),
            principal: Principal::org(&table.org),
            table: table.name.clone(),
            op: WriteOp::Update {
                filter: filter.clone(),
                set: key_row(1),
            },
            returning: None,
            count: false,
            expect_one: false,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        },
        WriteRequest {
            org: table.org.clone(),
            principal: Principal::org(&table.org),
            table: table.name.clone(),
            // A delete must name the key with `eq`; anything else is refused.
            op: WriteOp::Delete {
                filter: NonEmptyFilter::new(vec![Expr::Leaf {
                    column: "id".into(),
                    negated: false,
                    op: Op::Cmp(CmpKind::Neq, "1".into()),
                }])
                .unwrap(),
            },
            returning: None,
            count: false,
            expect_one: false,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        },
    ]
}

fn text_row(text: &str) -> Row {
    Row::new(vec![("note".into(), Scalar::Text(text.into()))])
}

fn key_row(id: i64) -> Row {
    Row::new(vec![("id".into(), Scalar::Number(id.to_string()))])
}

fn varchar_row(name: &str, text: &str) -> Row {
    Row::new(vec![(name.into(), Scalar::Text(text.into()))])
}

fn largest_varchar(layout: &LakeLayout) -> usize {
    let mut low = 0;
    let mut high = MAX_RECORD_BYTES;
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if encodes(layout, mid) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    low
}

fn encodes(layout: &LakeLayout, chars: usize) -> bool {
    encode_put(
        layout,
        1,
        vec![Cell {
            column: ColumnId::new(1).unwrap(),
            value: Value::Varchar("x".repeat(chars)),
        }],
    )
    .is_ok()
}

fn append_table(stream: StreamId) -> ResolvedTable {
    let layout = LakeLayout::new(LayoutSpec {
        table: TableId([1; 16]),
        revision: Revision::new(1).unwrap(),
        stream: Default::default(),
        columns: vec![LakeColumn {
            id: ColumnId::new(1).unwrap(),
            ty: LakeType::Varchar,
            nullable: true,
            added_in: Revision::new(1).unwrap(),
            dropped_in: None,
        }],
        key: vec![],
        record_id_inputs: vec![],
    })
    .unwrap();
    table(stream, layout, WriteMode::AppendOnly, &[])
}

fn upsert_table(stream: StreamId) -> ResolvedTable {
    let revision = Revision::new(1).unwrap();
    let id = ColumnId::new(1).unwrap();
    let layout = LakeLayout::new(LayoutSpec {
        table: TableId([2; 16]),
        revision,
        stream: Default::default(),
        columns: vec![LakeColumn {
            id,
            ty: LakeType::Bigint,
            nullable: false,
            added_in: revision,
            dropped_in: None,
        }],
        key: vec![id],
        record_id_inputs: vec![],
    })
    .unwrap();
    table(stream, layout, WriteMode::Upsert, &["id"])
}

fn note_layout() -> LakeLayout {
    let revision = Revision::new(1).unwrap();
    LakeLayout::new(LayoutSpec {
        table: TableId([3; 16]),
        revision,
        stream: Default::default(),
        columns: vec![LakeColumn {
            id: ColumnId::new(1).unwrap(),
            ty: LakeType::Varchar,
            nullable: true,
            added_in: revision,
            dropped_in: None,
        }],
        key: vec![],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn note_table(stream: StreamId, layout: LakeLayout) -> ResolvedTable {
    table(stream, layout, WriteMode::AppendOnly, &[])
}

fn table(stream: StreamId, layout: LakeLayout, mode: WriteMode, key: &[&str]) -> ResolvedTable {
    let columns = match mode {
        WriteMode::AppendOnly => vec![decl("note", "varchar", 1, true)],
        WriteMode::Upsert => vec![decl("id", "bigint", 1, false)],
    };
    ResolvedTable {
        engine_owned: false,
        org: OrgId::new("acme"),
        name: TableName::new("orders"),
        physical: PhysicalTableId::new("phys-orders"),
        table_id: [9; 16],
        definition_version: 1,
        schema_revision: 3,
        columns,
        key: key.iter().copied().map(ColumnName::new).collect(),
        write_mode: mode,
        barrier_open: false,
        read_only: false,
        shape: lake_shape(stream, layout, mode),
        catalog_revision: 1,
        org_db_secret_ref: SecretRef::new("unused"),
        kafka_secret_ref: None,
    }
}

fn decl(name: &str, ty: &str, id: u32, nullable: bool) -> ColumnDecl {
    ColumnDecl {
        name: ColumnName::new(name),
        data_type: ty.into(),
        nullable,
        column_id: id,
    }
}

fn lake_shape(stream: StreamId, layout: LakeLayout, _mode: WriteMode) -> TableShape {
    TableShape::Lake {
        producer: LakeProducer::KafkaTopic,
        stream,
        sink_writer: WriterId::new("postgres.org"),
        layout,
    }
}

fn stream_of(table: &ResolvedTable) -> String {
    match &table.shape {
        TableShape::Lake { stream, .. } => stream.as_str().to_owned(),
        TableShape::Operational { .. } | TableShape::View { .. } => String::new(),
    }
}

trait LakeTable {
    fn layout(&self) -> LakeLayout;
    fn stream_name(&self) -> String;
}

impl LakeTable for ResolvedTable {
    fn layout(&self) -> LakeLayout {
        match &self.shape {
            TableShape::Lake { layout, .. } => layout.clone(),
            TableShape::Operational { .. } | TableShape::View { .. } => unreachable!(),
        }
    }
    fn stream_name(&self) -> String {
        stream_of(self)
    }
}

struct Dir {
    current: Mutex<ResolvedTable>,
    cached: Mutex<Option<(ResolvedTable, Instant)>>,
    revalidate_after: Duration,
    evicts: AtomicUsize,
    stuck: AtomicBool,
    generation: AtomicUsize,
}

impl Dir {
    fn new(table: ResolvedTable) -> Self {
        Self {
            current: Mutex::new(table),
            cached: Mutex::new(None),
            revalidate_after: Duration::from_secs(1),
            evicts: AtomicUsize::new(0),
            stuck: AtomicBool::new(false),
            generation: AtomicUsize::new(1),
        }
    }

    fn set(&self, table: ResolvedTable) {
        *self.current.lock().unwrap() = table.clone();
        *self.cached.lock().unwrap() = Some((table, Instant::now()));
    }

    fn repoint(&self, table: ResolvedTable) {
        *self.current.lock().unwrap() = table;
    }

    fn age(&self) {
        let mut cache = self.cached.lock().unwrap();
        if let Some((table, _)) = cache.clone() {
            *cache = Some((
                table,
                Instant::now() - self.revalidate_after - Duration::from_secs(1),
            ));
        }
    }

    fn stick(&self) {
        self.stuck.store(true, Ordering::SeqCst);
    }

    fn evicts(&self) -> usize {
        self.evicts.load(Ordering::SeqCst)
    }

    fn current(&self) -> ResolvedTable {
        self.current.lock().unwrap().clone()
    }
}

#[async_trait]
impl TableDirectory for Dir {
    async fn resolve(&self, _org: &OrgId, _name: &TableName) -> Result<ResolvedTable, TableError> {
        if let Some((table, _)) = self.cached.lock().unwrap().clone() {
            return Ok(table);
        }
        let table = self.current.lock().unwrap().clone();
        *self.cached.lock().unwrap() = Some((table.clone(), Instant::now()));
        Ok(table)
    }

    async fn list(
        &self,
        _org: &OrgId,
        _page: stair_table::Page,
    ) -> Result<Vec<stair_table::TableSummary>, TableError> {
        Ok(Vec::new())
    }

    async fn confirm(&self, held: &ResolvedTable) -> Result<ResolvedTable, TableError> {
        if self.stuck.load(Ordering::SeqCst) {
            let mut next = self.current.lock().unwrap().clone();
            let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
            next.definition_version = generation as u64;
            next.shape = lake_shape(
                StreamId::new(format!("stuck-{generation}")),
                next.layout(),
                next.write_mode,
            );
            self.evicts.fetch_add(1, Ordering::SeqCst);
            return Ok(next);
        }
        let cached = self.cached.lock().unwrap().clone();
        if let Some((table, fetched)) = cached
            && fetched.elapsed() < self.revalidate_after
        {
            return Ok(table);
        }
        let current = self.current.lock().unwrap().clone();
        if let Some((cached_table, _)) = self.cached.lock().unwrap().clone()
            && (cached_table.definition_version != current.definition_version
                || cached_table.table_id != current.table_id
                || stream_of(&cached_table) != stream_of(&current))
        {
            self.evicts.fetch_add(1, Ordering::SeqCst);
        }
        *self.cached.lock().unwrap() = Some((current.clone(), Instant::now()));
        let _ = held;
        Ok(current)
    }
}

struct FaultLog {
    inner: MemLog,
    streams: [StreamId; 3],
    fault: Mutex<Option<(usize, AppendError)>>,
    stored: Mutex<Vec<String>>,
    append_calls: AtomicUsize,
}

impl FaultLog {
    fn new() -> Self {
        let inner = MemLog::new(1);
        let streams = [
            inner.create_stream("orders-1"),
            inner.create_stream("orders-2"),
            inner.create_stream("orders-note"),
        ];
        Self {
            inner,
            streams,
            fault: Mutex::new(None),
            stored: Mutex::new(Vec::new()),
            append_calls: AtomicUsize::new(0),
        }
    }

    fn stream(&self) -> StreamId {
        self.streams[0].clone()
    }

    fn upsert_stream(&self) -> StreamId {
        self.streams[1].clone()
    }

    fn note_stream(&self) -> StreamId {
        self.streams[2].clone()
    }

    fn arm(&self, index: usize, error: AppendError) {
        *self.fault.lock().unwrap() = Some((index, error));
    }

    fn stored(&self) -> Vec<String> {
        self.stored.lock().unwrap().clone()
    }

    fn clear_stored(&self) {
        self.stored.lock().unwrap().clear();
    }

    fn append_calls(&self) -> usize {
        self.append_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl LogAppend for FaultLog {
    async fn append(
        &self,
        stream: &StreamId,
        records: &[stair_log::LogRecord],
    ) -> Vec<Result<Appended, AppendError>> {
        self.append_calls.fetch_add(1, Ordering::SeqCst);
        let fault = self.fault.lock().unwrap().take();
        let mut out = Vec::with_capacity(records.len());
        for (index, record) in records.iter().enumerate() {
            if let Some((at, error)) = fault
                && at == index
            {
                if matches!(error, AppendError::OutcomeUnknown) {
                    let _ = self
                        .inner
                        .append(stream, std::slice::from_ref(record))
                        .await;
                    self.stored.lock().unwrap().push(stream.as_str().to_owned());
                }
                out.push(Err(error));
                continue;
            }
            let one = self
                .inner
                .append(stream, std::slice::from_ref(record))
                .await;
            if one.first().is_some_and(|item| item.is_ok()) {
                self.stored.lock().unwrap().push(stream.as_str().to_owned());
            }
            out.push(
                one.into_iter()
                    .next()
                    .unwrap_or(Err(AppendError::Unavailable)),
            );
        }
        out
    }

    fn boundary_at(
        &self,
        stream: &StreamId,
        next: i64,
    ) -> Result<stair_log::Position, stair_log::LogError> {
        self.inner.boundary_at(stream, next)
    }
}

/// Records what the Lake read asked and answers with a fixed page.
struct RecordingEngine {
    asked: Mutex<Vec<(OrgId, String)>>,
}

#[async_trait]
impl LakeEngine for RecordingEngine {
    async fn read(&self, org: &OrgId, sql: &LakeSelect) -> Result<LakePage, TableError> {
        self.asked
            .lock()
            .expect("asked")
            .push((org.clone(), sql.as_str().to_owned()));
        Ok(LakePage {
            rows: 1,
            body: r#"[{"note":"a"}]"#.to_owned(),
        })
    }
}

fn read_service(dir: Arc<Dir>, engine: Option<Arc<RecordingEngine>>) -> TableService {
    let log = Arc::new(FaultLog::new());
    TableService::new(
        dir,
        Arc::new(GivenLog {
            log,
            format: LogFormat::MEM_1,
        }),
        // No org database secret resolves: a read that opened a session would fail.
        Arc::new(OrgDatabases::new(
            stair_bridge::SecretSource::from_env(),
            AuthMode::Off,
        )),
        engine.map(|engine| engine as Arc<dyn LakeEngine>),
        Bounds {
            max_rows: 50,
            ..Bounds::default()
        },
        std::time::Duration::from_secs(1),
    )
}

fn read_of(query: Query) -> ReadRequest {
    ReadRequest {
        org: OrgId::new("acme"),
        principal: Principal::org(&OrgId::new("acme")),
        table: TableName::new("orders"),
        query,
        count: false,
        expect_one: false,
        token: None,
        schema_revision: None,
    }
}

#[tokio::test]
async fn lake_read_a_keyless_table_takes_filters_order_limit_and_offset() {
    let log = Arc::new(FaultLog::new());
    let dir = Arc::new(Dir::new(append_table(log.stream())));
    let engine = Arc::new(RecordingEngine {
        asked: Mutex::new(Vec::new()),
    });
    let query = Query {
        filter: vec![Expr::Leaf {
            column: "note".into(),
            negated: false,
            op: Op::Cmp(CmpKind::Eq, "o'brien".into()),
        }],
        order: vec![OrderItem {
            column: "note".into(),
            descending: true,
            nulls: Some(Nulls::Last),
        }],
        page: Page {
            offset: 4,
            limit: Some(10),
        },
        ..Query::empty()
    };

    let reply = read_service(dir, Some(engine.clone()))
        .read(read_of(query))
        .await
        .expect("a keyless Lake read");

    assert_eq!((reply.rows, reply.body.as_str()), (1, r#"[{"note":"a"}]"#));
    let asked = engine.asked.lock().expect("asked");
    assert_eq!(asked[0].0, OrgId::new("acme"));
    assert_eq!(
        asked[0].1,
        r#"SELECT "note" AS "note" FROM "orders" WHERE "note" = 'o''brien' ORDER BY "note" DESC NULLS LAST LIMIT 10 OFFSET 4"#
    );
}

#[tokio::test]
async fn lake_read_a_keyed_table_takes_the_same_features_and_max_rows_still_caps() {
    let log = Arc::new(FaultLog::new());
    let dir = Arc::new(Dir::new(upsert_table(log.upsert_stream())));
    let engine = Arc::new(RecordingEngine {
        asked: Mutex::new(Vec::new()),
    });
    let service = read_service(dir, Some(engine.clone()));

    service
        .read(read_of(Query::empty()))
        .await
        .expect("a keyed Lake read with no filter");

    let asked = engine.asked.lock().expect("asked");
    assert!(
        asked[0].1.ends_with("ORDER BY \"id\" LIMIT 50"),
        "{}",
        asked[0].1
    );
}

#[tokio::test]
async fn lake_read_without_an_engine_is_the_transient_refusal() {
    let log = Arc::new(FaultLog::new());
    let dir = Arc::new(Dir::new(append_table(log.stream())));

    let refused = read_service(dir, None)
        .read(read_of(Query::empty()))
        .await
        .expect_err("no engine");

    assert!(matches!(refused.error, TableError::Unavailable { .. }));
}
