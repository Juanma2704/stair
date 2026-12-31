// SPDX-License-Identifier: Apache-2.0
//! Column discovery for materialized views (P12.42 D-BI7, D-BI8).
//!
//! The controller names a view and sends no columns. The Table API asks the worker
//! engine for them, caches them for one TTL, and stamps the table with a fingerprint so
//! `X-Schema` sees every added or widened column.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use sha2::{Digest, Sha256};

use crate::error::TableError;
use crate::lake_read::LakeEngine;
use crate::model::{ColumnDecl, ColumnName, OrgId, ResolvedTable, TableName, TableShape};
use crate::query::{Bounds, logical_of};

#[async_trait]
pub trait ViewColumns: Send + Sync + 'static {
    /// `Ok(None)`: the table does not exist yet. `Err(Unavailable)`: the engine failed.
    async fn columns(
        &self,
        org: &OrgId,
        label: &TableName,
    ) -> Result<Option<Vec<ColumnDecl>>, TableError>;
}

/// Production source: the worker engine's `describe`. No engine is a transient refusal.
pub struct EngineViewColumns {
    engine: Option<Arc<dyn LakeEngine>>,
    bounds: Bounds,
}

impl EngineViewColumns {
    pub fn new(engine: Option<Arc<dyn LakeEngine>>, bounds: Bounds) -> Self {
        Self { engine, bounds }
    }
}

#[async_trait]
impl ViewColumns for EngineViewColumns {
    async fn columns(
        &self,
        org: &OrgId,
        label: &TableName,
    ) -> Result<Option<Vec<ColumnDecl>>, TableError> {
        let engine = self
            .engine
            .as_ref()
            .ok_or_else(|| self.bounds.unavailable())?;
        let found = engine.describe(org, label).await?;
        Ok(found.map(|columns| {
            columns
                .into_iter()
                .map(|column| ColumnDecl {
                    name: ColumnName::new(column.name),
                    data_type: column.data_type,
                    nullable: true,
                    column_id: 0,
                })
                .collect()
        }))
    }
}

struct Entry {
    fetched: Instant,
    columns: Vec<ColumnDecl>,
    schema_revision: u64,
}

pub(crate) struct ColumnCache {
    source: Arc<dyn ViewColumns>,
    ttl: Duration,
    entries: Mutex<HashMap<(OrgId, TableName), Entry>>,
}

impl ColumnCache {
    pub(crate) fn new(source: Arc<dyn ViewColumns>, ttl: Duration) -> Self {
        Self {
            source,
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn with_source(&self, source: Arc<dyn ViewColumns>) -> Self {
        Self::new(source, self.ttl)
    }

    /// Fills `columns` and `schema_revision` of a view-shape table. Other shapes pass through.
    /// An entry older than the TTL is never served, even when the source fails.
    pub(crate) async fn fill(&self, mut table: ResolvedTable) -> Result<ResolvedTable, TableError> {
        if !matches!(table.shape, TableShape::View { .. }) {
            return Ok(table);
        }
        let key = (table.org.clone(), table.name.clone());
        if let Some((columns, revision)) = self.fresh(&key) {
            table.columns = columns;
            table.schema_revision = revision;
            return Ok(table);
        }
        // A table the engine does not know yet has no columns (D-BI7).
        let declared = self
            .source
            .columns(&table.org, &table.name)
            .await?
            .unwrap_or_default();
        let columns: Vec<ColumnDecl> = declared
            .into_iter()
            .filter(|decl| logical_of(&decl.data_type).is_some())
            .collect();
        let schema_revision = fingerprint(&columns);
        self.lock().insert(
            key,
            Entry {
                fetched: Instant::now(),
                columns: columns.clone(),
                schema_revision,
            },
        );
        table.columns = columns;
        table.schema_revision = schema_revision;
        Ok(table)
    }

    fn fresh(&self, key: &(OrgId, TableName)) -> Option<(Vec<ColumnDecl>, u64)> {
        let entries = self.lock();
        let entry = entries.get(key)?;
        (entry.fetched.elapsed() < self.ttl).then(|| (entry.columns.clone(), entry.schema_revision))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(OrgId, TableName), Entry>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// First eight bytes of SHA-256 over each `name`, a zero byte, `type` and a newline, read
/// big-endian and OR-ed with 1 so it is never zero (PD6).
pub(crate) fn fingerprint(columns: &[ColumnDecl]) -> u64 {
    let mut hash = Sha256::new();
    for column in columns {
        hash.update(column.name.as_str().as_bytes());
        hash.update([0]);
        hash.update(column.data_type.as_bytes());
        hash.update(b"\n");
    }
    let digest = hash.finalize();
    let mut head = [0u8; 8];
    head.copy_from_slice(&digest[..8]);
    u64::from_be_bytes(head) | 1
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use stair_log::MemLog;

    use super::*;
    use crate::AuthMode;
    use crate::TableService;
    use crate::directory::TableDirectory;
    use crate::error::{Refusal, TableError};
    use crate::lake_read::{LakeColumnInfo, LakeEngine, LakePage, LakeSelect};
    use crate::logs::FixedLog;
    use crate::model::{
        OnDuplicate, PgRelation, Principal, ReadRequest, TableKind, WriteOp, WriteRequest,
        test_view_table,
    };
    use crate::orgdb::OrgDatabases;
    use crate::query::{Page, Query};
    use crate::route::{Method, RouteRequest, capabilities, check};
    use crate::token::LogFormat;
    use stair_codec::WriteMode;

    const TTL: Duration = Duration::from_millis(200);
    const PAST_TTL: Duration = Duration::from_millis(400);

    fn decl(name: &str, ty: &str) -> ColumnDecl {
        ColumnDecl {
            name: ColumnName::new(name),
            data_type: ty.into(),
            nullable: true,
            column_id: 0,
        }
    }

    type Answer = Result<Option<Vec<ColumnDecl>>, TableError>;

    struct Source {
        calls: AtomicUsize,
        answer: Mutex<Answer>,
    }

    impl Source {
        fn new(answer: Answer) -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                answer: Mutex::new(answer),
            })
        }

        fn say(&self, answer: Answer) {
            *self.answer.lock().expect("answer") = answer;
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl ViewColumns for Source {
        async fn columns(&self, _: &OrgId, _: &TableName) -> Answer {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.answer.lock().expect("answer").clone()
        }
    }

    struct OneViewTable;

    #[async_trait]
    impl TableDirectory for OneViewTable {
        async fn resolve(&self, _: &OrgId, _: &TableName) -> Result<ResolvedTable, TableError> {
            Ok(test_view_table())
        }

        async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<crate::TableSummary>, TableError> {
            Ok(vec![])
        }
    }

    struct CountingEngine(AtomicUsize);

    #[async_trait]
    impl LakeEngine for CountingEngine {
        async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(TableError::NotFound)
        }
    }

    /// An engine that describes one fixed answer.
    struct DescribingEngine(Option<Vec<LakeColumnInfo>>);

    #[async_trait]
    impl LakeEngine for DescribingEngine {
        async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
            Err(TableError::NotFound)
        }

        async fn describe(
            &self,
            _: &OrgId,
            _: &TableName,
        ) -> Result<Option<Vec<LakeColumnInfo>>, TableError> {
            Ok(self.0.clone())
        }
    }

    fn service(source: Arc<Source>, engine: Arc<CountingEngine>) -> TableService {
        TableService::new(
            Arc::new(OneViewTable),
            Arc::new(FixedLog(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
            Arc::new(OrgDatabases::new(
                stair_bridge::SecretSource::from_env(),
                AuthMode::Off,
            )),
            Some(engine as Arc<dyn LakeEngine>),
            Bounds::default(),
            TTL,
        )
        .with_view_columns(source)
    }

    fn cache(source: Arc<Source>) -> ColumnCache {
        ColumnCache::new(source, TTL)
    }

    fn read_of(schema_revision: Option<u64>) -> ReadRequest {
        ReadRequest {
            org: OrgId::new("acme"),
            principal: Principal::org(&OrgId::new("acme")),
            table: TableName::new("orders"),
            query: Query::empty(),
            count: false,
            expect_one: false,
            token: None,
            schema_revision,
        }
    }

    fn id_and_note() -> Answer {
        Ok(Some(vec![decl("id", "bigint"), decl("note", "text")]))
    }

    fn route_of<'a>(method: Method, query: &'a Query) -> RouteRequest<'a> {
        RouteRequest {
            method,
            query,
            count_exact: false,
            expect_one: false,
            merge_duplicates: false,
            representation: false,
            idempotency_key: false,
        }
    }

    #[test]
    fn bo_shape_capabilities() {
        let caps = capabilities(&test_view_table());

        assert!(caps.read && caps.select && caps.order && caps.limit_offset && caps.or_group);
        assert!(!caps.insert && !caps.upsert && !caps.update && !caps.delete);
        assert!(!caps.representation && !caps.idempotency_key && !caps.upsert_needs_on_conflict);
    }

    #[test]
    fn bo_shape_check_refuses_writes() {
        let table = test_view_table();
        let query = Query::empty();
        for method in [Method::Post, Method::Patch, Method::Delete] {
            for (idempotency_key, merge_duplicates) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                let request = RouteRequest {
                    idempotency_key,
                    merge_duplicates,
                    count_exact: true,
                    ..route_of(method, &query)
                };
                assert_eq!(check(&table, &request), Err(TableError::ReadOnlyTable));
            }
        }
        check(&table, &route_of(Method::Get, &Query::empty())).expect("a plain read");
        assert!(matches!(
            check(&table, &route_of(Method::Head, &query)),
            Err(TableError::NotSupported { .. })
        ));
    }

    #[test]
    fn bo_shape_kind_and_relation() {
        let view = test_view_table();
        let mut lake = test_view_table();
        lake.shape = TableShape::Lake {
            producer: crate::model::LakeProducer::KafkaTopic,
            stream: stair_log::StreamId::new("items"),
            sink_writer: crate::model::WriterId::new("sink"),
            layout: crate::model::test_layout(),
        };
        let mut operational = view.clone();
        operational.shape = TableShape::Operational {
            relation: PgRelation {
                schema: "acme".into(),
                table: "items".into(),
            },
            mirrored: false,
            synced: false,
        };

        assert_eq!(view.kind(), TableKind::Lake);
        assert!(view.pg_relation().is_none());
        assert!(operational.pg_relation().is_some());
        assert_eq!(operational.kind(), TableKind::Operational);
        assert!(lake.pg_relation().is_none());
        assert_eq!(lake.kind(), TableKind::Lake);
    }

    #[test]
    fn bo_shape_error_code() {
        assert_eq!(TableError::ReadOnlyTable.code(), "table_read_only");
        assert_eq!(
            TableError::ReadOnlyTable.retry(),
            crate::error::RetryClass::No
        );
    }

    #[tokio::test]
    async fn bo_shape_read_goes_to_the_engine() {
        let engine = Arc::new(CountingEngine(AtomicUsize::new(0)));
        let service = service(Source::new(id_and_note()), Arc::clone(&engine));

        let refused = service
            .read(read_of(None))
            .await
            .expect_err("the fake engine knows no table");

        assert_eq!(refused.error, TableError::NotFound);
        assert_eq!(engine.0.load(Ordering::SeqCst), 1);
    }

    /// D-BI7: before the first run an output has no table and no columns. A plain read, a
    /// selected column and a filter all answer no rows, and the engine is not asked.
    #[tokio::test]
    async fn bo_unrun_output_reads_as_no_rows() {
        use crate::query::{CmpKind, Expr, Op, SelectItem};

        let engine = Arc::new(CountingEngine(AtomicUsize::new(0)));
        let service = service(Source::new(Ok(None)), Arc::clone(&engine));
        let selected = Query {
            select: Some(vec![SelectItem::Column {
                alias: None,
                column: "color".into(),
            }]),
            ..Query::empty()
        };
        let filtered = Query {
            filter: vec![Expr::Leaf {
                column: "color".into(),
                negated: false,
                op: Op::Cmp(CmpKind::Eq, "red".into()),
            }],
            ..Query::empty()
        };

        for query in [Query::empty(), selected, filtered] {
            let read = service
                .read(ReadRequest {
                    query,
                    ..read_of(None)
                })
                .await
                .expect("no rows, not refused");
            assert_eq!((read.body.as_str(), read.rows, read.more), ("[]", 0, false));
        }
        assert_eq!(engine.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn bo_shape_write_refused_first() {
        let engine = Arc::new(CountingEngine(AtomicUsize::new(0)));
        let service = service(Source::new(id_and_note()), engine);
        let request = WriteRequest {
            org: OrgId::new("acme"),
            principal: Principal::org(&OrgId::new("acme")),
            table: TableName::new("orders"),
            op: WriteOp::Insert {
                rows: vec![],
                on_duplicate: OnDuplicate::Fail,
                on_conflict: None,
            },
            returning: None,
            count: false,
            expect_one: false,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        };

        let refused = service.write(request).await.expect_err("read only");

        assert_eq!(refused.error, TableError::ReadOnlyTable);
    }

    #[test]
    fn bo_columns_fingerprint() {
        let base = [decl("id", "bigint"), decl("note", "text")];
        let added = [
            decl("id", "bigint"),
            decl("note", "text"),
            decl("at", "timestamp"),
        ];
        let widened = [decl("id", "bigint"), decl("note", "varchar")];

        assert_eq!(fingerprint(&base), fingerprint(&base.clone()));
        assert_ne!(fingerprint(&base), fingerprint(&added));
        assert_ne!(fingerprint(&base), fingerprint(&widened));
        assert_ne!(fingerprint(&[]), 0);
    }

    #[tokio::test]
    async fn bo_columns_cache() {
        let source = Source::new(id_and_note());
        let cache = cache(Arc::clone(&source));

        cache.fill(test_view_table()).await.expect("first");
        cache.fill(test_view_table()).await.expect("second");
        assert_eq!(source.calls(), 1);
        tokio::time::sleep(PAST_TTL).await;
        cache.fill(test_view_table()).await.expect("third");
        assert_eq!(source.calls(), 2);
    }

    #[tokio::test]
    async fn bo_columns_absent_and_down() {
        let source = Source::new(id_and_note());
        let cache = cache(Arc::clone(&source));
        cache.fill(test_view_table()).await.expect("cached");

        source.say(Ok(None));
        tokio::time::sleep(PAST_TTL).await;
        let absent = cache.fill(test_view_table()).await.expect("absent");
        assert!(absent.columns.is_empty());

        source.say(id_and_note());
        tokio::time::sleep(PAST_TTL).await;
        cache.fill(test_view_table()).await.expect("back");
        source.say(Err(Bounds::default().unavailable()));
        tokio::time::sleep(PAST_TTL).await;
        let down = cache.fill(test_view_table()).await.expect_err("down");
        assert!(matches!(down, TableError::Unavailable { .. }));
    }

    fn info(name: &str, ty: &str) -> LakeColumnInfo {
        LakeColumnInfo {
            name: name.into(),
            data_type: ty.into(),
        }
    }

    #[tokio::test]
    async fn bo_columns_engine_fills_from_describe() {
        let engine = DescribingEngine(Some(vec![info("id", "bigint"), info("note", "varchar")]));
        let source = EngineViewColumns::new(Some(Arc::new(engine)), Bounds::default());

        let found = source
            .columns(&OrgId::new("acme"), &TableName::new("orders"))
            .await
            .expect("described")
            .expect("a table");

        let typed: Vec<_> = found
            .iter()
            .map(|c| (c.name.as_str(), c.data_type.as_str()))
            .collect();
        assert_eq!(typed, [("id", "bigint"), ("note", "varchar")]);
    }

    #[tokio::test]
    async fn bo_columns_engine_none_is_an_empty_list_and_no_engine_is_unavailable() {
        let none =
            EngineViewColumns::new(Some(Arc::new(DescribingEngine(None))), Bounds::default());
        let cache = ColumnCache::new(Arc::new(none), TTL);
        let table = cache
            .fill(test_view_table())
            .await
            .expect("empty, not refused");
        assert!(table.columns.is_empty());

        let missing = EngineViewColumns::new(None, Bounds::default());
        let down = missing
            .columns(&OrgId::new("acme"), &TableName::new("orders"))
            .await
            .expect_err("no engine");
        assert!(matches!(down, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn bo_columns_drops_untyped() {
        let source = Source::new(Ok(Some(vec![decl("id", "bigint"), decl("shape", "point")])));

        let table = cache(source).fill(test_view_table()).await.expect("filled");

        let names: Vec<_> = table.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id"]);
    }

    #[tokio::test]
    async fn bo_describe_reports_batch() {
        let engine = Arc::new(CountingEngine(AtomicUsize::new(0)));
        let service = service(Source::new(id_and_note()), engine);

        let described = service
            .describe(
                &OrgId::new("acme"),
                &Principal::org(&OrgId::new("acme")),
                &TableName::new("orders"),
            )
            .await
            .expect("describe");

        assert_eq!(described.kind, TableKind::Lake);
        assert_eq!(described.producer, Some("view"));
        assert_eq!(described.write_mode, Some(WriteMode::Upsert));
        assert!(!described.caps.insert && !described.caps.upsert && !described.caps.delete);
        assert_eq!(described.columns.len(), 2);
        assert_ne!(described.schema_revision, 0);
    }

    #[tokio::test]
    async fn bo_describe_discovers() {
        let source = Source::new(id_and_note());
        let engine = Arc::new(CountingEngine(AtomicUsize::new(0)));
        let service = service(Arc::clone(&source), engine);
        let (org, name) = (OrgId::new("acme"), TableName::new("orders"));
        let first = service
            .describe(&org, &Principal::org(&org), &name)
            .await
            .expect("first");

        source.say(Ok(Some(vec![
            decl("id", "bigint"),
            decl("note", "text"),
            decl("at", "timestamp"),
        ])));
        tokio::time::sleep(PAST_TTL).await;
        let second = service
            .describe(&org, &Principal::org(&org), &name)
            .await
            .expect("second");

        assert_eq!(first.columns.len(), 2);
        assert_eq!(second.columns.len(), 3);
        assert_ne!(first.schema_revision, second.schema_revision);
    }

    #[tokio::test]
    async fn bo_columns_stale_schema() {
        let source = Source::new(id_and_note());
        let engine = Arc::new(CountingEngine(AtomicUsize::new(0)));
        let service = service(Arc::clone(&source), engine);
        let old = service
            .describe(
                &OrgId::new("acme"),
                &Principal::org(&OrgId::new("acme")),
                &TableName::new("orders"),
            )
            .await
            .expect("describe")
            .schema_revision;
        let grown = vec![
            decl("id", "bigint"),
            decl("note", "text"),
            decl("at", "timestamp"),
        ];
        let expected = fingerprint(&grown);
        source.say(Ok(Some(grown)));
        tokio::time::sleep(PAST_TTL).await;

        let Refusal { error, .. } = service
            .read(read_of(Some(old)))
            .await
            .expect_err("stale revision");

        assert_eq!(
            error,
            TableError::StaleSchema {
                current_revision: expected
            }
        );
    }
}
