// SPDX-License-Identifier: Apache-2.0
//! V22 and V49: the minimal fenced Stair Table writer (RW-4b, RW-8, program
//! § 2.11). The V22 rows are SQLite; the V49 rows run on SQLite and, as `#[ignore]`
//! rows, on `STAIR_CATALOG_TEST_POSTGRES_URL` (`--ignored --test-threads=1`).
//! Each step commits once or not at all, a repeat is `Same`, a changed
//! input is `Conflict`, a stale owner is `Fenced`, and no workflow row is written
//! beyond the direct-declare `attempt` and `change_record`.

use std::num::NonZeroU32;
use std::path::PathBuf;
use std::time::Duration;

use sqlx::{Connection, PgConnection, SqliteConnection};
use stair_catalog::{
    Abandon, BODY_VERSION, CatalogStoreBackend, CatalogUrl, ColdProjection, ColumnDecl, ColumnId,
    ColumnLabel, DeclaredSchema, Define, DefinitionVersion, DerivationOrigin, DerivationRoute,
    Digest, FrozenColumn, FrozenSchema, FrozenType, LabelSlot, LakeIsolation, LakeProducer, LrKind,
    OrgId, Physical, Publish, ReserveTable, Retire, RowClass, SchemaVersion, SqlJobSpecStore, Step,
    StoreError, StoreOptions, TableCatalog, TableDefinitionBody, TableId, TableKind, TableLookup,
    TableMeta, TablePlacement, TableSelection, TableState, TableWriter, Version,
};

#[path = "support/pg.rs"]
mod pg;

const ORG: &str = "acme";
const WRITTEN: [&str; 9] = [
    "attempt",
    "stair_table",
    "table_label",
    "change_record",
    "definition_version",
    "definition_ref",
    "declared_schema",
    "schema_revision",
    "table_version",
];
const NEVER_WRITTEN: [&str; 6] = [
    "change_member",
    "footprint",
    "authority_hold",
    "attempt_closure",
    "authority_document",
    "change_obligation",
];

/// A SQLite file, or the shared Postgres under test.
struct TempDb {
    path: PathBuf,
    pg: Option<String>,
}

const TRUNCATED: &str = "footprint, definition_ref, change_obligation, table_version, \
     schema_revision, declared_schema, definition_version, change_member, change_record, \
     table_label, stair_table, authority_document, attempt_closure, attempt, org_admission";

impl TempDb {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        Self {
            path: std::env::temp_dir().join(format!(
                "stair_declare_{tag}_{}_{nanos}.db",
                std::process::id()
            )),
            pg: None,
        }
    }

    /// The disposable Postgres, emptied. Rows run with `--test-threads=1`.
    async fn postgres() -> Self {
        let url = pg::require_pg_url();
        let store = connect_url(&url).await;
        drop(store);
        let mut raw = PgConnection::connect(&url).await.expect("raw postgres");
        sqlx::query(sqlx::AssertSqlSafe(format!("TRUNCATE {TRUNCATED} CASCADE")))
            .execute(&mut raw)
            .await
            .expect("truncate authority tables");
        Self {
            path: PathBuf::new(),
            pg: Some(url),
        }
    }

    fn url(&self) -> String {
        self.pg
            .clone()
            .unwrap_or_else(|| format!("sqlite://{}", self.path.display()))
    }

    async fn connect(&self) -> SqlJobSpecStore {
        connect_url(&self.url()).await
    }

    async fn count(&self, table: &str) -> i64 {
        self.scalar(&format!("SELECT COUNT(*) FROM {table}")).await
    }

    async fn scalar(&self, sql: &str) -> i64 {
        match &self.pg {
            Some(url) => {
                let mut raw = PgConnection::connect(url).await.expect("raw");
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .fetch_one(&mut raw)
                    .await
            }
            None => {
                let mut raw = SqliteConnection::connect(&self.url()).await.expect("raw");
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .fetch_one(&mut raw)
                    .await
            }
        }
        .expect("scalar")
    }

    async fn counts(&self, tables: &[&str]) -> Vec<i64> {
        let mut counts = Vec::new();
        for table in tables {
            counts.push(self.count(table).await);
        }
        counts
    }

    async fn text(&self, sql: &str) -> Vec<String> {
        match &self.pg {
            Some(url) => {
                let mut raw = PgConnection::connect(url).await.expect("raw");
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .fetch_all(&mut raw)
                    .await
            }
            None => {
                let mut raw = SqliteConnection::connect(&self.url()).await.expect("raw");
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .fetch_all(&mut raw)
                    .await
            }
        }
        .expect("text")
    }

    async fn exec(&self, sql: &str) {
        match &self.pg {
            Some(url) => {
                let mut raw = PgConnection::connect(url).await.expect("raw");
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .execute(&mut raw)
                    .await
                    .map(drop)
            }
            None => {
                let mut raw = SqliteConnection::connect(&self.url()).await.expect("raw");
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .execute(&mut raw)
                    .await
                    .map(drop)
            }
        }
        .expect("exec");
    }
}

async fn connect_url(url: &str) -> SqlJobSpecStore {
    let backend = CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(url).expect("catalog url"),
    };
    let options = StoreOptions {
        sqlite_busy_timeout: Duration::from_secs(30),
        ..StoreOptions::default()
    };
    SqlJobSpecStore::connect_with(backend, options)
        .await
        .expect("connect store")
}

impl Drop for TempDb {
    fn drop(&mut self) {
        if self.pg.is_some() {
            return;
        }
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.path.display()));
        }
    }
}

fn org() -> OrgId {
    OrgId::new(ORG)
}

fn slot(label: &str) -> LabelSlot {
    LabelSlot {
        namespace: r#"{"kind":"relations","schema":"public","v":1}"#.to_owned(),
        label: label.to_owned(),
    }
}

fn reserve(label: &str, key: u8) -> ReserveTable {
    ReserveTable {
        org: org(),
        slot: slot(label),
        kind: LrKind::Table,
        key: Digest([key; 32]),
    }
}

fn body(stream: &str) -> Vec<u8> {
    TableDefinitionBody {
        v: BODY_VERSION,
        kind: TableKind::Lake as i32,
        producer: LakeProducer::Unspecified as i32,
        isolation: LakeIsolation::Snapshot as i32,
        postgres_replica: false,
        partition: None,
        physical: Some(Physical::Stream(stream.to_owned())),
    }
    .encode()
}

fn schema(lr: TableId) -> FrozenSchema {
    let one = SchemaVersion(NonZeroU32::MIN);
    FrozenSchema {
        table_id: lr,
        schema_version: one,
        base_schema_version: None,
        max_column_id: ColumnId(1),
        columns: vec![FrozenColumn {
            id: ColumnId(1),
            name: ColumnLabel("id".to_owned()),
            ty: FrozenType::Bigint,
            nullable: false,
            parse_presence: None,
            position: Some(1),
            added_in: one,
            dropped_in: None,
            retyped_from: None,
            type_history: vec![],
            cold: ColdProjection::Mapped,
        }],
        table: TableMeta {
            class: RowClass::Keyed,
            placement: TablePlacement::HotOnly,
            key: vec![ColumnId(1)],
            upsert: vec![],
            record_id_inputs: vec![],
            time_column: None,
            partition: None,
        },
        origin: DerivationOrigin {
            route: DerivationRoute::Declared,
            engine: None,
            evidence: None,
            inputs: vec![],
            temporal: None,
        },
    }
}

fn define(lr: TableId, stream: &str) -> Define {
    let declared = DeclaredSchema {
        columns: vec![ColumnDecl {
            name: ColumnLabel("id".to_owned()),
            ty: FrozenType::Bigint,
            nullable: false,
        }],
    };
    Define {
        org: org(),
        lr,
        body: body(stream),
        refs: vec![],
        declared: declared.encode(),
        schema: schema(lr),
    }
}

fn publish(lr: TableId) -> Publish {
    Publish { org: org(), lr }
}

async fn read(store: &SqlJobSpecStore, lr: TableId) -> TableLookup {
    store
        .table(&org(), lr, TableSelection::Published)
        .await
        .expect("table read")
}

fn written<T: std::fmt::Debug>(step: Step<T>) -> T {
    match step {
        Step::Written(value) => value,
        other => panic!("expected Written, got {other:?}"),
    }
}

#[tokio::test]
async fn reserve_define_publish_declare_one_published_table() {
    let db = TempDb::new("happy");
    let store = db.connect().await;
    let writer = TableWriter::of(&store);

    let lr = written(writer.reserve(reserve("orders", 1)).await.expect("T0"));
    match read(&store, lr).await {
        TableLookup::Unpublished(identity) => assert_eq!(identity.state, TableState::Pending),
        other => panic!("expected Unpublished before Tc, got {other:?}"),
    }
    let version = written(writer.define(define(lr, "s1")).await.expect("T1"));
    assert_eq!(version, DefinitionVersion(NonZeroU32::MIN));
    assert_eq!(
        written(writer.publish(publish(lr)).await.expect("Tc")),
        Version(NonZeroU32::MIN)
    );

    let TableLookup::Published(table) = read(&store, lr).await else {
        panic!("expected Published after Tc");
    };
    assert_eq!(table.identity.table_id, lr);
    assert_eq!(table.identity.state, TableState::Live);
    assert_eq!(table.definition.version, version);
    assert_eq!(table.definition.body, body("s1"));
    assert_eq!(table.schema_version, Some(SchemaVersion(NonZeroU32::MIN)));
    assert_eq!(table.schema, Some(Ok(schema(lr))));
    assert_eq!(table.body.physical, Some(Physical::Stream("s1".to_owned())));
}

#[tokio::test]
async fn a_repeat_of_each_step_is_same_and_writes_no_row() {
    let db = TempDb::new("repeat");
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let lr = written(writer.reserve(reserve("orders", 1)).await.expect("T0"));
    written(writer.define(define(lr, "s1")).await.expect("T1"));
    written(writer.publish(publish(lr)).await.expect("Tc"));
    let before = db.counts(&WRITTEN).await;

    assert_eq!(
        writer.reserve(reserve("orders", 1)).await.expect("T0"),
        Step::Same(lr)
    );
    assert!(matches!(
        writer.define(define(lr, "s1")).await.expect("T1"),
        Step::Same(_)
    ));
    assert!(matches!(
        writer.publish(publish(lr)).await.expect("Tc"),
        Step::Same(_)
    ));

    assert_eq!(db.counts(&WRITTEN).await, before);
}

#[tokio::test]
async fn a_changed_input_is_a_conflict_and_writes_no_row() {
    let db = TempDb::new("conflict");
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let lr = written(writer.reserve(reserve("orders", 1)).await.expect("T0"));
    written(writer.define(define(lr, "s1")).await.expect("T1"));
    written(writer.publish(publish(lr)).await.expect("Tc"));
    let before = db.counts(&WRITTEN).await;

    assert_eq!(
        writer.reserve(reserve("orders", 2)).await.expect("T0"),
        Step::Conflict
    );
    assert_eq!(
        writer.define(define(lr, "other")).await.expect("T1"),
        Step::Conflict
    );

    assert_eq!(db.counts(&WRITTEN).await, before);
}

#[tokio::test]
async fn after_the_fence_moves_each_step_is_fenced_and_writes_no_row() {
    let db = TempDb::new("fenced");
    let stale = db.connect().await;
    let writer = TableWriter::of(&stale);
    let lr = written(writer.reserve(reserve("orders", 1)).await.expect("T0"));
    let _new = db.connect().await;
    let before = db.counts(&WRITTEN).await;

    let reserved = writer.reserve(reserve("lots", 1)).await;
    let defined = writer.define(define(lr, "s1")).await;
    let published = writer.publish(publish(lr)).await;

    for outcome in [reserved.map(drop), defined.map(drop), published.map(drop)] {
        assert!(matches!(outcome, Err(StoreError::Fenced)), "{outcome:?}");
    }
    assert_eq!(db.counts(&WRITTEN).await, before);
}

#[tokio::test]
async fn a_declaration_writes_only_the_forced_direct_declare_rows() {
    let db = TempDb::new("rows");
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let lr = written(writer.reserve(reserve("orders", 1)).await.expect("T0"));
    written(writer.define(define(lr, "s1")).await.expect("T1"));
    written(writer.publish(publish(lr)).await.expect("Tc"));

    assert_eq!(db.counts(&NEVER_WRITTEN).await, [0; 6]);
    assert_eq!(db.count("attempt").await, 1);
    assert_eq!(db.count("change_record").await, 1);
    assert_eq!(
        db.text("SELECT submitted_by || '/' || disposition FROM attempt")
            .await,
        ["direct-declare/Accepted"]
    );
    assert_eq!(
        db.text("SELECT origin || '/' || status FROM change_record")
            .await,
        ["DirectDeclare/COMMITTED"]
    );
}

// ------------------------------------------------------------------ V49

const RETIRED: [&str; 11] = [
    "attempt",
    "stair_table",
    "table_label",
    "change_record",
    "change_member",
    "definition_version",
    "definition_ref",
    "declared_schema",
    "schema_revision",
    "table_version",
    "owner_fence",
];

async fn live(writer: &TableWriter, label: &str, key: u8, stream: &str) -> TableId {
    let lr = written(writer.reserve(reserve(label, key)).await.expect("T0"));
    written(writer.define(define(lr, stream)).await.expect("T1"));
    written(writer.publish(publish(lr)).await.expect("Tc"));
    lr
}

fn retire(lr: TableId) -> Retire {
    Retire { org: org(), lr }
}

fn abandon(lr: TableId) -> Abandon {
    Abandon { org: org(), lr }
}

async fn retire_writes_the_rows_and_a_repeat_is_same(db: &TempDb) {
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let lr = live(&writer, "orders", 1, "s1").await;
    let before = db.counts(&RETIRED).await;

    let version = written(writer.retire(retire(lr)).await.expect("retire"));

    assert_eq!(version, Version(NonZeroU32::new(2).expect("two")));
    let after = db.counts(&RETIRED).await;
    let grew: Vec<i64> = after.iter().zip(&before).map(|(a, b)| a - b).collect();
    // attempt, change_record, change_member and table_version each gain one row.
    assert_eq!(grew, [1, 0, 0, 1, 1, 0, 0, 0, 0, 1, 0]);
    assert_eq!(db.text("SELECT state FROM stair_table").await, ["Retired"]);
    assert_eq!(
        db.text("SELECT binding || '/' || action FROM table_version WHERE version = 2")
            .await,
        ["Retired/Retire"]
    );
    assert_eq!(
        db.text("SELECT action FROM change_member").await,
        ["Retire"]
    );
    assert_eq!(
        db.text("SELECT label FROM table_label WHERE released_at IS NULL")
            .await,
        ["orders"]
    );
    assert_eq!(
        db.count("stair_table WHERE retired_by_change IS NOT NULL")
            .await,
        1
    );
    assert!(matches!(
        read(&store, lr).await,
        TableLookup::Retired(table) if table.identity.state == TableState::Retired
    ));

    assert_eq!(
        writer.retire(retire(lr)).await.expect("replay"),
        Step::Same(version)
    );
    assert_eq!(db.counts(&RETIRED).await, after);
}

async fn a_partial_witness_and_other_states_conflict(db: &TempDb) {
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let pending = written(writer.reserve(reserve("lots", 1)).await.expect("T0"));
    let lr = live(&writer, "orders", 1, "s1").await;
    db.exec("UPDATE stair_table SET state = 'Retired' WHERE state = 'Live'")
        .await;
    let before = db.counts(&RETIRED).await;

    assert_eq!(
        writer.retire(retire(lr)).await.expect("partial"),
        Step::Conflict
    );
    assert_eq!(
        writer.retire(retire(pending)).await.expect("pending"),
        Step::Conflict
    );
    assert_eq!(
        writer
            .retire(Retire {
                org: OrgId::new("other"),
                lr,
            })
            .await
            .expect("other org"),
        Step::Conflict
    );
    assert_eq!(db.counts(&RETIRED).await, before);
}

async fn a_moved_epoch_refuses_before_the_body(db: &TempDb) {
    let stale = db.connect().await;
    let writer = TableWriter::of(&stale);
    let lr = live(&writer, "orders", 1, "s1").await;
    db.exec("UPDATE owner_fence SET epoch = epoch + 1 WHERE id = 1")
        .await;
    let before = db.counts(&RETIRED).await;

    let retired = writer.retire(retire(lr)).await;
    let abandoned = writer.abandon(abandon(lr)).await;

    assert!(matches!(retired, Err(StoreError::Fenced)), "{retired:?}");
    assert!(
        matches!(abandoned, Err(StoreError::Fenced)),
        "{abandoned:?}"
    );
    assert_eq!(db.counts(&RETIRED).await, before);
}

async fn t0_abandons_a_pending_label_and_keeps_a_live_one(db: &TempDb) {
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let first = written(writer.reserve(reserve("orders", 1)).await.expect("T0"));

    let second = written(
        writer
            .reserve(reserve("orders", 2))
            .await
            .expect("T0 again"),
    );

    assert_ne!(first, second);
    assert_eq!(
        db.text("SELECT state FROM stair_table ORDER BY state")
            .await,
        ["Abandoned", "Pending"]
    );
    assert_eq!(
        db.text("SELECT label FROM table_label WHERE released_at IS NULL")
            .await,
        ["orders"]
    );
    assert_eq!(db.count("table_label").await, 2);
    written(writer.define(define(second, "s1")).await.expect("T1"));
    written(writer.publish(publish(second)).await.expect("Tc"));
    let before = db.counts(&WRITTEN).await;

    assert_eq!(
        writer.reserve(reserve("orders", 3)).await.expect("Live"),
        Step::Conflict
    );
    assert_eq!(db.counts(&WRITTEN).await, before);
}

async fn a_retired_label_is_refused_even_on_an_unchanged_key(db: &TempDb) {
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let lr = live(&writer, "orders", 1, "s1").await;
    written(writer.retire(retire(lr)).await.expect("retire"));
    let before = db.counts(&RETIRED).await;

    assert_eq!(
        writer
            .reserve(reserve("orders", 1))
            .await
            .expect("same key"),
        Step::Retired(lr)
    );
    assert_eq!(
        writer.reserve(reserve("orders", 2)).await.expect("new key"),
        Step::Retired(lr)
    );
    assert_eq!(db.counts(&RETIRED).await, before);
}

async fn abandon_is_idempotent_by_state(db: &TempDb) {
    let store = db.connect().await;
    let writer = TableWriter::of(&store);
    let pending = written(writer.reserve(reserve("lots", 1)).await.expect("T0"));
    let lr = live(&writer, "orders", 1, "s1").await;

    assert_eq!(
        writer.abandon(abandon(pending)).await.expect("abandon"),
        Step::Written(())
    );
    let before = db.counts(&RETIRED).await;
    assert_eq!(
        writer.abandon(abandon(pending)).await.expect("repeat"),
        Step::Same(())
    );
    assert_eq!(
        writer.abandon(abandon(lr)).await.expect("live"),
        Step::Conflict
    );

    assert_eq!(db.counts(&RETIRED).await, before);
    assert_eq!(
        db.text("SELECT label FROM table_label WHERE released_at IS NULL")
            .await,
        ["orders"]
    );
}

macro_rules! v49 {
    ($($scenario:ident => $sqlite:ident, $postgres:ident;)*) => {$(
        #[tokio::test]
        async fn $sqlite() {
            $scenario(&TempDb::new(stringify!($scenario))).await;
        }

        #[tokio::test]
        #[ignore = "requires a real Postgres: set STAIR_CATALOG_TEST_POSTGRES_URL"]
        async fn $postgres() {
            $scenario(&TempDb::postgres().await).await;
        }
    )*};
}

v49! {
    retire_writes_the_rows_and_a_repeat_is_same => retire_rows_sqlite, retire_rows_postgres;
    a_partial_witness_and_other_states_conflict => partial_witness_sqlite, partial_witness_postgres;
    a_moved_epoch_refuses_before_the_body => moved_epoch_sqlite, moved_epoch_postgres;
    t0_abandons_a_pending_label_and_keeps_a_live_one => t0_pending_sqlite, t0_pending_postgres;
    a_retired_label_is_refused_even_on_an_unchanged_key => retired_label_sqlite, retired_label_postgres;
    abandon_is_idempotent_by_state => abandon_sqlite, abandon_postgres;
}
