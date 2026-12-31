// SPDX-License-Identifier: Apache-2.0
//! Live Operational write tests (V22, V23, V64, V65) and Stage 1 reads (V27, V59).
//!
//! Every test is `#[ignore]` and returns early when its environment variable
//! is unset, so `cargo test -p stair-table` stays offline. Run them against
//! a private Postgres, one thread at a time because they share
//! `stair_meta.table_api_request` and one panic hook:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-table --test live_operational -j 2 -- --ignored --test-threads=1
//! ```
//!
//! The PgBouncer test also needs `STAIR_TABLE_PGBOUNCER_URL`, a URL of a
//! PgBouncer in transaction mode (`max_prepared_statements=0`,
//! `default_pool_size=2`) in front of the same database, and
//! `STAIR_TABLE_API_STATEMENT_CACHE=off`, since that pooler carries no prepared
//! statement past its transaction. The service
//! connects through it; the test creates its tables through
//! `SERVING_POSTGRES_URL`.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use stair_bridge::{PgConfig, PgSession, SecretSource};
use stair_codec::WriteMode;
use stair_log::{LogAppend, LogRecord, MemLog, Partition, StreamId};
use stair_table::panic_hook::{self, Point};
use stair_table::{
    AuthMode, Bounds, CmpKind, ColumnDecl, ColumnName, Expr, IdempotencyKey, LakeProducer,
    LogFormat, Logic, NonEmptyFilter, OnDuplicate, Op, OperationalReply, OrgDatabases, OrgId, Page,
    PgRelation, PhysicalTableId, PositionToken, Principal, Query, ReadRequest, RecordFault,
    ResolvedTable, Row, Scalar, SecretRef, SelectItem, TableError, TableName, TableShape,
    TokenRole, Unsupported, WriteOp, WriteRequest, WriterId, read_table, write_operational,
};
use tokio::task::JoinSet;

const DIRECT_ENV: &str = "SERVING_POSTGRES_URL";
const POOLER_ENV: &str = "STAIR_TABLE_PGBOUNCER_URL";

fn url_of(var: &str) -> Option<String> {
    std::env::var(var).ok().filter(|url| !url.trim().is_empty())
}

async fn connect(url: &str) -> PgSession {
    PgConfig::from_url(url)
        .expect("url")
        .connect()
        .await
        .expect("connect")
}

fn url_for_role(base: &str, user: &str, password: &str) -> String {
    let cfg = PgConfig::from_url(base).expect("url");
    let mut url = format!(
        "postgres://{user}:{password}@{}:{}/{}",
        cfg.host, cfg.port, cfg.database
    );
    if cfg.ssl_mode == stair_bridge::SslMode::Required {
        url.push_str("?sslmode=require");
    }
    url
}

fn set_secret(name: &str, value: &str) {
    // SAFETY: ignored live tests run `--test-threads=1`; the name is unique per seat.
    unsafe {
        std::env::set_var(name, value);
    }
}

/// Controller stand-in: create `table_api_request`, then a NOSUPERUSER
/// NOBYPASSRLS non-owner role with DML grants. Returns `(secret env, role)`.
async fn install_api_role(
    admin: &mut PgSession,
    schema: &str,
    service_url: &str,
) -> (String, String) {
    let role = format!("tap_{schema}");
    let password = format!("pw_{schema}");
    let _ = admin.execute(&format!("DROP ROLE IF EXISTS {role}")).await;
    admin
        .execute(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD '{password}' \
             NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
        ))
        .await
        .expect("role");
    admin
        .ensure_table_api_request()
        .await
        .expect("table_api_request");
    let cfg = PgConfig::from_url(service_url).expect("url");
    for sql in [
        format!("GRANT CONNECT ON DATABASE {} TO {role}", cfg.database),
        format!("GRANT USAGE ON SCHEMA {schema} TO {role}"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO {role}"),
        format!("GRANT USAGE ON SCHEMA stair_meta TO {role}"),
        format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA stair_meta TO {role}"
        ),
        format!(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO {role}"
        ),
        format!("ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT EXECUTE ON FUNCTIONS TO {role}"),
    ] {
        admin.execute(&sql).await.expect("grant");
    }
    let secret = format!("STAIR_TABLE_API_{schema}");
    set_secret(&secret, &url_for_role(service_url, &role, &password));
    (secret, role)
}

async fn session_as(
    table: &ResolvedTable,
    secret: &str,
    mode: AuthMode,
) -> Result<stair_table::OrgSession, TableError> {
    let mut table = table.clone();
    table.org_db_secret_ref = SecretRef::new(secret);
    OrgDatabases::new(SecretSource::from_env(), mode)
        .session(
            &table,
            &Principal::user("probe", false).expect("a valid id"),
            &Bounds::default(),
        )
        .await
}

#[derive(Clone, Default)]
struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuf {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Runs `work` and returns the WARN-and-above log text it produced. The
/// current-thread test runtime keeps every event on this thread.
async fn capture_warns<T>(work: impl std::future::Future<Output = T>) -> (String, T) {
    let buf = LogBuf::default();
    let writer = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    let out = work.await;
    drop(guard);
    let text = String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8");
    (text, out)
}

struct Seat {
    orgs: Arc<OrgDatabases>,
    table: Arc<ResolvedTable>,
    admin: PgSession,
    schema: String,
    tag: String,
    api_role: String,
}

impl Seat {
    /// Creates `orders` and `parents` in a fresh schema. The service reaches
    /// them through the URL in the environment variable `service_env`.
    async fn new(service_env: &str, admin_url: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let tag = format!(
            "t6.{}.{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        let schema = tag.replace('.', "_");
        let mut admin = connect(admin_url).await;
        for sql in [
            format!("CREATE SCHEMA {schema}"),
            format!("CREATE TABLE {schema}.parents (id bigint PRIMARY KEY)"),
            format!("INSERT INTO {schema}.parents VALUES (1)"),
            format!(
                "CREATE TABLE {schema}.orders (id bigint PRIMARY KEY, qty bigint, \
                 sku varchar UNIQUE, parent_id bigint REFERENCES {schema}.parents (id))"
            ),
            format!("CREATE TABLE {schema}.loose (id bigint, qty bigint)"),
        ] {
            admin.execute(&sql).await.expect("setup");
        }
        let service_url = url_of(service_env).expect("service url");
        // These grants change rows that all seats share, and nextest runs tests side by side.
        // Two at once end as `tuple concurrently updated`.
        admin
            .execute("SELECT pg_advisory_lock(1248)")
            .await
            .expect("one seat at a time");
        let (secret, api_role) = install_api_role(&mut admin, &schema, &service_url).await;
        admin
            .execute("SELECT pg_advisory_unlock(1248)")
            .await
            .expect("next seat");
        let table = ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("orders"),
            physical: PhysicalTableId::new(tag.clone()),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: vec![
                column("id"),
                column("qty"),
                column("sku"),
                column("parent_id"),
            ],
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: schema.clone(),
                    table: "orders".into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new(secret),
            kafka_secret_ref: None,
        };
        Self {
            orgs: Arc::new(OrgDatabases::new(
                SecretSource::from_env(),
                AuthMode::Enforce,
            )),
            table: Arc::new(table),
            admin,
            schema,
            tag,
            api_role,
        }
    }

    async fn run(&self, request: &WriteRequest) -> Result<OperationalReply, TableError> {
        self.run_with(&Bounds::default(), request).await
    }

    async fn run_with(
        &self,
        bounds: &Bounds,
        request: &WriteRequest,
    ) -> Result<OperationalReply, TableError> {
        write_operational(&self.orgs, bounds, &self.table, request).await
    }

    fn key(&self, name: &str) -> String {
        format!("{}-{name}", self.tag)
    }

    async fn count(&mut self, sql: &str) -> i64 {
        self.admin.query_i64(sql).await.expect("count")
    }

    async fn orders(&mut self, filter: &str) -> i64 {
        let sql = format!("SELECT count(*) FROM {}.orders WHERE {filter}", self.schema);
        self.count(&sql).await
    }

    async fn key_rows(&mut self, key: &str) -> i64 {
        let sql = format!(
            "SELECT count(*) FROM stair_meta.table_api_request WHERE request_key = '{key}'"
        );
        self.count(&sql).await
    }

    async fn fail_orders_with(&mut self, body: &str) {
        let schema = self.schema.clone();
        for sql in [
            format!("CREATE SEQUENCE {schema}.calls"),
            format!(
                "CREATE FUNCTION {schema}.forced() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN PERFORM nextval('{schema}.calls'); {body} RETURN NEW; END $$"
            ),
            format!(
                "CREATE TRIGGER forced BEFORE INSERT ON {schema}.orders \
                 FOR EACH ROW EXECUTE FUNCTION {schema}.forced()"
            ),
        ] {
            self.admin.execute(&sql).await.expect("trigger");
        }
    }

    async fn forced_calls(&mut self) -> i64 {
        let sql = format!("SELECT last_value FROM {}.calls", self.schema);
        self.count(&sql).await
    }

    async fn drop_schema(mut self) {
        self.orgs = Arc::new(OrgDatabases::new(
            SecretSource::from_env(),
            AuthMode::Enforce,
        ));
        let sql = format!("DROP SCHEMA {} CASCADE", self.schema);
        let _ = self.admin.execute(&sql).await;
        let _ = self
            .admin
            .execute(&format!("DROP ROLE IF EXISTS {}", self.api_role))
            .await;
    }
}

fn column(name: &str) -> ColumnDecl {
    let data_type = if name == "sku" { "varchar" } else { "bigint" };
    ColumnDecl {
        name: ColumnName::new(name),
        data_type: data_type.into(),
        nullable: true,
        column_id: 0,
    }
}

fn row(id: i64, qty: i64) -> Row {
    Row::new(vec![
        ("id".into(), Scalar::Number(id.to_string())),
        ("qty".into(), Scalar::Number(qty.to_string())),
    ])
}

fn set_qty(qty: i64) -> Row {
    Row::new(vec![("qty".into(), Scalar::Number(qty.to_string()))])
}

fn request(op: WriteOp, key: Option<&str>) -> WriteRequest {
    let org = OrgId::new("acme");
    WriteRequest {
        org: org.clone(),
        principal: Principal::org(&org),
        table: TableName::new("orders"),
        op,
        returning: None,
        count: false,
        expect_one: false,
        idempotency_key: key.map(|key| IdempotencyKey::parse(key).expect("key")),
        token: None,
        schema_revision: None,
    }
}

fn insert(rows: Vec<Row>, on_duplicate: OnDuplicate, key: Option<&str>) -> WriteRequest {
    request(
        WriteOp::Insert {
            rows,
            on_duplicate,
            on_conflict: None,
        },
        key,
    )
}

fn leaf(column: &str, value: i64) -> Expr {
    Expr::Leaf {
        column: column.into(),
        negated: false,
        op: Op::Cmp(CmpKind::Eq, value.to_string()),
    }
}

fn filter(exprs: Vec<Expr>) -> NonEmptyFilter {
    NonEmptyFilter::new(exprs).expect("non-empty")
}

fn update(filter: NonEmptyFilter, qty: i64, key: Option<&str>) -> WriteRequest {
    request(
        WriteOp::Update {
            filter,
            set: set_qty(qty),
        },
        key,
    )
}

macro_rules! seat {
    () => {{
        let Some(url) = url_of(DIRECT_ENV) else {
            return;
        };
        Seat::new(DIRECT_ENV, &url).await
    }};
}

/// D-RW28 rule 5: while the barrier is open the table is described at the previous revision
/// and the relation already has the appended column. No write names it, so none clears it.
#[tokio::test]
#[ignore]
async fn an_open_barrier_write_leaves_the_appended_column_alone() {
    let mut seat = seat!();
    Arc::make_mut(&mut seat.table).barrier_open = true;
    seat.orgs = Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off));
    let schema = seat.schema.clone();
    for sql in [
        format!("ALTER TABLE {schema}.orders ADD COLUMN added bigint"),
        format!("INSERT INTO {schema}.orders (id, qty, added) VALUES (1, 1, 7)"),
    ] {
        seat.admin.execute(&sql).await.expect("setup");
    }
    let returning = |mut asked: WriteRequest| {
        asked.returning = Some(vec![SelectItem::Star]);
        asked
    };

    for asked in [
        insert(vec![row(2, 2)], OnDuplicate::Fail, None),
        insert(vec![row(1, 3)], OnDuplicate::Merge, None),
        update(filter(vec![leaf("id", 1)]), 4, None),
    ] {
        let reply = seat.run(&returning(asked)).await.expect("write");
        assert_eq!(reply.rows, 1);
        assert!(!reply.body.expect("body").contains("added"));
    }
    assert_eq!(seat.orders("id = 1 AND qty = 4 AND added = 7").await, 1);
    assert_eq!(seat.orders("id = 2 AND added IS NULL").await, 1);

    let delete = request(
        WriteOp::Delete {
            filter: filter(vec![leaf("id", 1)]),
        },
        None,
    );
    assert_eq!(seat.run(&returning(delete)).await.expect("delete").rows, 1);
    assert_eq!(seat.orders("true").await, 1);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn keyed_retry_returns_the_stored_result_and_changes_one_row() {
    let mut seat = seat!();
    let key = seat.key("x1");

    let first = seat
        .run(&insert(vec![row(1, 5)], OnDuplicate::Fail, Some(&key)))
        .await
        .expect("first keyed write");
    assert_eq!(first.rows, 1);
    let again = seat
        .run(&insert(vec![row(1, 5)], OnDuplicate::Fail, Some(&key)))
        .await
        .expect("replay");
    assert_eq!(
        again,
        OperationalReply {
            replayed: true,
            ..first.clone()
        }
    );
    assert_eq!(seat.orders("id = 1").await, 1);
    assert_eq!(seat.key_rows(&key).await, 1);

    let patch_key = seat.key("x1-patch");
    let patch = update(filter(vec![leaf("id", 1)]), 7, Some(&patch_key));
    let patched = seat.run(&patch).await.expect("patch");
    assert_eq!(patched.rows, 1);
    let sql = format!("UPDATE {}.orders SET qty = 8", seat.schema);
    seat.admin.execute(&sql).await.expect("admin update");
    assert_eq!(
        seat.run(&patch).await.expect("patch replay"),
        OperationalReply {
            replayed: true,
            ..patched.clone()
        }
    );
    assert_eq!(seat.orders("qty = 8").await, 1);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_reused_key_is_refused_for_every_changed_part() {
    let seat = seat!();
    let key = seat.key("x2");
    seat.run(&insert(vec![row(1, 5)], OnDuplicate::Fail, Some(&key)))
        .await
        .expect("first");
    let reused = Err(TableError::IdempotencyKeyReused);

    let other_body = insert(vec![row(1, 6)], OnDuplicate::Fail, Some(&key));
    assert_eq!(seat.run(&other_body).await, reused);

    let patch_key = seat.key("x2b");
    let by_one = update(filter(vec![leaf("id", 1)]), 7, Some(&patch_key));
    seat.run(&by_one).await.expect("patch");
    let by_two = update(filter(vec![leaf("id", 2)]), 7, Some(&patch_key));
    assert_eq!(seat.run(&by_two).await, reused);

    let node_key = seat.key("x2d");
    let group = Expr::Group {
        negated: false,
        logic: Logic::Or,
        terms: vec![leaf("id", 1), leaf("qty", 2)],
    };
    seat.run(&update(filter(vec![group]), 9, Some(&node_key)))
        .await
        .expect("group");
    let pairs = update(
        filter(vec![leaf("id", 1), leaf("qty", 2)]),
        9,
        Some(&node_key),
    );
    assert_eq!(seat.run(&pairs).await, reused);

    let shape_key = seat.key("x3");
    let mut minimal = update(filter(vec![leaf("id", 1)]), 3, Some(&shape_key));
    seat.run(&minimal).await.expect("minimal");
    minimal.returning = Some(vec![SelectItem::Star]);
    assert_eq!(seat.run(&minimal).await, reused);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn two_principals_with_the_same_key_are_independent() {
    let mut seat = seat!();
    let key = seat.key("v64");
    let org_a = Principal {
        principal: "org:a".into(),
        via: None,
        key: None,
        superadmin: false,
        token_role: None,
    };
    let agent_x = Principal {
        principal: "agent:x".into(),
        via: None,
        key: None,
        superadmin: false,
        token_role: None,
    };

    let mut first = insert(vec![row(1, 5)], OnDuplicate::Fail, Some(&key));
    first.principal = org_a.clone();
    let first_reply = seat.run(&first).await.expect("org:a first");
    assert_eq!(first_reply.rows, 1);

    let mut other = insert(vec![row(2, 6), row(3, 7)], OnDuplicate::Fail, Some(&key));
    other.principal = agent_x;
    let other_reply = seat.run(&other).await.expect("agent:x first");
    assert_eq!(other_reply.rows, 2);
    assert_ne!(other_reply, first_reply);

    assert_eq!(
        seat.run(&first).await.expect("org:a replay"),
        OperationalReply {
            replayed: true,
            ..first_reply.clone()
        }
    );

    let mut changed = insert(vec![row(1, 9)], OnDuplicate::Fail, Some(&key));
    changed.principal = org_a;
    assert_eq!(
        seat.run(&changed).await,
        Err(TableError::IdempotencyKeyReused)
    );

    assert_eq!(seat.orders("id = 1 AND qty = 5").await, 1);
    assert_eq!(seat.orders("id = 2 AND qty = 6").await, 1);
    assert_eq!(seat.orders("id = 3 AND qty = 7").await, 1);
    assert_eq!(seat.key_rows(&key).await, 2);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn select_star_and_the_listed_columns_are_one_request() {
    let seat = seat!();
    let key = seat.key("x3-select");
    let mut star = update(filter(vec![leaf("id", 1)]), 3, Some(&key));
    seat.run(&insert(vec![row(1, 5)], OnDuplicate::Fail, None))
        .await
        .expect("seed");
    star.returning = Some(vec![SelectItem::Star]);
    let first = seat.run(&star).await.expect("star");
    let mut listed = star.clone();
    listed.returning = Some(
        ["id", "qty", "sku", "parent_id"]
            .into_iter()
            .map(|name| SelectItem::Column {
                alias: None,
                column: name.into(),
            })
            .collect(),
    );
    assert_eq!(
        seat.run(&listed).await.expect("listed"),
        OperationalReply {
            replayed: true,
            ..first.clone()
        }
    );
    assert_eq!(
        first.body.as_deref(),
        Some(r#"[{"id":1,"qty":3,"sku":null,"parent_id":null}]"#)
    );
    seat.drop_schema().await;
}

async fn keyless_run(
    orgs: &OrgDatabases,
    table: &ResolvedTable,
    request: WriteRequest,
) -> Result<OperationalReply, TableError> {
    write_operational(orgs, &Bounds::default(), table, &request).await
}

#[tokio::test]
#[ignore]
async fn keyless_table_takes_plain_inserts_patch_and_delete_and_refuses_conflict_rules() {
    let mut seat = seat!();
    let mut loose = (*seat.table).clone();
    loose.key.clear();
    loose.columns.truncate(2);
    loose.shape = TableShape::Operational {
        relation: PgRelation {
            schema: seat.schema.clone(),
            table: "loose".into(),
        },
        mirrored: false,
        synced: false,
    };
    let keyless = |op| request(op, None);
    // Auth off: this test checks the statement shapes, not the authz kernel.
    let orgs = OrgDatabases::new(SecretSource::from_env(), AuthMode::Off);
    let table = loose;
    let run = |request: WriteRequest| keyless_run(&orgs, &table, request);

    run(insert(vec![row(1, 5), row(1, 5)], OnDuplicate::Fail, None))
        .await
        .expect("two identical rows");
    let merge = run(insert(vec![row(2, 5)], OnDuplicate::Merge, None)).await;
    let on_conflict = run(keyless(WriteOp::Insert {
        rows: vec![row(2, 5)],
        on_duplicate: OnDuplicate::Fail,
        on_conflict: Some(vec!["id".into()]),
    }))
    .await;
    run(update(filter(vec![leaf("id", 1)]), 9, None))
        .await
        .expect("patch with a filter");
    run(keyless(WriteOp::Delete {
        filter: filter(vec![leaf("id", 7)]),
    }))
    .await
    .expect("delete with a filter");

    assert!(merge.is_err() && on_conflict.is_err());
    let sql = format!("SELECT count(*) FROM {}.loose WHERE qty = 9", seat.schema);
    assert_eq!(seat.count(&sql).await, 2);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn an_insert_key_conflict_rolls_back_every_row() {
    let mut seat = seat!();
    seat.run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await
        .expect("seed");
    let rows = vec![row(2, 2), row(3, 3), row(1, 9)];
    let outcome = seat.run(&insert(rows, OnDuplicate::Fail, None)).await;
    assert_eq!(outcome, Err(TableError::KeyExists));
    assert_eq!(seat.orders("id IN (2, 3)").await, 0);
    assert_eq!(seat.orders("id = 1 AND qty = 1").await, 1);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn non_key_unique_and_foreign_key_violations_are_conflicts() {
    let seat = seat!();
    let with_sku = |id: i64, sku: &str| {
        Row::new(vec![
            ("id".into(), Scalar::Number(id.to_string())),
            ("sku".into(), Scalar::Text(sku.into())),
        ])
    };
    seat.run(&insert(vec![with_sku(1, "a")], OnDuplicate::Fail, None))
        .await
        .expect("seed");
    let duplicate_sku = insert(vec![with_sku(2, "a")], OnDuplicate::Fail, None);
    assert_eq!(seat.run(&duplicate_sku).await, Err(TableError::Conflict));

    let orphan = Row::new(vec![
        ("id".into(), Scalar::Number("3".into())),
        ("parent_id".into(), Scalar::Number("99".into())),
    ]);
    let outcome = seat
        .run(&insert(vec![orphan], OnDuplicate::Fail, None))
        .await;
    assert_eq!(outcome, Err(TableError::Conflict));
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn merge_updates_existing_rows_and_counts_the_inserted_ones() {
    let mut seat = seat!();
    seat.run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await
        .expect("seed");
    let merged = seat
        .run(&insert(
            vec![row(1, 10), row(2, 20)],
            OnDuplicate::Merge,
            None,
        ))
        .await
        .expect("merge");
    assert_eq!((merged.rows, merged.inserted), (2, Some(1)));
    assert_eq!(
        seat.orders("(id = 1 AND qty = 10) OR (id = 2 AND qty = 20)")
            .await,
        2
    );
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn update_and_delete_by_filter_return_the_rows() {
    let mut seat = seat!();
    seat.run(&insert(vec![row(1, 1), row(2, 2)], OnDuplicate::Fail, None))
        .await
        .expect("seed");
    let mut patch = update(filter(vec![leaf("id", 2)]), 5, None);
    patch.returning = Some(vec![SelectItem::Column {
        alias: Some("n".into()),
        column: "qty".into(),
    }]);
    let patched = seat.run(&patch).await.expect("patch");
    assert_eq!(patched.rows, 1);
    assert_eq!(patched.body.as_deref(), Some(r#"[{"n":5}]"#));

    let gone = request(
        WriteOp::Delete {
            filter: filter(vec![leaf("id", 1), leaf("qty", 1)]),
        },
        None,
    );
    assert_eq!(seat.run(&gone).await.expect("delete").rows, 1);
    assert_eq!(seat.orders("true").await, 1);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_deadlock_reruns_and_commits_with_one_request_row() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let mut seat = Seat::new(DIRECT_ENV, &url).await;
    let key = seat.key("deadlock");
    seat.run(&insert(vec![row(2, 0), row(1, 0)], OnDuplicate::Fail, None))
        .await
        .expect("seed, heap order 2 then 1");

    let mut other = connect(&url).await;
    other.begin().await.expect("begin");
    let orders = format!("{}.orders", seat.schema);
    other
        .execute(&format!("UPDATE {orders} SET qty = 1 WHERE id = 1"))
        .await
        .expect("lock row 1");

    let scan_all = Expr::Leaf {
        column: "qty".into(),
        negated: false,
        op: Op::Cmp(CmpKind::Gte, "0".into()),
    };
    let patch = update(filter(vec![scan_all]), 99, Some(&key));
    let service = seat.run(&patch);
    let rival = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let second = other
            .execute(&format!("UPDATE {orders} SET qty = 1 WHERE id = 2"))
            .await;
        other.commit().await.expect("commit");
        second
    };
    let (service, rival) = tokio::join!(service, rival);

    rival.expect("the service request was the deadlock victim");
    assert_eq!(service.expect("rerun commits").rows, 2);
    assert_eq!(seat.orders("qty = 99").await, 2);
    assert_eq!(seat.key_rows(&key).await, 1);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_forced_40001_is_unavailable_and_never_rerun() {
    let mut seat = seat!();
    seat.fail_orders_with("RAISE EXCEPTION 'forced' USING ERRCODE = '40001';")
        .await;
    let outcome = seat
        .run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await;
    assert!(
        matches!(outcome, Err(TableError::Unavailable { .. })),
        "{outcome:?}"
    );
    assert_eq!(seat.forced_calls().await, 1);
    assert_eq!(seat.orders("true").await, 0);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_statement_past_the_timeout_is_unavailable() {
    let mut seat = seat!();
    seat.fail_orders_with("PERFORM pg_sleep(3);").await;
    let bounds = Bounds {
        statement_timeout_ms: 200,
        ..Bounds::default()
    };
    let outcome = seat
        .run_with(&bounds, &insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await;
    assert!(
        matches!(outcome, Err(TableError::Unavailable { .. })),
        "{outcome:?}"
    );
    assert_eq!(seat.orders("true").await, 0);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_write_without_a_key_skips_the_request_table() {
    let mut seat = seat!();
    let before = seat
        .count("SELECT count(*) FROM stair_meta.table_api_request")
        .await;
    seat.run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await
        .expect("insert");
    let after = seat
        .count("SELECT count(*) FROM stair_meta.table_api_request")
        .await;
    assert_eq!(before, after);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_key_without_a_unique_index_and_a_repeated_key_row_are_refused() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let seat = Seat::new(DIRECT_ENV, &url).await;

    let mut loose = (*seat.table).clone();
    if let TableShape::Operational { relation, .. } = &mut loose.shape {
        relation.table = "loose".into();
    }
    loose
        .columns
        .retain(|decl| decl.name.as_str() != "sku" && decl.name.as_str() != "parent_id");
    let outcome = write_operational(
        &seat.orgs,
        &Bounds::default(),
        &loose,
        &insert(vec![row(1, 1)], OnDuplicate::Merge, None),
    )
    .await;
    assert_eq!(
        outcome,
        Err(TableError::NotSupported {
            what: Unsupported::Excluded
        })
    );

    let twice = insert(vec![row(1, 1), row(1, 2)], OnDuplicate::Merge, None);
    assert_eq!(
        seat.run(&twice).await,
        Err(TableError::InvalidRecord {
            row: None,
            reason: RecordFault::BodyShape
        })
    );
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_panic_before_commit_is_unavailable_and_commits_nothing() {
    let mut seat = seat!();
    panic_hook::arm(Point::BeforeCommit);
    let outcome = seat
        .run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await;
    assert!(
        matches!(outcome, Err(TableError::Unavailable { .. })),
        "{outcome:?}"
    );
    assert_eq!(seat.orders("true").await, 0);
    seat.run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await
        .expect("the next request is served");
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn a_panic_after_commit_is_outcome_unknown() {
    let mut seat = seat!();
    panic_hook::arm(Point::AfterCommit);
    let outcome = seat
        .run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await;
    assert_eq!(outcome, Err(TableError::OutcomeUnknown));
    assert_eq!(seat.orders("true").await, 1);
    seat.run(&insert(vec![row(2, 2)], OnDuplicate::Fail, None))
        .await
        .expect("the next request is served");
    seat.drop_schema().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn pooler_in_transaction_mode_serves_concurrent_keyed_writes() {
    let (Some(direct), Some(_)) = (url_of(DIRECT_ENV), url_of(POOLER_ENV)) else {
        return;
    };
    let mut seat = Seat::new(POOLER_ENV, &direct).await;
    let mut tasks = Vec::new();
    for id in 0..200_i64 {
        let orgs = Arc::clone(&seat.orgs);
        let table = Arc::clone(&seat.table);
        let key = seat.key(&format!("pool-{id}"));
        tasks.push(tokio::spawn(async move {
            let request = insert(vec![row(id, id)], OnDuplicate::Fail, Some(&key));
            write_operational(&orgs, &Bounds::default(), &table, &request).await
        }));
    }
    let mut failures = Vec::new();
    for task in tasks {
        if let Err(error) = task.await.expect("task") {
            failures.push(error);
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
    assert_eq!(seat.orders("true").await, 200);
    seat.drop_schema().await;
}

struct LakeSeat {
    orgs: Arc<OrgDatabases>,
    table: ResolvedTable,
    admin: PgSession,
    schema: String,
    log: MemLog,
    stream: StreamId,
    api_role: String,
}

impl LakeSeat {
    async fn new(url: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let tag = format!(
            "t7.{}.{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        let schema = tag.replace('.', "_");
        let mut admin = connect(url).await;
        let log = MemLog::new(2);
        let stream = log.create_stream(&tag);
        let writer = format!("sink-{tag}");
        for sql in [
            format!("CREATE SCHEMA {schema}"),
            format!("CREATE TABLE {schema}.items (id bigint PRIMARY KEY, qty bigint)"),
        ] {
            admin.execute(&sql).await.expect("setup");
        }
        let (secret, api_role) = install_api_role(&mut admin, &schema, url).await;
        let table = ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("items"),
            physical: PhysicalTableId::new(tag),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: vec![column("id"), column("qty")],
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Lake {
                producer: LakeProducer::KafkaTopic,
                stream: stream.clone(),
                sink_writer: WriterId::new(writer),
                layout: stair_codec::LakeLayout::new(stair_codec::LayoutSpec {
                    table: stair_codec::TableId([0; 16]),
                    revision: stair_codec::Revision::new(1).unwrap(),
                    stream: Default::default(),
                    columns: vec![],
                    key: vec![],
                    record_id_inputs: vec![],
                })
                .unwrap(),
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new(secret),
            kafka_secret_ref: None,
        };
        Self {
            orgs: Arc::new(OrgDatabases::new(
                SecretSource::from_env(),
                AuthMode::Enforce,
            )),
            table,
            admin,
            schema,
            log,
            stream,
            api_role,
        }
    }

    async fn put_item(&mut self, id: i64, qty: i64) {
        let sql = format!(
            "INSERT INTO {}.items (id, qty) VALUES ({id}, {qty})",
            self.schema
        );
        self.admin.execute(&sql).await.expect("item");
    }

    async fn append_one(&self) -> (Partition, stair_log::Position) {
        let results = self
            .log
            .append(
                &self.stream,
                &[LogRecord {
                    key: bytes::Bytes::from_static(b"k"),
                    value: Some(bytes::Bytes::from_static(b"v")),
                }],
            )
            .await;
        let appended = results[0].as_ref().expect("append");
        (appended.partition, appended.next.clone())
    }

    async fn read(
        &self,
        bounds: &Bounds,
        id: i64,
        token: Option<String>,
    ) -> Result<stair_table::ReadReply, TableError> {
        let org = OrgId::new("acme");
        let request = ReadRequest {
            org: org.clone(),
            principal: Principal::org(&org),
            table: TableName::new("items"),
            query: Query {
                filter: vec![leaf("id", id)],
                select: None,
                order: Vec::new(),
                page: Page {
                    offset: 0,
                    limit: None,
                },
                on_conflict: None,
            },
            count: false,
            expect_one: false,
            token,
            schema_revision: None,
        };
        read_table(&self.orgs, bounds, &self.table, &request, LogFormat::MEM_1).await
    }

    async fn drop_schema(mut self) {
        self.orgs = Arc::new(OrgDatabases::new(
            SecretSource::from_env(),
            AuthMode::Enforce,
        ));
        let sql = format!("DROP SCHEMA {} CASCADE", self.schema);
        let _ = self.admin.execute(&sql).await;
        let _ = self
            .admin
            .execute(&format!("DROP ROLE IF EXISTS {}", self.api_role))
            .await;
    }
}

macro_rules! lake_seat {
    () => {{
        let Some(url) = url_of(DIRECT_ENV) else {
            return;
        };
        LakeSeat::new(&url).await
    }};
}

async fn page_of(ops: &Seat, limit: Option<u64>, offset: u64) -> stair_table::ReadReply {
    let org = OrgId::new("acme");
    let request = ReadRequest {
        org: org.clone(),
        principal: Principal::org(&org),
        table: TableName::new("orders"),
        query: Query {
            page: Page { offset, limit },
            ..Query::empty()
        },
        count: false,
        expect_one: false,
        token: None,
        schema_revision: None,
    };
    read_table(
        &ops.orgs,
        &Bounds::default(),
        &ops.table,
        &request,
        LogFormat::MEM_1,
    )
    .await
    .expect("page")
}

/// D-CT70: one row past the page proves "more"; an unordered read pages by key.
#[tokio::test]
#[ignore]
async fn a_read_cut_at_its_bound_says_more_and_default_order_pages_without_overlap() {
    let ops = seat!();
    // Reverse insert order: only a key sort puts ids 1.. first.
    let rows: Vec<Row> = (1..=1000).rev().map(|id| row(id, id)).collect();
    ops.run(&insert(rows, OnDuplicate::Fail, None))
        .await
        .expect("1000 rows");

    let full = page_of(&ops, None, 0).await;
    assert_eq!((full.rows, full.more), (1000, false), "1000 rows fit");

    ops.run(&insert(vec![row(1001, 1001)], OnDuplicate::Fail, None))
        .await
        .expect("1001st row");
    let cut = page_of(&ops, None, 0).await;
    assert_eq!(
        (cut.rows, cut.more),
        (1000, true),
        "1001 rows cut at max_rows"
    );
    assert!(cut.body.starts_with(r#"[{"id":1,"#), "{}", &cut.body[..40]);
    assert!(
        cut.body.contains(r#"{"id":1000,"qty":1000,"#),
        "extra row leaked"
    );

    let none = page_of(&ops, Some(0), 0).await;
    assert_eq!((none.rows, none.more, none.body.as_str()), (0, false, "[]"));

    let first = page_of(&ops, Some(500), 0).await;
    let second = page_of(&ops, Some(500), first.offset + first.rows).await;
    assert_eq!((first.rows, first.more), (500, true));
    assert_eq!((second.rows, second.more), (500, true), "501 rows remain");
    assert!(first.body.contains(r#"{"id":500,"qty":500,"#));
    assert!(
        !first.body.contains(r#""id":501,"#),
        "page 1 leaked its extra row"
    );
    assert!(
        !cut.body.contains(r#""id":1001,"#),
        "cut page leaked its extra row"
    );
    assert!(
        second.body.starts_with(r#"[{"id":501,"#),
        "page 2 repeats or skips"
    );
    assert!(second.body.contains(r#"{"id":1000,"qty":1000,"#));
    let last = page_of(&ops, Some(500), 1000).await;
    assert_eq!((last.rows, last.more), (1, false));
    ops.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn v59_a_token_ahead_of_the_sink_reads_at_once_with_the_applied_rows() {
    let mut seat = lake_seat!();
    let (partition, next) = seat.append_one().await;
    seat.put_item(1, 9).await;
    let mut token = PositionToken::for_table(seat.table.physical.clone(), LogFormat::MEM_1);
    token.raise(&seat.stream, partition, next).unwrap();
    let started = Instant::now();
    let reply = seat
        .read(&Bounds::default(), 1, Some(token.encode()))
        .await
        .expect("read");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "read waited {:?}",
        started.elapsed()
    );
    assert_eq!(reply.rows, 1);
    seat.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn v27_lake_read_returns_the_request_token_stale_token_and_max_rows() {
    let mut seat = lake_seat!();
    let (partition, next) = seat.append_one().await;
    seat.put_item(1, 9).await;
    let mut token = PositionToken::for_table(seat.table.physical.clone(), LogFormat::MEM_1);
    token.raise(&seat.stream, partition, next).unwrap();
    let sent = token.encode();
    let reply = seat
        .read(&Bounds::default(), 1, Some(sent.clone()))
        .await
        .expect("read");
    assert_eq!(reply.token, sent);
    let none = seat.read(&Bounds::default(), 1, None).await.expect("none");
    assert_eq!(
        none.token,
        PositionToken::for_table(seat.table.physical.clone(), LogFormat::MEM_1).encode()
    );
    let foreign = PositionToken::for_table(PhysicalTableId::new("other"), LogFormat::MEM_1);
    assert_eq!(
        seat.read(&Bounds::default(), 1, Some(foreign.encode()))
            .await
            .expect_err("foreign"),
        TableError::StaleToken
    );
    seat.drop_schema().await;

    let ops = seat!();
    for id in 1..=5 {
        ops.run(&insert(vec![row(id, id)], OnDuplicate::Fail, None))
            .await
            .expect("row");
    }
    let org = OrgId::new("acme");
    let request = ReadRequest {
        org: org.clone(),
        principal: Principal::org(&org),
        table: TableName::new("orders"),
        query: Query::empty(),
        count: false,
        expect_one: false,
        token: None,
        schema_revision: None,
    };
    let truncated = read_table(
        &ops.orgs,
        &Bounds {
            max_rows: 2,
            ..Bounds::default()
        },
        &ops.table,
        &request,
        LogFormat::MEM_1,
    )
    .await
    .expect("page");
    assert_eq!(truncated.rows, 2);
    ops.drop_schema().await;
}

#[tokio::test]
#[ignore]
async fn v65_role_rule_refuses_bypassrls_superuser_and_owner() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let mut seat = Seat::new(DIRECT_ENV, &url).await;
    seat.run(&insert(vec![row(1, 1)], OnDuplicate::Fail, None))
        .await
        .expect("good role");

    let schema = seat.schema.clone();
    let db = PgConfig::from_url(&url).expect("url").database;
    let bypass = format!("v65b_{schema}");
    let superuser = format!("v65s_{schema}");
    let owner = format!("v65o_{schema}");
    let password = format!("pw_{schema}");

    seat.admin
        .execute(&format!(
            "CREATE ROLE {bypass} LOGIN PASSWORD '{password}' \
             NOSUPERUSER NOCREATEDB NOCREATEROLE BYPASSRLS"
        ))
        .await
        .expect("bypassrls");
    seat.admin
        .execute(&format!(
            "CREATE ROLE {superuser} LOGIN PASSWORD '{password}' SUPERUSER"
        ))
        .await
        .expect("superuser");
    seat.admin
        .execute(&format!(
            "CREATE ROLE {owner} LOGIN PASSWORD '{password}' \
             NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
        ))
        .await
        .expect("owner");
    for role in [&bypass, &superuser, &owner] {
        seat.admin
            .execute(&format!("GRANT CONNECT ON DATABASE {db} TO {role}"))
            .await
            .expect("connect");
        seat.admin
            .execute(&format!("GRANT USAGE ON SCHEMA {schema} TO {role}"))
            .await
            .expect("usage");
        seat.admin
            .execute(&format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO {role}"
            ))
            .await
            .expect("dml");
    }
    seat.admin
        .execute(&format!("ALTER TABLE {schema}.orders OWNER TO {owner}"))
        .await
        .expect("reown");

    let secret_bypass = format!("STAIR_TABLE_API_{bypass}");
    let secret_super = format!("STAIR_TABLE_API_{superuser}");
    let secret_owner = format!("STAIR_TABLE_API_{owner}");
    set_secret(&secret_bypass, &url_for_role(&url, &bypass, &password));
    set_secret(&secret_super, &url_for_role(&url, &superuser, &password));
    set_secret(&secret_owner, &url_for_role(&url, &owner, &password));

    for (secret, label) in [
        (secret_bypass.as_str(), "bypassrls"),
        (secret_super.as_str(), "superuser"),
        (secret_owner.as_str(), "owner"),
    ] {
        let error = match session_as(seat.table.as_ref(), secret, AuthMode::Enforce).await {
            Err(error) => error,
            Ok(_) => panic!("{label} served under enforce"),
        };
        assert!(
            matches!(error, TableError::Unavailable { .. }),
            "{label}: {error:?}"
        );
        let (logs, session) =
            capture_warns(session_as(seat.table.as_ref(), secret, AuthMode::Off)).await;
        assert!(session.is_ok(), "{label} refused under off");
        assert_eq!(
            logs.matches("table api role").count(),
            1,
            "{label}: one WARN naming the rule: {logs}"
        );
    }

    let good = format!("STAIR_TABLE_API_{}", seat.schema);
    let (logs, session) =
        capture_warns(session_as(seat.table.as_ref(), &good, AuthMode::Off)).await;
    assert!(session.is_ok(), "good role refused under off");
    assert!(logs.is_empty(), "good role logged a WARN: {logs}");

    seat.drop_schema().await;
    let mut admin = connect(&url).await;
    for role in [bypass, superuser, owner] {
        let _ = admin.execute(&format!("DROP ROLE IF EXISTS {role}")).await;
    }
}

/// OP-S1: the SQL controller step 5 runs (`render_operational_relation`), as a seat with no
/// other grant. Every Table API call works on exactly those grants, and the retirement cut's
/// revoke leaves reads and refuses writes.
#[tokio::test]
#[ignore]
async fn a_step_5_relation_serves_every_table_api_call_and_the_cut_leaves_only_reads() {
    use stair_bridge::provision::{
        ColumnDdl, OrgRoles, PgRelation as RelationName, audit_operational_relation,
        render_operational_relation, render_operational_revoke,
    };
    use stair_bridge::{LogicalType, ObjectName, PgSchema};

    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    static N: AtomicU64 = AtomicU64::new(0);
    let schema = format!(
        "s5_{}_{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    );
    let role = format!("tap_{schema}");
    let secret = format!("STAIR_TABLE_API_{schema}");
    let mut admin = connect(&url).await;
    let _ = admin.execute(&format!("DROP ROLE IF EXISTS {role}")).await;
    for sql in [
        format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'pw' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
        ),
        format!("CREATE SCHEMA {schema}"),
        format!(
            "GRANT CONNECT ON DATABASE {} TO {role}",
            PgConfig::from_url(&url).expect("url").database
        ),
    ] {
        admin.execute(&sql).await.expect("setup");
    }
    admin
        .ensure_table_api_request()
        .await
        .expect("table_api_request");
    // The grants controller step 3 and 4 give the Table API role on `stair_meta`.
    for sql in [
        format!("GRANT USAGE ON SCHEMA stair_meta TO {role}"),
        format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO {role}"),
    ] {
        admin.execute(&sql).await.expect("meta grant");
    }
    set_secret(&secret, &url_for_role(&url, &role, "pw"));

    let roles = OrgRoles {
        owner: "postgres".to_owned(),
        writer: "s5_unused_writer".to_owned(),
        table_api: role.clone(),
    };
    let relation = RelationName {
        schema: PgSchema::new(&schema).expect("schema"),
        table: ObjectName::new("ledger"),
    };
    let columns = [
        ColumnDdl {
            name: stair_bridge::ColumnName::new("id"),
            ty: LogicalType::BigInt,
            nullable: false,
        },
        ColumnDdl {
            name: stair_bridge::ColumnName::new("qty"),
            ty: LogicalType::BigInt,
            nullable: true,
        },
    ];
    let key = [stair_bridge::ColumnName::new("id")];
    for stmt in render_operational_relation(&relation, &columns, &key, &roles).expect("render") {
        admin.execute_statement(&stmt).await.expect("step 5 ddl");
    }
    let audit = admin
        .query_row_text(&audit_operational_relation(
            &relation, &columns, &key, &roles,
        ))
        .await
        .expect("audit");
    assert_eq!(audit.first().cloned().flatten().as_deref(), Some(""));

    let table = ResolvedTable {
        engine_owned: false,
        org: OrgId::new("acme"),
        name: TableName::new("orders"),
        physical: PhysicalTableId::new(schema.clone()),
        table_id: [0; 16],
        definition_version: 1,
        schema_revision: 1,
        columns: vec![column("id"), column("qty")],
        key: vec![ColumnName::new("id")],
        write_mode: WriteMode::Upsert,
        barrier_open: false,
        read_only: false,
        shape: TableShape::Operational {
            relation: PgRelation {
                schema: schema.clone(),
                table: "ledger".into(),
            },
            mirrored: false,
            synced: false,
        },
        catalog_revision: 1,
        org_db_secret_ref: SecretRef::new(secret),
        kafka_secret_ref: None,
    };
    let orgs = OrgDatabases::new(SecretSource::from_env(), AuthMode::Enforce);
    let bounds = Bounds::default();
    let key_text = format!("{schema}-k");

    let first = write_operational(
        &orgs,
        &bounds,
        &table,
        &insert(vec![row(1, 5)], OnDuplicate::Fail, Some(&key_text)),
    )
    .await
    .expect("POST");
    let replay = write_operational(
        &orgs,
        &bounds,
        &table,
        &insert(vec![row(1, 5)], OnDuplicate::Fail, Some(&key_text)),
    )
    .await
    .expect("POST replay");
    let patched = write_operational(
        &orgs,
        &bounds,
        &table,
        &update(filter(vec![leaf("id", 1)]), 9, None),
    )
    .await
    .expect("PATCH");

    assert_eq!((first.rows, replay.rows, patched.rows), (1, 1, 1));
    assert_eq!(
        admin
            .query_i64(&format!(
                "SELECT count(*) FROM {schema}.ledger WHERE qty = 9"
            ))
            .await
            .expect("count"),
        1,
        "the keyed retry changed one row"
    );
    let org = OrgId::new("acme");
    let read = ReadRequest {
        org: org.clone(),
        principal: Principal::org(&org),
        table: TableName::new("orders"),
        query: Query::empty(),
        count: false,
        expect_one: false,
        token: None,
        schema_revision: None,
    };
    let page = read_table(&orgs, &bounds, &table, &read, LogFormat::MEM_1)
        .await
        .expect("GET");
    assert_eq!(page.rows, 1);
    let gone = request(
        WriteOp::Delete {
            filter: filter(vec![leaf("id", 1)]),
        },
        None,
    );
    assert_eq!(
        write_operational(&orgs, &bounds, &table, &gone)
            .await
            .expect("DELETE")
            .rows,
        1
    );

    // The retirement cut: INSERT, UPDATE and DELETE leave the Table API role.
    admin
        .execute_statement(&render_operational_revoke(&relation, &roles).expect("revoke"))
        .await
        .expect("cut");
    let write = write_operational(
        &orgs,
        &bounds,
        &table,
        &insert(vec![row(2, 1)], OnDuplicate::Fail, None),
    )
    .await;
    let read = read_table(&orgs, &bounds, &table, &read, LogFormat::MEM_1).await;
    let mut retired = table.clone();
    retired.read_only = true;
    let refused = write_operational(
        &orgs,
        &bounds,
        &retired,
        &insert(vec![row(2, 1)], OnDuplicate::Fail, None),
    )
    .await;

    assert_eq!(write.err(), Some(TableError::Unauthorized));
    assert_eq!(read.expect("reads survive the cut").rows, 0);
    assert_eq!(refused.err(), Some(TableError::Retired));

    let _ = admin
        .execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await;
    let _ = admin.execute(&format!("DROP ROLE IF EXISTS {role}")).await;
}

// P12.48 ST6, PD8: only a few writes may wait for a synced table. The holder takes the lock
// of a merge, `EXCLUSIVE`, and lets reads pass as a merge does.

/// A caller that the open gate knows with `role`.
fn caller(role: TokenRole) -> Principal {
    Principal {
        token_role: Some(role),
        ..Principal::org(&OrgId::new("acme"))
    }
}

/// Org databases with `sessions` sessions for an org, a quarter of which may wait.
fn orgs_with(sessions: usize) -> Arc<OrgDatabases> {
    let sessions = NonZeroUsize::new(sessions).expect("sessions");
    Arc::new(
        OrgDatabases::new(SecretSource::from_env(), AuthMode::Enforce)
            .with_sessions_per_org(sessions),
    )
}

/// The relation `name` of the seat's schema with the column `id` and those of `others`, as a
/// table that a pipeline syncs when `synced` says so.
fn table_on(seat: &Seat, name: &str, others: &[&str], synced: bool) -> Arc<ResolvedTable> {
    let mut table = seat.table.as_ref().clone();
    table.columns = ["id"].iter().chain(others).map(|c| column(c)).collect();
    table.shape = TableShape::Operational {
        relation: PgRelation {
            schema: seat.schema.clone(),
            table: name.into(),
        },
        mirrored: false,
        synced,
    };
    Arc::new(table)
}

/// Holds `relation` as a merge does, until [`release`].
async fn hold(url: &str, relation: &str) -> PgSession {
    let mut holder = connect(url).await;
    holder.execute("BEGIN").await.expect("begin");
    holder
        .execute(&format!("LOCK TABLE {relation} IN EXCLUSIVE MODE"))
        .await
        .expect("lock");
    holder
}

async fn release(mut holder: PgSession) {
    holder.execute("ROLLBACK").await.expect("let go");
}

/// Returns when `sql` counts `expected`.
async fn until(admin: &mut PgSession, sql: &str, expected: i64) {
    for _ in 0..200 {
        if admin.query_i64(sql).await.expect(sql) == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never {expected}: {sql}");
}

/// Returns when `count` sessions wait for a lock of `relation`.
async fn until_waiting(admin: &mut PgSession, relation: &str, count: i64) {
    let sql = format!(
        "SELECT count(*) FROM pg_catalog.pg_locks l \
         JOIN pg_catalog.pg_database d ON d.oid = l.database AND d.datname = current_database() \
         WHERE l.relation = '{relation}'::regclass AND NOT l.granted"
    );
    until(admin, &sql, count).await;
}

type Writes = JoinSet<(i64, Result<u64, TableError>)>;

/// Inserts `row` in a task of its own, as a writer. The task answers `id` and the rows written.
fn spawn_insert(
    writes: &mut Writes,
    orgs: &Arc<OrgDatabases>,
    table: &Arc<ResolvedTable>,
    (id, row): (i64, Row),
    key: Option<String>,
) {
    let (orgs, table) = (Arc::clone(orgs), Arc::clone(table));
    let mut request = insert(vec![row], OnDuplicate::Fail, key.as_deref());
    request.principal = caller(TokenRole::Writer);
    writes.spawn(async move {
        let written = write_operational(&orgs, &Bounds::default(), &table, &request).await;
        (id, written.map(|reply| reply.rows))
    });
}

async fn next(writes: &mut Writes) -> (i64, Result<u64, TableError>) {
    writes
        .join_next()
        .await
        .expect("a write")
        .expect("no panic")
}

fn told_to_try_again() -> TableError {
    TableError::Unavailable {
        retry_after: Bounds::default().unavailable_retry_after,
    }
}

/// V11, C18, C43: 8 sessions and 2 places, while a session holds the table.
#[tokio::test]
#[ignore]
async fn waiting_place_two_writes_wait_and_the_others_are_told_to_try_again() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let mut seat = Seat::new(DIRECT_ENV, &url).await;
    let orgs = orgs_with(8);
    let orders = format!("{}.orders", seat.schema);
    let table = table_on(&seat, "orders", &["qty"], true);
    let holder = hold(&url, &orders).await;

    let mut writes = JoinSet::new();
    let started = Instant::now();
    for id in 1..=8 {
        let key = Some(seat.key(&id.to_string()));
        spawn_insert(&mut writes, &orgs, &table, (id, row(id, id)), key);
    }
    let mut refused = Vec::new();
    for _ in 0..6 {
        let (id, written) = next(&mut writes).await;
        assert_eq!(written, Err(told_to_try_again()), "write {id}");
        refused.push(id);
    }
    // At once, and not after the statement limit that ends a wait.
    assert!(started.elapsed() < Duration::from_secs(3));
    until_waiting(&mut seat.admin, &orders, 2).await;

    // Reads of another table go on: the two that wait hold two of the eight sessions.
    let request = ReadRequest {
        org: OrgId::new("acme"),
        principal: caller(TokenRole::Reader),
        table: TableName::new("parents"),
        query: Query::empty(),
        count: false,
        expect_one: false,
        token: None,
        schema_revision: None,
    };
    let parents = table_on(&seat, "parents", &[], false);
    let started = Instant::now();
    read_table(
        &orgs,
        &Bounds::default(),
        &parents,
        &request,
        LogFormat::MEM_1,
    )
    .await
    .expect("read");
    assert!(started.elapsed() < Duration::from_secs(1));

    release(holder).await;
    for _ in 0..2 {
        let (id, written) = next(&mut writes).await;
        assert_eq!(written, Ok(1), "write {id} waited and landed");
    }
    assert_eq!(seat.orders("true").await, 2);
    for id in refused {
        assert_eq!(seat.key_rows(&seat.key(&id.to_string())).await, 0, "{id}");
    }
    seat.drop_schema().await;
}

/// PD8: a write gives its place back when it has the lock, not when it commits. Two
/// sessions have one place, the least there is.
#[tokio::test]
#[ignore]
async fn waiting_place_is_given_back_when_the_lock_is_there() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let mut seat = Seat::new(DIRECT_ENV, &url).await;
    // Every insert into `orders` then runs for 2 s with its lock.
    seat.fail_orders_with("PERFORM pg_sleep(2);").await;
    let orgs = orgs_with(2);
    let orders = format!("{}.orders", seat.schema);
    let parents = format!("{}.parents", seat.schema);
    let on_orders = table_on(&seat, "orders", &["qty"], true);
    let on_parents = table_on(&seat, "parents", &[], true);
    let orders_held = hold(&url, &orders).await;
    let parents_held = hold(&url, &parents).await;

    let mut writes = JoinSet::new();
    spawn_insert(&mut writes, &orgs, &on_orders, (1, row(1, 1)), None);
    until_waiting(&mut seat.admin, &orders, 1).await;
    spawn_insert(&mut writes, &orgs, &on_orders, (2, row(2, 2)), None);
    assert_eq!(next(&mut writes).await, (2, Err(told_to_try_again())));

    release(orders_held).await;
    let sleeps = format!(
        "SELECT count(*) FROM pg_catalog.pg_stat_activity \
         WHERE wait_event = 'PgSleep' AND usename = '{}'",
        seat.api_role
    );
    until(&mut seat.admin, &sleeps, 1).await;
    let parent = Row::new(vec![("id".into(), Scalar::Number("5".into()))]);
    spawn_insert(&mut writes, &orgs, &on_parents, (5, parent), None);
    until_waiting(&mut seat.admin, &parents, 1).await;

    release(parents_held).await;
    for _ in 0..2 {
        let (id, written) = next(&mut writes).await;
        assert_eq!(written, Ok(1), "write {id}");
    }
    seat.drop_schema().await;
}

/// V11: the rights check comes before the lock, so a caller with no right takes no place.
#[tokio::test]
#[ignore]
async fn waiting_place_a_caller_with_no_right_is_refused_and_takes_none() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let mut seat = Seat::new(DIRECT_ENV, &url).await;
    let orgs = orgs_with(8);
    let orders = format!("{}.orders", seat.schema);
    let table = table_on(&seat, "orders", &["qty"], true);
    let holder = hold(&url, &orders).await;
    let mut request = insert(vec![row(9, 9)], OnDuplicate::Fail, None);
    request.principal = caller(TokenRole::Reader);
    let refused = async || write_operational(&orgs, &Bounds::default(), &table, &request).await;

    // With both places free: a lock asked first would take one and wait.
    let started = Instant::now();
    assert_eq!(refused().await.err(), Some(TableError::Unauthorized));
    assert!(started.elapsed() < Duration::from_secs(1));
    let mut writes = JoinSet::new();
    for id in 1..=2 {
        spawn_insert(&mut writes, &orgs, &table, (id, row(id, id)), None);
    }
    until_waiting(&mut seat.admin, &orders, 2).await;
    // With none free: the answer is still about the right.
    assert_eq!(refused().await.err(), Some(TableError::Unauthorized));

    release(holder).await;
    for _ in 0..2 {
        assert_eq!(next(&mut writes).await.1, Ok(1));
    }
    assert_eq!(seat.orders("true").await, 2);
    seat.drop_schema().await;
}

/// C18: a write that waited too long fails as a slow statement does.
#[tokio::test]
#[ignore]
async fn waiting_place_a_wait_past_the_statement_limit_is_unavailable() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let mut seat = Seat::new(DIRECT_ENV, &url).await;
    let orgs = orgs_with(4);
    let orders = format!("{}.orders", seat.schema);
    let table = table_on(&seat, "orders", &["qty"], true);
    let holder = hold(&url, &orders).await;
    let mut request = insert(vec![row(1, 1)], OnDuplicate::Fail, None);
    request.principal = caller(TokenRole::Writer);
    let bounds = Bounds {
        statement_timeout_ms: 300,
        ..Bounds::default()
    };

    let started = Instant::now();
    let written = write_operational(&orgs, &bounds, &table, &request).await;
    assert_eq!(written.err(), Some(told_to_try_again()));
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(seat.orders("true").await, 0);

    // The one place is free again.
    let mut writes = JoinSet::new();
    spawn_insert(&mut writes, &orgs, &table, (2, row(2, 2)), None);
    until_waiting(&mut seat.admin, &orders, 1).await;
    release(holder).await;
    assert_eq!(next(&mut writes).await, (2, Ok(1)));
    seat.drop_schema().await;
}

/// A table that no pipeline syncs takes the path of today: every write waits.
#[tokio::test]
#[ignore]
async fn waiting_place_a_table_that_is_not_synced_waits_as_today() {
    let Some(url) = url_of(DIRECT_ENV) else {
        return;
    };
    let mut seat = Seat::new(DIRECT_ENV, &url).await;
    let orgs = orgs_with(4);
    let orders = format!("{}.orders", seat.schema);
    let table = table_on(&seat, "orders", &["qty"], false);
    let holder = hold(&url, &orders).await;

    let mut writes = JoinSet::new();
    for id in 1..=3 {
        spawn_insert(&mut writes, &orgs, &table, (id, row(id, id)), None);
    }
    until_waiting(&mut seat.admin, &orders, 3).await;
    release(holder).await;
    for _ in 0..3 {
        assert_eq!(next(&mut writes).await.1, Ok(1));
    }
    seat.drop_schema().await;
}
