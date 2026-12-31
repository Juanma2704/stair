// SPDX-License-Identifier: Apache-2.0
//! P13.13 tickets 3 and 4: a real `postgres_fdw` in front of the Lake front. Ticket 3's tests
//! put a fake front engine behind it that answers fixed rows (V16, E5, T14, T15). Ticket 4's
//! put the real `TableService` there, over a fake Lake engine (V13, V14, V15). Postgres 16
//! sends a cancel request without TLS and 17 with it, so V15 takes a run on each.
//!
//! `SERVING_POSTGRES_URL` is a superuser of a disposable Postgres 16 or 17 that can connect back
//! to this process: the front listens on every interface, and the server reaches it at the
//! address this process connects from.
//!
//! ```text
//! cargo test -p stair-table-api --test live_lake_front -- --ignored --test-threads=1
//! ```
//!
//! Without the database a test panics `blocked`: it is not a pass.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use async_trait::async_trait;
use pgwire::tokio::tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use pgwire::tokio::tokio_rustls::rustls::pki_types::{
    CertificateDer, PrivatePkcs8KeyDer, ServerName, UnixTime,
};
use pgwire::tokio::tokio_rustls::rustls::{self, DigitallySignedStruct, SignatureScheme};
use pgwire::tokio::tokio_rustls::{TlsAcceptor, TlsConnector};
use stair_bridge::app_login::{self, FrontAddress};
use stair_bridge::provision::ColumnDdl;
use stair_bridge::{
    ColumnName, LakeTableRef, LogicalType, ObjectName, PgConfig, PgSession, Secret, SecretSource,
};
use stair_codec::WriteMode;
use stair_log::MemLog;
use stair_table::{
    AnswerRoom, AuthMode, Bounds, FrontQuery, LakeColumnInfo, LakeEngine, LakePage, LakeSelect,
    LogFormat, OrgDatabases, OrgId, Page, PhysicalTableId, ResolvedTable, SecretRef,
    TableDirectory, TableError, TableName, TableService, TableShape, TableSummary,
};
use stair_table_api::lake_front::{Answer, FrontEngine, FrontTokens, LakeFront, Refusal};
use stair_table_api::logs::SharedLog;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};
use tokio_util::sync::CancellationToken;

const ORG: &str = "p1313-front-org";
const TOKEN: &str = "p1313TokenOne";
const NEXT_TOKEN: &str = "p1313TokenTwo";
const MANY_ROWS: i64 = 2_500;
/// Asks Postgres for TLS: a length of 8 and the code 80877103.
const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];

/// The project's token as the Table API holds it, and as the controller has it.
struct Tokens {
    held: Mutex<String>,
    current: Mutex<String>,
}

impl Tokens {
    fn of(token: &Mutex<String>, org: &OrgId) -> Option<Secret<String>> {
        (org.as_str() == ORG).then(|| Secret::new(token.lock().expect("lock").clone()))
    }
}

#[async_trait]
impl FrontTokens for Tokens {
    async fn held(&self, org: &OrgId) -> Option<Secret<String>> {
        Self::of(&self.held, org)
    }

    async fn current(&self, org: &OrgId) -> Option<Secret<String>> {
        Self::of(&self.current, org)
    }
}

/// Fixed rows for `typed` and `many`, and no other table.
#[derive(Default)]
struct Fixed {
    asked: Mutex<Vec<(String, Vec<Option<String>>)>>,
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Answer {
    let batch = RecordBatch::try_from_iter_with_nullable(
        columns.into_iter().map(|(name, array)| (name, array, true)),
    )
    .expect("batch");
    Answer {
        schema: batch.schema(),
        batches: vec![batch],
        rest: None,
    }
}

fn typed() -> Answer {
    let times = vec![1_700_000_000_000_001_i64, -1];
    batch(vec![
        ("i", Arc::new(Int32Array::from(vec![i32::MIN, 7]))),
        (
            "big",
            Arc::new(Int64Array::from(vec![Some(i64::MAX), None])),
        ),
        (
            "d",
            Arc::new(Float64Array::from(vec![f64::NAN, f64::NEG_INFINITY])),
        ),
        ("b", Arc::new(BooleanArray::from(vec![true, false]))),
        ("t", Arc::new(StringArray::from(vec!["İ ß % _ \\", ""]))),
        (
            "at",
            Arc::new(TimestampMicrosecondArray::from(times.clone())),
        ),
        (
            "tz",
            Arc::new(TimestampMicrosecondArray::from(times).with_timezone("UTC")),
        ),
        (
            "by",
            Arc::new(BinaryArray::from(vec![&[0u8, 255][..], &[][..]])),
        ),
    ])
}

#[async_trait]
impl FrontEngine for Fixed {
    async fn answer(
        &self,
        org: &OrgId,
        query: &str,
        params: &[Option<String>],
        _room: &AnswerRoom,
    ) -> Result<Answer, Refusal> {
        assert_eq!(org.as_str(), ORG);
        self.asked
            .lock()
            .expect("lock")
            .push((query.to_owned(), params.to_vec()));
        if query.contains("org.typed") {
            Ok(typed())
        } else if query.contains("org.many") {
            let ids = Int64Array::from_iter_values(0..MANY_ROWS);
            Ok(batch(vec![("id", Arc::new(ids))]))
        } else {
            Err(Refusal::new("42P01", "the Lake has no such table"))
        }
    }

    async fn whole(
        &self,
        _org: &OrgId,
        _rest: &FrontQuery,
        _room: &AnswerRoom,
    ) -> Result<Vec<RecordBatch>, Refusal> {
        Err(Refusal::new("XX000", "no answer of these has a rest"))
    }
}

/// Each label as a materialized view of one `bigint` column `id`.
struct Views;

#[async_trait]
impl TableDirectory for Views {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        Ok(ResolvedTable {
            org: org.clone(),
            name: name.clone(),
            physical: PhysicalTableId::new(name.as_str()),
            table_id: [1; 16],
            definition_version: 1,
            schema_revision: 0,
            columns: Vec::new(),
            key: Vec::new(),
            write_mode: WriteMode::AppendOnly,
            barrier_open: false,
            read_only: true,
            shape: TableShape::View {
                table: LakeTableRef {
                    namespace: "stair_p1313".to_owned(),
                    table: name.as_str().to_owned(),
                },
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("db"),
            kafka_secret_ref: None,
            engine_owned: false,
        })
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
        Ok(Vec::new())
    }
}

/// Rows in `sorted`.
const SORTED_ROWS: i64 = 2_500;

/// The Lake behind a real `TableService`, by the label that a query names:
/// `big` arrives 1 MiB at a time without an end, `forty` counts 40 MiB, `sorted` holds the ids
/// 0 to 2499 in order, and `slow` never answers beyond the first rows of a sorted query.
#[derive(Default)]
struct Lake {
    sent: Mutex<Vec<String>>,
    /// The table changed: the whole of `sorted` no longer begins as its first part did.
    moved: AtomicBool,
    entered: Notify,
    dropped: AtomicUsize,
}

struct Dropped<'a>(&'a AtomicUsize);

impl Drop for Dropped<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl LakeEngine for Lake {
    async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
        Err(TableError::NotFound)
    }

    async fn describe(
        &self,
        _: &OrgId,
        _: &TableName,
    ) -> Result<Option<Vec<LakeColumnInfo>>, TableError> {
        Ok(Some(vec![LakeColumnInfo {
            name: "id".to_owned(),
            data_type: "bigint".to_owned(),
        }]))
    }

    async fn batches(
        &self,
        _: &OrgId,
        query: &FrontQuery,
        room: &AnswerRoom,
    ) -> Result<Vec<RecordBatch>, TableError> {
        let sql = query.sql();
        self.sent.lock().expect("lock").push(sql.to_owned());
        let take = |bytes| {
            room.take(bytes)
                .then_some(())
                .ok_or(TableError::ReadTooLong)
        };
        let ids = if sql.contains("\"big\"") {
            for _ in 0..100 {
                take(1 << 20)?;
            }
            0..1
        } else if sql.contains("\"forty\"") {
            take(40 << 20)?;
            0..1
        } else if sql.contains("\"sorted\"") {
            if sql.contains("LIMIT 1000") {
                0..1_000
            } else if self.moved.load(Ordering::SeqCst) {
                -1..SORTED_ROWS
            } else {
                0..SORTED_ROWS
            }
        } else if sql.contains("LIMIT 1000") {
            0..1_000
        } else {
            let _dropped = Dropped(&self.dropped);
            self.entered.notify_one();
            tokio::time::sleep(Duration::from_secs(60)).await;
            0..1
        };
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
        Ok(vec![
            RecordBatch::try_from_iter([("_1", ids)]).expect("batch"),
        ])
    }
}

/// A project over the real `TableService`, with a foreign table for each label of [`Lake`].
async fn served() -> (Project<TableService>, Arc<Lake>) {
    let lake = Arc::new(Lake::default());
    let service = TableService::new(
        Arc::new(Views),
        Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
        // The front asks no gate: under `enforce` one would fail with no org database.
        Arc::new(OrgDatabases::new(
            SecretSource::from_env(),
            AuthMode::Enforce,
        )),
        Some(Arc::clone(&lake) as Arc<dyn LakeEngine>),
        Bounds {
            // Above the 5 s in which a cancel must drop the read.
            request_timeout: Duration::from_secs(30),
            ..Bounds::default()
        },
        Duration::from_secs(60),
    );
    let id = [link_column("id", LogicalType::BigInt)];
    let tables = ["big", "forty", "sorted", "slow"].map(|name| (name, &id[..]));
    (Project::over(Arc::new(service), &tables).await, lake)
}

/// Waits for `done` for at most the 5 seconds of V15.
async fn within_five_seconds(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !done().await {
        assert!(started.elapsed() < Duration::from_secs(5), "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn config(database: Option<&str>) -> PgConfig {
    let url = std::env::var("SERVING_POSTGRES_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
        .expect("blocked: SERVING_POSTGRES_URL is not set");
    let mut config = PgConfig::from_url(&url).expect("url");
    if let Some(database) = database {
        database.clone_into(&mut config.database);
    }
    config
}

async fn connect(config: &PgConfig) -> Client {
    let mut settings = tokio_postgres::Config::new();
    settings
        .host(&config.host)
        .port(config.port)
        .user(&config.user)
        .password(config.password.expose())
        .dbname(&config.database);
    let (client, connection) = settings.connect(NoTls).await.expect("app sign-in");
    tokio::spawn(connection);
    client
}

/// Every row of `sql` as Postgres text.
async fn rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let messages = client.simple_query(sql).await.expect(sql);
    messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_owned))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// The SQLSTATE and the text, with its detail, of the failure of `sql`.
async fn failure(client: &Client, sql: &str) -> (String, String) {
    let error = client.batch_execute(sql).await.expect_err(sql);
    let error = error.as_db_error().expect("an error of the server");
    let text = format!("{} {}", error.message(), error.detail().unwrap_or_default());
    (error.code().code().to_owned(), text)
}

/// A project's database whose link points at a front of its own.
struct Project<E> {
    database: String,
    app: Client,
    owner: PgSession,
    user: String,
    front: SocketAddr,
    /// This process as the database server reaches it.
    host: String,
    tokens: Arc<Tokens>,
    engine: Arc<E>,
    stop: CancellationToken,
}

fn link_column(name: &str, ty: LogicalType) -> ColumnDdl {
    ColumnDdl {
        name: ColumnName::new(name),
        ty,
        nullable: true,
    }
}

impl Project<Fixed> {
    async fn new() -> Self {
        let columns = [
            link_column("i", LogicalType::Integer),
            link_column("big", LogicalType::BigInt),
            link_column("d", LogicalType::DoublePrecision),
            link_column("b", LogicalType::Boolean),
            link_column("t", LogicalType::Text),
            link_column("at", LogicalType::Timestamp),
            link_column("tz", LogicalType::Timestamptz),
            link_column("by", LogicalType::Bytea),
        ];
        let id = [link_column("id", LogicalType::BigInt)];
        let tables = [("typed", &columns[..]), ("many", &id), ("missing", &id)];
        Self::over(Arc::new(Fixed::default()), &tables).await
    }
}

impl<E: FrontEngine> Project<E> {
    async fn over(engine: Arc<E>, tables: &[(&str, &[ColumnDdl])]) -> Self {
        let tokens = Arc::new(Tokens {
            held: Mutex::new(TOKEN.to_owned()),
            current: Mutex::new(TOKEN.to_owned()),
        });
        let front = LakeFront::new(
            Arc::clone(&engine) as Arc<dyn FrontEngine>,
            Arc::clone(&tokens) as Arc<dyn FrontTokens>,
        )
        .expect("front");
        let listener = TcpListener::bind("0.0.0.0:0").await.expect("listen");
        let port = listener.local_addr().expect("address").port();
        let stop = CancellationToken::new();
        tokio::spawn(front.serve(listener, stop.clone()));

        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let database = format!("p1313_link_{unique}");
        let admin = config(None);
        connect(&admin)
            .await
            .batch_execute(&format!("CREATE DATABASE {database}"))
            .await
            .expect("database");
        let there = config(Some(&database));
        let app = connect(&there).await;
        let seen = rows(&app, "SELECT host(inet_client_addr())").await;
        let host = seen[0][0].clone().unwrap_or_else(|| "127.0.0.1".to_owned());

        let mut owner = there.connect().await.expect("owner");
        let address = FrontAddress {
            host: host.clone(),
            port,
        };
        let org = stair_bridge::OrgId::new(ORG);
        let token = Secret::new(TOKEN.to_owned());
        let mut statements = vec![
            app_login::render_link_extension(),
            app_login::render_link_schema(),
            app_login::render_link_collation(),
            app_login::render_link_server(&address).expect("server"),
            app_login::render_link_mapping(&there.user, &org, &token).expect("mapping"),
        ];
        statements.extend(tables.iter().map(|(name, columns)| {
            app_login::render_foreign_table(&ObjectName::new(*name), columns).expect("table")
        }));
        for statement in statements {
            owner.execute_statement(&statement).await.expect("link");
        }
        app.batch_execute("SET timezone = 'UTC'")
            .await
            .expect("zone");
        Self {
            database,
            app,
            owner,
            user: there.user,
            front: SocketAddr::from(([127, 0, 0, 1], port)),
            host,
            tokens,
            engine,
            stop,
        }
    }

    /// Gives the mapping `token`, which drops the link's connection at the next transaction.
    async fn map(&mut self, token: &str) {
        let token = Secret::new(token.to_owned());
        let alter = app_login::render_alter_link_mapping(&self.user, &token).expect("alter");
        self.owner.execute_statement(&alter).await.expect("map");
    }

    /// Asserts that the front refuses the sign-in of the link.
    async fn assert_refused(&self) {
        let (_, text) = failure(&self.app, "SELECT * FROM stair_link.many").await;
        assert!(text.contains("could not connect"), "{text}");
        assert!(
            text.to_ascii_lowercase()
                .contains("password authentication failed"),
            "{text}"
        );
    }

    async fn drop(self) {
        self.stop.cancel();
        self.owner.close().await;
        drop(self.app);
        connect(&config(None))
            .await
            .batch_execute(&format!("DROP DATABASE {} WITH (FORCE)", self.database))
            .await
            .expect("drop");
    }
}

fn texts(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|cell| cell.map(str::to_owned)).collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_postgres_fdw_reads_each_type_in_portions_with_cursors_and_savepoints() {
    let project = Project::new().await;
    let app = &project.app;

    assert_eq!(
        rows(app, "SELECT * FROM stair_link.typed").await,
        [
            texts(&[
                Some("-2147483648"),
                Some("9223372036854775807"),
                Some("NaN"),
                Some("t"),
                Some("İ ß % _ \\"),
                Some("2023-11-14 22:13:20.000001"),
                Some("2023-11-14 22:13:20.000001+00"),
                Some("\\x00ff"),
            ]),
            texts(&[
                Some("7"),
                None,
                Some("-Infinity"),
                Some("f"),
                Some(""),
                Some("1969-12-31 23:59:59.999999"),
                Some("1969-12-31 23:59:59.999999+00"),
                Some("\\x"),
            ]),
        ]
    );

    // More rows than one FETCH takes.
    let all = rows(app, "SELECT id FROM stair_link.many").await;
    assert_eq!(all.len(), usize::try_from(MANY_ROWS).expect("count"));
    assert_eq!(all[2_499], texts(&[Some("2499")]));

    // Two cursors in one transaction, one opened after a savepoint that is rolled back.
    app.batch_execute(
        "BEGIN; DECLARE a CURSOR FOR SELECT id FROM stair_link.many; FETCH 1 FROM a; \
         SAVEPOINT s; DECLARE b CURSOR FOR SELECT id FROM stair_link.many; FETCH 1 FROM b",
    )
    .await
    .expect("cursors");
    app.batch_execute("ROLLBACK TO SAVEPOINT s")
        .await
        .expect("rollback");
    // A local failure while a remote cursor is open, then a failure of the front.
    let (code, _) = failure(app, "SELECT 1 / (id - id) FROM stair_link.many").await;
    assert_eq!(code, "22012");
    app.batch_execute("ROLLBACK TO SAVEPOINT s")
        .await
        .expect("rollback");
    let (code, text) = failure(app, "SELECT id FROM stair_link.missing").await;
    assert_eq!(code, "42P01", "{text}");
    app.batch_execute("ROLLBACK TO SAVEPOINT s")
        .await
        .expect("rollback");
    let next = rows(app, "FETCH 1 FROM a").await;
    assert_eq!(next, [texts(&[Some("1")])]);
    let counted = "SELECT count(*) FROM (SELECT id FROM stair_link.many OFFSET 0) AS m";
    assert_eq!(rows(app, counted).await, [texts(&[Some("2500")])]);
    app.batch_execute("COMMIT").await.expect("commit");

    // A generic plan sends the value as a parameter.
    app.batch_execute(
        "PREPARE p(bigint) AS SELECT id FROM stair_link.many WHERE id = $1; \
         SET plan_cache_mode = force_generic_plan; EXECUTE p(3)",
    )
    .await
    .expect("parameters");
    let (query, params) = project
        .engine
        .asked
        .lock()
        .expect("lock")
        .pop()
        .expect("asked");
    assert!(query.contains("$1::bigint"), "{query}");
    assert_eq!(params, [Some("3".to_owned())]);

    project.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_the_front_takes_the_projects_token_over_its_own_tls_only() {
    let mut project = Project::new().await;

    let mut settings = tokio_postgres::Config::new();
    settings
        .host("127.0.0.1")
        .port(project.front.port())
        .user(ORG)
        .password(TOKEN)
        .dbname("lake")
        .ssl_mode(tokio_postgres::config::SslMode::Disable);
    let error = settings.connect(NoTls).await.err().expect("no TLS");
    let error = error.as_db_error().expect("an error of the front");
    assert_eq!(error.code().code(), "28000", "{}", error.message());

    project.map("another password").await;
    project.assert_refused().await;

    project
        .app
        .batch_execute(
            "ALTER USER MAPPING FOR CURRENT_USER SERVER stair_link \
             OPTIONS (SET user 'another-org', SET password 'p1313TokenOne')",
        )
        .await
        .expect("another user");
    project.assert_refused().await;

    project
        .app
        .batch_execute(&format!(
            "ALTER USER MAPPING FOR CURRENT_USER SERVER stair_link OPTIONS (SET user '{ORG}')"
        ))
        .await
        .expect("the project's user");
    let count = "SELECT * FROM stair_link.many";
    project.app.batch_execute(count).await.expect("signed in");

    // Another certificate in between: the password is right, the channel is not.
    let relayed = relay_with_its_own_certificate(project.front).await;
    let server = app_login::render_alter_link_server(&FrontAddress {
        host: project.host.clone(),
        port: relayed,
    });
    project
        .owner
        .execute_statement(&server.expect("server"))
        .await
        .expect("through the relay");
    let (_, text) = failure(&project.app, count).await;
    assert!(text.contains("Channel binding mismatch"), "{text}");
    // The relay itself passes every byte: without the binding the same password signs in.
    project
        .owner
        .execute("ALTER SERVER stair_link OPTIONS (SET channel_binding 'disable')")
        .await
        .expect("no binding");
    project.app.batch_execute(count).await.expect("relayed");

    project.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_a_token_that_changes_leaves_an_open_transaction_and_signs_in_again() {
    let mut project = Project::new().await;
    project
        .app
        .batch_execute("BEGIN; DECLARE a CURSOR FOR SELECT id FROM stair_link.many; FETCH 1 FROM a")
        .await
        .expect("open");

    // A `rekey`: the controller and the mapping have the new token, the Table API's cache not.
    NEXT_TOKEN.clone_into(&mut project.tokens.current.lock().expect("lock"));
    project.map(NEXT_TOKEN).await;
    let more = rows(&project.app, "FETCH 1500 FROM a").await;
    assert_eq!(more.len(), 1_500);
    let again = rows(&project.app, "SELECT id FROM stair_link.many").await;
    assert_eq!(again.len(), 2_500);
    project.app.batch_execute("COMMIT").await.expect("commit");

    // The first new sign-in meets the held token; the one after it works.
    project.assert_refused().await;
    let read = "SELECT id FROM stair_link.many";
    project.app.batch_execute(read).await.expect("next sign-in");

    project.map(TOKEN).await;
    project.assert_refused().await;
    NEXT_TOKEN.clone_into(&mut project.tokens.held.lock().expect("lock"));
    project.map(NEXT_TOKEN).await;
    project.app.batch_execute(read).await.expect("refreshed");

    project.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_answers_above_a_limit_are_refused_and_their_memory_comes_back() {
    let (project, _lake) = served().await;
    let app = &project.app;

    let (code, text) = failure(app, "SELECT * FROM stair_link.big").await;
    assert_eq!(code, "53200", "{text}");
    assert!(
        text.contains("64 MiB for the answer to one query"),
        "{text}"
    );

    // Six answers of 40 MiB fit in 256 MiB, and no seventh.
    let open = |n: usize| {
        format!("DECLARE c{n} CURSOR FOR SELECT id FROM stair_link.forty; FETCH 1 FROM c{n}")
    };
    let six = format!(
        "BEGIN; {}",
        (1..=6).map(open).collect::<Vec<_>>().join("; ")
    );
    app.batch_execute(&six).await.expect("six");
    app.batch_execute("SAVEPOINT s").await.expect("savepoint");
    let (code, text) = failure(app, &open(7)).await;
    assert_eq!(code, "53200", "{text}");
    assert!(text.contains("256 MiB for all answers"), "{text}");

    // A closed cursor gives its room back.
    app.batch_execute("ROLLBACK TO SAVEPOINT s; CLOSE c1")
        .await
        .expect("close");
    app.batch_execute(&open(8)).await.expect("the room of c1");
    // So does the end of a transaction.
    app.batch_execute("COMMIT").await.expect("commit");

    // And a connection that drops with its cursors open.
    let other = connect(&config(Some(&project.database))).await;
    other.batch_execute(&six).await.expect("six on another");
    let (code, _) = failure(app, "SELECT * FROM stair_link.forty").await;
    assert_eq!(code, "53200");
    drop(other);
    within_five_seconds("the room of a dropped connection", async || {
        app.batch_execute(&six).await.is_ok() || {
            app.batch_execute("ROLLBACK").await.expect("rollback");
            false
        }
    })
    .await;
    app.batch_execute("COMMIT").await.expect("commit");

    project.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_a_sorted_answer_is_read_in_part_and_then_whole_of_one_moment() {
    let (project, lake) = served().await;
    let app = &project.app;
    let sent = || std::mem::take(&mut *lake.sent.lock().expect("lock"));
    let sorted = "SELECT id FROM stair_link.sorted ORDER BY id";

    // `max` reads one row: the first part is all that the engine is asked for.
    let max = "SELECT max(id) FROM stair_link.sorted";
    assert_eq!(rows(app, max).await.len(), 1);
    let asked = sent();
    assert!(
        matches!(&asked[..], [sql] if sql.contains("ORDER BY") && sql.ends_with("LIMIT 1000")),
        "{asked:?}"
    );

    let all = rows(app, sorted).await;
    let ids: Vec<i64> = all
        .iter()
        .map(|row| row[0].as_deref().expect("id").parse().expect("id"))
        .collect();
    assert_eq!(ids, (0..SORTED_ROWS).collect::<Vec<_>>());
    let asked = sent();
    assert!(
        matches!(&asked[..], [first, whole]
            if first.ends_with("LIMIT 1000") && !whole.contains("LIMIT")),
        "{asked:?}"
    );

    // The worker commits between the two runs.
    lake.moved.store(true, Ordering::SeqCst);
    let (code, text) = failure(app, sorted).await;
    assert_eq!(code, "40001", "{text}");

    project.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_a_cancel_and_a_terminate_end_the_read_of_the_lake() {
    let (project, lake) = served().await;
    let there = config(Some(&project.database));
    let app = Arc::new(connect(&there).await);
    let admin = connect(&there).await;
    let dropped = || lake.dropped.load(Ordering::SeqCst);

    // `postgres_fdw` declares a cursor in the extended protocol and fetches in the simple one.
    // The first query is read at the `DECLARE`; the whole of the sorted one at its second
    // `FETCH`.
    let slow = [
        "SELECT id FROM stair_link.slow",
        "SELECT id FROM stair_link.slow ORDER BY id",
    ];
    for (done, sql) in slow.into_iter().enumerate() {
        let running = tokio::spawn({
            let app = Arc::clone(&app);
            async move { app.batch_execute(sql).await }
        });
        lake.entered.notified().await;
        app.cancel_token()
            .cancel_query(NoTls)
            .await
            .expect("cancel");
        within_five_seconds("the worker's query goes on", async || dropped() == done + 1).await;
        let error = tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .expect("answered")
            .expect("join")
            .expect_err("cancelled");
        assert_eq!(
            error.code().map(|code| code.code()),
            Some("57014"),
            "{error}"
        );
        app.batch_execute("SELECT id FROM stair_link.sorted")
            .await
            .expect("the link still reads");
    }

    let pid = rows(&app, "SELECT pg_backend_pid()").await[0][0].clone();
    let pid = pid.expect("pid");
    let running = tokio::spawn({
        let app = Arc::clone(&app);
        async move { app.batch_execute("SELECT id FROM stair_link.slow").await }
    });
    lake.entered.notified().await;
    let end = format!("SELECT pg_terminate_backend({pid})");
    admin.batch_execute(&end).await.expect("terminate");
    let listed = format!("SELECT 1 FROM pg_stat_activity WHERE pid = {pid}");
    within_five_seconds("the connection is still there", async || {
        rows(&admin, &listed).await.is_empty()
    })
    .await;
    within_five_seconds("the worker's query goes on", async || dropped() == 3).await;
    running.await.expect("join").expect_err("terminated");

    drop(admin);
    project.drop().await;
}

/// The relay's client takes any certificate, as `postgres_fdw` does.
#[derive(Debug)]
struct AnyCertificate(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// A proxy that ends TLS with a certificate of its own and passes the bytes on over TLS.
/// Returns its port.
async fn relay_with_its_own_certificate(front: SocketAddr) -> u16 {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let made = rcgen::generate_simple_self_signed(vec!["relay".to_owned()]).expect("certificate");
    let key = PrivatePkcs8KeyDer::from(made.signing_key.serialize_der());
    let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(vec![made.cert.der().clone()], key.into())
        .expect("server");
    let client = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .expect("versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)))
        .with_no_client_auth();
    let (server, client) = (
        TlsAcceptor::from(Arc::new(server)),
        TlsConnector::from(Arc::new(client)),
    );
    let listener = TcpListener::bind("0.0.0.0:0").await.expect("listen");
    let port = listener.local_addr().expect("address").port();
    tokio::spawn(async move {
        while let Ok((mut down, _)) = listener.accept().await {
            let mut request = [0u8; SSL_REQUEST.len()];
            down.read_exact(&mut request).await.expect("request");
            assert_eq!(request, SSL_REQUEST);
            down.write_all(b"S").await.expect("accept TLS");
            let mut down = server.accept(down).await.expect("TLS from Postgres");
            let mut up = TcpStream::connect(front).await.expect("front");
            up.write_all(&SSL_REQUEST).await.expect("request");
            let mut answer = [0u8; 1];
            up.read_exact(&mut answer).await.expect("answer");
            let name = ServerName::try_from("stair-lake-front").expect("name");
            let mut up = client.connect(name, up).await.expect("TLS to the front");
            // Either end closes first after a refused sign-in.
            let _ = tokio::io::copy_bidirectional(&mut down, &mut up).await;
        }
    });
    port
}
