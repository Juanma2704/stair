// SPDX-License-Identifier: Apache-2.0
//! P13.13 ticket 6 (V20, V21, B-7): the whole path of one connection string, with real parts.
//! The controller, a worker (Flight server, materializer and its mover) and the Table API with
//! the Lake front run as three `stair-server` processes over one Postgres, the Postgres change
//! log, an Iceberg REST catalog and S3. A document declares the tables. The test then makes the
//! login, the link and the views with ticket 1's statements, as ticket 7 and 8 will, and works
//! through the login as an app does.
//!
//! Needs scratch services that the test may write to; never shared or production data:
//!
//! - `SERVING_POSTGRES_URL`: a superuser of a Postgres 16 with `wal_level = logical` that can
//!   connect back to this process. The test makes stair's owner role, which is no superuser.
//! - The settings of the Lake, as `stair-server`'s `live_synced.rs` takes them:
//!   `STAIR_ICEBERG_URI`, `STAIR_ICEBERG_WAREHOUSE`, `STAIR_ICEBERG_S3_ENDPOINT`,
//!   `STAIR_ICEBERG_S3_REGION`, `STAIR_ICEBERG_S3_ACCESS_KEY_ID`,
//!   `STAIR_ICEBERG_S3_SECRET_ACCESS_KEY`, and `STAIR_PGLOG_BUCKET`.
//!
//! ```text
//! cargo nextest run -p stair-worker -j 1 --run-ignored ignored-only --no-tests=fail \
//!   -E 'binary(live_app_path)' --success-output immediate   # to see the numbers
//! ```
//!
//! The logs of the processes stay in the directory that the test prints when it fails. The
//! commit interval of the Lake is the default, so the test takes some minutes.

use std::fs::File;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use stair_bridge::app_login::{self, AppLogin, FrontAddress, LakeKeyColumn};
use stair_bridge::provision::{ColumnDdl, LoginPassword, PgRelation, org_tag};
use stair_bridge::table_sql::Statement;
use stair_bridge::{
    CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, ColumnName, LogicalType, ObjectName, OrgId,
    PgConfig, PgSchema, PgSession, Secret,
};
use stair_control::pb::control as pb;
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_control::{Credential, CredentialClient};
use tokio::time::sleep;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};
use tonic::transport::Endpoint;

const ADMIN_TOKEN: &str = "p1313-path-admin-token-of-32-bytes!!";
const TABLE_API_TOKEN: &str = "p1313-path-table-api-token-32-bytes";
const OWNER_PASSWORD: &str = "p1313-path-owner-password";
const APP_PASSWORD: &str = "p1313PathAppPassword";
/// Above anything stair does on its own here: the mover takes a portion each moment and the
/// materializer commits each minute.
const SOON: Duration = Duration::from_secs(600);
const POLL: Duration = Duration::from_millis(200);
const EVENTS: i64 = 1_000_000;

type Rows = Vec<Vec<Option<String>>>;

fn required(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("blocked: {name} is not set; see the header of this test"))
}

fn free_addr(ip: Ipv4Addr) -> SocketAddr {
    TcpListener::bind((ip, 0))
        .and_then(|probe| probe.local_addr())
        .expect("a free port")
}

/// Repeats `check` until it answers, and fails with its last complaint.
async fn eventually<T>(what: &str, mut check: impl AsyncFnMut() -> Result<T, String>) -> T {
    let started = Instant::now();
    loop {
        match check().await {
            Ok(value) => return value,
            Err(complaint) => assert!(
                started.elapsed() < SOON,
                "not within {SOON:?}: {what}\n{complaint}"
            ),
        }
        sleep(POLL).await;
    }
}

/// `stair-server`, built in the profile and target directory of this test. A test binary's own
/// path does not lead there with every cargo, so the directory of `CARGO_TARGET_TMPDIR` does.
fn server_binary() -> PathBuf {
    let target = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .parent()
        .expect("the target directory");
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml");
    let mut build = Command::new(cargo);
    build
        .args([
            "build",
            "-p",
            "stair-server",
            "--bin",
            "stair-server",
            "--manifest-path",
        ])
        .arg(&manifest);
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        build.arg("--release");
        "release"
    };
    let status = build.status().expect("cargo build");
    assert!(status.success(), "stair-server did not build");
    target.join(profile).join("stair-server")
}

/// One role of `stair-server`, killed when the test ends.
struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn connect(config: &PgConfig) -> Client {
    let (client, connection) = tokio_postgres::Config::new()
        .host(&config.host)
        .port(config.port)
        .user(&config.user)
        .password(config.password.expose())
        .dbname(&config.database)
        .connect(NoTls)
        .await
        .expect("sign in");
    tokio::spawn(connection);
    client
}

/// Every row of `sql` as Postgres text.
async fn try_rows(client: &Client, sql: &str) -> Result<Rows, String> {
    let messages = client.simple_query(sql).await.map_err(|error| {
        error
            .as_db_error()
            .map_or_else(|| error.to_string(), ToString::to_string)
    })?;
    Ok(messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_owned))
                    .collect(),
            ),
            _ => None,
        })
        .collect())
}

async fn rows(client: &Client, sql: &str) -> Rows {
    try_rows(client, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The one column of `sql`.
async fn column(client: &Client, sql: &str) -> Vec<String> {
    rows(client, sql)
        .await
        .into_iter()
        .map(|mut row| row.remove(0).unwrap_or_else(|| "NULL".to_owned()))
        .collect()
}

async fn run(client: &Client, sql: &str) {
    client
        .batch_execute(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
}

/// Until the one column of `sql` is `expected`.
async fn until_column(client: &Client, sql: &str, expected: &[&str]) {
    eventually(sql, async || match try_rows(client, sql).await {
        Ok(got)
            if got
                .iter()
                .map(|row| row[0].as_deref().unwrap_or("NULL"))
                .eq(expected.iter().copied()) =>
        {
            Ok(())
        }
        other => Err(format!("{other:?}, not {expected:?}")),
    })
    .await;
}

async fn apply(session: &mut PgSession, statements: impl IntoIterator<Item = Statement>) {
    for statement in statements {
        session
            .execute_statement(&statement)
            .await
            .expect("a statement of ticket 1");
    }
}

fn logical(name: &str) -> LogicalType {
    match name {
        "bigint" => LogicalType::BigInt,
        "text" => LogicalType::Text,
        "double precision" => LogicalType::DoublePrecision,
        "timestamptz" => LogicalType::Timestamptz,
        other => panic!("the document declares no {other}"),
    }
}

/// What the controller says of a table: its id, its columns in order, its key and its shape.
struct Table {
    label: ObjectName,
    id: [u8; 16],
    columns: Vec<ColumnDdl>,
    key: Vec<LakeKeyColumn>,
    shape: pb::stair_table::Shape,
}

impl Table {
    async fn of(controller: SocketAddr, org: &str, label: &str) -> Self {
        let channel = Endpoint::from_shared(format!("http://{controller}"))
            .expect("uri")
            .connect_lazy();
        let credentials =
            CredentialClient::new(channel.clone(), Credential::new(TABLE_API_TOKEN.to_owned()));
        let mut client = StairControlClient::with_interceptor(channel, credentials.intercept());
        let response = client
            .get_stair_table(pb::GetStairTableRequest {
                org_id: org.to_owned(),
                table: label.to_owned(),
                known: None,
            })
            .await
            .expect("the table")
            .into_inner();
        let Some(pb::get_stair_table_response::Answer::Table(table)) = response.answer else {
            panic!("no table {label}");
        };
        let key = table
            .key
            .iter()
            .map(|name| LakeKeyColumn {
                name: ColumnName::new(name.as_str()),
                column_id: table
                    .columns
                    .iter()
                    .find(|column| column.name == *name)
                    .expect("key column")
                    .id,
            })
            .collect();
        Self {
            label: ObjectName::new(label),
            id: table.table_id.try_into().expect("16 bytes"),
            columns: table
                .columns
                .into_iter()
                .map(|column| ColumnDdl {
                    name: ColumnName::new(column.name),
                    ty: logical(&column.data_type),
                    nullable: column.nullable,
                })
                .collect(),
            key,
            shape: table.shape.expect("shape"),
        }
    }
}

/// The token the Table API reads this project's Lake tables with.
async fn query_token(controller: SocketAddr, org: &str) -> Secret<String> {
    let channel = Endpoint::from_shared(format!("http://{controller}"))
        .expect("uri")
        .connect_lazy();
    let credentials = CredentialClient::new(channel, Credential::new(TABLE_API_TOKEN.to_owned()));
    let token = credentials.query_token(org).await.expect("query token");
    Secret::new(token.expose().to_owned())
}

fn document() -> Value {
    let column = |name: &str, ty: &str| json!({"name": name, "type": ty});
    let id = json!({"name": "id", "type": "bigint", "nullable": false});
    json!({"tables": {
        "users": {"kind": "operational", "key": ["id"], "columns": [id, column("name", "text")]},
        "events": {"kind": "lake", "write": "append_only", "columns": [
            column("id", "bigint"), column("user_id", "bigint"), column("kind", "text"),
            column("amount", "double precision"), column("at", "timestamptz")
        ]},
        "accounts": {"kind": "lake", "write": "upsert", "key": ["id"], "columns": [
            id, column("label", "text"), column("note", "text")
        ]}
    }})
}

/// The three processes, their databases, and the project.
struct Path6 {
    org: String,
    database: String,
    /// The superuser, for what an administrator does once, and to clean up.
    superuser: PgConfig,
    owner: PgConfig,
    catalog_db: String,
    dir: PathBuf,
    controller: SocketAddr,
    front_port: u16,
    processes: Vec<Process>,
}

impl Path6 {
    async fn start() -> Self {
        let superuser =
            PgConfig::from_url(&required("SERVING_POSTGRES_URL")).expect("SERVING_POSTGRES_URL");
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs();
        let org = format!("p1313path{stamp}");
        let database = format!("stair_{}", org_tag(&org));
        let owner_role = format!("{org}_owner");
        let catalog_db = format!("{org}_catalog");
        let admin = connect(&superuser).await;
        run(
            &admin,
            &format!(
                "CREATE ROLE {owner_role} LOGIN CREATEDB CREATEROLE PASSWORD '{OWNER_PASSWORD}'"
            ),
        )
        .await;
        run(&admin, &format!("GRANT pg_signal_backend TO {owner_role}")).await;
        // The reader group is one for the server. Where an earlier run left it, this owner gets
        // what the owner that makes it would have.
        let group = "SELECT rolname::text FROM pg_roles WHERE rolname = 'stair_table_reader'";
        if !column(&admin, group).await.is_empty() {
            let grant = format!("GRANT stair_table_reader TO {owner_role} WITH ADMIN OPTION");
            run(&admin, &grant).await;
        }
        run(
            &admin,
            &format!("CREATE DATABASE {catalog_db} OWNER {owner_role}"),
        )
        .await;
        let mut owner = superuser.clone();
        owner.user.clone_from(&owner_role);
        owner.password = Secret::new(OWNER_PASSWORD.to_owned());

        let dir = std::env::temp_dir().join(format!("stair-{org}"));
        let secrets = dir.join("secrets");
        std::fs::create_dir_all(&secrets).expect("secrets dir");
        for (name, value) in [
            ("pg-password", OWNER_PASSWORD),
            (
                "credential-key",
                "MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI=",
            ),
            (CONTROL_TOKEN_WORKER, "p1313-path-worker-token-32-bytes!!!"),
            (CONTROL_TOKEN_TABLE_API, TABLE_API_TOKEN),
        ] {
            std::fs::write(secrets.join(name), value).expect("secret");
        }
        eprintln!("org {org}, logs in {}", dir.display());

        let loopback = Ipv4Addr::LOCALHOST;
        let [control, org_api, worker, query, table_api] =
            std::array::from_fn(|_| free_addr(loopback));
        // The database server reaches the front at this machine's address as it sees it.
        let front_port = free_addr(Ipv4Addr::UNSPECIFIED).port();
        let s3 = required("STAIR_ICEBERG_S3_ENDPOINT");
        let env = [
            ("STAIR_DEPLOYMENT", "oss".to_owned()),
            ("STAIR_AUTH_MODE", "off".to_owned()),
            ("STAIR_ALLOW_UNAUTHENTICATED", "true".to_owned()),
            ("STAIR_SECRETS_DIR", secrets.display().to_string()),
            ("STAIR_METRICS_LISTEN", "127.0.0.1:0".to_owned()),
            (
                "STAIR_CATALOG_URL",
                format!(
                    "postgres://{owner_role}@{}:{}/{catalog_db}?sslmode=disable",
                    owner.host, owner.port
                ),
            ),
            ("STAIR_CATALOG_PASSWORD_NAME", "pg-password".to_owned()),
            ("STAIR_ORG_PG_HOST", owner.host.clone()),
            ("STAIR_ORG_PG_PORT", owner.port.to_string()),
            ("STAIR_ORG_PG_USER", owner_role.clone()),
            ("STAIR_ORG_PG_PASSWORD_SECRET", "pg-password".to_owned()),
            ("STAIR_ORG_PG_SSLMODE", "disabled".to_owned()),
            ("STAIR_CONTROL_LISTEN", control.to_string()),
            ("STAIR_ORG_LISTEN", org_api.to_string()),
            ("STAIR_WORKER_LISTEN", worker.to_string()),
            ("STAIR_QUERY_LISTEN", query.to_string()),
            ("STAIR_CONTROLLER_ADDR", format!("http://{control}")),
            ("STAIR_TABLE_API_LISTEN", table_api.to_string()),
            (
                "STAIR_TABLE_API_CONTROLLER_URL",
                format!("http://{control}"),
            ),
            ("STAIR_TABLE_API_ORG_URL", format!("http://{org_api}")),
            ("STAIR_TABLE_API_ADMIN_TOKEN", ADMIN_TOKEN.to_owned()),
            ("STAIR_LAKE_FRONT_LISTEN", format!("0.0.0.0:{front_port}")),
            ("STAIR_APPLY_TIMEOUT_SECS", "60".to_owned()),
            ("STAIR_HEARTBEAT_INTERVAL_MILLIS", "1000".to_owned()),
            ("STAIR_WORKER_SLOTS", "8".to_owned()),
            ("STAIR_LAKE_LOG", "pg".to_owned()),
            ("STAIR_LAKE_ENGINE", "on".to_owned()),
            ("STAIR_PGLOG_PREFIX", format!("live/{org}")),
            ("STAIR_PGLOG_ENDPOINT", s3),
            ("STAIR_PGLOG_REGION", required("STAIR_ICEBERG_S3_REGION")),
            ("STAIR_PGLOG_PATH_STYLE", "true".to_owned()),
            (
                "AWS_ACCESS_KEY_ID",
                required("STAIR_ICEBERG_S3_ACCESS_KEY_ID"),
            ),
            (
                "AWS_SECRET_ACCESS_KEY",
                required("STAIR_ICEBERG_S3_SECRET_ACCESS_KEY"),
            ),
            ("AWS_ALLOW_HTTP", "true".to_owned()),
        ];

        let binary = server_binary();
        let spawn = |role: &str| {
            let log = File::create(dir.join(format!("{role}.log"))).expect("log file");
            Process(
                Command::new(&binary)
                    .arg(role)
                    .envs(env.iter().map(|(name, value)| (name, value)))
                    .current_dir(&dir)
                    .stdin(Stdio::null())
                    .stdout(Stdio::from(log.try_clone().expect("log handle")))
                    .stderr(Stdio::from(log))
                    .spawn()
                    .unwrap_or_else(|error| panic!("spawn {} {role}: {error}", binary.display())),
            )
        };
        let listening = async |address: SocketAddr| {
            eventually(&format!("{address} listens"), async || {
                tokio::net::TcpStream::connect(address)
                    .await
                    .map(drop)
                    .map_err(|error| error.to_string())
            })
            .await;
        };
        let mut processes = vec![spawn("controller")];
        // A worker that finds no controller at boot exits.
        listening(control).await;
        processes.push(spawn("worker"));
        processes.push(spawn("table-api"));
        listening(table_api).await;

        let http = reqwest::Client::new();
        let url = format!("http://{table_api}/v1/orgs/{org}/config");
        let by = |request: reqwest::RequestBuilder| {
            request
                .bearer_auth(ADMIN_TOKEN)
                .header("Stair-By", "live-app-path")
                .timeout(Duration::from_secs(90))
        };
        eventually("the apply ends", async || {
            // A try that failed may have left a document, which the next one replaces.
            let current = by(http.get(&url))
                .send()
                .await
                .map_err(|error| error.to_string())?;
            let (precondition, etag) = match current.headers().get("etag") {
                Some(etag) if current.status().is_success() => ("If-Match", etag.clone()),
                _ => (
                    "If-None-Match",
                    reqwest::header::HeaderValue::from_static("*"),
                ),
            };
            let reply = by(http.put(&url))
                .header(precondition, etag)
                .json(&document())
                .send()
                .await
                .map_err(|error| error.to_string())?;
            let status = reply.status();
            let body = reply.text().await.map_err(|error| error.to_string())?;
            assert_ne!(status.as_u16(), 400, "apply: {body}");
            if status.is_success() {
                Ok(())
            } else {
                Err(format!("{status} {body}"))
            }
        })
        .await;

        Self {
            org,
            database,
            superuser,
            owner,
            catalog_db,
            dir,
            controller: control,
            front_port,
            processes,
        }
    }

    fn in_project(&self, config: &PgConfig) -> PgConfig {
        let mut config = config.clone();
        config.database.clone_from(&self.database);
        config
    }

    /// The login, the link, and each table's view, as ticket 7 and 8 will make them. Returns
    /// the app's sign-in.
    async fn make_login(&self) -> PgConfig {
        let org = OrgId::new(self.org.as_str());
        let login = AppLogin::of(&org);
        let owner = self.in_project(&self.owner);

        // The two statements that an administrator runs once, where stair may not.
        let administrator = connect(&self.in_project(&self.superuser)).await;
        let extension = app_login::render_link_extension();
        run(&administrator, extension.sql()).await;
        run(
            &administrator,
            &format!(
                "GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO {}",
                owner.user
            ),
        )
        .await;
        let seen = column(&administrator, "SELECT host(inet_client_addr())").await;
        let front = FrontAddress {
            host: seen[0].clone(),
            port: self.front_port,
        };

        let mut maintenance = self.owner.connect().await.expect("maintenance session");
        let create = app_login::render_create_login(&login, &owner.user).expect("create");
        apply(&mut maintenance, create).await;

        let mut session = owner.connect().await.expect("owner session");
        let token = query_token(self.controller, &self.org).await;
        let mut link = app_login::render_login_grants(&login);
        link.extend([
            app_login::render_link_schema(),
            app_login::render_link_collation(),
            app_login::render_link_server(&front).expect("server"),
            app_login::render_link_mapping(&owner.user, &org, &token).expect("mapping"),
        ]);
        apply(&mut session, link).await;

        let users = Table::of(self.controller, &self.org, "users").await;
        let pb::stair_table::Shape::Operational(operational) = &users.shape else {
            panic!("users is operational");
        };
        let relation = operational.relation.as_ref().expect("relation");
        assert_eq!(relation.schema, "public");
        let relation = PgRelation {
            schema: PgSchema::public(),
            table: ObjectName::new(relation.table.as_str()),
        };
        let view =
            app_login::render_table_view(&login, &users.label, &relation, &users.columns, true)
                .expect("view");
        apply(&mut session, view).await;

        for label in ["events", "accounts"] {
            let table = Table::of(self.controller, &self.org, label).await;
            let foreign = app_login::render_foreign_table(&table.label, &table.columns);
            apply(&mut session, [foreign.expect("foreign table")]).await;
            let view = app_login::render_lake_view(&login, &table.label, &table.columns);
            apply(&mut session, view.expect("view")).await;
            let inserts = app_login::render_lake_inserts(
                &login,
                &table.label,
                table.id,
                &table.columns,
                &table.key,
            );
            apply(&mut session, inserts.expect("inserts")).await;
        }

        let open = app_login::render_open_login(&login, LoginPassword::Verifier(APP_PASSWORD));
        maintenance.begin().await.expect("begin");
        apply(&mut maintenance, open.expect("open")).await;
        maintenance.commit().await.expect("commit");
        maintenance.close().await;
        session.close().await;

        let mut app = self.in_project(&self.owner);
        login.role().clone_into(&mut app.user);
        app.password = Secret::new(APP_PASSWORD.to_owned());
        app
    }

    /// Stops the processes and drops what the test made. A failed test keeps all of it.
    async fn destroy(mut self) {
        self.processes.clear();
        let admin = connect(&self.superuser).await;
        for name in [&self.database, &self.catalog_db] {
            run(&admin, &format!("DROP DATABASE {name} WITH (FORCE)")).await;
        }
        // The project's roles, then the owner that made them.
        let roles = column(
            &admin,
            &format!(
                "SELECT rolname::text FROM pg_roles WHERE rolname LIKE '{0}\\_%' \
                 OR rolname = '{1}_owner' ORDER BY rolname = '{1}_owner'",
                self.database, self.org
            ),
        )
        .await;
        for role in roles {
            run(&admin, &format!("DROP ROLE \"{role}\"")).await;
        }
        std::fs::remove_dir_all(&self.dir).expect("remove the logs");
    }
}

/// The rows of `sql` through the login, with `events` read from the Lake, beside the rows that
/// Postgres gives over its own copy of the same rows. Order does not count.
async fn assert_as_postgres(app: &Client, owner: &Client, sql: &str) -> usize {
    let mut lake = rows(app, &sql.replace("{events}", "events")).await;
    let mut postgres = rows(owner, &sql.replace("{events}", "copy.events")).await;
    lake.sort();
    postgres.sort();
    assert!(
        !postgres.is_empty(),
        "{sql}: no rows, so nothing is compared"
    );
    assert!(
        lake == postgres,
        "{sql}\nLake {} rows, such as {:?}\nPostgres {} rows, such as {:?}",
        lake.len(),
        &lake[..lake.len().min(5)],
        postgres.len(),
        &postgres[..postgres.len().min(5)]
    );
    lake.len()
}

/// The median of three runs.
async fn timed(client: &Client, sql: &str) -> (Duration, usize) {
    let mut times = Vec::new();
    let mut count = 0;
    for _ in 0..3 {
        let started = Instant::now();
        count = rows(client, sql).await.len();
        times.push(started.elapsed());
    }
    times.sort();
    (times[1], count)
}

async fn remote_sql(app: &Client, sql: &str) -> String {
    let plan = column(app, &format!("EXPLAIN (VERBOSE, COSTS OFF) {sql}")).await;
    plan.iter()
        .filter_map(|line| line.trim().strip_prefix("Remote SQL: "))
        .collect::<Vec<_>>()
        .join(" | ")
}

/// Rows of `events` that select from `g`, with nulls and letters that a collation may fold.
fn events_of(series: &str) -> String {
    format!(
        "SELECT g, abs(g) % 1000, (ARRAY['view', 'click', 'buy', 'É', 'é', ''])[1 + abs(g) % 6 + \
         CASE WHEN g % 101 = 0 THEN 6 ELSE 0 END], (abs(g) % 997) * 0.5::float8, \
         timestamptz '2026-01-01 00:00:00+00' + g * interval '1 second' FROM {series} AS g"
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL, an Iceberg REST catalog and S3; see the header"]
async fn p1313_one_string_reads_and_adds_to_the_lake_through_the_real_path() {
    let path = Path6::start().await;
    let login = path.make_login().await;
    let app = connect(&login).await;
    let other = connect(&login).await;
    let owner = connect(&path.in_project(&path.owner)).await;
    for client in [&app, &other, &owner] {
        run(client, "SET timezone = 'UTC'").await;
    }
    run(
        &owner,
        "CREATE SCHEMA copy; CREATE TABLE copy.events (id bigint, user_id bigint, kind text, \
         amount double precision, at timestamptz)",
    )
    .await;

    // The Operational table through its view, then a million Lake rows in one insert.
    run(
        &app,
        "INSERT INTO users SELECT g, 'user ' || g FROM generate_series(0, 999) AS g",
    )
    .await;
    let loading = Instant::now();
    let million = events_of(&format!("generate_series(1, {EVENTS})"));
    run(&app, &format!("INSERT INTO events {million}")).await;
    let inserted = loading.elapsed();
    run(&owner, &format!("INSERT INTO copy.events {million}")).await;
    eventually("the mover takes every saved row", async || {
        let waiting = column(&owner, "SELECT count(*) FROM stair_meta.saved_row").await;
        if waiting == ["0"] {
            Ok(())
        } else {
            Err(format!("{waiting:?} rows wait"))
        }
    })
    .await;
    let moved = loading.elapsed();
    let all = EVENTS.to_string();
    until_column(&app, "SELECT count(*) FROM events", &[&all]).await;
    let readable = loading.elapsed();
    eprintln!(
        "NUMBER insert of {EVENTS} rows {inserted:?}, moved after {moved:?}, readable after \
         {readable:?}"
    );

    // A read, filters and joins, beside Postgres over the same rows.
    for sql in [
        "SELECT * FROM {events} WHERE id = 4242",
        "SELECT * FROM {events} WHERE user_id = 7 AND kind IN ('é', 'É', '')",
        "SELECT id FROM {events} WHERE at >= (SELECT timestamptz '2026-01-12 13:00:00+00')",
        "SELECT id, kind FROM {events} WHERE kind IS NULL AND amount > 400",
        "SELECT count(*), count(kind), sum(amount), min(at), max(at) FROM {events}",
        "SELECT kind, count(*), sum(user_id) FROM {events} GROUP BY kind",
        "SELECT u.name, e.id, e.kind FROM users u JOIN {events} e ON e.user_id = u.id \
         WHERE e.id <= 3000",
        "SELECT u.name, count(*) FROM users u JOIN {events} e ON e.user_id = u.id GROUP BY u.name",
        // Program pass 7: DISTINCT, alone and beside a join.
        "SELECT DISTINCT kind FROM {events}",
        "SELECT DISTINCT user_id, kind FROM {events} WHERE user_id < 30",
        "SELECT DISTINCT u.name, e.kind FROM users u JOIN {events} e ON e.user_id = u.id \
         WHERE u.id < 30",
        "SELECT DISTINCT e.kind FROM users u JOIN {events} e ON e.user_id = u.id",
    ] {
        let started = Instant::now();
        let count = assert_as_postgres(&app, &owner, sql).await;
        eprintln!(
            "same as Postgres, {count} rows, {:?}: {sql}",
            started.elapsed()
        );
    }

    // A parameter, also in the generic plan.
    run(
        &app,
        "PREPARE of_user(bigint, text) AS SELECT count(*) FROM events WHERE user_id = $1 AND kind \
         LIKE $2; SET plan_cache_mode = force_generic_plan",
    )
    .await;
    let prepared = column(&app, "EXECUTE of_user(7, '%i%')").await;
    let expected = column(
        &owner,
        "SELECT count(*) FROM copy.events WHERE user_id = 7 AND kind LIKE '%i%'",
    )
    .await;
    assert_eq!(prepared, expected);
    run(&app, "RESET plan_cache_mode").await;

    // The numbers of the research note, and where each filter runs.
    for (name, sql) in [
        ("count", "SELECT count(*) FROM events"),
        ("filtered read", "SELECT * FROM events WHERE user_id = 7"),
        (
            "join, filtered",
            "SELECT u.name, e.id FROM users u JOIN events e ON e.user_id = u.id WHERE e.kind = 'buy'",
        ),
        (
            "join, all rows",
            "SELECT u.name, count(*) FROM users u JOIN events e ON e.user_id = u.id GROUP BY u.name",
        ),
    ] {
        let (time, count) = timed(&app, sql).await;
        let remote = remote_sql(&app, sql).await;
        eprintln!("NUMBER {name}: {time:?}, {count} rows; Lake query: {remote}");
    }
    let remote = remote_sql(&app, "SELECT * FROM events WHERE user_id = 7").await;
    assert!(remote.contains("WHERE"), "{remote}");

    // An insert shows after its commit and not before. A row that commits while it is open is
    // readable first, so the worker has passed the open one.
    run(
        &app,
        "BEGIN; INSERT INTO users VALUES (1000, 'open'); INSERT INTO events (id, kind) VALUES \
         (-100, 'open')",
    )
    .await;
    run(
        &other,
        "INSERT INTO events (id, kind) VALUES (-101, 'later')",
    )
    .await;
    let later = "SELECT id FROM events WHERE id IN (-100, -101) ORDER BY id";
    until_column(&other, later, &["-101"]).await;
    assert_eq!(column(&app, later).await, ["-101"]);
    run(&app, "COMMIT").await;
    let committed = Instant::now();
    until_column(&app, later, &["-101", "-100"]).await;
    eprintln!(
        "NUMBER insert to its row in a read: {:?}",
        committed.elapsed()
    );

    // A transaction that rolls back saves neither kind.
    run(
        &app,
        "BEGIN; INSERT INTO users VALUES (1001, 'rolled back'); INSERT INTO events (id, kind) \
         VALUES (-3, 'rolled back'); ROLLBACK",
    )
    .await;

    // A rollback to a savepoint takes back what came after it, of both kinds.
    run(
        &app,
        "BEGIN; INSERT INTO events (id) VALUES (-10); SAVEPOINT s; INSERT INTO users VALUES \
         (1002, 'after s'); INSERT INTO events (id) VALUES (-11); ROLLBACK TO SAVEPOINT s; INSERT \
         INTO events (id) VALUES (-12); COMMIT",
    )
    .await;

    // Two SERIALIZABLE transactions that each read what the other writes: the second COMMIT
    // fails, and saves neither kind.
    for (client, user, event) in [(&app, 1003, -1), (&other, 1004, -2)] {
        run(
            client,
            &format!(
                "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM users; SELECT count(*) \
                 FROM events WHERE id < 0; INSERT INTO users VALUES ({user}, 'serial'); INSERT \
                 INTO events (id) VALUES ({event})"
            ),
        )
        .await;
    }
    run(&app, "COMMIT").await;
    let refused = other.batch_execute("COMMIT").await.expect_err("write skew");
    assert_eq!(
        refused.code().map(tokio_postgres::error::SqlState::code),
        Some("40001"),
        "{refused:?}"
    );
    assert_eq!(
        column(&app, "SELECT id FROM users WHERE id >= 1000 ORDER BY id").await,
        ["1000", "1003"]
    );
    // The last row saved is readable, so every earlier one that was saved is too.
    run(&app, "INSERT INTO events (id) VALUES (-99)").await;
    until_column(
        &app,
        "SELECT id FROM events WHERE id < 0 ORDER BY id",
        &["-101", "-100", "-99", "-12", "-10", "-1"],
    )
    .await;

    // An upsert: a new row with a key that exists replaces the whole row.
    run(
        &app,
        "INSERT INTO accounts VALUES (1, 'first', 'kept?'), (2, 'two', NULL)",
    )
    .await;
    let accounts = "SELECT id || ':' || label || ':' || coalesce(note, 'NULL') FROM accounts \
                    ORDER BY id";
    until_column(&app, accounts, &["1:first:kept?", "2:two:NULL"]).await;
    run(
        &app,
        "INSERT INTO accounts (id, label) VALUES (1, 'second')",
    )
    .await;
    until_column(&app, accounts, &["1:second:NULL", "2:two:NULL"]).await;

    assert_eq!(
        column(
            &owner,
            "SELECT count(*) || ':' || count(refused) FROM stair_meta.saved_row"
        )
        .await,
        ["0:0"]
    );

    drop((app, other, owner));
    path.destroy().await;
}
