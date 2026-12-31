// SPDX-License-Identifier: Apache-2.0
//! P13.13: the app login's SQL against a real Postgres.
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:…@host:5432/postgres \
//!   cargo test -p stair-bridge --test live_app_login -- --ignored --test-threads=1
//! ```
//!
//! A hosted server: `sslmode=require` in the URL, `STAIR_ORG_PG_SSLMODE` and
//! `STAIR_ORG_PG_SSLROOTCERT` for a certificate of the vendor's own authority, and an admin named
//! `user.<project>` at a pooler that routes by that suffix.
//!
//! [`as_superuser`] is the one step that needs a superuser. Everything else runs as an owner that
//! is none and holds `pg_signal_backend`. A second database of the same server stands in for the
//! Lake front.

#![cfg(feature = "postgres")]

use futures::SinkExt;
use stair_bridge::app_login::{self, AppLogin, FrontAddress, LakeKeyColumn};
use stair_bridge::provision::{self, ColumnDdl, LoginPassword, OrgRoles, PgRelation};
use stair_bridge::table_sql::Statement;
use stair_bridge::{
    ColumnName, LogicalType, ObjectName, OrgId, PgConfig, PgSchema, PgSession, Secret, SslMode, tls,
};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

// Hosted servers such as Neon refuse a weak password.
const PASSWORD: &str = "p1313-Password_7f!Qz9#wLm2";
const TOKEN: &str = "p1313-Token_4k!Vx8#rTn6";

struct Project {
    org: OrgId,
    login: AppLogin,
    roles: OrgRoles,
    /// The stand-in for the front: its database.
    front: String,
    admin: PgConfig,
}

impl Project {
    fn config(&self, database: &str, user: &str) -> PgConfig {
        let mut config = PgConfig::new(
            self.admin.host.clone(),
            self.admin.port,
            self.at_pooler(user),
            Secret::new(PASSWORD.to_owned()),
            database,
        );
        config.ssl_mode = self.admin.ssl_mode;
        config
    }

    /// A pooler such as Supabase's finds the server by the suffix of the admin's name.
    fn at_pooler(&self, user: &str) -> String {
        match self.admin.user.split_once('.') {
            Some((_, project)) => format!("{user}.{project}"),
            None => user.to_owned(),
        }
    }

    /// A session of the owner.
    async fn owner(&self, database: &str) -> PgSession {
        self.config(database, &self.roles.owner)
            .connect()
            .await
            .expect("owner session")
    }

    async fn sign_in(&self, database: &str, password: &str) -> Result<Client, String> {
        let mut config = tokio_postgres::Config::new();
        config
            .host(&self.admin.host)
            .port(self.admin.port)
            .user(self.at_pooler(self.login.role()))
            .password(password)
            .dbname(database);
        if self.admin.ssl_mode == SslMode::Disabled {
            let (client, connection) = config.connect(NoTls).await.map_err(|e| message(&e))?;
            tokio::spawn(connection);
            return Ok(client);
        }
        config.ssl_mode(tokio_postgres::config::SslMode::Require);
        let tls = postgres_native_tls::MakeTlsConnector::new(tls::connector().expect("tls"));
        let (client, connection) = config.connect(tls).await.map_err(|e| message(&e))?;
        tokio::spawn(connection);
        Ok(client)
    }
}

fn message(error: &tokio_postgres::Error) -> String {
    error
        .as_db_error()
        .map_or_else(|| error.to_string(), |db| db.message().to_owned())
}

async fn run(session: &mut PgSession, statements: &[Statement]) {
    for statement in statements {
        session
            .execute_statement(statement)
            .await
            .unwrap_or_else(|e| panic!("{}: {:?}", statement.sql(), provision::server_message(&e)));
    }
}

async fn transaction(session: &mut PgSession, statements: &[Statement]) {
    session.begin().await.expect("begin");
    run(session, statements).await;
    session.commit().await.expect("commit");
}

async fn rows(session: &mut PgSession, statement: &Statement) -> Vec<Vec<String>> {
    session
        .query_statement_rows(statement)
        .await
        .expect("query")
        .into_iter()
        .map(|row| row.into_iter().map(Option::unwrap_or_default).collect())
        .collect()
}

/// Several statements at once, which the simple protocol takes.
async fn script(session: &mut PgSession, sql: &str) {
    session.query_rows_text(sql).await.expect(sql);
}

async fn cell(session: &mut PgSession, sql: &str) -> String {
    let rows = session.query_rows_text(sql).await.expect(sql);
    rows[0][0].clone().unwrap_or_default()
}

/// The rows of a query of the login, `NULL` as `-`.
async fn read(client: &Client, sql: &str) -> Vec<Vec<String>> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {}", message(&e)))
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("-").to_owned())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

async fn refused(client: &Client, sql: &str) -> String {
    match client.batch_execute(sql).await {
        Ok(()) => panic!("accepted: {sql}"),
        Err(e) => message(&e),
    }
}

/// Held while a test takes or drops `stair_table_reader`, which the whole server shares.
const READER_LOCK: &str = "PERFORM pg_advisory_xact_lock(hashtext('p1313_reader'));";

/// Everything that needs a superuser: the owner role, the reader group, the role that the
/// stand-in front knows, and the extension, which the owner may not install.
async fn as_superuser() -> Project {
    let url = std::env::var("SERVING_POSTGRES_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
        .expect("blocked: SERVING_POSTGRES_URL is not set");
    let admin = PgConfig::from_url(&url).expect("url");
    static ROOTS: std::sync::Once = std::sync::Once::new();
    ROOTS.call_once(|| tls::install_from_env().expect("extra TLS roots"));
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let org = OrgId::new(format!("p1313-{unique}"));
    let login = AppLogin::of(&org);
    let database = login.database().to_owned();
    let project = Project {
        roles: OrgRoles {
            owner: format!("p1313_owner_{unique}"),
            writer: format!("{database}_writer"),
            table_api: format!("{database}_table_api"),
        },
        front: format!("p1313_front_{unique}"),
        org,
        login,
        admin: admin.clone(),
    };
    let owner = &project.roles.owner;
    let mut session = admin.connect().await.expect("superuser");
    for sql in [
        format!("CREATE ROLE {owner} LOGIN CREATEDB CREATEROLE PASSWORD '{PASSWORD}'"),
        // An admin that is no superuser needs this to give the owner a database.
        format!("GRANT {owner} TO CURRENT_USER"),
        format!("GRANT pg_signal_backend TO {owner} WITH ADMIN OPTION"),
        format!(
            "DO $$ BEGIN {READER_LOCK} \
             IF to_regrole('stair_table_reader') IS NULL THEN CREATE ROLE stair_table_reader NOLOGIN; END IF; \
             GRANT stair_table_reader TO {owner} WITH ADMIN OPTION; END $$"
        ),
        format!(
            "CREATE ROLE \"{}\" LOGIN PASSWORD '{TOKEN}'",
            project.org.as_str()
        ),
        format!("CREATE DATABASE {} OWNER {owner}", project.front),
    ] {
        session.execute(&sql).await.expect("superuser setup");
    }
    session.close().await;
    let mut session = project.owner("postgres").await;
    session
        .execute(
            provision::render_org_database(&database)
                .expect("ddl")
                .sql(),
        )
        .await
        .expect("project database");
    session.close().await;
    let mut there = admin.clone();
    there.database = database;
    let mut session = there.connect().await.expect("superuser");
    session
        .execute_statement(&app_login::render_link_extension())
        .await
        .expect("extension");
    session
        .execute(&format!(
            "GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO {owner}"
        ))
        .await
        .expect("usage of the wrapper");
    session.close().await;
    project
}

/// The project's database as an apply leaves it, and the login, open.
async fn provisioned() -> (Project, PgSession) {
    let project = as_superuser().await;
    let database = project.login.database().to_owned();
    let mut owner = project.owner(&database).await;
    for role in [&project.roles.writer, &project.roles.table_api] {
        owner
            .execute(&format!("CREATE ROLE {role} LOGIN"))
            .await
            .expect("org role");
    }
    let schema = PgSchema::new("stair_lake").expect("schema");
    transaction(
        &mut owner,
        &provision::render_org_grants(&database, &schema, &project.roles).expect("grants"),
    )
    .await;
    let meta = provision::render_meta(&project.roles).expect("meta");
    transaction(&mut owner, &meta).await;
    // A second apply changes nothing.
    transaction(&mut owner, &meta).await;
    let mut maintenance = project.owner("postgres").await;
    transaction(
        &mut maintenance,
        &app_login::render_create_login(&project.login, &project.roles.owner).expect("login"),
    )
    .await;
    run(&mut owner, &app_login::render_login_grants(&project.login)).await;
    open(&mut maintenance, &project, PASSWORD).await;
    maintenance.close().await;
    (project, owner)
}

async fn open(maintenance: &mut PgSession, project: &Project, password: &str) {
    let verifier = stair_bridge::scram_verifier(password, &[13; 16]);
    let plaintext = Secret::new(password.to_owned());
    // As the controller: a server such as Neon takes no verifier.
    let password = match std::env::var("STAIR_ORG_PG_PASSWORD_MODE").as_deref() {
        Ok("plaintext") => LoginPassword::Plaintext(&plaintext),
        _ => LoginPassword::Verifier(&verifier),
    };
    let open = app_login::render_open_login(&project.login, password).expect("open");
    transaction(maintenance, &open).await;
}

async fn destroy(project: Project, owner: PgSession) {
    owner.close().await;
    let mut session = project.owner("postgres").await;
    let database = provision::render_drop_database(project.login.database()).expect("drop");
    run(
        &mut session,
        &[database, app_login::render_drop_login(&project.login)],
    )
    .await;
    for sql in [
        format!("DROP ROLE {}", project.roles.writer),
        format!("DROP ROLE {}", project.roles.table_api),
        format!("DROP DATABASE {} WITH (FORCE)", project.front),
    ] {
        session.execute(&sql).await.expect("cleanup");
    }
    session.close().await;
    let mut admin = project.admin.connect().await.expect("superuser");
    for role in [project.org.as_str(), project.roles.owner.as_str()] {
        admin
            .execute(&format!("DROP ROLE \"{role}\""))
            .await
            .expect("cleanup");
    }
    // A later suite on this server has an owner of its own, which holds no `ADMIN` on a group
    // that this test left behind. A group with members is someone else's and stays.
    admin
        .execute(&format!(
            "DO $$ BEGIN {READER_LOCK} \
             IF NOT EXISTS (SELECT 1 FROM pg_auth_members WHERE roleid = to_regrole('stair_table_reader') \
             AND member <> to_regrole(current_user)) \
             THEN DROP ROLE IF EXISTS stair_table_reader; END IF; END $$"
        ))
        .await
        .expect("reader group");
    admin.close().await;
}

fn col(name: &str, ty: LogicalType, nullable: bool) -> ColumnDdl {
    ColumnDdl {
        name: ColumnName::new(name),
        ty,
        nullable,
    }
}

fn key(name: &str, column_id: u32) -> LakeKeyColumn {
    LakeKeyColumn {
        name: ColumnName::new(name),
        column_id,
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+ (SERVING_POSTGRES_URL)"]
async fn p1313_the_database_audit_takes_the_login_with_connect_only() {
    let (project, mut owner) = provisioned().await;
    let database = project.login.database().to_owned();
    let role = project.login.role().to_owned();
    owner
        .execute(&format!("COMMENT ON DATABASE {database} IS 'marker'"))
        .await
        .expect("marker");
    let audit = provision::audit_database(&database, &project.roles, "marker", None);
    assert_eq!(rows(&mut owner, &audit).await, [[""]]);
    owner
        .execute(&format!("GRANT TEMPORARY ON DATABASE {database} TO {role}"))
        .await
        .expect("grant");
    assert_eq!(
        rows(&mut owner, &audit).await,
        [[format!("database privilege of {role}")]]
    );
    owner
        .execute(&format!(
            "REVOKE TEMPORARY ON DATABASE {database} FROM {role}"
        ))
        .await
        .expect("revoke");
    owner
        .execute(&format!(
            "GRANT CONNECT ON DATABASE {database} TO pg_monitor"
        ))
        .await
        .expect("grant");
    assert_eq!(
        rows(&mut owner, &audit).await,
        [["database grantee pg_monitor"]]
    );
    owner
        .execute(&format!(
            "REVOKE CONNECT ON DATABASE {database} FROM pg_monitor"
        ))
        .await
        .expect("revoke");
    destroy(project, owner).await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+ (SERVING_POSTGRES_URL)"]
async fn p1313_a_new_password_ends_what_the_login_set_for_itself() {
    let (project, owner) = provisioned().await;
    let database = project.login.database().to_owned();
    let mut maintenance = project.owner("postgres").await;
    let attacker = project.sign_in(&database, PASSWORD).await.expect("sign in");
    let role = project.login.role();
    let timeout = read(&attacker, "SHOW statement_timeout").await;
    let memory = read(&attacker, "SHOW work_mem").await;
    attacker
        .batch_execute(&format!(
            "ALTER ROLE {role} PASSWORD 'p1313-Own_3h!Jd5#sBq8'; \
             ALTER ROLE {role} SET statement_timeout = '7s'; \
             ALTER ROLE {role} IN DATABASE {database} SET work_mem = '7MB'"
        ))
        .await
        .expect("a login may change itself");

    run(
        &mut maintenance,
        &[app_login::render_close_login(&project.login)],
    )
    .await;
    let observed = app_login::observe_login(&project.login);
    assert_eq!(rows(&mut maintenance, &observed).await, [["closed"]]);
    let connections = app_login::observe_login_connections(&project.login);
    for row in rows(&mut maintenance, &connections).await {
        let pid = row[0].parse().expect("pid");
        let ended = app_login::render_end_connection(pid);
        assert_eq!(rows(&mut maintenance, &ended).await, [["true"]]);
    }
    for _ in 0..50 {
        if rows(&mut maintenance, &connections).await.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(attacker.batch_execute("SELECT 1").await.is_err());
    open(&mut maintenance, &project, "p1313-Next_9c!Mw2#gHy4").await;
    assert_eq!(rows(&mut maintenance, &observed).await, [["open"]]);

    for old in [PASSWORD, "p1313-Own_3h!Jd5#sBq8"] {
        assert!(project.sign_in(&database, old).await.is_err(), "{old}");
    }
    let next = project
        .sign_in(&database, "p1313-Next_9c!Mw2#gHy4")
        .await
        .expect("new password");
    assert_eq!(read(&next, "SHOW statement_timeout").await, timeout);
    assert_eq!(read(&next, "SHOW work_mem").await, memory);
    drop(next);
    maintenance.close().await;
    destroy(project, owner).await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+ (SERVING_POSTGRES_URL)"]
async fn p1313_an_operational_view_reads_and_writes_and_nothing_else_is_reachable() {
    let (project, mut owner) = provisioned().await;
    let login = &project.login;
    script(
        &mut owner,
        "CREATE TABLE public.t_1 (id bigint PRIMARY KEY, title text); \
         ALTER TABLE public.t_1 ENABLE ROW LEVEL SECURITY",
    )
    .await;
    let label = ObjectName::new("tasks");
    let relation = PgRelation {
        schema: PgSchema::public(),
        table: ObjectName::new("t_1"),
    };
    let columns = [
        col("id", LogicalType::BigInt, false),
        col("title", LogicalType::Text, true),
    ];
    let view =
        app_login::render_table_view(login, &label, &relation, &columns, true).expect("view");
    transaction(&mut owner, &view).await;

    let app = project
        .sign_in(login.database(), PASSWORD)
        .await
        .expect("sign in");
    let write = "INSERT INTO tasks VALUES (1, 'a') RETURNING title";
    assert_eq!(read(&app, write).await, [["a"]]);
    let upsert = "INSERT INTO tasks VALUES (1, 'b') \
                  ON CONFLICT (id) DO UPDATE SET title = excluded.title RETURNING title";
    assert_eq!(read(&app, upsert).await, [["b"]]);
    let update = "UPDATE tasks SET title = 'c' WHERE id = 1 RETURNING id, title";
    assert_eq!(read(&app, update).await, [["1", "c"]]);
    let locked = "SELECT title FROM tasks WHERE id = 1 FOR UPDATE";
    assert_eq!(read(&app, locked).await, [["c"]]);
    let delete = "DELETE FROM tasks WHERE id = 1 RETURNING id";
    assert_eq!(read(&app, delete).await, [["1"]]);
    for sql in [
        "SELECT * FROM public.t_1",
        "SELECT * FROM stair_meta.saved_row",
        "SELECT * FROM stair_meta.table_binding",
        "CREATE TABLE public.mine (a int)",
        "CREATE TEMPORARY TABLE mine (a int)",
        "CREATE SCHEMA mine",
    ] {
        assert!(
            refused(&app, sql).await.contains("permission denied"),
            "{sql}"
        );
    }

    let relations = rows(&mut owner, &app_login::observe_public_relations(login)).await;
    assert!(relations.contains(&vec![
        "tasks".to_owned(),
        "v".to_owned(),
        "DELETE,INSERT,SELECT,UPDATE".to_owned()
    ]));
    assert!(relations.contains(&vec!["t_1".to_owned(), "r".to_owned(), String::new()]));
    assert_eq!(
        rows(&mut owner, &app_login::observe_columns("public")).await,
        [
            ["tasks", "id", "bigint", ""],
            ["tasks", "title", "text", "default"]
        ]
    );

    // A retired table is read only.
    let view =
        app_login::render_table_view(login, &label, &relation, &columns, false).expect("view");
    transaction(&mut owner, &view).await;
    read(&app, "SELECT * FROM tasks").await;
    assert!(refused(&app, write).await.contains("permission denied"));
    run(
        &mut owner,
        &[app_login::render_drop_view(&label).expect("drop")],
    )
    .await;
    assert!(
        refused(&app, "SELECT * FROM tasks")
            .await
            .contains("does not exist")
    );
    drop(app);
    destroy(project, owner).await;
}

/// The link to the stand-in front. It has no TLS, so the test takes the two options away that
/// ticket 3 proves against the real front.
async fn link(project: &Project, owner: &mut PgSession) {
    // Not loopback: the server asks there for no password, and the mapping of an owner that is no
    // superuser must use one.
    let address = owner
        .query_rows_text("SELECT host(inet_server_addr()), current_setting('port')")
        .await
        .expect("address");
    let address = FrontAddress {
        host: address[0][0].clone().expect("host"),
        port: address[0][1]
            .as_deref()
            .expect("port")
            .parse()
            .expect("port"),
    };
    let token = Secret::new(TOKEN.to_owned());
    let observed = app_login::observe_link(&token);
    assert_eq!(
        rows(&mut *owner, &observed).await,
        [["f", "f", "", "", "", "f"]]
    );
    run(
        owner,
        &[
            app_login::render_link_schema(),
            app_login::render_link_collation(),
            app_login::render_link_server(&address).expect("server"),
            app_login::render_link_mapping(
                &project.roles.owner,
                &project.org,
                &Secret::new("oldToken".to_owned()),
            )
            .expect("mapping"),
        ],
    )
    .await;
    assert_eq!(rows(&mut *owner, &observed).await[0][5], "f");
    run(
        owner,
        &[
            app_login::render_alter_link_mapping(&project.roles.owner, &token).expect("token"),
            app_login::render_alter_link_server(&address).expect("address"),
        ],
    )
    .await;
    let port = address.port.to_string();
    assert_eq!(
        rows(&mut *owner, &observed).await,
        [[
            "t",
            "t",
            address.host.as_str(),
            port.as_str(),
            project.org.as_str(),
            "t"
        ]]
    );
    owner
        .execute(&format!(
            "ALTER SERVER stair_link OPTIONS (SET dbname '{}', SET sslmode 'disable', \
             SET channel_binding 'disable')",
            project.front
        ))
        .await
        .expect("plain link");
}

async fn front_table(project: &Project, ddl: &str) {
    let mut session = project.owner(&project.front).await;
    script(
        &mut session,
        &format!(
            "CREATE SCHEMA IF NOT EXISTS org; {ddl}; \
             GRANT USAGE ON SCHEMA org TO \"{org}\"; \
             GRANT SELECT ON ALL TABLES IN SCHEMA org TO \"{org}\"",
            org = project.org.as_str()
        ),
    )
    .await;
    session.close().await;
}

/// Creates, in one transaction, a Lake table as the login sees it.
async fn lake_table(
    project: &Project,
    owner: &mut PgSession,
    label: &ObjectName,
    table_id: [u8; 16],
    columns: &[ColumnDdl],
    keys: &[LakeKeyColumn],
) {
    let login = &project.login;
    let mut sql = vec![app_login::render_foreign_table(label, columns).expect("foreign")];
    sql.extend(app_login::render_lake_view(login, label, columns).expect("view"));
    sql.extend(
        app_login::render_lake_inserts(login, label, table_id, columns, keys).expect("inserts"),
    );
    transaction(owner, &sql).await;
}

/// The cells of each saved row, joined by `|`, `NULL` as `-`, and then none saved.
async fn take_saved(owner: &mut PgSession) -> Vec<String> {
    let saved = owner
        .query_rows_text(
            "SELECT array_to_string(cells, '|', '-') FROM stair_meta.saved_row ORDER BY id",
        )
        .await
        .expect("saved");
    owner
        .execute("DELETE FROM stair_meta.saved_row")
        .await
        .expect("delete");
    saved
        .into_iter()
        .map(|row| row[0].clone().expect("cells"))
        .collect()
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+ (SERVING_POSTGRES_URL)"]
async fn p1313_a_lake_table_is_read_through_the_link_and_its_rows_are_saved() {
    let (project, mut owner) = provisioned().await;
    let login = &project.login;
    link(&project, &mut owner).await;
    front_table(
        &project,
        "CREATE TABLE org.events (id bigint, kind text, n integer, ok boolean, d float8, \
         at timestamptz, seen timestamp, raw bytea); \
         INSERT INTO org.events (id, kind) VALUES (7, 'there')",
    )
    .await;
    let label = ObjectName::new("events");
    let mut columns = vec![
        col("id", LogicalType::BigInt, false),
        col("kind", LogicalType::Text, true),
        col("n", LogicalType::Integer, true),
        col("ok", LogicalType::Boolean, true),
        col("d", LogicalType::DoublePrecision, true),
        col("at", LogicalType::Timestamptz, true),
        col("seen", LogicalType::Timestamp, true),
        col("raw", LogicalType::Bytea, true),
    ];
    let keys = [key("id", 1)];
    lake_table(&project, &mut owner, &label, [1; 16], &columns, &keys).await;

    let app = project
        .sign_in(login.database(), PASSWORD)
        .await
        .expect("sign in");
    assert_eq!(
        read(&app, "SELECT id, kind FROM events").await,
        [["7", "there"]]
    );
    app.batch_execute(
        "SET TIME ZONE 'Asia/Kolkata'; SET datestyle = 'German'; SET extra_float_digits = -15",
    )
    .await
    .expect("settings");
    app.batch_execute(
        "INSERT INTO events VALUES \
         (1, 'a', -2147483648, true, '-0', '2026-01-02 08:34:05.5+05:30', '2026-01-02 03:04:05.000001', NULL), \
         (2, '', NULL, false, 'NaN', NULL, NULL, NULL), \
         (3, NULL, 2, NULL, 1e-320, NULL, NULL, NULL), \
         (4, NULL, NULL, NULL, 0.1::float8 + 0.2::float8, NULL, NULL, NULL)",
    )
    .await
    .expect("insert");
    assert_eq!(
        take_saved(&mut owner).await,
        [
            "1|a|-2147483648|t|-0|2026-01-02 03:04:05.5+00|2026-01-02 03:04:05.000001|-",
            "2||-|f|NaN|-|-|-",
            "3|-|2|-|1e-320|-|-|-",
            "4|-|-|-|0.30000000000000004|-|-|-",
        ]
    );
    let large = "INSERT INTO events (id, kind) VALUES (5, repeat('x', 500000))";
    for (sql, part) in [
        ("INSERT INTO events (kind) VALUES ('a')", "\"id\""),
        (large, "larger than 500000"),
        (
            "INSERT INTO events (id, at) VALUES (5, 'infinity')",
            "\"at\"",
        ),
        (
            "INSERT INTO events (id, at) VALUES (5, '-infinity')",
            "\"at\"",
        ),
        (
            "INSERT INTO events (id, seen) VALUES (5, '10000-01-01')",
            "\"seen\"",
        ),
        (
            "INSERT INTO events (id, seen) VALUES (5, '0001-12-31 BC')",
            "\"seen\"",
        ),
        (
            "INSERT INTO events (id, raw) VALUES (5, '\\x00')",
            "\"raw\"",
        ),
    ] {
        let error = refused(&app, sql).await;
        assert!(error.contains(part), "{sql}: {error}");
    }

    // Every form of `ON CONFLICT` is refused; a text that only says so is a plain insert.
    for sql in [
        "INSERT INTO events (id) VALUES (1) ON CONFLICT DO NOTHING",
        "INSERT INTO events (id) VALUES (1) ON CONFLICT (id) DO NOTHING",
        "INSERT INTO events (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET kind = 'z'",
        "PREPARE p AS INSERT INTO events (id) VALUES (1) ON /* c */ CONFLICT DO NOTHING",
        "UPDATE events SET kind = 'z'",
        "DELETE FROM events",
    ] {
        refused(&app, sql).await;
    }
    assert!(take_saved(&mut owner).await.is_empty());
    app.batch_execute(
        "INSERT INTO events (id, kind) VALUES (1, 'ON CONFLICT DO NOTHING'); \
         PREPARE p (bigint) AS INSERT INTO events (id) VALUES ($1); EXECUTE p (2); \
         INSERT INTO events (id) SELECT 3; \
         WITH w AS (INSERT INTO events (id) VALUES (4) RETURNING id) \
         INSERT INTO events (id) SELECT id + 1 FROM w",
    )
    .await
    .expect("other forms");
    let copy = app
        .copy_in::<_, bytes::Bytes>("COPY events (id, kind) FROM STDIN")
        .await
        .expect("copy");
    let mut copy = std::pin::pin!(copy);
    copy.send(bytes::Bytes::from_static(b"6\tcopied\n"))
        .await
        .expect("copy row");
    assert_eq!(copy.finish().await.expect("copy end"), 1);
    assert_eq!(take_saved(&mut owner).await.len(), 6);
    // A rolled back transaction saves nothing.
    app.batch_execute("BEGIN; INSERT INTO events (id) VALUES (9); ROLLBACK")
        .await
        .expect("rollback");
    assert!(take_saved(&mut owner).await.is_empty());

    for sql in [
        "SELECT * FROM stair_link.events",
        "SELECT * FROM stair_meta.saved_row",
        "SELECT umoptions::text FROM pg_user_mappings WHERE umoptions IS NOT NULL",
    ] {
        match app.query(sql, &[]).await {
            Ok(found) => assert!(found.is_empty(), "{sql}"),
            Err(e) => assert!(message(&e).contains("permission denied"), "{sql}"),
        }
    }

    // A new column: the lock waits one second for a transaction that used the view, and the
    // grants, the trigger and the rule stay.
    app.batch_execute("BEGIN; INSERT INTO events (id) VALUES (10)")
        .await
        .expect("open");
    owner.begin().await.expect("begin");
    let mut locked = Ok(0);
    for statement in app_login::render_lock_view(&label).expect("lock") {
        locked = owner.execute_statement(&statement).await;
    }
    assert!(locked.is_err());
    owner.rollback().await.expect("rollback");
    app.batch_execute("COMMIT").await.expect("commit");
    front_table(&project, "ALTER TABLE org.events ADD COLUMN extra text").await;
    let extra = col("extra", LogicalType::Text, true);
    columns.push(extra.clone());
    let mut sql = app_login::render_lock_view(&label).expect("lock");
    sql.push(app_login::render_add_foreign_columns(&label, &[extra]).expect("add"));
    sql.extend(app_login::render_lake_view(login, &label, &columns).expect("view"));
    sql.extend(
        app_login::render_lake_inserts(login, &label, [1; 16], &columns, &keys).expect("inserts"),
    );
    transaction(&mut owner, &sql).await;
    app.batch_execute("INSERT INTO events (id, extra) VALUES (11, 'new')")
        .await
        .expect("new column");
    assert_eq!(read(&app, "SELECT extra FROM events").await, [["-"]]);
    let saved = take_saved(&mut owner).await;
    assert_eq!(saved, ["10|-|-|-|-|-|-|-", "11|-|-|-|-|-|-|-|new"]);
    refused(
        &app,
        "INSERT INTO events (id) VALUES (1) ON CONFLICT DO NOTHING",
    )
    .await;
    let foreign = rows(
        &mut owner,
        &app_login::observe_columns(app_login::LINK_SCHEMA),
    )
    .await;
    assert_eq!(foreign[1], ["events", "kind", "text", "lake"]);
    assert_eq!(foreign.len(), columns.len());

    // Retiring takes the insert away and leaves the read.
    let revoke = app_login::render_revoke_writes(login, &label).expect("revoke");
    run(&mut owner, &[revoke]).await;
    assert!(
        refused(&app, "INSERT INTO events (id) VALUES (12)")
            .await
            .contains("permission denied")
    );
    read(&app, "SELECT id FROM events").await;

    run(&mut owner, &[app_login::render_delete_saved_rows([1; 16])]).await;
    let drop_table = app_login::render_drop_lake(&label, [1; 16]).expect("drop");
    transaction(&mut owner, &drop_table).await;
    transaction(
        &mut owner,
        &app_login::render_drop_link(&project.roles.owner).expect("drop link"),
    )
    .await;
    drop(app);
    destroy(project, owner).await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+ (SERVING_POSTGRES_URL)"]
async fn p1313_a_composite_key_is_refused_past_the_codecs_limit() {
    let (project, mut owner) = provisioned().await;
    let login = &project.login;
    link(&project, &mut owner).await;
    // A label too long for a `put_` prefix.
    let long = "l".repeat(63);
    front_table(
        &project,
        &format!("CREATE TABLE org.{long} (a text, b text, c text)"),
    )
    .await;
    let label = ObjectName::new(long.clone());
    let columns = [
        col("a", LogicalType::Text, false),
        col("b", LogicalType::Varchar, false),
        col("c", LogicalType::Text, false),
    ];
    let keys = [key("a", 1), key("b", 2), key("c", 3)];
    lake_table(&project, &mut owner, &label, [2; 16], &columns, &keys).await;
    let app = project
        .sign_in(login.database(), PASSWORD)
        .await
        .expect("sign in");
    // `{"1":"…","2":"…","3":"…"}` is 22 bytes and the three texts; a quote counts twice.
    let insert = |last: usize| {
        format!(
            "INSERT INTO {long} VALUES (repeat('a', 1000), repeat('\"', 500), repeat('c', {last}))"
        )
    };
    app.batch_execute(&insert(26)).await.expect("2,048 bytes");
    let error = refused(&app, &insert(27)).await;
    assert!(error.contains("longer than 2048"), "{error}");
    let empty = format!("INSERT INTO {long} VALUES ('a', '', 'c')");
    assert!(refused(&app, &empty).await.contains("\"b\""));
    assert_eq!(take_saved(&mut owner).await.len(), 1);

    let counts = rows(&mut owner, &app_login::observe_saved_rows()).await;
    assert_eq!(counts, [["0", "0"]]);
    let writer = &project.roles.writer;
    assert_eq!(
        cell(
            &mut owner,
            &format!(
                "SELECT concat(has_table_privilege('{writer}', 'stair_meta.saved_row', 'SELECT'), \
                 has_table_privilege('{writer}', 'stair_meta.saved_row', 'DELETE'), \
                 has_column_privilege('{writer}', 'stair_meta.saved_row', 'refused', 'UPDATE'), \
                 has_table_privilege('{writer}', 'stair_meta.saved_row', 'INSERT'))"
            )
        )
        .await,
        "tttf"
    );
    drop(app);
    let drop_table = app_login::render_drop_lake(&label, [2; 16]).expect("drop");
    transaction(&mut owner, &drop_table).await;
    destroy(project, owner).await;
}

/// The row of the check for `database`: its second cell, or `None` when it is not listed.
async fn listed(
    session: &mut PgSession,
    login: &AppLogin,
    catalog: Option<&str>,
    database: &str,
) -> Option<String> {
    rows(session, &app_login::observe_open_databases(login, catalog))
        .await
        .into_iter()
        .find(|row| row[0] == database)
        .map(|row| row[1].clone())
}

/// Inside the caller's transaction: the vendors' roles, and both names open to `PUBLIC`.
async fn open_the_vendors_names(session: &mut PgSession) {
    script(
        session,
        "CREATE ROLE cloud_admin; CREATE ROLE supabase_admin; CREATE ROLE p1313_other; \
         GRANT CONNECT ON DATABASE postgres TO PUBLIC; \
         GRANT CONNECT ON DATABASE template1 TO PUBLIC",
    )
    .await;
}

async fn own(session: &mut PgSession, database: &str, owner: &str) {
    script(
        session,
        &format!("ALTER DATABASE {database} OWNER TO {owner}"),
    )
    .await;
}

/// V35 and V36: only the three pairs of D1 are let through, and none of them when stair uses
/// it: the check runs in it, or it has the catalog's name. The owners change in transactions that
/// are rolled back. The check runs in a third database, because it always lists its own.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL of a superuser"]
async fn p1313_only_the_three_vendor_pairs_are_let_through() {
    const THIRD: &str = "p1313_third";
    let admin = PgConfig::from_url(&std::env::var("SERVING_POSTGRES_URL").expect("url"))
        .expect("SERVING_POSTGRES_URL");
    let mut here = admin.connect().await.expect("superuser");
    script(&mut here, &format!("DROP DATABASE IF EXISTS {THIRD}")).await;
    script(&mut here, &format!("CREATE DATABASE {THIRD}")).await;
    let mut elsewhere = admin.clone();
    THIRD.clone_into(&mut elsewhere.database);
    let mut su = elsewhere.connect().await.expect("third database");
    let login = AppLogin::of(&OrgId::new("p1313vendor"));
    let template = app_login::observe_vendor_template1();

    su.begin().await.expect("begin");
    open_the_vendors_names(&mut su).await;
    for (database, owner, pair) in [
        ("postgres", "cloud_admin", true),
        ("template1", "cloud_admin", true),
        ("template1", "supabase_admin", true),
        ("postgres", "supabase_admin", false),
        ("postgres", "p1313_other", false),
        ("template1", "p1313_other", false),
    ] {
        own(&mut su, database, owner).await;
        let found = listed(&mut su, &login, None, database).await;
        assert_eq!(
            found.as_deref(),
            (!pair).then_some("f"),
            "{database} of {owner}"
        );
        if database == "template1" {
            let vendors = if pair { "t" } else { "f" };
            assert_eq!(rows(&mut su, &template).await, [[vendors]], "{owner}");
        }
    }

    // A pair with the catalog's name is listed; an open database of another owner stays so.
    own(&mut su, "postgres", "cloud_admin").await;
    let catalog = Some("postgres");
    assert_eq!(
        listed(&mut su, &login, catalog, "postgres")
            .await
            .as_deref(),
        Some("t")
    );
    assert_eq!(
        listed(&mut su, &login, catalog, "template1")
            .await
            .as_deref(),
        Some("f")
    );
    assert_eq!(
        listed(&mut su, &login, Some("p1313_catalog"), "postgres").await,
        None
    );
    su.rollback().await.expect("rollback");
    su.close().await;

    // The pair that the check runs in, as the maintenance database, is listed.
    here.begin().await.expect("begin");
    open_the_vendors_names(&mut here).await;
    own(&mut here, "postgres", "cloud_admin").await;
    assert_eq!(
        cell(&mut here, "SELECT current_database()").await,
        "postgres"
    );
    assert_eq!(
        listed(&mut here, &login, None, "postgres").await.as_deref(),
        Some("t")
    );
    here.rollback().await.expect("rollback");

    script(&mut here, &format!("DROP DATABASE {THIRD} WITH (FORCE)")).await;
    here.close().await;
}
