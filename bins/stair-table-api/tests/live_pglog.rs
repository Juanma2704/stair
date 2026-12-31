// SPDX-License-Identifier: Apache-2.0
//! V34: a Lake append through `OrgPgLogs` against a real Postgres.
//!
//! Needs an operator-provided disposable Postgres 13 or newer, plain TCP:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-table-api --test live_pglog -- --ignored --test-threads=1
//! ```
//!
//! The test creates and drops its own database. Its record is small, so no object store is used.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use stair_bridge::provision::{
    OrgRoles, observe_log_stream, render_log_stream, render_meta, render_org_database,
};
use stair_bridge::{PgConfig, PgLog, PgLogConfig, SecretSource};
use stair_codec::{
    ColumnId, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision, TableId, WriteMode,
};
use stair_log::{Partition, ReadFrom, StreamId, read_checked};
use stair_table::{
    AuthMode, Bounds, ChangeLogs, ColumnDecl, ColumnName, LakeProducer, LogFormat, OnDuplicate,
    OrgDatabases, OrgId, Page, PhysicalTableId, PositionToken, Principal, ResolvedTable, Row,
    Scalar, SecretRef, TableDirectory, TableError, TableName, TableService, TableShape, WriteOp,
    WriteRequest, WriterId,
};
use stair_table_api::logs::OrgPgLogs;
use tokio::time::timeout;
use tokio_postgres::Client;

const BLOCKED: &str = "blocked: the operator must set SERVING_POSTGRES_URL";
const SECRET_NAME: &str = "wire-live-org-db";
const APPENDER_APPLICATION: &str = "stair-pglog-appender";
const ROW_BYTES: usize = 2048;
const READ_WAIT: Duration = Duration::from_secs(10);

fn serving_url() -> String {
    match std::env::var("SERVING_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => panic!("{BLOCKED}"),
    }
}

/// `url` with its path replaced by `database`.
fn url_for(url: &str, database: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("SERVING_POSTGRES_URL scheme");
    let authority = rest.split(['/', '?']).next().expect("authority");
    format!("{scheme}://{authority}/{database}")
}

async fn client_for(url: &str) -> Client {
    let config: tokio_postgres::Config = url.parse().expect("postgres url");
    let (client, connection) = config
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect (is SERVING_POSTGRES_URL up?)");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

struct OneTable(ResolvedTable);

#[async_trait]
impl TableDirectory for OneTable {
    async fn resolve(&self, _: &OrgId, _: &TableName) -> Result<ResolvedTable, TableError> {
        Ok(self.0.clone())
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<stair_table::TableSummary>, TableError> {
        unreachable!("the test only writes")
    }
}

fn lake_table(stream: &str) -> ResolvedTable {
    let revision = Revision::new(1).expect("revision");
    let layout = LakeLayout::new(LayoutSpec {
        table: TableId([5; 16]),
        revision,
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![LakeColumn {
            id: ColumnId::new(1).expect("column"),
            ty: LakeType::Varchar,
            nullable: true,
            added_in: revision,
            dropped_in: None,
        }],
        key: vec![],
        record_id_inputs: vec![],
    })
    .expect("layout");
    ResolvedTable {
        engine_owned: false,
        org: OrgId::new("acme"),
        name: TableName::new("orders"),
        physical: PhysicalTableId::new("phys-orders"),
        table_id: [5; 16],
        definition_version: 1,
        schema_revision: 1,
        columns: vec![ColumnDecl {
            name: ColumnName::new("note"),
            data_type: "varchar".into(),
            nullable: true,
            column_id: 1,
        }],
        key: vec![],
        write_mode: WriteMode::AppendOnly,
        barrier_open: false,
        read_only: false,
        shape: TableShape::Lake {
            producer: LakeProducer::KafkaTopic,
            stream: StreamId::new(stream),
            sink_writer: WriterId::new("postgres.org"),
            layout,
        },
        catalog_revision: 1,
        org_db_secret_ref: SecretRef::new(SECRET_NAME),
        kafka_secret_ref: None,
    }
}

fn insert(table: &ResolvedTable) -> WriteRequest {
    WriteRequest {
        org: table.org.clone(),
        principal: Principal::org(&table.org),
        table: table.name.clone(),
        op: WriteOp::Insert {
            rows: vec![Row::new(vec![(
                "note".into(),
                Scalar::Text("x".repeat(ROW_BYTES)),
            )])],
            on_duplicate: OnDuplicate::Fail,
            on_conflict: None,
        },
        returning: None,
        count: false,
        expect_one: false,
        idempotency_key: None,
        token: None,
        schema_revision: None,
    }
}

#[tokio::test]
#[ignore]
async fn wire_live_append() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let url = serving_url();
    let admin = client_for(&url).await;
    let database = format!("table_api_pglog_{}", std::process::id());
    let roles = OrgRoles {
        owner: admin
            .query_one("SELECT current_user::text", &[])
            .await
            .expect("owner")
            .get(0),
        writer: format!("{database}_writer"),
        table_api: format!("{database}_api"),
    };
    admin
        .batch_execute(render_org_database(&database).expect("ddl").sql())
        .await
        .expect("create database");
    admin
        .batch_execute(&format!(
            "CREATE ROLE \"{}\" LOGIN; CREATE ROLE \"{}\" LOGIN",
            roles.writer, roles.table_api
        ))
        .await
        .expect("roles");

    let outcome = append_through_org_logs(&url, &database, &roles).await;

    let _ = admin
        .batch_execute(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"))
        .await;
    let _ = admin
        .batch_execute(&format!(
            "DROP ROLE \"{}\"; DROP ROLE \"{}\"",
            roles.writer, roles.table_api
        ))
        .await;
    outcome
}

async fn append_through_org_logs(url: &str, database: &str, roles: &OrgRoles) {
    let org_url = url_for(url, database);
    let db = client_for(&org_url).await;
    for statement in render_meta(roles).expect("meta") {
        db.batch_execute(statement.sql()).await.expect("meta DDL");
    }
    let stream = format!("stair.acme.lake.{database}");
    let mut session = PgConfig::from_url(&org_url)
        .expect("org url")
        .connect()
        .await
        .expect("session");
    for statement in render_log_stream(&stream).expect("stream") {
        session.execute_statement(&statement).await.expect("insert");
    }
    let seen = session
        .query_row_text(&observe_log_stream(&stream))
        .await
        .expect("observe");
    assert_eq!(seen[0].as_deref(), Some("live"));

    let secrets_dir = std::env::temp_dir().join(format!("wire_live_append_{}", std::process::id()));
    std::fs::create_dir_all(&secrets_dir).expect("secrets dir");
    std::fs::write(secrets_dir.join(SECRET_NAME), &org_url).expect("secret file");
    // SAFETY: the live suite runs with --test-threads=1, so no other thread reads the environment.
    unsafe {
        std::env::set_var("STAIR_PGLOG_BUCKET", "unused");
        std::env::set_var("STAIR_PGLOG_PREFIX", "wire");
        std::env::set_var("STAIR_PGLOG_REGION", "us-east-1");
    }
    let secrets = SecretSource::with_root(&secrets_dir);
    let logs = Arc::new(OrgPgLogs::new(secrets.clone(), Duration::from_secs(1)));
    let table = lake_table(&stream);
    let service = TableService::new(
        Arc::new(OneTable(table.clone())),
        logs.clone(),
        Arc::new(OrgDatabases::new(secrets.clone(), AuthMode::Off)),
        None,
        Bounds::default(),
        std::time::Duration::from_secs(1),
    );

    let first = service.write(insert(&table)).await.expect("first append");
    let second = service.write(insert(&table)).await.expect("second append");

    for reply in [&first, &second] {
        assert_eq!(logs.format(), LogFormat::PG_1);
        PositionToken::decode(&reply.token, &table.physical, &LogFormat::PG_1)
            .expect("a pg/1 token");
        assert!(
            reply
                .lake
                .as_ref()
                .is_some_and(|rows| rows[0].status == "appended")
        );
    }
    let appenders: i64 = db
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND datname = $2",
            &[&APPENDER_APPLICATION, &database],
        )
        .await
        .expect("pg_stat_activity")
        .get(0);
    assert_eq!(appenders, 1, "one appender connection for one org");

    let reader = PgLog::connect(
        PgLogConfig::from_env(PgConfig::from_url(&org_url).expect("org url"), &secrets)
            .expect("pglog env"),
    )
    .await
    .expect("reader");
    let stream_id = StreamId::new(stream);
    let mut records = read_checked(&reader, &stream_id, Partition::new(0), ReadFrom::Start)
        .await
        .expect("read");
    for _ in 0..2 {
        let record = timeout(READ_WAIT, records.next())
            .await
            .expect("record in time")
            .expect("stream open")
            .expect("record");
        let value = record.value.expect("a value, not a tombstone");
        assert!(value.len() > ROW_BYTES, "the 2 KiB row is in the record");
    }
    std::fs::remove_dir_all(&secrets_dir).expect("remove secrets dir");
}
