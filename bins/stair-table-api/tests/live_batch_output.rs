// SPDX-License-Identifier: Apache-2.0
//! A materialized view read end to end (P12.40 V29): HTTP in, a real Postgres 16 out.
//!
//! Ignored, and a no-op without `SERVING_POSTGRES_URL`. Run one thread at a time:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-table-api --test live_batch_output -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::Request;
use stair_bridge::provision::org_db_secret;
use stair_bridge::{LakeTableRef, PgConfig, SecretSource};
use stair_log::MemLog;
use stair_table::{
    AuthMode, Bounds, ColumnName, LogFormat, OrgDatabases, OrgId, Page, PhysicalTableId,
    ResolvedTable, SecretRef, TableDirectory, TableError, TableName, TableService, TableShape,
    TableSummary, WriteMode,
};
use stair_table_api::logs::SharedLog;
use stair_table_api::rest::{AppState, stage::Stage};
use stair_table_api::{Limits, router};
use tower::ServiceExt;

const COLUMN_TTL: Duration = Duration::from_secs(1);

/// The controller's answer for one view: identity, the key and the `view` shape.
struct Output {
    secret: SecretRef,
}

#[async_trait]
impl TableDirectory for Output {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        if name.as_str() != "lake_smoke_result" {
            return Err(TableError::NotFound);
        }
        Ok(ResolvedTable {
            engine_owned: false,
            org: org.clone(),
            name: name.clone(),
            physical: PhysicalTableId::new("batch:stair_lake.b_lake_smoke_result"),
            table_id: [7; 16],
            definition_version: 1,
            schema_revision: 0,
            columns: Vec::new(),
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::View {
                table: LakeTableRef {
                    namespace: "stair_lake".to_owned(),
                    table: "b_lake_smoke_result".to_owned(),
                },
            },
            catalog_revision: 1,
            org_db_secret_ref: self.secret.clone(),
            kafka_secret_ref: None,
        })
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
        Ok(Vec::new())
    }
}

async fn send(app: &axum::Router, method: &str, uri: &str, body: &str) -> (u16, String, String) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status().as_u16();
    let allow = response
        .headers()
        .get("allow")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        String::from_utf8(bytes.to_vec()).expect("utf8"),
        allow,
    )
}

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("json body")
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn a_view_is_readable_and_never_writable_over_http() {
    let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
        return;
    };
    let org = "acme";
    let database = format!("batchout_{}", std::process::id());
    let role = format!("{database}_api");
    let mut server = PgConfig::from_url(&url)
        .expect("url")
        .connect()
        .await
        .expect("server");
    server
        .execute(&format!("CREATE DATABASE {database}"))
        .await
        .expect("database");
    server
        .execute(
            "DO $$ BEGIN CREATE ROLE stair_table_reader NOLOGIN; \
             EXCEPTION WHEN duplicate_object THEN NULL; END $$",
        )
        .await
        .expect("reader group");
    server
        .execute(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'pw' NOSUPERUSER NOBYPASSRLS IN ROLE stair_table_reader"
        ))
        .await
        .expect("role");
    let mut config = PgConfig::from_url(&url).expect("url");
    config.database.clone_from(&database);
    let (host, port) = (config.host.clone(), config.port);
    let mut admin = config.connect().await.expect("admin");
    admin.ensure_table_api_request().await.expect("requests");
    for sql in [
        format!("GRANT CONNECT ON DATABASE {database} TO {role}"),
        format!("GRANT USAGE ON SCHEMA stair_meta TO {role}"),
        format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO {role}"),
    ] {
        admin.execute(&sql).await.expect(&sql);
    }
    let secret = org_db_secret(org);
    // SAFETY: ignored live tests run `--test-threads=1`.
    unsafe {
        std::env::set_var(
            secret.as_str(),
            format!("postgres://{role}:pw@{host}:{port}/{database}"),
        );
    }
    let service = TableService::new(
        Arc::new(Output {
            secret: SecretRef::new(secret.as_str()),
        }),
        Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
        Arc::new(OrgDatabases::new(
            SecretSource::from_env(),
            AuthMode::Enforce,
        )),
        None,
        Bounds::default(),
        COLUMN_TTL,
    );
    let app = router(AppState {
        service: Arc::new(service),
        limits: Arc::new(Limits::default()),
        stage: Stage::V1,
        auth_mode: AuthMode::Enforce,
    });
    let table = format!("/v1/orgs/{org}/tables/lake_smoke_result");
    let statements_route = format!("/v1/orgs/{org}/statements");

    let (before, _, _) = send(&app, "GET", &table, "").await;

    // The worker's side: schema and relation as the writer, with the reader grant.
    for sql in [
        "CREATE SCHEMA stair_lake".to_owned(),
        "CREATE TABLE stair_lake.b_lake_smoke_result (id bigint PRIMARY KEY, note text)".to_owned(),
        "INSERT INTO stair_lake.b_lake_smoke_result VALUES (1, 'a'), (2, 'b'), (3, 'c')".to_owned(),
        "REVOKE ALL ON stair_lake.b_lake_smoke_result FROM PUBLIC".to_owned(),
        "GRANT SELECT ON stair_lake.b_lake_smoke_result TO stair_table_reader".to_owned(),
        format!("GRANT USAGE ON SCHEMA stair_lake TO {role}"),
    ] {
        admin.execute(&sql).await.expect(&sql);
    }
    let (status, rows, _) = send(
        &app,
        "GET",
        &format!("{table}?id=gt.1&order=id.desc&limit=5"),
        "",
    )
    .await;
    let (sql_status, sql_rows, _) = send(
        &app,
        "POST",
        &statements_route,
        r#"{"statement":"select * from lake_smoke_result where id > 1 order by id desc limit 5"}"#,
    )
    .await;
    let (write, write_body, allow) = send(&app, "POST", &table, r#"{"id":9,"note":"x"}"#).await;
    admin
        .execute("ALTER TABLE stair_lake.b_lake_smoke_result ADD COLUMN extra text")
        .await
        .expect("widen");
    tokio::time::sleep(COLUMN_TTL + Duration::from_millis(300)).await;
    let (_, described, _) = send(&app, "GET", &format!("{table}/describe"), "").await;
    let count = admin
        .query_i64("SELECT count(*) FROM stair_lake.b_lake_smoke_result")
        .await
        .expect("count");

    drop(admin);
    server
        .execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .await
        .expect("drop database");
    server
        .execute(&format!("DROP ROLE {role}"))
        .await
        .expect("drop role");

    assert_eq!(before, 404, "no relation yet");
    let expected = json(r#"[{"id":3,"note":"c"},{"id":2,"note":"b"}]"#);
    assert_eq!((status, json(&rows)), (200, expected.clone()), "GET");
    assert_eq!(sql_status, 200, "POST /statements: {sql_rows}");
    assert_eq!(
        json(&sql_rows)["result"]["data_array"],
        json(r#"[[3,"c"],[2,"b"]]"#),
        "POST /statements"
    );
    assert_eq!(write, 405, "{write_body}");
    assert_eq!(allow, "GET");
    assert!(write_body.contains("table_read_only"), "{write_body}");
    assert_eq!(count, 3, "the refused write stored nothing");
    let described = json(&described);
    assert_eq!(described["producer"], "view");
    let names: Vec<_> = described["columns"]
        .as_array()
        .expect("columns")
        .iter()
        .map(|c| c["name"].as_str().expect("name").to_owned())
        .collect();
    assert_eq!(names, ["id", "note", "extra"]);
}
