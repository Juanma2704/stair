// SPDX-License-Identifier: Apache-2.0
//! Phase 15 file routes in process: `tower::ServiceExt::oneshot` against `rest::files::routes`
//! over a `FileService` on `MemBlobs` and a scripted directory (program § 5).
//!
//! The validation cases need no database. The ignored cases run on the live org-database
//! harness and need an operator-provided disposable Postgres 16+:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-table-api --test files_routes -- --ignored --test-threads=1
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, Response};
use serde_json::{Value, json};
use stair_bridge::SecretSource;
use stair_bridge::provision::{OrgRoles, render_files};
use stair_codec::WriteMode;
use stair_files::{BlobStore, FileService, FileSettings, MemBlobs};
use stair_table::{
    AuthMode, ColumnName, OrgDatabases, OrgId, Page, PgRelation, PhysicalTableId, Principal,
    ResolvedTable, SecretRef, TableDirectory, TableError, TableName, TableShape, TableSummary,
};
use stair_table_api::Limits;
use stair_table_api::rest::files::{FilesState, routes};
use tokio_postgres::Client;
use tower::ServiceExt;

const SECRET: &str = "files-route-org-db";
const BASE: &str = "/v1/orgs/acme/files";

struct Scripted;

#[async_trait]
impl TableDirectory for Scripted {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        if org.as_str() != "acme" || name.as_str() != "files" {
            return Err(TableError::NotFound);
        }
        Ok(ResolvedTable {
            engine_owned: true,
            org: org.clone(),
            name: name.clone(),
            physical: PhysicalTableId::new("files"),
            table_id: [9; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: Vec::new(),
            key: vec![ColumnName::new("version")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "stair_files".into(),
                    table: "files".into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new(SECRET),
            kafka_secret_ref: None,
        })
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
        unreachable!("the routes never list tables")
    }
}

fn app(orgs: Arc<OrgDatabases>, blobs: Arc<MemBlobs>, settings: FileSettings) -> Router {
    let limits = Arc::new(Limits::default());
    let files = FileService::new(
        Arc::new(Scripted),
        orgs,
        blobs as Arc<dyn BlobStore>,
        settings,
        limits.bounds.clone(),
    );
    // Stands in for `authenticate`, which puts the verified caller in the extensions.
    routes(FilesState {
        files: Arc::new(files),
        limits,
    })
    .layer(axum::middleware::map_request(
        |mut request: Request<Body>| async move {
            request
                .extensions_mut()
                .insert(Principal::user("tester", false).expect("principal"));
            request
        },
    ))
}

/// A router whose database is never reached: every case here refuses before any I/O.
fn offline() -> Router {
    app(
        Arc::new(OrgDatabases::new(
            SecretSource::from_env(),
            AuthMode::Enforce,
        )),
        Arc::new(MemBlobs::new()),
        FileSettings::default(),
    )
}

async fn call(app: &Router, method: &str, uri: &str, body: Option<Value>) -> (u16, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(body.map_or_else(Body::empty, |json| Body::from(json.to_string())))
        .expect("request");
    let response: Response<Body> = app.clone().oneshot(request).await.expect("response");
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn upload_body(path: &str, size: u64) -> Value {
    json!({"path": path, "size": size, "content_type": "text/plain", "sha256": "ab".repeat(32)})
}

#[tokio::test]
async fn validation_refuses_before_any_database_call() {
    let app = offline();
    let five_gib_plus = 5_u64 * 1024 * 1024 * 1024 + 1;
    let cases: [(&str, String, Option<Value>, u16, &str); 14] = [
        (
            "POST",
            format!("{BASE}/uploads"),
            Some(upload_body("/bad", 1)),
            400,
            "invalid_path",
        ),
        (
            "POST",
            format!("{BASE}/uploads"),
            Some(upload_body("a//b", 1)),
            400,
            "invalid_path",
        ),
        (
            "POST",
            format!("{BASE}/uploads"),
            Some(upload_body("a", 0)),
            400,
            "invalid_request",
        ),
        (
            "POST",
            format!("{BASE}/uploads"),
            Some(upload_body("a", five_gib_plus)),
            413,
            "file_too_large",
        ),
        (
            "POST",
            format!("{BASE}/uploads"),
            Some(json!({"path": "a"})),
            400,
            "invalid_request",
        ),
        (
            "POST",
            format!("{BASE}/uploads"),
            Some(json!([1])),
            400,
            "invalid_request",
        ),
        (
            "POST",
            format!("{BASE}/uploads/not-a-uuid/register"),
            None,
            404,
            "upload_not_found",
        ),
        (
            "GET",
            format!("{BASE}/download?path=a&expires_in=601"),
            None,
            400,
            "invalid_request",
        ),
        (
            "GET",
            format!("{BASE}/download?path=a&version=zzz"),
            None,
            400,
            "invalid_request",
        ),
        (
            "GET",
            format!("{BASE}/download?path=a&other=1"),
            None,
            400,
            "invalid_request",
        ),
        (
            "GET",
            format!("{BASE}?limit=0"),
            None,
            400,
            "invalid_request",
        ),
        (
            "GET",
            format!("{BASE}?order=sideways"),
            None,
            400,
            "invalid_request",
        ),
        (
            "GET",
            format!("{BASE}?prefix=%2Fa"),
            None,
            400,
            "invalid_request",
        ),
        ("DELETE", BASE.to_owned(), None, 400, "invalid_request"),
    ];
    for (method, uri, body, status, code) in cases {
        let (got, json) = call(&app, method, &uri, body).await;
        assert_eq!(
            (got, json["code"].as_str()),
            (status, Some(code)),
            "{method} {uri} {json}"
        );
        assert!(
            json["message"].is_string() && json["retryable"].is_string(),
            "{json}"
        );
    }
    // An unknown org is the table error shape, 404 not_found.
    let (status, json) = call(
        &app,
        "POST",
        "/v1/orgs/ghost/files/uploads",
        Some(upload_body("a", 1)),
    )
    .await;
    assert_eq!((status, json["code"].as_str()), (404, Some("not_found")));
    // An org name no org can have is also 404 before any lookup.
    let (status, _) = call(&app, "GET", "/v1/orgs/%2E%2E%5Cx/files", None).await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn a_body_over_the_limit_is_refused() {
    let app = offline();
    let big = "x".repeat(Limits::default().max_body_bytes + 1);
    let (status, json) = call(
        &app,
        "POST",
        &format!("{BASE}/uploads"),
        Some(json!({"path": big})),
    )
    .await;
    assert_eq!(
        (status, json["code"].as_str()),
        (413, Some("invalid_record"))
    );
}

// ----- live harness -----

fn serving_url() -> String {
    match std::env::var("SERVING_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => panic!("blocked: the operator must set SERVING_POSTGRES_URL"),
    }
}

fn url_with(url: &str, database: &str, credentials: Option<(&str, &str)>) -> String {
    let (scheme, rest) = url.split_once("://").expect("scheme");
    let authority = rest.split(['/', '?']).next().expect("authority");
    let (own, host) = authority
        .rsplit_once('@')
        .map_or(("", authority), |(c, h)| (c, h));
    let credentials = credentials.map_or(own.to_owned(), |(u, p)| format!("{u}:{p}"));
    let at = if credentials.is_empty() {
        String::new()
    } else {
        format!("{credentials}@")
    };
    format!("{scheme}://{at}{host}/{database}")
}

async fn client(url: &str) -> Client {
    let config: tokio_postgres::Config = url.parse().expect("postgres url");
    let (client, connection) = config
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

struct Live {
    app: Router,
    blobs: Arc<MemBlobs>,
    owner: Client,
    admin: Client,
    database: String,
    dir: std::path::PathBuf,
}

async fn live(name: &str, settings: FileSettings) -> Live {
    let url = serving_url();
    let admin = client(&url).await;
    let database = format!("p15r_{name}_{}", std::process::id());
    let api = format!("{database}_api");
    for sql in [
        format!("DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"),
        format!("DROP ROLE IF EXISTS \"{api}\""),
        format!("CREATE ROLE \"{api}\" LOGIN PASSWORD 'p15'"),
        format!("CREATE DATABASE \"{database}\""),
    ] {
        admin.batch_execute(&sql).await.expect(&sql);
    }
    let owner = client(&url_with(&url, &database, None)).await;
    let roles = OrgRoles {
        owner: "o".into(),
        writer: "w".into(),
        table_api: api.clone(),
    };
    for stmt in render_files(&roles).expect("render") {
        owner
            .batch_execute(stmt.sql())
            .await
            .unwrap_or_else(|error| panic!("{}: {error:?}", stmt.sql()));
    }
    let dir = std::env::temp_dir().join(format!("files_routes_{name}_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(
        dir.join(SECRET),
        url_with(&url, &database, Some((&api, "p15"))),
    )
    .expect("secret");
    let orgs = Arc::new(OrgDatabases::new(
        SecretSource::with_root(&dir),
        AuthMode::Enforce,
    ));
    let blobs = Arc::new(MemBlobs::new());
    Live {
        app: app(orgs, Arc::clone(&blobs), settings),
        blobs,
        owner,
        admin,
        database,
        dir,
    }
}

impl Live {
    async fn finish(self) {
        drop(self.owner);
        let _ = self
            .admin
            .batch_execute(&format!("DROP DATABASE \"{}\" WITH (FORCE)", self.database))
            .await;
        let _ = self
            .admin
            .batch_execute(&format!("DROP ROLE \"{}_api\"", self.database))
            .await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }

    /// Issue, put the bytes, register. Returns the file row and the upload id.
    async fn upload(&self, path: &str, size: u64) -> (Value, String) {
        let (status, issued) = call(
            &self.app,
            "POST",
            &format!("{BASE}/uploads"),
            Some(upload_body(path, size)),
        )
        .await;
        assert_eq!(status, 201, "{issued}");
        let id = issued["upload_id"].as_str().expect("upload id").to_owned();
        self.blobs.put(&format!("orgs/acme/blobs/{id}"), size);
        let (status, row) = call(
            &self.app,
            "POST",
            &format!("{BASE}/uploads/{id}/register"),
            None,
        )
        .await;
        assert_eq!(status, 200, "{row}");
        (row, id)
    }
}

fn is_rfc3339_seconds(text: &str) -> bool {
    let bytes = text.as_bytes();
    text.len() == 20
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[10] == b'T'
        && bytes[13] == b':'
        && bytes[16] == b':'
        && bytes[19] == b'Z'
        && text
            .bytes()
            .enumerate()
            .all(|(i, b)| matches!(i, 4 | 7 | 10 | 13 | 16 | 19) || b.is_ascii_digit())
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn every_route_answers_its_documented_shape() {
    let live = live(
        "shapes",
        FileSettings {
            pending_cap: 3,
            ..FileSettings::default()
        },
    )
    .await;

    let (status, issued) = call(
        &live.app,
        "POST",
        &format!("{BASE}/uploads"),
        Some(upload_body("reports/q3.pdf", 2048)),
    )
    .await;
    assert_eq!(status, 201);
    assert_eq!(issued["url"]["method"], "PUT");
    assert!(
        is_rfc3339_seconds(issued["url"]["expires_at"].as_str().expect("expires_at")),
        "{issued}"
    );
    assert_eq!(issued["url"]["headers"]["content-length"], "2048");
    assert_eq!(issued["url"]["headers"]["if-none-match"], "*");
    let id = issued["upload_id"].as_str().expect("id").to_owned();

    // Register before the bytes: rejected (409), and a repeat is still rejected.
    let register = format!("{BASE}/uploads/{id}/register");
    let (status, json) = call(&live.app, "POST", &register, None).await;
    assert_eq!(
        (status, json["code"].as_str()),
        (409, Some("upload_rejected"))
    );

    let (row, _) = live.upload("reports/q3.pdf", 2048).await;
    assert_eq!(row["path"], "reports/q3.pdf");
    assert_eq!(row["size"], 2048);
    assert_eq!(row["is_delete_marker"], false);
    assert!(row["archived_at"].is_null());
    assert!(
        is_rfc3339_seconds(row["created_at"].as_str().expect("created_at")),
        "{row}"
    );

    let (status, url) = call(
        &live.app,
        "GET",
        &format!("{BASE}/download?path=reports/q3.pdf&expires_in=30"),
        None,
    )
    .await;
    assert_eq!((status, url["method"].as_str()), (200, Some("GET")));
    assert!(is_rfc3339_seconds(
        url["expires_at"].as_str().expect("expires_at")
    ));

    let (status, page) = call(&live.app, "GET", &format!("{BASE}?prefix=reports/"), None).await;
    assert_eq!(status, 200);
    assert_eq!(page["entries"][0]["type"], "file");
    assert_eq!(page["entries"][0]["path"], "reports/q3.pdf");
    assert!(page["next_cursor"].is_null());
    let (_, page) = call(&live.app, "GET", BASE, None).await;
    assert_eq!(
        page["entries"][0],
        json!({"type": "folder", "path": "reports/"})
    );

    let (status, tombstone) = call(
        &live.app,
        "DELETE",
        &format!("{BASE}?path=reports/q3.pdf"),
        None,
    )
    .await;
    assert_eq!(
        (status, &tombstone["is_delete_marker"]),
        (200, &json!(true))
    );
    let (status, json) = call(
        &live.app,
        "DELETE",
        &format!("{BASE}?path=reports/q3.pdf"),
        None,
    )
    .await;
    assert_eq!(
        (status, json["code"].as_str()),
        (404, Some("file_not_found"))
    );
    let (status, json) = call(
        &live.app,
        "GET",
        &format!("{BASE}/download?path=reports/q3.pdf"),
        None,
    )
    .await;
    assert_eq!(
        (status, json["code"].as_str()),
        (404, Some("file_not_found"))
    );
    live.finish().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn state_and_store_failures_map_to_their_status_and_code() {
    let live = live(
        "failures",
        FileSettings {
            pending_cap: 2,
            ..FileSettings::default()
        },
    )
    .await;

    // 410: past register_by.
    let (_, issued) = call(
        &live.app,
        "POST",
        &format!("{BASE}/uploads"),
        Some(upload_body("a", 1)),
    )
    .await;
    let id = issued["upload_id"].as_str().expect("id").to_owned();
    live.blobs.put(&format!("orgs/acme/blobs/{id}"), 1);
    live.owner
        .batch_execute(&format!("UPDATE stair_files.uploads SET register_by = now() - interval '1 hour' WHERE id = '{id}'"))
        .await
        .expect("age");
    let (status, json) = call(
        &live.app,
        "POST",
        &format!("{BASE}/uploads/{id}/register"),
        None,
    )
    .await;
    assert_eq!(
        (status, json["code"].as_str()),
        (410, Some("upload_expired"))
    );

    // 404: an unknown upload id.
    let (status, json) = call(
        &live.app,
        "POST",
        &format!("{BASE}/uploads/{}/register", uuid::Uuid::new_v4()),
        None,
    )
    .await;
    assert_eq!(
        (status, json["code"].as_str()),
        (404, Some("upload_not_found"))
    );

    // 429: the pending cap.
    for path in ["p1", "p2"] {
        let (status, _) = call(
            &live.app,
            "POST",
            &format!("{BASE}/uploads"),
            Some(upload_body(path, 1)),
        )
        .await;
        assert_eq!(status, 201);
    }
    let (status, json) = call(
        &live.app,
        "POST",
        &format!("{BASE}/uploads"),
        Some(upload_body("p3", 1)),
    )
    .await;
    assert_eq!(
        (status, json["code"].as_str()),
        (429, Some("pending_uploads_full"))
    );

    // 409 integrity: a forged key never leaves the service, and the stored key is not in the reply.
    let forged = uuid::Uuid::new_v4();
    live.owner
        .batch_execute(&format!(
            "INSERT INTO stair_files.files (path, version, key, size, sha256, content_type) \
             VALUES ('forged', '{forged}', 'orgs/other/blobs/{forged}', 1, 'aa', 't')"
        ))
        .await
        .expect("forge");
    let (status, json) = call(
        &live.app,
        "GET",
        &format!("{BASE}/download?path=forged"),
        None,
    )
    .await;
    assert_eq!(
        (status, json["code"].as_str()),
        (409, Some("file_integrity"))
    );
    assert!(!json.to_string().contains("orgs/other"), "{json}");

    // 503 and 502: the store.
    live.owner
        .batch_execute("DELETE FROM stair_files.uploads")
        .await
        .expect("clear");
    let (row, id) = live.upload("doc", 5).await;
    let key = format!("orgs/acme/blobs/{id}");
    assert_eq!(row["version"], id.as_str());
    live.blobs.fail_unavailable(&key);
    let (status, json) = call(&live.app, "GET", &format!("{BASE}/download?path=doc"), None).await;
    assert_eq!(
        (status, json["code"].as_str()),
        (503, Some("store_unavailable"))
    );
    assert!(json["retry_after_ms"].is_number(), "{json}");
    live.blobs.clear_faults();
    live.blobs.fail_refused(&key);
    let (status, json) = call(&live.app, "GET", &format!("{BASE}/download?path=doc"), None).await;
    assert_eq!(
        (status, json["code"].as_str()),
        (502, Some("store_refused"))
    );
    live.finish().await;
}
