// SPDX-License-Identifier: Apache-2.0
//! Phase 15 file service against a real org database and `MemBlobs` (program § 5).
//!
//! The database stays real: the state machine, the unique index, `FOR UPDATE`, the issue lock, the
//! text casts and the column grants are Postgres behaviour. Needs an operator-provided disposable
//! Postgres 16+ and a superuser URL:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-files --test live_files -- --ignored --test-threads=1
//! ```
//!
//! Each test creates its own database and Table API role and drops both.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use stair_bridge::SecretSource;
use stair_bridge::provision::{OrgRoles, render_files};
use stair_codec::WriteMode;
use stair_files::{
    DownloadRequest, FileError, FileService, FileSettings, IssueUpload, ListEntry, ListRequest,
    MemBlobs, Order, UploadId,
};
use stair_table::{
    AuthMode, Bounds, ColumnDecl, ColumnName, OrgDatabases, OrgId, Page, PgRelation,
    PhysicalTableId, Principal, Privilege, ResolvedTable, SecretRef, TableDirectory, TableError,
    TableName, TableShape, TableSummary, TxnMode,
};
use tokio::task::JoinSet;
use tokio_postgres::Client;
use uuid::Uuid;

const SECRET: &str = "files-live-org-db";
const ORG: &str = "acme";

struct Scripted(ResolvedTable);

#[async_trait]
impl TableDirectory for Scripted {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        if org.as_str() == ORG && name.as_str() == "files" {
            Ok(self.0.clone())
        } else {
            Err(TableError::NotFound)
        }
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
        unreachable!("the files tests never list tables")
    }
}

fn files_table() -> ResolvedTable {
    ResolvedTable {
        engine_owned: true,
        org: OrgId::new(ORG),
        name: TableName::new("files"),
        physical: PhysicalTableId::new("files"),
        table_id: [9; 16],
        definition_version: 1,
        schema_revision: 1,
        columns: [
            ("path", "text", false),
            ("version", "text", false),
            ("key", "text", true),
            ("size", "bigint", true),
            ("sha256", "text", true),
            ("content_type", "text", true),
            ("is_delete_marker", "boolean", false),
            ("created_at", "timestamptz", false),
            ("archived_at", "timestamptz", true),
        ]
        .into_iter()
        .zip(1_u32..)
        .map(|((name, data_type, nullable), column_id)| ColumnDecl {
            name: ColumnName::new(name),
            data_type: data_type.to_owned(),
            nullable,
            column_id,
        })
        .collect(),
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
    }
}

fn serving_url() -> String {
    match std::env::var("SERVING_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => panic!("blocked: the operator must set SERVING_POSTGRES_URL"),
    }
}

fn url_as(url: &str, database: &str, user_password: Option<(&str, &str)>) -> String {
    let (scheme, rest) = url.split_once("://").expect("scheme");
    let authority = rest.split(['/', '?']).next().expect("authority");
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let credentials = match user_password {
        Some((user, password)) => format!("{user}:{password}@"),
        None => authority
            .rsplit_once('@')
            .map(|(credentials, _)| format!("{credentials}@"))
            .unwrap_or_default(),
    };
    format!("{scheme}://{credentials}{host}/{database}")
}

async fn client(url: &str) -> Client {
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

struct Harness {
    service: Arc<FileService>,
    orgs: Arc<OrgDatabases>,
    blobs: Arc<MemBlobs>,
    owner: Client,
    admin: Client,
    database: String,
    api_url: String,
    secrets_dir: std::path::PathBuf,
}

impl Harness {
    async fn new(name: &str, settings: FileSettings) -> Self {
        Self::with_bounds(name, settings, Bounds::default()).await
    }

    async fn with_bounds(name: &str, settings: FileSettings, bounds: Bounds) -> Self {
        let url = serving_url();
        let admin = client(&url).await;
        let database = format!("p15_{name}_{}", std::process::id());
        let api = format!("{database}_api");
        admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
            ))
            .await
            .expect("drop stale database");
        admin
            .batch_execute(&format!("DROP ROLE IF EXISTS \"{api}\""))
            .await
            .expect("drop stale role");
        admin
            .batch_execute(&format!("CREATE ROLE \"{api}\" LOGIN PASSWORD 'p15'"))
            .await
            .expect("create role");
        admin
            .batch_execute(&format!("CREATE DATABASE \"{database}\""))
            .await
            .expect("create database");
        let owner_url = url_as(&url, &database, None);
        let owner = client(&owner_url).await;
        let roles = OrgRoles {
            owner: "owner".into(),
            writer: "writer".into(),
            table_api: api.clone(),
        };
        for stmt in render_files(&roles).expect("render") {
            owner
                .batch_execute(stmt.sql())
                .await
                .unwrap_or_else(|error| panic!("{}: {error:?}", stmt.sql()));
        }
        let api_url = url_as(&url, &database, Some((&api, "p15")));
        let secrets_dir =
            std::env::temp_dir().join(format!("files_live_{name}_{}", std::process::id()));
        std::fs::create_dir_all(&secrets_dir).expect("secrets dir");
        std::fs::write(secrets_dir.join(SECRET), &api_url).expect("secret file");
        let orgs = Arc::new(OrgDatabases::new(
            SecretSource::with_root(&secrets_dir),
            AuthMode::Enforce,
        ));
        let blobs = Arc::new(MemBlobs::new());
        let service = Arc::new(FileService::new(
            Arc::new(Scripted(files_table())),
            Arc::clone(&orgs),
            Arc::clone(&blobs) as Arc<dyn stair_files::BlobStore>,
            settings,
            bounds,
        ));
        Self {
            service,
            orgs,
            blobs,
            owner,
            admin,
            database,
            api_url,
            secrets_dir,
        }
    }

    async fn finish(self) {
        drop(self.owner);
        let api = format!("{}_api", self.database);
        let _ = self
            .admin
            .batch_execute(&format!("DROP DATABASE \"{}\" WITH (FORCE)", self.database))
            .await;
        let _ = self
            .admin
            .batch_execute(&format!("DROP ROLE \"{api}\""))
            .await;
        let _ = std::fs::remove_dir_all(&self.secrets_dir);
    }
}

fn org() -> OrgId {
    OrgId::new(ORG)
}

fn caller() -> Principal {
    Principal::org(&org())
}

fn issue(path: &str, size: u64) -> IssueUpload {
    IssueUpload {
        path: path.to_owned(),
        size,
        content_type: "application/pdf".to_owned(),
        sha256: "ab".repeat(32),
    }
}

/// Issue, put the bytes, register.
async fn upload(h: &Harness, path: &str, size: u64) -> stair_files::FileRow {
    let issued = h
        .service
        .issue(&org(), &caller(), issue(path, size))
        .await
        .expect("issue");
    h.blobs.put(&key_of(issued.upload), size);
    h.service
        .register(&org(), &caller(), issued.upload)
        .await
        .expect("register")
}

fn key_of(upload: UploadId) -> String {
    format!("orgs/{ORG}/blobs/{}", upload.0.hyphenated())
}

async fn scalar(client: &Client, sql: &str) -> String {
    let rows = client.simple_query(sql).await.expect(sql);
    rows.iter()
        .find_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        })
        .unwrap_or_default()
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn issue_register_download_delete_round_trip() {
    let h = Harness::new("round_trip", FileSettings::default()).await;

    let issued = h
        .service
        .issue(&org(), &caller(), issue("reports/q3.pdf", 2048))
        .await
        .expect("issue");
    assert_eq!(issued.url.method, "PUT");
    assert!(
        issued
            .url
            .headers
            .iter()
            .any(|(k, v)| k == "content-length" && v == "2048"),
        "the signed headers carry the size"
    );
    assert_eq!(h.blobs.presigned(), [("PUT", key_of(issued.upload))]);
    assert_eq!(
        scalar(&h.owner, "SELECT state FROM stair_files.uploads").await,
        "pending"
    );

    h.blobs.put(&key_of(issued.upload), 2048);
    let row = h
        .service
        .register(&org(), &caller(), issued.upload)
        .await
        .expect("register");
    assert_eq!(row.path, "reports/q3.pdf");
    assert_eq!(row.version, issued.upload.0);
    assert_eq!(row.size, Some(2048));
    assert_eq!(row.sha256.as_deref(), Some("ab".repeat(32).as_str()));
    assert_eq!(row.content_type.as_deref(), Some("application/pdf"));
    assert!(!row.is_delete_marker);
    assert_eq!(row.archived_at, None);
    assert!(
        row.created_at.len() == 20 && row.created_at.ends_with('Z') && row.created_at.contains('T'),
        "RFC 3339 UTC whole seconds: {}",
        row.created_at
    );

    // A repeat register is idempotent and returns the stored row.
    assert_eq!(
        h.service
            .register(&org(), &caller(), issued.upload)
            .await
            .expect("repeat"),
        row
    );

    let get = h
        .service
        .download(
            &org(),
            &caller(),
            DownloadRequest {
                path: "reports/q3.pdf".into(),
                version: None,
                expires_in: None,
            },
        )
        .await
        .expect("download");
    assert_eq!(get.method, "GET");
    assert!(get.url.ends_with(&key_of(issued.upload)));
    h.service
        .download(
            &org(),
            &caller(),
            DownloadRequest {
                path: "reports/q3.pdf".into(),
                version: Some(row.version),
                expires_in: Some(Duration::from_secs(30)),
            },
        )
        .await
        .expect("download by version");

    let tombstone = h
        .service
        .delete(&org(), &caller(), "reports/q3.pdf")
        .await
        .expect("delete");
    assert!(tombstone.is_delete_marker);
    assert_eq!(tombstone.size, None);
    assert_ne!(tombstone.version, row.version);
    assert!(matches!(
        h.service.delete(&org(), &caller(), "reports/q3.pdf").await,
        Err(FileError::FileNotFound)
    ));
    assert!(matches!(
        h.service
            .download(
                &org(),
                &caller(),
                DownloadRequest {
                    path: "reports/q3.pdf".into(),
                    version: None,
                    expires_in: None
                }
            )
            .await,
        Err(FileError::FileNotFound)
    ));
    // The old version stays readable by version: bytes are never deleted.
    h.service
        .download(
            &org(),
            &caller(),
            DownloadRequest {
                path: "reports/q3.pdf".into(),
                version: Some(row.version),
                expires_in: None,
            },
        )
        .await
        .expect("an archived version still downloads");
    assert_eq!(
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.files WHERE archived_at IS NULL"
        )
        .await,
        "1",
        "one current row, the tombstone"
    );
    h.finish().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn register_states_follow_d4() {
    let h = Harness::new("states", FileSettings::default()).await;

    // No bytes: rejected, and a repeat says so.
    let missing = h
        .service
        .issue(&org(), &caller(), issue("a", 10))
        .await
        .expect("issue");
    assert!(matches!(
        h.service.register(&org(), &caller(), missing.upload).await,
        Err(FileError::UploadRejected)
    ));
    assert!(matches!(
        h.service.register(&org(), &caller(), missing.upload).await,
        Err(FileError::UploadRejected)
    ));
    assert_eq!(
        scalar(&h.owner, "SELECT state FROM stair_files.uploads").await,
        "rejected"
    );

    // Wrong size: rejected.
    let wrong = h
        .service
        .issue(&org(), &caller(), issue("b", 10))
        .await
        .expect("issue");
    h.blobs.put(&key_of(wrong.upload), 11);
    assert!(matches!(
        h.service.register(&org(), &caller(), wrong.upload).await,
        Err(FileError::UploadRejected)
    ));

    // Past register_by: expired, even with the bytes there.
    let late = h
        .service
        .issue(&org(), &caller(), issue("c", 10))
        .await
        .expect("issue");
    h.blobs.put(&key_of(late.upload), 10);
    h.owner
        .batch_execute(&format!(
            "UPDATE stair_files.uploads SET register_by = now() - interval '1 hour' WHERE id = '{}'",
            late.upload.0.hyphenated()
        ))
        .await
        .expect("age the upload");
    assert!(matches!(
        h.service.register(&org(), &caller(), late.upload).await,
        Err(FileError::UploadExpired)
    ));
    assert!(matches!(
        h.service.register(&org(), &caller(), late.upload).await,
        Err(FileError::UploadExpired)
    ));
    assert_eq!(
        scalar(
            &h.owner,
            &format!(
                "SELECT state FROM stair_files.uploads WHERE id = '{}'",
                late.upload.0.hyphenated()
            )
        )
        .await,
        "expired"
    );

    // An unknown id, and an id that is another org's key shape.
    assert!(matches!(
        h.service
            .register(&org(), &caller(), UploadId(Uuid::new_v4()))
            .await,
        Err(FileError::UploadNotFound)
    ));
    let forged = Uuid::new_v4();
    h.owner
        .batch_execute(&format!(
            "INSERT INTO stair_files.uploads (id, path, key, size, sha256, content_type, state, register_by) \
             VALUES ('{forged}', 'x', 'orgs/other/blobs/{forged}', 1, 'aa', 't', 'pending', now() + interval '1 hour')"
        ))
        .await
        .expect("forge");
    assert!(matches!(
        h.service
            .register(&org(), &caller(), UploadId(forged))
            .await,
        Err(FileError::Integrity)
    ));
    assert_eq!(
        scalar(
            &h.owner,
            &format!("SELECT state FROM stair_files.uploads WHERE id = '{forged}'")
        )
        .await,
        "pending",
        "an integrity refusal changes nothing"
    );

    // A second version archives the first; one current row remains.
    let first = upload(&h, "doc", 5).await;
    let second = upload(&h, "doc", 6).await;
    assert_ne!(first.version, second.version);
    assert_eq!(
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.files WHERE path = 'doc' AND archived_at IS NULL"
        )
        .await,
        "1"
    );
    let archived = scalar(
        &h.owner,
        &format!(
            "SELECT archived_at IS NOT NULL FROM stair_files.files WHERE version = '{}'",
            first.version
        ),
    )
    .await;
    assert_eq!(archived, "t");
    h.finish().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn limits_and_validation_refuse_before_any_row() {
    let h = Harness::new(
        "limits",
        FileSettings {
            pending_cap: 2,
            ..FileSettings::default()
        },
    )
    .await;
    let five_gib_plus = 5 * 1024 * 1024 * 1024 + 1;
    assert!(matches!(
        h.service
            .issue(&org(), &caller(), issue("a", five_gib_plus))
            .await,
        Err(FileError::TooLarge { .. })
    ));
    assert!(matches!(
        h.service.issue(&org(), &caller(), issue("a", 0)).await,
        Err(FileError::InvalidRequest("size"))
    ));
    assert!(matches!(
        h.service.issue(&org(), &caller(), issue("/a", 1)).await,
        Err(FileError::InvalidPath(_))
    ));
    let mut bad_hash = issue("a", 1);
    bad_hash.sha256 = "AB".repeat(32);
    assert!(matches!(
        h.service.issue(&org(), &caller(), bad_hash).await,
        Err(FileError::InvalidRequest("sha256"))
    ));
    assert!(matches!(
        h.service
            .download(
                &org(),
                &caller(),
                DownloadRequest {
                    path: "a".into(),
                    version: None,
                    expires_in: Some(Duration::from_secs(601))
                }
            )
            .await,
        Err(FileError::InvalidRequest("expires_in"))
    ));
    assert_eq!(
        scalar(&h.owner, "SELECT count(*) FROM stair_files.uploads").await,
        "0"
    );
    assert!(
        h.blobs.presigned().is_empty(),
        "no URL for a refused request"
    );

    h.service
        .issue(&org(), &caller(), issue("a", 1))
        .await
        .expect("1");
    h.service
        .issue(&org(), &caller(), issue("b", 1))
        .await
        .expect("2");
    assert!(matches!(
        h.service.issue(&org(), &caller(), issue("c", 1)).await,
        Err(FileError::PendingCap { cap: 2 })
    ));
    // An unknown org is NotFound, not a database call.
    assert!(matches!(
        h.service
            .issue(&OrgId::new("nope"), &caller(), issue("a", 1))
            .await,
        Err(FileError::Table(TableError::NotFound))
    ));
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn the_pending_cap_is_exact_under_concurrency() {
    let h = Harness::new(
        "cap",
        FileSettings {
            pending_cap: 10,
            ..FileSettings::default()
        },
    )
    .await;
    for i in 0..5 {
        h.service
            .issue(&org(), &caller(), issue(&format!("seed{i}"), 1))
            .await
            .expect("seed");
    }
    let mut tasks = JoinSet::new();
    for i in 0..20 {
        let service = Arc::clone(&h.service);
        tasks.spawn(async move {
            service
                .issue(&org(), &caller(), issue(&format!("p{i}"), 1))
                .await
        });
    }
    let (mut ok, mut full, mut other) = (0, 0, Vec::new());
    while let Some(done) = tasks.join_next().await {
        match done.expect("task") {
            Ok(_) => ok += 1,
            Err(FileError::PendingCap { .. }) => full += 1,
            Err(error) => other.push(error.to_string()),
        }
    }
    assert_eq!((ok, full), (5, 15), "other failures: {other:?}");
    assert!(other.is_empty(), "no TxnConflict: {other:?}");
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn two_registers_for_one_path_leave_one_current_row() {
    let h = Harness::new("race", FileSettings::default()).await;
    let mut uploads = Vec::new();
    for size in [3_u64, 4, 5, 6] {
        let issued = h
            .service
            .issue(&org(), &caller(), issue("same", size))
            .await
            .expect("issue");
        h.blobs.put(&key_of(issued.upload), size);
        uploads.push(issued.upload);
    }
    let mut tasks = JoinSet::new();
    for upload in uploads {
        let service = Arc::clone(&h.service);
        tasks.spawn(async move { service.register(&org(), &caller(), upload).await });
    }
    let mut registered = 0;
    while let Some(done) = tasks.join_next().await {
        match done.expect("task") {
            Ok(_) => registered += 1,
            Err(FileError::WriteConflict) => {}
            Err(error) => panic!("unexpected: {error}"),
        }
    }
    assert!(registered >= 1);
    assert_eq!(
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.files WHERE path = 'same' AND archived_at IS NULL"
        )
        .await,
        "1",
        "D4: at most one current row per path"
    );
    assert_eq!(
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.files WHERE path = 'same'"
        )
        .await,
        registered.to_string(),
        "every registered version is a row"
    );
    h.finish().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn download_refuses_a_forged_key_and_a_changed_size() {
    let h = Harness::new("integrity", FileSettings::default()).await;
    let row = upload(&h, "doc", 10).await;
    let download = || DownloadRequest {
        path: "doc".into(),
        version: None,
        expires_in: None,
    };

    // The object changed size after register: refused (F1).
    h.blobs.put(&key_of(UploadId(row.version)), 11);
    assert!(matches!(
        h.service.download(&org(), &caller(), download()).await,
        Err(FileError::Integrity)
    ));
    h.blobs.remove(&key_of(UploadId(row.version)));
    assert!(matches!(
        h.service.download(&org(), &caller(), download()).await,
        Err(FileError::Integrity)
    ));
    h.blobs.put(&key_of(UploadId(row.version)), 10);
    h.service
        .download(&org(), &caller(), download())
        .await
        .expect("restored");

    // A forged row naming another org's key: refused before any HEAD (F2).
    let forged = Uuid::new_v4();
    h.owner
        .batch_execute(&format!(
            "UPDATE stair_files.files SET archived_at = now() WHERE path = 'doc' AND archived_at IS NULL;
             INSERT INTO stair_files.files (path, version, key, size, sha256, content_type) \
             VALUES ('doc', '{forged}', 'orgs/other/blobs/{forged}', 10, 'aa', 't')"
        ))
        .await
        .expect("forge");
    h.blobs.put(&format!("orgs/other/blobs/{forged}"), 10);
    let before = h.blobs.presigned().len();
    assert!(matches!(
        h.service.download(&org(), &caller(), download()).await,
        Err(FileError::Integrity)
    ));
    assert_eq!(h.blobs.presigned().len(), before, "no URL for a forged key");
    h.finish().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn store_faults_map_and_change_no_row() {
    let h = Harness::new("faults", FileSettings::default()).await;
    let issued = h
        .service
        .issue(&org(), &caller(), issue("doc", 10))
        .await
        .expect("issue");
    let key = key_of(issued.upload);
    h.blobs.put(&key, 10);

    h.blobs.fail_unavailable(&key);
    assert!(matches!(
        h.service.register(&org(), &caller(), issued.upload).await,
        Err(FileError::StoreUnavailable { .. })
    ));
    h.blobs.clear_faults();
    h.blobs.fail_refused(&key);
    assert!(matches!(
        h.service.register(&org(), &caller(), issued.upload).await,
        Err(FileError::StoreRefused)
    ));
    assert_eq!(
        scalar(&h.owner, "SELECT state FROM stair_files.uploads").await,
        "pending"
    );
    assert_eq!(
        scalar(&h.owner, "SELECT count(*) FROM stair_files.files").await,
        "0"
    );
    h.blobs.clear_faults();
    h.service
        .register(&org(), &caller(), issued.upload)
        .await
        .expect("registers once the store answers");

    h.blobs.fail_unavailable(&key);
    let download = DownloadRequest {
        path: "doc".into(),
        version: None,
        expires_in: None,
    };
    assert!(matches!(
        h.service
            .download(&org(), &caller(), download.clone())
            .await,
        Err(FileError::StoreUnavailable { .. })
    ));
    h.blobs.clear_faults();
    h.blobs.fail_refused(&key);
    assert!(matches!(
        h.service.download(&org(), &caller(), download).await,
        Err(FileError::StoreRefused)
    ));
    h.finish().await;
}

async fn put_paths(h: &Harness, paths: &[&str]) {
    for path in paths {
        upload(h, path, 1).await;
    }
}

async fn page(
    h: &Harness,
    prefix: &str,
    cursor: Option<&str>,
    order: Order,
    limit: u32,
) -> (Vec<String>, Option<String>) {
    let page = h
        .service
        .list(
            &org(),
            &caller(),
            ListRequest {
                prefix: prefix.into(),
                cursor: cursor.map(str::to_owned),
                order,
                limit: Some(limit),
            },
        )
        .await
        .expect("list");
    let names = page
        .entries
        .iter()
        .map(|entry| match entry {
            ListEntry::File(row) => row.path.clone(),
            ListEntry::Folder { path } => path.clone(),
        })
        .collect();
    (names, page.next_cursor)
}

/// Walks every page with `limit` and returns the entries in order.
async fn walk(h: &Harness, prefix: &str, order: Order, limit: u32) -> Vec<String> {
    let (mut all, mut cursor) = (Vec::new(), None);
    loop {
        let (names, next) = page(h, prefix, cursor.as_deref(), order, limit).await;
        all.extend(names);
        match next {
            Some(next) => cursor = Some(next),
            None => return all,
        }
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn listing_derives_folders_and_pages_in_both_orders() {
    let h = Harness::new("listing", FileSettings::default()).await;
    put_paths(
        &h,
        &[
            "a",
            "a/b",
            "a/c/d",
            "a/c/e",
            "a/z",
            "b/x",
            "b/y/z",
            "top\u{10FFFF}/in",
            "tx",
        ],
    )
    .await;

    let asc_all = ["a", "a/", "b/", "top\u{10FFFF}/", "tx"];
    let mut desc_all = asc_all;
    desc_all.reverse();
    assert_eq!(
        page(&h, "", None, Order::Asc, 100).await,
        (asc_all.map(String::from).to_vec(), None)
    );
    assert_eq!(
        page(&h, "", None, Order::Desc, 100).await,
        (desc_all.map(String::from).to_vec(), None)
    );

    // Prefixes: a folder prefix, a mid-segment prefix, and a file equal to the prefix.
    assert_eq!(
        page(&h, "a/", None, Order::Asc, 100).await.0,
        ["a/b", "a/c/", "a/z"]
    );
    assert_eq!(
        page(&h, "a/", None, Order::Desc, 100).await.0,
        ["a/z", "a/c/", "a/b"],
        "the desc first page returns the last entries under the prefix, each folder once"
    );
    assert_eq!(page(&h, "a", None, Order::Asc, 100).await.0, ["a", "a/"]);
    assert_eq!(
        page(&h, "t", None, Order::Asc, 100).await.0,
        ["top\u{10FFFF}/", "tx"]
    );

    // A path with U+10FFFF stays inside its prefix range, in both orders.
    assert_eq!(
        page(&h, "top", None, Order::Desc, 100).await.0,
        ["top\u{10FFFF}/"]
    );

    // Paging resumes from file and folder cursors in both orders and loses nothing.
    for limit in [1, 2, 3] {
        assert_eq!(
            walk(&h, "", Order::Asc, limit).await,
            asc_all,
            "asc limit {limit}"
        );
        assert_eq!(
            walk(&h, "", Order::Desc, limit).await,
            desc_all,
            "desc limit {limit}"
        );
        assert_eq!(
            walk(&h, "a/", Order::Asc, limit).await,
            ["a/b", "a/c/", "a/z"]
        );
        assert_eq!(
            walk(&h, "a/", Order::Desc, limit).await,
            ["a/z", "a/c/", "a/b"]
        );
    }

    // A last page holding exactly `limit` entries has no next cursor.
    let (names, next) = page(&h, "a/", None, Order::Asc, 3).await;
    assert_eq!((names.len(), next), (3, None));
    let (names, next) = page(&h, "a/", None, Order::Asc, 2).await;
    assert_eq!((names.len(), next.as_deref()), (2, Some("a/c/")));

    // Bad inputs refuse before I/O.
    for (prefix, cursor, limit) in [
        ("/a", None, Some(1)),
        ("a", Some("b"), Some(1)),
        ("a", Some("a"), Some(1)),
        ("", None, Some(0)),
        ("", None, Some(1001)),
    ] {
        let refused = h
            .service
            .list(
                &org(),
                &caller(),
                ListRequest {
                    prefix: prefix.into(),
                    cursor: cursor.map(str::to_owned),
                    order: Order::Asc,
                    limit,
                },
            )
            .await;
        assert!(
            matches!(refused, Err(FileError::InvalidRequest(_))),
            "{prefix:?} {cursor:?} {limit:?}"
        );
    }
    // Deleted paths drop out of the listing.
    h.service
        .delete(&org(), &caller(), "a/b")
        .await
        .expect("delete");
    assert_eq!(
        page(&h, "a/", None, Order::Asc, 100).await.0,
        ["a/c/", "a/z"]
    );
    h.finish().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn listing_a_prefix_over_many_tombstones_is_one_fast_page() {
    let h = Harness::new("tombstones", FileSettings::default()).await;
    h.owner
        .batch_execute(
            "INSERT INTO stair_files.files (path, version, is_delete_marker) \
             SELECT 'gone/' || lpad(i::text, 6, '0'), gen_random_uuid()::text, true \
             FROM generate_series(1, 10000) AS i",
        )
        .await
        .expect("10 000 tombstones");
    for i in 0..10 {
        upload(&h, &format!("gone/live{i}"), 1).await;
    }
    let started = std::time::Instant::now();
    let (names, next) = page(&h, "gone/", None, Order::Asc, 100).await;
    assert_eq!(names.len(), 10);
    assert_eq!(next, None);
    assert!(started.elapsed() < Bounds::default().request_timeout);
    let (names, _) = page(&h, "gone/", None, Order::Desc, 100).await;
    assert_eq!(names.len(), 10);
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn a_deadlock_inside_work_is_rerun_by_in_transaction() {
    let h = Harness::new("deadlock", FileSettings::default()).await;
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    for id in [a, b] {
        h.owner
            .batch_execute(&format!(
                "INSERT INTO stair_files.uploads (id, path, key, size, sha256, content_type, state, register_by) \
                 VALUES ('{id}', 'x', 'k', 1, 'aa', 't', 'pending', now() + interval '1 hour')"
            ))
            .await
            .expect("seed");
    }
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let runs = Arc::new(AtomicU32::new(0));
    let mut tasks = JoinSet::new();
    for (first, second) in [(a, b), (b, a)] {
        let (orgs, barrier, runs) = (Arc::clone(&h.orgs), Arc::clone(&barrier), Arc::clone(&runs));
        tasks.spawn(async move {
            let mut first_run = true;
            orgs.in_transaction(
                &files_table(),
                &caller(),
                Privilege::Write,
                &Bounds::default(),
                TxnMode::ReadCommitted,
                async move |db| {
                    runs.fetch_add(1, Ordering::SeqCst);
                    let lock = |id: Uuid| {
                        stair_bridge::table_sql::Statement::rendered(
                            "SELECT id FROM stair_files.uploads WHERE id = $1 FOR UPDATE"
                                .to_owned(),
                            vec![stair_bridge::table_sql::Param::Text(Some(
                                id.hyphenated().to_string(),
                            ))],
                        )
                    };
                    db.query_statement_rows(&lock(first)).await?;
                    if std::mem::take(&mut first_run) {
                        barrier.wait().await;
                    }
                    db.query_statement_rows(&lock(second)).await?;
                    Ok::<_, FileError>(())
                },
            )
            .await
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.expect("task").expect("both transactions finish");
    }
    assert!(
        runs.load(Ordering::SeqCst) >= 3,
        "one side deadlocked and reran"
    );
    h.finish().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn the_table_api_role_cannot_delete_or_widen_an_update() {
    let h = Harness::new("grants", FileSettings::default()).await;
    upload(&h, "doc", 1).await;
    let api = client(&h.api_url).await;
    for sql in [
        "DELETE FROM stair_files.files",
        "TRUNCATE stair_files.files",
        "UPDATE stair_files.files SET key = 'x'",
        "DELETE FROM stair_files.uploads",
        "UPDATE stair_files.uploads SET size = 1",
    ] {
        let refused = api.batch_execute(sql).await.expect_err(sql);
        assert_eq!(refused.code().map(|c| c.code()), Some("42501"), "{sql}");
    }
    h.finish().await;
}

/// The controller's synthetic entry declares these columns; the generic read must work on them.
#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn the_generic_table_read_reads_the_file_table() {
    use stair_table::{LogFormat, Principal, Query, ReadRequest, read_table};

    let h = Harness::new("generic", FileSettings::default()).await;
    let row = upload(&h, "reports/q3.pdf", 2048).await;
    h.service
        .delete(&org(), &caller(), "reports/q3.pdf")
        .await
        .expect("delete");
    let request = ReadRequest {
        org: org(),
        principal: Principal::org(&org()),
        table: TableName::new("files"),
        query: Query::empty(),
        count: false,
        expect_one: false,
        token: None,
        schema_revision: None,
    };

    let reply = read_table(
        &h.orgs,
        &Bounds::default(),
        &files_table(),
        &request,
        LogFormat::PG_1,
    )
    .await
    .expect("the generic read answers");

    let rows: serde_json::Value = serde_json::from_str(&reply.body).expect("json");
    let rows = rows.as_array().expect("array");
    assert_eq!(
        rows.len(),
        2,
        "the archived version and the tombstone: {rows:?}"
    );
    let version = row.version.hyphenated().to_string();
    assert!(
        rows.iter()
            .any(|r| r["version"] == version.as_str() && r["archived_at"].is_string())
    );
    assert!(
        rows.iter()
            .any(|r| r["is_delete_marker"] == true && r["key"].is_null())
    );
    h.finish().await;
}

/// D2: files ship under `enforce`, where the role probe refuses a role that bypasses the grants.
#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn enforce_refuses_a_session_role_that_owns_the_file_tables() {
    let h = Harness::new("probe", FileSettings::default()).await;
    let owner_dir = std::env::temp_dir().join(format!("files_probe_{}", std::process::id()));
    std::fs::create_dir_all(&owner_dir).expect("dir");
    std::fs::write(
        owner_dir.join(SECRET),
        url_as(&serving_url(), &h.database, None),
    )
    .expect("secret");
    let orgs = Arc::new(OrgDatabases::new(
        SecretSource::with_root(&owner_dir),
        AuthMode::Enforce,
    ));
    let service = FileService::new(
        Arc::new(Scripted(files_table())),
        orgs,
        Arc::clone(&h.blobs) as Arc<dyn stair_files::BlobStore>,
        FileSettings::default(),
        Bounds::default(),
    );

    let refused = service.issue(&org(), &caller(), issue("a", 1)).await;

    assert!(
        matches!(
            refused,
            Err(FileError::Table(TableError::Unavailable { .. }))
        ),
        "{refused:?}"
    );
    assert!(h.blobs.presigned().is_empty());
    let _ = std::fs::remove_dir_all(&owner_dir);
    h.finish().await;
}
