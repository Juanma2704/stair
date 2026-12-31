// SPDX-License-Identifier: Apache-2.0
//! Phase 15 stress tests: the file service under concurrency and volume (design D4, D5, D9, D10, F1, F2).
//!
//! Every test drives the real service against real Postgres and `MemBlobs`, then checks the design
//! invariants straight from SQL. Scale with `STRESS_SCALE` (default 1). Measurements print with
//! `--nocapture`. The harness below is copied from `live_files.rs`.
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:55432/postgres \
//!   cargo test -p stair-files --test stress_files -- --ignored --test-threads=1 --nocapture
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use stair_bridge::SecretSource;
use stair_bridge::provision::{OrgRoles, render_files};
use stair_codec::WriteMode;
use stair_files::{
    BlobKey, BlobStore, DownloadRequest, FileError, FileService, FileSettings, IssueUpload,
    ListEntry, ListRequest, MemBlobs, Order, UploadId,
};
use stair_table::{
    AuthMode, Bounds, ColumnDecl, ColumnName, OrgDatabases, OrgId, Page, PgRelation,
    PhysicalTableId, Principal, ResolvedTable, SecretRef, TableDirectory, TableError, TableName,
    TableShape, TableSummary,
};
use tokio::task::JoinSet;
use tokio_postgres::Client;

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
    blobs: Arc<MemBlobs>,
    owner: Client,
    admin: Client,
    database: String,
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
            blobs,
            owner,
            admin,
            database,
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

/// Walks every page with `limit` and returns the entry paths in order.
async fn walk(h: &Harness, prefix: &str, order: Order, limit: u32) -> Vec<String> {
    let (mut all, mut cursor) = (Vec::new(), None);
    loop {
        let page = h
            .service
            .list(
                &org(),
                &caller(),
                ListRequest {
                    prefix: prefix.into(),
                    cursor: cursor.take(),
                    order,
                    limit: Some(limit),
                },
            )
            .await
            .expect("list");
        all.extend(page.entries.iter().map(|entry| match entry {
            ListEntry::File(row) => row.path.clone(),
            ListEntry::Folder { path } => path.clone(),
        }));
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return all,
        }
    }
}

fn scale() -> usize {
    std::env::var("STRESS_SCALE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

/// Deterministic per-worker pseudo-random numbers, so a failure replays.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, below: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) as usize) % below
    }
}

fn is_expected_race(error: &FileError) -> bool {
    matches!(
        error,
        FileError::WriteConflict | FileError::FileNotFound | FileError::PendingCap { .. }
    )
}

/// The design invariants, read from SQL and the store after the load stops.
async fn assert_invariants(h: &Harness) {
    let q = |sql: &'static str| scalar(&h.owner, sql);
    assert_eq!(
        q(
            "SELECT count(*) FROM (SELECT path FROM stair_files.files WHERE archived_at IS NULL \
           GROUP BY path HAVING count(*) > 1) t"
        )
        .await,
        "0",
        "D1: at most one current row per path"
    );
    assert_eq!(
        q("SELECT count(*) FROM stair_files.files WHERE is_delete_marker <> (key IS NULL)").await,
        "0",
        "D1: key is null exactly on a tombstone"
    );
    assert_eq!(
        q(
            "SELECT count(*) FROM stair_files.files WHERE key IS NOT NULL \
           AND key <> 'orgs/acme/blobs/' || version"
        )
        .await,
        "0",
        "F2: every key is exactly orgs/acme/blobs/<version>"
    );
    assert_eq!(
        q("SELECT count(*) FROM stair_files.files f WHERE key IS NOT NULL AND NOT EXISTS \
           (SELECT 1 FROM stair_files.uploads u WHERE u.id::text = f.version AND u.state = 'registered')")
            .await,
        "0",
        "a file row never exists without a registered upload"
    );
    assert_eq!(
        q("SELECT count(*) FROM stair_files.uploads u WHERE u.state = 'registered' AND NOT EXISTS \
           (SELECT 1 FROM stair_files.files f WHERE f.version = u.id::text)")
            .await,
        "0",
        "a registered upload always has its file row"
    );
    // F1: every live version has its bytes at the declared size.
    let rows = h
        .owner
        .query(
            "SELECT version, size FROM stair_files.files WHERE key IS NOT NULL",
            &[],
        )
        .await
        .expect("versions");
    for row in rows {
        let version: String = row.get(0);
        let size: i64 = row.get(1);
        let key = BlobKey::new(&org(), version.parse().expect("uuid"));
        assert_eq!(
            h.blobs.head(&key).await.expect("head"),
            Some(size as u64),
            "F1: bytes for {version}"
        );
    }
}

/// D4: 48 uploads for one path register at once. The loser of the index race may get
/// `WriteConflict` and retries; at the end every version is a row and one is current.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn register_storm_on_one_path() {
    let h = Harness::new(
        "storm_one",
        FileSettings {
            pending_cap: 10_000,
            ..FileSettings::default()
        },
    )
    .await;
    let n = 48 * scale();
    let mut uploads = Vec::new();
    for i in 0..n {
        let size = 1 + i as u64;
        let issued = h
            .service
            .issue(&org(), &caller(), issue("hot", size))
            .await
            .expect("issue");
        h.blobs.put(&key_of(issued.upload), size);
        uploads.push(issued.upload);
    }
    let started = Instant::now();
    let (mut conflicts, mut rounds) = (0_usize, 0_usize);
    let mut todo = uploads.clone();
    while !todo.is_empty() {
        rounds += 1;
        assert!(rounds <= 30, "{} registers never finished", todo.len());
        let mut tasks = JoinSet::new();
        for upload in todo.drain(..) {
            let service = Arc::clone(&h.service);
            tasks.spawn(async move { (upload, service.register(&org(), &caller(), upload).await) });
        }
        while let Some(done) = tasks.join_next().await {
            match done.expect("task") {
                (_, Ok(_)) => {}
                (upload, Err(FileError::WriteConflict)) => {
                    conflicts += 1;
                    todo.push(upload);
                }
                (_, Err(error)) => panic!("unexpected: {error}"),
            }
        }
    }
    println!(
        "register_storm: {n} registers, {conflicts} conflicts, {rounds} rounds, {:?}",
        started.elapsed()
    );
    assert_eq!(
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.files WHERE path = 'hot'"
        )
        .await,
        n.to_string()
    );
    assert_eq!(
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.files WHERE path = 'hot' AND archived_at IS NULL"
        )
        .await,
        "1"
    );
    assert_invariants(&h).await;
    h.finish().await;
}

/// D4: one upload registered by 32 callers at once is one row and 32 equal answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn repeat_register_storm_is_idempotent() {
    let h = Harness::new("storm_repeat", FileSettings::default()).await;
    let issued = h
        .service
        .issue(&org(), &caller(), issue("once", 7))
        .await
        .expect("issue");
    h.blobs.put(&key_of(issued.upload), 7);
    let mut tasks = JoinSet::new();
    for _ in 0..32 * scale() {
        let service = Arc::clone(&h.service);
        tasks.spawn(async move { service.register(&org(), &caller(), issued.upload).await });
    }
    let mut rows = Vec::new();
    while let Some(done) = tasks.join_next().await {
        match done.expect("task") {
            Ok(row) => rows.push(row),
            Err(FileError::WriteConflict) => {}
            Err(error) => panic!("unexpected: {error}"),
        }
    }
    assert!(!rows.is_empty());
    assert!(rows.windows(2).all(|w| w[0] == w[1]), "one answer");
    assert_eq!(
        scalar(&h.owner, "SELECT count(*) FROM stair_files.files").await,
        "1"
    );
    assert_invariants(&h).await;
    h.finish().await;
}

/// D10: 400 concurrent issues against a cap of 100 admit exactly 100, with no other failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn issue_storm_holds_the_pending_cap_exactly() {
    let h = Harness::new("storm_cap", FileSettings::default()).await;
    let n = 400 * scale();
    let started = Instant::now();
    let mut tasks = JoinSet::new();
    for i in 0..n {
        let service = Arc::clone(&h.service);
        tasks.spawn(async move {
            service
                .issue(&org(), &caller(), issue(&format!("d/{i}"), 1))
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
    println!(
        "issue_storm: {ok} ok, {full} capped, {:?}",
        started.elapsed()
    );
    assert_eq!((ok, full), (100, n - 100), "other failures: {other:?}");
    assert!(other.is_empty(), "{other:?}");
    assert_eq!(
        scalar(&h.owner, "SELECT count(*) FROM stair_files.uploads").await,
        "100"
    );
    h.finish().await;
}

/// All five operations at once over a small path set. Races may answer `WriteConflict`,
/// `FileNotFound` or `PendingCap`; nothing else may fail, and the invariants hold at the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn mixed_workload_keeps_every_invariant() {
    let h = Harness::new(
        "mixed",
        FileSettings {
            pending_cap: 10_000,
            ..FileSettings::default()
        },
    )
    .await;
    let workers = 16;
    let ops = 60 * scale();
    let started = Instant::now();
    let mut tasks = JoinSet::new();
    for w in 0..workers {
        let service = Arc::clone(&h.service);
        let blobs = Arc::clone(&h.blobs);
        tasks.spawn(async move {
            let mut rng = Lcg(w as u64 + 1);
            let (mut counts, mut bad) = ([0_usize; 5], Vec::new());
            for _ in 0..ops {
                let path = format!("dir{}/f{}", rng.next(4), rng.next(6));
                let op = rng.next(5);
                counts[op] += 1;
                let result = match op {
                    0 | 1 => {
                        let size = 1 + rng.next(100) as u64;
                        match service.issue(&org(), &caller(), issue(&path, size)).await {
                            Ok(issued) => {
                                blobs.put(&key_of(issued.upload), size);
                                service
                                    .register(&org(), &caller(), issued.upload)
                                    .await
                                    .map(drop)
                            }
                            Err(error) => Err(error),
                        }
                    }
                    2 => service.delete(&org(), &caller(), &path).await.map(drop),
                    3 => service
                        .download(
                            &org(),
                            &caller(),
                            DownloadRequest {
                                path,
                                version: None,
                                expires_in: None,
                            },
                        )
                        .await
                        .map(drop),
                    _ => service
                        .list(
                            &org(),
                            &caller(),
                            ListRequest {
                                prefix: format!("dir{}/", rng.next(4)),
                                cursor: None,
                                order: Order::Asc,
                                limit: Some(20),
                            },
                        )
                        .await
                        .map(drop),
                };
                if let Err(error) = result
                    && !is_expected_race(&error)
                {
                    bad.push(error.to_string());
                }
            }
            (counts, bad)
        });
    }
    let mut bad = Vec::new();
    while let Some(done) = tasks.join_next().await {
        bad.extend(done.expect("task").1);
    }
    println!("mixed: {} ops, {:?}", workers * ops, started.elapsed());
    assert!(bad.is_empty(), "unexpected failures: {bad:?}");
    assert_invariants(&h).await;
    h.finish().await;
}

/// D5: delete and register race on 30 paths. Whatever order wins, each path ends with at most
/// one current row, and a tombstone never shares a path with a second current row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn delete_races_register_without_two_current_rows() {
    let h = Harness::new("del_race", FileSettings::default()).await;
    let paths: Vec<String> = (0..30 * scale()).map(|i| format!("race/{i}")).collect();
    for path in &paths {
        upload(&h, path, 1).await;
    }
    let mut tasks = JoinSet::new();
    for path in &paths {
        let issued = h
            .service
            .issue(&org(), &caller(), issue(path, 2))
            .await
            .expect("issue");
        h.blobs.put(&key_of(issued.upload), 2);
        let (service, p) = (Arc::clone(&h.service), path.clone());
        tasks.spawn(async move {
            service
                .register(&org(), &caller(), issued.upload)
                .await
                .map(drop)
        });
        let service = Arc::clone(&h.service);
        tasks.spawn(async move { service.delete(&org(), &caller(), &p).await.map(drop) });
    }
    while let Some(done) = tasks.join_next().await {
        if let Err(error) = done.expect("task") {
            assert!(is_expected_race(&error), "unexpected: {error}");
        }
    }
    assert_invariants(&h).await;
    h.finish().await;
}

/// D9: 3 000 files over three levels page to exactly the derived listing, in both orders, with
/// no duplicate, at a page size that splits folders.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn listing_three_thousand_files_pages_to_the_derived_set() {
    let h = Harness::new("list_scale", FileSettings::default()).await;
    let n = 3000 * scale();
    h.owner
        .batch_execute(&format!(
            "INSERT INTO stair_files.files (path, version, key, size, sha256, content_type) \
             SELECT 'a' || (i % 10) || '/b' || (i % 30) || '/f' || lpad(i::text, 5, '0'), \
                    v::text, 'orgs/acme/blobs/' || v, 1, repeat('ab', 32), 'text/plain' \
             FROM (SELECT i, gen_random_uuid() AS v FROM generate_series(1, {n}) AS i) s"
        ))
        .await
        .expect("seed");
    let started = Instant::now();
    let asc = walk(&h, "", Order::Asc, 37).await;
    let mut desc = walk(&h, "", Order::Desc, 37).await;
    println!("listing: {n} files walked twice in {:?}", started.elapsed());
    let expected: Vec<String> = (0..10).map(|i| format!("a{i}/")).collect();
    assert_eq!(asc, expected);
    desc.reverse();
    assert_eq!(desc, expected, "desc is asc reversed");
    let leaf = walk(&h, "a3/b3/", Order::Asc, 7).await;
    let unique: std::collections::BTreeSet<_> = leaf.iter().collect();
    assert_eq!(leaf.len(), unique.len(), "no duplicate across pages");
    assert_eq!(leaf.len(), n / 30, "every file of the folder, once");
    assert!(leaf.windows(2).all(|w| w[0] < w[1]), "bytewise path order");
    h.finish().await;
}

/// D4/D7: an expired register window refuses every register and registers nothing, under load.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn expired_window_refuses_a_register_storm() {
    let h = Harness::new(
        "expired",
        FileSettings {
            register_window: Duration::from_secs(1),
            pending_cap: 10_000,
            ..FileSettings::default()
        },
    )
    .await;
    let mut uploads = Vec::new();
    for i in 0..50 * scale() {
        let issued = h
            .service
            .issue(&org(), &caller(), issue(&format!("e/{i}"), 1))
            .await
            .expect("issue");
        h.blobs.put(&key_of(issued.upload), 1);
        uploads.push(issued.upload);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut tasks = JoinSet::new();
    for upload in uploads {
        let service = Arc::clone(&h.service);
        tasks.spawn(async move { service.register(&org(), &caller(), upload).await });
    }
    while let Some(done) = tasks.join_next().await {
        assert!(matches!(done.expect("task"), Err(FileError::UploadExpired)));
    }
    assert_eq!(
        scalar(&h.owner, "SELECT count(*) FROM stair_files.files").await,
        "0"
    );
    assert_eq!(
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.uploads WHERE state = 'expired'"
        )
        .await,
        (50 * scale()).to_string()
    );
    h.finish().await;
}

/// Narrated walkthrough for a live demo: run alone with `--nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn demo_a_file_life_then_a_race() {
    let h = Harness::new("demo", FileSettings::default()).await;
    let issued = h
        .service
        .issue(&org(), &caller(), issue("reports/q3.pdf", 2048))
        .await
        .expect("issue");
    println!("1 issue    -> {} {}", issued.url.method, issued.url.url);
    println!("             signed headers: {:?}", issued.url.headers);
    println!(
        "             upload row: {}",
        scalar(&h.owner, "SELECT state FROM stair_files.uploads").await
    );
    h.blobs.put(&key_of(issued.upload), 2048);
    println!("2 client PUTs 2048 bytes straight to the store");
    let row = h
        .service
        .register(&org(), &caller(), issued.upload)
        .await
        .expect("register");
    println!("3 register -> version {} size {:?}", row.version, row.size);
    let get = h
        .service
        .download(
            &org(),
            &caller(),
            DownloadRequest {
                path: row.path.clone(),
                version: None,
                expires_in: None,
            },
        )
        .await
        .expect("download");
    println!("4 download -> {} {}", get.method, get.url);
    let gone = h
        .service
        .delete(&org(), &caller(), "reports/q3.pdf")
        .await
        .expect("delete");
    println!(
        "5 delete   -> tombstone {}, bytes still in store: {}",
        gone.is_delete_marker,
        h.blobs
            .head(&BlobKey::new(&org(), row.version))
            .await
            .expect("head")
            .is_some()
    );
    println!("6 race: 20 uploads of one path register at once");
    let mut tasks = JoinSet::new();
    for i in 0..20 {
        let issued = h
            .service
            .issue(&org(), &caller(), issue("hot", 1 + i))
            .await
            .expect("issue");
        h.blobs.put(&key_of(issued.upload), 1 + i);
        let service = Arc::clone(&h.service);
        tasks.spawn(async move {
            service
                .register(&org(), &caller(), issued.upload)
                .await
                .is_ok()
        });
    }
    let mut ok = 0;
    while let Some(done) = tasks.join_next().await {
        ok += usize::from(done.expect("task"));
    }
    println!(
        "   {ok} registered, {} lost the index race (retry later)",
        20 - ok
    );
    println!(
        "   current rows for 'hot': {}",
        scalar(
            &h.owner,
            "SELECT count(*) FROM stair_files.files WHERE path='hot' AND archived_at IS NULL"
        )
        .await
    );
    assert_invariants(&h).await;
    println!("7 invariants hold: one current row per path, F1 bytes, F2 keys");
    h.finish().await;
}
