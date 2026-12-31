// SPDX-License-Identifier: Apache-2.0
//! P12.35 D-MG2 boot test. A catalog written before `0022` holds a Batch spec in the
//! old shape. Boot must migrate it, and must refuse a row it cannot decode by naming it.
//!
//! The SQLite row runs by default. The PostgreSQL row is `#[ignore]`. It migrates to version
//! 21 first, so it makes an empty database of its own on the server the URL names:
//!
//! ```text
//! STAIR_CATALOG_TEST_POSTGRES_URL=postgres://postgres:stair@localhost:PORT/postgres \
//!     cargo test -p stair-catalog --test stored_spec_migration -- --ignored
//! ```

use std::str::FromStr;

use stair_catalog::{
    CatalogStoreBackend, CatalogUrl, JobSpecStore, Namespace, OrgId, Parallelism, PipelineId,
    SpecId, SqlJobSpecStore, TaskSpec,
};

#[path = "support/pg.rs"]
mod pg;

/// Last migration before `0022`.
const LAST_OLD_MIGRATION: i64 = 21;

const OLD_BATCH_BODY: &str = r#"{"Batch":{"topic":"acme.trigger.batch.workflow"}}"#;
const REMOVED_VARIANT_BODY: &str = r#"{"Provision":{"removed":true}}"#;

fn backend(url: &str) -> CatalogStoreBackend {
    CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(url).unwrap_or_else(|e| panic!("valid catalog url {url}: {e}")),
    }
}

/// Migrate an empty database up to version `$last` and no further.
macro_rules! migrate_to {
    ($pool:expr, $last:expr) => {{
        let mut old = sqlx::migrate!("./migrations");
        let kept: Vec<_> = old
            .migrations
            .iter()
            .filter(|m| m.version <= $last)
            .cloned()
            .collect();
        old.migrations = std::borrow::Cow::Owned(kept);
        old.run($pool).await.expect("migrate to an old version");
    }};
}

/// Migrate to 21, write the two kinds of row, boot, and check both outcomes.
macro_rules! boot_scenario {
    ($pool:expr, $url:expr) => {{
        let pool = $pool;
        let url: String = $url;
        migrate_to!(&pool, LAST_OLD_MIGRATION);
        for sql in [
            "INSERT INTO namespace (ns, revision) VALUES ('org:old', 1)",
            "INSERT INTO pipeline (pipeline_id, ns, kind, state, parallelism) \
             VALUES (1, 'org:old', 'batch', 'pending', '{\"Partitioned\":1}')",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .expect("seed old batch pipeline");
        }
        sqlx::query(
            "INSERT INTO task_spec (spec_id, pipeline_id, spec_key, body) \
             VALUES (10, 1, 'batch', $1)",
        )
        .bind(OLD_BATCH_BODY)
        .execute(&pool)
        .await
        .expect("seed old batch spec");

        let store = SqlJobSpecStore::connect(backend(&url))
            .await
            .expect("the old Batch row migrates and boots");
        let snapshot = store.snapshot().await;
        let doc = snapshot
            .namespace(&Namespace::Org(OrgId::new("old")))
            .expect("old org namespace");
        assert_eq!(doc.specs[&SpecId::new(10)].body, TaskSpec::Batch);
        assert_eq!(
            doc.pipelines[&PipelineId::new(1)].parallelism,
            Parallelism::Singleton
        );
        drop(store);

        for sql in [
            "INSERT INTO namespace (ns, revision) VALUES ('org:bad', 1)",
            "INSERT INTO pipeline (pipeline_id, ns, kind, state, parallelism) \
             VALUES (2, 'org:bad', 'provision', 'pending', '\"Singleton\"')",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .expect("seed removed-variant pipeline");
        }
        sqlx::query(
            "INSERT INTO task_spec (spec_id, pipeline_id, spec_key, body) \
             VALUES (20, 2, 'removed', $1)",
        )
        .bind(REMOVED_VARIANT_BODY)
        .execute(&pool)
        .await
        .expect("seed removed-variant spec");

        let err = SqlJobSpecStore::connect(backend(&url))
            .await
            .err()
            .expect("a row that cannot decode refuses boot")
            .to_string();
        for part in [
            "task_spec 20",
            "namespace org:bad",
            "key removed",
            "DELETE FROM pipeline WHERE pipeline_id = 2",
        ] {
            assert!(err.contains(part), "{part:?} missing from: {err}");
        }
    }};
}

/// A new SQLite file, its URL, and a pool beside the store's.
async fn scratch_sqlite() -> (std::path::PathBuf, String, sqlx::SqlitePool) {
    let path = std::env::temp_dir().join(format!(
        "stair_stored_spec_{}.db",
        uuid::Uuid::new_v4().simple()
    ));
    let url = format!("sqlite://{}", path.display());
    let options = sqlx::sqlite::SqliteConnectOptions::from_str(&url)
        .expect("sqlite url")
        .create_if_missing(true);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("side pool");
    (path, url, pool)
}

/// An empty database of its own on the server the configured URL names.
async fn scratch_postgres() -> (sqlx::PgPool, String, String, sqlx::PgPool) {
    let configured = pg::require_pg_url();
    let (address, parameters) = match configured.split_once('?') {
        Some((address, parameters)) => (address, format!("?{parameters}")),
        None => (configured.as_str(), String::new()),
    };
    let (server_url, _) = address
        .rsplit_once('/')
        .expect("the test url names a database");
    let name = format!("stair_stored_spec_{}", uuid::Uuid::new_v4().simple());
    let server = sqlx::PgPool::connect(&configured).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&server)
        .await
        .expect("create a scratch database");
    let url = format!("{server_url}/{name}{parameters}");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("side pool");
    (server, name, url, pool)
}

async fn drop_scratch(server: sqlx::PgPool, name: String, pool: sqlx::PgPool) {
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&server)
    .await
    .expect("drop the scratch database");
}

/// Applies every migration but 0034 and 0035, as a checkout without P12.46
/// does, then all of them: 0036 must not depend on the order branches land in.
macro_rules! deploy_before_its_predecessors {
    ($pool:expr) => {{
        let pool = $pool;
        let mut without = sqlx::migrate!("./migrations");
        let kept: Vec<_> = without
            .migrations
            .iter()
            .filter(|m| !matches!(m.version, 34 | 35))
            .cloned()
            .collect();
        without.migrations = std::borrow::Cow::Owned(kept);
        without
            .run(&pool)
            .await
            .expect("0036 without 0034 and 0035");
        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .expect("0034 and 0035 after 0036");
        sqlx::query("SELECT instance FROM owner_fence")
            .fetch_all(&pool)
            .await
            .expect("instance column");
        sqlx::query("SELECT id, cuts, finished_at FROM deploy")
            .fetch_all(&pool)
            .await
            .expect("deploy table");
    }};
}

#[tokio::test]
async fn p1311_sqlite_deploy_migration_lands_before_or_after_its_predecessors() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .expect("memory database");
    deploy_before_its_predecessors!(pool);
}

#[tokio::test]
#[ignore = "needs STAIR_CATALOG_TEST_POSTGRES_URL"]
async fn p1311_postgres_deploy_migration_lands_before_or_after_its_predecessors() {
    let configured = pg::require_pg_url();
    let server = sqlx::PgPool::connect(&configured).await.expect("connect");
    let name = format!("stair_p1311_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&server)
        .await
        .expect("create a scratch database");
    let options = sqlx::postgres::PgConnectOptions::from_str(&configured)
        .expect("postgres url")
        .database(&name);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("side pool");
    deploy_before_its_predecessors!(pool.clone());
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&server)
    .await
    .expect("drop the scratch database");
}

#[tokio::test]
async fn sqlite_old_batch_row_migrates_and_a_removed_variant_is_refused_by_name() {
    let (path, url, pool) = scratch_sqlite().await;
    boot_scenario!(pool.clone(), url);
    pool.close().await;
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
#[ignore = "needs STAIR_CATALOG_TEST_POSTGRES_URL"]
async fn postgres_old_batch_row_migrates_and_a_removed_variant_is_refused_by_name() {
    let (server, name, url, pool) = scratch_postgres().await;
    boot_scenario!(pool.clone(), url);
    drop_scratch(server, name, pool).await;
}

/// Last migration of the earlier release.
const LAST_EARLIER_MIGRATION: i64 = 33;

const ORG_DOCUMENT_ROW: &str = "INSERT INTO org_document (org, revision, document, \"by\") \
     VALUES ('old', 'r1', '{}', 'u')";
const ORG_RECORD_ROW: &str =
    "INSERT INTO org_record (org, creator, name) VALUES ('old', 'u', 'Old')";

/// Every column of the migration table, as the database holds it.
macro_rules! migration_rows {
    ($pool:expr) => {
        sqlx::query_as::<_, (i64, String, String, bool, Vec<u8>, i64)>(
            "SELECT version, description, CAST(installed_on AS TEXT), success, checksum, \
             execution_time FROM _sqlx_migrations ORDER BY version",
        )
        .fetch_all($pool)
        .await
        .expect("read the migration table")
    };
}

/// The connect is refused, says how to reset, and leaves the migration table as it was.
macro_rules! assert_refused {
    ($pool:expr, $url:expr) => {{
        let before = migration_rows!($pool);
        let err = SqlJobSpecStore::connect(backend($url))
            .await
            .err()
            .expect("an earlier release's catalog is refused")
            .to_string();
        for part in ["earlier release", "To reset", "drop the catalog database"] {
            assert!(err.contains(part), "{part:?} missing from: {err}");
        }
        assert_eq!(migration_rows!($pool), before);
    }};
}

/// The rows that are refused: each table alone, and a catalog from before `org_record`.
const REFUSED: [(i64, &str); 3] = [
    (LAST_EARLIER_MIGRATION, ORG_DOCUMENT_ROW),
    (LAST_EARLIER_MIGRATION, ORG_RECORD_ROW),
    (LAST_OLD_MIGRATION, ORG_DOCUMENT_ROW),
];

#[tokio::test]
async fn earlier_release_sqlite_catalog_with_an_org_is_refused_unchanged() {
    for (last, row) in REFUSED {
        let (path, url, pool) = scratch_sqlite().await;
        migrate_to!(&pool, last);
        sqlx::query(row)
            .execute(&pool)
            .await
            .expect("seed an org row");
        let bytes = std::fs::read(&path).expect("read the catalog file");
        assert_refused!(&pool, &url);
        assert_eq!(std::fs::read(&path).expect("read the catalog file"), bytes);
        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }
}

#[tokio::test]
async fn earlier_release_sqlite_empty_catalog_and_a_new_one_with_rows_start() {
    for (last, rows) in [
        (LAST_EARLIER_MIGRATION, &[][..]),
        (i64::MAX, &[ORG_DOCUMENT_ROW, ORG_RECORD_ROW][..]),
    ] {
        let (path, url, pool) = scratch_sqlite().await;
        migrate_to!(&pool, last);
        for row in rows {
            sqlx::query(*row).execute(&pool).await.expect("seed a row");
        }
        SqlJobSpecStore::connect(backend(&url))
            .await
            .expect("the catalog starts");
        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }
}

#[tokio::test]
#[ignore = "needs STAIR_CATALOG_TEST_POSTGRES_URL"]
async fn earlier_release_postgres_catalog_with_an_org_is_refused_unchanged() {
    for (last, row) in REFUSED {
        let (server, name, url, pool) = scratch_postgres().await;
        migrate_to!(&pool, last);
        sqlx::query(row)
            .execute(&pool)
            .await
            .expect("seed an org row");
        assert_refused!(&pool, &url);
        drop_scratch(server, name, pool).await;
    }
}

#[tokio::test]
#[ignore = "needs STAIR_CATALOG_TEST_POSTGRES_URL"]
async fn earlier_release_postgres_empty_catalog_and_a_new_one_with_rows_start() {
    for (last, rows) in [
        (LAST_EARLIER_MIGRATION, &[][..]),
        (i64::MAX, &[ORG_DOCUMENT_ROW, ORG_RECORD_ROW][..]),
    ] {
        let (server, name, url, pool) = scratch_postgres().await;
        migrate_to!(&pool, last);
        for row in rows {
            sqlx::query(*row).execute(&pool).await.expect("seed a row");
        }
        SqlJobSpecStore::connect(backend(&url))
            .await
            .expect("the catalog starts");
        drop_scratch(server, name, pool).await;
    }
}
