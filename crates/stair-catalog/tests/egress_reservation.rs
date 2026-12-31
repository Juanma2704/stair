// SPDX-License-Identifier: Apache-2.0
//! P12.36 PD1 (V2): migration 0024's partial unique indexes and CHECKs, exercised with direct
//! inserts on SQLite and, `#[ignore]`d, on Postgres (`STAIR_CATALOG_TEST_POSTGRES_URL`).

#[path = "support/pg.rs"]
mod pg;

use stair_catalog::{CatalogStoreBackend, CatalogUrl, SqlJobSpecStore};

const INSERT: &str = "INSERT INTO pipeline_reservation (first_id, last_id, ns, table_id, sink) \
                      VALUES ($1, $1, 'org:acme', $2, $3)";

/// Runs the same attack on any sqlx pool: `$pool.acquire()` rows go through `INSERT`.
macro_rules! assert_reservation_rules {
    ($pool:expr, $base:expr) => {{
        let pool = $pool;
        let base: i64 = $base;
        let table = uuid::Uuid::new_v4().to_string();
        let insert = |offset: i64, table: Option<&str>, sink: Option<&str>| {
            sqlx::query(INSERT)
                .bind(base + offset)
                .bind(table.map(str::to_owned))
                .bind(sink.map(str::to_owned))
                .execute(&pool)
        };

        insert(0, Some(&table), None)
            .await
            .expect("first Table row");
        insert(1, Some(&table), Some("a"))
            .await
            .expect("Egress beside Table");
        insert(2, Some(&table), Some("b"))
            .await
            .expect("second sink");
        insert(3, Some(&table), None)
            .await
            .expect_err("a second Table row for one table");
        insert(4, Some(&table), Some("a"))
            .await
            .expect_err("a second Egress row for one (table, sink)");
        insert(5, None, Some("a"))
            .await
            .expect_err("a sink without a table");
        insert(6, None, None).await.expect("Run rows hold no table");
        insert(7, None, None)
            .await
            .expect("Run rows never collide on NULL");

        sqlx::query("DELETE FROM pipeline_reservation WHERE first_id >= $1 AND first_id < $2")
            .bind(base)
            .bind(base + 8)
            .execute(&pool)
            .await
            .expect("cleanup");
    }};
}

#[tokio::test]
async fn sqlite_refuses_duplicate_table_and_egress_rows() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();

    assert_reservation_rules!(pool, 1);
}

#[tokio::test]
#[ignore = "requires a real Postgres; set STAIR_CATALOG_TEST_POSTGRES_URL"]
async fn postgres_refuses_duplicate_table_and_egress_rows() {
    let url = pg::require_pg_url();
    // Connecting runs the catalog migrations, 0024 included.
    let backend = CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&url).unwrap(),
    };
    SqlJobSpecStore::connect(backend).await.unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();

    // High ids no id-allocation test reaches; cleaned up by the macro.
    assert_reservation_rules!(pool, 4_200_000_000 + i64::from(std::process::id()));
}
