// SPDX-License-Identifier: Apache-2.0
//! Phase 15: the file tables' DDL, grants and audit against a real Postgres.
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-bridge --features postgres --test live_files -- --ignored --test-threads=1
//! ```
//!
//! The test creates its own database and roles and drops them after.

#![cfg(feature = "postgres")]

use stair_bridge::PgConfig;
use stair_bridge::provision::{OrgRoles, audit_files, observe_files, render_files};

fn url_for(url: &str, database: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("scheme");
    let authority = rest.split(['/', '?']).next().expect("authority");
    format!("{scheme}://{authority}/{database}")
}

async fn cell(
    session: &mut stair_bridge::PgSession,
    stmt: &stair_bridge::table_sql::Statement,
) -> String {
    let row = session.query_row_text(stmt).await.expect("row");
    row.into_iter().next().flatten().unwrap_or_default()
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn files_ddl_audits_clean_and_refuses_drift() {
    let url = std::env::var("SERVING_POSTGRES_URL").expect("blocked: set SERVING_POSTGRES_URL");
    let mut admin = PgConfig::from_url(&url)
        .expect("url")
        .connect()
        .await
        .expect("admin");
    let (db, owner, api) = ("p15_files_db", "p15_files_owner", "p15_files_api");
    for sql in [
        format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)"),
        format!("DROP ROLE IF EXISTS {owner}"),
        format!("DROP ROLE IF EXISTS {api}"),
        format!("CREATE ROLE {owner} LOGIN SUPERUSER PASSWORD 'p15'"),
        format!("CREATE ROLE {api} LOGIN PASSWORD 'p15'"),
        format!("CREATE DATABASE {db} OWNER {owner}"),
    ] {
        admin.execute(&sql).await.expect(&sql);
    }
    let roles = OrgRoles {
        owner: owner.into(),
        writer: "p15_files_writer".into(),
        table_api: api.into(),
    };
    let owner_url = url_for(&url, db).replacen("postgres:postgres", &format!("{owner}:p15"), 1);
    let mut org = PgConfig::from_url(&owner_url)
        .expect("url")
        .connect()
        .await
        .expect("owner");

    assert_eq!(cell(&mut org, &observe_files()).await, "absent");
    org.begin().await.expect("begin");
    for stmt in render_files(&roles).expect("render") {
        org.execute_statement(&stmt)
            .await
            .unwrap_or_else(|error| panic!("{}: {error:?}", stmt.sql()));
    }
    org.commit().await.expect("commit");
    assert_eq!(cell(&mut org, &observe_files()).await, "present");
    assert_eq!(cell(&mut org, &audit_files(&roles)).await, "");

    for (drift, undo, expected) in [
        (
            "GRANT DELETE ON stair_files.files TO p15_files_api",
            "REVOKE DELETE ON stair_files.files FROM p15_files_api",
            "table files privileges of table api",
        ),
        (
            "GRANT UPDATE (key) ON stair_files.files TO p15_files_api",
            "REVOKE UPDATE (key) ON stair_files.files FROM p15_files_api",
            "table files column privileges",
        ),
        (
            "GRANT SELECT ON stair_files.uploads TO PUBLIC",
            "REVOKE SELECT ON stair_files.uploads FROM PUBLIC",
            "table uploads grant to PUBLIC",
        ),
        (
            "DROP INDEX stair_files.files_live",
            "CREATE INDEX files_live ON stair_files.files (path) WHERE archived_at IS NULL AND NOT is_delete_marker",
            "index files_live",
        ),
    ] {
        org.execute(drift).await.expect(drift);
        assert_eq!(
            cell(&mut org, &audit_files(&roles)).await,
            expected,
            "{drift}"
        );
        org.execute(undo).await.expect(undo);
        assert_eq!(cell(&mut org, &audit_files(&roles)).await, "", "{undo}");
    }

    // D5: the Table API role cannot delete, truncate or widen an update.
    let api_url = url_for(&url, db).replacen("postgres:postgres", &format!("{api}:p15"), 1);
    let mut client = PgConfig::from_url(&api_url)
        .expect("url")
        .connect()
        .await
        .expect("api");
    for sql in [
        "DELETE FROM stair_files.files",
        "TRUNCATE stair_files.files",
        "UPDATE stair_files.files SET key = 'x'",
        "DELETE FROM stair_files.uploads",
        "UPDATE stair_files.uploads SET size = 1",
    ] {
        let refused = client.execute(sql).await.expect_err(sql);
        assert_eq!(refused.sqlstate(), "42501", "{sql}");
    }
    client.close().await;
    org.close().await;
    admin
        .execute(&format!("DROP DATABASE {db} WITH (FORCE)"))
        .await
        .expect("drop");
    admin
        .execute(&format!("DROP ROLE {owner}"))
        .await
        .expect("drop");
    admin
        .execute(&format!("DROP ROLE {api}"))
        .await
        .expect("drop");
    admin.close().await;
}
