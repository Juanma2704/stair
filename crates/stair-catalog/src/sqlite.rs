// SPDX-License-Identifier: Apache-2.0
//! SQLite backend — single-connection pool (never reaped; in-memory DBs
//! would be wiped otherwise). Shared trait bodies live in [`super::backend`].

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};

use super::backend::{
    SqlBackend, applied_plan_forget, applied_plan_load, applied_plan_put, check_fence,
    fetch_all_rows, transactional_apply,
};
use super::mapping::CatalogRows;
use crate::db::tx::FENCE_TAKEOVER;
use crate::db::{FENCE_PLAIN, LITE_BEGIN, Pool};
use crate::plan::Applied;
use crate::{
    AppliedPlanError, ApplyError, BackendError, CatalogUrl, DesiredState, JobSpecMutation,
    Namespace, Revision, StoreOptions,
};

const MAX_CONNECTIONS: u32 = 1;

/// Stand-in for "effectively infinite" — `Duration::MAX` overflows
/// `tokio::time::timeout` internals.
const EFFECTIVELY_INFINITE: Duration = Duration::from_secs(60 * 60 * 24 * 365 * 100);

/// Whether `_sqlx_migrations`, `org_document` and `org_record` exist, in that order.
pub(crate) const RELEASE_TABLES: &str = "SELECT \
     EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_sqlx_migrations'), \
     EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'org_document'), \
     EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'org_record')";

pub(super) struct SqliteDb {
    pool: SqlitePool,
}

impl SqliteDb {
    pub(super) async fn connect(
        url: &CatalogUrl,
        authority: &StoreOptions,
    ) -> Result<Self, BackendError> {
        let options = SqliteConnectOptions::from_str(url.dsn())
            .map_err(|e| BackendError::from_source("invalid sqlite catalog url", e))?
            .foreign_keys(true)
            .busy_timeout(authority.sqlite_busy_timeout)
            .create_if_missing(true);

        let pool = SqlitePoolOptions::new()
            .min_connections(MAX_CONNECTIONS)
            .max_connections(MAX_CONNECTIONS)
            .acquire_timeout(EFFECTIVELY_INFINITE)
            // Never reap: recycling the only connection wipes in-memory DBs.
            // No ping before acquire: that wait is a timer, and paused test
            // time advances it to PoolTimedOut on this single connection.
            .test_before_acquire(false)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(options)
            .await
            .map_err(|e| {
                BackendError::from_source("failed to connect to sqlite catalog store", e)
            })?;

        Ok(Self { pool })
    }
}

#[async_trait]
impl SqlBackend for SqliteDb {
    fn pool(&self) -> Pool {
        Pool::Lite(self.pool.clone())
    }

    async fn migrate(&self) -> Result<(), BackendError> {
        crate::backend::MIGRATOR
            .run(&self.pool)
            .await
            .map_err(|e| BackendError::from_source("failed to run catalog migrations", e))
    }

    async fn fetch_all_rows(&self) -> Result<CatalogRows, BackendError> {
        fetch_all_rows!(&self.pool)
    }

    async fn transactional_apply(
        &self,
        epoch: i64,
        ns: &Namespace,
        expected: Option<Revision>,
        mutation: JobSpecMutation,
        state: &DesiredState,
    ) -> Result<Applied, ApplyError> {
        let mut tx = self
            .pool
            .begin_with(LITE_BEGIN)
            .await
            .map_err(crate::backend::err::begin)?;
        check_fence!(
            tx,
            FENCE_PLAIN,
            epoch,
            crate::backend::err::fence,
            ApplyError::Fenced
        );
        transactional_apply!(tx, ns, expected, mutation, state)
    }

    async fn applied_plan_load(&self) -> Result<Vec<(i64, String)>, BackendError> {
        applied_plan_load!(&self.pool)
    }

    async fn applied_plan_put(
        &self,
        epoch: i64,
        pipeline_id: i64,
        config: &str,
    ) -> Result<(), AppliedPlanError> {
        let mut tx = self
            .pool
            .begin_with(LITE_BEGIN)
            .await
            .map_err(crate::backend::err::applied_plan)?;
        check_fence!(
            tx,
            FENCE_PLAIN,
            epoch,
            crate::backend::err::applied_plan,
            AppliedPlanError::Fenced
        );
        applied_plan_put!(tx, pipeline_id, config)
    }

    async fn applied_plan_forget(
        &self,
        epoch: i64,
        pipeline_id: i64,
    ) -> Result<(), AppliedPlanError> {
        let mut tx = self
            .pool
            .begin_with(LITE_BEGIN)
            .await
            .map_err(crate::backend::err::applied_plan)?;
        check_fence!(
            tx,
            FENCE_PLAIN,
            epoch,
            crate::backend::err::applied_plan,
            AppliedPlanError::Fenced
        );
        applied_plan_forget!(tx, pipeline_id)
    }

    async fn fence_takeover(&self, new_instance: &str) -> Result<(i64, String), BackendError> {
        sqlx::query_as(FENCE_TAKEOVER)
            .bind(new_instance)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| BackendError::from_source("failed to take over the owner fence", e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CatalogUrl;
    use crate::backend::MEM_SQLITE_URL;

    /// Replay one migration file. `sqlx::query` runs a single statement, so
    /// comment lines are dropped first and the rest is split on `;`.
    async fn replay(pool: &SqlitePool, file: &str) {
        let body = file
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with("--"))
            .collect::<Vec<_>>()
            .join(" ");
        for sql in body.split(';').filter(|sql| !sql.trim().is_empty()) {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(pool)
                .await
                .unwrap_or_else(|e| panic!("migration statement failed: {e}; sql={sql}"));
        }
    }

    #[tokio::test]
    async fn migrate_creates_catalog_tables() {
        let url =
            CatalogUrl::parse(MEM_SQLITE_URL).expect("sqlite::memory: is a valid catalog URL");
        let db = SqliteDb::connect(&url, &StoreOptions::default())
            .await
            .unwrap();
        db.migrate().await.unwrap();

        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlx_%' \
             AND name NOT LIKE '_sqlx_%' ORDER BY name",
        )
        .fetch_all(&db.pool)
        .await
        .expect("querying sqlite_master should succeed");

        assert_eq!(
            tables,
            vec![
                "access_token",
                "applied_plan",
                "attempt",
                "attempt_closure",
                "authority_document",
                "authority_hold",
                "change_member",
                "change_obligation",
                "change_record",
                "declared_schema",
                "definition_ref",
                "definition_version",
                "deploy",
                "footprint",
                "governance_event",
                "instance_org",
                "namespace",
                "org_admission",
                "org_database_login",
                "org_document",
                "org_query_token",
                "org_record",
                "org_role",
                "owner_fence",
                "partition_binding",
                "pipeline",
                "pipeline_reservation",
                "resource",
                "retired_view",
                "schema_revision",
                "service_token",
                "stair_table",
                "table_label",
                "table_version",
                "task_spec"
            ]
        );
    }

    #[tokio::test]
    async fn token_role_a_service_token_written_before_0027_reads_reader() {
        let url =
            CatalogUrl::parse(MEM_SQLITE_URL).expect("sqlite::memory: is a valid catalog URL");
        let db = SqliteDb::connect(&url, &StoreOptions::default())
            .await
            .unwrap();
        replay(&db.pool, include_str!("../migrations/0026_credentials.sql")).await;
        sqlx::query(
            "INSERT INTO service_token (id, org, name, hash) VALUES ('i', 'a', 'ci', x'00')",
        )
        .execute(&db.pool)
        .await
        .expect("seed row without role");

        replay(
            &db.pool,
            include_str!("../migrations/0027_service_token_role.sql"),
        )
        .await;

        let role: String = sqlx::query_scalar("SELECT role FROM service_token WHERE id = 'i'")
            .fetch_one(&db.pool)
            .await
            .expect("role column");
        assert_eq!(role, "reader");
    }

    #[tokio::test]
    async fn kind_a_service_token_written_before_0029_reads_service() {
        let url =
            CatalogUrl::parse(MEM_SQLITE_URL).expect("sqlite::memory: is a valid catalog URL");
        let db = SqliteDb::connect(&url, &StoreOptions::default())
            .await
            .unwrap();
        replay(&db.pool, include_str!("../migrations/0026_credentials.sql")).await;
        replay(
            &db.pool,
            include_str!("../migrations/0027_service_token_role.sql"),
        )
        .await;
        sqlx::query(
            "INSERT INTO service_token (id, org, name, hash, role) \
             VALUES ('i', 'a', 'ci', x'00', 'admin')",
        )
        .execute(&db.pool)
        .await
        .expect("seed row without kind");

        replay(&db.pool, include_str!("../migrations/0029_deploy_key.sql")).await;

        let kind: String = sqlx::query_scalar("SELECT kind FROM service_token WHERE id = 'i'")
            .fetch_one(&db.pool)
            .await
            .expect("kind column");
        assert_eq!(kind, "service");
    }
}
