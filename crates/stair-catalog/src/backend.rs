// SPDX-License-Identifier: Apache-2.0
//! SQL backend seam: shared queries / transaction path, plus dialect
//! `connect` in `sqlite.rs` / `postgres.rs`.

use async_trait::async_trait;
use sqlx::migrate::Migrator;

use super::mapping::CatalogRows;
use super::{postgres::PostgresDb, sqlite::SqliteDb};
use crate::db::Pool;
use crate::db::tx::Lost;
use crate::plan::Applied;
use crate::{
    AppliedPlanError, ApplyError, BackendError, CatalogScheme, CatalogStoreBackend, CatalogUrl,
    DesiredState, JobSpecMutation, Namespace, Revision, StoreOptions,
};

pub(crate) static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// One SQL database. Object-safe so the store holds `Box<dyn SqlBackend>`.
/// `connect` stays off the trait — it is the only per-dialect policy.
#[async_trait]
pub(crate) trait SqlBackend: Send + Sync + 'static {
    async fn migrate(&self) -> Result<(), BackendError>;

    async fn fetch_all_rows(&self) -> Result<CatalogRows, BackendError>;

    /// One transaction: check the fence, check revision, plan, write, commit.
    /// Failure before commit leaves rows and revision untouched.
    async fn transactional_apply(
        &self,
        epoch: i64,
        ns: &Namespace,
        expected: Option<Revision>,
        mutation: JobSpecMutation,
        state: &DesiredState,
    ) -> Result<Applied, ApplyError>;

    /// Every `applied_plan` row as `(pipeline_id, config)`. JSON stays encoded
    /// here; [`crate::applied`] owns the codec. Test fakes default to empty.
    async fn applied_plan_load(&self) -> Result<Vec<(i64, String)>, BackendError> {
        Ok(Vec::new())
    }

    /// Upsert one `applied_plan` row. Own fenced transaction; no revision, no
    /// bell. Test fakes default to `Ok`.
    async fn applied_plan_put(
        &self,
        epoch: i64,
        pipeline_id: i64,
        config: &str,
    ) -> Result<(), AppliedPlanError> {
        let _ = (epoch, pipeline_id, config);
        Ok(())
    }

    /// Delete one `applied_plan` row, fenced. Absent is `Ok`. Test fakes default
    /// to `Ok`.
    async fn applied_plan_forget(
        &self,
        epoch: i64,
        pipeline_id: i64,
    ) -> Result<(), AppliedPlanError> {
        let _ = (epoch, pipeline_id);
        Ok(())
    }

    /// The pool the authority seam runs on (TY1). Test fakes return a lazy pool.
    fn pool(&self) -> Pool;

    /// Raise `owner_fence.epoch` and return the new epoch (CG4) with the
    /// catalog's instance id, which `new_instance` becomes on the first
    /// takeover (D14). Test fakes default to a typed error.
    async fn fence_takeover(&self, new_instance: &str) -> Result<(i64, String), BackendError> {
        let _ = new_instance;
        Err(BackendError::new(
            "fence takeover unsupported by this backend",
        ))
    }
}

pub(super) const MEM_SQLITE_URL: &str = "sqlite::memory:";

/// Pick dialect from [`CatalogUrl::scheme`]. `Mem` always uses [`MEM_SQLITE_URL`].
/// `lost` is raised by the Postgres lock-session probe.
pub(super) async fn open(
    backend: CatalogStoreBackend,
    options: &StoreOptions,
    lost: Lost,
) -> Result<Box<dyn SqlBackend>, BackendError> {
    match backend {
        CatalogStoreBackend::Mem => {
            let url =
                CatalogUrl::parse(MEM_SQLITE_URL).expect("sqlite::memory: is a valid catalog URL");
            Ok(Box::new(SqliteDb::connect(&url, options).await?))
        }
        CatalogStoreBackend::Sql { url } if url.is_in_memory_sqlite() => Err(BackendError::new(
            "CatalogStoreBackend::Sql received an in-memory sqlite URL; use CatalogStoreBackend::Mem instead",
        )),
        CatalogStoreBackend::Sql { url } => match url.scheme() {
            CatalogScheme::Sqlite => Ok(Box::new(SqliteDb::connect(&url, options).await?)),
            CatalogScheme::Postgres => {
                Ok(Box::new(PostgresDb::connect(&url, options, lost).await?))
            }
        },
    }
}

/// Shared SQL text — `$N` placeholders and `ON CONFLICT` work on both dialects.
pub(super) mod sql {
    pub(crate) const SELECT_NAMESPACE_REVISION: &str =
        "SELECT revision FROM namespace WHERE ns = $1";
    pub(crate) const SELECT_NAMESPACES: &str = "SELECT ns, revision FROM namespace";
    pub(crate) const SELECT_PIPELINES: &str =
        "SELECT pipeline_id, ns, kind, state, parallelism FROM pipeline";
    pub(crate) const SELECT_TASK_SPECS: &str =
        "SELECT spec_id, pipeline_id, spec_key, body, parallelism, input FROM task_spec";
    pub(crate) const SELECT_PARTITION_BINDINGS: &str =
        "SELECT spec_id, partitions FROM partition_binding";
    pub(crate) const SELECT_RESERVATIONS: &str =
        "SELECT first_id, last_id, ns, table_id, sink FROM pipeline_reservation";

    pub(crate) const UPSERT_NAMESPACE: &str = "INSERT INTO namespace (ns, revision) VALUES ($1, $2) \
         ON CONFLICT (ns) DO UPDATE SET revision = excluded.revision";
    pub(crate) const INSERT_PIPELINE: &str = "INSERT INTO pipeline (pipeline_id, ns, kind, state, parallelism) \
         VALUES ($1, $2, $3, $4, $5)";
    pub(crate) const UPDATE_PIPELINE_PHASE: &str =
        "UPDATE pipeline SET state = $2 WHERE pipeline_id = $1";
    pub(crate) const DELETE_PIPELINE: &str = "DELETE FROM pipeline WHERE pipeline_id = $1";
    pub(crate) const DELETE_TASK_SPECS_FOR_PIPELINE: &str =
        "DELETE FROM task_spec WHERE pipeline_id = $1";
    pub(crate) const INSERT_TASK_SPEC: &str = "INSERT INTO task_spec (spec_id, pipeline_id, spec_key, body, parallelism, input) \
         VALUES ($1, $2, $3, $4, $5, $6)";
    pub(crate) const INSERT_RESERVATION: &str = "INSERT INTO pipeline_reservation (first_id, last_id, ns, table_id, sink) VALUES ($1, $2, $3, $4, $5)";
    pub(crate) const RESERVATION_OVERLAPS: &str = "SELECT EXISTS(SELECT 1 FROM pipeline_reservation \
         WHERE first_id <= $1 AND last_id >= $2)";
    pub(crate) const UPSERT_PARTITION_BINDING: &str = "INSERT INTO partition_binding (spec_id, partitions) VALUES ($1, $2) \
         ON CONFLICT (spec_id) DO UPDATE SET partitions = excluded.partitions";

    pub(crate) const SELECT_APPLIED_PLANS: &str =
        "SELECT pipeline_id, config FROM applied_plan ORDER BY pipeline_id";

    pub(crate) const UPSERT_APPLIED_PLAN: &str = "INSERT INTO applied_plan \
         (pipeline_id, config, updated_at) VALUES ($1, $2, $3) \
         ON CONFLICT (pipeline_id) DO UPDATE SET \
             config     = excluded.config, \
             updated_at = excluded.updated_at";

    pub(crate) const DELETE_APPLIED_PLAN: &str = "DELETE FROM applied_plan WHERE pipeline_id = $1";
}

// Macros (not generics): a generic over `sqlx::Executor` does not compile
// once `#[async_trait]` boxes the method. Do not refactor these into
// functions — that was tried and fails from every `#[async_trait]` caller.

macro_rules! fetch_all_rows {
    ($pool:expr) => {{
        use $crate::backend::sql;

        async {
            Ok::<_, sqlx::Error>($crate::mapping::CatalogRows {
                namespaces: sqlx::query_as(sql::SELECT_NAMESPACES)
                    .fetch_all($pool)
                    .await?,
                pipelines: sqlx::query_as(sql::SELECT_PIPELINES)
                    .fetch_all($pool)
                    .await?,
                task_specs: sqlx::query_as(sql::SELECT_TASK_SPECS)
                    .fetch_all($pool)
                    .await?,
                partition_bindings: sqlx::query_as(sql::SELECT_PARTITION_BINDINGS)
                    .fetch_all($pool)
                    .await?,
                reservations: sqlx::query_as(sql::SELECT_RESERVATIONS)
                    .fetch_all($pool)
                    .await?,
            })
        }
        .await
        .map_err(|e| $crate::BackendError::from_source("failed to load catalog rows", e))
    }};
}

/// First statement of a write transaction (D1): leaves the function with `Fenced`
/// unless `$epoch` still leads. On Postgres `$fence` share-locks the row, so a
/// takeover waits for this commit. The dropped transaction rolls back.
macro_rules! check_fence {
    ($tx:ident, $fence:expr, $epoch:expr, $wrap:path, $fenced:expr) => {{
        let held: i64 = sqlx::query_scalar($fence)
            .fetch_one(&mut *$tx)
            .await
            .map_err($wrap)?;
        if held != $epoch {
            return Err($fenced);
        }
    }};
}

macro_rules! transactional_apply {
    ($tx:ident, $ns:expr, $expected:expr, $mutation:expr, $state:expr) => {{
        use $crate::backend::{err, sql};
        use $crate::plan;

        let ns_key = $ns.as_key();
        let actual: Option<i64> = sqlx::query_scalar(sql::SELECT_NAMESPACE_REVISION)
            .bind(&ns_key)
            .fetch_optional(&mut *$tx)
            .await
            .map_err(err::select_revision)?;

        let (ops, applied) = plan::plan($ns, actual, $expected, $mutation, $state)?;
        $crate::backend::run_row_ops!($tx, &ns_key, ops);

        $tx.commit().await.map_err(err::commit)?;
        Ok(applied)
    }};
}

macro_rules! run_row_ops {
    ($tx:expr, $ns_key:expr, $ops:expr) => {{
        use $crate::backend::{err, sql};
        use $crate::plan::RowOp;

        for op in $ops {
            match op {
                RowOp::UpsertNamespace { revision } => {
                    sqlx::query(sql::UPSERT_NAMESPACE)
                        .bind($ns_key)
                        .bind(revision)
                        .execute(&mut *$tx)
                        .await
                }
                RowOp::InsertPipeline {
                    pipeline_id,
                    ns,
                    kind,
                    state,
                    parallelism,
                } => {
                    sqlx::query(sql::INSERT_PIPELINE)
                        .bind(pipeline_id)
                        .bind(ns)
                        .bind(kind)
                        .bind(state)
                        .bind(parallelism)
                        .execute(&mut *$tx)
                        .await
                }
                RowOp::UpdatePipelinePhase { pipeline_id, state } => {
                    sqlx::query(sql::UPDATE_PIPELINE_PHASE)
                        .bind(pipeline_id)
                        .bind(state)
                        .execute(&mut *$tx)
                        .await
                }
                RowOp::DeletePipeline { pipeline_id } => {
                    sqlx::query(sql::DELETE_PIPELINE)
                        .bind(pipeline_id)
                        .execute(&mut *$tx)
                        .await
                }
                RowOp::DeleteTaskSpecsForPipeline { pipeline_id } => {
                    sqlx::query(sql::DELETE_TASK_SPECS_FOR_PIPELINE)
                        .bind(pipeline_id)
                        .execute(&mut *$tx)
                        .await
                }
                RowOp::InsertTaskSpec {
                    spec_id,
                    pipeline_id,
                    spec_key,
                    body,
                    parallelism,
                    input,
                } => {
                    sqlx::query(sql::INSERT_TASK_SPEC)
                        .bind(spec_id)
                        .bind(pipeline_id)
                        .bind(spec_key)
                        .bind(body)
                        .bind(parallelism)
                        .bind(input)
                        .execute(&mut *$tx)
                        .await
                }
                RowOp::UpsertPartitionBinding {
                    spec_id,
                    partitions,
                } => {
                    sqlx::query(sql::UPSERT_PARTITION_BINDING)
                        .bind(spec_id)
                        .bind(partitions)
                        .execute(&mut *$tx)
                        .await
                }
                RowOp::InsertReservation {
                    first_id,
                    last_id,
                    ns,
                    table_id,
                    sink,
                } => {
                    let overlaps: bool = sqlx::query_scalar(sql::RESERVATION_OVERLAPS)
                        .bind(last_id)
                        .bind(i64::from(first_id.get()))
                        .fetch_one(&mut *$tx)
                        .await
                        .map_err(err::select_reservation)?;
                    if overlaps {
                        return Err($crate::ApplyError::Reserved {
                            pipeline_id: first_id,
                        });
                    }
                    sqlx::query(sql::INSERT_RESERVATION)
                        .bind(i64::from(first_id.get()))
                        .bind(last_id)
                        .bind(ns)
                        .bind(table_id)
                        .bind(sink)
                        .execute(&mut *$tx)
                        .await
                }
            }
            .map_err(err::row_op)?;
        }
    }};
}

macro_rules! applied_plan_load {
    ($pool:expr) => {{
        sqlx::query_as($crate::backend::sql::SELECT_APPLIED_PLANS)
            .fetch_all($pool)
            .await
            .map_err(|e| $crate::BackendError::from_source("failed to read applied plan rows", e))
    }};
}

macro_rules! applied_plan_put {
    ($tx:ident, $pipeline_id:expr, $config:expr) => {{
        sqlx::query($crate::backend::sql::UPSERT_APPLIED_PLAN)
            .bind($pipeline_id)
            .bind($config)
            .bind($crate::mapping::encode_rfc3339($crate::mapping::now_utc()))
            .execute(&mut *$tx)
            .await
            .map_err(|e| {
                $crate::BackendError::from_source("failed to write applied plan row", e)
            })?;
        $tx.commit()
            .await
            .map_err($crate::backend::err::applied_plan)
    }};
}

macro_rules! applied_plan_forget {
    ($tx:ident, $pipeline_id:expr) => {{
        sqlx::query($crate::backend::sql::DELETE_APPLIED_PLAN)
            .bind($pipeline_id)
            .execute(&mut *$tx)
            .await
            .map_err(|e| {
                $crate::BackendError::from_source("failed to delete applied plan row", e)
            })?;
        $tx.commit()
            .await
            .map_err($crate::backend::err::applied_plan)
    }};
}

pub(super) use {
    applied_plan_forget, applied_plan_load, applied_plan_put, check_fence, fetch_all_rows,
    run_row_ops, transactional_apply,
};

pub(super) mod err {
    use crate::{AppliedPlanError, ApplyError, BackendError};

    pub(crate) fn applied_plan(e: sqlx::Error) -> AppliedPlanError {
        AppliedPlanError::Backend(BackendError::from_source(
            "failed to commit applied plan write",
            e,
        ))
    }

    pub(crate) fn fence(e: sqlx::Error) -> ApplyError {
        wrap("failed to read the owner fence", e)
    }

    pub(crate) fn begin(e: sqlx::Error) -> ApplyError {
        wrap("failed to begin catalog transaction", e)
    }

    pub(crate) fn select_revision(e: sqlx::Error) -> ApplyError {
        wrap("failed to read namespace revision", e)
    }

    pub(crate) fn select_reservation(e: sqlx::Error) -> ApplyError {
        wrap("failed to check pipeline reservation overlap", e)
    }

    pub(crate) fn row_op(e: sqlx::Error) -> ApplyError {
        wrap("failed to write catalog row", e)
    }

    pub(crate) fn commit(e: sqlx::Error) -> ApplyError {
        wrap("failed to commit catalog apply", e)
    }

    fn wrap(context: &'static str, e: sqlx::Error) -> ApplyError {
        ApplyError::Backend(BackendError::from_source(context, e))
    }
}
