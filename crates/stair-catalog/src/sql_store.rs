// SPDX-License-Identifier: Apache-2.0
//! [`SqlJobSpecStore`]: write-through cache, write lock, and watch bell over
//! a [`SqlBackend`](crate::backend::SqlBackend).

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{RwLock, watch};

use crate::applied::{self, AppliedPlanError, AppliedPlanStore};
use crate::backend::{self, SqlBackend};
use crate::db::tx::{Lost, LostReason};
use crate::db::{Db, FenceProbe, Hold, Mode, Pool, Transition, Tx};
use crate::load;
use crate::mapping::u32_to_i64;
use crate::table::sql::{ReadDependents, ReadOrgLabels, ReadTable};
use crate::table::{Dependent, TableCatalog, TableLookup, TableReadError, TableSelection};
use crate::{
    ApplyError, BackendError, CatalogStoreBackend, Committed, DesiredState, JobSpecMutation,
    JobSpecStore, LabelRow, Namespace, NamespaceDoc, OrgId, PipelineId, ProvisionConfig, Revision,
    StoreError, StoreOptions, TableId,
};

/// The first migration of the release that wipes earlier orgs (`0034_runtime_key_id`).
const FIRST_MIGRATION_OF_RELEASE: i64 = 34;

/// PD10: true when the catalog lacks [`FIRST_MIGRATION_OF_RELEASE`] and holds an org. Reads only.
macro_rules! holds_earlier_release {
    ($pool:expr, $tables:expr) => {
        async {
            let (migrations, documents, records): (bool, bool, bool) =
                sqlx::query_as($tables).fetch_one($pool).await?;
            if migrations
                && sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM _sqlx_migrations WHERE version = $1)",
                )
                .bind(FIRST_MIGRATION_OF_RELEASE)
                .fetch_one($pool)
                .await?
            {
                return Ok(false);
            }
            for (exists, sql) in [
                (documents, "SELECT EXISTS (SELECT 1 FROM org_document)"),
                (records, "SELECT EXISTS (SELECT 1 FROM org_record)"),
            ] {
                if exists && sqlx::query_scalar::<_, bool>(sql).fetch_one($pool).await? {
                    return Ok(true);
                }
            }
            Ok::<bool, sqlx::Error>(false)
        }
        .await
    };
}

/// Refuses an earlier release's catalog before `migrate` can change it (SA12).
async fn refuse_earlier_release(pool: Pool) -> Result<(), BackendError> {
    let held = match &pool {
        Pool::Pg(pool) => holds_earlier_release!(pool, crate::postgres::RELEASE_TABLES),
        Pool::Lite(pool) => holds_earlier_release!(pool, crate::sqlite::RELEASE_TABLES),
    }
    .map_err(|e| BackendError::from_source("failed to read the catalog's release", e))?;
    if held {
        return Err(BackendError::earlier_release());
    }
    Ok(())
}

/// SQL-backed [`JobSpecStore`]. `apply` is the sole writer; reads clone
/// `Arc`s from the cache.
pub struct SqlJobSpecStore {
    db: Box<dyn SqlBackend>,
    cache: RwLock<Arc<DesiredState>>,
    bell: watch::Sender<()>,
    options: StoreOptions,
    lost: Lost,
    /// The owner-fence epoch this store took at connect.
    epoch: i64,
    /// The catalog's random id, set by its first takeover (D14).
    instance: String,
    /// Table transitions run here.
    authority_db: Db,
}

impl SqlJobSpecStore {
    /// Connect, migrate, load every row into the cache.
    ///
    /// # Errors
    ///
    /// Unsupported URL, unreachable DB, a catalog of an earlier release that
    /// holds an org, migration failure, Postgres lock already held, or a row
    /// that does not decode.
    pub async fn connect(backend: CatalogStoreBackend) -> Result<Self, BackendError> {
        Self::connect_with(backend, StoreOptions::default()).await
    }

    /// [`Self::connect`] with explicit authority limits.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn connect_with(
        backend: CatalogStoreBackend,
        options: StoreOptions,
    ) -> Result<Self, BackendError> {
        let lost = Lost::new();
        let db = backend::open(backend, &options, lost.clone()).await?;
        refuse_earlier_release(db.pool()).await?;
        db.migrate().await?;
        let new_instance = uuid::Uuid::new_v4().simple().to_string();
        let fence = db.fence_takeover(&new_instance).await?;
        let desired_state = load::assemble(db.fetch_all_rows().await?)?;
        Ok(Self::from_parts(db, desired_state, options, fence, lost))
    }

    /// The limits this store was opened with.
    #[must_use]
    pub fn options(&self) -> &StoreOptions {
        &self.options
    }

    /// The owner-fence epoch this store took when it connected (CG4). A
    /// reconnect takes a higher one.
    #[must_use]
    pub fn fence_epoch(&self) -> i64 {
        self.epoch
    }

    /// The random id of this installation (D14). Every store of one catalog
    /// reads the same one.
    #[must_use]
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// Reads the fence: whether this store still leads.
    ///
    /// # Errors
    ///
    /// [`StoreError::Fenced`] when a newer leader raised the epoch, which also
    /// resolves [`Self::ownership_lost`]; [`StoreError::Unknown`] when the
    /// catalog gives no answer.
    pub async fn leads(&self) -> Result<(), StoreError> {
        self.run_fenced(ReadFence).await
    }

    /// Whether a [`Self::connect_with`] error means the catalog server could
    /// not be reached, so connecting again later may succeed: a refused,
    /// reset or timed-out connection, a lock session that gave no reply, or
    /// a server that is shutting down or starting. Configuration, migration,
    /// decode and secret errors are not: retrying cannot fix them.
    #[must_use]
    pub fn is_unreachable(error: &BackendError) -> bool {
        let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error);
        while let Some(current) = cause {
            if current.is::<std::io::Error>() {
                return true;
            }
            if let Some(sqlx_error) = current.downcast_ref::<sqlx::Error>() {
                match sqlx_error {
                    sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => return true,
                    sqlx::Error::Database(db) => {
                        // 08: connection exception; 57P01-57P03: admin or
                        // crash shutdown, cannot connect now.
                        let code = db.code().unwrap_or_default();
                        return code.starts_with("08")
                            || matches!(code.as_ref(), "57P01" | "57P02" | "57P03");
                    }
                    _ => {}
                }
            }
            cause = current.source();
        }
        false
    }

    /// Whether a [`Self::connect_with`] error means another session holds the
    /// catalog advisory lock: another controller, or a dead session the
    /// server has not dropped yet. A controller waits and tries again (RG-1).
    #[must_use]
    pub fn is_lock_held(error: &BackendError) -> bool {
        let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error);
        while let Some(current) = cause {
            if current.is::<crate::postgres::LockHeld>() {
                return true;
            }
            cause = current.source();
        }
        false
    }

    /// Resolves once ownership is lost: the Postgres lock session died or an
    /// authority transition returned `Fenced`. The caller stops (D19).
    pub async fn ownership_lost(&self) -> LostReason {
        self.lost.raised().await
    }

    /// Test seam for the fence rows (S4): an empty transaction. `hold` runs
    /// after the fence compare (`true` commits, `false` injects a SQL error).
    #[doc(hidden)]
    pub async fn probe(&self, hold: Hold) -> Result<(), StoreError> {
        self.authority_db.run(FenceProbe { hold }).await
    }

    /// Ticks after each committed write that changed a row, and after Restore (PD10).
    #[must_use]
    pub fn changed(&self) -> watch::Receiver<u64> {
        self.authority_db.changed()
    }

    /// The fenced handle table transitions run on.
    pub(crate) fn db(&self) -> &Db {
        &self.authority_db
    }

    /// Table reads: the fence signal, then the table's own answer.
    fn table_checked<T>(
        &self,
        result: Result<Result<T, TableReadError>, StoreError>,
    ) -> Result<T, TableReadError> {
        match self.fence_checked(result) {
            Ok(answer) => answer,
            Err(error) => Err(TableReadError::from(error)),
        }
    }

    /// One authority transition, with the fence signal raised on `Fenced`.
    pub(crate) async fn run_fenced<T: Transition>(
        &self,
        transition: T,
    ) -> Result<T::Out, StoreError> {
        self.fence_checked(self.authority_db.run(transition).await)
    }

    /// Every authority result passes through here, so a `Fenced` always
    /// raises the ownership signal.
    fn fence_checked<T>(&self, result: Result<T, StoreError>) -> Result<T, StoreError> {
        if matches!(result, Err(StoreError::Fenced)) {
            self.lost.raise(LostReason::Fenced);
        }
        result
    }

    /// [`Self::fence_checked`] for the applied-plan writes.
    fn plan_fence_checked(
        &self,
        result: Result<(), AppliedPlanError>,
    ) -> Result<(), AppliedPlanError> {
        if matches!(result, Err(AppliedPlanError::Fenced)) {
            self.lost.raise(LostReason::Fenced);
        }
        result
    }

    fn from_parts(
        db: Box<dyn SqlBackend>,
        desired_state: DesiredState,
        options: StoreOptions,
        (epoch, instance): (i64, String),
        lost: Lost,
    ) -> Self {
        let authority_db = Db::new(db.pool(), epoch, lost.clone());
        let (bell, _rx) = watch::channel(());
        Self {
            db,
            cache: RwLock::new(Arc::new(desired_state)),
            bell,
            options,
            lost,
            epoch,
            instance,
            authority_db,
        }
    }

    /// Test seam: inject a crate-private backend. Skips migrate/load so a fake
    /// can drive L8 without SQL.
    #[cfg(test)]
    fn with_backend(db: Box<dyn SqlBackend>) -> Self {
        Self::from_parts(
            db,
            DesiredState::default(),
            StoreOptions::default(),
            (0, String::new()),
            Lost::new(),
        )
    }

    /// Rebuild the cache from SQL under the caller's write guard (L8). A failed
    /// load leaves `cache` untouched; the original apply error is still returned.
    async fn resync_from_sql(&self, cache: &mut Arc<DesiredState>) {
        match self.db.fetch_all_rows().await.and_then(load::assemble) {
            Ok(desired_state) => *cache = Arc::new(desired_state),
            Err(error) => tracing::error!(
                error = &error as &dyn std::error::Error,
                "failed to resync catalog cache from sql after a backend apply error",
            ),
        }
    }
}

/// [`SqlJobSpecStore::leads`]: the fence compare of the seam, and nothing else.
struct ReadFence;

#[async_trait]
impl Transition for ReadFence {
    type Out = ();
    const MODE: Mode = Mode::Read;

    async fn run(self, _tx: &mut Tx<'_>) -> Result<(), StoreError> {
        Ok(())
    }
}

#[async_trait]
impl JobSpecStore for SqlJobSpecStore {
    async fn snapshot(&self) -> Arc<DesiredState> {
        Arc::clone(&*self.cache.read().await)
    }

    async fn namespace(&self, ns: Namespace) -> Option<Arc<NamespaceDoc>> {
        self.cache.read().await.namespace(&ns).cloned()
    }

    async fn apply(
        &self,
        ns: Namespace,
        expected: Option<Revision>,
        mutation: JobSpecMutation,
    ) -> Result<Committed, ApplyError> {
        // Write lock held across `.await` on purpose (P1.2 §6 / L2): commit →
        // cache → bell, guard released last. A commit-ambiguous Backend error
        // resyncs the cache from SQL under this same guard (L8) and does not
        // ring the bell.
        let mut cache = self.cache.write().await;

        match self
            .db
            .transactional_apply(self.epoch, &ns, expected, mutation, &cache)
            .await
        {
            Ok(applied) => {
                let revision = applied.doc.revision;
                if applied.wrote {
                    *cache = Arc::new(cache.with_commit(ns, applied.doc, applied.reservation));
                    let _ = self.bell.send(());
                }
                Ok(Committed {
                    revision,
                    reserved: applied.reserved,
                })
            }
            Err(err) => {
                match err {
                    ApplyError::Backend(_) => self.resync_from_sql(&mut cache).await,
                    ApplyError::Fenced => self.lost.raise(LostReason::Fenced),
                    _ => {}
                }
                Err(err)
            }
        }
    }

    fn watch(&self) -> watch::Receiver<()> {
        self.bell.subscribe()
    }
}

#[async_trait]
impl AppliedPlanStore for SqlJobSpecStore {
    async fn load(&self) -> Result<BTreeMap<PipelineId, ProvisionConfig>, AppliedPlanError> {
        applied::decode(self.db.applied_plan_load().await?)
    }

    async fn put(
        &self,
        pipeline_id: PipelineId,
        config: &ProvisionConfig,
    ) -> Result<(), AppliedPlanError> {
        // Encoded before any SQL, so a credential that cannot be written
        // writes nothing (G4).
        let config = applied::encode(config)?;
        let written = self
            .db
            .applied_plan_put(self.epoch, u32_to_i64(pipeline_id.get()), &config)
            .await;
        self.plan_fence_checked(written)
    }

    async fn forget(&self, pipeline_id: PipelineId) -> Result<(), AppliedPlanError> {
        let forgotten = self
            .db
            .applied_plan_forget(self.epoch, u32_to_i64(pipeline_id.get()))
            .await;
        self.plan_fence_checked(forgotten)
    }
}

#[async_trait]
impl TableCatalog for SqlJobSpecStore {
    async fn table(
        &self,
        org: &OrgId,
        lr: TableId,
        at: TableSelection,
    ) -> Result<TableLookup, TableReadError> {
        self.table_checked(
            self.authority_db
                .run(ReadTable {
                    org: org.clone(),
                    lr: lr.0.to_string(),
                    at,
                })
                .await,
        )
    }

    async fn dependents(&self, org: &OrgId, lr: TableId) -> Result<Vec<Dependent>, TableReadError> {
        self.table_checked(
            self.authority_db
                .run(ReadDependents {
                    org: org.as_str().to_owned(),
                    lr: lr.0.to_string(),
                })
                .await,
        )
    }

    async fn org_labels(&self, org: &OrgId) -> Result<Vec<LabelRow>, TableReadError> {
        self.table_checked(
            self.authority_db
                .run(ReadOrgLabels {
                    org: org.as_str().to_owned(),
                })
                .await,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;

    use super::*;
    use crate::fixtures::{self, NS_KEY};
    use crate::mapping::{CatalogRows, NamespaceRow, PipelineRow, TaskSpecRow};
    use crate::plan::Applied;
    use crate::{
        ApplyError, BackendError, JobSpecMutation, JobSpecStore, Namespace, OrgId, PipelineId,
        Revision,
    };

    fn org_ns() -> Namespace {
        Namespace::Org(OrgId::new("acme"))
    }

    fn empty_rows() -> CatalogRows {
        CatalogRows {
            namespaces: Vec::new(),
            pipelines: Vec::new(),
            task_specs: Vec::new(),
            partition_bindings: Vec::new(),
            reservations: Vec::new(),
        }
    }

    fn committed_rows() -> CatalogRows {
        let pipeline = fixtures::pipeline(1);
        let spec = fixtures::spec(110, 1);
        CatalogRows {
            namespaces: vec![NamespaceRow {
                ns: NS_KEY.to_owned(),
                revision: 1,
            }],
            pipelines: vec![PipelineRow::from_pipeline(&pipeline, NS_KEY).unwrap()],
            task_specs: vec![TaskSpecRow::try_from(&spec).unwrap()],
            partition_bindings: Vec::new(),
            reservations: Vec::new(),
        }
    }

    /// A pool that is never connected: the fakes never run an authority transition.
    fn lazy_pool() -> crate::db::Pool {
        crate::db::Pool::Lite(
            sqlx::SqlitePool::connect_lazy("sqlite::memory:").expect("lazy test pool"),
        )
    }

    struct PersistThenBackend {
        rows: Mutex<CatalogRows>,
    }

    #[async_trait]
    impl SqlBackend for PersistThenBackend {
        fn pool(&self) -> crate::db::Pool {
            lazy_pool()
        }

        async fn migrate(&self) -> Result<(), BackendError> {
            Ok(())
        }

        async fn fetch_all_rows(&self) -> Result<CatalogRows, BackendError> {
            Ok(self.rows.lock().expect("unpoisoned").clone())
        }

        async fn transactional_apply(
            &self,
            _epoch: i64,
            _ns: &Namespace,
            _expected: Option<Revision>,
            _mutation: JobSpecMutation,
            _state: &DesiredState,
        ) -> Result<Applied, ApplyError> {
            *self.rows.lock().expect("unpoisoned") = committed_rows();
            Err(ApplyError::Backend(BackendError::new("commit ack lost")))
        }
    }

    struct TypedReject {
        fetches: Arc<AtomicU32>,
    }

    #[async_trait]
    impl SqlBackend for TypedReject {
        fn pool(&self) -> crate::db::Pool {
            lazy_pool()
        }

        async fn migrate(&self) -> Result<(), BackendError> {
            Ok(())
        }

        async fn fetch_all_rows(&self) -> Result<CatalogRows, BackendError> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            Ok(empty_rows())
        }

        async fn transactional_apply(
            &self,
            _epoch: i64,
            _ns: &Namespace,
            _expected: Option<Revision>,
            _mutation: JobSpecMutation,
            _state: &DesiredState,
        ) -> Result<Applied, ApplyError> {
            Err(ApplyError::NotFound {
                pipeline_id: PipelineId::new(99),
            })
        }
    }

    #[tokio::test]
    async fn commit_ambiguity_resyncs_from_sql() {
        let store = SqlJobSpecStore::with_backend(Box::new(PersistThenBackend {
            rows: Mutex::new(empty_rows()),
        }));
        let mut rx = store.watch();
        let pipeline = fixtures::pipeline(1);

        let err = JobSpecStore::apply(
            &store,
            org_ns(),
            None,
            JobSpecMutation::CreatePipeline {
                pipeline: pipeline.clone(),
                specs: vec![fixtures::spec(110, 1)],
            },
        )
        .await
        .expect_err("the fake loses the commit ack");
        assert!(
            matches!(err, ApplyError::Backend(_)),
            "the original backend error is returned, not a resync error"
        );

        let doc = store
            .namespace(org_ns())
            .await
            .expect("L8 rebuilds the cache from the rows the fake persisted");
        assert_eq!(doc.revision, Revision::new(1));
        assert_eq!(doc.pipelines.get(&pipeline.pipeline_id), Some(&pipeline));
        assert_eq!(doc.specs.len(), 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.changed())
                .await
                .is_err(),
            "a backend error must not ring the bell"
        );
    }

    #[tokio::test]
    async fn a_typed_rejection_does_not_touch_the_backend() {
        let fetches = Arc::new(AtomicU32::new(0));
        let store = SqlJobSpecStore::with_backend(Box::new(TypedReject {
            fetches: Arc::clone(&fetches),
        }));
        let before = store.snapshot().await;
        let mut rx = store.watch();

        let err = JobSpecStore::apply(
            &store,
            org_ns(),
            None,
            JobSpecMutation::DeletePipeline {
                pipeline_id: PipelineId::new(99),
            },
        )
        .await
        .expect_err("typed rejections never reach SQL");
        assert!(matches!(
            err,
            ApplyError::NotFound { pipeline_id } if pipeline_id == PipelineId::new(99)
        ));

        let after = store.snapshot().await;
        assert!(
            Arc::ptr_eq(&before, &after),
            "a typed rejection must not rebuild the cache"
        );
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            0,
            "typed errors must not call fetch_all_rows (L4 / L8)"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.changed())
                .await
                .is_err(),
            "a typed rejection must not ring the bell"
        );
    }
}
