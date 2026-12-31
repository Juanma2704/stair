// SPDX-License-Identifier: Apache-2.0
//! The org a single-org installation is bound to (P13.7 A4-D3): one row, read and written through
//! the fenced authority transaction.

use async_trait::async_trait;
use chrono::SecondsFormat;

use crate::db::tx::StoreError;
use crate::db::{Arg, Mode, Transition, Tx};
use crate::org_document::answered;
use crate::sql_store::SqlJobSpecStore;
use crate::{OrgDocumentError, OrgId, PipelineKind};

const SELECT_BOUND: &str = "SELECT org FROM instance_org";
const INSERT_BOUND: &str = "INSERT INTO instance_org (org, bound_at) VALUES ($1, $2)";
const DELETE_BOUND: &str = "DELETE FROM instance_org WHERE org = $1";
/// A live org has a stored document and is not dropped (A4-D1). Dropped is the controller's rule
/// (Q-RW52): a `Provision` pipeline of the org holds no spec. `'org:' || org` is the key
/// `Namespace::as_key` writes.
const LIST_LIVE: &str = "SELECT d.org FROM org_document d WHERE NOT EXISTS (\
     SELECT 1 FROM pipeline p WHERE p.ns = 'org:' || d.org AND p.kind = $1 \
     AND NOT EXISTS (SELECT 1 FROM task_spec s WHERE s.pipeline_id = p.pipeline_id)\
     ) ORDER BY d.org";
/// Serializes two binds on Postgres: both would read no row and both insert.
const BIND_LOCK: &str = "instance_org";

/// What [`InstanceBinding::bind`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindOutcome {
    /// There was no binding; the installation is now bound to the org asked for.
    Bound,
    /// The installation was already bound to that org.
    Same,
    /// The installation is bound to this other org, which keeps the binding.
    Other(OrgId),
}

/// The installation's binding to one org. Only a single-org installation writes it.
#[async_trait]
pub trait InstanceBinding: Send + Sync + 'static {
    /// Binds the installation to `org` unless it is bound already.
    async fn bind(&self, org: &OrgId) -> Result<BindOutcome, OrgDocumentError>;

    /// The bound org; `None` when the installation is free.
    async fn bound(&self) -> Result<Option<OrgId>, OrgDocumentError>;

    /// Frees the installation if it is bound to `org`. `false` leaves the binding as it was.
    async fn clear_if(&self, org: &OrgId) -> Result<bool, OrgDocumentError>;

    /// Every org with a stored document that is not dropped, in org order.
    async fn live_orgs(&self) -> Result<Vec<OrgId>, OrgDocumentError>;
}

struct Bind(OrgId);

struct ReadBound;

struct ClearIf(OrgId);

struct ListLive;

#[async_trait]
impl Transition for Bind {
    type Out = BindOutcome;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.lock_key(BIND_LOCK).await?;
        if let Some((held,)) = tx.one::<(String,)>(SELECT_BOUND, &[]).await? {
            return Ok(if held == self.0.as_str() {
                BindOutcome::Same
            } else {
                BindOutcome::Other(OrgId::new(held))
            });
        }
        let bound_at = tx.now().to_rfc3339_opts(SecondsFormat::Micros, true);
        let args = [Arg::Text(self.0.as_str()), Arg::Text(&bound_at)];
        tx.exec(INSERT_BOUND, &args).await?;
        Ok(BindOutcome::Bound)
    }
}

#[async_trait]
impl Transition for ReadBound {
    type Out = Option<OrgId>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = tx.one::<(String,)>(SELECT_BOUND, &[]).await?;
        Ok(row.map(|(org,)| OrgId::new(org)))
    }
}

#[async_trait]
impl Transition for ClearIf {
    type Out = bool;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let cleared = tx.exec(DELETE_BOUND, &[Arg::Text(self.0.as_str())]).await?;
        Ok(cleared == 1)
    }
}

#[async_trait]
impl Transition for ListLive {
    type Out = Vec<OrgId>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let provision = [Arg::Text(PipelineKind::Provision.as_str())];
        let rows = tx.all::<(String,)>(LIST_LIVE, &provision).await?;
        Ok(rows.into_iter().map(|(org,)| OrgId::new(org)).collect())
    }
}

#[async_trait]
impl InstanceBinding for SqlJobSpecStore {
    async fn bind(&self, org: &OrgId) -> Result<BindOutcome, OrgDocumentError> {
        answered(self.run_fenced(Bind(org.clone())).await)
    }

    async fn bound(&self) -> Result<Option<OrgId>, OrgDocumentError> {
        answered(self.run_fenced(ReadBound).await)
    }

    async fn clear_if(&self, org: &OrgId) -> Result<bool, OrgDocumentError> {
        answered(self.run_fenced(ClearIf(org.clone())).await)
    }

    async fn live_orgs(&self) -> Result<Vec<OrgId>, OrgDocumentError> {
        answered(self.run_fenced(ListLive).await)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::task::JoinSet;

    use super::*;
    use crate::fixtures;
    use crate::{
        CatalogStoreBackend, CatalogUrl, JobSpecMutation, JobSpecStore, Namespace, OrgDocuments,
    };

    const CONCURRENT_BINDS: usize = 20;

    fn org(name: &str) -> OrgId {
        OrgId::new(name)
    }

    async fn binds_one_org(store: &Arc<SqlJobSpecStore>) {
        let (acme, beta) = (org("acme"), org("beta"));
        assert_eq!(store.bound().await.unwrap(), None);
        assert_eq!(store.bind(&acme).await.unwrap(), BindOutcome::Bound);
        assert_eq!(store.bind(&acme).await.unwrap(), BindOutcome::Same);
        let refused = store.bind(&beta).await.unwrap();
        assert_eq!(refused, BindOutcome::Other(acme.clone()));
        assert!(!store.clear_if(&beta).await.unwrap());
        assert_eq!(store.bound().await.unwrap(), Some(acme.clone()));
        assert!(store.clear_if(&acme).await.unwrap());
        assert_eq!(store.bind(&beta).await.unwrap(), BindOutcome::Bound);
        assert!(store.clear_if(&beta).await.unwrap());
    }

    async fn binds_once_under_contention(store: &Arc<SqlJobSpecStore>) {
        let mut binds = JoinSet::new();
        for n in 0..CONCURRENT_BINDS {
            let store = Arc::clone(store);
            binds.spawn(async move {
                let asked = org(&format!("org{n}"));
                let outcome = store.bind(&asked).await.expect("bind");
                (asked, outcome)
            });
        }
        let outcomes = binds.join_all().await;

        let winner = store.bound().await.unwrap().expect("one bind won");
        for (asked, outcome) in outcomes {
            let expected = if asked == winner {
                BindOutcome::Bound
            } else {
                BindOutcome::Other(winner.clone())
            };
            assert_eq!(outcome, expected, "{asked}");
        }
        assert!(store.clear_if(&winner).await.unwrap());
    }

    /// Org names and pipeline ids are unique per run, so a kept Postgres can be reused.
    async fn lists_live_orgs(store: &SqlJobSpecStore) {
        let run = uuid::Uuid::new_v4();
        let base = u32::try_from(run.as_u128() % 10_000_000).unwrap();
        let [dropped, half, other_kind, no_document] = ["dropped", "half", "sink", "nodoc"]
            .map(|name| org(&format!("{name}-{}", run.simple())));
        for named in [&dropped, &half, &other_kind] {
            assert!(
                store
                    .put_org_document(named, None, "{}", "test")
                    .await
                    .unwrap()
            );
        }
        for (offset, named, kind) in [
            (0, &dropped, PipelineKind::Provision),
            (1, &other_kind, PipelineKind::Sink),
            (2, &no_document, PipelineKind::Provision),
        ] {
            let mut pipeline = fixtures::pipeline(base + offset);
            pipeline.org_id = named.clone();
            pipeline.kind = kind;
            // A pipeline's spec ids are its own block of 100.
            let specs = vec![fixtures::spec((base + offset) * 100, base + offset)];
            let create = JobSpecMutation::CreatePipeline { pipeline, specs };
            store
                .apply(Namespace::Org(named.clone()), None, create)
                .await
                .unwrap();
        }
        let live = async || {
            let mut live = store.live_orgs().await.unwrap();
            live.retain(|named| named.as_str().ends_with(&run.simple().to_string()));
            live
        };
        assert_eq!(
            live().await,
            [dropped.clone(), half.clone(), other_kind.clone()]
        );

        // `DropOrg` keeps each pipeline and leaves it with no spec.
        for (offset, named) in [(0, &dropped), (1, &other_kind)] {
            let empty = JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: fixtures::pipeline(base + offset).pipeline_id,
                specs: Vec::new(),
            };
            store
                .apply(Namespace::Org(named.clone()), None, empty)
                .await
                .unwrap();
        }
        assert_eq!(live().await, [half.clone(), other_kind.clone()]);

        for named in [&dropped, &half, &other_kind] {
            store.delete_org_document(named).await.unwrap();
        }
        assert_eq!(live().await, []);
    }

    async fn connect(backend: CatalogStoreBackend) -> Arc<SqlJobSpecStore> {
        Arc::new(SqlJobSpecStore::connect(backend).await.expect("connect"))
    }

    #[tokio::test]
    async fn instance_binding_holds_one_org() {
        binds_one_org(&connect(CatalogStoreBackend::Mem).await).await;
    }

    #[tokio::test]
    async fn instance_concurrent_binds_give_one_bound() {
        binds_once_under_contention(&connect(CatalogStoreBackend::Mem).await).await;
    }

    #[tokio::test]
    async fn instance_live_orgs_leave_out_dropped_orgs() {
        lists_live_orgs(&*connect(CatalogStoreBackend::Mem).await).await;
    }

    #[tokio::test]
    #[ignore = "requires a real Postgres: STAIR_CATALOG_TEST_POSTGRES_URL"]
    async fn instance_binding_on_postgres() {
        const VAR: &str = "STAIR_CATALOG_TEST_POSTGRES_URL";
        let url = std::env::var(VAR).unwrap_or_else(|_| panic!("blocked: {VAR} is not set"));
        let url = CatalogUrl::parse(&url).expect("postgres url");
        let store = connect(CatalogStoreBackend::Sql { url }).await;
        if let Some(left) = store.bound().await.unwrap() {
            store.clear_if(&left).await.unwrap();
        }

        binds_one_org(&store).await;
        binds_once_under_contention(&store).await;
        lists_live_orgs(&store).await;
    }
}
