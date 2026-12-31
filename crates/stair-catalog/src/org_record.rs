// SPDX-License-Identifier: Apache-2.0
//! The org record (P17.2 AM-5, PD17): creator, name and WorkOS organization of an
//! org, with the `dropped` flag both create limits count against. Written through the
//! fenced authority transaction, as `org_document` is.

use async_trait::async_trait;

use stair_bridge::LakeTableRef;
use uuid::Uuid;

use crate::db::tx::StoreError;
use crate::db::{Arg, Mode, Transition, Tx};
use crate::deploy::{DeployRecord, insert_unfinished};
use crate::sql_store::SqlJobSpecStore;
use crate::{OrgDocumentError, OrgId};

const COUNT_CREATOR: &str =
    "SELECT COUNT(*) FROM org_record WHERE creator = $1 AND dropped = FALSE";
const COUNT_LIVE: &str = "SELECT COUNT(*) FROM org_record WHERE dropped = FALSE";
const TAKEN: &str = "SELECT (SELECT COUNT(*) FROM org_record WHERE org = $1) \
     + (SELECT COUNT(*) FROM org_document WHERE org = $1)";
const INSERT: &str = "INSERT INTO org_record (org, creator, name, organization) \
     VALUES ($1, $2, $3, $4)";
const SWEEP: &str = "UPDATE org_record SET dropped = TRUE WHERE dropped = FALSE \
     AND NOT EXISTS (SELECT 1 FROM org_document WHERE org_document.org = org_record.org) \
     AND NOT EXISTS (SELECT 1 FROM deploy WHERE deploy.org = org_record.org \
     AND deploy.finished_at IS NULL)";
pub(crate) const MARK_DROPPED: &str = "UPDATE org_record SET dropped = TRUE WHERE org = $1";
const BY_ORGANIZATION: &str = "SELECT org, creator, name, organization, app, production, runtime, runtime_key_id \
     FROM org_record WHERE organization = $1 AND dropped = FALSE ORDER BY org LIMIT $2";
const BY_CREATOR: &str = "SELECT org, creator, name, organization, app, production, runtime, runtime_key_id \
     FROM org_record WHERE creator = $1 AND dropped = FALSE ORDER BY org LIMIT $2";
const COUNT_ORGANIZATION: &str =
    "SELECT COUNT(*) FROM org_record WHERE organization = $1 AND dropped = FALSE";
const ALL: &str = "SELECT org, creator, name, organization, app, production, runtime, runtime_key_id \
     FROM org_record ORDER BY org";
// `production` is a BOOLEAN on both backends and `Arg` binds no bool, so the flag picks the text.
// An org with no record gets one (P12.46 PD5): no creator, so it counts toward the installation
// limit only, and the org id as its name.
const SET_APP_PRODUCTION: &str = "INSERT INTO org_record \
     (org, creator, name, app, production, runtime, runtime_key_id) \
     VALUES ($1, '', $2, $3, TRUE, $4, $5) ON CONFLICT (org) DO UPDATE SET app = excluded.app, \
     production = excluded.production, runtime = excluded.runtime, \
     runtime_key_id = excluded.runtime_key_id";
const SET_APP_DEVELOPMENT: &str = "INSERT INTO org_record \
     (org, creator, name, app, production, runtime, runtime_key_id) \
     VALUES ($1, '', $2, $3, FALSE, $4, $5) ON CONFLICT (org) DO UPDATE SET app = excluded.app, \
     production = excluded.production, runtime = excluded.runtime, \
     runtime_key_id = excluded.runtime_key_id";
const APP: &str = "SELECT app, production, runtime, runtime_key_id FROM org_record WHERE org = $1";
const RETIRE_VIEW: &str = "INSERT INTO retired_view \
     (org, name, authored, namespace, iceberg_table) VALUES ($1, $2, $3, $4, $5) \
     ON CONFLICT (org, name) DO UPDATE SET authored = excluded.authored, \
     namespace = excluded.namespace, iceberg_table = excluded.iceberg_table";
const RETIRED_VIEWS: &str = "SELECT name, authored, namespace, iceberg_table \
     FROM retired_view WHERE org = $1 ORDER BY name";
const FORGET_VIEW: &str = "DELETE FROM retired_view WHERE org = $1 AND name = $2";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrgRecord {
    pub org: OrgId,
    pub creator: String,
    pub name: String,
    pub organization: Option<String>,
    /// Set by `set_app`; `None` until then (P19.3 AM-6).
    pub app: Option<AppRecord>,
}

/// The app an org serves (P19.3 AM-6, PD15).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppRecord {
    pub app: String,
    pub production: bool,
    pub runtime: Option<RuntimeKey>,
}

/// The app's runtime key (P12.46 SA8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeKey {
    /// A `service:<name>` principal.
    pub principal: String,
    /// The key's id. `None` only when the build that set it has no API keys.
    pub key_id: Option<Uuid>,
}

/// A materialized view that left its org document (P12.46 SA7): its Iceberg table stays, and
/// its name is held until an admin purges it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetiredView {
    /// The folded view name.
    pub name: String,
    /// The name as the document wrote it.
    pub authored: String,
    /// The view's Iceberg table.
    pub table: LakeTableRef,
}

type AppRow = (Option<String>, bool, Option<String>, Option<String>);

type RetiredRow = (String, String, String, String);

type Row = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    bool,
    Option<String>,
    Option<String>,
);

fn app_record((app, production, runtime, key_id): AppRow) -> Option<AppRecord> {
    app.map(|app| AppRecord {
        app,
        production,
        // The column is written only by `set_app`, from a parsed id.
        runtime: runtime.map(|principal| RuntimeKey {
            principal,
            key_id: key_id.and_then(|id| Uuid::parse_str(&id).ok()),
        }),
    })
}

fn record((org, creator, name, organization, app, production, runtime, key_id): Row) -> OrgRecord {
    OrgRecord {
        org: OrgId::new(org),
        creator,
        name,
        organization,
        app: app_record((app, production, runtime, key_id)),
    }
}

/// `None` is unlimited (a superadmin, or no ceiling).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub per_creator: Option<u32>,
    pub ceiling: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reserved {
    Inserted,
    Cap,
    Ceiling,
    Taken,
}

#[async_trait]
pub trait OrgRecords: Send + Sync + 'static {
    /// One fenced write: `Taken` when `record.org` has a record or a stored document;
    /// `Cap` when `limits.per_creator` is `Some(n)` and the creator holds `n` live
    /// records; `Ceiling` when `limits.ceiling` is `Some(n)` and `n` records are live;
    /// else inserts. Live means undropped. An insert also writes `creation`, the deploy
    /// record of the new org, in the same transaction.
    async fn reserve(
        &self,
        record: &OrgRecord,
        limits: &Limits,
        creation: Option<&DeployRecord>,
    ) -> Result<Reserved, OrgDocumentError>;

    /// Marks dropped every undropped record with no stored org document and no unfinished
    /// deploy; returns how many.
    async fn sweep_unprovisioned(&self) -> Result<u64, OrgDocumentError>;

    /// Sets dropped. Absent is success.
    async fn mark_dropped(&self, org: &OrgId) -> Result<(), OrgDocumentError>;

    /// Up to `limit` live records of one organization, in org order, and the count of all of them.
    async fn by_organization(
        &self,
        organization: &str,
        limit: u32,
    ) -> Result<(Vec<OrgRecord>, u64), OrgDocumentError>;

    /// Up to `limit` live records of one creator, in org order, and the count of all of them.
    async fn by_creator(
        &self,
        creator: &str,
        limit: u32,
    ) -> Result<(Vec<OrgRecord>, u64), OrgDocumentError>;

    /// Every record, dropped included, in org order.
    async fn all(&self) -> Result<Vec<OrgRecord>, OrgDocumentError>;

    /// Writes `app`, `production` and `runtime` of the org's record and nothing else. An org
    /// with no record gets one, with no creator and its id as its name (P12.46 PD5).
    async fn set_app(&self, org: &OrgId, app: &AppRecord) -> Result<(), OrgDocumentError>;

    /// The org's app fields; `None` for an org with no record or no app.
    async fn app(&self, org: &OrgId) -> Result<Option<AppRecord>, OrgDocumentError>;

    /// Records each of `views` as retired, an upsert by `(org, name)`.
    async fn retire_views(
        &self,
        org: &OrgId,
        views: &[RetiredView],
    ) -> Result<(), OrgDocumentError>;

    /// The org's retired views, sorted by name.
    async fn retired_views(&self, org: &OrgId) -> Result<Vec<RetiredView>, OrgDocumentError>;

    /// Deletes the record of one retired view by folded name. Absent is success.
    async fn forget_view(&self, org: &OrgId, name: &str) -> Result<(), OrgDocumentError>;
}

struct Reserve {
    record: OrgRecord,
    limits: Limits,
    creation: Option<DeployRecord>,
}

struct Sweep;

struct MarkDropped {
    org: String,
}

struct ByOrganization {
    organization: String,
    limit: u32,
}

struct ByCreator {
    creator: String,
    limit: u32,
}

struct All;

struct SetApp {
    org: String,
    app: AppRecord,
}

struct ReadApp {
    org: String,
}

struct RetireViews {
    org: String,
    views: Vec<RetiredView>,
}

struct RetiredViews {
    org: String,
}

struct ForgetView {
    org: String,
    name: String,
}

async fn count(tx: &mut Tx<'_>, sql: &'static str, args: &[Arg<'_>]) -> Result<u64, StoreError> {
    let row = tx.one::<(i64,)>(sql, args).await?;
    Ok(row.map_or(0, |(n,)| u64::try_from(n).unwrap_or(0)))
}

#[async_trait]
impl Transition for Reserve {
    type Out = Reserved;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let record = &self.record;
        let org = Arg::Text(record.org.as_str());
        if count(tx, TAKEN, &[org]).await? > 0 {
            return Ok(Reserved::Taken);
        }
        if let Some(cap) = self.limits.per_creator
            && count(tx, COUNT_CREATOR, &[Arg::Text(&record.creator)]).await? >= u64::from(cap)
        {
            return Ok(Reserved::Cap);
        }
        if let Some(ceiling) = self.limits.ceiling
            && count(tx, COUNT_LIVE, &[]).await? >= u64::from(ceiling)
        {
            return Ok(Reserved::Ceiling);
        }
        let args = [
            org,
            Arg::Text(&record.creator),
            Arg::Text(&record.name),
            Arg::from(record.organization.as_deref()),
        ];
        tx.exec(INSERT, &args).await?;
        if let Some(creation) = &self.creation {
            insert_unfinished(tx, creation).await?;
        }
        Ok(Reserved::Inserted)
    }
}

#[async_trait]
impl Transition for Sweep {
    type Out = u64;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.exec(SWEEP, &[]).await
    }
}

#[async_trait]
impl Transition for MarkDropped {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.exec(MARK_DROPPED, &[Arg::Text(&self.org)]).await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for ByOrganization {
    type Out = (Vec<OrgRecord>, u64);
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let organization = Arg::Text(&self.organization);
        let rows = tx
            .all::<Row>(
                BY_ORGANIZATION,
                &[organization, Arg::Int(i64::from(self.limit))],
            )
            .await?;
        let total = count(tx, COUNT_ORGANIZATION, &[organization]).await?;
        Ok((rows.into_iter().map(record).collect(), total))
    }
}

#[async_trait]
impl Transition for ByCreator {
    type Out = (Vec<OrgRecord>, u64);
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let creator = Arg::Text(&self.creator);
        let rows = tx
            .all::<Row>(BY_CREATOR, &[creator, Arg::Int(i64::from(self.limit))])
            .await?;
        let total = count(tx, COUNT_CREATOR, &[creator]).await?;
        Ok((rows.into_iter().map(record).collect(), total))
    }
}

#[async_trait]
impl Transition for All {
    type Out = Vec<OrgRecord>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        Ok(tx
            .all::<Row>(ALL, &[])
            .await?
            .into_iter()
            .map(record)
            .collect())
    }
}

#[async_trait]
impl Transition for SetApp {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let sql = if self.app.production {
            SET_APP_PRODUCTION
        } else {
            SET_APP_DEVELOPMENT
        };
        let runtime = self.app.runtime.as_ref();
        let key_id = runtime.and_then(|key| key.key_id).map(|id| id.to_string());
        let args = [
            Arg::Text(&self.org),
            Arg::Text(&self.org),
            Arg::Text(&self.app.app),
            Arg::from(runtime.map(|key| key.principal.as_str())),
            Arg::from(key_id.as_deref()),
        ];
        tx.exec(sql, &args).await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for ReadApp {
    type Out = Option<AppRecord>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = tx.one::<AppRow>(APP, &[Arg::Text(&self.org)]).await?;
        Ok(row.and_then(app_record))
    }
}

#[async_trait]
impl Transition for RetireViews {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        for view in &self.views {
            let args = [
                Arg::Text(&self.org),
                Arg::Text(&view.name),
                Arg::Text(&view.authored),
                Arg::Text(&view.table.namespace),
                Arg::Text(&view.table.table),
            ];
            tx.exec(RETIRE_VIEW, &args).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Transition for RetiredViews {
    type Out = Vec<RetiredView>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        Ok(tx
            .all::<RetiredRow>(RETIRED_VIEWS, &[Arg::Text(&self.org)])
            .await?
            .into_iter()
            .map(|(name, authored, namespace, table)| RetiredView {
                name,
                authored,
                table: LakeTableRef { namespace, table },
            })
            .collect())
    }
}

#[async_trait]
impl Transition for ForgetView {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.exec(FORGET_VIEW, &[Arg::Text(&self.org), Arg::Text(&self.name)])
            .await?;
        Ok(())
    }
}

#[async_trait]
impl OrgRecords for SqlJobSpecStore {
    async fn reserve(
        &self,
        record: &OrgRecord,
        limits: &Limits,
        creation: Option<&DeployRecord>,
    ) -> Result<Reserved, OrgDocumentError> {
        let reserve = Reserve {
            record: record.clone(),
            limits: *limits,
            creation: creation.cloned(),
        };
        crate::org_document::answered(self.run_fenced(reserve).await)
    }

    async fn sweep_unprovisioned(&self) -> Result<u64, OrgDocumentError> {
        crate::org_document::answered(self.run_fenced(Sweep).await)
    }

    async fn mark_dropped(&self, org: &OrgId) -> Result<(), OrgDocumentError> {
        let org = org.as_str().to_owned();
        crate::org_document::answered(self.run_fenced(MarkDropped { org }).await)
    }

    async fn by_organization(
        &self,
        organization: &str,
        limit: u32,
    ) -> Result<(Vec<OrgRecord>, u64), OrgDocumentError> {
        let read = ByOrganization {
            organization: organization.to_owned(),
            limit,
        };
        crate::org_document::answered(self.run_fenced(read).await)
    }

    async fn by_creator(
        &self,
        creator: &str,
        limit: u32,
    ) -> Result<(Vec<OrgRecord>, u64), OrgDocumentError> {
        let read = ByCreator {
            creator: creator.to_owned(),
            limit,
        };
        crate::org_document::answered(self.run_fenced(read).await)
    }

    async fn all(&self) -> Result<Vec<OrgRecord>, OrgDocumentError> {
        crate::org_document::answered(self.run_fenced(All).await)
    }

    async fn set_app(&self, org: &OrgId, app: &AppRecord) -> Result<(), OrgDocumentError> {
        let write = SetApp {
            org: org.as_str().to_owned(),
            app: app.clone(),
        };
        crate::org_document::answered(self.run_fenced(write).await)
    }

    async fn app(&self, org: &OrgId) -> Result<Option<AppRecord>, OrgDocumentError> {
        let read = ReadApp {
            org: org.as_str().to_owned(),
        };
        crate::org_document::answered(self.run_fenced(read).await)
    }

    async fn retire_views(
        &self,
        org: &OrgId,
        views: &[RetiredView],
    ) -> Result<(), OrgDocumentError> {
        let write = RetireViews {
            org: org.as_str().to_owned(),
            views: views.to_vec(),
        };
        crate::org_document::answered(self.run_fenced(write).await)
    }

    async fn retired_views(&self, org: &OrgId) -> Result<Vec<RetiredView>, OrgDocumentError> {
        let read = RetiredViews {
            org: org.as_str().to_owned(),
        };
        crate::org_document::answered(self.run_fenced(read).await)
    }

    async fn forget_view(&self, org: &OrgId, name: &str) -> Result<(), OrgDocumentError> {
        let write = ForgetView {
            org: org.as_str().to_owned(),
            name: name.to_owned(),
        };
        crate::org_document::answered(self.run_fenced(write).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CatalogStoreBackend, OrgDocuments};

    const NO_LIMITS: Limits = Limits {
        per_creator: None,
        ceiling: None,
    };

    fn record(org: &str, creator: &str, organization: Option<&str>) -> OrgRecord {
        OrgRecord {
            org: OrgId::new(org),
            creator: creator.to_owned(),
            name: format!("name-{org}"),
            organization: organization.map(str::to_owned),
            app: None,
        }
    }

    async fn store() -> SqlJobSpecStore {
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn reserve_inserts_then_refuses_a_taken_id() {
        let store = store().await;
        let first = record("aaa", "user:a", None);
        assert_eq!(
            store.reserve(&first, &NO_LIMITS, None).await.unwrap(),
            Reserved::Inserted
        );
        assert_eq!(
            store.reserve(&first, &NO_LIMITS, None).await.unwrap(),
            Reserved::Taken
        );
    }

    #[tokio::test]
    async fn reserve_refuses_an_id_with_a_stored_document() {
        let store = store().await;
        let org = OrgId::new("bbb");
        store.put_org_document(&org, None, "{}", "t").await.unwrap();
        let reserved = store
            .reserve(&record("bbb", "user:a", None), &NO_LIMITS, None)
            .await;
        assert_eq!(reserved.unwrap(), Reserved::Taken);
    }

    #[tokio::test]
    async fn per_creator_cap_counts_live_records_and_a_drop_frees_it() {
        let store = store().await;
        let limits = Limits {
            per_creator: Some(2),
            ceiling: None,
        };
        for org in ["a1", "a2"] {
            let reserved = store
                .reserve(&record(org, "user:a", None), &limits, None)
                .await;
            assert_eq!(reserved.unwrap(), Reserved::Inserted);
        }
        let third = record("a3", "user:a", None);
        assert_eq!(
            store.reserve(&third, &limits, None).await.unwrap(),
            Reserved::Cap
        );
        let other = record("b1", "user:b", None);
        assert_eq!(
            store.reserve(&other, &limits, None).await.unwrap(),
            Reserved::Inserted
        );
        store.mark_dropped(&OrgId::new("a1")).await.unwrap();
        assert_eq!(
            store.reserve(&third, &limits, None).await.unwrap(),
            Reserved::Inserted
        );
    }

    #[tokio::test]
    async fn ceiling_counts_every_live_record() {
        let store = store().await;
        let limits = Limits {
            per_creator: None,
            ceiling: Some(2),
        };
        store
            .reserve(&record("c1", "user:a", None), &limits, None)
            .await
            .unwrap();
        store
            .reserve(&record("c2", "user:b", None), &limits, None)
            .await
            .unwrap();
        let reserved = store
            .reserve(&record("c3", "user:c", None), &limits, None)
            .await;
        assert_eq!(reserved.unwrap(), Reserved::Ceiling);
    }

    #[tokio::test]
    async fn mark_dropped_on_an_absent_record_is_success() {
        store()
            .await
            .mark_dropped(&OrgId::new("none"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn sweep_drops_unprovisioned_records_and_keeps_provisioned_ones() {
        let store = store().await;
        store
            .reserve(&record("kept", "user:a", None), &NO_LIMITS, None)
            .await
            .unwrap();
        store
            .reserve(&record("lost", "user:a", None), &NO_LIMITS, None)
            .await
            .unwrap();
        let kept = OrgId::new("kept");
        store
            .put_org_document(&kept, None, "{}", "t")
            .await
            .unwrap();
        assert_eq!(store.sweep_unprovisioned().await.unwrap(), 1);
        assert_eq!(store.sweep_unprovisioned().await.unwrap(), 0);
        let limits = Limits {
            per_creator: Some(1),
            ceiling: None,
        };
        let next = record("next", "user:a", None);
        assert_eq!(
            store.reserve(&next, &limits, None).await.unwrap(),
            Reserved::Cap
        );
    }

    #[tokio::test]
    async fn by_organization_lists_live_records_in_order_with_the_full_total() {
        let store = store().await;
        for org in ["o3", "o1", "o2"] {
            store
                .reserve(&record(org, "user:a", Some("W1")), &NO_LIMITS, None)
                .await
                .unwrap();
        }
        store
            .reserve(&record("x1", "user:a", Some("W2")), &NO_LIMITS, None)
            .await
            .unwrap();
        store
            .reserve(&record("o4", "user:a", Some("W1")), &NO_LIMITS, None)
            .await
            .unwrap();
        store.mark_dropped(&OrgId::new("o4")).await.unwrap();
        let (rows, total) = store.by_organization("W1", 2).await.unwrap();
        let orgs: Vec<_> = rows.iter().map(|r| r.org.as_str()).collect();
        assert_eq!((orgs, total), (vec!["o1", "o2"], 3));
    }

    #[tokio::test]
    async fn by_creator_lists_one_creators_live_records_with_the_full_total() {
        let store = store().await;
        for (org, creator) in [("o3", "user:a"), ("o1", "user:a"), ("o2", "user:a")] {
            store
                .reserve(&record(org, creator, None), &NO_LIMITS, None)
                .await
                .unwrap();
        }
        store
            .reserve(&record("x1", "user:b", None), &NO_LIMITS, None)
            .await
            .unwrap();
        store.mark_dropped(&OrgId::new("o3")).await.unwrap();
        let (rows, total) = store.by_creator("user:a", 1).await.unwrap();
        assert_eq!((rows, total), (vec![record("o1", "user:a", None)], 2));
    }

    #[tokio::test]
    async fn all_returns_dropped_records_too() {
        let store = store().await;
        store
            .reserve(&record("z1", "user:a", None), &NO_LIMITS, None)
            .await
            .unwrap();
        store.mark_dropped(&OrgId::new("z1")).await.unwrap();
        let all = store.all().await.unwrap();
        assert_eq!(all, vec![record("z1", "user:a", None)]);
    }

    fn web_app(production: bool) -> AppRecord {
        AppRecord {
            app: "web".to_owned(),
            production,
            runtime: Some(RuntimeKey {
                principal: "service:web-runtime".to_owned(),
                key_id: Uuid::parse_str(KEY_ID).ok(),
            }),
        }
    }

    const KEY_ID: &str = "0b0f6c1e-2f4a-4c58-9d3e-5a1b2c3d4e5f";

    #[tokio::test]
    async fn app_set_then_read_returns_the_same_record() {
        let store = store().await;
        let org = OrgId::new("p1");
        store
            .reserve(&record("p1", "user:a", None), &NO_LIMITS, None)
            .await
            .unwrap();
        for production in [true, false] {
            store.set_app(&org, &web_app(production)).await.unwrap();
            assert_eq!(store.app(&org).await.unwrap(), Some(web_app(production)));
        }
        let mut no_id = web_app(true);
        no_id.runtime.as_mut().unwrap().key_id = None;
        store.set_app(&org, &no_id).await.unwrap();
        assert_eq!(store.app(&org).await.unwrap(), Some(no_id));
        let no_runtime = AppRecord {
            runtime: None,
            ..web_app(true)
        };
        store.set_app(&org, &no_runtime).await.unwrap();
        assert_eq!(store.app(&org).await.unwrap(), Some(no_runtime));
    }

    #[tokio::test]
    async fn app_an_org_with_no_app_reads_none_and_production_false() {
        let store = store().await;
        store
            .reserve(&record("n1", "user:a", None), &NO_LIMITS, None)
            .await
            .unwrap();
        assert_eq!(store.app(&OrgId::new("n1")).await.unwrap(), None);
        assert_eq!(store.app(&OrgId::new("absent")).await.unwrap(), None);
        let production: bool = store
            .run_fenced(Production("n1"))
            .await
            .unwrap()
            .expect("row");
        assert!(!production);
    }

    #[tokio::test]
    async fn app_set_writes_only_the_app_columns() {
        let store = store().await;
        let org = OrgId::new("w1");
        store
            .reserve(&record("w1", "user:a", Some("W1")), &NO_LIMITS, None)
            .await
            .unwrap();
        store.set_app(&org, &web_app(true)).await.unwrap();
        let expected = OrgRecord {
            app: Some(web_app(true)),
            ..record("w1", "user:a", Some("W1"))
        };
        assert_eq!(store.all().await.unwrap(), vec![expected]);
    }

    #[tokio::test]
    async fn runtime_key_set_app_creates_a_missing_record_that_counts_to_the_ceiling_only() {
        let store = store().await;
        let org = OrgId::new("cfg");
        for production in [false, true] {
            store.set_app(&org, &web_app(production)).await.unwrap();
        }
        let made = OrgRecord {
            app: Some(web_app(true)),
            name: "cfg".to_owned(),
            ..record("cfg", "", None)
        };
        assert_eq!(store.all().await.unwrap(), vec![made]);
        let ceiling = Limits {
            per_creator: Some(1),
            ceiling: Some(1),
        };
        let next = record("next", "user:a", None);
        assert_eq!(
            store.reserve(&next, &ceiling, None).await.unwrap(),
            Reserved::Ceiling
        );
        let cap = Limits {
            per_creator: Some(1),
            ceiling: None,
        };
        assert_eq!(
            store.reserve(&next, &cap, None).await.unwrap(),
            Reserved::Inserted
        );
    }

    #[tokio::test]
    async fn app_all_and_by_organization_fill_the_record() {
        let store = store().await;
        for org in ["f1", "f2"] {
            store
                .reserve(&record(org, "user:a", Some("W1")), &NO_LIMITS, None)
                .await
                .unwrap();
        }
        store
            .set_app(&OrgId::new("f1"), &web_app(true))
            .await
            .unwrap();
        let apps = |rows: Vec<OrgRecord>| -> Vec<Option<AppRecord>> {
            rows.into_iter().map(|r| r.app).collect()
        };
        let want = vec![Some(web_app(true)), None];
        assert_eq!(apps(store.all().await.unwrap()), want);
        let (rows, total) = store.by_organization("W1", 10).await.unwrap();
        assert_eq!((apps(rows), total), (want, 2));
    }

    /// The raw `production` column, to read its default.
    struct Production(&'static str);

    #[async_trait]
    impl Transition for Production {
        type Out = Option<bool>;
        const MODE: Mode = Mode::Read;

        async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
            let row = tx
                .one::<(bool,)>(
                    "SELECT production FROM org_record WHERE org = $1",
                    &[Arg::Text(self.0)],
                )
                .await?;
            Ok(row.map(|(flag,)| flag))
        }
    }

    fn retired(name: &str, authored: &str) -> RetiredView {
        RetiredView {
            name: name.to_owned(),
            authored: authored.to_owned(),
            table: LakeTableRef {
                namespace: "org_acme".to_owned(),
                table: format!("v_{name}"),
            },
        }
    }

    #[tokio::test]
    async fn retired_view_twice_with_one_name_leaves_one_row() {
        let store = store().await;
        let org = OrgId::new("acme");

        store
            .retire_views(&org, &[retired("totals", "Totals")])
            .await
            .unwrap();
        store
            .retire_views(&org, &[retired("totals", "TOTALS")])
            .await
            .unwrap();

        assert_eq!(
            store.retired_views(&org).await.unwrap(),
            [retired("totals", "TOTALS")]
        );
    }

    #[tokio::test]
    async fn retired_view_list_is_sorted_by_name_and_per_org() {
        let store = store().await;
        let org = OrgId::new("acme");
        store
            .retire_views(&org, &[retired("zeta", "zeta"), retired("alpha", "Alpha")])
            .await
            .unwrap();
        store
            .retire_views(&OrgId::new("other"), &[retired("beta", "beta")])
            .await
            .unwrap();

        let names: Vec<String> = store
            .retired_views(&org)
            .await
            .unwrap()
            .into_iter()
            .map(|view| view.name)
            .collect();
        assert_eq!(names, ["alpha", "zeta"]);
    }

    #[tokio::test]
    async fn retired_view_forget_removes_one_and_an_absent_name_is_ok() {
        let store = store().await;
        let org = OrgId::new("acme");
        store
            .retire_views(&org, &[retired("a", "a"), retired("b", "b")])
            .await
            .unwrap();

        store.forget_view(&org, "a").await.unwrap();
        store.forget_view(&org, "nosuch").await.unwrap();

        assert_eq!(
            store.retired_views(&org).await.unwrap(),
            [retired("b", "b")]
        );
    }
}
