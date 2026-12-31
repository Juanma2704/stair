// SPDX-License-Identifier: Apache-2.0
//! The production side of the reconciler's seams: the org database over the owning-role session,
//! Lakekeeper through the admin client, and the catalog store.

use std::num::NonZeroU32;
use std::sync::Arc;

use async_trait::async_trait;
use stair_bridge::provision::{render_cdc_off, render_key_index_purge};
use stair_bridge::table_sql::{Param, Statement};
use stair_bridge::{IcebergCatalog, LakeTableRef, PgProvision, SecretSource};
use stair_catalog::{JobSpecStore, Namespace, OrgDocuments, OrgId, SpecRelation, TableId};
use stair_codec::SourcePosition;
use stair_log::{LogProvision, StreamId, StreamSpec};

use super::generation::{GenerationOps, parse_source};
use super::specs::TablePipeline;
use super::{CdcDb, CdcReconciler, MirrorSource, replace_table, requests, unavailable};
use crate::admission::AdmissionGate;
use crate::config::OrgDbAdmin;
use crate::export::SinkExport;
use crate::names::storage::{PublicationKind, cdc_publication, mirror_table};
use crate::org::declare::LAKE_MAX_MESSAGE_BYTES;
use crate::provision::OrgFailure;

/// The head snapshot summary key of a CDC mirror's source position (worker `watermark.rs`).
const SOURCE_KEY: &str = "radian.cdc.source";

/// `invalid_catalog_name`: the org database is not there yet.
const NO_DATABASE: &str = "3D000";
/// Bytes between the server's WAL position and the slot's `restart_lsn`; no row for an active
/// or absent slot (program § 4.6). Binds: slot name.
const INACTIVE_SLOT_BYTES: &str = "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::int8::text \
FROM pg_catalog.pg_replication_slots \
WHERE slot_name = $1::text AND NOT active AND restart_lsn IS NOT NULL";
const CDC_TABLES_EXIST: &str = "SELECT to_regclass('stair_meta.cdc_request') IS NOT NULL";

/// The production seams of one controller.
pub(crate) struct Live {
    pg: OrgDbAdmin,
    jobs: Arc<dyn JobSpecStore>,
}

impl Live {
    /// The reconciler of this controller; it reads each org's `settings.cdc` from `documents`.
    pub(crate) fn reconciler(
        documents: Arc<dyn OrgDocuments>,
        gate: AdmissionGate,
        jobs: Arc<dyn JobSpecStore>,
        pg: OrgDbAdmin,
        sinks: Option<Arc<dyn SinkExport>>,
    ) -> CdcReconciler {
        let deployment = pg.deployment;
        let live = Arc::new(Self {
            pg,
            jobs: Arc::clone(&jobs),
        });
        CdcReconciler::new(
            documents,
            deployment,
            gate,
            jobs,
            live.clone(),
            live.clone(),
            live,
        )
        .with_sinks(sinks)
    }

    /// The org database seam alone, for a test that fakes Lakekeeper.
    #[cfg(test)]
    pub(crate) fn db_only(pg: OrgDbAdmin, jobs: Arc<dyn JobSpecStore>) -> Arc<dyn CdcDb> {
        Arc::new(Self { pg, jobs })
    }

    async fn session(&self, org: &OrgId) -> Result<stair_bridge::PgSession, OrgFailure> {
        crate::org::org_pg_config(&self.pg, org)?
            .connect_provisioned()
            .await
            .map_err(|err| unavailable("org database", err))
    }

    async fn admin_catalog() -> Result<IcebergCatalog, OrgFailure> {
        let refused = |err: &dyn std::fmt::Display| {
            tracing::warn!(error = %err, "lakekeeper admin connection refused");
            OrgFailure::Permanent {
                object: "lakekeeper".to_owned(),
                reason: "lakekeeper connection refused",
            }
        };
        let config = crate::provision::steps::admin_config().map_err(|err| refused(&err))?;
        IcebergCatalog::connect(&config, &SecretSource::from_env())
            .await
            .map_err(|err| refused(&err))
    }
}

#[async_trait]
impl CdcDb for Live {
    async fn provisioned(&self, org: &OrgId) -> Result<bool, OrgFailure> {
        let config = crate::org::org_pg_config(&self.pg, org)?;
        let mut session = match config.connect_provisioned().await {
            Ok(session) => session,
            Err(err) if err.sqlstate() == NO_DATABASE => return Ok(false),
            Err(err) => return Err(unavailable("org database", err)),
        };
        let rows = session.query_rows_text(CDC_TABLES_EXIST).await;
        session.close().await;
        let rows = rows.map_err(|err| unavailable("cdc_request", err))?;
        Ok(rows
            .first()
            .and_then(|row| row.first())
            .is_some_and(|cell| cell.as_deref() == Some("t")))
    }

    async fn poll(&self, org: &OrgId) -> Result<Vec<requests::StoredRequest>, OrgFailure> {
        let mut session = self.session(org).await?;
        let polled = requests::poll(&mut session).await;
        session.close().await;
        polled.map_err(|err| unavailable("cdc_request", err))
    }

    async fn answer(&self, org: &OrgId, id: i64) -> Result<(), OrgFailure> {
        let mut session = self.session(org).await?;
        let answered = requests::answer(&mut session, id).await;
        session.close().await;
        answered.map_err(|err| unavailable("cdc_request", err))
    }

    async fn copies(&self, org: &OrgId) -> Result<Vec<requests::TableCopy>, OrgFailure> {
        let mut session = self.session(org).await?;
        let copies = requests::copies(&mut session).await;
        session.close().await;
        copies.map_err(|err| unavailable("cdc_table_progress", err))
    }

    async fn reset(&self, org: &OrgId) -> Result<(), OrgFailure> {
        let mut session = self.session(org).await?;
        let reset = requests::reset(&mut session).await;
        session.close().await;
        reset.map_err(|err| unavailable("cdc_progress", err))
    }

    async fn reset_stale(&self, org: &OrgId, epoch: u32) -> Result<(), OrgFailure> {
        let mut session = self.session(org).await?;
        let reset = requests::reset_stale(&mut session, epoch).await;
        session.close().await;
        reset.map_err(|err| unavailable("cdc_progress", err))
    }

    async fn inactive_slot_bytes(
        &self,
        org: &OrgId,
        slot: &str,
    ) -> Result<Option<u64>, OrgFailure> {
        let query = Statement::rendered(
            INACTIVE_SLOT_BYTES.to_owned(),
            vec![Param::Text(Some(slot.to_owned()))],
        );
        let mut session = self.session(org).await?;
        let rows = session.query_statement_rows(&query).await;
        session.close().await;
        let rows = rows.map_err(|err| unavailable("cdc slot", err))?;
        Ok(rows
            .first()
            .and_then(|row| row.first())
            .and_then(|cell| cell.as_deref())
            .and_then(|bytes| bytes.parse().ok()))
    }

    async fn live_columns(
        &self,
        org: &OrgId,
        relation: &SpecRelation,
    ) -> Result<Vec<String>, OrgFailure> {
        let mut session = self.session(org).await?;
        let columns = requests::live_columns(&mut session, relation).await;
        session.close().await;
        columns
    }

    async fn drop_cdc(&self, org: &OrgId, slot: &str, publication: &str) -> Result<(), OrgFailure> {
        let insert = cdc_publication(org, PublicationKind::Insert);
        let statements = render_cdc_off(publication, &insert, slot)
            .map_err(|err| unavailable("cdc slot", err))?;
        let mut session = self.session(org).await?;
        let mut outcome = Ok(());
        for statement in &statements {
            if let Err(err) = session.execute_statement(statement).await {
                outcome = Err(unavailable("cdc slot", err));
                break;
            }
        }
        session.close().await;
        outcome
    }

    async fn ensure_stream(&self, org: &OrgId, stream: &StreamId) -> Result<(), OrgFailure> {
        let provision = PgProvision::new(crate::org::org_pg_config(&self.pg, org)?);
        let spec = StreamSpec {
            partitions: NonZeroU32::MIN,
            max_record_bytes: u32::try_from(LAKE_MAX_MESSAGE_BYTES)
                .ok()
                .and_then(NonZeroU32::new)
                .unwrap_or(NonZeroU32::MIN),
        };
        provision
            .ensure(stream, &spec)
            .await
            .map(drop)
            .map_err(|err| {
                tracing::warn!(error = %err, stream = stream.as_str(), "cdc stream refused");
                OrgFailure::Permanent {
                    object: stream.as_str().to_owned(),
                    reason: "cdc stream refused",
                }
            })
    }
}

#[async_trait]
impl MirrorSource for Live {
    async fn source(&self, table: &LakeTableRef) -> Result<Option<SourcePosition>, OrgFailure> {
        let refused = |err: &dyn std::fmt::Display| {
            tracing::warn!(error = %err, "mirror summary unreadable");
            OrgFailure::Permanent {
                object: table.table.clone(),
                reason: "mirror summary unreadable",
            }
        };
        let ident = table.ident().map_err(|err| refused(&err))?;
        let catalog = Self::admin_catalog().await?;
        if !catalog
            .table_exists(&ident)
            .await
            .map_err(|err| refused(&err))?
        {
            return Ok(None);
        }
        let loaded = catalog
            .load_table(&ident)
            .await
            .map_err(|err| refused(&err))?;
        let metadata = loaded.metadata();
        let raw = metadata
            .current_snapshot()
            .and_then(|snapshot| snapshot.summary().additional_properties.get(SOURCE_KEY))
            .or_else(|| metadata.properties().get(SOURCE_KEY));
        Ok(raw.and_then(|raw| parse_source(raw)))
    }
}

#[async_trait]
impl GenerationOps for Live {
    async fn drop_spec(
        &self,
        org: &OrgId,
        table: TableId,
        generation: u32,
    ) -> Result<(), OrgFailure> {
        let ns = Namespace::Org(org.clone());
        let Some(doc) = self.jobs.namespace(ns.clone()).await else {
            return Ok(());
        };
        let Some(pipeline) = TablePipeline::of(&doc, table) else {
            return Ok(());
        };
        if !pipeline.generations().contains(&generation) {
            return Ok(());
        }
        replace_table(
            self.jobs.as_ref(),
            &ns,
            pipeline.pipeline_id,
            pipeline.without_mirror(generation),
        )
        .await
    }

    async fn drop_table(
        &self,
        org: &OrgId,
        table: TableId,
        generation: u32,
    ) -> Result<(), OrgFailure> {
        let mirror = mirror_table(org, table, generation);
        // The generation's key index goes with its table (D-CDC5); the spec stopped first.
        let mut session = self.session(org).await?;
        let mut purged = Ok(());
        for statement in render_key_index_purge(mirror.key_index_id()) {
            purged = session.execute_statement(&statement).await.map(drop);
            if purged.is_err() {
                break;
            }
        }
        session.close().await;
        purged.map_err(|err| unavailable(&mirror.table, err))?;
        let refused = |err: &dyn std::fmt::Display| {
            tracing::warn!(error = %err, "mirror table not dropped");
            OrgFailure::Permanent {
                object: mirror.table.clone(),
                reason: "mirror table not dropped",
            }
        };
        let ident = mirror.ident().map_err(|err| refused(&err))?;
        let catalog = Self::admin_catalog().await?;
        if !catalog
            .table_exists(&ident)
            .await
            .map_err(|err| refused(&err))?
        {
            return Ok(());
        }
        // Ending sessions does not reach a lake table, so the lead is checked right before (D14).
        if let Some(lead) = &self.pg.lead {
            lead.check
                .leads()
                .await
                .map_err(|err| unavailable(&mirror.table, err))?;
        }
        catalog
            .handle()
            .drop_table(&ident)
            .await
            .map_err(|err| refused(&err))
    }

    async fn drop_stream(
        &self,
        org: &OrgId,
        table: TableId,
        generation: u32,
    ) -> Result<(), OrgFailure> {
        let stream = crate::names::storage::cdc_stream(org, table, generation);
        // A backslash would escape the closing quote on a server with `standard_conforming_strings`
        // off, so a name that holds one is refused, not escaped.
        if stream.as_str().contains(['\0', '\\']) {
            return Err(OrgFailure::Permanent {
                object: stream.as_str().to_owned(),
                reason: "cdc stream name",
            });
        }
        let tombstone = format!(
            "UPDATE stair_meta.log_stream SET dropped_at = now() \
             WHERE stream = '{}' AND dropped_at IS NULL",
            stream.as_str().replace('\'', "''")
        );
        let mut session = self.session(org).await?;
        let dropped = session.execute(&tombstone).await;
        session.close().await;
        dropped
            .map(drop)
            .map_err(|err| unavailable(stream.as_str(), err))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use stair_bridge::{LeadCheck, SessionLead};
    use stair_catalog::{CatalogStoreBackend, SqlJobSpecStore};
    use stair_log::MemLog;
    use uuid::Uuid;

    use super::*;
    use crate::lead::tests::{Switched, live_admin, stub_catalog};
    use crate::provision::steps::drop_org_database;
    use crate::provision::{
        DeclaredTable, OrgPlan, PublishFailed, RunLogKind, TableOutcome, TablePublisher, apply_org,
    };

    struct Unpublished;

    impl TablePublisher for Unpublished {
        async fn table_done(
            &mut self,
            _: &DeclaredTable,
            _: &TableOutcome,
        ) -> Result<(), PublishFailed> {
            Ok(())
        }

        async fn run_log_done(&mut self, _: RunLogKind) {}
    }

    /// V12: the lead is lost after the key index purge, right before the lake drop.
    #[tokio::test]
    #[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
    async fn p1311_a_leader_that_lost_the_lead_drops_no_mirror_table() {
        let requests = stub_catalog().await;
        let dropped = || {
            let requests = requests.lock().expect("lock");
            requests.iter().any(|line| line.starts_with("DELETE "))
        };
        let mut pg = live_admin().await;
        let org = OrgId::new(format!("p1311-mirror-{}", std::process::id()));
        let plan = OrgPlan {
            org: org.clone(),
            tables: Vec::new(),
            cdc: None,
            egress: false,
            outputs: Vec::new(),
            first_admin: None,
            output_grant: None,
        };
        let until = Instant::now() + Duration::from_secs(120);
        apply_org(&plan, &pg, &MemLog::new(1), false, until, &mut Unpublished)
            .await
            .expect("the org database");

        let gate = Arc::new(Switched(AtomicBool::new(false)));
        pg.lead = Some(SessionLead {
            name: "stair-controller/0/1".to_owned(),
            check: Arc::clone(&gate) as Arc<dyn LeadCheck>,
        });
        let jobs = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("catalog");
        let live = Live {
            pg: pg.clone(),
            jobs: Arc::new(jobs),
        };
        let table = TableId(Uuid::from_u128(1));

        match live.drop_table(&org, table, 1).await {
            Err(OrgFailure::Transient(err)) => {
                assert_eq!(err.redacted_message(), "controller lead not confirmed");
            }
            other => panic!("expected the lead refusal, got {other:?}"),
        }
        assert!(!dropped());

        gate.0.store(true, Ordering::SeqCst);
        live.drop_table(&org, table, 1).await.expect("leads");
        assert!(dropped());
        drop_org_database(&pg, &org).await.expect("clean up");
    }
}
