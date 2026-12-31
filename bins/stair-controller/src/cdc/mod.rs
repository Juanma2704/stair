// SPDX-License-Identifier: Apache-2.0
//! The controller's half of CDC (P12.38 § 1.4, § 4.4 to § 4.6): rebuild requests, generations,
//! the swap of the read generation, and the cleanup of old ones. The relay itself runs in the
//! worker; this module only changes the catalog and answers `cdc_request` rows.
//!
//! One [`CdcReconciler::tick`] per org holds the org's apply lock, so it never interleaves with an
//! `ApplyOrgDocument`. It writes the catalog first and runs anything that cannot be undone (the
//! swap's cleanup) only after the write that justifies it has committed.

mod config;
mod generation;
mod live;
mod requests;
mod specs;

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
pub(crate) use config::{CdcConfig, CopyState, build as build_config};
pub(crate) use generation::GenerationOps;
use generation::{Copied, GenFacts, MirrorSpec};
pub(crate) use live::Live;
use requests::Reason;
pub(crate) use requests::{StoredRequest, TableCopy};
pub(crate) use specs::{
    MirrorOf, TablePipeline, cdc_of, mirror_generation, mirror_partitions, mirror_record,
};
use stair_bridge::{LakeTableRef, RetryHint, WriteError};
use stair_catalog::{
    JobSpecMutation, JobSpecStore, Namespace, OrgDocuments, OrgId, PipelineId, SpecRelation,
    TableId, TaskSpec, TaskSpecRecord,
};
use stair_codec::SourcePosition;
use stair_log::StreamId;
use stair_org::OrgDocument;

use crate::admission::AdmissionGate;
use crate::deployment::Deployment;
use crate::export::SinkExport;
use crate::names::storage::mirror_table;
use crate::org::egress;
use crate::provision::OrgFailure;

/// WAL an inactive slot may retain before the controller warns (P12.44 D6, PD4): 1 GiB.
pub(crate) const INACTIVE_SLOT_ALARM_BYTES: u64 = 1 << 30;

/// The org database, as the owning role sees it (`stair_meta`).
#[async_trait]
pub(crate) trait CdcDb: Send + Sync {
    /// Whether the org database holds the relay's tables yet. A `Cdc` spec lands before the
    /// provision step that makes them, and stays after one that failed.
    async fn provisioned(&self, org: &OrgId) -> Result<bool, OrgFailure>;
    async fn poll(&self, org: &OrgId) -> Result<Vec<StoredRequest>, OrgFailure>;
    async fn answer(&self, org: &OrgId, id: i64) -> Result<(), OrgFailure>;
    async fn copies(&self, org: &OrgId) -> Result<Vec<TableCopy>, OrgFailure>;
    async fn reset(&self, org: &OrgId) -> Result<(), OrgFailure>;
    /// `reset` when the progress row holds an epoch above `epoch`: no relay of this config can
    /// ever use it (`Stale`), so the next start takes the first-start path.
    async fn reset_stale(&self, org: &OrgId, epoch: u32) -> Result<(), OrgFailure>;
    /// The WAL bytes the slot retains while no relay holds it. `None` when the slot is active,
    /// absent or has no `restart_lsn`.
    async fn inactive_slot_bytes(&self, org: &OrgId, slot: &str)
    -> Result<Option<u64>, OrgFailure>;
    async fn live_columns(
        &self,
        org: &OrgId,
        relation: &SpecRelation,
    ) -> Result<Vec<String>, OrgFailure>;
    /// `settings.cdc` off: the publication and the slot. A no-op for each that is gone.
    async fn drop_cdc(&self, org: &OrgId, slot: &str, publication: &str) -> Result<(), OrgFailure>;
    /// `ensure` of a generation's stream, one partition.
    async fn ensure_stream(&self, org: &OrgId, stream: &StreamId) -> Result<(), OrgFailure>;
}

/// The Iceberg mirror's head snapshot (PD5).
#[async_trait]
pub(crate) trait MirrorSource: Send + Sync {
    /// The highest source position the mirror applied; `None` for a table or a summary not there.
    async fn source(&self, table: &LakeTableRef) -> Result<Option<SourcePosition>, OrgFailure>;
}

/// A server or catalog error as an [`OrgFailure`]: transient stays retryable, the rest is named
/// by `object` and never carries the server's own wording.
pub(crate) fn unavailable(object: &str, err: WriteError) -> OrgFailure {
    match err.retry_hint() {
        RetryHint::Retryable => OrgFailure::Transient(err),
        _ => OrgFailure::Permanent {
            object: object.to_owned(),
            reason: "org database refused",
        },
    }
}

fn catalog_refused(object: &str) -> OrgFailure {
    OrgFailure::Permanent {
        object: object.to_owned(),
        reason: "catalog write refused",
    }
}

/// One catalog write through the store with no revision check: the org lock keeps other writers
/// out, and the loop only moves phases.
async fn write(
    jobs: &dyn JobSpecStore,
    ns: &Namespace,
    mutation: JobSpecMutation,
) -> Result<(), OrgFailure> {
    jobs.apply(ns.clone(), None, mutation)
        .await
        .map(drop)
        .map_err(|err| {
            tracing::warn!(
                error = &err as &dyn std::error::Error,
                "cdc catalog write refused"
            );
            catalog_refused("catalog")
        })
}

/// Replace the specs of one table pipeline, then bind every mirror spec to its stream's one
/// partition: a replace deletes the old rows and their bindings with them.
pub(super) async fn replace_table(
    jobs: &dyn JobSpecStore,
    ns: &Namespace,
    pipeline_id: PipelineId,
    specs: Vec<TaskSpecRecord>,
) -> Result<(), OrgFailure> {
    let mirrors: Vec<_> = specs
        .iter()
        .filter(|spec| mirror_generation(spec).is_some())
        .map(|spec| spec.spec_id)
        .collect();
    write(
        jobs,
        ns,
        JobSpecMutation::ReplacePipelineSpecs { pipeline_id, specs },
    )
    .await?;
    for spec_id in mirrors {
        write(
            jobs,
            ns,
            JobSpecMutation::SetPartitionBinding {
                spec_id,
                partitions: mirror_partitions(),
            },
        )
        .await?;
    }
    Ok(())
}

/// What one request asks of one table.
enum Verdict {
    /// The table left the config.
    Ignore,
    /// Write the same config again so the stopped relay is placed again.
    Restart,
    /// A new generation.
    Rebuild,
}

/// The org's CDC reconciler. The org document's `settings.cdc` is read on every tick (PD3).
pub(crate) struct CdcReconciler {
    documents: Arc<dyn OrgDocuments>,
    deployment: Deployment,
    gate: AdmissionGate,
    jobs: Arc<dyn JobSpecStore>,
    db: Arc<dyn CdcDb>,
    mirror: Arc<dyn MirrorSource>,
    ops: Arc<dyn GenerationOps>,
    /// Moves stored egress specs after a swap; `None` leaves them as stored.
    sinks: Option<Arc<dyn SinkExport>>,
}

impl CdcReconciler {
    pub(crate) fn new(
        documents: Arc<dyn OrgDocuments>,
        deployment: Deployment,
        gate: AdmissionGate,
        jobs: Arc<dyn JobSpecStore>,
        db: Arc<dyn CdcDb>,
        mirror: Arc<dyn MirrorSource>,
        ops: Arc<dyn GenerationOps>,
    ) -> Self {
        Self {
            documents,
            deployment,
            gate,
            jobs,
            db,
            mirror,
            ops,
            sinks: None,
        }
    }

    pub(crate) fn with_sinks(mut self, sinks: Option<Arc<dyn SinkExport>>) -> Self {
        self.sinks = sinks;
        self
    }

    /// The orgs that hold a `Cdc` spec.
    pub(crate) async fn orgs(&self) -> Vec<OrgId> {
        self.jobs
            .snapshot()
            .await
            .namespaces()
            .filter_map(|(ns, doc)| match ns {
                Namespace::Org(org) if cdc_of(doc).is_some() => Some(org.clone()),
                _ => None,
            })
            .collect()
    }

    /// Requests, then the swap, then the cleanup (§ 4.4). Off: the slot and publication go, then
    /// the `Cdc` spec (§ 4.6).
    ///
    /// # Errors
    ///
    /// The first failure; the next tick repeats whatever did not finish.
    pub(crate) async fn tick(&self, org: &OrgId) -> Result<(), OrgFailure> {
        let _lock = self.gate.org_locks().acquire(org.as_str()).await;
        let ns = Namespace::Org(org.clone());
        let Some(doc) = self.jobs.namespace(ns.clone()).await else {
            return Ok(());
        };
        let Some((record, mut cfg)) = cdc_of(&doc) else {
            return Ok(());
        };
        let record = record.clone();
        let provisioned = self.db.provisioned(org).await?;
        if !self.enabled(org).await? {
            return self.turn_off(&ns, &record, &cfg, provisioned).await;
        }
        if !provisioned {
            return Ok(());
        }
        // A relay that was switched off left a row from a newer epoch than a config built since.
        self.db.reset_stale(org, cfg.slot_epoch).await?;
        // Before the steps that can fail, so a later error never hides the warning (PD4).
        if let Some(retained_bytes) = self.db.inactive_slot_bytes(org, &cfg.slot).await?
            && retained_bytes > INACTIVE_SLOT_ALARM_BYTES
        {
            tracing::warn!(
                event = "cdc.slot_inactive",
                slot = cfg.slot,
                retained_bytes,
                "an inactive replication slot retains WAL on the org's server"
            );
        }
        self.answer_requests(org, &ns, &record, &mut cfg).await?;
        self.swap(org, &ns, &cfg).await?;
        self.rebind_egress(&ns, &cfg).await?;
        self.sweep(org, &ns, &cfg).await
    }

    /// The org's stored `settings.cdc`; no stored document is off. A store or decode failure is
    /// an error, never off: a tick that cannot read the switch must not drop the slot.
    async fn enabled(&self, org: &OrgId) -> Result<bool, OrgFailure> {
        let stored = self.documents.org_document(org).await.map_err(|err| {
            tracing::warn!(
                error = &err as &dyn std::error::Error,
                "org document read failed"
            );
            OrgFailure::Transient(WriteError::transient("org document store unavailable"))
        })?;
        let Some(stored) = stored else {
            return Ok(false);
        };
        OrgDocument::from_authored(&stored.document)
            .map(|document| document.cdc())
            .map_err(|_| OrgFailure::Permanent {
                object: "org document".to_owned(),
                reason: "stored document does not decode",
            })
    }

    /// The slot and the publication first, so a crash between the two steps leaves the spec that
    /// the next tick needs to try again. The relay's own failure on its missing slot is harmless.
    async fn turn_off(
        &self,
        ns: &Namespace,
        record: &TaskSpecRecord,
        cfg: &CdcConfig,
        provisioned: bool,
    ) -> Result<(), OrgFailure> {
        let org = OrgId::new(&cfg.org);
        if provisioned {
            self.db
                .drop_cdc(&org, &cfg.slot, &cfg.publications.main)
                .await?;
        }
        write(
            self.jobs.as_ref(),
            ns,
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: record.pipeline_id,
                specs: Vec::new(),
            },
        )
        .await
    }

    async fn answer_requests(
        &self,
        org: &OrgId,
        ns: &Namespace,
        record: &TaskSpecRecord,
        cfg: &mut CdcConfig,
    ) -> Result<(), OrgFailure> {
        let requests = self.db.poll(org).await?;
        if requests.is_empty() {
            return Ok(());
        }
        let mut minted = BTreeSet::new();
        let mut restart = false;
        let mut slot_lost = false;
        for request in &requests {
            if let Some(detail) = &request.detail {
                tracing::warn!(
                    org = org.as_str(),
                    reason = ?request.reason,
                    detail,
                    "cdc request carries the relay's server error"
                );
            }
            let scope: Vec<TableId> = if request.tables.is_empty() {
                cfg.tables
                    .iter()
                    .map(config::CdcTable::catalog_id)
                    .collect()
            } else {
                request.tables.clone()
            };
            slot_lost |= request.reason.loses_slot();
            for table in scope {
                match self.verdict(org, cfg, table, request.reason).await? {
                    Verdict::Ignore => {}
                    Verdict::Restart => restart = true,
                    Verdict::Rebuild if minted.insert(table) => {
                        self.mint(org, ns, cfg, table).await?;
                    }
                    Verdict::Rebuild => {}
                }
            }
        }
        if slot_lost {
            self.db.reset(org).await?;
            cfg.slot_epoch += 1;
        }
        if slot_lost || restart || !minted.is_empty() {
            self.rewrite(ns, record, cfg).await?;
        }
        for request in &requests {
            self.db.answer(org, request.id).await?;
        }
        Ok(())
    }

    /// What `reason` asks for `table`. A `Mismatch` the config already describes is no rebuild:
    /// the relay raced the apply and only needs re-placing (PD7).
    async fn verdict(
        &self,
        org: &OrgId,
        cfg: &CdcConfig,
        table: TableId,
        reason: Reason,
    ) -> Result<Verdict, OrgFailure> {
        let Some(entry) = cfg.table(table) else {
            return Ok(Verdict::Ignore);
        };
        if reason != Reason::Mismatch {
            return Ok(Verdict::Rebuild);
        }
        let live = self.db.live_columns(org, &entry.relation).await?;
        Ok(if requests::matches_known_revision(entry, &live) {
            Verdict::Restart
        } else {
            Verdict::Rebuild
        })
    }

    /// Generation + 1: its stream, its mirror spec, and the config's new generation, `Pending`.
    async fn mint(
        &self,
        org: &OrgId,
        ns: &Namespace,
        cfg: &mut CdcConfig,
        table: TableId,
    ) -> Result<(), OrgFailure> {
        let Some(doc) = self.jobs.namespace(ns.clone()).await else {
            return Ok(());
        };
        let Some(pipeline) = TablePipeline::of(&doc, table) else {
            return Ok(());
        };
        let minted = generation::mint(cfg, table, CopyState::Pending);
        self.db.ensure_stream(org, &minted.stream).await?;
        self.write_mirror(org, ns, cfg, &pipeline, &minted).await
    }

    async fn write_mirror(
        &self,
        org: &OrgId,
        ns: &Namespace,
        cfg: &CdcConfig,
        pipeline: &TablePipeline,
        minted: &MirrorSpec,
    ) -> Result<(), OrgFailure> {
        let table = pipeline.operational().and_then(|spec| match &spec.body {
            TaskSpec::Operational {
                table_id,
                definition_version,
                relation,
                ..
            } => Some((*table_id, *definition_version, relation.clone())),
            _ => None,
        });
        let (Some((table_id, definition_version, relation)), Some(start)) =
            (table, pipeline.block_start())
        else {
            return Ok(());
        };
        let Some(layout) = cfg.table(table_id).and_then(config::CdcTable::newest) else {
            return Ok(());
        };
        let record = mirror_record(
            &MirrorOf {
                org,
                table: table_id,
                definition_version,
                relation: &relation,
                layout,
                stream: minted.stream.as_str(),
                deployment: self.deployment,
            },
            minted.generation,
            pipeline.pipeline_id,
            start,
        )
        .map_err(|_| catalog_refused("mirror input"))?;
        replace_table(
            self.jobs.as_ref(),
            ns,
            pipeline.pipeline_id,
            pipeline.with(record),
        )
        .await
    }

    /// The `Cdc` spec with the new config. The same call re-places a relay that stopped.
    async fn rewrite(
        &self,
        ns: &Namespace,
        record: &TaskSpecRecord,
        cfg: &CdcConfig,
    ) -> Result<(), OrgFailure> {
        let input = serde_json::to_string(cfg).map_err(|_| catalog_refused("cdc config"))?;
        write(
            self.jobs.as_ref(),
            ns,
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: record.pipeline_id,
                specs: vec![TaskSpecRecord {
                    input: Some(input),
                    ..record.clone()
                }],
            },
        )
        .await
    }

    /// A generation newer than the read one becomes the read generation once its mirror caught
    /// up with its copy (§ 4.4 step 4). One catalog write per table.
    async fn swap(&self, org: &OrgId, ns: &Namespace, cfg: &CdcConfig) -> Result<(), OrgFailure> {
        let copies = self.db.copies(org).await?;
        for table in &cfg.tables {
            let lr = table.catalog_id();
            let Some(doc) = self.jobs.namespace(ns.clone()).await else {
                return Ok(());
            };
            let Some(pipeline) = TablePipeline::of(&doc, lr) else {
                continue;
            };
            let read = pipeline.read();
            let wanted = table.generation;
            if read.is_some_and(|read| read >= wanted) || !pipeline.generations().contains(&wanted)
            {
                continue;
            }
            let facts = GenFacts {
                generation: wanted,
                copy: table.copy,
                copied: copies
                    .iter()
                    .find(|copy| copy.table == lr && copy.generation == wanted)
                    .and_then(|copy| copy.copied),
            };
            let summary = match facts {
                GenFacts {
                    copy: CopyState::Pending,
                    copied: Some(Copied { rows, .. }),
                    ..
                } if rows > 0 => self.mirror.source(&mirror_table(org, lr, wanted)).await?,
                _ => None,
            };
            if generation::ready(read, &facts, summary) {
                self.set_read(ns, &pipeline, wanted).await?;
            }
        }
        Ok(())
    }

    async fn set_read(
        &self,
        ns: &Namespace,
        pipeline: &TablePipeline,
        generation: u32,
    ) -> Result<(), OrgFailure> {
        let Some(operational) = pipeline.operational() else {
            return Ok(());
        };
        let mut swapped = operational.clone();
        let TaskSpec::Operational { mirror, .. } = &mut swapped.body else {
            return Ok(());
        };
        *mirror = Some(generation);
        replace_table(
            self.jobs.as_ref(),
            ns,
            pipeline.pipeline_id,
            pipeline.with(swapped),
        )
        .await
    }

    /// D-EG9: an egress follows its table to the read generation, in the tick that swapped it and
    /// before the sweep removes the old generation's stream. The stored egress spec is edited, not
    /// rebuilt ([`SinkExport::rebind_spec`]), so no org document is read. An egress that already names
    /// the read generation is left alone.
    async fn rebind_egress(&self, ns: &Namespace, cfg: &CdcConfig) -> Result<(), OrgFailure> {
        let Some(sinks) = &self.sinks else {
            return Ok(());
        };
        let Some(doc) = self.jobs.namespace(ns.clone()).await else {
            return Ok(());
        };
        for table in &cfg.tables {
            let lr = table.catalog_id();
            let Some(pipeline) = TablePipeline::of(&doc, lr) else {
                continue;
            };
            let Some(at) = egress::read_mirror(&pipeline).and_then(egress::table_at) else {
                continue;
            };
            for spec in doc.specs.values() {
                if !matches!(&spec.body, TaskSpec::Egress { table_id, .. } if *table_id == lr) {
                    continue;
                }
                let Some(next) = sinks.rebind_spec(spec, &at).filter(|next| next != spec) else {
                    continue;
                };
                let replace = |specs| JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id: spec.pipeline_id,
                    specs,
                };
                write(self.jobs.as_ref(), ns, replace(vec![next])).await?;
                if self
                    .gate
                    .restart_pipeline(ns.clone(), spec.pipeline_id)
                    .await
                    .is_err()
                {
                    // The task still runs the old stream. With the new spec stored, the next tick
                    // sees nothing to change and the sweep removes that stream under the task:
                    // put the old spec back, so the next tick replaces and restarts again. A
                    // failed write here is already logged by `write`.
                    let _ = write(self.jobs.as_ref(), ns, replace(vec![spec.clone()])).await;
                    return Err(catalog_refused("egress restart"));
                }
            }
        }
        Ok(())
    }

    /// Every tick, not only after a swap: a crash between the removals is repaired by the next.
    /// It reads the read generation after the swap's write, so it never removes a generation
    /// that is still the read one.
    async fn sweep(&self, org: &OrgId, ns: &Namespace, cfg: &CdcConfig) -> Result<(), OrgFailure> {
        for table in &cfg.tables {
            let lr = table.catalog_id();
            let Some(doc) = self.jobs.namespace(ns.clone()).await else {
                return Ok(());
            };
            let Some(read) = TablePipeline::of(&doc, lr).and_then(|pipeline| pipeline.read())
            else {
                continue;
            };
            generation::cleanup(org, lr, read, self.ops.as_ref()).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
