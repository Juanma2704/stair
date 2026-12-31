// SPDX-License-Identifier: Apache-2.0
//! Interim eligibility, derived from the catalog snapshot alone (PD-RW10, D-RW6).
//!
//! No per-table verdict is stored and no apply credential is read: a Lake table
//! serves while its org holds a `Materialize` spec for it at the published
//! definition version.

// shortcut: interim eligibility from the Materialize spec; P7.16's Generations and steps slice derives it at read (AUTH-L8).

use std::sync::Arc;

use async_trait::async_trait;
use stair_bridge::LakeTableRef;
use stair_catalog::{
    DefinitionVersion, JobSpecStore, Namespace, OrgId, OrgRecords, PipelineKind, StairTable,
    TableId, TableKind, TaskSpec,
};
use tonic::Status;

use super::layout::{LayoutRefusal, lake_layout};
use super::view::{self, View};
use super::{ServingFacts, TableServing};
use crate::names::storage::{MIRROR_KEY_PREFIX, lake_table, mirror_table, org_roles, role_secret};

/// What one published table may be asked for.
pub(crate) enum Eligibility {
    Serve(ServingFacts),
    NotYet,
    Refused(LayoutRefusal),
}

pub(crate) struct PlanServing {
    jobs: Arc<dyn JobSpecStore>,
    /// The org records, for retired views (PD19). `None` serves none.
    records: Option<Arc<dyn OrgRecords>>,
}

impl PlanServing {
    pub(crate) fn new(jobs: Arc<dyn JobSpecStore>, records: Option<Arc<dyn OrgRecords>>) -> Self {
        Self { jobs, records }
    }

    /// The table's serving spec: its definition version, never above `published`, its read
    /// mirror generation and its synced flag.
    async fn spec(
        &self,
        org: &OrgId,
        lr: TableId,
        published: DefinitionVersion,
    ) -> Option<(i64, Option<u32>, bool)> {
        let version = i64::from(published.0.get());
        let snapshot = self.jobs.snapshot().await;
        snapshot
            .namespace(&Namespace::Org(org.clone()))
            .into_iter()
            .flat_map(|doc| doc.specs.values())
            .filter(|spec| !spec.spec_key.starts_with(MIRROR_KEY_PREFIX))
            .find_map(|spec| match &spec.body {
                TaskSpec::Materialize {
                    table_id,
                    definition_version,
                    ..
                } if *table_id == lr && *definition_version <= version => {
                    Some((*definition_version, None, false))
                }
                TaskSpec::Operational {
                    table_id,
                    definition_version,
                    mirror,
                    synced,
                    ..
                } if *table_id == lr && *definition_version <= version => {
                    Some((*definition_version, *mirror, *synced))
                }
                _ => None,
            })
    }
}

#[async_trait]
impl TableServing for PlanServing {
    async fn provisioned(&self, org: &OrgId) -> bool {
        self.jobs
            .snapshot()
            .await
            .namespace(&Namespace::Org(org.clone()))
            .is_some_and(|doc| {
                doc.pipelines
                    .values()
                    .any(|p| p.kind == PipelineKind::Provision)
            })
    }

    async fn eligibility(&self, org: &OrgId, table: &StairTable) -> Result<Eligibility, Status> {
        let kind = TableKind::try_from(table.body.kind);
        let lake = kind == Ok(TableKind::Lake);
        if !lake && kind != Ok(TableKind::Operational) {
            return Ok(Eligibility::NotYet);
        }
        if lake
            && let Some(Ok(schema)) = &table.schema
            && let Err(refusal) = lake_layout(schema)
        {
            return Ok(Eligibility::Refused(refusal));
        }
        let lr = table.identity.table_id;
        let published = table.definition.version;
        Ok(match self.spec(org, lr, published).await {
            Some((held, mirror, synced)) => Eligibility::Serve(ServingFacts {
                synced,
                ..facts(
                    org,
                    lake.then(|| lake_table(org, lr)),
                    mirror.map(|generation| mirror_table(org, lr, generation)),
                    false,
                    behind(held, published),
                )
            }),
            None => Eligibility::NotYet,
        })
    }

    async fn barrier(&self, org: &OrgId, lr: TableId, published: DefinitionVersion) -> Option<i64> {
        let (held, ..) = self.spec(org, lr, published).await?;
        behind(held, published)
    }

    /// The applied Batch spec's views, then each retired view no live view's folded name
    /// takes, read-only, all by folded name (PD19).
    async fn views(&self, org: &OrgId) -> Result<Vec<View>, Status> {
        let snapshot = self.jobs.snapshot().await;
        let mut views = match snapshot.namespace(&Namespace::Org(org.clone())) {
            Some(doc) => view::views(doc).map_err(|defect| {
                tracing::error!(defect, "batch spec does not describe its views");
                Status::internal("batch spec is defective")
            })?,
            None => Vec::new(),
        };
        let Some(records) = &self.records else {
            return Ok(views);
        };
        let retired = records.retired_views(org).await.map_err(|err| {
            tracing::warn!(error = %err, org = org.as_str(), "retired views unreadable");
            Status::unavailable("org records unreadable")
        })?;
        for gone in retired {
            if views.iter().all(|live| view::fold(&live.name) != gone.name) {
                views.push(View {
                    name: gone.authored,
                    table: gone.table,
                    read_only: true,
                });
            }
        }
        views.sort_by_key(|view| view::fold(&view.name));
        Ok(views)
    }

    async fn retired(
        &self,
        org: &OrgId,
        table: &StairTable,
    ) -> Result<Option<ServingFacts>, Status> {
        match TableKind::try_from(table.body.kind) {
            Ok(TableKind::Lake) => {
                let table_id = table.identity.table_id;
                let snapshot = self.jobs.snapshot().await;
                let Some(reservation) = snapshot.reservation_of(&table_id) else {
                    return Ok(None);
                };
                debug_assert!(reservation.table_id == Some(table_id));
                Ok(Some(facts(
                    org,
                    Some(lake_table(org, table_id)),
                    None,
                    true,
                    None,
                )))
            }
            // The relation is the catalog body's, kept until purge (D-CT60).
            Ok(TableKind::Operational) => Ok(Some(facts(org, None, None, true, None))),
            _ => Ok(None),
        }
    }
}

/// D-RW28 rule 5: a serving spec behind the published version is an open barrier.
fn behind(held: i64, published: DefinitionVersion) -> Option<i64> {
    (held < i64::from(published.0.get())).then_some(held)
}

/// `lake_table` is the Iceberg table, absent for an Operational table. Only a Lake
/// table has a sink writer. `mirror` is an Operational table's read generation (PD4).
pub(super) fn facts(
    org: &OrgId,
    lake_table: Option<LakeTableRef>,
    mirror: Option<LakeTableRef>,
    read_only: bool,
    barrier: Option<i64>,
) -> ServingFacts {
    // The Table API role's name needs only the org; the owner is not part of it.
    let roles = org_roles(org, "");
    ServingFacts {
        sink_writer: if lake_table.is_some() {
            roles.writer
        } else {
            String::new()
        },
        org_db_secret_ref: role_secret(&roles.table_api).as_str().to_owned(),
        barrier,
        read_only,
        lake_table,
        mirror,
        synced: false,
    }
}
