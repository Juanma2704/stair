// SPDX-License-Identifier: Apache-2.0
//! What each org is billed storage for this hour (P20.1 D9): read from the catalog, never from
//! what producers happen to report.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use stair_bridge::LakeTableRef;
use stair_catalog::{
    JobSpecStore, LabelState, LrKind, Namespace, OrgDocumentError, OrgDocuments, OrgId, OrgRecords,
    TableCatalog, TableKind, TableLookup, TableReadError, TableSelection, TaskSpec,
};
use stair_usage::{OutputLabel, Subject, TableId, Unit};

use crate::names::storage::{MIRROR_KEY_PREFIX, lake_table, run_log_id};
use crate::table::{run_log, view};

/// Where a subject's size is read from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SizeSource {
    /// `pg_database_size` of the org database.
    Database,
    /// The current file versions in the org database.
    Files,
    /// A Lake table or materialized view. Its task samples it; the controller does only when the
    /// task stops.
    Iceberg(LakeTableRef),
    /// A CDC mirror: listed so its samples are known as a mirror's, never billed.
    Mirror,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ListedSubject {
    pub(super) org: OrgId,
    pub(super) subject: Subject,
    pub(super) source: SizeSource,
}

impl ListedSubject {
    pub(super) fn unit(&self) -> Unit {
        match self.source {
            SizeSource::Database => Unit::StorageOperationalBytes,
            SizeSource::Files => Unit::StorageFilesBytes,
            SizeSource::Iceberg(_) | SizeSource::Mirror => Unit::StorageLakeBytes,
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Listing {
    pub(super) subjects: Vec<ListedSubject>,
    /// Live orgs whose catalog rows could not be read. Nothing is known to have left their list.
    pub(super) unread: BTreeSet<String>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ListError {
    #[error(transparent)]
    Documents(#[from] OrgDocumentError),
    #[error(transparent)]
    Tables(#[from] TableReadError),
    #[error("{0}")]
    Defect(&'static str),
}

/// The catalog halves the list is read from.
pub(super) struct Catalogs {
    pub(super) documents: Arc<dyn OrgDocuments>,
    pub(super) records: Arc<dyn OrgRecords>,
    pub(super) tables: Arc<dyn TableCatalog>,
    pub(super) jobs: Arc<dyn JobSpecStore>,
    /// The instance files flag; off, no org has a files schema to sum.
    pub(super) files: bool,
}

impl Catalogs {
    /// Every subject of every org with a stored document; a dropped org has none.
    pub(super) async fn list(&self) -> Result<Listing, ListError> {
        let mut listing = Listing::default();
        for (org, _) in self.documents.list_org_documents().await? {
            match self.org_subjects(&org).await {
                Ok(subjects) => listing.subjects.extend(subjects),
                Err(error) => {
                    tracing::error!(org = org.as_str(), %error, "usage subjects unread");
                    listing.unread.insert(org.as_str().to_owned());
                }
            }
        }
        Ok(listing)
    }

    async fn org_subjects(&self, org: &OrgId) -> Result<Vec<ListedSubject>, ListError> {
        let listed = |subject, source| ListedSubject {
            org: org.clone(),
            subject,
            source,
        };
        let mut subjects = vec![listed(Subject::Database, SizeSource::Database)];
        if self.files {
            subjects.push(listed(Subject::Files, SizeSource::Files));
        }
        // A retired table keeps its label until it is purged.
        for row in self.tables.org_labels(org).await? {
            let LabelState::Live {
                table_id,
                kind: LrKind::Table,
                ..
            } = row.state
            else {
                continue;
            };
            let lookup = self
                .tables
                .table(org, table_id, TableSelection::Published)
                .await?;
            let (TableLookup::Published(table) | TableLookup::Retired(table)) = lookup else {
                continue;
            };
            if TableKind::try_from(table.body.kind) != Ok(TableKind::Lake) {
                continue;
            }
            subjects.push(listed(
                Subject::Table(TableId(table_id.0)),
                SizeSource::Iceberg(lake_table(org, table_id)),
            ));
        }
        // Folded name to the name as written, which is what the view's upkeep reports.
        let mut views = BTreeMap::new();
        if let Some(doc) = self.jobs.namespace(Namespace::Org(org.clone())).await {
            // Every generation of a mirror reports under its table.
            let mirrored: BTreeSet<_> = doc
                .specs
                .values()
                .filter(|spec| spec.spec_key.starts_with(MIRROR_KEY_PREFIX))
                .filter_map(|spec| match spec.body {
                    TaskSpec::Materialize { table_id, .. } => Some(table_id.0),
                    _ => None,
                })
                .collect();
            subjects.extend(
                mirrored
                    .into_iter()
                    .map(|id| listed(Subject::Table(TableId(id)), SizeSource::Mirror)),
            );
            // A Lake execution log has no label: its pipeline says it exists (P21.1).
            let log = run_log_id(org);
            if matches!(
                run_log::published(&doc, log),
                Some(TaskSpec::Materialize { .. })
            ) {
                subjects.push(listed(
                    Subject::Table(TableId(log.0)),
                    SizeSource::Iceberg(lake_table(org, log)),
                ));
            }
            for live in view::views(&doc).map_err(ListError::Defect)? {
                views.insert(view::fold(&live.name), (live.name, live.table));
            }
        }
        for gone in self.records.retired_views(org).await? {
            views
                .entry(gone.name)
                .or_insert((gone.authored, gone.table));
        }
        subjects.extend(views.into_values().map(|(name, table)| {
            listed(
                Subject::Output(OutputLabel(name)),
                SizeSource::Iceberg(table),
            )
        }));
        Ok(subjects)
    }
}

#[cfg(test)]
mod tests {
    use stair_catalog::{
        CatalogStoreBackend, JobSpecMutation, Parallelism, Pipeline, PipelineKind, ProvisionPhase,
        Reserve, SpecId, SpecRelation, SqlJobSpecStore, TaskSpecRecord, TopicName,
    };

    use super::*;

    #[tokio::test]
    async fn runlog_a_lake_log_is_listed_as_a_lake_table() {
        let sql = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let org = OrgId::new("acme".to_owned());
        let log = run_log_id(&org);
        sql.put_org_document(&org, None, "{}", "tester")
            .await
            .expect("document");
        let reserved = sql
            .apply(
                Namespace::Org(org.clone()),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Table(log)),
            )
            .await
            .expect("reserved");
        let pipeline_id = reserved.reserved.expect("a pipeline id");
        let block = pipeline_id.spec_id_block().expect("an id block");
        let spec_id = SpecId::new(*block.start());
        sql.apply(
            Namespace::Org(org.clone()),
            Some(reserved.revision),
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id,
                    org_id: org.clone(),
                    kind: PipelineKind::Materialize,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs: vec![TaskSpecRecord {
                    spec_id,
                    pipeline_id,
                    spec_key: "materialize".to_owned(),
                    body: TaskSpec::Materialize {
                        stream: TopicName::new("stair.tag.lake.log"),
                        table_id: log,
                        definition_version: 1,
                        relation: SpecRelation {
                            schema: "stair_lake".to_owned(),
                            table: "t_log".to_owned(),
                        },
                    },
                    parallelism: None,
                    input: None,
                }],
            },
        )
        .await
        .expect("published");
        let catalogs = Catalogs {
            documents: Arc::clone(&sql) as Arc<dyn OrgDocuments>,
            records: Arc::clone(&sql) as Arc<dyn OrgRecords>,
            tables: Arc::clone(&sql) as Arc<dyn TableCatalog>,
            jobs: Arc::clone(&sql) as Arc<dyn JobSpecStore>,
            files: false,
        };

        let listed = catalogs.list().await.expect("lists");

        let subject = Subject::Table(TableId(log.0));
        assert!(listed.subjects.iter().any(|found| found.subject == subject
            && found.source == SizeSource::Iceberg(lake_table(&org, log))));
    }
}
