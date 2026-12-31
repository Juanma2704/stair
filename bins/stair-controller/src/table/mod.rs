// SPDX-License-Identifier: Apache-2.0
//! `GetStairTable` and `ListStairTables` (program § 2.1, § 2.6, § 2.10; PD4).
//!
//! Read-only. The name becomes an `table_id` through the NAMES resolver, then
//! `TableCatalog::table` reads the published row. The catalog adds no label
//! lookup (PD16). Secret material never leaves here: only references.

use std::num::NonZeroU32;
use std::sync::Arc;

use async_trait::async_trait;
use stair_bridge::LakeTableRef;
use stair_catalog::{
    ColumnId, DefinitionVersion, FrozenColumn, FrozenType, JobSpecStore, ListPage, LrKind,
    Namespace, OrgDocuments, OrgId, PgRelation, Physical, RowClass, StairTable, TableCatalog,
    TableId, TableKind, TableListing, TableLookup, TableReadError, TableSelection, Version,
};
use stair_codec::{LakeLayout, LakeType, LayoutSpec, Revision};
use stair_control::pb::control as pb;
use stair_org::OrgDocument;
use stair_org::names::{SchemaLabel, TableLabel};
use tonic::Status;

use crate::deployment::Deployment;
use crate::names::storage::{catalog_secret_for, lake_principals};
use crate::names::{LabelKey, LabelResolver};
use crate::provision::files::{FilesCheck, FilesReady};

mod files;
pub(crate) mod layout;
pub(crate) mod run_log;
mod serving;
#[cfg(test)]
mod tests;
pub(crate) mod view;

use files::FILES_LABEL;
use layout::{LayoutRefusal, lake_layout};
pub(crate) use serving::PlanServing;
use serving::{Eligibility, facts};
use view::View;

/// What the controller serves of one table (program § 2.10 answer 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServingFacts {
    /// The serving destination's `qualified_name()` (the sink's `writer`).
    pub sink_writer: String,
    /// A secret *name*; never the secret.
    pub org_db_secret_ref: String,
    /// An in-place change is open (Q40): the definition version that reads are still
    /// answered from (D-RW28 rule 5).
    pub barrier: Option<i64>,
    /// The Iceberg table of a Lake table in the org's Lakekeeper namespace. Lake only.
    pub lake_table: Option<LakeTableRef>,
    /// The Iceberg mirror of an Operational table's read generation (P12.38 PD4).
    pub mirror: Option<LakeTableRef>,
    /// The table is retired: readable, never writable (PD-RW25).
    pub read_only: bool,
    /// A pipeline syncs the Operational table (P12.48 ST6).
    pub synced: bool,
}

/// Source of [`ServingFacts`]: whether a published table may be served at all.
#[async_trait]
pub(crate) trait TableServing: Send + Sync + 'static {
    /// The table's eligibility, read from controller state only.
    async fn eligibility(&self, org: &OrgId, table: &StairTable) -> Result<Eligibility, Status>;

    /// The definition version reads are answered from, while the table's serving record is
    /// behind `published` (D-RW28 rule 5).
    async fn barrier(
        &self,
        org: &OrgId,
        table_id: TableId,
        published: DefinitionVersion,
    ) -> Option<i64>;

    /// Facts for a retired table, or `None` without a reservation witness or for
    /// a non-Lake table (PD-RW25).
    async fn retired(
        &self,
        org: &OrgId,
        table: &StairTable,
    ) -> Result<Option<ServingFacts>, Status>;

    /// The org has a `Provision` pipeline, dropped or not (D-CT69).
    async fn provisioned(&self, org: &OrgId) -> bool;

    /// Every materialized view of the org, live and retired (P12.42 D-BI8, P12.46 SA7).
    async fn views(&self, org: &OrgId) -> Result<Vec<View>, Status>;

    /// The view whose folded name is `folded` (D-BI9).
    async fn view(&self, org: &OrgId, folded: &str) -> Result<Option<View>, Status> {
        let views = self.views(org).await?;
        Ok(views.into_iter().find(|v| view::fold(&v.name) == folded))
    }
}

/// The published pipelines, the stored org documents (`None` without a store) and the instance
/// Lake flag.
struct LogSource {
    jobs: Arc<dyn JobSpecStore>,
    documents: Option<Arc<dyn OrgDocuments>>,
    lake_engine: bool,
}

/// The stored `settings.traces` of `org` (P21.3 PD13). No store or no stored document is off. A
/// failed read or decode is `UNAVAILABLE`, never off: the Table API then keeps its stale entry.
async fn traces_on(documents: Option<&dyn OrgDocuments>, org: &OrgId) -> Result<bool, Status> {
    let Some(documents) = documents else {
        return Ok(false);
    };
    let unavailable = || Status::unavailable("org document unavailable");
    let stored = documents.org_document(org).await.map_err(|err| {
        tracing::warn!(
            error = &err as &dyn std::error::Error,
            "org document read failed"
        );
        unavailable()
    })?;
    let Some(stored) = stored else {
        return Ok(false);
    };
    let document = OrgDocument::from_authored(&stored.document).map_err(|_| {
        tracing::warn!("stored org document does not decode");
        unavailable()
    })?;
    Ok(document.settings.traces.is_some())
}

/// The two read-only table RPCs.
pub struct TableReads {
    catalog: Arc<dyn TableCatalog>,
    resolver: LabelResolver,
    serving: Option<Arc<dyn TableServing>>,
    deployment: Deployment,
    /// `Some` when `STAIR_FILES` is on: the orgs whose files step last succeeded (PD5).
    files: Option<Arc<FilesReady>>,
    /// What the execution log's entry is read from (P21.1).
    log_source: Option<LogSource>,
}

impl TableReads {
    /// The width of the published key of an Operational row; a Lake row has none to warn about.
    async fn key_columns(&self, org: &OrgId, row: &TableListing) -> Result<u32, Status> {
        if row.kind != TableKind::Operational {
            return Ok(0);
        }
        let found = self
            .catalog
            .table(org, row.table_id, TableSelection::Published)
            .await
            .map_err(read_status)?;
        let TableLookup::Published(table) = found else {
            return Err(Status::internal("published table is defective"));
        };
        let Some(Ok(schema)) = &table.schema else {
            return Err(Status::internal("published table is defective"));
        };
        Ok(u32::try_from(schema.table.key.len()).unwrap_or(u32::MAX))
    }

    /// The table as it was at definition version `held`, which the serving record still holds
    /// (D-RW28 rule 5). A live table's version row and definition version move together.
    async fn table_at(&self, org: &OrgId, lr: TableId, held: i64) -> Result<StairTable, Status> {
        let defective = || {
            tracing::error!(held, "serving spec names no readable table version");
            Status::internal("published table is defective")
        };
        let version = u32::try_from(held)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(defective)?;
        let at = TableSelection::Version(Version(version));
        match self.catalog.table(org, lr, at).await.map_err(read_status)? {
            TableLookup::Published(table) if table.definition.version.0 == version => Ok(table),
            _ => Err(defective()),
        }
    }

    /// The listed revision: the served one, which is behind the published one while a barrier
    /// is open (D-RW28 rule 5).
    async fn schema_revision(&self, org: &OrgId, row: &TableListing) -> Result<u64, Status> {
        let held = match &self.serving {
            Some(serving) => {
                serving
                    .barrier(org, row.table_id, row.definition_version)
                    .await
            }
            None => None,
        };
        let revision = match held {
            Some(held) => self
                .table_at(org, row.table_id, held)
                .await?
                .schema_version
                .ok_or_else(|| Status::internal("published table is defective"))?,
            None => row.schema_version,
        };
        Ok(u64::from(revision.0.get()))
    }

    /// Reads over `catalog`; `serving` is `None` until a source exists.
    #[must_use]
    pub(crate) fn new(
        catalog: Arc<dyn TableCatalog>,
        serving: Option<Arc<dyn TableServing>>,
        deployment: Deployment,
    ) -> Self {
        Self {
            resolver: LabelResolver::new(Arc::clone(&catalog)),
            catalog,
            serving,
            deployment,
            files: None,
            log_source: None,
        }
    }

    /// Serves the execution log's entry from the pipelines in `jobs` (P21.1 PD2), with the
    /// tracing switch of the org's document in `documents` (P21.3 PD13).
    #[must_use]
    pub(crate) fn with_run_log(
        mut self,
        jobs: Arc<dyn JobSpecStore>,
        documents: Option<Arc<dyn OrgDocuments>>,
        lake_engine: bool,
    ) -> Self {
        self.log_source = Some(LogSource {
            jobs,
            documents,
            lake_engine,
        });
        self
    }

    /// Serves the synthetic `files` entry for every org in `ready` (Phase 15 PD4, PD5).
    #[must_use]
    pub(crate) fn with_files(mut self, ready: Arc<FilesReady>) -> Self {
        self.files = Some(ready);
        self
    }

    /// What is known of `org`'s files tables; `None` when files are off.
    fn files_check(&self, org: &OrgId) -> Option<FilesCheck> {
        self.files.as_ref().map(|files| files.check(org))
    }

    /// The files entry for `org`, when files are on and the org's step succeeded.
    fn files_ready(&self, org: &OrgId) -> bool {
        self.files_check(org) == Some(FilesCheck::Ready)
    }

    /// `GetStairTable`: name to `table_id` through NAMES, then the published row.
    ///
    /// # Errors
    ///
    /// `NOT_FOUND` for an unknown, unpublished or retired table; `INTERNAL` for a defective row;
    /// `UNAVAILABLE` for the files entry of an org whose files step has not answered yet.
    pub async fn get(
        &self,
        req: pb::GetStairTableRequest,
    ) -> Result<pb::GetStairTableResponse, Status> {
        let org = org_of(&req.org_id)?;
        let label = TableLabel::parse(&req.table)
            .map_err(|_| Status::invalid_argument("table is not a valid name"))?;
        // Files off, a refused step, or an org that gets no step falls through to NAMES: a dark
        // instance answers exactly as before (D2).
        if label.as_str() == FILES_LABEL {
            match self.files_check(&org) {
                Some(FilesCheck::Ready) => {
                    return Ok(answer(pb::get_stair_table_response::Answer::Table(
                        files::wire(&org),
                    )));
                }
                // A new leader has not looked yet, so the caller keeps its copy (P13.11 D13).
                Some(FilesCheck::Unchecked) if self.provisioned(&org).await => {
                    return Err(Status::unavailable("files are not checked yet"));
                }
                Some(FilesCheck::Unchecked | FilesCheck::Refused) | None => {}
            }
        }
        // The log has no NAMES label and no catalog row (P21.1 PD1).
        if label.as_str() == stair_runlog::LABEL {
            let Some(source) = &self.log_source else {
                return Err(not_found());
            };
            let doc = source.jobs.namespace(Namespace::Org(org.clone())).await;
            let traces = traces_on(source.documents.as_deref(), &org).await?;
            let table = run_log::wire(
                &org,
                doc.as_deref(),
                source.lake_engine,
                self.deployment,
                traces,
            )?;
            return Ok(answer(pb::get_stair_table_response::Answer::Table(table)));
        }
        let key = LabelKey::relation(&SchemaLabel::public(), &label);
        let named = self.resolver.lr_of(&org, &key).await.map_err(read_status)?;
        let Some((lr, LrKind::Table)) = named else {
            return match named {
                None => self.view_get(&org, label.as_str()).await,
                Some(_) => Err(not_found()),
            };
        };
        let found = self
            .catalog
            .table(&org, lr, TableSelection::Published)
            .await
            .map_err(read_status)?;

        // Eligibility first: a cached answer is renewed only for a table that is still eligible.
        let Some(serving) = &self.serving else {
            return Err(Status::failed_precondition(
                "table serving source is not attached",
            ));
        };
        let (table, facts) = match found {
            TableLookup::Published(table) => {
                let facts = match serving.eligibility(&org, &table).await? {
                    Eligibility::Serve(facts) => facts,
                    Eligibility::NotYet => return Err(not_found()),
                    Eligibility::Refused(refusal) => {
                        return Err(Status::failed_precondition(format!(
                            "table unavailable: {refusal}"
                        )));
                    }
                };
                (table, facts)
            }
            TableLookup::Retired(table) => {
                let Some(facts) = serving.retired(&org, &table).await? else {
                    return Err(not_found());
                };
                (table, facts)
            }
            _ => return Err(not_found()),
        };
        let table = match facts.barrier {
            Some(held) => self.table_at(&org, lr, held).await?,
            None => table,
        };
        let stamp = stamp_of(&table, &facts);
        // The stamp of an open barrier equals the one from before the change, which would
        // renew a cached entry that does not know the barrier. So a barrier answers in full.
        if facts.barrier.is_none() && req.known.as_ref() == Some(&stamp) {
            return Ok(answer(pb::get_stair_table_response::Answer::NotModified(
                pb::NotModified {},
            )));
        }
        let reader_secret = catalog_secret_for(self.deployment, &lake_principals(&org).1)
            .map(|name| name.as_str().to_owned());
        let wire =
            describe(&table, stamp, facts, reader_secret).map_err(|defect| match defect {
                Undescribed::Refused(refusal) => {
                    Status::failed_precondition(format!("table unavailable: {refusal}"))
                }
                Undescribed::Defect(defect) => {
                    tracing::error!(defect, "published table does not describe");
                    Status::internal("published table is defective")
                }
            })?;
        Ok(answer(pb::get_stair_table_response::Answer::Table(wire)))
    }

    /// `ListStairTables`: published tables in label order; never skips a defective row.
    ///
    /// # Errors
    ///
    /// `NOT_FOUND` for an org the controller has never seen: no `Provision` pipeline and no
    /// table row (D-CT69). `INTERNAL` when a published row is defective; `UNAVAILABLE` when
    /// the catalog is.
    pub async fn list(
        &self,
        req: pb::ListStairTablesRequest,
    ) -> Result<pb::ListStairTablesResponse, Status> {
        let org = org_of(&req.org_id)?;
        let page = ListPage {
            offset: usize::try_from(req.offset).unwrap_or(usize::MAX),
            limit: usize::try_from(req.limit).unwrap_or(usize::MAX),
        };
        // D-BI9: declared tables in label order, then views by name, one page over both.
        let declared = ListPage {
            offset: 0,
            limit: usize::MAX,
        };
        let rows = self
            .catalog
            .list(&org, declared)
            .await
            .map_err(read_status)?;
        let views = match &self.serving {
            Some(serving) => serving.views(&org).await?,
            None => Vec::new(),
        };
        let files = self.files_ready(&org).then(|| pb::StairTableSummary {
            name: FILES_LABEL.to_owned(),
            kind: kind_name(TableKind::Operational).to_owned(),
            schema_revision: 0,
            table_id: files::table_id(&org).to_vec(),
            key_columns: 1,
        });
        if rows.is_empty() && views.is_empty() && files.is_none() && !self.seen(&org).await? {
            return Err(Status::not_found("org is unknown to the controller"));
        }
        let mut declared = Vec::with_capacity(rows.len());
        for row in rows {
            declared.push(pb::StairTableSummary {
                key_columns: self.key_columns(&org, &row).await?,
                schema_revision: self.schema_revision(&org, &row).await?,
                name: row.label,
                kind: kind_name(row.kind).to_owned(),
                table_id: row.table_id.0.as_bytes().to_vec(),
            });
        }
        let appended = views.into_iter().map(|view| pb::StairTableSummary {
            table_id: view::table_id(&org, &view::fold(&view.name)).to_vec(),
            name: view.name,
            kind: kind_name(TableKind::Lake).to_owned(),
            schema_revision: 0,
            key_columns: 0,
        });
        let tables = declared
            .into_iter()
            .chain(appended)
            .chain(files)
            .skip(page.offset)
            .take(page.limit)
            .collect();
        Ok(pb::ListStairTablesResponse { tables })
    }
}

impl TableReads {
    /// A name NAMES does not know may be a materialized view. The answer is always the full table:
    /// the stamp is fixed, so it cannot tell an edit apart (PD5).
    async fn view_get(
        &self,
        org: &OrgId,
        folded: &str,
    ) -> Result<pb::GetStairTableResponse, Status> {
        let Some(serving) = &self.serving else {
            return Err(not_found());
        };
        let Some(view) = serving.view(org, folded).await? else {
            return Err(not_found());
        };
        let served = facts(org, None, None, false, None);
        let reader_secret = catalog_secret_for(self.deployment, &lake_principals(org).1)
            .map(|name| name.as_str().to_owned());
        Ok(answer(pb::get_stair_table_response::Answer::Table(
            view::wire(org, &view, served, reader_secret),
        )))
    }

    /// An org is seen once the catalog holds a `Provision` pipeline or a table label for it.
    /// `OrgExists` (LR4): whether `ListStairTables` would know `org`, without listing its
    /// tables. The provisioned check and the files flag are in memory; only an org with neither
    /// costs one label query. Nothing is cached, so a dropped org is unknown on the next call.
    ///
    /// # Errors
    ///
    /// `INVALID_ARGUMENT` for an empty org; `INTERNAL` when the label read fails.
    pub async fn exists(&self, req: pb::OrgExistsRequest) -> Result<pb::OrgExistsResponse, Status> {
        let org = org_of(&req.org_id)?;
        let exists = self.files_ready(&org) || self.seen(&org).await?;
        Ok(pb::OrgExistsResponse { exists })
    }

    /// Whether `org` has a `Provision` pipeline, which is what gets it a files step.
    async fn provisioned(&self, org: &OrgId) -> bool {
        match &self.serving {
            Some(serving) => serving.provisioned(org).await,
            None => false,
        }
    }

    async fn seen(&self, org: &OrgId) -> Result<bool, Status> {
        if self.provisioned(org).await {
            return Ok(true);
        }
        let labels = self.catalog.org_labels(org).await.map_err(read_status)?;
        Ok(!labels.is_empty())
    }
}

fn answer(answer: pb::get_stair_table_response::Answer) -> pb::GetStairTableResponse {
    pb::GetStairTableResponse {
        answer: Some(answer),
    }
}

fn org_of(id: &str) -> Result<OrgId, Status> {
    if id.is_empty() {
        return Err(Status::invalid_argument("org_id is required"));
    }
    Ok(OrgId::new(id.to_owned()))
}

/// One absence convention: unknown, unpublished, retired and another org's table.
fn not_found() -> Status {
    Status::not_found("no published table with that name")
}

/// A failed catalog read is never passed on verbatim (it may carry SQL or hosts).
fn read_status(err: TableReadError) -> Status {
    match err {
        TableReadError::Fenced => Status::unavailable("catalog ownership lost"),
        TableReadError::Unknown(_) => Status::unavailable("catalog read failed"),
        TableReadError::Decode(defect) => {
            tracing::error!(defect, "table catalog row is defective");
            Status::internal("catalog row is defective")
        }
    }
}

fn kind_name(kind: TableKind) -> &'static str {
    match kind {
        TableKind::Operational => "operational",
        TableKind::Lake => "lake",
        TableKind::Unspecified => "unspecified",
    }
}

/// `catalog_revision` is the version row number: it moves on every published
/// version of this table. Revisions are per-namespace, never global (model.rs).
fn stamp_of(table: &StairTable, facts: &ServingFacts) -> pb::StairTableStamp {
    pb::StairTableStamp {
        table_id: table.identity.table_id.0.as_bytes().to_vec(),
        definition_version: u64::from(table.definition.version.0.get()),
        catalog_revision: u64::from(table.version.0.get()),
        synced: facts.synced,
        mirrored: facts.mirror.is_some(),
    }
}

/// Why a published table cannot be described: a refused Lake schema is the
/// caller's `FAILED_PRECONDITION`, anything else is a defective row.
enum Undescribed {
    Refused(LayoutRefusal),
    Defect(&'static str),
}

impl From<&'static str> for Undescribed {
    fn from(defect: &'static str) -> Self {
        Self::Defect(defect)
    }
}

fn describe(
    table: &StairTable,
    stamp: pb::StairTableStamp,
    facts: ServingFacts,
    reader_secret: Option<String>,
) -> Result<pb::StairTable, Undescribed> {
    let revision = table.schema_version.ok_or("no schema version")?;
    let schema = match &table.schema {
        Some(Ok(schema)) => schema,
        _ => return Err("schema payload is unreadable".into()),
    };
    let live: Vec<&FrozenColumn> = schema
        .columns
        .iter()
        .filter(|c| c.dropped_in.is_none())
        .collect();
    let name_of = |id: &ColumnId| {
        live.iter()
            .find(|c| c.id == *id)
            .map(|c| c.name.0.clone())
            .ok_or("key column is not a live column")
    };
    let key = schema
        .table
        .key
        .iter()
        .map(name_of)
        .collect::<Result<Vec<_>, _>>()?;
    let kind = TableKind::try_from(table.body.kind).map_err(|_| "unknown kind")?;
    let physical = table.body.physical.as_ref().ok_or("no physical")?;
    let shape = match (kind, physical) {
        (TableKind::Operational, Physical::Relation(relation)) => {
            pb::stair_table::Shape::Operational(pb::OperationalShape {
                relation: Some(relation_ref(relation)),
                mirror: facts.mirror.as_ref().map(|mirror| pb::LakeTableRef {
                    namespace: mirror.namespace.clone(),
                    table: mirror.table.clone(),
                }),
                synced: facts.synced,
            })
        }
        (TableKind::Lake, Physical::Stream(stream)) => {
            pb::stair_table::Shape::Lake(pb::LakeShape {
                producer: producer_name(table.body.producer).to_owned(),
                table: Some({
                    let table = facts.lake_table.as_ref().ok_or("no lake table")?;
                    pb::LakeTableRef {
                        namespace: table.namespace.clone(),
                        table: table.table.clone(),
                    }
                }),
                stream: stream.clone(),
                sink_writer: facts.sink_writer.clone(),
                layout: Some(layout_wire(
                    lake_layout(schema).map_err(Undescribed::Refused)?,
                )),
            })
        }
        _ => return Err("kind and physical disagree".into()),
    };
    Ok(pb::StairTable {
        table_id: stamp.table_id,
        physical: physical_name(physical),
        definition_version: stamp.definition_version,
        schema_revision: u64::from(revision.0.get()),
        columns: live
            .iter()
            .map(|c| pb::StairTableColumn {
                id: c.id.0,
                name: c.name.0.clone(),
                data_type: type_name(c.ty).to_owned(),
                nullable: c.nullable,
            })
            .collect(),
        key,
        write_mode: match schema.table.class {
            RowClass::Append => "append_only",
            RowClass::Keyed => "upsert",
        }
        .to_owned(),
        barrier_open: facts.barrier.is_some(),
        read_only: facts.read_only,
        reader_secret,
        catalog_revision: stamp.catalog_revision,
        org_db_secret_ref: facts.org_db_secret_ref,
        shape: Some(shape),
        engine_owned: false,
        traces: false,
    })
}

fn relation_ref(relation: &PgRelation) -> pb::PgRelationRef {
    pb::PgRelationRef {
        schema: relation.schema.clone(),
        table: relation.table.clone(),
    }
}

/// The canonical encoding of the body's `physical` field (U-9): it changes on a
/// repoint and not on an alter.
fn physical_name(physical: &Physical) -> String {
    match physical {
        Physical::Relation(r) => format!("relation:{}.{}", r.schema, r.table),
        Physical::Stream(s) => format!("stream:{s}"),
    }
}

fn producer_name(producer: i32) -> &'static str {
    use stair_catalog::LakeProducer;
    match LakeProducer::try_from(producer) {
        Ok(LakeProducer::Parse) => "parse",
        Ok(LakeProducer::KafkaTopic) => "kafka_topic",
        Ok(LakeProducer::Batch) => "batch",
        _ => "unspecified",
    }
}

fn type_name(ty: FrozenType) -> &'static str {
    match ty {
        FrozenType::Integer => "integer",
        FrozenType::Bigint => "bigint",
        FrozenType::DoublePrecision => "double precision",
        FrozenType::Text => "text",
        FrozenType::Varchar => "varchar",
        FrozenType::Boolean => "boolean",
        FrozenType::Date => "date",
        FrozenType::Timestamp => "timestamp",
        FrozenType::Timestamptz => "timestamptz",
        FrozenType::Interval => "interval",
        FrozenType::Bytea => "bytea",
        FrozenType::Jsonb => "jsonb",
    }
}

/// The validated layout in its wire field: the client rebuilds it through
/// `LakeLayout::new`.
fn layout_wire(layout: LakeLayout) -> pb::LakeLayoutWire {
    let spec = LayoutSpec::from(layout);
    pb::LakeLayoutWire {
        revision: spec.revision.get(),
        columns: spec
            .columns
            .iter()
            .map(|c| pb::LakeColumnWire {
                id: c.id.get(),
                ty: lake_column_name(c.ty).to_owned(),
                nullable: c.nullable,
                added_in: c.added_in.get(),
                dropped_in: c.dropped_in.map(Revision::get),
            })
            .collect(),
        key: spec.key.iter().map(|c| c.get()).collect(),
        record_id_inputs: spec.record_id_inputs.iter().map(|c| c.get()).collect(),
    }
}

fn lake_column_name(ty: LakeType) -> &'static str {
    match ty {
        LakeType::Integer => type_name(FrozenType::Integer),
        LakeType::Bigint => type_name(FrozenType::Bigint),
        LakeType::DoublePrecision => type_name(FrozenType::DoublePrecision),
        LakeType::Boolean => type_name(FrozenType::Boolean),
        LakeType::Timestamp => type_name(FrozenType::Timestamp),
        LakeType::Timestamptz => type_name(FrozenType::Timestamptz),
        LakeType::Varchar => type_name(FrozenType::Varchar),
        LakeType::Text => type_name(FrozenType::Text),
        LakeType::Bytea => type_name(FrozenType::Bytea),
    }
}
