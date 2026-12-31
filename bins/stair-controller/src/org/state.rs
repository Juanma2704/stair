// SPDX-License-Identifier: Apache-2.0
//! `GetOrgState` and `ListOrgs` (P12.34 D-OC8, PD13, PD14): the live state of an org's
//! objects. Rows come from the catalog, the snapshot and the org database; the stored
//! document only names objects (OC-L7). Writes nothing (OC-L6). A synced table also has a row
//! of kind `synced_table`, from its row in the org database (P12.48 ST14).

use std::collections::BTreeMap;

use stair_bridge::schedule::{Slot, SlotKey};
use stair_bridge::synced::{Owner, Phase, StoreCounts, SyncedRow};
use stair_catalog::{
    AppRecord, DesiredState, LabelSlot, LabelState, Namespace, OrgId, OrgRecord, ProvisionPhase,
    RuntimeKey, TableId, TableLookup, TableSelection, TableState,
};
use stair_control::pb::org::{
    GetOrgStateResponse, ListOrgsResponse, OrgSummary, SetOrgAppRequest, SetOrgAppResponse,
    StateRow,
};
use stair_org::kinds::{self, Kind};
use tonic::Status;
use uuid::Uuid;

use super::create::{MAX_LISTED, NO_RECORDS};
use super::ids::PipelineIds;
use super::plan::{SYNCED_TABLE, parse_stored};
use super::resolve;
use super::service::{LakeWave, StairOrgService, document_status, provenance, require_org_id};
use super::synced::{Counted, StoreAsk, has_row};
use crate::table::view::fold;

const NO_ORG_DATABASE: &str = "no org database";

/// Every object of `org`, sorted by kind then name. Each source that cannot be read becomes an
/// `unknown` row with the reason, never an omitted row.
pub(super) async fn run_state(
    service: &StairOrgService,
    org: &OrgId,
) -> Result<GetOrgStateResponse, Status> {
    let snapshot = service.jobs.snapshot().await;
    let stored = service
        .documents
        .org_document(org)
        .await
        .map_err(document_status)?;
    let has_pipelines = snapshot
        .namespace(&Namespace::Org(org.clone()))
        .is_some_and(|doc| !doc.pipelines.is_empty());
    if !has_pipelines && stored.is_none() {
        return Err(Status::not_found(format!(
            "org `{}` has no pipelines and no stored document",
            org.as_str()
        )));
    }
    let declared = match &stored {
        Some(stored) => Some(parse_stored(&stored.document)?),
        None => None,
    };
    let mut rows = pipeline_rows(&snapshot, org);
    let tables = table_rows(service.lake.as_deref(), org).await;
    if declared.as_ref().is_some_and(names_from) || has_row(&snapshot, org) {
        let synced =
            synced_table_rows(service.lake.as_deref(), org, declared.as_ref(), &tables).await;
        rows.extend(synced);
    }
    rows.extend(tables);
    rows.extend(function_rows(service.lake.as_deref(), org, declared.as_ref()).await);
    rows.extend(owner_rows(&snapshot, org, declared.as_ref()));
    note_waiting(service.lake.as_deref(), org, &mut rows).await;
    rows.sort_by(|a, b| (&a.kind, &a.name).cmp(&(&b.kind, &b.name)));
    Ok(GetOrgStateResponse { rows })
}

/// Every stored org and its revision token. With `organization` or `creator`, the live records
/// that match, with no revision.
pub(super) async fn run_list(
    service: &StairOrgService,
    organization: &str,
    creator: &str,
) -> Result<ListOrgsResponse, Status> {
    let records = service.records.as_ref();
    if !organization.is_empty() || !creator.is_empty() {
        let records = records.ok_or_else(|| Status::failed_precondition(NO_RECORDS))?;
        let matching = match (organization, creator) {
            (organization, "") => records.by_organization(organization, MAX_LISTED).await,
            ("", creator) => records.by_creator(creator, MAX_LISTED).await,
            _ => {
                return Err(Status::invalid_argument(
                    "organization and creator cannot both be set",
                ));
            }
        };
        let (rows, total) = matching.map_err(document_status)?;
        return Ok(ListOrgsResponse {
            orgs: rows
                .into_iter()
                .map(|record| summary(record, String::new()))
                .collect(),
            total,
        });
    }
    let stored = service
        .documents
        .list_org_documents()
        .await
        .map_err(document_status)?;
    let mut by_org: BTreeMap<String, OrgRecord> = match records {
        Some(records) => records
            .all()
            .await
            .map_err(document_status)?
            .into_iter()
            .map(|record| (record.org.as_str().to_owned(), record))
            .collect(),
        None => BTreeMap::new(),
    };
    Ok(ListOrgsResponse {
        orgs: stored
            .into_iter()
            .map(|(org, revision)| match by_org.remove(org.as_str()) {
                Some(record) => summary(record, revision),
                None => OrgSummary {
                    org_id: org.as_str().to_owned(),
                    revision,
                    ..OrgSummary::default()
                },
            })
            .collect(),
        total: 0,
    })
}

fn summary(record: OrgRecord, revision: String) -> OrgSummary {
    let (app, production) = record
        .app
        .map_or((String::new(), false), |app| (app.app, app.production));
    OrgSummary {
        org_id: record.org.as_str().to_owned(),
        revision,
        creator: record.creator,
        name: record.name,
        organization: record.organization.unwrap_or_default(),
        app,
        production,
    }
}

/// `SetOrgApp` (P19.3 AM-6, PD15): writes the record's `app`, `production` and `runtime`. An
/// org with no stored document is `NOT_FOUND`; an empty `app` is `INVALID_ARGUMENT`.
pub(super) async fn run_set_app(
    service: &StairOrgService,
    req: SetOrgAppRequest,
) -> Result<SetOrgAppResponse, Status> {
    let org = OrgId::new(require_org_id(&req.org_id)?);
    provenance(&req.by)?;
    if req.app.is_empty() {
        return Err(Status::invalid_argument("app is required"));
    }
    let records = service
        .records
        .as_ref()
        .ok_or_else(|| Status::failed_precondition(NO_RECORDS))?;
    let stored = service
        .documents
        .org_document(&org)
        .await
        .map_err(document_status)?;
    if stored.is_none() {
        return Err(Status::not_found(format!(
            "org `{}` has no stored document",
            org.as_str()
        )));
    }
    let key_id = match req.runtime_key_id.as_str() {
        "" => None,
        id => Some(
            Uuid::parse_str(id)
                .map_err(|_| Status::invalid_argument("runtime_key_id is not a key id"))?,
        ),
    };
    let app = AppRecord {
        app: req.app,
        production: req.production,
        runtime: (!req.runtime.is_empty()).then_some(RuntimeKey {
            principal: req.runtime,
            key_id,
        }),
    };
    records.set_app(&org, &app).await.map_err(document_status)?;
    Ok(SetOrgAppResponse {})
}

fn row(kind: &str, name: &str, state: &str, detail: &str) -> StateRow {
    StateRow {
        kind: kind.to_owned(),
        name: name.to_owned(),
        state: state.to_owned(),
        detail: detail.to_owned(),
        table_id: String::new(),
    }
}

fn unknown(kind: &str, name: &str, reason: &str) -> StateRow {
    row(kind, name, "unknown", reason)
}

fn pipeline_rows(snapshot: &DesiredState, org: &OrgId) -> Vec<StateRow> {
    snapshot
        .namespace(&Namespace::Org(org.clone()))
        .into_iter()
        .flat_map(|doc| doc.pipelines.values())
        .map(|pipeline| {
            row(
                "pipeline",
                &pipeline.pipeline_id.get().to_string(),
                pipeline.phase.as_str(),
                pipeline.kind.as_str(),
            )
        })
        .collect()
}

/// Tables, from the org's public labels and each label's catalog state.
async fn table_rows(lake: Option<&LakeWave>, org: &OrgId) -> Vec<StateRow> {
    let Some(lake) = lake else {
        return vec![unknown("table", "", NO_ORG_DATABASE)];
    };
    let labels = match lake.catalog.org_labels(org).await {
        Ok(labels) => labels,
        Err(err) => return vec![unknown("table", "", &err.to_string())],
    };
    let mut rows = Vec::new();
    for label in labels
        .into_iter()
        .filter(|label| is_public_relation(&label.slot))
    {
        rows.push(table_row(lake, org, &label.slot, label.state).await);
    }
    rows
}

async fn table_row(lake: &LakeWave, org: &OrgId, slot: &LabelSlot, state: LabelState) -> StateRow {
    let name = slot.label.as_str();
    let table_id = match state {
        LabelState::Live { table_id, .. } => table_id,
        LabelState::Reserved { .. } => return row("table", name, "pending", "reserved"),
    };
    let id = table_id.0.to_string();
    let with_id = |row: StateRow| StateRow {
        table_id: id.clone(),
        ..row
    };
    match lake
        .catalog
        .table(org, table_id, TableSelection::Published)
        .await
    {
        Ok(TableLookup::Published(table)) => {
            let detail = match table.schema_version {
                Some(version) => format!("{id} schema {}", version.0),
                None => id.clone(),
            };
            with_id(row(
                "table",
                name,
                table_state_word(table.identity.state),
                &detail,
            ))
        }
        Ok(TableLookup::Retired(_)) => with_id(row("table", name, "retired", &id)),
        Ok(TableLookup::Unpublished(identity)) => {
            with_id(row("table", name, table_state_word(identity.state), &id))
        }
        Ok(_) => unknown("table", name, "label names no table of this org"),
        Err(err) => unknown("table", name, &err.to_string()),
    }
}

/// Whether a table of the stored document has `from`.
fn names_from(declared: &serde_json::Value) -> bool {
    declared["tables"]
        .as_object()
        .is_some_and(|tables| tables.values().any(|table| table.get("from").is_some()))
}

/// One row for each table with a row in the org database (ST14). The row says how far an apply
/// has come, and the document of the org database says the view (PD15). A table that no apply
/// has made synced yet is not in that document, so its view comes from the stored one.
async fn synced_table_rows(
    lake: Option<&LakeWave>,
    org: &OrgId,
    declared: Option<&serde_json::Value>,
    tables: &[StateRow],
) -> Vec<StateRow> {
    let unread = |reason: &str| vec![unknown(SYNCED_TABLE, "", reason)];
    let Some(lake) = lake else {
        return unread(NO_ORG_DATABASE);
    };
    let held = match (lake.held)(org, Vec::new()).await {
        Ok(held) => held,
        Err(reason) => return unread(&reason),
    };
    // A retired table has no row here: its sync has stopped.
    let live: BTreeMap<&str, &str> = tables
        .iter()
        .filter(|row| row.state == table_state_word(TableState::Live))
        .map(|row| (row.table_id.as_str(), row.name.as_str()))
        .collect();
    let view_of = |name: &str| {
        let name = fold(name);
        let held = held.synced.iter().find(|table| fold(&table.table) == name);
        held.map(|table| table.view.as_str())
            .or_else(|| {
                declared?["tables"]
                    .as_object()?
                    .iter()
                    .find(|(label, _)| fold(label) == name)?
                    .1["from"]
                    .as_str()
            })
            .map(|view| format!("view `{view}`"))
            .unwrap_or_default()
    };

    let mut rows = Vec::new();
    let mut counted: Vec<(TableId, &str, &SyncedRow)> = Vec::new();
    for (&id, synced) in &held.rows {
        let Some(&name) = live.get(id.0.to_string().as_str()) else {
            continue;
        };
        match synced.phase {
            Phase::Marking | Phase::Ready => {
                rows.push(row(SYNCED_TABLE, name, "adding", &view_of(name)));
            }
            Phase::Leaving => rows.push(row(SYNCED_TABLE, name, "removing", "")),
            Phase::Live => counted.push((id, name, synced)),
        }
    }
    if counted.is_empty() {
        return rows;
    }
    let asks = counted
        .iter()
        .map(|&(table, ..)| StoreAsk {
            table,
            moves: Vec::new(),
            rows: false,
        })
        .collect();
    let reads = (lake.stores)(org, asks).await;
    for (id, name, synced) in counted {
        let counts = match &reads {
            Ok(reads) => reads.get(&id).map(|read| &read.counts),
            Err(reason) => {
                rows.push(unknown(SYNCED_TABLE, name, reason));
                continue;
            }
        };
        rows.push(match counts {
            Some(Counted::Read(counts)) => {
                let detail = live_detail(&view_of(name), synced, counts);
                row(SYNCED_TABLE, name, "live", &detail)
            }
            Some(Counted::Slow) => unknown(SYNCED_TABLE, name, "its store did not count in time"),
            Some(Counted::Gone) | None => unknown(SYNCED_TABLE, name, "it has no store"),
        });
    }
    rows
}

/// What a live synced table holds: the edits of each pipeline column, in stored order, and the
/// rows that apps created or deleted and that the view dropped.
fn live_detail(view: &str, synced: &SyncedRow, counts: &StoreCounts) -> String {
    let edits: Vec<String> = synced
        .columns
        .iter()
        .filter(|column| column.owner == Owner::Pipeline)
        .map(|column| {
            let edited = counts.edits.get(&column.id).copied().unwrap_or(0);
            format!("{} {edited}", column.name)
        })
        .collect();
    let mut parts = vec![view.to_owned()];
    if !edits.is_empty() {
        parts.push(format!("edits: {}", edits.join(", ")));
    }
    parts.push(format!("created rows {}", counts.created));
    parts.push(format!("deleted keys {}", counts.deleted));
    parts.push(format!("saved rows {}", counts.saved));
    parts.join("; ")
}

/// Functions: the names in the org database, and the declared names that are not there.
async fn function_rows(
    lake: Option<&LakeWave>,
    org: &OrgId,
    declared: Option<&serde_json::Value>,
) -> Vec<StateRow> {
    let Some(lake) = lake else {
        return vec![unknown("function", "", NO_ORG_DATABASE)];
    };
    let present = match (lake.inventory)(org).await {
        Ok(present) => present,
        Err(reason) => return vec![unknown("function", "", &reason)],
    };
    let mut names: Vec<String> = present.clone();
    if let Some(declared) = declared {
        for (kind, name) in kinds::entries(declared).into_keys() {
            if kind == Kind::Function && !names.contains(&name) {
                names.push(name);
            }
        }
    }
    names
        .iter()
        .map(|name| {
            if present.contains(name) {
                row("function", name, "live", "")
            } else {
                row(
                    "function",
                    name,
                    "missing",
                    "declared, not in the org database",
                )
            }
        })
        .collect()
}

/// P12.46 SA15: says what a pipeline waits for. Numbered rows are catalog pipelines.
async fn note_waiting(lake: Option<&LakeWave>, org: &OrgId, rows: &mut [StateRow]) {
    let declared = |row: &StateRow| row.kind == Kind::Pipeline.word() && row.state != "unknown";
    let Some(lake) = lake else {
        return;
    };
    // An org that never declared a pipeline is not asked.
    if !rows
        .iter()
        .any(|row| declared(row) && row.name.parse::<u32>().is_err())
    {
        return;
    }
    match (lake.slots)(org).await {
        Ok(slots) => add_waiting(rows, &slots),
        Err(reason) => {
            for row in rows.iter_mut().filter(|row| declared(row)) {
                if row.name.parse::<u32>().is_err() {
                    row.state = "unknown".to_owned();
                    row.detail = reason.clone();
                }
            }
        }
    }
}

fn add_waiting(rows: &mut [StateRow], slots: &[Slot]) {
    for slot in slots {
        let (SlotKey::Pipeline(name), Some(table)) = (&slot.key, &slot.waiting_for) else {
            continue;
        };
        let row = rows
            .iter_mut()
            .find(|row| row.kind == Kind::Pipeline.word() && row.name == *name);
        if let Some(row) = row {
            row.detail = format!("waiting_for {table}");
        }
    }
}

/// Every other declared entry: the phase of the pipeline that runs it.
fn owner_rows(
    snapshot: &DesiredState,
    org: &OrgId,
    declared: Option<&serde_json::Value>,
) -> Vec<StateRow> {
    let Some(declared) = declared else {
        return Vec::new();
    };
    let ids = match resolve(org.as_str(), snapshot) {
        Ok(ids) => ids,
        Err(err) => {
            let reason = err.to_string();
            return owned_entries(declared)
                .map(|(kind, name)| unknown(kind.word(), &name, &reason))
                .collect();
        }
    };
    owned_entries(declared)
        .map(|(kind, name)| {
            let phase = ids
                .and_then(|ids| owner_pipeline(kind, ids))
                .and_then(|id| pipeline_phase(snapshot, org, id));
            match phase {
                Some(ProvisionPhase::Ready) => row(kind.word(), &name, "live", ""),
                Some(phase) => row(kind.word(), &name, phase.as_str(), ""),
                None => row(kind.word(), &name, "missing", "no owning pipeline"),
            }
        })
        .collect()
}

/// The declared entries of the kinds an owning pipeline runs.
fn owned_entries(declared: &serde_json::Value) -> impl Iterator<Item = (Kind, String)> + '_ {
    kinds::entries(declared)
        .into_keys()
        .filter(|(kind, _)| owner_pipeline_kind(*kind))
}

fn owner_pipeline_kind(kind: Kind) -> bool {
    !matches!(kind, Kind::Function | Kind::Table)
}

/// The pipeline that runs an entry of `kind`: sources and stream workflows on the parse
/// pipeline, sinks on the sink pipeline, and schedules, pipelines and views on the Batch one.
fn owner_pipeline(kind: Kind, ids: PipelineIds) -> Option<u32> {
    match kind {
        Kind::Source | Kind::StreamWorkflow => Some(ids.parse),
        Kind::Sink => Some(ids.sink),
        Kind::Schedule | Kind::MaterializedView | Kind::Pipeline => Some(ids.batch),
        Kind::Function | Kind::Table => None,
    }
}

fn pipeline_phase(snapshot: &DesiredState, org: &OrgId, id: u32) -> Option<ProvisionPhase> {
    snapshot
        .namespace(&Namespace::Org(org.clone()))
        .into_iter()
        .flat_map(|doc| doc.pipelines.iter())
        .find(|(pipeline_id, _)| pipeline_id.get() == id)
        .map(|(_, pipeline)| pipeline.phase)
}

fn table_state_word(state: TableState) -> &'static str {
    match state {
        TableState::Pending => "pending",
        TableState::Live => "live",
        TableState::Retired => "retired",
        TableState::Abandoned => "abandoned",
    }
}

/// The public-relation namespace rule of `stair-catalog`'s listing (P7.15 L2 PD9).
fn is_public_relation(slot: &LabelSlot) -> bool {
    serde_json::from_str::<serde_json::Value>(&slot.namespace)
        .is_ok_and(|ns| ns["kind"] == "relations" && ns["schema"] == "public")
}
