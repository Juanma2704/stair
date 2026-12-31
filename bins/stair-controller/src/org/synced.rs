// SPDX-License-Identifier: Apache-2.0
//! Synced tables in the controller (P12.48). A document is resolved once, against what the
//! catalog and the org database hold (PD5, PD15). The transaction that changes the document
//! also stops, moves and starts them (E1), and each apply then takes down what has no `from`
//! any more (E2). And an apply waits in no lock queue (PD10): it gives its place to another
//! org, asks again, and at its deadline names what was held. Also what a document may not do
//! with a synced table: who may not read it (ST12), and what a deploy key may not change of
//! what fills it (ST9). And the one action of an org admin, which gives edits and rows back to
//! the pipeline (ST10).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use stair_bridge::provision::PgRelation;
use stair_bridge::schedule::{self, NewRun, RunCause, RunFilter, RunKind, RunStatus, Slot};
use stair_bridge::synced::{
    self, GiveBack, LockFor, Owner, Phase, StoreCounts, SyncColumn, SyncShape, SyncedRow,
    synced_rows,
};
use stair_bridge::{ColumnName, ObjectName, PgSchema, PgSession, RetryHint, WriteError};
use stair_catalog::{
    DesiredState, FrozenColumn, FrozenType, Namespace, OrgId, TableId, TableLookup, TableSelection,
    TaskSpec,
};
use stair_control::pb::org::{Change, GiveBackRequest, GiveBackResponse, GiveBackScope};
use stair_org::kinds::Kind;
use stair_org::names::TableLabel;
use stair_org::{
    BatchInput, BatchWork, ColumnEntry, ColumnOwner, ColumnType, MaterializedView, OrgDocument,
    Refresh, Resolved, StoredTable, SyncTarget, SyncedTable,
};
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::{Instant, sleep, timeout_at};
use tonic::Status;
use uuid::Uuid;

use super::deploy::{reads_of, refused, views_by_name};
use super::schedule::{ROWS_OF_SCHEDULES, rows_failed, unix_micros};
use super::service::{
    LakeWave, NO_ORG_DATABASE, OPAQUE_BACKEND, StairOrgService, org_pg_config, past_deadline,
    provenance, request_frame, require_org_id, unreleased_tables,
};
use crate::cdc::{TablePipeline, cdc_of};
use crate::column_types::{frozen, logical};
use crate::config::OrgDbAdmin;
use crate::names::storage::{operational_relation, org_database, org_roles};
use crate::provision::steps::full_identity;
use crate::provision::{DeclaredKind, DeclaredTable, OrgFailure, OrgPlan, live_columns};
use crate::table::view::fold;

/// What the org database holds of its synced tables.
#[derive(Debug, Clone, Default)]
pub(super) struct Held {
    /// The row of each table that has one.
    pub rows: BTreeMap<TableId, SyncedRow>,
    /// The columns that the relation of each asked table has now.
    pub relations: BTreeMap<TableId, BTreeSet<String>>,
    /// The asked tables whose relation has the replica identity that joining CDC gives it.
    pub full_identity: BTreeSet<TableId>,
    /// The synced tables of the document that the org database holds, from its slots (PD15).
    pub synced: Vec<SyncedTable>,
    /// The views of that document.
    pub views: Vec<MaterializedView>,
}

/// Reads [`Held`] through the provisioning login, with the relations of `tables`. A read only.
pub(super) async fn read_held(
    pg: &OrgDbAdmin,
    org: &OrgId,
    tables: &[TableId],
) -> Result<Held, String> {
    const UNREADABLE: &str = "org database read failed";
    let config = org_pg_config(pg, org).map_err(|_| UNREADABLE.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| UNREADABLE.to_owned())?;
    let held = held_in(&mut session, tables).await;
    session.close().await;
    held.map_err(|_| UNREADABLE.to_owned())
}

async fn held_in(session: &mut PgSession, tables: &[TableId]) -> Result<Held, WriteError> {
    let rows = synced_rows(session)
        .await?
        .into_iter()
        .map(|(id, row)| (TableId(Uuid::from_bytes(id)), row))
        .collect();
    let mut relations = BTreeMap::new();
    let mut full = BTreeSet::new();
    for &table in tables {
        let relation = operational_relation(table);
        let columns = session
            .relation_columns(&relation.schema, &relation.table)
            .await?;
        let names = columns
            .into_iter()
            .flatten()
            .map(|column| column.name.as_str().to_owned())
            .collect();
        relations.insert(table, names);
        if full_identity(session, &relation.schema, &relation.table).await? {
            full.insert(table);
        }
    }
    let slots = match schedule::slots(session).await {
        // An org database that no apply has set up yet.
        Err(err) if err.sqlstate() == "42P01" => Vec::new(),
        found => found?,
    };
    let mut held = Held {
        rows,
        relations,
        full_identity: full,
        ..Held::default()
    };
    for slot in slots {
        if let Ok(BatchWork::Pipeline { views, synced, .. }) =
            serde_json::from_str(&slot.declaration)
        {
            held.views.extend(views);
            held.synced.extend(synced);
        }
    }
    Ok(held)
}

/// How long the plan and the state routes wait for one read of a store or of a table.
const COUNT_LIMIT_MS: u32 = 5_000;

/// What to read of one table for its plan or state row.
#[derive(Debug, Clone)]
pub(super) struct StoreAsk {
    pub table: TableId,
    /// The `(from, to)` column ids of the `moveEdits` lines whose two columns the store has.
    pub moves: Vec<(u32, u32)>,
    /// Ask whether the table holds a row.
    pub rows: bool,
}

/// What was read of one table. A number or an answer that did not come in time is missing.
#[derive(Debug, Clone)]
pub(super) struct StoreRead {
    pub counts: Counted,
    /// The edits that each asked line would move.
    pub movable: BTreeMap<(u32, u32), u64>,
    pub has_rows: Option<bool>,
}

/// What a store holds, as far as it could be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Counted {
    /// The table has no store.
    Gone,
    /// The count passed [`COUNT_LIMIT_MS`].
    Slow,
    Read(StoreCounts),
}

/// Reads [`StoreRead`] for each ask through the provisioning login. A read only.
pub(super) async fn read_stores(
    pg: &OrgDbAdmin,
    org: &OrgId,
    asks: &[StoreAsk],
) -> Result<BTreeMap<TableId, StoreRead>, String> {
    const UNREADABLE: &str = "org database read failed";
    let config = org_pg_config(pg, org).map_err(|_| UNREADABLE.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| UNREADABLE.to_owned())?;
    let reads = stores_in(&mut session, asks).await;
    session.close().await;
    reads.map_err(|_| UNREADABLE.to_owned())
}

async fn stores_in(
    session: &mut PgSession,
    asks: &[StoreAsk],
) -> Result<BTreeMap<TableId, StoreRead>, WriteError> {
    session
        .execute(&format!("SET statement_timeout = {COUNT_LIMIT_MS}"))
        .await?;
    let mut reads = BTreeMap::new();
    for ask in asks {
        let id = ask.table.0.into_bytes();
        let counts = match in_time(synced::counts(session, id).await) {
            Ok(counts) => counts.map_or(Counted::Slow, Counted::Read),
            Err(err) if err.sqlstate() == "42P01" => Counted::Gone,
            Err(err) => return Err(err),
        };
        let mut movable = BTreeMap::new();
        // A store that did not count is not asked again.
        if matches!(counts, Counted::Read(_)) {
            for &(from, to) in &ask.moves {
                let found = synced::movable_edits(session, id, from, to).await;
                if let Some(count) = in_time(found)? {
                    movable.insert((from, to), count);
                }
            }
        }
        let has_rows = if ask.rows {
            let relation = operational_relation(ask.table);
            let relation = PgRelation {
                schema: PgSchema::new(relation.schema)?,
                table: ObjectName::new(relation.table),
            };
            in_time(synced::has_rows(session, &relation).await)?
        } else {
            None
        };
        let read = StoreRead {
            counts,
            movable,
            has_rows,
        };
        reads.insert(ask.table, read);
    }
    Ok(reads)
}

/// `None` for a statement that passed its limit, or that waited for a lock past the server's.
fn in_time<T>(read: Result<T, WriteError>) -> Result<Option<T>, WriteError> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(err) if matches!(err.sqlstate(), "57014" | "55P03") => Ok(None),
        Err(err) => Err(err),
    }
}

/// `authored` with the full column list of each synced table, what the pipeline does with
/// each column, and what of the org database was read. The one call of `resolve` (PD5): every
/// later step reads its result.
///
/// The org database is read only when the org has a synced table, or had one, and only once
/// the org has pipelines, because nothing was provisioned before.
///
/// # Errors
///
/// `unavailable` when the catalog or the org database does not answer, and `invalid_argument`
/// for a refusal of ST1 or ST11.
pub(super) async fn resolve_document(
    lake: Option<&LakeWave>,
    org: &OrgId,
    authored: &OrgDocument,
    previous: Option<&OrgDocument>,
    catalog: &DesiredState,
    provisioned: bool,
) -> Result<(Resolved, Held), Status> {
    let mut stored = BTreeMap::new();
    let mut held = Held::default();
    let synced = has_from(authored);
    if let Some(lake) = lake
        && (synced || previous.is_some_and(has_from) || has_row(catalog, org))
    {
        let tables = if synced {
            catalog_tables(lake, org, authored).await?
        } else {
            Vec::new()
        };
        if provisioned {
            let ids = tables.iter().map(|table| table.id).collect();
            held = (lake.held)(org, ids).await.map_err(|reason| {
                tracing::warn!(reason, org = org.as_str(), "synced tables unreadable");
                Status::unavailable("org database did not answer for synced tables")
            })?;
        }
        for table in tables {
            let Some(columns) = table.columns else {
                continue;
            };
            let owners = held
                .rows
                .get(&table.id)
                .map(live_owners)
                .unwrap_or_default();
            let facts = StoredTable {
                columns,
                relation: held.relations.remove(&table.id).unwrap_or_default(),
                owners,
            };
            stored.insert(table.label, facts);
        }
    }
    let resolved = stair_org::resolve(authored, &stored)
        .map_err(|refusal| Status::invalid_argument(refusal.to_string()))?;
    Ok((resolved, held))
}

/// Refuses a document in which something needs a lake copy of a synced table, which it does not
/// have (ST1, ST12): a view that reads it, a pipeline that watches it, a sink that exports it.
///
/// # Errors
///
/// `invalid_argument` naming the reader and the table.
pub(super) fn reader_refusals(next: &OrgDocument) -> Result<(), Status> {
    let synced = from_by_table(next);
    if synced.is_empty() {
        return Ok(());
    }
    let is_synced = |table: &&String| synced.contains_key(table.as_str());
    let refusal = |reader: &str, name: &str, verb: &str, table: &str| {
        Status::invalid_argument(format!(
            "{reader} `{name}` cannot {verb} synced table `{table}`: synced tables have no lake \
             copy yet"
        ))
    };
    for view in &next.materialized_views {
        // A query that does not compile is refused by `check_batch_inputs`.
        let reads = reads_of(view).unwrap_or_default();
        if let Some(table) = reads.iter().find(is_synced) {
            return Err(refusal("materialized view", &view.name, "read", table));
        }
    }
    for pipeline in &next.pipelines {
        if let Refresh::OnChange { on_change } = &pipeline.refresh
            && let Some(table) = on_change.iter().find(is_synced)
        {
            return Err(refusal("pipeline", &pipeline.name, "watch", table));
        }
    }
    for (id, sink) in &next.sinks {
        if let Some(table) = sink.exports.iter().find(is_synced) {
            return Err(refusal("sink", id.as_str(), "export", table));
        }
    }
    Ok(())
}

/// The `refused` rows for what a deploy key changes of what fills a synced table (ST9), against
/// the catalog's document (PD15): each table whose `from` differs, then each view whose query or
/// columns differ and that feeds a synced table in either document.
pub(super) fn deploy_rows(next: &OrgDocument, stored: Option<&OrgDocument>) -> Vec<Change> {
    let before = stored.map(from_by_table).unwrap_or_default();
    let after = from_by_table(next);
    let tables: BTreeSet<&str> = before.keys().chain(after.keys()).copied().collect();
    let mut rows: Vec<Change> = tables
        .into_iter()
        .filter_map(|table| {
            let detail = match (before.get(table), after.get(table)) {
                (None, Some(new)) => {
                    format!("table `{table}` starts to show materialized view `{new}`")
                }
                (Some(old), None) => {
                    format!("table `{table}` stops showing materialized view `{old}`")
                }
                (Some(old), Some(new)) if old != new => {
                    format!("table `{table}` changes from materialized view `{old}` to `{new}`")
                }
                _ => return None,
            };
            Some(refused("table", table, detail))
        })
        .collect();
    // With no stored document, every synced table has its row above.
    let Some(stored) = stored else {
        return rows;
    };
    // Folded view name to the synced tables that it feeds, before or after this change.
    let mut fed: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
    let (old_views, new_views) = (
        views_by_name(&stored.materialized_views),
        views_by_name(&next.materialized_views),
    );
    for (views, synced) in [(&old_views, &before), (&new_views, &after)] {
        for (&table, &view) in synced {
            for feeder in feeding(views, view) {
                fed.entry(fold(feeder)).or_default().insert(table);
            }
        }
    }
    rows.extend(fed.into_iter().filter_map(|(folded, tables)| {
        let (old, new) = (old_views.get(&folded), new_views.get(&folded));
        if old.map(|view| (&view.query, &view.columns))
            == new.map(|view| (&view.query, &view.columns))
        {
            return None;
        }
        let name = &new.or(old)?.name;
        let tables: Vec<String> = tables.iter().map(|table| format!("`{table}`")).collect();
        let detail = format!(
            "a deploy key cannot change materialized view `{name}`, which feeds synced table {}",
            tables.join(", ")
        );
        Some(refused(Kind::MaterializedView.word(), name, detail))
    }));
    rows
}

/// The view that fills each synced table of `document`, by table label.
fn from_by_table(document: &OrgDocument) -> BTreeMap<&str, &str> {
    document
        .tables
        .iter()
        .filter_map(|(table, entry)| Some((table.as_str(), entry.from.as_deref()?)))
        .collect()
}

/// Every view of `views`, by folded name, that feeds `view`, itself included, by their SQL. A
/// query that does not compile may read any view.
pub(super) fn feeding<'a>(
    views: &BTreeMap<String, &'a MaterializedView>,
    view: &str,
) -> BTreeSet<&'a str> {
    let mut found = BTreeSet::new();
    let mut queue = vec![fold(view)];
    while let Some(name) = queue.pop() {
        if let Some(view) = views.get(&name)
            && found.insert(view.name.as_str())
        {
            match reads_of(view) {
                Some(reads) => queue.extend(reads),
                None => queue.extend(views.keys().cloned()),
            }
        }
    }
    found
}

fn has_from(document: &OrgDocument) -> bool {
    document.tables.values().any(|entry| entry.from.is_some())
}

/// Whether a table's catalog row says that the org database still has a row for it, as after
/// a removal of `from`.
pub(super) fn has_row(catalog: &DesiredState, org: &OrgId) -> bool {
    catalog
        .namespace(&Namespace::Org(org.clone()))
        .is_some_and(|doc| {
            doc.specs
                .values()
                .any(|spec| matches!(spec.body, TaskSpec::Operational { synced: true, .. }))
        })
}

/// The owners that a `live` row holds. Before that the document says them (PD15).
fn live_owners(row: &SyncedRow) -> BTreeMap<String, ColumnOwner> {
    if row.phase != Phase::Live {
        return BTreeMap::new();
    }
    row.columns
        .iter()
        .map(|column| {
            let owner = match column.owner {
                Owner::Key | Owner::Pipeline => ColumnOwner::Pipeline,
                Owner::Own => ColumnOwner::Own,
            };
            (column.name.clone(), owner)
        })
        .collect()
}

/// A table with `from` that the catalog already holds.
struct CatalogTable {
    /// As the document writes it.
    label: String,
    id: TableId,
    /// In stored order; `None` for a table that is not published.
    columns: Option<Vec<ColumnEntry>>,
}

/// The tables among those of `authored` that have `from` and that the catalog holds.
async fn catalog_tables(
    lake: &LakeWave,
    org: &OrgId,
    authored: &OrgDocument,
) -> Result<Vec<CatalogTable>, Status> {
    let mut found = Vec::new();
    for (folded, id) in unreleased_tables(lake, org).await? {
        let Some((label, _)) = authored
            .tables
            .iter()
            .find(|(label, entry)| entry.from.is_some() && label.eq_ignore_ascii_case(&folded))
        else {
            continue;
        };
        found.push(CatalogTable {
            label: label.clone(),
            id,
            // A retired label is refused by the admission that follows.
            columns: catalog_columns(lake, org, id).await?,
        });
    }
    Ok(found)
}

/// E5: a table that has or had a lake copy cannot take `from`, because the relay would then have
/// to let it go. Three facts say that it did: the relay's config names it, it has a lake copy of
/// some generation, or its relation has the replica identity that joining CDC gave it, which a
/// stopped apply may have left alone of the three.
///
/// # Errors
///
/// `failed_precondition` naming the table, and `unavailable` when the catalog does not answer.
pub(super) async fn lake_copy_refusal(
    lake: &LakeWave,
    org: &OrgId,
    next: &OrgDocument,
    catalog: &DesiredState,
    held: &Held,
) -> Result<(), Status> {
    let synced = from_by_table(next);
    if synced.is_empty() {
        return Ok(());
    }
    let namespace = catalog
        .namespace(&Namespace::Org(org.clone()))
        .map(Arc::as_ref);
    let config = namespace.and_then(cdc_of);
    for (folded, id) in unreleased_tables(lake, org).await? {
        let Some(label) = synced
            .keys()
            .find(|label| label.eq_ignore_ascii_case(&folded))
        else {
            continue;
        };
        let copied = held.full_identity.contains(&id)
            || config
                .as_ref()
                .is_some_and(|(_, config)| config.table(id).is_some())
            || namespace
                .and_then(|namespace| TablePipeline::of(namespace, id))
                .is_some_and(|pipeline| !pipeline.generations().is_empty());
        if copied {
            return Err(Status::failed_precondition(format!(
                "`{label}` has or had a lake copy, so it cannot take `from`; declare a new table"
            )));
        }
    }
    Ok(())
}

/// The columns of a published table, in stored order; `None` for any other table.
pub(super) async fn catalog_columns(
    lake: &LakeWave,
    org: &OrgId,
    id: TableId,
) -> Result<Option<Vec<ColumnEntry>>, Status> {
    let lookup = lake
        .catalog
        .table(org, id, TableSelection::Published)
        .await
        .map_err(|_| Status::unavailable("catalog unavailable"))?;
    let TableLookup::Published(table) = lookup else {
        return Ok(None);
    };
    let schema = table
        .schema
        .as_ref()
        .and_then(|schema| schema.as_ref().ok())
        .ok_or_else(|| Status::internal(OPAQUE_BACKEND))?;
    Ok(Some(
        live_columns(schema).into_iter().map(column_entry).collect(),
    ))
}

fn column_entry(column: &FrozenColumn) -> ColumnEntry {
    ColumnEntry {
        name: column.name.0.clone(),
        ty: column_type(column.ty),
        nullable: column.nullable,
    }
}

/// What the statements of a synced table need: what the document says of it, and where it is.
/// `None` for a target that names no schema, or a column type that no relation stores.
pub(super) fn sync_shape(table: &SyncedTable, target: &SyncTarget) -> Option<SyncShape> {
    let columns = target
        .columns
        .iter()
        .map(|(id, name, ty)| {
            let owner = if table.key.contains(name) {
                Owner::Key
            } else if table.own.contains(name) {
                Owner::Own
            } else {
                Owner::Pipeline
            };
            Some(SyncColumn {
                id: *id,
                name: ColumnName::new(name.clone()),
                ty: logical(frozen(*ty))?,
                owner,
                returned: table.refreshed.contains(name),
            })
        })
        .collect::<Option<_>>()?;
    Some(SyncShape {
        table_id: target.table_id,
        relation: PgRelation {
            schema: PgSchema::new(target.schema.clone()).ok()?,
            table: ObjectName::new(target.relation.clone()),
        },
        columns,
    })
}

/// A synced table that this document adds or changes, or whose `moveEdits` lines have edits
/// to move.
pub(super) struct Changed {
    /// The table's label, as the work of its pipeline writes it.
    pub table: String,
    shape: SyncShape,
    /// `(from, to)` column ids with edits to move.
    moves: Vec<(u32, u32)>,
}

impl Changed {
    /// Whether edits move, which restarts the table's pipeline though nothing else changed.
    pub(super) fn moves_edits(&self) -> bool {
        !self.moves.is_empty()
    }
}

/// The synced tables of `input` that `stored`, the slots of the document before, does not hold
/// as they are, in the order of their ids. In the transaction that holds the document row.
pub(super) async fn changed_tables(
    db: &mut PgSession,
    input: &BatchInput,
    stored: &[Slot],
) -> Result<Vec<Changed>, OrgFailure> {
    let before: Vec<SyncedTable> = stored
        .iter()
        .filter_map(|slot| serde_json::from_str::<BatchWork>(&slot.declaration).ok())
        .flat_map(synced_of)
        .collect();
    let mut changed = Vec::new();
    for table in input.work.iter().cloned().flat_map(synced_of) {
        let shape = input
            .synced
            .get(&table.table)
            .and_then(|target| sync_shape(&table, target))
            .ok_or_else(|| not_ready(&table.table, "it has no place to be written"))?;
        let mut moves = Vec::new();
        for (from, to) in &table.move_edits {
            let id = |name: &String| {
                let column = shape
                    .columns
                    .iter()
                    .find(|column| column.name.as_str() == name);
                column.map(|column| column.id)
            };
            let (Some(from), Some(to)) = (id(from), id(to)) else {
                return Err(not_ready(
                    &table.table,
                    "a moveEdits line names no column of it",
                ));
            };
            let found = synced::edits_to_move(db, &shape, from, to)
                .await
                .map_err(|err| failed(&shape, err))?;
            if found {
                moves.push((from, to));
            }
        }
        if !moves.is_empty() || !before.contains(&table) {
            changed.push(Changed {
                table: table.table,
                shape,
                moves,
            });
        }
    }
    changed.sort_by_key(|changed| changed.shape.table_id);
    Ok(changed)
}

fn synced_of(work: BatchWork) -> Vec<SyncedTable> {
    match work {
        BatchWork::Pipeline { synced, .. } => synced,
        BatchWork::Schedule(_) => Vec::new(),
    }
}

/// Turns `leaving` each `live` table that `input` no longer names, then moves the edits and
/// sets `live` each changed one. In the transaction that stores the document.
pub(super) async fn stop_and_go_live(
    db: &mut PgSession,
    input: &BatchInput,
    changed: &[Changed],
) -> Result<(), OrgFailure> {
    let named: BTreeSet<[u8; 16]> = input
        .synced
        .values()
        .map(|target| target.table_id)
        .collect();
    let rows = synced_rows(db)
        .await
        .map_err(|err| OrgFailure::of_locking(ROW_TABLE, err))?;
    for (table, row) in rows {
        if row.phase == Phase::Live && !named.contains(&table) {
            synced::stop(db, table)
                .await
                .map_err(|err| OrgFailure::of_locking(ROW_TABLE, err))?;
        }
    }
    for Changed {
        table,
        shape,
        moves,
    } in changed
    {
        if !moves.is_empty() {
            synced::lock(db, &shape.relation, LockFor::Rows)
                .await
                .map_err(|err| failed(shape, err))?;
        }
        for &(from, to) in moves {
            synced::move_edits(db, shape, from, to)
                .await
                .map_err(|err| failed(shape, err))?;
        }
        synced::go_live(db, shape).await.map_err(|err| {
            // A refusal of its own, with no SQLSTATE: the row is not ready with these columns.
            if err.sqlstate().is_empty() && err.retry_hint() == RetryHint::Permanent {
                not_ready(table, "its store is not set up for these columns")
            } else {
                failed(shape, err)
            }
        })?;
    }
    Ok(())
}

/// The object a failure on the rows of synced tables names.
const ROW_TABLE: &str = "synced tables";

fn failed(shape: &SyncShape, err: WriteError) -> OrgFailure {
    OrgFailure::of_locking(shape.relation.table.as_str(), err)
}

fn not_ready(table: &str, condition: &str) -> OrgFailure {
    OrgFailure::NotReady {
        table: table.to_owned(),
        condition: condition.to_owned(),
    }
}

/// E2: finishes the removal of `from`, or a stopped addition of it, for each declared table
/// with no `from` that has a row. The document has changed before, so no sync writes these
/// tables. Each table that is taken down goes into `taken`: its row is gone with its store, so
/// it may get a lake copy now. The caller holds the org's lock.
pub(super) async fn settle_synced(
    pg: &OrgDbAdmin,
    plan: &OrgPlan,
    until: std::time::Instant,
    taken: &mut BTreeSet<TableId>,
) -> Result<(), OrgFailure> {
    let plain: Vec<(&DeclaredTable, PgRelation)> = plan
        .tables
        .iter()
        .filter_map(|table| {
            let DeclaredKind::Operational {
                relation,
                synced: None,
                ..
            } = &table.kind
            else {
                return None;
            };
            let relation = PgRelation {
                schema: PgSchema::new(relation.schema.clone()).ok()?,
                table: ObjectName::new(relation.table.clone()),
            };
            Some((table, relation))
        })
        .collect();
    if plain.is_empty() {
        return Ok(());
    }
    if std::time::Instant::now() >= until {
        return Err(OrgFailure::Deadline);
    }
    let database = org_database(&plan.org);
    let mut session = org_pg_config(pg, &plan.org)?
        .connect_provisioned()
        .await
        .map_err(|err| OrgFailure::of_locking(&database, err))?;
    let settled = take_down_each(&mut session, pg, plan, &plain, taken).await;
    session.close().await;
    settled
}

async fn take_down_each(
    session: &mut PgSession,
    pg: &OrgDbAdmin,
    plan: &OrgPlan,
    plain: &[(&DeclaredTable, PgRelation)],
    taken: &mut BTreeSet<TableId>,
) -> Result<(), OrgFailure> {
    let roles = org_roles(&plan.org, &pg.user);
    let rows = synced_rows(session)
        .await
        .map_err(|err| OrgFailure::of_locking(ROW_TABLE, err))?;
    for (table, relation) in plain {
        let id = table.table_id.0.into_bytes();
        if !rows.contains_key(&id) {
            continue;
        }
        let held = |err| OrgFailure::of_locking(relation.table.as_str(), err);
        // The store, the writer's rights and the row go in one transaction.
        session.begin().await.map_err(held)?;
        if let Err(err) = synced::take_down(session, id, relation, &roles).await {
            // The first error is the answer; a failed rollback ends with the session.
            let _ = session.rollback().await;
            return Err(held(err));
        }
        session.commit().await.map_err(held)?;
        taken.insert(table.table_id);
        #[cfg(test)]
        if crate::provision::stop_at::hit(
            &org_database(&plan.org),
            crate::provision::stop_at::Point::TakenDown,
        ) {
            return Err(OrgFailure::Deadline);
        }
    }
    Ok(())
}

/// The pipeline of `slots` that fills the synced table `label`, and what it says of the table.
fn filled_by(slots: &[Slot], label: &str) -> Option<(String, SyncedTable)> {
    slots
        .iter()
        .filter_map(|slot| serde_json::from_str::<BatchWork>(&slot.declaration).ok())
        .find_map(|work| match work {
            BatchWork::Pipeline { name, synced, .. } => synced
                .into_iter()
                .find(|table| table.table.eq_ignore_ascii_case(label))
                .map(|table| (name, table)),
            BatchWork::Schedule(_) => None,
        })
}

/// The pipeline whose working run holds the table `label`, as the org database's document has
/// it. `None` when there is none, or the database does not say.
pub(super) async fn refreshing_pipeline(
    pg: &OrgDbAdmin,
    org: &OrgId,
    label: &str,
) -> Option<String> {
    let mut session = org_pg_config(pg, org)
        .ok()?
        .connect_provisioned()
        .await
        .ok()?;
    let found = working_pipeline(&mut session, label).await;
    session.close().await;
    found.ok().flatten()
}

async fn working_pipeline(
    session: &mut PgSession,
    label: &str,
) -> Result<Option<String>, WriteError> {
    let slots = schedule::slots(session).await?;
    let Some((pipeline, _)) = filled_by(&slots, label) else {
        return Ok(None);
    };
    let filter = RunFilter {
        kind: Some(RunKind::Pipeline),
        status: Some(RunStatus::Running),
        pipeline: Some(pipeline.clone()),
        limit: 1,
        ..RunFilter::default()
    };
    let running = schedule::runs(session, &filter).await?;
    Ok((!running.is_empty()).then_some(pipeline))
}

/// The document token of a stored type: the way back of `column_types::frozen`.
pub(super) fn column_type(ty: FrozenType) -> ColumnType {
    match ty {
        FrozenType::Integer => ColumnType::Integer,
        FrozenType::Bigint => ColumnType::Bigint,
        FrozenType::DoublePrecision => ColumnType::DoublePrecision,
        FrozenType::Text => ColumnType::Text,
        FrozenType::Varchar => ColumnType::Varchar,
        FrozenType::Boolean => ColumnType::Boolean,
        FrozenType::Date => ColumnType::Date,
        FrozenType::Timestamp => ColumnType::Timestamp,
        FrozenType::Timestamptz => ColumnType::Timestamptz,
        FrozenType::Interval => ColumnType::Interval,
        FrozenType::Bytea => ColumnType::Bytea,
        FrozenType::Jsonb => ColumnType::Jsonb,
    }
}

/// The pause between two rounds of an apply.
const PAUSE: Duration = Duration::from_secs(1);

/// One of the org-server places that all orgs' applies share.
pub(super) type OrgPermit = OwnedSemaphorePermit;

/// The steps of an apply that ask for locks a merge can hold. Each skips what is done, so they
/// can run again from the start. A trait, because a closure's future cannot be bound to `Send`.
pub(super) trait Part {
    fn run(&mut self) -> impl Future<Output = Result<(), OrgFailure>> + Send;
}

/// Repeats `part` while a lock does not come. Between two rounds the apply's place is free.
/// `Busy` comes back when no further round, as long as the last, ends before `until`: an
/// answer after the deadline would not reach the caller.
///
/// # Errors
///
/// What `part` fails with.
pub(super) async fn while_busy(
    service: &StairOrgService,
    permit: &mut Option<OrgPermit>,
    until: Instant,
    part: &mut impl Part,
) -> Result<(), OrgFailure> {
    loop {
        let started = Instant::now();
        let busy = match part.run().await {
            Err(busy @ OrgFailure::Busy { .. }) => busy,
            done => return done,
        };
        let round = started.elapsed();
        if Instant::now() + PAUSE + round >= until {
            return Err(busy);
        }
        *permit = None;
        sleep(PAUSE).await;
        match timeout_at(until - round, service.org_session_permit()).await {
            Ok(Ok(next)) => *permit = Some(next),
            // No place in time: the table is still why this apply is late.
            _ => return Err(busy),
        }
    }
}

/// The label of the declared Operational table whose relation is `relation`.
pub(super) fn label_of<'a>(relation: &str, declared: &'a [DeclaredTable]) -> Option<&'a str> {
    declared
        .iter()
        .find(|table| {
            matches!(&table.kind, DeclaredKind::Operational { relation: held, .. }
                if held.table == relation)
        })
        .map(|table| table.name.as_str())
}

/// The error of an apply whose `relation` stayed held to its deadline. `refreshing` is the
/// pipeline whose run is working on that table.
pub(super) fn busy_status(
    relation: &str,
    declared: &[DeclaredTable],
    refreshing: Option<&str>,
) -> Status {
    match label_of(relation, declared) {
        Some(table) => held_table(table, refreshing),
        // The document row, which a task holds while it writes.
        None => Status::deadline_exceeded(
            "the schedules and pipelines of this org are busy with a run that does not end; \
             send the same document again",
        ),
    }
}

/// The error of an apply that a table with `from` stopped before the document changed.
pub(super) fn not_ready_status(table: &str, condition: &str) -> Status {
    Status::failed_precondition(format!(
        "`{table}` is not ready to be synced: {condition}; nothing changed, send the same \
         document again"
    ))
}

pub(super) fn held_table(table: &str, refreshing: Option<&str>) -> Status {
    Status::deadline_exceeded(match refreshing {
        Some(pipeline) => format!(
            "`{table}` is being refreshed by pipeline `{pipeline}`; send the same document again"
        ),
        None => format!(
            "`{table}` is busy with reads or writes that do not end; send the same document again"
        ),
    })
}

/// What one `GiveBack` call asks, checked at the door.
#[derive(Debug, Clone)]
pub(super) struct GiveBackAsk {
    pub org: OrgId,
    /// The table that holds the label now.
    pub table: TableId,
    pub label: TableLabel,
    pub scope: AskedScope,
    /// Count only, and change nothing.
    pub preview: bool,
}

/// The scopes of ST10, with the column by its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AskedScope {
    Column(String),
    Edits,
    Rows,
}

/// What one try answers: what the action removes, or why it is refused.
pub(super) type Given = Result<GiveBackResponse, Status>;

/// E6, the admin action (ST10, PD13): under the org's apply lock, and tried again while a
/// merge holds a lock, as an apply is. The caller has checked that an org admin asks.
///
/// # Errors
///
/// `not_found` for a label with no table, `failed_precondition` for a table that is not synced
/// now, `invalid_argument` for a column that has no edits to give, and `deadline_exceeded` when
/// a lock does not come.
pub(super) async fn run_give_back(
    service: StairOrgService,
    request: GiveBackRequest,
    deadline: Option<Instant>,
) -> Result<GiveBackResponse, Status> {
    let org = OrgId::new(require_org_id(&request.org_id)?);
    let by = provenance(&request.by)?.to_owned();
    let deadline = request_frame(None, deadline)?;
    let label = TableLabel::parse(&request.table)
        .map_err(|err| Status::invalid_argument(err.to_string()))?;
    let scope = asked_scope(request.scope, request.column)?;

    let _guard = service.gate.org_locks().acquire(org.as_str()).await;
    let mut permit = Some(service.org_session_permit().await?);
    let Some(lake) = service.lake.as_ref() else {
        return Err(Status::failed_precondition(NO_ORG_DATABASE));
    };
    let table = unreleased_tables(lake, &org)
        .await?
        .into_iter()
        .find_map(|(folded, id)| folded.eq_ignore_ascii_case(label.as_str()).then_some(id))
        .ok_or_else(|| Status::not_found(format!("no table `{}`", label.as_str())))?;
    past_deadline(deadline)?;
    let ask = GiveBackAsk {
        org,
        table,
        label,
        scope,
        preview: request.preview,
    };
    let mut step = GiveBackStep {
        lake,
        ask: &ask,
        given: None,
    };
    if let Err(failure) = while_busy(&service, &mut permit, deadline, &mut step).await {
        return Err(give_back_failed(lake, &ask, failure).await);
    }
    let given = step
        .given
        .ok_or_else(|| Status::internal(OPAQUE_BACKEND))??;
    tracing::info!(
        org = ask.org.as_str(),
        table = ask.label.as_str(),
        table_id = %ask.table.0,
        scope = ?ask.scope,
        preview = ask.preview,
        edits = given.edits,
        created = given.created,
        deleted = given.deleted,
        by,
        "give back"
    );
    Ok(given)
}

/// A column belongs to the column scope, and to no other: a request that says both, or a
/// column scope that says none, asks for nothing that is clear enough to remove.
fn asked_scope(scope: i32, column: Option<String>) -> Result<AskedScope, Status> {
    let scope = GiveBackScope::try_from(scope).unwrap_or(GiveBackScope::Unspecified);
    match (scope, column) {
        (GiveBackScope::Column, Some(column)) if !column.is_empty() => {
            Ok(AskedScope::Column(column))
        }
        (GiveBackScope::Edits, None) => Ok(AskedScope::Edits),
        (GiveBackScope::Rows, None) => Ok(AskedScope::Rows),
        (GiveBackScope::Column, _) => Err(Status::invalid_argument(
            "the column scope names one column",
        )),
        (GiveBackScope::Edits | GiveBackScope::Rows, Some(_)) => Err(Status::invalid_argument(
            "only the column scope names a column",
        )),
        (GiveBackScope::Unspecified, _) => Err(Status::invalid_argument("scope is required")),
    }
}

struct GiveBackStep<'a> {
    lake: &'a LakeWave,
    ask: &'a GiveBackAsk,
    given: Option<Given>,
}

impl Part for GiveBackStep<'_> {
    async fn run(&mut self) -> Result<(), OrgFailure> {
        self.given = Some((self.lake.give_back)(self.ask).await?);
        Ok(())
    }
}

async fn give_back_failed(lake: &LakeWave, ask: &GiveBackAsk, failure: OrgFailure) -> Status {
    match failure {
        // The document row, which a task holds while it writes.
        OrgFailure::Busy { relation } if relation == ROWS_OF_SCHEDULES => {
            busy_status(&relation, &[], None)
        }
        OrgFailure::Busy { .. } => {
            let label = ask.label.as_str();
            let refreshing = (lake.refreshing)(&ask.org, label.to_owned()).await;
            held_table(label, refreshing.as_deref())
        }
        OrgFailure::Deadline => Status::deadline_exceeded("deadline exceeded"),
        OrgFailure::Permanent { object, reason } => {
            Status::failed_precondition(format!("{reason}: {object}"))
        }
        OrgFailure::Transient(err) => {
            tracing::warn!(error = err.redacted_message(), "give back failed");
            Status::unavailable("org database step failed; retry")
        }
        _ => Status::internal(OPAQUE_BACKEND),
    }
}

/// One try of the action on the org database: a preview reads, and the action is one
/// transaction.
pub(super) async fn give_back_once(
    pg: &OrgDbAdmin,
    ask: &GiveBackAsk,
) -> Result<Given, OrgFailure> {
    let database = org_database(&ask.org);
    let mut session = org_pg_config(pg, &ask.org)?
        .connect_provisioned()
        .await
        .map_err(|err| OrgFailure::of_locking(&database, err))?;
    let given = if ask.preview {
        previewed(&mut session, ask).await
    } else {
        given_back(&mut session, ask).await
    };
    session.close().await;
    given
}

async fn previewed(db: &mut PgSession, ask: &GiveBackAsk) -> Result<Given, OrgFailure> {
    match target(db, ask).await? {
        Ok(target) => counted(db, ask, &target).await.map(Ok),
        Err(refusal) => Ok(Err(refusal)),
    }
}

/// The one transaction of E6. A refusal or a failure leaves everything as it was.
async fn given_back(db: &mut PgSession, ask: &GiveBackAsk) -> Result<Given, OrgFailure> {
    db.begin().await.map_err(rows_failed)?;
    let done = locked_give_back(db, ask).await;
    if matches!(done, Ok(Ok(_))) {
        db.commit().await.map_err(rows_failed)?;
    } else {
        // The first answer stands; a failed rollback ends with the session.
        let _ = db.rollback().await;
    }
    done
}

/// Everyone locks in one order (ST6): the document row, the run, the table, then its store.
async fn locked_give_back(db: &mut PgSession, ask: &GiveBackAsk) -> Result<Given, OrgFailure> {
    // For writing: a running merge ends first, no sync commits a comparison that is older
    // than this change, and no clock adds a run beside the one below.
    if schedule::lock_document(db)
        .await
        .map_err(rows_failed)?
        .is_none()
    {
        return Ok(Err(not_synced(&ask.label)));
    }
    let target = match target(db, ask).await? {
        Ok(target) => target,
        Err(refusal) => return Ok(Err(refusal)),
    };
    // Adds nothing when a run is pending: that one is claimed after this commit.
    let run = NewRun {
        kind: RunKind::Pipeline,
        name: target.pipeline.clone(),
        args: None,
        cause: RunCause::Admin,
        due_at: unix_micros(),
    };
    schedule::start_run(db, &run).await.map_err(rows_failed)?;
    let relation = target.shape.relation.table.as_str().to_owned();
    let held = |err| OrgFailure::of_locking(&relation, err);
    synced::lock(db, &target.shape.relation, LockFor::Rows)
        .await
        .map_err(held)?;
    // Under the table's lock, so that these are the edits and marks that go.
    let given = counted(db, ask, &target).await?;
    synced::give_back(db, &target.shape, &target.scope)
        .await
        .map_err(held)?;
    Ok(Ok(given))
}

/// The asked table as the org database holds it.
struct Target {
    /// The pipeline that fills it.
    pipeline: String,
    shape: SyncShape,
    scope: GiveBack,
}

/// Reads the asked table from its row and from the document that the org database holds
/// (PD15). The inner error refuses the request.
async fn target(
    db: &mut PgSession,
    ask: &GiveBackAsk,
) -> Result<Result<Target, Status>, OrgFailure> {
    let failed = |err| OrgFailure::of_locking(ROW_TABLE, err);
    let label = ask.label.as_str();
    let slots = schedule::slots(db).await.map_err(failed)?;
    let Some((pipeline, declared)) = filled_by(&slots, label) else {
        return Ok(Err(not_synced(&ask.label)));
    };
    let mut rows = synced_rows(db).await.map_err(failed)?;
    let Some(row) = rows
        .remove(&ask.table.0.into_bytes())
        .filter(|row| row.phase == Phase::Live)
    else {
        return Ok(Err(not_synced(&ask.label)));
    };
    let scope = match &ask.scope {
        AskedScope::Edits => GiveBack::Edits,
        AskedScope::Rows => GiveBack::Rows,
        AskedScope::Column(name) => match row.columns.iter().find(|column| column.name == *name) {
            Some(column) if column.owner == Owner::Pipeline => GiveBack::Column(column.id),
            Some(_) => {
                return Ok(Err(Status::invalid_argument(format!(
                    "column `{name}` of `{label}` is a key or an own column, and has no edits \
                     to give back"
                ))));
            }
            None => {
                return Ok(Err(Status::invalid_argument(format!(
                    "`{label}` has no column `{name}`"
                ))));
            }
        },
    };
    let relation = operational_relation(ask.table);
    let types: BTreeMap<String, _> = db
        .relation_columns(&relation.schema, &relation.table)
        .await
        .map_err(failed)?
        .into_iter()
        .flatten()
        .filter_map(|column| Some((column.name.as_str().to_owned(), column.ty?)))
        .collect();
    let broken = || OrgFailure::Permanent {
        object: relation.table.clone(),
        reason: "the synced table is not as its row says",
    };
    // Every column of the row, also one that a stopped apply added: the store has it.
    let columns = row
        .columns
        .into_iter()
        .map(|column| {
            Some(SyncColumn {
                id: column.id,
                ty: *types.get(&column.name)?,
                owner: column.owner,
                returned: declared.refreshed.contains(&column.name),
                name: ColumnName::new(column.name),
            })
        })
        .collect::<Option<_>>()
        .ok_or_else(broken)?;
    let shape = SyncShape {
        table_id: ask.table.0.into_bytes(),
        relation: PgRelation {
            schema: PgSchema::new(relation.schema.clone()).map_err(|_| broken())?,
            table: ObjectName::new(relation.table.clone()),
        },
        columns,
    };
    Ok(Ok(Target {
        pipeline,
        shape,
        scope,
    }))
}

/// What `target.scope` removes from the store.
async fn counted(
    db: &mut PgSession,
    ask: &GiveBackAsk,
    target: &Target,
) -> Result<GiveBackResponse, OrgFailure> {
    let held = synced::counts(db, ask.table.0.into_bytes())
        .await
        .map_err(|err| OrgFailure::of_locking(target.shape.relation.table.as_str(), err))?;
    // Only a pipeline column is ever flagged as edited, so every count is one that goes.
    let edits = match target.scope {
        GiveBack::Column(id) => held.edits.get(&id).copied().unwrap_or(0),
        GiveBack::Edits | GiveBack::Rows => held.edits.values().sum(),
    };
    // Only the third scope takes the marks.
    let marks = target.scope == GiveBack::Rows;
    Ok(GiveBackResponse {
        edits,
        created: if marks { held.created } else { 0 },
        deleted: if marks { held.deleted } else { 0 },
    })
}

fn not_synced(label: &TableLabel) -> Status {
    Status::failed_precondition(format!("`{}` is not a synced table now", label.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Views by name and query, each with one column `n`, and synced tables by label and view.
    /// Not validated, as the stored document of an older release is not.
    fn document(views: &[(&str, &str)], synced: &[(&str, &str)]) -> OrgDocument {
        let views: Vec<_> = views
            .iter()
            .map(|(name, query)| {
                serde_json::json!(
                    {"name": name, "columns": [{"name": "n", "type": "bigint"}], "query": query}
                )
            })
            .collect();
        let tables: BTreeMap<_, _> = synced
            .iter()
            .map(|(table, from)| {
                let entry = serde_json::json!(
                    {"kind": "operational", "from": from, "key": ["n"], "columns": []}
                );
                (*table, entry)
            })
            .collect();
        serde_json::from_value(serde_json::json!(
            {"materialized_views": views, "tables": tables}
        ))
        .expect("document")
    }

    fn refused_names(next: &OrgDocument, stored: &OrgDocument) -> Vec<String> {
        deploy_rows(next, Some(stored))
            .into_iter()
            .map(|row| format!("{} {}", row.kind, row.name))
            .collect()
    }

    const SCORES: [(&str, &str); 1] = [("scores", "top")];

    #[test]
    fn synced_refusal_a_column_of_a_feeding_view_counts_without_a_query_change() {
        let views = [("base", "select 1 as n"), ("top", "select n from base")];
        let stored = document(&views, &SCORES);
        let mut next = stored.clone();
        assert!(refused_names(&next, &stored).is_empty());

        next.materialized_views[0].columns[0].nullable ^= true;

        assert_eq!(refused_names(&next, &stored), ["materialized-view base"]);
    }

    // No query changes, and what the query reads does.
    #[test]
    fn synced_refusal_a_view_that_takes_or_leaves_the_name_of_a_table_counts() {
        let over_a_table = document(&[("top", "select n from base")], &SCORES);
        let over_a_view = document(
            &[("top", "select n from base"), ("base", "select 1 as n")],
            &SCORES,
        );

        for (next, stored) in [(&over_a_view, &over_a_table), (&over_a_table, &over_a_view)] {
            assert_eq!(refused_names(next, stored), ["materialized-view base"]);
        }
    }

    #[test]
    fn synced_refusal_a_feeding_view_that_does_not_compile_may_read_any_view() {
        let stored = document(
            &[("top", "not a query"), ("other", "select 1 as n")],
            &SCORES,
        );
        let next = document(
            &[("top", "not a query"), ("other", "select 2 as n")],
            &SCORES,
        );
        let fed_by_nothing = document(&[("other", "select 2 as n")], &[]);

        assert_eq!(refused_names(&next, &stored), ["materialized-view other"]);
        assert!(
            refused_names(
                &fed_by_nothing,
                &document(&[("other", "select 1 as n")], &[])
            )
            .is_empty()
        );
    }

    #[test]
    fn synced_refusal_a_label_written_in_another_case_is_another_table() {
        let views = [("top", "select 1 as n")];
        let stored = document(&views, &[("Scores", "top")]);
        let next = document(&views, &SCORES);

        assert_eq!(
            refused_names(&next, &stored),
            ["table Scores", "table scores"]
        );
    }

    #[test]
    fn lock_wait_the_error_names_the_table_and_a_working_pipeline() {
        assert_eq!(
            held_table("customer_score", Some("scores")).message(),
            "`customer_score` is being refreshed by pipeline `scores`; send the same document again"
        );
        assert_eq!(
            held_table("orders", None).message(),
            "`orders` is busy with reads or writes that do not end; send the same document again"
        );
    }
}
