// SPDX-License-Identifier: Apache-2.0
//! `PlanOrgDocument` (P12.34 D-OC7, PD11, PD12): the decision `prepare` makes for an apply,
//! diffed against the stored document. Writes nothing (OC-L6). The rows of synced tables are
//! diffed against what the org database holds instead (P12.48 ST14, PD15).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use stair_bridge::synced::{Phase, StoreCounts, SyncedRow};
use stair_catalog::{OrgId, TableId};
use stair_control::pb::org::{Change, PlanOrgDocumentResponse};
use stair_org::kinds::{self, Kind};
use stair_org::{ColumnEntry, MaterializedView, OrgDocument, SyncedTable, TableEntry};
use tonic::{Code, Status};

use super::deploy::views_by_name;
use super::service::{Call, OPAQUE_BACKEND, StairOrgService, prepare, unreleased_tables};
use super::submit::Basis;
use super::synced::{Counted, Held, StoreAsk, StoreRead, catalog_columns, feeding};
use crate::table::view::fold;

/// Holds the org lock, runs `prepare`, and reports each object's action against the stored
/// document. A first plan compares with nothing, so every object is `create`.
pub(super) async fn run_plan(
    service: StairOrgService,
    call: Call,
) -> Result<PlanOrgDocumentResponse, Status> {
    let _guard = service.gate.org_locks().acquire(&call.org).await;
    let prepared = match prepare(&service, &call, Basis::New).await {
        Ok(prepared) => prepared,
        Err(status) => return refused_plan(&call.org, status),
    };
    let old = match &prepared.stored {
        Some(stored) => Some(parse_stored(&stored.document)?),
        None => None,
    };
    let new = serde_json::from_str::<Value>(&call.authored)
        .map_err(|_| Status::internal(OPAQUE_BACKEND))?;
    let mut rows = changes(old.as_ref(), &new);
    let gone = gone_functions(&rows);
    count_pending_runs(&service, &prepared.org_id, &gone, &mut rows).await?;
    rows.extend(grant_rows(&service, &prepared.org_id, gone).await?);
    rows.extend(
        synced_table_rows(
            &service,
            &prepared.org_id,
            &prepared.document,
            &prepared.synced,
            &prepared.held,
        )
        .await?,
    );
    rows.extend(prepared.view_refusals);
    rows.extend(prepared.deploy_refusals);
    Ok(PlanOrgDocumentResponse {
        revision: prepared
            .stored
            .map(|stored| stored.revision)
            .unwrap_or_default(),
        changes: rows,
    })
}

/// The kind of the plan and state rows of a synced table.
pub(super) const SYNCED_TABLE: &str = "synced_table";

/// One row for each synced table that `next` adds, changes or removes (ST14), against what the
/// org database holds, so that a document that is sent again after a stop shows what is left
/// (PD15). `after` is what `next` resolves to. Reads only.
async fn synced_table_rows(
    service: &StairOrgService,
    org: &OrgId,
    next: &OrgDocument,
    after: &[SyncedTable],
    held: &Held,
) -> Result<Vec<Change>, Status> {
    let Some(lake) = service.lake.as_deref() else {
        return Ok(Vec::new());
    };
    // The folded label of each table that is synced before or after.
    let mut labels: BTreeSet<String> = next
        .tables
        .iter()
        .filter(|(_, entry)| entry.from.is_some())
        .map(|(label, _)| fold(label))
        .chain(held.synced.iter().map(|table| fold(&table.table)))
        .collect();
    if labels.is_empty() && held.rows.is_empty() {
        return Ok(Vec::new());
    }
    let ids: BTreeMap<String, TableId> = unreleased_tables(lake, org).await?.into_iter().collect();
    // And of each that an apply stopped taking down.
    let leaving = |id: &TableId| {
        held.rows
            .get(id)
            .is_some_and(|row| row.phase == Phase::Leaving)
    };
    labels.extend(
        ids.iter()
            .filter(|(_, id)| leaving(id))
            .map(|(label, _)| label.clone()),
    );

    let tables: Vec<TableFacts<'_>> = labels
        .iter()
        .map(|label| {
            let declared = next.tables.iter().find(|(name, _)| fold(name) == *label);
            let before = held
                .synced
                .iter()
                .find(|table| fold(&table.table) == *label);
            let after = after.iter().find(|table| fold(&table.table) == *label);
            let id = ids.get(label).copied();
            TableFacts {
                name: declared
                    .map(|(name, _)| name.as_str())
                    .or(before.map(|table| table.table.as_str()))
                    .unwrap_or(label),
                declared: declared.map(|(_, entry)| entry),
                before,
                after,
                id,
                row: id.and_then(|id| held.rows.get(&id)),
            }
        })
        .collect();
    let asks: Vec<StoreAsk> = tables.iter().filter_map(TableFacts::ask).collect();
    let reads = if asks.is_empty() {
        BTreeMap::new()
    } else {
        (lake.stores)(org, asks).await.map_err(|reason| {
            tracing::warn!(reason, org = org.as_str(), "synced tables unreadable");
            Status::unavailable("org database did not answer for synced tables")
        })?
    };

    let (old_views, new_views) = (
        views_by_name(&held.views),
        views_by_name(&next.materialized_views),
    );
    let mut rows = Vec::new();
    for facts in &tables {
        let reshown = match (facts.before, facts.after) {
            (Some(before), Some(after)) => {
                shown_queries(&old_views, &before.view) != shown_queries(&new_views, &after.view)
            }
            _ => false,
        };
        let columns = match facts.id {
            Some(id) if facts.declared.is_some_and(|entry| entry.from.is_none()) => {
                catalog_columns(lake, org, id).await?.unwrap_or_default()
            }
            _ => Vec::new(),
        };
        let read = facts.id.and_then(|id| reads.get(&id));
        rows.extend(synced_change(facts, read, reshown, next.cdc(), &columns));
    }
    Ok(rows)
}

/// The queries that decide what `view` shows: its own, and that of every view that feeds it.
fn shown_queries<'a>(
    views: &BTreeMap<String, &'a MaterializedView>,
    view: &str,
) -> BTreeMap<String, &'a str> {
    feeding(views, view)
        .into_iter()
        .filter_map(|name| {
            let name = fold(name);
            let query = views.get(&name)?.query.as_str();
            Some((name, query))
        })
        .collect()
}

/// What a plan knows of one table that is synced before or after.
struct TableFacts<'a> {
    /// The label as it is written.
    name: &'a str,
    /// Its entry in the document; `None` when the document retires it.
    declared: Option<&'a TableEntry>,
    /// As the org database holds it, when it shows a view there.
    before: Option<&'a SyncedTable>,
    /// As the document resolves it.
    after: Option<&'a SyncedTable>,
    /// Its id, once the catalog has it.
    id: Option<TableId>,
    row: Option<&'a SyncedRow>,
}

impl TableFacts<'_> {
    /// The id that the row holds for the column `name`.
    fn column_id(&self, name: &str) -> Option<u32> {
        let column = self
            .row?
            .columns
            .iter()
            .find(|column| column.name == name)?;
        Some(column.id)
    }

    /// `None` when nothing of the org database belongs to this row.
    fn ask(&self) -> Option<StoreAsk> {
        // The catalog has no table of this label before its first apply.
        let table = self.id?;
        let gains = self.before.is_none() && self.after.is_some();
        if self.row.is_none() && !gains {
            return None;
        }
        let moves = self
            .after
            .into_iter()
            .flat_map(|after| &after.move_edits)
            .filter_map(|(from, to)| Some((self.column_id(from)?, self.column_id(to)?)))
            .collect();
        Some(StoreAsk {
            table,
            moves,
            rows: gains,
        })
    }
}

/// The plan row of one table, with the texts of the program's Plan and state rows.
fn synced_change(
    table: &TableFacts<'_>,
    read: Option<&StoreRead>,
    reshown: bool,
    cdc: bool,
    columns: &[ColumnEntry],
) -> Option<Change> {
    let row = |action: &str, parts: Vec<String>| Change {
        kind: SYNCED_TABLE.to_owned(),
        name: table.name.to_owned(),
        action: action.to_owned(),
        detail: parts.join("; "),
    };
    let Some(entry) = table.declared else {
        // Retired: the store stays until the purge (ST13).
        return table.before.map(|_| row("retire", Vec::new()));
    };
    let Some(view) = &entry.from else {
        // What is left of a removal: the org database still shows the view, or keeps the store.
        let taking_down = table.row.is_some_and(|held| held.phase == Phase::Leaving);
        if table.before.is_none() && !taking_down {
            return None;
        }
        let held = match read.map(|read| &read.counts) {
            Some(Counted::Read(counts)) => Some(counts.clone()),
            Some(Counted::Slow) => None,
            Some(Counted::Gone) | None => Some(StoreCounts::default()),
        };
        let mut parts = vec![lost(held.as_ref(), columns)];
        if cdc {
            parts.push("it gets a lake copy and cannot gain `from` again".to_owned());
        }
        return Some(row("retire", parts));
    };
    // Every table with `from` is resolved.
    let after = table.after?;
    let mut parts = Vec::new();
    if table.before.is_none_or(|before| before.view != *view) || reshown {
        parts.push(format!(
            "shows the rows of view `{view}` to everyone who may read dataset `{}`",
            entry.dataset_or_default().as_str()
        ));
    }
    if table.before.is_none() && read.is_some_and(|read| read.has_rows != Some(false)) {
        parts.push("its rows stay as they are".to_owned());
    }
    parts.extend(column_parts(table, after, read));
    if parts.is_empty() && table.before == Some(after) {
        return None;
    }
    let action = if table.before.is_none() {
        "create"
    } else {
        "change"
    };
    Some(row(action, parts))
}

/// The columns that stop refreshing, with the edits that stay on each, then the `moveEdits`
/// lines that have edits to move (ST11).
fn column_parts(
    table: &TableFacts<'_>,
    after: &SyncedTable,
    read: Option<&StoreRead>,
) -> Vec<String> {
    let counts = read.and_then(|read| match &read.counts {
        Counted::Read(counts) => Some(counts),
        Counted::Gone | Counted::Slow => None,
    });
    let edits = |id: u32| counts.map(|counts| counts.edits.get(&id).copied().unwrap_or(0));
    // The edits that the line `from` moves; `None` when they did not come in time.
    let moving = |from: &str, to: &str| {
        let from = table.column_id(from)?;
        Some(match table.column_id(to) {
            Some(to) => read.and_then(|read| read.movable.get(&(from, to)).copied()),
            // A column that the store does not have yet holds no edit.
            None => edits(from),
        })
    };

    let mut parts = Vec::new();
    let refreshed = |column: &String| {
        table
            .before
            .is_some_and(|before| before.refreshed.contains(column))
    };
    for column in after.stopped.iter().filter(|column| refreshed(column)) {
        let Some(id) = table.column_id(column) else {
            continue;
        };
        let moved = after
            .move_edits
            .get(column)
            .and_then(|to| moving(column, to))
            .unwrap_or(Some(0));
        let staying = edits(id)
            .zip(moved)
            .map(|(all, moved)| all.saturating_sub(moved));
        parts.push(format!(
            "`{column}` stops refreshing, {} {} on it",
            number(staying, "edit", "edits"),
            if staying == Some(1) { "stays" } else { "stay" },
        ));
    }
    for (from, to) in &after.move_edits {
        let Some(moved) = moving(from, to).filter(|moved| *moved != Some(0)) else {
            continue;
        };
        let mut part = format!(
            "{} {} from `{from}` to `{to}`",
            number(moved, "edit", "edits"),
            if moved == Some(1) { "moves" } else { "move" },
        );
        // No sync writes a row that an app created.
        let created = counts.map(|counts| counts.created);
        if created != Some(0) {
            part.push_str(&format!(
                "; `{to}` stays empty in {} that an app created",
                number(created, "row", "rows")
            ));
        }
        parts.push(part);
    }
    parts
}

/// What a removal of `from` loses, and the columns that the table then declares (ST13).
fn lost(counts: Option<&StoreCounts>, columns: &[ColumnEntry]) -> String {
    let edits = counts.map(|counts| counts.edits.values().sum::<u64>());
    let columns: Vec<String> = columns
        .iter()
        .map(|column| format!("{} {}", column.name, column.ty.token()))
        .collect();
    format!(
        "loses {}, {}, {} and {}; the table then declares: `{}`",
        number(edits, "edit", "edits"),
        number(
            counts.map(|counts| counts.created),
            "created row's mark",
            "created rows' marks"
        ),
        number(
            counts.map(|counts| counts.deleted),
            "deleted key",
            "deleted keys"
        ),
        number(counts.map(|counts| counts.saved), "saved row", "saved rows"),
        columns.join(", ")
    )
}

/// "1 edit", "3 edits", or "an unknown number of edits".
fn number(count: Option<u64>, one: &str, many: &str) -> String {
    match count {
        Some(1) => format!("1 {one}"),
        Some(count) => format!("{count} {many}"),
        None => format!("an unknown number of {many}"),
    }
}

/// The functions this plan changes or removes: their grants go (P13.5 D3).
fn gone_functions(rows: &[Change]) -> Vec<String> {
    rows.iter()
        .filter(|row| row.kind == Kind::Function.word())
        .filter(|row| row.action == "change" || row.action == "retire")
        .map(|row| row.name.clone())
        .collect()
}

/// P12.46 SA10: pending runs outlive a change or removal, so the row counts them.
async fn count_pending_runs(
    service: &StairOrgService,
    org: &stair_catalog::OrgId,
    functions: &[String],
    rows: &mut [Change],
) -> Result<(), Status> {
    let Some(lake) = service.lake.as_ref().filter(|_| !functions.is_empty()) else {
        return Ok(());
    };
    let counts = (lake.pending_runs)(org, functions.to_vec())
        .await
        .map_err(|reason| {
            tracing::warn!(reason, org = org.as_str(), "pending runs unreadable");
            Status::unavailable("org database did not answer for pending runs")
        })?;
    add_pending_runs(rows, &counts);
    Ok(())
}

/// Appends each count above zero to the detail of its function row.
fn add_pending_runs(rows: &mut [Change], counts: &[(String, u64)]) {
    for (function, pending) in counts.iter().filter(|(_, pending)| *pending > 0) {
        let row = rows
            .iter_mut()
            .find(|row| row.kind == Kind::Function.word() && row.name == *function);
        let Some(row) = row else { continue };
        let noun = if *pending == 1 { "run" } else { "runs" };
        if !row.detail.is_empty() {
            row.detail.push_str("; ");
        }
        row.detail.push_str(&format!("{pending} pending {noun}"));
    }
}

/// AM-9: one `grant` `retire` row per access row on a changed or removed function, naming the
/// principal, with detail `function <name>`. One read through `LakeWave.grants` (PD17).
async fn grant_rows(
    service: &StairOrgService,
    org: &stair_catalog::OrgId,
    functions: Vec<String>,
) -> Result<Vec<Change>, Status> {
    let Some(lake) = service.lake.as_ref().filter(|_| !functions.is_empty()) else {
        return Ok(Vec::new());
    };
    let rows = (lake.grants)(org, "function", functions)
        .await
        .map_err(|reason| {
            tracing::warn!(reason, org = org.as_str(), "function grants unreadable");
            Status::unavailable("org database did not answer for function grants")
        })?;
    let mut by_function: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (function, principal) in rows {
        by_function.entry(function).or_default().push(principal);
    }
    Ok(by_function
        .into_iter()
        .flat_map(|(function, principals)| {
            principals.into_iter().map(move |principal| Change {
                kind: "grant".to_owned(),
                name: principal,
                action: "retire".to_owned(),
                detail: format!("function {function}"),
            })
        })
        .collect())
}

/// A document the apply stages refuse is a 200 reply with one `refused` row, so the caller
/// sees the refusal. Any other status is the call's status (a stale revision, a dropped org).
pub(super) fn refused_plan(org: &str, status: Status) -> Result<PlanOrgDocumentResponse, Status> {
    if status.code() != Code::InvalidArgument {
        return Err(status);
    }
    Ok(PlanOrgDocumentResponse {
        revision: String::new(),
        changes: vec![Change {
            kind: "document".to_owned(),
            name: org.to_owned(),
            action: "refused".to_owned(),
            detail: status.message().to_owned(),
        }],
    })
}

/// The stored document as a value. A stored document always parsed at its apply.
pub(super) fn parse_stored(document: &str) -> Result<Value, Status> {
    serde_json::from_str(document).map_err(|_| Status::internal(OPAQUE_BACKEND))
}

/// Every object of either document, in kind then name order, with what an apply does to it.
/// `create` only in `new`, `retire` only in `old`, `unchanged` when equal, else `change`.
fn changes(old: Option<&Value>, new: &Value) -> Vec<Change> {
    let before = old.map(kinds::entries).unwrap_or_default();
    let after = kinds::entries(new);
    let keys: BTreeSet<&(Kind, String)> = before.keys().chain(after.keys()).collect();
    let mut rows: Vec<Change> = keys
        .into_iter()
        .filter_map(|key| {
            let (action, detail) = match (before.get(key), after.get(key)) {
                (None, Some(_)) => ("create", String::new()),
                (Some(_), None) => ("retire", String::new()),
                (Some(prev), Some(next)) if prev == next => ("unchanged", String::new()),
                (Some(prev), Some(next)) => ("change", changed_keys(prev, next)),
                (None, None) => return None,
            };
            Some(Change {
                kind: key.0.word().to_owned(),
                name: key.1.clone(),
                action: action.to_owned(),
                detail,
            })
        })
        .collect();
    rows.extend(setting_row(old, new));
    rows
}

/// PD17: one `setting cdc` row when either document turns CDC on, comparing the effective value
/// (false when absent or nothing is stored). `None` when both are off.
fn setting_row(old: Option<&Value>, new: &Value) -> Option<Change> {
    let cdc = |doc: &Value| doc.pointer("/settings/cdc") == Some(&Value::Bool(true));
    let (before, after) = (old.is_some_and(cdc), cdc(new));
    let (action, detail) = match (before, after) {
        (false, false) => return None,
        (false, true) => ("change", "on"),
        (true, false) => ("change", "off"),
        (true, true) => ("unchanged", ""),
    };
    Some(Change {
        kind: "setting".to_owned(),
        name: "cdc".to_owned(),
        action: action.to_owned(),
        detail: detail.to_owned(),
    })
}

/// The top-level keys whose values differ, sorted and comma-separated.
fn changed_keys(old: &Value, new: &Value) -> String {
    let (Some(old), Some(new)) = (old.as_object(), new.as_object()) else {
        return String::new();
    };
    let names: BTreeSet<&String> = old.keys().chain(new.keys()).collect();
    names
        .into_iter()
        .filter(|name| old.get(*name) != new.get(*name))
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use stair_bridge::synced::{Owner, RowColumn};

    /// `kind:name:action:detail` for each change, in reply order.
    fn lines(old: Option<&Value>, new: &Value) -> Vec<String> {
        changes(old, new)
            .into_iter()
            .map(|c| format!("{}:{}:{}:{}", c.kind, c.name, c.action, c.detail))
            .collect()
    }

    #[test]
    fn changes_name_create_change_retire_and_unchanged_in_kind_then_name_order() {
        let old = json!({
            "tables": {"a": {"x": 1, "y": 2}, "b": {}},
            "sinks": {"s": {"type": "postgresql"}}
        });
        let new = json!({
            "tables": {"a": {"x": 1, "y": 3}, "c": {}},
            "sinks": {"s": {"type": "postgresql"}}
        });

        assert_eq!(
            lines(Some(&old), &new),
            [
                "sink:s:unchanged:",
                "table:a:change:y",
                "table:b:retire:",
                "table:c:create:",
            ]
        );
    }

    #[test]
    fn a_first_plan_creates_every_object() {
        let new = json!({"tables": {"a": {}}, "functions": [{"name": "total"}]});

        assert_eq!(
            lines(None, &new),
            ["function:total:create:", "table:a:create:"]
        );
    }

    #[test]
    fn cdc_setting_rows_compare_the_effective_value() {
        let on = json!({"settings": {"cdc": true}});
        let off = json!({"settings": {"cdc": false}});
        assert_eq!(lines(None, &on), ["setting:cdc:change:on"]);
        assert_eq!(lines(Some(&on), &off), ["setting:cdc:change:off"]);
        assert_eq!(lines(Some(&on), &on), ["setting:cdc:unchanged:"]);
        assert!(lines(Some(&off), &json!({})).is_empty());
        assert!(lines(None, &json!({"settings": {}})).is_empty());
    }

    #[test]
    fn plan_rows_gone_functions_are_the_changed_and_removed_ones() {
        let old = json!({"functions": [{"name": "a", "sql": "1"}, {"name": "b"}, {"name": "c"}]});
        let new = json!({"functions": [{"name": "a", "sql": "2"}, {"name": "c"}, {"name": "d"}]});

        assert_eq!(gone_functions(&changes(Some(&old), &new)), ["a", "b"]);
    }

    #[test]
    fn plan_rows_add_the_pending_runs_to_their_function() {
        let old = json!({"functions": [{"name": "a", "sql": "1"}, {"name": "b"}, {"name": "c"}]});
        let new = json!({"functions": [{"name": "a", "sql": "2"}, {"name": "c"}]});
        let mut rows = changes(Some(&old), &new);

        add_pending_runs(
            &mut rows,
            &[
                ("a".to_owned(), 2),
                ("b".to_owned(), 1),
                ("c".to_owned(), 0),
            ],
        );

        let details: Vec<_> = rows
            .iter()
            .map(|row| (row.name.as_str(), row.detail.as_str()))
            .collect();
        assert_eq!(
            details,
            [
                ("a", "sql; 2 pending runs"),
                ("b", "1 pending run"),
                ("c", "")
            ]
        );
    }

    /// A live table that shows `top`: the key `n`, `old` that the view may stop, and `new`.
    fn synced_table(refreshed: &[&str], stopped: &[&str], moves: &[(&str, &str)]) -> SyncedTable {
        let names = |names: &[&str]| names.iter().map(|&name| name.to_owned()).collect();
        SyncedTable {
            table: "scores".to_owned(),
            view: "top".to_owned(),
            key: names(&["n"]),
            refreshed: names(refreshed),
            stopped: names(stopped),
            own: Vec::new(),
            move_edits: moves
                .iter()
                .map(|&(from, to)| (from.to_owned(), to.to_owned()))
                .collect(),
        }
    }

    fn live_row(phase: Phase) -> SyncedRow {
        let columns = [(1, "n"), (2, "old"), (3, "new")];
        SyncedRow {
            phase,
            columns: columns
                .iter()
                .map(|&(id, name)| RowColumn {
                    id,
                    name: name.to_owned(),
                    owner: Owner::Pipeline,
                })
                .collect(),
            snapshot_id: None,
        }
    }

    fn entry(from: Option<&str>) -> TableEntry {
        serde_json::from_value(json!(
            {"kind": "operational", "from": from, "key": ["n"], "columns": []}
        ))
        .expect("entry")
    }

    fn read(counts: Counted, moved: &[u64]) -> StoreRead {
        StoreRead {
            counts,
            movable: moved.iter().map(|&moved| ((2, 3), moved)).collect(),
            has_rows: None,
        }
    }

    fn line(change: Option<Change>) -> Option<String> {
        change.map(|row| format!("{}:{}:{}:{}", row.kind, row.name, row.action, row.detail))
    }

    #[test]
    fn synced_rows_say_one_and_an_unknown_number() {
        let before = synced_table(&["n", "old"], &[], &[]);
        let after = synced_table(&["n", "new"], &["old"], &[("old", "new")]);
        let declared = entry(Some("top"));
        let row = live_row(Phase::Live);
        let facts = TableFacts {
            name: "scores",
            declared: Some(&declared),
            before: Some(&before),
            after: Some(&after),
            id: None,
            row: Some(&row),
        };
        let one = read(
            Counted::Read(StoreCounts {
                edits: BTreeMap::from([(2, 2)]),
                created: 1,
                ..StoreCounts::default()
            }),
            &[1],
        );
        let slow = read(Counted::Slow, &[]);

        assert_eq!(
            line(synced_change(&facts, Some(&one), false, false, &[])).as_deref(),
            Some(
                "synced_table:scores:change:`old` stops refreshing, 1 edit stays on it; \
                 1 edit moves from `old` to `new`; `new` stays empty in 1 row that an app created"
            )
        );
        assert_eq!(
            line(synced_change(&facts, Some(&slow), false, false, &[])).as_deref(),
            Some(
                "synced_table:scores:change:`old` stops refreshing, an unknown number of edits \
                 stay on it; an unknown number of edits move from `old` to `new`; `new` stays \
                 empty in an unknown number of rows that an app created"
            )
        );
    }

    #[test]
    fn synced_rows_for_a_removal_follow_what_is_left_of_it() {
        let before = synced_table(&["n", "old"], &[], &[]);
        let plain = entry(None);
        let leaving = live_row(Phase::Leaving);
        let marking = live_row(Phase::Marking);
        let gone = read(Counted::Gone, &[]);
        let facts = |declared, before, row| TableFacts {
            name: "scores",
            declared,
            before,
            after: None,
            id: None,
            row,
        };
        let row =
            |table: &TableFacts<'_>| line(synced_change(table, Some(&gone), false, false, &[]));

        // A `from` that was given up before the document changed loses nothing either.
        assert_eq!(row(&facts(Some(&plain), None, Some(&marking))), None);
        // With CDC on a removal says what it ends.
        let removal = facts(Some(&plain), Some(&before), Some(&leaving));
        let removed = line(synced_change(&removal, Some(&gone), false, true, &[])).expect("row");
        assert!(
            removed.ends_with("; it gets a lake copy and cannot gain `from` again"),
            "{removed}"
        );
        // A retirement keeps the store until the purge, and loses nothing now.
        assert_eq!(
            row(&facts(None, Some(&before), Some(&leaving))).as_deref(),
            Some("synced_table:scores:retire:")
        );
    }

    #[test]
    fn changed_keys_are_sorted_and_only_the_differing_ones() {
        let old = json!({"kind": "lake", "write": "upsert", "key": ["id"]});
        let new = json!({"kind": "lake", "write": "append_only", "key": ["id"], "columns": []});

        assert_eq!(changed_keys(&old, &new), "columns, write");
    }
}
