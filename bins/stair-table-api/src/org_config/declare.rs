// SPDX-License-Identifier: Apache-2.0
//! `POST /v1/orgs/{org}/datasets/{dataset}/tables` (P16.3 A5, A6): one new table through the
//! apply door.
//!
//! The route reads the stored document, adds one `tables` entry, plans, and refuses anything but
//! that one `create`. It applies only when the caller sends `"dry_run": false`, on the revision it
//! read, so a concurrent apply wins with 412 (D1). The table must name a dataset starting
//! `agent_`, which `stair deploy` keeps (gate G4). Class `Creator`: the route layer checked
//! `creator` on the path's dataset (A6); an org admin and the admin token pass (gate G3).

use axum::extract::{Path, Request, State};
use axum::http::Method;
use axum::response::Response;
use serde_json::{Map, Value};
use stair_control::pb::org::{
    ApplyOrgDocumentRequest, GetOrgDocumentRequest, PlanOrgDocumentRequest, PlanOrgDocumentResponse,
};
use stair_org::TableEntry;

use super::status::{method_not_allowed, status_response};
use super::{
    Done, OrgConfigState, apply_json, authorize, by, finish, invalid_request, plan_json, refused,
    request, segment, too_large_response,
};

/// The dataset prefix of a table this route may declare (G4): `stair deploy` carries these.
pub const AGENT_DATASET_PREFIX: &str = "agent_";
/// Tables in `agent_*` datasets one org may hold (D4).
pub const MAX_AGENT_TABLES: usize = 200;
/// Columns one declared table may have (D4).
pub const MAX_COLUMNS: usize = 64;

struct Declare {
    label: String,
    table: TableEntry,
    /// Absent means `true`: the reply is the plan and nothing is applied.
    dry_run: Option<bool>,
}

pub(super) async fn declare_table(
    State(state): State<OrgConfigState>,
    Path((org, dataset)): Path<(String, String)>,
    incoming: Request,
) -> Response {
    let (parts, body) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        let org = segment(&org)?;
        let bytes = axum::body::to_bytes(body, state.max_body_bytes)
            .await
            .map_err(|_| too_large_response(state.max_body_bytes))?;
        let ask = parse(&bytes, &dataset)?;
        let dry_run = ask.dry_run.unwrap_or(true);
        let by = if dry_run {
            None
        } else {
            Some(by(&parts.headers)?)
        };
        let stored = state
            .api
            .get(request(
                &state,
                GetOrgDocumentRequest {
                    org_id: org.clone(),
                },
            ))
            .await
            .map_err(|status| status_response(&status))?;
        let base_revision = Some(stored.revision).filter(|revision| !revision.is_empty());
        let document = with_table(&stored.document, &ask)?;
        let plan = state
            .api
            .plan(request(
                &state,
                PlanOrgDocumentRequest {
                    org_id: org.clone(),
                    document: document.clone(),
                    base_revision: base_revision.clone(),
                    deploy: false,
                    source_destination: false,
                },
            ))
            .await
            .map_err(|status| status_response(&status))?;
        additive(&plan, &ask.label)?;
        let Some(by) = by else {
            return Ok(Done {
                etag: Some(plan.revision.clone()).filter(|revision| !revision.is_empty()),
                body: plan_json(&plan),
            });
        };
        let reply = state
            .api
            .apply(request(
                &state,
                ApplyOrgDocumentRequest {
                    org_id: org,
                    document,
                    by,
                    base_revision,
                    deploy: false,
                    source_destination: false,
                    deploy_id: String::new(),
                },
            ))
            .await
            .map_err(|status| status_response(&status))?;
        Ok(Done {
            body: apply_json(&reply),
            etag: Some(reply.revision),
        })
    }
    .await;
    finish(&verb, &org, outcome)
}

fn parse(bytes: &[u8], dataset: &str) -> Result<Declare, super::ErrorResponse> {
    let shape = || {
        invalid_request(
            "The body is {\"label\", \"table\", \"dry_run\"}, and table is one tables entry.",
        )
    };
    let Ok(Value::Object(mut fields)) = serde_json::from_slice::<Value>(bytes) else {
        return Err(shape());
    };
    let label = match fields.remove("label") {
        Some(Value::String(label)) if !label.is_empty() => label,
        _ => return Err(shape()),
    };
    let mut table = match fields.remove("table") {
        Some(Value::Object(table)) => table,
        _ => return Err(shape()),
    };
    match table.get("dataset") {
        None => {
            table.insert("dataset".to_owned(), Value::String(dataset.to_owned()));
        }
        Some(Value::String(named)) if named == dataset => {}
        Some(_) => {
            return Err(invalid_request(
                "table.dataset, when sent, is the dataset in the path.",
            ));
        }
    }
    let table: TableEntry = serde_json::from_value(Value::Object(table)).map_err(|_| shape())?;
    let dry_run = match fields.remove("dry_run") {
        None => None,
        Some(Value::Bool(flag)) => Some(flag),
        Some(_) => return Err(shape()),
    };
    if !fields.is_empty() {
        return Err(shape());
    }
    let ask = Declare {
        label,
        table,
        dry_run,
    };
    let dataset = ask.table.dataset.as_ref().map(|d| d.as_str());
    if !dataset.is_some_and(|d| {
        d.len() > AGENT_DATASET_PREFIX.len() && d.starts_with(AGENT_DATASET_PREFIX)
    }) {
        return Err(invalid_request(
            "The dataset starts with agent_, the datasets stair deploy keeps.",
        ));
    }
    if ask.table.schema.is_some() {
        return Err(invalid_request("Send table.dataset, not table.schema."));
    }
    if !ask.table.indexes.is_empty() {
        return Err(invalid_request(
            "table.indexes is not taken here; a person adds indexes in the org document.",
        ));
    }
    // Only an org admin changes what fills a synced table (P12.48 ST9), and this route applies
    // as no deploy principal.
    if ask.table.from.is_some() {
        return Err(invalid_request(
            "table.from is not taken here; an org admin adds it in the org document.",
        ));
    }
    if ask.table.columns.is_empty() || ask.table.columns.len() > MAX_COLUMNS {
        return Err(invalid_request("table.columns holds 1 to 64 columns."));
    }
    Ok(ask)
}

/// The stored document with the one new entry under `tables`. Refuses a label already there and
/// an org past `MAX_AGENT_TABLES`.
fn with_table(stored: &str, ask: &Declare) -> Result<String, super::ErrorResponse> {
    let mut document = if stored.trim().is_empty() {
        Map::new()
    } else {
        match serde_json::from_str::<Value>(stored) {
            Ok(Value::Object(document)) => document,
            _ => {
                return Err(refused(
                    409,
                    "conflict",
                    "The stored org document is not a JSON object.",
                    "Fix the org document, then declare again.",
                ));
            }
        }
    };
    let tables = document
        .entry("tables")
        .or_insert_with(|| Value::Object(Map::new()));
    let Value::Object(tables) = tables else {
        return Err(refused(
            409,
            "conflict",
            "The stored org document's tables is not an object.",
            "Fix the org document, then declare again.",
        ));
    };
    if tables.contains_key(&ask.label) {
        return Err(refused(
            409,
            "conflict",
            "A table with this label is already in the org document.",
            "Pick another label.",
        ));
    }
    let agent_tables = tables
        .values()
        .filter(|entry| {
            ["dataset", "schema"].iter().any(|key| {
                entry
                    .get(key)
                    .and_then(Value::as_str)
                    .is_some_and(|d| d.starts_with(AGENT_DATASET_PREFIX))
            })
        })
        .count();
    if agent_tables >= MAX_AGENT_TABLES {
        return Err(refused(
            409,
            "conflict",
            "This org already holds 200 tables in agent_ datasets.",
            "Ask an admin to retire agent tables that are no longer used.",
        ));
    }
    let entry = serde_json::to_value(&ask.table)
        .map_err(|_| invalid_request("table is not one tables entry."))?;
    tables.insert(ask.label.clone(), entry);
    serde_json::to_string_pretty(&Value::Object(document)).map_err(|_| {
        refused(
            409,
            "conflict",
            "The org document could not be written back.",
            "Declare again.",
        )
    })
}

/// Every plan row is `unchanged` except one `create` of table `label` (D1 step 4).
fn additive(plan: &PlanOrgDocumentResponse, label: &str) -> Result<(), super::ErrorResponse> {
    if let Some(row) = plan.changes.iter().find(|row| row.action == "refused") {
        return Err(refused(
            400,
            "invalid_config",
            &row.detail,
            "Fix the table entry and declare again.",
        ));
    }
    let created = plan
        .changes
        .iter()
        .filter(|row| row.action == "create" && row.kind == "table" && row.name == label)
        .count();
    let other = plan.changes.iter().find(|row| {
        row.action != "unchanged"
            && !(row.action == "create" && row.kind == "table" && row.name == label)
    });
    match (created, other) {
        (1, None) => Ok(()),
        (_, Some(row)) => Err(refused(
            409,
            "conflict",
            &format!(
                "Declaring this table would also {} {} `{}`.",
                row.action, row.kind, row.name
            ),
            "Only a new table may change here; a person applies other changes.",
        )),
        _ => Err(refused(
            409,
            "conflict",
            "The plan does not create this table.",
            "Read the org document and declare again.",
        )),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use stair_control::pb::org::Change;

    use super::*;

    fn ask(label: &str, dataset: &str) -> Declare {
        parse(
            json!({
                "label": label,
                "table": {"kind": "operational", "key": ["id"],
                          "columns": [{"name": "id", "type": "text"}]},
            })
            .to_string()
            .as_bytes(),
            dataset,
        )
        .ok()
        .expect("a valid body")
    }

    fn row(kind: &str, name: &str, action: &str) -> Change {
        Change {
            kind: kind.to_owned(),
            name: name.to_owned(),
            action: action.to_owned(),
            detail: String::new(),
        }
    }

    #[test]
    fn va7_only_one_table_create_passes() {
        let plan = |changes| PlanOrgDocumentResponse {
            revision: "r".to_owned(),
            changes,
        };
        assert!(
            additive(
                &plan(vec![
                    row("table", "t", "create"),
                    row("sink", "s", "unchanged")
                ]),
                "t"
            )
            .is_ok()
        );
        for changes in [
            vec![row("table", "t", "create"), row("sink", "s", "change")],
            vec![row("table", "t", "create"), row("table", "u", "retire")],
            vec![row("table", "t", "create"), row("grant", "g", "create")],
            vec![row("table", "u", "create")],
            vec![],
            vec![row("document", "acme", "refused")],
        ] {
            assert!(
                additive(&plan(changes.clone()), "t").is_err(),
                "{changes:?}"
            );
        }
    }

    #[test]
    fn the_path_names_an_agent_dataset_and_the_body_no_indexes() {
        let plain = br#"{"label":"t","table":{"kind":"operational","columns":[{"name":"a","type":"text"}]}}"#;
        assert!(parse(plain, "agent_x").is_ok());
        for dataset in ["sales", "agent_", "Agent_x"] {
            assert!(parse(plain, dataset).is_err(), "{dataset}");
        }
        let other = br#"{"label":"t","table":{"kind":"operational","dataset":"agent_y","columns":[{"name":"a","type":"text"}]}}"#;
        assert!(
            parse(other, "agent_x").is_err(),
            "a body dataset other than the path's"
        );
        let same = br#"{"label":"t","table":{"kind":"operational","dataset":"agent_x","columns":[{"name":"a","type":"text"}]}}"#;
        assert!(parse(same, "agent_x").is_ok());
        let indexed = json!({"label": "t", "table": {"kind": "operational",
            "columns": [{"name": "a", "type": "text"}], "indexes": [{"columns": ["a"]}]}});
        assert!(parse(indexed.to_string().as_bytes(), "agent_x").is_err());
        let extra = json!({"label": "t", "retire": [], "table": {"kind": "operational",
            "columns": [{"name": "a", "type": "text"}]}});
        assert!(parse(extra.to_string().as_bytes(), "agent_x").is_err());
        let declared = ask("t", "agent_x");
        assert!(declared.dry_run.is_none());
        assert_eq!(
            declared.table.dataset.as_ref().map(|d| d.as_str()),
            Some("agent_x")
        );
    }

    #[test]
    fn with_table_adds_one_entry_and_keeps_the_rest() {
        let stored = r#"{"tables":{"orders":{"kind":"operational","columns":[{"name":"id","type":"text"}]}},"sinks":{"s":{"type":"x"}}}"#;
        let out: Value = serde_json::from_str(
            &with_table(stored, &ask("notes", "agent_x"))
                .ok()
                .expect("added"),
        )
        .unwrap();
        assert_eq!(out["tables"]["notes"]["dataset"], "agent_x");
        assert!(out["tables"]["orders"].is_object());
        assert_eq!(out["sinks"]["s"]["type"], "x");
        assert!(with_table(stored, &ask("orders", "agent_x")).is_err());
        let fresh: Value = serde_json::from_str(
            &with_table("", &ask("notes", "agent_x"))
                .ok()
                .expect("added"),
        )
        .unwrap();
        assert_eq!(fresh["tables"]["notes"]["kind"], "operational");
    }

    #[test]
    fn va10_the_org_cap_counts_agent_tables() {
        let mut tables = Map::new();
        for n in 0..MAX_AGENT_TABLES {
            tables.insert(format!("t{n}"), json!({"dataset": "agent_x"}));
        }
        let stored = json!({"tables": tables}).to_string();
        assert!(with_table(&stored, &ask("one_more", "agent_x")).is_err());
    }
}
