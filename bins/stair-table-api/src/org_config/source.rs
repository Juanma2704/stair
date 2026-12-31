// SPDX-License-Identifier: Apache-2.0
//! Source destinations (P14.6 E3, E7, E9; program § Table API): the two tables a connector
//! source writes and the writer principal that only they accept.
//!
//! `create` runs a declare-style apply of two marked entries on the revision it read (PD1),
//! then `make_source_writer` on the caller's own binding, then mints the principal's one token
//! and answers it sealed to the integration layer (E4). A resend with the same spec from the same creator
//! finishes any step that failed (PD4). `import` marks an existing table for the console-job
//! migration (PD10). `list`, `standing` and `delete` answer the kernel's other source calls.
//! The route layer has already refused `off` and the open build.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::extract::{Path, Request, State};
use axum::http::Method;
use axum::http::request::Parts;
use axum::response::Response;
use axum::routing::any;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use stair_codec::TableId;
use stair_control::pb::org::{
    ApplyOrgDocumentRequest, Change, GetOrgDocumentRequest, GetOrgStateRequest,
    PlanOrgDocumentRequest, PlanOrgDocumentResponse,
};
use stair_org::names::{Dataset, TableLabel, is_reserved_table_label};
use stair_org::{ColumnEntry, ColumnType, TableEntry, TableEntryKind, TableOrigin};
use stair_table::{
    CreatorState, NewSourceWriter, OrgAuthority, OrgId, OrgRole, Principal, Refusal, SourceId,
    TableError,
};

use super::declare::MAX_COLUMNS;
use super::reply::{self, Done};
use super::status::{method_not_allowed, not_found, status_response};
use super::{
    ErrorResponse, OrgConfigState, authorize, by, caller_of, invalid_request, plan_json, refused,
    request, segment, too_large_response,
};
use crate::Controller;
use crate::auth::class::{
    SOURCE_CREATE_PATH, SOURCE_IMPORT_PATH, SOURCE_LIST_PATH, SOURCE_ONE_PATH,
};
use crate::auth::classed;
use crate::config::IntegrationSources;
use crate::rest::error::{ErrorContext, to_response};
use crate::rest::list_page;
use crate::rest::reply::JSON_CONTENT_TYPE;
use crate::seal::{SealKey, SealedToken, seal};
use crate::tokens;

/// Distinct source ids one org may hold (architecture E3: as `declare_table`'s cap).
pub const MAX_SOURCE_DESTINATIONS: usize = 200;
/// How long a destination stays unclaimed before any caller may sweep it (architecture E3).
pub const UNCLAIMED: Duration = Duration::from_secs(24 * 60 * 60);
const ERRORS_SUFFIX: &str = "_source_errors";
/// Postgres's identifier limit; the errors label is the longer of the two.
const MAX_LABEL_BYTES: usize = 63;

/// What the source routes hold (review finding 24): the org wire, the authority, the token RPCs
/// and the integration layer settings.
#[derive(Clone)]
pub struct SourceState {
    pub config: OrgConfigState,
    pub authority: Arc<dyn OrgAuthority>,
    pub control: Controller,
    pub sources: Option<IntegrationSources>,
}

pub fn source_routes(state: SourceState) -> Router {
    let router = classed(Router::new(), SOURCE_CREATE_PATH, any(create));
    let router = classed(router, SOURCE_IMPORT_PATH, any(import));
    let router = classed(router, SOURCE_LIST_PATH, any(list));
    classed(router, SOURCE_ONE_PATH, any(one)).with_state(state)
}

/// Body of `POST …/source-destinations`. `dry_run` defaults to true, as `declare_table`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateDestination {
    id: String,
    label: String,
    kind: TableEntryKind,
    columns: Vec<ColumnEntry>,
    key: Vec<String>,
    #[serde(default = "yes")]
    dry_run: bool,
}

/// Body of `POST …/source-destinations/import`: an existing table and the person the kernel
/// records as its creator.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportDestination {
    id: String,
    label: String,
    creator: String,
    #[serde(default = "yes")]
    dry_run: bool,
}

fn yes() -> bool {
    true
}

/// 201 body on apply. The token is never in plain text.
#[derive(Serialize)]
struct DestinationCreated<'a> {
    id: &'a str,
    tables: &'a [String; 2],
    table_ids: [String; 2],
    principal: String,
    sealed_token: SealedToken,
    /// First create only: on a resend the kernel keeps the first row's deadline, unseen here.
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at: Option<String>,
}

/// One destination on its way in, after the route's own checks.
struct Destination {
    org: OrgId,
    id: SourceId,
    dataset: Dataset,
    /// The table's label, then its errors table's.
    labels: [String; 2],
    /// The document to plan and, unless a resend, apply.
    document: String,
    base_revision: Option<String>,
    resend: bool,
    dry_run: bool,
    /// Import only: the person the kernel records as creator.
    creator: Option<Principal>,
}

type PlanCheck = fn(&PlanOrgDocumentResponse, &[String; 2]) -> Result<(), ErrorResponse>;

async fn create(
    State(state): State<SourceState>,
    Path((org, dataset)): Path<(String, String)>,
    incoming: Request,
) -> Response {
    let (parts, body) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state.config, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        let caller = creator_caller(&parts)?;
        let key = seal_key(&state)?;
        let org = OrgId::new(segment(&org)?);
        let dataset = path_dataset(&dataset)?;
        if caller.superadmin {
            // The kernel's `make_source_writer` ignores the flag; refuse before the apply.
            let bare = Principal {
                superadmin: false,
                ..caller.clone()
            };
            let may = state
                .authority
                .can_create(&org, &bare, dataset.as_str())
                .await
                .map_err(refusal)?;
            if !may {
                return Err(table_error(TableError::Unauthorized));
            }
        }
        let bytes = axum::body::to_bytes(body, state.config.max_body_bytes)
            .await
            .map_err(|_| too_large_response(state.config.max_body_bytes))?;
        let ask: CreateDestination = serde_json::from_slice(&bytes).map_err(|_| {
            invalid_request(
                "The body is {\"id\", \"label\", \"kind\", \"columns\", \"key\", \"dry_run\"}.",
            )
        })?;
        let id = source_id(&ask.id)?;
        let labels = labels(&ask.label)?;
        if ask.columns.is_empty() || ask.columns.len() > MAX_COLUMNS {
            return Err(invalid_request("columns holds 1 to 64 columns."));
        }
        let origin = origin_of(&id, &caller);
        let table = entry(ask.kind, ask.columns, ask.key, &dataset, &origin);
        let wanted = [
            (labels[0].clone(), table),
            (labels[1].clone(), errors_entry(&dataset, &origin)),
        ];
        sweep(&state, &org, &caller).await;
        let mut stored = stored(&state, &org).await?;
        let resend = resend(&stored.tables, &id, &wanted)?;
        if !resend {
            under_cap(&stored.tables)?;
            not_exported(&stored, &labels)?;
            not_tables(&stored, &labels)?;
            stored.tables.extend(entries(wanted)?);
        }
        let base_revision = stored.revision.clone();
        let document = stored.text()?;
        let destination = Destination {
            org,
            id,
            dataset,
            labels,
            document,
            base_revision,
            resend,
            dry_run: ask.dry_run,
            creator: None,
        };
        land(&state, &parts, &caller, key, destination, two_creates).await
    }
    .await;
    finish(&verb, &org, outcome)
}

/// The import route (PD10): a `user:` caller whose org role is `admin`, so a superadmin, the
/// admin token or a service token never starts an import the kernel would refuse halfway.
async fn import(
    State(state): State<SourceState>,
    Path((org, dataset)): Path<(String, String)>,
    incoming: Request,
) -> Response {
    let (parts, body) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state.config, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        let caller = caller_of(&parts);
        if caller == Principal::admin() {
            return Err(admin_token_refused());
        }
        if !caller.principal.starts_with("user:") {
            return Err(creator_refused());
        }
        let key = seal_key(&state)?;
        let org = OrgId::new(segment(&org)?);
        let role = state.authority.role(&org, &caller).await.map_err(refusal)?;
        if role != Some(OrgRole::Admin) {
            return Err(table_error(TableError::Unauthorized));
        }
        let dataset = path_dataset(&dataset)?;
        let bytes = axum::body::to_bytes(body, state.config.max_body_bytes)
            .await
            .map_err(|_| too_large_response(state.config.max_body_bytes))?;
        let ask: ImportDestination = serde_json::from_slice(&bytes).map_err(|_| {
            invalid_request("The body is {\"id\", \"label\", \"creator\", \"dry_run\"}.")
        })?;
        let id = source_id(&ask.id)?;
        let labels = labels(&ask.label)?;
        let creator = member_principal(&ask.creator)?;
        match state.authority.role(&org, &creator).await {
            Ok(Some(_)) => {}
            Ok(None)
            | Err(Refusal {
                error: TableError::NotFound,
                ..
            }) => return Err(invalid_request("creator is not a member of this org.")),
            Err(other) => return Err(refusal(other)),
        }
        sweep(&state, &org, &caller).await;
        let mut stored = stored(&state, &org).await?;
        let (label, existing) = stored
            .tables
            .iter()
            .find(|(label, _)| label.eq_ignore_ascii_case(&labels[0]))
            .ok_or_else(|| {
                refused(
                    404,
                    "not_found",
                    "No table with this label is in the org document.",
                    "Name an existing table.",
                )
            })?;
        let mut existing: TableEntry = serde_json::from_value(existing.clone())
            .map_err(|_| conflict("The stored table entry does not decode."))?;
        if existing.dataset_or_default() != dataset {
            return Err(invalid_request("The table is not in the path's dataset."));
        }
        let had_origin = existing.origin.is_some();
        let origin = origin_of(&id, &creator);
        existing.origin = Some(origin.clone());
        let wanted = [
            (label.clone(), existing),
            (labels[1].clone(), errors_entry(&dataset, &origin)),
        ];
        let labels = [label.clone(), labels[1].clone()];
        let resend = resend(&stored.tables, &id, &wanted)?;
        if !resend {
            if had_origin {
                return Err(conflict("This table already belongs to a source."));
            }
            under_cap(&stored.tables)?;
            not_exported(&stored, &labels)?;
            not_tables(&stored, std::slice::from_ref(&labels[1]))?;
            stored.tables.extend(entries(wanted)?);
        }
        let base_revision = stored.revision.clone();
        let document = stored.text()?;
        let destination = Destination {
            org,
            id,
            dataset,
            labels,
            document,
            base_revision,
            resend,
            dry_run: ask.dry_run,
            creator: Some(creator),
        };
        land(&state, &parts, &caller, key, destination, one_create).await
    }
    .await;
    finish(&verb, &org, outcome)
}

/// `GET /v1/orgs/{org}/source-destinations`: the kernel's rows for an org admin, paged like
/// `list_members` (review finding 13). The admin token is refused.
async fn list(
    State(state): State<SourceState>,
    Path(org): Path<String>,
    incoming: Request,
) -> Response {
    let (parts, _) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state.config, &parts)?;
        if parts.method != Method::GET {
            return Err(method_not_allowed("GET"));
        }
        let caller = caller_of(&parts);
        if caller == Principal::admin() {
            return Err(admin_token_refused());
        }
        seal_key(&state)?;
        let org = OrgId::new(segment(&org)?);
        let page = list_page(parts.uri.query().unwrap_or("")).map_err(table_error)?;
        let rows = state
            .authority
            .list_source_writers(&org, &caller, page)
            .await
            .map_err(refusal)?;
        let rows: Vec<Value> = rows
            .iter()
            .map(|row| {
                json!({
                    "id": row.id.as_str(),
                    "principal": row.principal,
                    "creator": row.creator,
                    "dataset": row.dataset,
                    "table_ids": row.tables.iter().map(table_id_text).collect::<Vec<_>>(),
                    "created_at": millis_text(row.created_at),
                    "claimed_at": row.claimed_at.map(millis_text),
                    "expired": row.expired,
                })
            })
            .collect();
        Ok(reply::success(Done {
            etag: None,
            body: json!({ "source_destinations": rows }).to_string(),
        }))
    }
    .await;
    finish(&verb, &org, outcome)
}

/// `GET` (standing, E9) and `DELETE` (E7) of one destination.
async fn one(
    State(state): State<SourceState>,
    Path((org, id)): Path<(String, String)>,
    incoming: Request,
) -> Response {
    let (parts, _) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state.config, &parts)?;
        seal_key(&state)?;
        let caller = caller_of(&parts);
        let org = OrgId::new(segment(&org)?);
        let id = SourceId::parse(&id).ok_or_else(not_found)?;
        match parts.method {
            Method::GET => standing(&state, &org, &caller, &id).await,
            Method::DELETE => delete(&state, &org, &caller, &id).await,
            _ => Err(method_not_allowed("GET, DELETE")),
        }
    }
    .await;
    finish(&verb, &org, outcome)
}

/// The kernel answers only the bound principal `service:src-<id>`, and records the claim.
async fn standing(
    state: &SourceState,
    org: &OrgId,
    caller: &Principal,
    id: &SourceId,
) -> Result<Response, ErrorResponse> {
    let standing = state
        .authority
        .source_standing(org, caller, id)
        .await
        .map_err(refusal)?;
    let creator_state = match standing.creator_state {
        CreatorState::Active => "active",
        CreatorState::Removed => "removed",
    };
    Ok(reply::success(Done {
        etag: None,
        body: json!({
            "id": id.as_str(),
            "dataset": standing.dataset,
            "table_ids": standing.tables.iter().map(table_id_text).collect::<Vec<_>>(),
            "creator": standing.creator,
            "creator_state": creator_state,
            "writer": standing.writer,
        })
        .to_string(),
    }))
}

/// `remove_source_writer`, then every `src-<id>` token revoked; 204 whether or not the kernel
/// row still existed, so a second delete is harmless (review finding 25). The tables stay (D4).
async fn delete(
    state: &SourceState,
    org: &OrgId,
    caller: &Principal,
    id: &SourceId,
) -> Result<Response, ErrorResponse> {
    state
        .authority
        .remove_source_writer(org, caller, id)
        .await
        .map_err(refusal)?;
    tokens::revoke_source_tokens(&mut state.control.clone(), org, id)
        .await
        .map_err(table_error)?;
    Ok(reply::build(204, Vec::new(), String::new()))
}

/// Plan, then (not on a dry run) apply unless a resend, the kernel call, the mint and the seal
/// (program `create` steps 7 to 11).
async fn land(
    state: &SourceState,
    parts: &Parts,
    caller: &Principal,
    key: &SealKey,
    d: Destination,
    check: PlanCheck,
) -> Result<Response, ErrorResponse> {
    let plan = state
        .config
        .api
        .plan(request(
            &state.config,
            PlanOrgDocumentRequest {
                org_id: d.org.as_str().to_owned(),
                document: d.document.clone(),
                base_revision: d.base_revision.clone(),
                deploy: false,
                source_destination: true,
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    if !d.resend {
        check(&plan, &d.labels)?;
    }
    if d.dry_run {
        return Ok(reply::success(Done {
            etag: Some(plan.revision.clone()).filter(|revision| !revision.is_empty()),
            body: plan_json(&plan),
        }));
    }
    let ids = if d.resend {
        ids_from_state(state, &d).await?
    } else {
        ids_from_apply(state, parts, &d).await?
    };
    let tables = [table_id(&ids[0])?, table_id(&ids[1])?];
    let writer = NewSourceWriter {
        id: &d.id,
        dataset: d.dataset.as_str(),
        tables: &tables,
        unclaimed: UNCLAIMED,
        creator: d.creator.as_ref(),
    };
    state
        .authority
        .make_source_writer(&d.org, caller, &writer)
        .await
        .map_err(refusal)?;
    let token = tokens::mint_source_token(&mut state.control.clone(), &d.org, &d.id)
        .await
        .map_err(table_error)?;
    let sealed = seal(key, &d.org, &d.id, &token).map_err(|_| internal())?;
    drop(token);
    let body = DestinationCreated {
        id: d.id.as_str(),
        tables: &d.labels,
        table_ids: ids,
        principal: format!("service:{}", tokens::source_token_name(&d.id)),
        sealed_token: sealed,
        expires_at: (!d.resend).then(|| {
            DateTime::<Utc>::from(SystemTime::now() + UNCLAIMED)
                .to_rfc3339_opts(SecondsFormat::Secs, true)
        }),
    };
    let body = serde_json::to_string(&body).map_err(|_| internal())?;
    Ok(reply::build(
        201,
        vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())],
        body,
    ))
}

/// Applies on the revision read, with `source_destination` set, and takes both ids from the
/// reply by label (review finding 7).
async fn ids_from_apply(
    state: &SourceState,
    parts: &Parts,
    d: &Destination,
) -> Result<[String; 2], ErrorResponse> {
    let reply = state
        .config
        .api
        .apply(request(
            &state.config,
            ApplyOrgDocumentRequest {
                org_id: d.org.as_str().to_owned(),
                document: d.document.clone(),
                by: by(&parts.headers)?,
                base_revision: d.base_revision.clone(),
                deploy: false,
                source_destination: true,
                deploy_id: String::new(),
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    let id_of = |label: &str| {
        reply
            .tables
            .iter()
            .find(|table| table.name == label && !table.table_id.is_empty())
            .map(|table| table.table_id.clone())
            .ok_or_else(missing_id)
    };
    Ok([id_of(&d.labels[0])?, id_of(&d.labels[1])?])
}

/// A resend skips the apply and reads both ids from the org state.
async fn ids_from_state(
    state: &SourceState,
    d: &Destination,
) -> Result<[String; 2], ErrorResponse> {
    let reply = state
        .config
        .api
        .state(request(
            &state.config,
            GetOrgStateRequest {
                org_id: d.org.as_str().to_owned(),
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    let id_of = |label: &str| {
        reply
            .rows
            .iter()
            .find(|row| row.kind == "table" && row.name == label && !row.table_id.is_empty())
            .map(|row| row.table_id.clone())
            .ok_or_else(missing_id)
    };
    Ok([id_of(&d.labels[0])?, id_of(&d.labels[1])?])
}

/// Best effort (step 4): the kernel removes expired unclaimed rows; their tokens are revoked.
async fn sweep(state: &SourceState, org: &OrgId, caller: &Principal) {
    let swept = match state.authority.sweep_source_writers(org, caller).await {
        Ok(swept) => swept,
        Err(refusal) => {
            tracing::warn!(error = ?refusal.error, "the source sweep failed");
            return;
        }
    };
    let mut control = state.control.clone();
    for id in swept {
        if let Err(error) = tokens::revoke_source_tokens(&mut control, org, &id).await {
            tracing::warn!(
                source = id.as_str(),
                ?error,
                "a swept source kept its tokens"
            );
        }
    }
}

/// The stored document, its `tables` taken out to read and extend, and its revision.
struct Stored {
    rest: Map<String, Value>,
    tables: Map<String, Value>,
    revision: Option<String>,
}

impl Stored {
    /// The document with its tables put back.
    fn text(mut self) -> Result<String, ErrorResponse> {
        self.rest
            .insert("tables".to_owned(), Value::Object(self.tables));
        serde_json::to_string_pretty(&self.rest).map_err(|_| internal())
    }
}

async fn stored(state: &SourceState, org: &OrgId) -> Result<Stored, ErrorResponse> {
    let reply = state
        .config
        .api
        .get(request(
            &state.config,
            GetOrgDocumentRequest {
                org_id: org.as_str().to_owned(),
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    let mut rest = if reply.document.trim().is_empty() {
        Map::new()
    } else {
        match serde_json::from_str::<Value>(&reply.document) {
            Ok(Value::Object(document)) => document,
            _ => return Err(conflict("The stored org document is not a JSON object.")),
        }
    };
    let tables = match rest.remove("tables") {
        None => Map::new(),
        Some(Value::Object(tables)) => tables,
        Some(_) => {
            return Err(conflict(
                "The stored org document's tables is not an object.",
            ));
        }
    };
    Ok(Stored {
        rest,
        tables,
        revision: Some(reply.revision).filter(|revision| !revision.is_empty()),
    })
}

/// Entries marked with `id` (step 5). `Ok(true)`: exactly the wanted two, same spec and
/// creator, so a resend; `Ok(false)`: none; anything else is `source_id_taken` (review finding 9).
fn resend(
    tables: &Map<String, Value>,
    id: &SourceId,
    wanted: &[(String, TableEntry); 2],
) -> Result<bool, ErrorResponse> {
    let marked: Vec<(&String, TableEntry)> = tables
        .iter()
        .filter_map(|(label, entry)| {
            let entry: TableEntry = serde_json::from_value(entry.clone()).ok()?;
            (entry.origin.as_ref()?.source == id.as_str()).then_some((label, entry))
        })
        .collect();
    if marked.is_empty() {
        return Ok(false);
    }
    let same = marked.len() == 2
        && wanted.iter().all(|(label, want)| {
            marked.iter().any(|(have_label, have)| {
                have_label.eq_ignore_ascii_case(label)
                    && have.kind == want.kind
                    && have.columns == want.columns
                    && have.key == want.key
                    && have.dataset_or_default() == want.dataset_or_default()
                    && have.origin == want.origin
            })
        });
    if same {
        Ok(true)
    } else {
        Err(table_error(TableError::SourceIdTaken))
    }
}

/// Distinct `origin.source` ids, not tables (review finding 25), against the cap.
fn under_cap(tables: &Map<String, Value>) -> Result<(), ErrorResponse> {
    let ids: BTreeSet<&str> = tables
        .values()
        .filter_map(|entry| entry.get("origin")?.get("source")?.as_str())
        .collect();
    if ids.len() >= MAX_SOURCE_DESTINATIONS {
        return Err(refused(
            409,
            "source_limit",
            "This org already holds 200 source destinations.",
            "Delete sources that are no longer used, then create again.",
        ));
    }
    Ok(())
}

fn named(labels: &[String], name: &str) -> bool {
    labels.iter().any(|label| label.eq_ignore_ascii_case(name))
}

/// No label is exported by a webhook sink: a source table on such a label would loop through
/// the sink until the next apply refuses the org.
fn not_exported(stored: &Stored, labels: &[String]) -> Result<(), ErrorResponse> {
    let exported = stored
        .rest
        .get("sinks")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(Map::values)
        .filter(|sink| sink.get("type").and_then(Value::as_str) == Some("webhook"))
        .flat_map(|sink| {
            sink.get("exports")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter_map(Value::as_str)
        .any(|name| named(labels, name));
    if exported {
        return Err(conflict("A webhook sink already exports this label."));
    }
    Ok(())
}

/// No label is already a table.
fn not_tables(stored: &Stored, labels: &[String]) -> Result<(), ErrorResponse> {
    if stored.tables.keys().any(|label| named(labels, label)) {
        return Err(refused(
            409,
            "table_exists",
            "A table with this label is already in the org document.",
            "Pick another label.",
        ));
    }
    Ok(())
}

/// The wanted entries as document values.
fn entries(wanted: [(String, TableEntry); 2]) -> Result<Vec<(String, Value)>, ErrorResponse> {
    wanted
        .into_iter()
        .map(|(label, entry)| Ok((label, serde_json::to_value(entry).map_err(|_| internal())?)))
        .collect()
}

/// Every plan row is `unchanged` except the two table creates (create step 7).
fn two_creates(plan: &PlanOrgDocumentResponse, labels: &[String; 2]) -> Result<(), ErrorResponse> {
    plan_rows(
        plan,
        labels,
        |row| row.action == "create" && labels.contains(&row.name),
        2,
    )
}

/// Import: the errors table's create, and the marked table unchanged or changed.
fn one_create(plan: &PlanOrgDocumentResponse, labels: &[String; 2]) -> Result<(), ErrorResponse> {
    let ours = |row: &Change| {
        (row.action == "create" && row.name == labels[1])
            || (row.name == labels[0] && row.action == "change")
    };
    plan_rows(plan, labels, ours, 1)?;
    let errors_created = plan
        .changes
        .iter()
        .any(|row| row.kind == "table" && row.action == "create" && row.name == labels[1]);
    if errors_created {
        Ok(())
    } else {
        Err(conflict("The plan does not create the errors table."))
    }
}

/// No refused row; only `ours` table rows change, and `at_least` of them do.
fn plan_rows(
    plan: &PlanOrgDocumentResponse,
    labels: &[String; 2],
    ours: impl Fn(&Change) -> bool,
    at_least: usize,
) -> Result<(), ErrorResponse> {
    if let Some(row) = plan.changes.iter().find(|row| row.action == "refused") {
        return Err(refused(
            400,
            "invalid_config",
            &row.detail,
            "Fix the table spec and send it again.",
        ));
    }
    let ours = |row: &Change| row.kind == "table" && ours(row);
    if let Some(row) = plan
        .changes
        .iter()
        .find(|row| row.action != "unchanged" && !ours(row))
    {
        return Err(conflict(&format!(
            "This destination would also {} {} `{}`.",
            row.action, row.kind, row.name
        )));
    }
    if plan.changes.iter().filter(|row| ours(row)).count() < at_least {
        return Err(conflict(&format!(
            "The plan does not create `{}`.",
            labels.join("` and `")
        )));
    }
    Ok(())
}

/// The asked table, marked.
fn entry(
    kind: TableEntryKind,
    columns: Vec<ColumnEntry>,
    key: Vec<String>,
    dataset: &Dataset,
    origin: &TableOrigin,
) -> TableEntry {
    TableEntry {
        kind,
        write: None,
        key,
        columns,
        partition: None,
        indexes: Vec::new(),
        dataset: Some(dataset.clone()),
        schema: None,
        origin: Some(origin.clone()),
        from: None,
        move_edits: Default::default(),
    }
}

/// The errors table (PD9): fixed columns with no free text, key `(run_id, seq)`, Operational.
fn errors_entry(dataset: &Dataset, origin: &TableOrigin) -> TableEntry {
    let column = |name: &str, ty: ColumnType, nullable: bool| ColumnEntry {
        name: name.to_owned(),
        ty,
        nullable,
    };
    let columns = vec![
        column("source_id", ColumnType::Text, true),
        column("run_id", ColumnType::Text, false),
        column("seq", ColumnType::Bigint, false),
        column("started_at", ColumnType::Timestamptz, true),
        column("finished_at", ColumnType::Timestamptz, true),
        column("kind", ColumnType::Text, true),
        column("code", ColumnType::Text, true),
        column("source_ref", ColumnType::Text, true),
        column("written", ColumnType::Bigint, true),
        column("refused", ColumnType::Bigint, true),
        column("state", ColumnType::Text, true),
    ];
    let key = vec!["run_id".to_owned(), "seq".to_owned()];
    entry(TableEntryKind::Operational, columns, key, dataset, origin)
}

/// The `origin` a destination of `creator` carries. A person has no key id.
fn origin_of(id: &SourceId, creator: &Principal) -> TableOrigin {
    TableOrigin {
        source: id.as_str().to_owned(),
        creator: creator.principal.clone(),
        key: creator.key.as_ref().map(|key| key.as_str().to_owned()),
    }
}

/// Step 1 (review finding 1): a person on their own or a delegated token, or a key (P13.10 D8).
/// The kernel refuses a `service:` caller that is no key; a deployment-wide token stops here.
fn creator_caller(parts: &Parts) -> Result<Principal, ErrorResponse> {
    let caller = caller_of(parts);
    if caller == Principal::admin() {
        return Err(admin_token_refused());
    }
    let service = caller.principal.starts_with("service:") && !caller.superadmin;
    if service || caller.principal.starts_with("user:") {
        Ok(caller)
    } else {
        Err(creator_refused())
    }
}

/// Step 2: without both settings every source route answers `sources_need_integrations`.
fn seal_key(state: &SourceState) -> Result<&SealKey, ErrorResponse> {
    state
        .sources
        .as_ref()
        .map(|sources| &sources.seal_key)
        .ok_or_else(|| {
            refused(
                503,
                "sources_need_integrations",
                "Sources are not configured on this deployment.",
                "Set STAIR_INTEGRATIONS_SOURCES_URL and STAIR_INTEGRATIONS_SEAL_KEY.",
            )
        })
}

fn source_id(text: &str) -> Result<SourceId, ErrorResponse> {
    SourceId::parse(text)
        .ok_or_else(|| invalid_request("id is 8 to 32 lower-case letters and digits."))
}

fn path_dataset(text: &str) -> Result<Dataset, ErrorResponse> {
    Dataset::parse(text).map_err(|_| invalid_request("The path's dataset is not a dataset name."))
}

/// The table's label and its errors table's, folded; both must parse and fit (step 3).
fn labels(label: &str) -> Result<[String; 2], ErrorResponse> {
    let invalid = || {
        refused(
            400,
            "invalid_label",
            "The label is not a table label.",
            "Use lower-case letters, digits and underscores, starting with a letter.",
        )
    };
    let table = TableLabel::parse(label).map_err(|_| invalid())?;
    if is_reserved_table_label(&table) {
        return Err(invalid());
    }
    let errors =
        TableLabel::parse(&format!("{}{ERRORS_SUFFIX}", table.as_str())).map_err(|_| invalid())?;
    if errors.as_str().len() > MAX_LABEL_BYTES {
        return Err(refused(
            400,
            "label_too_long",
            "The label with _source_errors is over 63 bytes.",
            "Pick a shorter label.",
        ));
    }
    Ok([table.as_str().to_owned(), errors.as_str().to_owned()])
}

/// The import's creator: a `user:` principal.
fn member_principal(text: &str) -> Result<Principal, ErrorResponse> {
    text.strip_prefix("user:")
        .and_then(|id| Principal::user(id, false))
        .ok_or_else(|| invalid_request("creator is a user: principal."))
}

fn table_id(text: &str) -> Result<TableId, ErrorResponse> {
    uuid::Uuid::parse_str(text)
        .map(|id| TableId(id.into_bytes()))
        .map_err(|_| missing_id())
}

fn table_id_text(id: &TableId) -> String {
    uuid::Uuid::from_bytes(id.0).to_string()
}

fn millis_text(ms: i64) -> Option<String> {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|at| at.to_rfc3339_opts(SecondsFormat::Millis, true))
}

fn refusal(refusal: Refusal) -> ErrorResponse {
    to_response(
        &refusal,
        &ErrorContext {
            had_idempotency_key: false,
        },
    )
}

fn table_error(error: TableError) -> ErrorResponse {
    refusal(Refusal {
        error,
        schema_revision: None,
        token_decoded: false,
    })
}

fn admin_token_refused() -> ErrorResponse {
    refused(
        403,
        "admin_token_refused",
        "The admin token does not reach source destinations.",
        "Send a person's own token.",
    )
}

fn creator_refused() -> ErrorResponse {
    refused(
        403,
        "source_creator_refused",
        "A deployment-wide service token does not create source destinations.",
        "Send a person's own token or an API key.",
    )
}

fn conflict(message: &str) -> ErrorResponse {
    refused(
        409,
        "conflict",
        message,
        "Read the org document and send again.",
    )
}

fn missing_id() -> ErrorResponse {
    tracing::error!("a source destination's table id is missing");
    internal()
}

fn internal() -> ErrorResponse {
    refused(
        500,
        "internal",
        "Internal error.",
        "Send the same request again.",
    )
}

/// Logs the verb, org and status only: never a body, so never a token.
fn finish(verb: &str, org: &str, outcome: Result<Response, ErrorResponse>) -> Response {
    match outcome {
        Ok(response) => {
            let status = response.status().as_u16();
            tracing::info!(verb, org = ?org, status, "source destination");
            response
        }
        Err(error) => {
            tracing::info!(verb, org = ?org, status = error.status, "source destination");
            reply::failure(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_fold_and_the_errors_label_must_fit() {
        assert_eq!(
            labels("Orders").ok().unwrap(),
            ["orders".to_owned(), "orders_source_errors".to_owned()]
        );
        let longest = "a".repeat(MAX_LABEL_BYTES - ERRORS_SUFFIX.len());
        assert!(labels(&longest).is_ok());
        let too_long = labels(&format!("{longest}a")).err().unwrap();
        assert!(
            too_long.body.contains("label_too_long"),
            "{}",
            too_long.body
        );
        for bad in ["", "1abc", "a.b", "pg_x", "runs"] {
            let refusal = labels(bad).err().unwrap();
            assert!(
                refusal.body.contains("invalid_label"),
                "{bad}: {}",
                refusal.body
            );
        }
    }

    #[test]
    fn the_errors_table_has_no_free_text_column_and_keys_run_and_seq() {
        let origin = TableOrigin {
            source: "abcdefgh12".to_owned(),
            creator: "user:ana".to_owned(),
            key: None,
        };
        let errors = errors_entry(&Dataset::parse("sales").unwrap(), &origin);
        assert_eq!(errors.kind, TableEntryKind::Operational);
        assert_eq!(errors.key, ["run_id", "seq"]);
        assert_eq!(errors.columns.len(), 11);
        assert_eq!(errors.origin, Some(origin));
    }

    fn key_caller(superadmin: bool) -> Principal {
        Principal {
            key: stair_table::KeyId::parse("0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f"),
            ..Principal::service("bot", superadmin).expect("a service principal")
        }
    }

    fn parts_of(caller: Principal) -> Parts {
        let mut request = axum::http::Request::new(());
        request.extensions_mut().insert(caller);
        request.into_parts().0
    }

    #[test]
    fn p1310_a_person_or_a_key_creates_a_destination_and_a_deployment_token_does_not() {
        for caller in [
            Principal::user("ana", false).expect("a user"),
            key_caller(false),
            Principal::service("unmarked", false).expect("a secret with no id"),
        ] {
            let name = caller.principal.clone();
            assert!(creator_caller(&parts_of(caller)).is_ok(), "{name}");
        }
        for caller in [key_caller(true), Principal::admin()] {
            let name = caller.principal.clone();
            assert!(creator_caller(&parts_of(caller)).is_err(), "{name}");
        }
    }

    #[test]
    fn p1310_the_origin_of_a_key_carries_its_id_and_a_persons_does_not() {
        let id = SourceId::parse("abcdefgh12").expect("a source id");
        let key = origin_of(&id, &key_caller(false));
        assert_eq!(key.creator, "service:bot");
        assert_eq!(
            key.key.as_deref(),
            Some("0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f")
        );
        let person = origin_of(&id, &Principal::user("ana", false).expect("a user"));
        assert_eq!(person.key, None);
    }

    #[test]
    fn an_import_creator_is_a_user_principal() {
        assert_eq!(
            member_principal("user:ana").ok().unwrap().principal,
            "user:ana"
        );
        for bad in ["agent:bot", "service:x", "ana", "user:", "user:a b"] {
            assert!(member_principal(bad).is_err(), "{bad}");
        }
    }
}
