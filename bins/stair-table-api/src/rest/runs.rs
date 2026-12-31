// SPDX-License-Identifier: Apache-2.0
//! The run routes (P12.46 SA10). Org admin or `writer`, as for `GET …/logs` (P21.1 D7).

use std::sync::Arc;

use axum::Router;
use axum::extract::{Path, Request, State};
use axum::http::Method as HttpMethod;
use axum::http::request::Parts;
use axum::response::Response;
use axum::routing::any;
use chrono::{DateTime, SecondsFormat};
use serde_json::{Map, Value, json};
use stair_org::{BatchWork, Every, Refresh};
use stair_table::{
    AuthMode, Cancel, OrgDatabases, OrgId, Principal, Run, RunCause, RunFilter, RunKind, SlotKey,
    SlotState, TableError, TableService,
};
use uuid::Uuid;

use super::error::{
    ErrorContext, excluded, invalid_filter, no_run, plain, run_not_pending, to_response,
};
use super::reply::{JSON_CONTENT_TYPE, page_headers, respond};
use super::run_log::is_source;
use super::{AppState, caller, path_segment, url_within_limit};
use crate::auth::class::{RUN_CANCEL_PATH, RUN_PATH, RUNS_PATH, SCHEDULES_PATH, classed};

/// Runs of one page when the request names no `limit`.
const DEFAULT_LIMIT: u64 = 100;
const EXPECTED_FILTERS: &str = "Filter with kind (function or pipeline), status, function, \
    pipeline, view, schedule, since and until (ISO 8601 or microseconds since 1970), and page \
    with limit and offset. Send each key once.";

#[derive(Clone)]
pub struct RunsState {
    pub app: AppState,
    pub orgs: Arc<OrgDatabases>,
}

/// The four routes. Layer the credential check over them, as over the data routes.
pub fn routes(state: RunsState) -> Router {
    let router = Router::new();
    let router = classed(router, SCHEDULES_PATH, any(schedules));
    let router = classed(router, RUNS_PATH, any(runs));
    let router = classed(router, RUN_PATH, any(one_run));
    classed(router, RUN_CANCEL_PATH, any(cancel)).with_state(state)
}

async fn schedules(
    State(state): State<RunsState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let (org, principal) = match admit(&state.app, &parts, HttpMethod::GET, org) {
        Ok(admitted) => admitted,
        Err(error) => return fail(error),
    };
    if parts.uri.query().is_some_and(|query| !query.is_empty()) {
        return invalid_filter("This route takes no query.");
    }
    let bounds = &state.app.limits.bounds;
    match state.orgs.schedules(&org, &principal, bounds).await {
        Ok(states) => {
            let rows: Vec<Value> = states.iter().filter_map(schedule_json).collect();
            ok(&Value::Array(rows), Vec::new())
        }
        Err(error) => fail(error),
    }
}

async fn runs(
    State(state): State<RunsState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let (org, principal) = match admit(&state.app, &parts, HttpMethod::GET, org) {
        Ok(admitted) => admitted,
        Err(error) => return fail(error),
    };
    let raw = parts.uri.query().unwrap_or("");
    let bounds = &state.app.limits.bounds;
    let Some(mut filter) = run_filter(raw, bounds.max_rows) else {
        return invalid_filter(EXPECTED_FILTERS);
    };
    let limit = filter.limit;
    // One more than the page says whether another follows.
    filter.limit = limit.saturating_add(1);
    match state.orgs.runs(&org, &principal, bounds, &filter).await {
        Ok(mut found) => {
            let size = usize::try_from(limit).unwrap_or(usize::MAX);
            let more = found.len() > size;
            found.truncate(size);
            // `limit=0` has no next page: its link would name this one again.
            let headers = if more && limit > 0 {
                page_headers(parts.uri.path(), raw, filter.offset, u64::from(limit))
            } else {
                Vec::new()
            };
            let rows = found.iter().map(|run| Value::Object(run_json(run)));
            ok(&Value::Array(rows.collect()), headers)
        }
        Err(error) => fail(error),
    }
}

async fn one_run(
    State(state): State<RunsState>,
    Path((org, id)): Path<(String, String)>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let (org, principal) = match admit(&state.app, &parts, HttpMethod::GET, org) {
        Ok(admitted) => admitted,
        Err(error) => return fail(error),
    };
    let Ok(id) = Uuid::parse_str(&id) else {
        return no_run();
    };
    let bounds = &state.app.limits.bounds;
    match state.orgs.one_run(&org, &principal, bounds, id).await {
        Ok(Some(run)) => ok(&detail_json(&run), Vec::new()),
        Ok(None) => no_run(),
        Err(error) => fail(error),
    }
}

async fn cancel(
    State(state): State<RunsState>,
    Path((org, id)): Path<(String, String)>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let (org, principal) = match admit(&state.app, &parts, HttpMethod::POST, org) {
        Ok(admitted) => admitted,
        Err(error) => return fail(error),
    };
    let Ok(id) = Uuid::parse_str(&id) else {
        return no_run();
    };
    let bounds = &state.app.limits.bounds;
    match state.orgs.cancel_run(&org, &principal, bounds, id).await {
        Ok(Cancel::Canceled) => respond(204, Vec::new(), String::new()),
        Ok(Cancel::NotPending(status)) => run_not_pending(status.as_str()),
        Ok(Cancel::Missing) => no_run(),
        Err(error) => fail(error),
    }
}

/// Method, URL, org and caller; P21.1 D7 also refuses the admin token, delegates and sources.
fn admit(
    app: &AppState,
    parts: &Parts,
    method: HttpMethod,
    org: String,
) -> Result<(OrgId, Principal), TableError> {
    url_within_limit(app, parts)?;
    if parts.method != method {
        return Err(excluded());
    }
    let org = OrgId::new(path_segment(org)?);
    let principal = caller(app, parts, &org)?;
    let refused =
        principal == Principal::admin() || principal.via.is_some() || is_source(&principal);
    if app.auth_mode == AuthMode::Enforce && refused {
        return Err(TableError::Unauthorized);
    }
    Ok((org, principal))
}

/// `None` for an unknown or repeated key, or a value that is not of its type.
fn run_filter(raw: &str, max_rows: u64) -> Option<RunFilter> {
    let mut filter = RunFilter::default();
    let mut limit = None;
    let mut seen = Vec::new();
    for (key, value) in form_urlencoded::parse(raw.as_bytes()) {
        if seen.contains(&key) {
            return None;
        }
        let name = || path_segment(value.to_string()).ok();
        match &*key {
            "kind" => filter.kind = Some(value.parse().ok()?),
            "status" => filter.status = Some(value.parse().ok()?),
            "function" => filter.function = Some(name()?),
            "pipeline" => filter.pipeline = Some(name()?),
            "view" => filter.view = Some(name()?),
            "schedule" => filter.schedule = Some(name()?),
            "since" => filter.since = Some(TableService::instant_micros(&value)?),
            "until" => filter.until = Some(TableService::instant_micros(&value)?),
            "limit" => limit = Some(value.parse::<u64>().ok()?),
            "offset" => filter.offset = value.parse().ok()?,
            _ => return None,
        }
        seen.push(key);
    }
    let limit = limit.unwrap_or(DEFAULT_LIMIT).min(max_rows);
    filter.limit = u32::try_from(limit).unwrap_or(u32::MAX);
    Some(filter)
}

fn ok(body: &Value, mut headers: Vec<(String, String)>) -> Response {
    headers.push(("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned()));
    respond(200, headers, body.to_string())
}

fn fail(error: TableError) -> Response {
    let response = to_response(
        &plain(error),
        &ErrorContext {
            had_idempotency_key: false,
        },
    );
    respond(response.status, response.headers, response.body)
}

/// Microseconds since 1970 as RFC 3339 UTC; `null` for none.
fn time(micros: Option<i64>) -> Value {
    micros
        .and_then(DateTime::from_timestamp_micros)
        .map_or(Value::Null, |at| {
            Value::String(at.to_rfc3339_opts(SecondsFormat::Micros, true))
        })
}

/// `stair-batch`'s duration grammar, which this process does not link.
fn every_micros(every: &str) -> Option<i64> {
    let units = [
        ("ms", 1_000_i64),
        ("s", 1_000_000),
        ("m", 60_000_000),
        ("h", 3_600_000_000),
        ("d", 86_400_000_000),
    ];
    let (digits, unit) = units
        .iter()
        .find_map(|(suffix, unit)| Some((every.strip_suffix(suffix)?, *unit)))?;
    let count = digits.trim().parse::<u64>().ok()?;
    i64::try_from(count).ok()?.checked_mul(unit)
}

/// One schedule or pipeline. `None` for the document's own row.
fn schedule_json(state: &SlotState) -> Option<Value> {
    let slot = &state.slot;
    let (kind, name) = match &slot.key {
        SlotKey::Document => return None,
        SlotKey::Schedule(name) => (RunKind::Function, name),
        SlotKey::Pipeline(name) => (RunKind::Pipeline, name),
    };
    let mut row = Map::new();
    row.insert("name".to_owned(), json!(name));
    let kind = match kind {
        RunKind::Function => "schedule",
        RunKind::Pipeline => "pipeline",
    };
    row.insert("kind".to_owned(), json!(kind));
    let every = |row: &mut Map<String, Value>, grid: &Every| {
        row.insert("every".to_owned(), json!(grid.every));
        if let Some(offset) = &grid.offset {
            row.insert("offset".to_owned(), json!(offset));
        }
        every_micros(&grid.every)
    };
    // A declaration this release cannot read still lists by name.
    let spacing = match serde_json::from_str::<BatchWork>(&slot.declaration) {
        Ok(BatchWork::Schedule(schedule)) => {
            row.insert("function".to_owned(), json!(schedule.call.function));
            every(&mut row, &schedule.every)
        }
        Ok(BatchWork::Pipeline { refresh, views, .. }) => {
            let views: Vec<&str> = views.iter().map(|view| view.name.as_str()).collect();
            row.insert("views".to_owned(), json!(views));
            match refresh {
                Refresh::Every(grid) => every(&mut row, &grid),
                Refresh::OnChange { on_change } => {
                    row.insert("on_change".to_owned(), json!(on_change));
                    None
                }
            }
        }
        Err(_) => None,
    };
    let next = slot
        .last_slot
        .zip(spacing)
        .and_then(|(last, every)| last.checked_add(every));
    row.insert("next_time".to_owned(), time(next));
    row.insert("skipped".to_owned(), json!(slot.skipped));
    row.insert("waiting_for".to_owned(), json!(slot.waiting_for));
    let last_run = state.last_run.as_ref().map_or(Value::Null, |run| {
        json!({
            "id": run.run_id.to_string(),
            "status": run.status.as_str(),
            "due_at": time(Some(run.due_at)),
            "started_at": time(run.started_at),
            "finished_at": time(run.finished_at),
        })
    });
    row.insert("last_run".to_owned(), last_run);
    Some(Value::Object(row))
}

/// What the list shows of a run: no arguments and no views.
fn run_json(run: &Run) -> Map<String, Value> {
    let (cause, caused_by) = match &run.cause {
        RunCause::Schedule(by) => ("schedule", Some(by)),
        RunCause::Function(by) => ("function", Some(by)),
        RunCause::Change(by) => ("change", Some(by)),
        RunCause::Deploy => ("deploy", None),
        RunCause::Admin => ("admin", None),
    };
    let fields = [
        ("id", json!(run.run_id.to_string())),
        ("kind", json!(run.kind.as_str())),
        ("name", json!(run.name)),
        ("status", json!(run.status.as_str())),
        ("cause", json!(cause)),
        ("caused_by", json!(caused_by)),
        ("asked_by", json!(run.asked_by)),
        ("attempts", json!(run.attempts)),
        ("due_at", time(Some(run.due_at))),
        ("next_attempt_at", time(Some(run.next_attempt_at))),
        ("started_at", time(run.started_at)),
        ("finished_at", time(run.finished_at)),
        ("error", json!(run.error)),
    ];
    fields
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

/// One run: a function run adds its arguments, a pipeline run each view in order.
fn detail_json(run: &Run) -> Value {
    let mut row = run_json(run);
    match run.kind {
        RunKind::Function => row.insert("args".to_owned(), json!(run.args)),
        RunKind::Pipeline => row.insert("views".to_owned(), json!(run.views)),
    };
    Value::Object(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_route_next_time_reads_each_duration_unit() {
        for (text, micros) in [
            ("1500ms", 1_500_000),
            ("90s", 90_000_000),
            ("5m", 300_000_000),
            ("24h", 86_400_000_000),
            ("1d", 86_400_000_000),
        ] {
            assert_eq!(every_micros(text), Some(micros), "{text}");
        }
        for text in ["", "5", "1w", "-1s", "h"] {
            assert_eq!(every_micros(text), None, "{text}");
        }
    }

    /// P12.48: the run of an admin action, and each sync beside its view.
    #[test]
    fn runs_route_shows_an_admin_run_and_the_syncs_of_its_views() {
        let views = json!([{
            "view": "scores_view", "status": "success", "tries": 1, "rows": 2, "error": null,
            "syncs": [{ "table": "scores", "status": "failed", "tries": 0, "rows": null,
                        "error": { "code": "sync_lock_busy", "detail": null } }],
        }]);
        let run = Run {
            run_id: Uuid::nil(),
            kind: RunKind::Pipeline,
            name: "scores".to_owned(),
            args: None,
            cause: RunCause::Admin,
            asked_by: None,
            status: stair_table::RunStatus::Failed,
            attempts: 1,
            due_at: 0,
            next_attempt_at: 0,
            views: serde_json::from_value(views.clone()).expect("views"),
            error: None,
            started_at: None,
            finished_at: None,
        };

        let shown = detail_json(&run);

        assert_eq!(shown["cause"], "admin");
        assert_eq!(shown["caused_by"], Value::Null);
        assert_eq!(shown["views"], views);
    }

    #[test]
    fn runs_route_page_is_bounded() {
        let limit = |raw: &str| run_filter(raw, 1_000).map(|filter| filter.limit);
        assert_eq!(limit(""), Some(100));
        assert_eq!(limit("limit=7"), Some(7));
        assert_eq!(limit("limit=5000"), Some(1_000));
        assert_eq!(limit("limit=-1"), None);
    }
}
