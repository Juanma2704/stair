// SPDX-License-Identifier: Apache-2.0
//! `GET` and `POST /v1/orgs/{org}/functions/{name}` (P12.32 D-SF9).
//!
//! The route splits arguments from result filters, builds the `FunctionRequest`, and
//! answers a JSON array of rows, a bare value, or no content.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body as HttpBody, to_bytes};
use axum::extract::{Path, Request, State};
use axum::http::Method as HttpMethod;
use axum::http::request::Parts;
use axum::response::Response;
use serde_json::Value;
use stair_bridge::provision::org_db_secret;
use stair_runlog::{Entry, EntryKind, ErrorCode, Name, Outcome, RunLog};
use stair_table::{
    ArgInput, Called, FunctionOutcome, FunctionReply, FunctionRequest, Method, OrgId, Principal,
    Refusal, Scalar, SecretRef, TableError,
};

use super::body::{Body, BodyLimits, parse_body};
use super::error::{
    ErrorContext, JoinError, body_shape, method_not_allowed, plain, refusal_from_join, to_response,
};
use super::headers::parse_headers;
use super::query::{QueryLimits, parse_query, split_function_query};
use super::reply::{JSON_CONTENT_TYPE, page_headers, respond};
use super::stage::gate;
use super::{AppState, path_segment, url_within_limit};
use crate::auth::class::by_of;
use crate::origin::{RefusedName, RequestOrigin};
use crate::usage::Replayed;

pub async fn function(
    State(app): State<AppState>,
    Path((org, name)): Path<(String, String)>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let method = match parts.method {
        HttpMethod::GET => Method::Get,
        HttpMethod::POST => Method::Post,
        _ => {
            let response = method_not_allowed();
            return respond(response.status, response.headers, response.body);
        }
    };
    let asked = name.clone();
    match serve(&app, &parts, body, method, org, name).await {
        Ok(response) => response,
        Err(failure) => {
            let cx = ErrorContext {
                had_idempotency_key: failure.had_key,
            };
            let response = to_response(&failure.refusal, &cx);
            let mut response = respond(response.status, response.headers, response.body);
            // An admitted call that failed is a `function` entry, not a refusal.
            if !failure.admitted {
                RefusedName::mark(&mut response, &asked, &failure.refusal.error);
            }
            response
        }
    }
}

struct Failure {
    refusal: Refusal,
    had_key: bool,
    admitted: bool,
}

/// A failure before the call was admitted.
fn early(refusal: Refusal, had_key: bool) -> Failure {
    Failure {
        refusal,
        had_key,
        admitted: false,
    }
}

async fn serve(
    app: &AppState,
    parts: &Parts,
    body: HttpBody,
    method: Method,
    org: String,
    name: String,
) -> Result<Response, Failure> {
    url_within_limit(app, parts).map_err(|error| early(plain(error), false))?;
    let org = OrgId::new(path_segment(org).map_err(|error| early(plain(error), false))?);
    let name = path_segment(name).map_err(|error| early(plain(error), false))?;
    let pairs: Vec<(&str, &str)> = parts
        .headers
        .iter()
        .map(|(key, value)| (key.as_str(), value.to_str().unwrap_or("\u{fffd}")))
        .collect();
    let headers = parse_headers(&pairs, method).map_err(|refusal| early(refusal, false))?;
    let had_key = headers.idempotency_key.is_some();
    let fail = |refusal: Refusal| early(refusal, had_key);
    let limits = QueryLimits {
        max_depth: app.limits.max_depth,
    };
    let raw = parts.uri.query().unwrap_or("");
    let (args, query) = match method {
        Method::Get => {
            let (args, filters) = split_function_query(raw).map_err(fail)?;
            let args = args
                .into_iter()
                .map(|(name, value)| (name, ArgInput::Text(value)))
                .collect();
            (
                args,
                parse_query(&filters, Method::Get, &limits).map_err(fail)?,
            )
        }
        _ => (
            body_arguments(app, body).await.map_err(fail)?,
            parse_query(raw, Method::Get, &limits).map_err(fail)?,
        ),
    };
    gate(app.stage, method, &query, &headers).map_err(fail)?;
    let principal = super::caller(app, parts, &org).map_err(|error| fail(plain(error)))?;
    let request = FunctionRequest {
        org_db_secret_ref: SecretRef::new(org_db_secret(org.as_str()).as_str()),
        principal,
        org,
        name,
        read_only_method: method == Method::Get,
        args,
        query,
        idempotency_key: headers.idempotency_key.clone(),
    };
    let log = parts.extensions.get::<RunLog>().cloned();
    let origin = parts.extensions.get::<RequestOrigin>().cloned();
    let outcome = call(app, log, origin, request)
        .await
        .map_err(|(refusal, admitted)| Failure {
            refusal,
            had_key,
            admitted,
        })?;
    let mut response = success(parts, &outcome.reply);
    if outcome.replayed {
        response.extensions_mut().insert(Replayed);
    }
    Ok(response)
}

/// The JSON object of a `POST`: its keys are the arguments. An empty body is no arguments.
async fn body_arguments(
    app: &AppState,
    body: HttpBody,
) -> Result<Vec<(String, ArgInput)>, Refusal> {
    let limits = BodyLimits {
        max_body_rows: app.limits.max_body_rows,
        max_body_bytes: app.limits.max_body_bytes,
    };
    // One byte over the limit is enough for `parse_body` to refuse it.
    let bytes = to_bytes(body, limits.max_body_bytes.saturating_add(1))
        .await
        .unwrap_or_default();
    let first = bytes.iter().find(|byte| !byte.is_ascii_whitespace());
    if first.is_none() {
        return Ok(Vec::new());
    }
    let Body::Rows(rows) = parse_body(&bytes, Method::Post, &limits)? else {
        return Err(plain(body_shape()));
    };
    match rows.as_slice() {
        [row] if first == Some(&b'{') => row
            .cells()
            .iter()
            .map(|(name, value)| Ok((name.clone(), ArgInput::Json(json_of(value)?))))
            .collect(),
        _ => Err(plain(body_shape())),
    }
}

/// The JSON value the body parser read the cell from. A number it kept as text parses back.
fn json_of(value: &Scalar) -> Result<Value, Refusal> {
    match value {
        Scalar::Null => Ok(Value::Null),
        Scalar::Bool(flag) => Ok(Value::Bool(*flag)),
        Scalar::Text(text) => Ok(Value::String(text.clone())),
        Scalar::Number(text) => serde_json::from_str(text).map_err(|_| plain(body_shape())),
    }
}

/// A spawned volatile call survives a client that drops the connection (PD-RD6). It records
/// its own log entry, so that entry survives too.
async fn call(
    app: &AppState,
    log: Option<RunLog>,
    origin: Option<RequestOrigin>,
    request: FunctionRequest,
) -> Result<FunctionOutcome, (Refusal, bool)> {
    let service = Arc::clone(&app.service);
    let read_only_method = request.read_only_method;
    let recorded = async move {
        let org = request.org.clone();
        let name = request.name.clone();
        let principal = request.principal.clone();
        let started = Instant::now();
        let called = service.call_function(request).await;
        if let Some(log) = log
            && let Some(entry) = log_entry(
                &called,
                &name,
                &principal,
                started.elapsed(),
                origin.as_ref(),
            )
        {
            log.record(org.as_str(), entry);
        }
        let admitted = called.admitted;
        called.result.map_err(|refusal| (refusal, admitted))
    };
    if read_only_method {
        return recorded.await;
    }
    match tokio::spawn(recorded).await {
        Ok(result) => result,
        // The call may have run, so it is not reported as a refusal.
        Err(_) => Err((refusal_from_join(JoinError::Cancelled), true)),
    }
}

/// The execution log entry of one call (P21.1 D3). `None` for a call that did not execute: one
/// refused before it was admitted, so no unverified name is stored, or one answered from its
/// `Idempotency-Key`.
fn log_entry(
    called: &Called,
    name: &str,
    principal: &Principal,
    duration: Duration,
    at: Option<&RequestOrigin>,
) -> Option<Entry> {
    if !called.admitted {
        return None;
    }
    let (outcome, rows) = match &called.result {
        Ok(done) if done.replayed => return None,
        Ok(done) => {
            let rows = match done.reply {
                FunctionReply::Rows { rows, .. } => Some(rows),
                FunctionReply::Scalar { .. } | FunctionReply::NoContent => None,
            };
            (Outcome::Ok, rows)
        }
        Err(refusal) => {
            let code = error_code(&refusal.error, called.sqlstate.as_deref());
            (Outcome::Failed(code), None)
        }
    };
    Some(Entry {
        kind: EntryKind::Function,
        name: Name::new(name)?,
        step: None,
        outcome,
        duration,
        rows,
        run_id: at.map(|at| at.run_id.clone()),
        caller: Some(by_of(principal)),
        origin: at.map(|at| at.origin.clone()).unwrap_or_default(),
    })
}

/// The SQLSTATE decides when the database named one. The error's own text is never read
/// (EL-L1).
pub(crate) fn error_code(error: &TableError, sqlstate: Option<&str>) -> ErrorCode {
    if let Some(sqlstate) = sqlstate {
        return ErrorCode::from_sqlstate(sqlstate);
    }
    match error {
        TableError::InvalidRecord { .. }
        | TableError::InvalidQuery { .. }
        | TableError::FunctionNotFound => ErrorCode::InvalidInput,
        TableError::ReadOnlyViolation => ErrorCode::InvalidDefinition,
        TableError::Conflict | TableError::TxnConflict | TableError::IdempotencyKeyReused => {
            ErrorCode::Conflict
        }
        TableError::OutcomeUnknown => ErrorCode::OutcomeUnknown,
        TableError::Unavailable { .. } => ErrorCode::Unavailable,
        TableError::Unauthorized => ErrorCode::Permission,
        _ => ErrorCode::Internal,
    }
}

fn success(parts: &Parts, reply: &FunctionReply) -> Response {
    let json = ("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned());
    match reply {
        FunctionReply::NoContent => respond(204, Vec::new(), String::new()),
        FunctionReply::Scalar { body } => respond(200, vec![json], body.clone()),
        FunctionReply::Rows {
            body,
            rows,
            offset,
            more,
        } => {
            let mut headers = vec![json];
            if *more {
                headers.extend(page_headers(
                    parts.uri.path(),
                    parts.uri.query().unwrap_or(""),
                    *offset,
                    *rows,
                ));
            }
            respond(200, headers, body.clone())
        }
    }
}

#[cfg(test)]
mod tests {
    use stair_runlog::Origin;
    use stair_table::{QueryFault, RecordFault, Via};

    use super::*;

    /// What a driver or a function body put in an error message.
    const MARKER: &str = "s3cret-marker";

    fn called(result: Result<FunctionReply, TableError>, sqlstate: Option<&str>) -> Called {
        Called {
            result: result
                .map(|reply| FunctionOutcome {
                    reply,
                    replayed: false,
                })
                .map_err(plain),
            admitted: true,
            sqlstate: sqlstate.map(str::to_owned),
        }
    }

    fn entry_of(called: &Called, principal: &Principal) -> Option<Entry> {
        let took = Duration::from_millis(40);
        log_entry(called, "place_order", principal, took, None)
    }

    fn ana() -> Principal {
        Principal::user("ana", false).expect("id")
    }

    fn rows_reply() -> FunctionReply {
        FunctionReply::Rows {
            body: format!("[\"{MARKER}\"]"),
            rows: 2,
            offset: 0,
            more: false,
        }
    }

    #[test]
    fn runlog_an_admitted_call_is_one_entry_with_the_reply_row_count() {
        let entry = entry_of(&called(Ok(rows_reply()), None), &ana()).expect("entry");

        assert_eq!(
            entry,
            Entry {
                kind: EntryKind::Function,
                name: Name::new("place_order").expect("name"),
                step: None,
                outcome: Outcome::Ok,
                duration: Duration::from_millis(40),
                rows: Some(2),
                run_id: None,
                caller: Some("user:ana".to_owned()),
                origin: Origin::default(),
            }
        );
        let void = entry_of(&called(Ok(FunctionReply::NoContent), None), &ana());
        assert_eq!(void.expect("entry").rows, None);
    }

    #[test]
    fn runlog_refusal_a_function_entry_carries_the_request_origin() {
        let mut headers = axum::http::HeaderMap::new();
        let trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        headers.insert(crate::origin::TRACEPARENT, trace.parse().expect("value"));
        let at = RequestOrigin::new(&headers, Some("user:bea".to_owned()));
        let done = called(Ok(rows_reply()), None);

        let entry = log_entry(&done, "close_order", &ana(), Duration::ZERO, Some(&at));

        let entry = entry.expect("entry");
        assert_eq!(entry.run_id, Some(at.run_id));
        assert_eq!(entry.origin, at.origin);
        assert!(entry.origin.trace.is_some());
    }

    #[test]
    fn runlog_a_call_not_admitted_or_replayed_is_no_entry() {
        let mut refused = called(Err(TableError::Unauthorized), Some("42501"));
        refused.admitted = false;
        assert_eq!(entry_of(&refused, &ana()), None);

        let mut replayed = called(Ok(rows_reply()), None);
        if let Ok(outcome) = replayed.result.as_mut() {
            outcome.replayed = true;
        }
        assert_eq!(entry_of(&replayed, &ana()), None);
    }

    #[test]
    fn runlog_a_delegated_caller_names_the_hosted_mcp_server() {
        let mut delegated = ana();
        delegated.via = Some(Via::HostedMcp);

        let entry = entry_of(&called(Ok(rows_reply()), None), &delegated).expect("entry");

        assert_eq!(entry.caller.as_deref(), Some("user:ana via hosted_mcp"));
    }

    #[test]
    fn runlog_every_failure_takes_its_code_and_no_message() {
        use ErrorCode::*;
        let record = TableError::InvalidRecord {
            row: None,
            reason: RecordFault::BadType,
        };
        let query = TableError::InvalidQuery {
            fault: QueryFault::NotFilterable,
        };
        let failed = TableError::FunctionFailed {
            message: MARKER.to_owned(),
        };
        let unavailable = TableError::Unavailable {
            retry_after: Duration::from_secs(1),
        };
        let cases = [
            (record, None, InvalidInput),
            (query, None, InvalidInput),
            (TableError::FunctionNotFound, None, InvalidInput),
            (TableError::ReadOnlyViolation, None, InvalidDefinition),
            (TableError::Conflict, None, Conflict),
            (TableError::TxnConflict, None, Conflict),
            (TableError::IdempotencyKeyReused, None, Conflict),
            (TableError::OutcomeUnknown, None, OutcomeUnknown),
            (unavailable.clone(), None, Unavailable),
            (TableError::Unauthorized, None, Permission),
            (TableError::NotFound, None, Internal),
            (failed.clone(), None, Internal),
            // The SQLSTATE wins over the error the caller sees.
            (TableError::Conflict, Some("23505"), Constraint),
            (unavailable, Some("57014"), Timeout),
            (failed, Some("P0001"), Internal),
        ];
        for (error, sqlstate, code) in cases {
            let entry = entry_of(&called(Err(error.clone()), sqlstate), &ana()).expect("entry");

            assert_eq!(
                entry.outcome,
                Outcome::Failed(code),
                "{error:?} {sqlstate:?}"
            );
            assert!(!format!("{entry:?}").contains(MARKER), "{entry:?}");
        }
    }
}
