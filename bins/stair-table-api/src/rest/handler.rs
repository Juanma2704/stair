// SPDX-License-Identifier: Apache-2.0
//! The § 1.2 steps 1 to 7 for `/v1/orgs/{org}/tables/{table}`.

use std::sync::Arc;
use std::time::Instant;

use axum::body::{Body as HttpBody, to_bytes};
use axum::extract::{Path, Request, State};
use axum::http::Method as HttpMethod;
use axum::http::request::Parts;
use axum::response::Response;
use stair_org::TableWarning;
use stair_table::{
    LakeRowOutcome, Method, NonEmptyFilter, OnDuplicate, OrgId, QueryFault, ReadRequest, Refusal,
    SelectItem, TableError, TableKind, TableName, WriteOp, WriteRequest,
};
use stair_wire::header;

use super::body::{Body, BodyLimits, parse_body, too_large};
use super::discover::table_warnings_of;
use super::error::{
    ErrorContext, JoinError, SCHEMA_REVISION_HEADER, body_shape, excluded, no_route, plain,
    refusal_from_join, to_response,
};
use super::headers::{AcceptOutcome, Return, parse_headers};
use super::query::{QueryLimits, parse_query};
use super::reply::{JSON_CONTENT_TYPE, page_headers, respond, success_reply};
use super::stage::gate;
use super::{AppState, path_segment, url_within_limit};
use crate::origin::RefusedName;
use crate::traced::TableTrace;
use crate::usage::Replayed;

struct Failure {
    refusal: Refusal,
    had_key: bool,
    token: Option<String>,
}

impl From<Refusal> for Failure {
    fn from(refusal: Refusal) -> Self {
        Self {
            refusal,
            had_key: false,
            token: None,
        }
    }
}

pub async fn healthz(State(app): State<AppState>) -> Response {
    let body = format!(
        r#"{{"status":"ok","auth_mode":"{}"}}"#,
        app.auth_mode.as_str()
    );
    respond(200, vec![content_type()], body)
}

pub async fn fallback(State(app): State<AppState>, request: Request) -> Response {
    match url_within_limit(&app, &request.into_parts().0) {
        Err(error) => failure_response(plain(error).into()),
        Ok(()) => no_route(),
    }
}

pub async fn table(
    State(app): State<AppState>,
    Path((org, name)): Path<(String, String)>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let asked = name.clone();
    match serve(&app, &parts, body, org, name).await {
        Ok(response) => response,
        Err(failure) => {
            let error = failure.refusal.error.clone();
            let mut response = failure_response(failure);
            RefusedName::mark(&mut response, &asked, &error);
            response
        }
    }
}

async fn serve(
    app: &AppState,
    parts: &Parts,
    body: HttpBody,
    org: String,
    name: String,
) -> Result<Response, Failure> {
    url_within_limit(app, parts).map_err(plain)?;
    let method = method_of(&parts.method);
    if method == Method::Other {
        return Err(plain(excluded()).into());
    }
    let (org, name) = (
        OrgId::new(path_segment(org).map_err(plain)?),
        TableName::new(path_segment(name).map_err(plain)?),
    );
    let query_limits = QueryLimits {
        max_depth: app.limits.max_depth,
    };
    let mut query = parse_query(parts.uri.query().unwrap_or(""), method, &query_limits)?;
    let pairs: Vec<(&str, &str)> = parts
        .headers
        .iter()
        .map(|(key, value)| (key.as_str(), value.to_str().unwrap_or("\u{fffd}")))
        .collect();
    let headers = parse_headers(&pairs, method)?;
    let fail = |refusal: Refusal| Failure {
        had_key: headers.idempotency_key.is_some(),
        token: headers.token.clone().filter(|_| refusal.token_decoded),
        refusal,
    };
    let rows = match method {
        Method::Post | Method::Patch => {
            let limits = BodyLimits {
                max_body_rows: app.limits.max_body_rows,
                max_body_bytes: app.limits.max_body_bytes,
            };
            // One byte over the limit is enough to refuse it.
            let bytes = to_bytes(body, limits.max_body_bytes.saturating_add(1))
                .await
                .map_err(|_| fail(plain(too_large(limits.max_body_bytes))))?;
            Some(parse_body(&bytes, method, &limits).map_err(fail)?)
        }
        _ => None,
    };
    let filter = match method {
        Method::Patch | Method::Delete => Some(
            NonEmptyFilter::new(std::mem::take(&mut query.filter)).ok_or_else(|| {
                fail(plain(TableError::InvalidQuery {
                    fault: QueryFault::FilterRequired,
                }))
            })?,
        ),
        _ => None,
    };
    gate(app.stage, method, &query, &headers).map_err(fail)?;
    let principal = super::caller(app, parts, &org).map_err(|error| fail(plain(error)))?;
    if method == Method::Get {
        let request = ReadRequest {
            org,
            principal,
            table: name,
            query,
            count: headers.prefs.count_exact,
            expect_one: headers.accept == AcceptOutcome::SingleObject,
            token: headers.token.clone(),
            schema_revision: headers.schema_revision,
        };
        let trace = TableTrace::of(
            &parts.extensions,
            &request.org,
            &request.principal,
            &request.table,
        );
        let started = Instant::now();
        let read = app.service.read(request).await;
        if let Some(trace) = trace {
            let rows = read.as_ref().map(|reply| reply.rows);
            trace
                .finished(&app.service, false, started.elapsed(), rows)
                .await;
        }
        let reply = read.map_err(fail)?;
        let status = success_reply(method, &headers.prefs, None, false);
        let extra = if reply.more {
            page_headers(
                parts.uri.path(),
                parts.uri.query().unwrap_or(""),
                reply.offset,
                reply.rows,
            )
        } else {
            Vec::new()
        };
        return Ok(success(
            status.status,
            status.preference_applied,
            reply.body,
            &reply.token,
            reply.schema_revision,
            extra,
        ));
    }
    let op = match (rows, filter) {
        (Some(Body::Rows(rows)), _) => WriteOp::Insert {
            rows,
            on_duplicate: match headers.prefs.resolution {
                None => OnDuplicate::Fail,
                Some(super::headers::Resolution::Merge) => OnDuplicate::Merge,
                Some(super::headers::Resolution::Ignore) => OnDuplicate::Ignore,
            },
            on_conflict: query.on_conflict.take(),
        },
        (Some(Body::Set(set)), Some(filter)) => WriteOp::Update { filter, set },
        (None, Some(filter)) => WriteOp::Delete { filter },
        _ => return Err(fail(plain(body_shape()))),
    };
    let request = WriteRequest {
        org,
        principal,
        table: name,
        op,
        returning: (headers.prefs.ret == Return::Representation).then(|| {
            query
                .select
                .take()
                .unwrap_or_else(|| vec![SelectItem::Star])
        }),
        count: headers.prefs.count_exact,
        expect_one: headers.accept == AcceptOutcome::SingleObject,
        idempotency_key: headers.idempotency_key.clone(),
        token: headers.token.clone(),
        schema_revision: headers.schema_revision,
    };
    let trace = TableTrace::of(
        &parts.extensions,
        &request.org,
        &request.principal,
        &request.table,
    );
    let reply = write(app, trace, request).await.map_err(fail)?;
    let replayed = reply.reply.replayed;
    let lake = reply.lake.as_deref();
    let status = success_reply(method, &headers.prefs, reply.reply.inserted, lake.is_some());
    let body = match (lake, headers.prefs.ret) {
        (Some(rows), _) => lake_body(rows),
        (None, Return::Representation) => reply.reply.body.unwrap_or_default(),
        (None, Return::Minimal) => String::new(),
    };
    let mut extra = warning_header(method, reply.kind, reply.key_columns);
    if lake.is_none() && matches!(method, Method::Patch | Method::Delete) {
        // The rows the update or delete matched, so a caller can tell a miss from a change.
        extra.push((
            header::CONTENT_RANGE.to_owned(),
            format!("*/{}", reply.reply.rows),
        ));
    }
    let mut response = success(
        status.status,
        status.preference_applied,
        body,
        &reply.token,
        reply.schema_revision,
        extra,
    );
    if replayed {
        response.extensions_mut().insert(Replayed);
    }
    Ok(response)
}

/// `Stair-Warning` on a PATCH or DELETE of a table with warnings; never a body field (D-RW30).
fn warning_header(method: Method, kind: TableKind, key_columns: usize) -> Vec<(String, String)> {
    if !matches!(method, Method::Patch | Method::Delete) {
        return Vec::new();
    }
    let codes: Vec<&str> = table_warnings_of(kind, key_columns)
        .into_iter()
        .map(TableWarning::code)
        .collect();
    if codes.is_empty() {
        return Vec::new();
    }
    vec![("Stair-Warning".to_owned(), codes.join(","))]
}

/// One object per row (REST design § 3.4): `hint` only on a row that was not appended.
fn lake_body(rows: &[LakeRowOutcome]) -> String {
    let rows: Vec<stair_wire::LakeRowOutcome> = rows
        .iter()
        .map(|row| stair_wire::LakeRowOutcome {
            index: row.index as u64,
            status: row.status.clone(),
            retryable: row.retryable,
            hint: row.hint.clone(),
        })
        .collect();
    serde_json::to_string(&rows).expect("Lake row outcomes always serialize")
}

/// A spawned write survives a client that drops the connection (PD-RD6), and so does its
/// log entry. The service catches its own panics; a join fault here is a lost task, so the
/// outcome is unknown.
async fn write(
    app: &AppState,
    trace: Option<TableTrace>,
    request: WriteRequest,
) -> Result<stair_table::WriteReply, Refusal> {
    let service = Arc::clone(&app.service);
    let written = async move {
        let started = Instant::now();
        let result = service.write(request).await;
        if let Some(trace) = trace {
            // The count of the write metric in `TableService::write`.
            let rows = result.as_ref().map(|written| {
                written.reply.rows + written.lake.as_ref().map_or(0, |lake| lake.len() as u64)
            });
            trace
                .finished(&service, true, started.elapsed(), rows)
                .await;
        }
        result
    };
    match tokio::spawn(written).await {
        Ok(result) => result,
        Err(_) => Err(refusal_from_join(JoinError::Cancelled)),
    }
}

fn method_of(method: &HttpMethod) -> Method {
    match *method {
        HttpMethod::GET => Method::Get,
        HttpMethod::POST => Method::Post,
        HttpMethod::PATCH => Method::Patch,
        HttpMethod::DELETE => Method::Delete,
        HttpMethod::HEAD => Method::Head,
        _ => Method::Other,
    }
}

fn success(
    status: u16,
    preference_applied: Option<String>,
    body: String,
    token: &str,
    schema_revision: u64,
    extra: Vec<(String, String)>,
) -> Response {
    let mut headers = vec![
        (header::POSITION_TOKEN.to_owned(), token.to_owned()),
        (
            SCHEMA_REVISION_HEADER.to_owned(),
            schema_revision.to_string(),
        ),
    ];
    if !body.is_empty() {
        headers.push(content_type());
    }
    if let Some(applied) = preference_applied {
        headers.push(("Preference-Applied".to_owned(), applied));
    }
    headers.extend(extra);
    respond(status, headers, body)
}

fn failure_response(failure: Failure) -> Response {
    let cx = ErrorContext {
        had_idempotency_key: failure.had_key,
    };
    let mut response = to_response(&failure.refusal, &cx);
    if let Some(token) = failure.token {
        response
            .headers
            .push((header::POSITION_TOKEN.to_owned(), token));
    }
    respond(response.status, response.headers, response.body)
}

fn content_type() -> (String, String) {
    ("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())
}

#[cfg(test)]
mod keyless_tests {
    use super::*;

    #[test]
    fn keyless_patch_and_delete_carry_the_warning_header_and_nothing_else_does() {
        let header = vec![("Stair-Warning".to_owned(), "no_key".to_owned())];
        for method in [Method::Patch, Method::Delete] {
            assert_eq!(warning_header(method, TableKind::Operational, 0), header);
            assert!(warning_header(method, TableKind::Operational, 1).is_empty());
            assert!(warning_header(method, TableKind::Lake, 0).is_empty());
        }
        assert!(warning_header(Method::Post, TableKind::Operational, 0).is_empty());
    }
}

#[cfg(test)]
mod lake_tests {
    use stair_table::RetryClass;

    use super::*;

    fn outcome(index: usize, status: &str, retryable: Option<RetryClass>) -> LakeRowOutcome {
        LakeRowOutcome {
            index,
            status: status.to_owned(),
            retryable,
            hint: None,
        }
    }

    /// The text the pre-AM-3 `format!` in `lake_body` wrote for the same rows (PD15).
    #[test]
    fn lake_body_bytes_match_the_format_text() {
        let rows = [
            outcome(0, "appended", None),
            LakeRowOutcome {
                hint: Some("Retry \"later\"\n".to_owned()),
                ..outcome(1, "backpressure", Some(RetryClass::Yes))
            },
            LakeRowOutcome {
                hint: Some("h".to_owned()),
                ..outcome(2, "outcome_unknown", Some(RetryClass::YesWithCare))
            },
        ];
        assert_eq!(
            lake_body(&rows),
            r#"[{"index":0,"status":"appended","retryable":null},{"index":1,"status":"backpressure","retryable":"yes","hint":"Retry \"later\"\n"},{"index":2,"status":"outcome_unknown","retryable":"with_care","hint":"h"}]"#
        );
        assert_eq!(lake_body(&[]), "[]");
    }
}
