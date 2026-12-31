// SPDX-License-Identifier: Apache-2.0
//! The five file routes under `/v1/orgs/{org}/files` (Phase 15 D6). Each handler parses HTTP,
//! calls one `FileService` method and maps the error. No file rule lives here.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body as HttpBody, to_bytes};
use axum::extract::{Path, Request, State};
use axum::http::request::Parts;
use axum::response::Response;
use axum::routing::{get, post};
use serde_json::{Map, Value, json};
use stair_files::{
    DownloadRequest, FileError, FileRow, FileService, IssueUpload, ListEntry, ListPage,
    ListRequest, Order, SignedUrl, UploadId,
};
use stair_table::{OrgId, Principal, QueryFault, RecordFault, RetryClass, TableError};
use stair_wire::ErrorCode;
use uuid::Uuid;

use super::error::{ErrorContext, error_json, plain, to_response};
use super::path_segment;
use super::reply::{JSON_CONTENT_TYPE, respond};
use crate::auth::classed;
use crate::config::Limits;

#[derive(Clone)]
pub struct FilesState {
    pub files: Arc<FileService>,
    pub limits: Arc<Limits>,
}

pub fn routes(state: FilesState) -> Router {
    let router = Router::new();
    let router = classed(router, "/v1/orgs/{org}/files/uploads", post(issue));
    let router = classed(
        router,
        "/v1/orgs/{org}/files/uploads/{upload_id}/register",
        post(register),
    );
    let router = classed(router, "/v1/orgs/{org}/files/download", get(download));
    classed(router, "/v1/orgs/{org}/files", get(list).delete(delete)).with_state(state)
}

/// The caller `authenticate` put in the extensions. Files run only under `enforce` (Phase 15 D2),
/// so no caller means no request.
fn caller_of(parts: &Parts) -> Result<Principal, FileError> {
    parts.extensions.get::<Principal>().cloned().ok_or_else(|| {
        tracing::error!("a file route ran without the route layer");
        TableError::Unauthenticated.into()
    })
}

type Reply = Result<(u16, Value), FileError>;

fn finish(state: &FilesState, result: Reply) -> Response {
    match result {
        Ok((status, body)) => respond(
            status,
            vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())],
            body.to_string(),
        ),
        Err(error) => file_error(&state.limits, error),
    }
}

/// The request target is over `max_url_bytes`, or the org is a name no org can have.
fn org_of(state: &FilesState, parts: &Parts, org: String) -> Result<OrgId, FileError> {
    let target = parts
        .uri
        .path_and_query()
        .map_or(0, |path| path.as_str().len());
    if target > state.limits.max_url_bytes {
        return Err(TableError::InvalidQuery {
            fault: QueryFault::LimitExceeded {
                limit: "max_url_bytes".to_owned(),
                n: state.limits.max_url_bytes as u64,
            },
        }
        .into());
    }
    Ok(OrgId::new(path_segment(org)?))
}

/// Query pairs, each allowed name at most once. An unknown or repeated name is a 400.
fn query_pairs(
    parts: &Parts,
    allowed: &[&'static str],
) -> Result<Vec<(String, String)>, FileError> {
    let mut seen: Vec<(String, String)> = Vec::new();
    for (name, value) in form_urlencoded::parse(parts.uri.query().unwrap_or("").as_bytes()) {
        let known = allowed.iter().any(|allowed| *allowed == name);
        if !known || seen.iter().any(|(seen, _)| *seen == name) {
            return Err(FileError::InvalidRequest("query"));
        }
        seen.push((name.into_owned(), value.into_owned()));
    }
    Ok(seen)
}

fn take(pairs: &[(String, String)], name: &str) -> Option<String> {
    pairs
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.clone())
}

fn number<T: std::str::FromStr>(
    pairs: &[(String, String)],
    name: &'static str,
) -> Result<Option<T>, FileError> {
    take(pairs, name)
        .map(|text| text.parse().map_err(|_| FileError::InvalidRequest(name)))
        .transpose()
}

async fn json_body(state: &FilesState, body: HttpBody) -> Result<Map<String, Value>, FileError> {
    let limit = state.limits.max_body_bytes;
    // `to_bytes` fails when the body passes the limit (or the client went away, which needs no reply).
    let too_large = || -> FileError {
        TableError::InvalidRecord {
            row: None,
            reason: RecordFault::TooLarge { limit },
        }
        .into()
    };
    let bytes = to_bytes(body, limit).await.map_err(|_| too_large())?;
    match serde_json::from_slice(&bytes) {
        Ok(Value::Object(object)) => Ok(object),
        _ => Err(FileError::InvalidRequest("body")),
    }
}

fn string_field(body: &Map<String, Value>, name: &'static str) -> Result<String, FileError> {
    body.get(name)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(FileError::InvalidRequest(name))
}

fn signed_json(url: &SignedUrl) -> Value {
    let headers: Map<String, Value> = url
        .headers
        .iter()
        .map(|(name, value)| (name.clone(), Value::String(value.clone())))
        .collect();
    json!({
        "method": url.method,
        "url": url.url,
        "headers": headers,
        "expires_at": url.expires_at_rfc3339(),
    })
}

fn file_json(row: &FileRow) -> Value {
    json!({
        "path": row.path,
        "version": row.version.hyphenated().to_string(),
        "size": row.size,
        "sha256": row.sha256,
        "content_type": row.content_type,
        "is_delete_marker": row.is_delete_marker,
        "created_at": row.created_at,
        "archived_at": row.archived_at,
    })
}

fn page_json(page: &ListPage) -> Value {
    let entries: Vec<Value> = page
        .entries
        .iter()
        .map(|entry| match entry {
            ListEntry::File(row) => {
                let mut file = file_json(row);
                file["type"] = json!("file");
                file
            }
            ListEntry::Folder { path } => json!({ "type": "folder", "path": path }),
        })
        .collect();
    json!({ "entries": entries, "next_cursor": page.next_cursor })
}

async fn issue(
    State(state): State<FilesState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let result = async {
        let org = org_of(&state, &parts, org)?;
        let caller = caller_of(&parts)?;
        let body = json_body(&state, body).await?;
        let size = body
            .get("size")
            .and_then(Value::as_u64)
            .ok_or(FileError::InvalidRequest("size"))?;
        let issued = state
            .files
            .issue(
                &org,
                &caller,
                IssueUpload {
                    path: string_field(&body, "path")?,
                    size,
                    content_type: string_field(&body, "content_type")?,
                    sha256: string_field(&body, "sha256")?,
                },
            )
            .await?;
        Ok((
            201,
            json!({
                "upload_id": issued.upload.0.hyphenated().to_string(),
                "url": signed_json(&issued.url),
            }),
        ))
    }
    .await;
    finish(&state, result)
}

async fn register(
    State(state): State<FilesState>,
    Path((org, upload_id)): Path<(String, String)>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let result = async {
        let org = org_of(&state, &parts, org)?;
        let caller = caller_of(&parts)?;
        let upload = Uuid::try_parse(&upload_id).map_err(|_| FileError::UploadNotFound)?;
        let row = state
            .files
            .register(&org, &caller, UploadId(upload))
            .await?;
        Ok((200, file_json(&row)))
    }
    .await;
    finish(&state, result)
}

async fn download(
    State(state): State<FilesState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let result = async {
        let org = org_of(&state, &parts, org)?;
        let caller = caller_of(&parts)?;
        let pairs = query_pairs(&parts, &["path", "version", "expires_in"])?;
        let version = take(&pairs, "version")
            .map(|text| Uuid::try_parse(&text).map_err(|_| FileError::InvalidRequest("version")))
            .transpose()?;
        let url = state
            .files
            .download(
                &org,
                &caller,
                DownloadRequest {
                    path: take(&pairs, "path").ok_or(FileError::InvalidRequest("path"))?,
                    version,
                    expires_in: number::<u64>(&pairs, "expires_in")?.map(Duration::from_secs),
                },
            )
            .await?;
        Ok((200, signed_json(&url)))
    }
    .await;
    finish(&state, result)
}

async fn delete(
    State(state): State<FilesState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let result = async {
        let org = org_of(&state, &parts, org)?;
        let caller = caller_of(&parts)?;
        let pairs = query_pairs(&parts, &["path"])?;
        let path = take(&pairs, "path").ok_or(FileError::InvalidRequest("path"))?;
        let row = state.files.delete(&org, &caller, &path).await?;
        Ok((200, file_json(&row)))
    }
    .await;
    finish(&state, result)
}

async fn list(
    State(state): State<FilesState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let result = async {
        let org = org_of(&state, &parts, org)?;
        let caller = caller_of(&parts)?;
        let pairs = query_pairs(&parts, &["prefix", "cursor", "order", "limit"])?;
        let order = match take(&pairs, "order").as_deref() {
            None | Some("asc") => Order::Asc,
            Some("desc") => Order::Desc,
            Some(_) => return Err(FileError::InvalidRequest("order")),
        };
        let page = state
            .files
            .list(
                &org,
                &caller,
                ListRequest {
                    prefix: take(&pairs, "prefix").unwrap_or_default(),
                    cursor: take(&pairs, "cursor"),
                    order,
                    limit: number::<u32>(&pairs, "limit")?,
                },
            )
            .await?;
        Ok((200, page_json(&page)))
    }
    .await;
    finish(&state, result)
}

/// One row of the failure table: status, code, message, hint, retryable and retry hint.
struct Failure {
    status: u16,
    code: ErrorCode,
    message: &'static str,
    details: Option<String>,
    hint: &'static str,
    retryable: RetryClass,
    retry_after: Option<Duration>,
}

fn failure(
    status: u16,
    code: ErrorCode,
    message: &'static str,
    hint: &'static str,
    retryable: RetryClass,
) -> Failure {
    Failure {
        status,
        code,
        message,
        details: None,
        hint,
        retryable,
        retry_after: None,
    }
}

/// Every `FileError` as the Table API error shape. A database fault and a store refusal are
/// logged and never returned.
fn file_error(limits: &Limits, error: FileError) -> Response {
    let failure = match error {
        FileError::Table(error) => {
            let response = to_response(
                &plain(error),
                &ErrorContext {
                    had_idempotency_key: false,
                },
            );
            return respond(response.status, response.headers, response.body);
        }
        FileError::InvalidPath(rule) => Failure {
            details: Some(rule.to_owned()),
            ..failure(
                400,
                ErrorCode::InvalidPath,
                "The path is not valid.",
                "Use 1 to 1024 bytes with no leading or trailing slash, no empty, . or .. segment and no NUL.",
                RetryClass::No,
            )
        },
        FileError::InvalidRequest(what) => Failure {
            details: Some(what.to_owned()),
            ..failure(
                400,
                ErrorCode::InvalidRequest,
                "The request is not valid.",
                "Check the named field.",
                RetryClass::No,
            )
        },
        FileError::TooLarge { max } => Failure {
            details: Some(format!("max {max} bytes")),
            ..failure(
                413,
                ErrorCode::FileTooLarge,
                "The file is larger than this instance accepts.",
                "Declare a smaller size.",
                RetryClass::No,
            )
        },
        FileError::PendingCap { cap } => Failure {
            details: Some(format!("cap {cap}")),
            ..failure(
                429,
                ErrorCode::PendingUploadsFull,
                "This org has too many uploads waiting to be registered.",
                "Register or let pending uploads expire, then retry.",
                RetryClass::Yes,
            )
        },
        FileError::UploadNotFound => failure(
            404,
            ErrorCode::UploadNotFound,
            "No upload has that id.",
            "Issue an upload first.",
            RetryClass::No,
        ),
        FileError::UploadRejected => failure(
            409,
            ErrorCode::UploadRejected,
            "The object is missing or its size differs from the declared size.",
            "Issue a new upload.",
            RetryClass::No,
        ),
        FileError::UploadExpired => failure(
            410,
            ErrorCode::UploadExpired,
            "The register window for this upload has passed.",
            "Issue a new upload.",
            RetryClass::No,
        ),
        FileError::WriteConflict => failure(
            409,
            ErrorCode::WriteConflict,
            "Another write to this path won the race.",
            "Register again.",
            RetryClass::Yes,
        ),
        FileError::FileNotFound => failure(
            404,
            ErrorCode::FileNotFound,
            "No current file has that path or version.",
            "List the path to see what exists.",
            RetryClass::No,
        ),
        FileError::Integrity => failure(
            409,
            ErrorCode::FileIntegrity,
            "The stored file does not match its row.",
            "Contact the operator.",
            RetryClass::No,
        ),
        FileError::StoreUnavailable { retry_after } => Failure {
            retry_after: Some(retry_after),
            ..failure(
                503,
                ErrorCode::StoreUnavailable,
                "The object store is temporarily unavailable.",
                "Retry after the delay.",
                RetryClass::Yes,
            )
        },
        FileError::StoreRefused => failure(
            502,
            ErrorCode::StoreRefused,
            "The object store refused the request.",
            "Contact the operator.",
            RetryClass::No,
        ),
        FileError::Db(error) => {
            tracing::error!(sqlstate = error.sqlstate(), "file database fault");
            Failure {
                retry_after: Some(limits.bounds.unavailable_retry_after),
                ..failure(
                    503,
                    ErrorCode::Unavailable,
                    "The service is temporarily unavailable.",
                    "Retry after the delay.",
                    RetryClass::Yes,
                )
            }
        }
    };
    let mut headers = vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())];
    let retry_after_ms = failure.retry_after.map(|after| after.as_millis());
    if let Some(after) = failure.retry_after {
        headers.push(("Retry-After".to_owned(), after.as_secs().max(1).to_string()));
    }
    respond(
        failure.status,
        headers,
        error_json(
            failure.code.as_str(),
            failure.message,
            failure.details.as_deref(),
            failure.hint,
            failure.retryable.as_str(),
            retry_after_ms,
        ),
    )
}
